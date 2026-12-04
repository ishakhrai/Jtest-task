import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, cast
from uuid import uuid7

import pytest
from faststream.exceptions import NackMessage
from pydantic import ValidationError
from sqlalchemy import select, update
from sqlalchemy.exc import DBAPIError, OperationalError

from app.billing.consumer import VisitCompletedConsumer
from app.billing.events import VisitCompleted
from app.billing.models import BillingRecord, BillingStatus
from app.billing.service import billable_amount, record_visit_completed
from app.db import Sessions

START = datetime(2026, 12, 1, 9, tzinfo=UTC)


def make_event(hours: float = 2, rate: str = "25.00") -> VisitCompleted:
    return VisitCompleted(
        event_id=uuid7(),
        visit_id=uuid7(),
        start_date_time=START,
        end_date_time=START + timedelta(hours=hours),
        rate=Decimal(rate),
    )


async def handle(sessions: Sessions, event: VisitCompleted) -> bool:
    async with sessions.begin() as session:
        return await record_visit_completed(session, event) is not None


async def records(sessions: Sessions) -> list[BillingRecord]:
    async with sessions() as session:
        return list(await session.scalars(select(BillingRecord)))


@pytest.mark.parametrize(
    ("minutes", "rate", "amount"),
    [
        (120, "25.00", "50.00"),
        (90, "20.00", "30.00"),
        (20, "10.00", "3.33"),
        (1, "0.50", "0.01"),  # 0.00833...: not to zero
        (2, "1.65", "0.06"),  # exactly 5.5 cents: half goes up
        (60, "0.00", "0.00"),
    ],
)
def test_amount_is_rate_times_hours_rounded_to_cents(minutes: int, rate: str, amount: str) -> None:
    assert billable_amount(START, START + timedelta(minutes=minutes), Decimal(rate)) == Decimal(amount)


async def test_event_creates_a_billing_record(sessions: Sessions) -> None:
    event = make_event(hours=1.5, rate="20.00")

    assert await handle(sessions, event)

    [record] = await records(sessions)
    assert record.visit_id == event.visit_id
    assert record.amount == Decimal("30.00")
    assert record.status == BillingStatus.CREATED


async def test_event_delivered_twice_creates_one_record(sessions: Sessions) -> None:
    event = make_event()

    assert await handle(sessions, event)
    assert not await handle(sessions, event)

    assert len(await records(sessions)) == 1


async def test_event_delivered_concurrently_creates_one_record(sessions: Sessions) -> None:
    event = make_event()

    created = await asyncio.gather(*(handle(sessions, event) for _ in range(10)))

    assert sum(created) == 1
    assert len(await records(sessions)) == 1


async def test_two_events_for_one_visit_create_one_active_record(sessions: Sessions) -> None:
    event = make_event()

    await handle(sessions, event)
    await handle(sessions, event.model_copy(update={"event_id": uuid7()}))

    assert len(await records(sessions)) == 1


async def test_event_replayed_after_a_reversal_does_not_bill_again(sessions: Sessions) -> None:
    event = make_event()
    await handle(sessions, event)
    async with sessions.begin() as session:
        await session.execute(update(BillingRecord).values(status=BillingStatus.REVERSED))

    await handle(sessions, event)

    [record] = await records(sessions)
    assert record.status == BillingStatus.REVERSED


class DatabaseDownAtFirst:
    """Sessions whose first `failures` transactions fail the way a refused connection does."""

    def __init__(self, sessions: Sessions, failures: int) -> None:
        self._sessions = sessions
        self.failures = failures

    def begin(self) -> Any:
        if self.failures:
            self.failures -= 1
            raise OperationalError("connect", None, ConnectionRefusedError())
        return self._sessions.begin()


async def test_consumer_waits_out_a_database_outage(sessions: Sessions) -> None:
    flaky = DatabaseDownAtFirst(sessions, failures=2)
    consumer = VisitCompletedConsumer(cast("Sessions", flaky), max_attempts=3, attempt_timeout=5, retry_delay=0)

    await consumer.on_message(make_event())

    assert len(await records(sessions)) == 1


async def test_consumer_requeues_an_event_when_the_outage_outlasts_its_retries(sessions: Sessions) -> None:
    flaky = DatabaseDownAtFirst(sessions, failures=3)
    consumer = VisitCompletedConsumer(cast("Sessions", flaky), max_attempts=3, attempt_timeout=5, retry_delay=0)
    event = make_event()

    with pytest.raises(NackMessage):  # back to the queue, not to the dead-letter queue
        await consumer.on_message(event)
    await consumer.on_message(event)  # the redelivery, after the database is back

    assert len(await records(sessions)) == 1


class DatabaseHangs:
    """Sessions whose transaction never starts, the way a black-holed connection behaves."""

    @asynccontextmanager
    async def begin(self) -> AsyncGenerator[None]:
        await asyncio.sleep(3600)
        yield


async def test_consumer_requeues_an_event_when_the_database_hangs() -> None:
    consumer = VisitCompletedConsumer(
        cast("Sessions", DatabaseHangs()), max_attempts=2, attempt_timeout=0.01, retry_delay=0
    )

    async with asyncio.timeout(5):
        with pytest.raises(NackMessage):
            await consumer.on_message(make_event())


def test_event_with_a_period_that_does_not_end_after_its_start_is_malformed() -> None:
    with pytest.raises(ValidationError):  # FastStream rejects such a message before the handler: DLQ
        make_event(hours=-1)


async def test_consumer_does_not_retry_an_event_that_cannot_be_stored(sessions: Sessions) -> None:
    consumer = VisitCompletedConsumer(sessions, max_attempts=3, attempt_timeout=5, retry_delay=3600)
    # Built without validation: what a database error about the event's data looks like to the handler.
    unbillable = make_event().model_copy(update={"rate": Decimal("1e20")})  # the amount overflows the column

    async with asyncio.timeout(5):  # a retry would sleep for an hour
        with pytest.raises(DBAPIError):
            await consumer.on_message(unbillable)
