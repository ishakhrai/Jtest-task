"""The whole path over a real RabbitMQ: API -> outbox -> relay -> exchange -> queue -> Billing."""

import asyncio
from collections.abc import AsyncGenerator
from typing import Any
from uuid import UUID, uuid7

import pytest
from faststream.rabbit import RabbitBroker
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine

from app.billing.consumer import DEAD_LETTER_QUEUE
from app.config import settings
from app.db import Sessions
from app.visits import outbox
from app.visits.models import OutboxEvent
from app.worker import create_worker, make_broker
from tests.conftest import create_visit, unpublished_count

KEY = settings.rabbitmq.visit_completed_key


@pytest.fixture
async def worker_broker(engine: AsyncEngine) -> AsyncGenerator[RabbitBroker]:
    """A running worker (relay + consumer); yields its broker."""
    broker = make_broker()
    worker = create_worker(engine, broker)
    await worker.start()
    await (await broker.declare_queue(DEAD_LETTER_QUEUE)).purge()
    yield broker
    await worker.stop()


async def billing_records(client: AsyncClient, visit_id: UUID) -> list[dict[str, Any]]:
    response = await client.get("/api/billing-records", params={"visit_id": str(visit_id)})
    assert response.status_code == 200
    items: list[dict[str, Any]] = response.json()["items"]
    return items


async def wait_for_billing_record(client: AsyncClient, visit_id: UUID) -> list[dict[str, Any]]:
    async with asyncio.timeout(10):
        while not (items := await billing_records(client, visit_id)):
            await asyncio.sleep(0.05)
    return items


@pytest.mark.usefixtures("worker_broker")
async def test_completed_visit_gets_a_billing_record(client: AsyncClient, sessions: Sessions) -> None:
    visit_id = await create_visit(client, hours=2, rate="25.00")

    await client.post(f"/api/visits/{visit_id}/complete")

    [record] = await wait_for_billing_record(client, visit_id)
    assert record["amount"] == "50.00"
    assert record["status"] == "created"
    async with asyncio.timeout(10):  # the relay marks the row after the confirm, Billing may be faster
        while await unpublished_count(sessions):
            await asyncio.sleep(0.05)


async def test_event_published_twice_creates_one_record(
    client: AsyncClient, sessions: Sessions, worker_broker: RabbitBroker
) -> None:
    visit_id = await create_visit(client)
    await client.post(f"/api/visits/{visit_id}/complete")
    await wait_for_billing_record(client, visit_id)

    # What a relay crash between the publish and the commit looks like to the consumer.
    async with sessions() as session:
        event = (await session.scalars(select(OutboxEvent))).one()
    await outbox.rabbit_publisher(worker_broker, timeout=5)(event)
    other_visit = await create_visit(client)
    await client.post(f"/api/visits/{other_visit}/complete")
    await wait_for_billing_record(client, other_visit)  # the queue is ordered: the duplicate was handled

    assert len(await billing_records(client, visit_id)) == 1


async def test_unroutable_event_is_not_marked_as_published(sessions: Sessions) -> None:
    async with sessions.begin() as session:
        session.add(OutboxEvent(id=uuid7(), event_type="nobody.listens", payload={}))

    # A connected broker without the relay loop, so only this call can take the row.
    async with make_broker() as broker:
        await broker.declare_exchange(outbox.EXCHANGE)
        publish = outbox.rabbit_publisher(broker, timeout=settings.outbox.publish_timeout)
        assert await outbox.publish_pending(sessions, publish, batch_size=10) == 0

    assert await unpublished_count(sessions) == 1


async def test_malformed_event_is_dead_lettered_and_does_not_block_the_queue(
    client: AsyncClient, worker_broker: RabbitBroker
) -> None:
    await worker_broker.publish({"visit_id": "not-a-uuid"}, exchange=outbox.EXCHANGE, routing_key=KEY)
    await worker_broker.publish(b"not json", exchange=outbox.EXCHANGE, routing_key=KEY)
    visit_id = await create_visit(client)

    await client.post(f"/api/visits/{visit_id}/complete")

    await wait_for_billing_record(client, visit_id)
    dead_letters = await worker_broker.declare_queue(DEAD_LETTER_QUEUE)
    bodies: set[bytes] = set()
    async with asyncio.timeout(10):
        while len(bodies) < 2:
            if message := await dead_letters.get(fail=False):
                await message.ack()
                bodies.add(message.body)
            await asyncio.sleep(0.05)
    assert bodies == {b'{"visit_id":"not-a-uuid"}', b"not json"}


async def test_event_with_a_rate_billing_cannot_price_is_dead_lettered(worker_broker: RabbitBroker) -> None:
    event = {
        "event_id": str(uuid7()),
        "visit_id": str(uuid7()),
        "start_date_time": "2026-12-01T09:00:00Z",
        "end_date_time": "2026-12-01T10:00:00Z",
        "rate": "1e100",
    }

    await worker_broker.publish(event, exchange=outbox.EXCHANGE, routing_key=KEY)

    dead_letters = await worker_broker.declare_queue(DEAD_LETTER_QUEUE)
    async with asyncio.timeout(10):
        while not (message := await dead_letters.get(fail=False)):
            await asyncio.sleep(0.05)
    await message.ack()


@pytest.mark.usefixtures("worker_broker")
async def test_largest_visit_the_api_accepts_gets_a_billing_record(client: AsyncClient) -> None:
    body = {
        "start_date_time": "1970-01-01T00:00:00Z",
        "end_date_time": "2100-01-01T00:00:00Z",
        "rate": "99999999.99",
        "status": "in_progress",
    }
    visit_id = UUID((await client.post("/api/visits", json=body)).json()["id"])

    await client.post(f"/api/visits/{visit_id}/complete")

    assert len(await wait_for_billing_record(client, visit_id)) == 1
