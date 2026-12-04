"""The broker edge of Billing: the queue it reads and the handler that retries or dead-letters."""

import asyncio
import logging

from faststream.exceptions import NackMessage
from faststream.rabbit import ExchangeType, QueueType, RabbitExchange, RabbitQueue
from sqlalchemy.exc import DBAPIError

from app.billing import events
from app.billing.service import record_visit_completed
from app.config import settings
from app.db import Sessions

logger = logging.getLogger(__name__)

EXCHANGE = RabbitExchange(settings.rabbitmq.visits_exchange, type=ExchangeType.TOPIC, durable=True)
DEAD_LETTER_QUEUE = RabbitQueue(settings.rabbitmq.billing_dead_letter_queue, queue_type=QueueType.QUORUM)
QUEUE = RabbitQueue(
    settings.rabbitmq.billing_queue,
    queue_type=QueueType.QUORUM,
    routing_key=settings.rabbitmq.visit_completed_key,
    arguments={
        # Rejected messages are dead-lettered through the default exchange straight into the DLQ.
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": DEAD_LETTER_QUEUE.name,
        # No delivery limit (the quorum default is 20): a valid event must survive any number of worker
        # crashes mid-delivery. The limit does not count the handler's retries or requeues.
        "x-delivery-limit": -1,
        **settings.rabbitmq.billing_queue_arguments,
    },
)

# Postgres error codes (SQLSTATE) start with a two-character class. These two classes say the data of
# the event is wrong, so a retry would fail the same way. Anything else is retried with the event kept: an outage, or a
# fault of ours (42501 insufficient privilege, 42P01 undefined table) that someone has to fix.
DATA_EXCEPTION = "22"  # e.g. 22003 numeric value out of range
INTEGRITY_CONSTRAINT_VIOLATION = "23"  # e.g. 23514 check violation, 23502 not null violation
PERMANENT_SQLSTATES = (DATA_EXCEPTION, INTEGRITY_CONSTRAINT_VIOLATION)


def is_permanent(exc: Exception) -> bool:
    sqlstate: str = getattr(exc.orig, "sqlstate", None) or "" if isinstance(exc, DBAPIError) else ""
    return sqlstate.startswith(PERMANENT_SQLSTATES)


class VisitCompletedConsumer:
    def __init__(self, sessions: Sessions, *, max_attempts: int, attempt_timeout: float, retry_delay: float) -> None:
        self._sessions = sessions
        self._max_attempts = max_attempts
        self._attempt_timeout = attempt_timeout
        self._retry_delay = retry_delay

    async def on_message(self, event: events.VisitCompleted) -> None:
        """Bill the visit. A malformed message never gets here.

        An event the database refuses because of its data is dead-lettered at once. Anything else (an
        outage, or a fault of ours) is retried for as long as it lasts, the event kept: attempts
        in-process, then a requeue (a slow loop: RabbitMQ 4.3 does not count requeues towards
        x-delivery-limit, so an immediate requeue would spin).
        """
        for attempt in range(1, self._max_attempts + 1):
            try:
                # A hung connection must fail the attempt, or the retries would outlast the ack timeout.
                async with asyncio.timeout(self._attempt_timeout), self._sessions.begin() as session:
                    record_id = await record_visit_completed(session, event)
            except Exception as exc:
                if is_permanent(exc):
                    logger.error(f"event {event.event_id} dead-lettered: {exc!r}")
                    raise
                logger.warning(f"event {event.event_id} failed (attempt {attempt}), retrying: {exc!r}")
                await asyncio.sleep(self._retry_delay)
                if attempt == self._max_attempts:
                    # Back to the queue well before RabbitMQ's consumer ack timeout redelivers it by itself.
                    raise NackMessage(requeue=True) from exc
            else:
                if record_id:
                    logger.info(f"event {event.event_id}: billing record {record_id} for visit {event.visit_id}")
                else:
                    logger.info(f"event {event.event_id}: visit {event.visit_id} already billed, skipped")
                return
