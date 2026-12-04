"""The outbox relay: moves the events Visits has committed from visits.outbox to the broker."""

import asyncio
import logging
from collections.abc import Awaitable, Callable

from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange
from sqlalchemy import func, select

from app.config import settings
from app.db import Sessions
from app.visits.models import OutboxEvent

logger = logging.getLogger(__name__)

EXCHANGE = RabbitExchange(settings.rabbitmq.visits_exchange, type=ExchangeType.TOPIC, durable=True)

# Must raise unless the broker has confirmed the message.
type Publish = Callable[[OutboxEvent], Awaitable[None]]


def rabbit_publisher(broker: RabbitBroker, *, timeout: float) -> Publish:
    async def publish(event: OutboxEvent) -> None:
        # Returns after the broker's confirm. The timeout also bounds a reconnect: the relay holds row locks.
        async with asyncio.timeout(timeout):
            await broker.publish(
                event.payload,
                exchange=EXCHANGE,
                routing_key=event.event_type,
                message_id=str(event.id),  # for a person looking at the queue or the DLQ; de-duplication uses the body
                persist=True,
                mandatory=True,
            )

    return publish


async def publish_pending(sessions: Sessions, publish: Publish, *, batch_size: int) -> int:
    """Publish one batch of unpublished events and mark them; returns how many went out.

    Delivery is at-least-once: a crash between the publish and the commit publishes the event
    again on the next run, and consumers de-duplicate by event id.
    """
    async with sessions.begin() as session:
        # SKIP LOCKED lets several relays run side by side without publishing the same row twice.
        # The rows stay locked while we publish, hence the small batch and the publish timeout.
        events = await session.scalars(
            select(OutboxEvent)
            .where(OutboxEvent.published_at.is_(None))
            .order_by(OutboxEvent.created_at)
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        )
        published = 0
        for event in events:
            try:
                await publish(event)
            except Exception as exc:
                # Keep what was already confirmed; the rest stays unpublished for the next run.
                # Stop at the first failure: with the broker down every other publish would fail too.
                logger.warning(f"event {event.id} not published, will retry: {exc!r}")
                break
            event.published_at = func.now()
            published += 1
            logger.info(f"event {event.id} published as {event.event_type}")
        return published


async def run_relay(sessions: Sessions, publish: Publish, *, batch_size: int, poll_interval: float) -> None:
    """Drain the outbox forever."""
    while True:
        try:
            published = await publish_pending(sessions, publish, batch_size=batch_size)
        except Exception:
            # The loop must survive anything (e.g. Postgres restarting): a dead relay is a
            # silently growing outbox while the worker still looks healthy.
            logger.exception("outbox relay iteration failed")
            published = 0
        if published < batch_size:
            await asyncio.sleep(poll_interval)
