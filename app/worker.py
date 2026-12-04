"""The worker process: the Visits outbox relay and the Billing consumer. Run: `python -m app.worker`."""

import asyncio
import contextlib
import logging

from faststream import AckPolicy, FastStream
from faststream.rabbit import Channel, RabbitBroker
from sqlalchemy.ext.asyncio import AsyncEngine

from app.billing import consumer as billing
from app.config import settings
from app.db import make_engine, make_sessions
from app.logging import setup_logging
from app.visits import outbox


def make_broker() -> RabbitBroker:
    return RabbitBroker(
        settings.rabbitmq.url.get_secret_value(),
        # Our logger, so the lines get our format; per-message Received / Processed only at DEBUG,
        # the consumer logs what happened to each event itself.
        logger=logging.getLogger("faststream.rabbit"),
        log_level=logging.DEBUG,
        default_channel=Channel(
            # Billing handles one event at a time, so its retry delay paces the whole queue.
            prefetch_count=1,
            # An unroutable message raises instead of vanishing, so the relay leaves it unpublished.
            on_return_raises=True,
        ),
    )


def create_worker(engine: AsyncEngine | None = None, broker: RabbitBroker | None = None) -> FastStream:
    engine = engine or make_engine()
    broker = broker or make_broker()
    sessions = make_sessions(engine)

    visit_completed = billing.VisitCompletedConsumer(
        sessions,
        max_attempts=settings.billing.max_attempts,
        attempt_timeout=settings.billing.attempt_timeout,
        retry_delay=settings.billing.retry_delay,
    )
    # Acked after the handler returns, i.e. after its commit. An exception dead-letters the message,
    # except NackMessage, which puts it back in the queue.
    broker.subscriber(billing.QUEUE, billing.EXCHANGE, ack_policy=AckPolicy.REJECT_ON_ERROR)(visit_completed.on_message)

    worker = FastStream(broker)
    relay: asyncio.Task[None] | None = None

    @worker.after_startup
    async def start() -> None:
        nonlocal relay
        await broker.declare_exchange(outbox.EXCHANGE)
        await broker.declare_queue(billing.DEAD_LETTER_QUEUE)
        relay = asyncio.create_task(
            outbox.run_relay(
                sessions,
                outbox.rabbit_publisher(broker, timeout=settings.outbox.publish_timeout),
                batch_size=settings.outbox.batch_size,
                poll_interval=settings.outbox.poll_interval,
            )
        )

    @worker.on_shutdown
    async def stop() -> None:
        if relay is not None:
            relay.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await relay

    @worker.after_shutdown
    async def close() -> None:
        await engine.dispose()

    return worker


if __name__ == "__main__":
    setup_logging()
    asyncio.run(create_worker().run())
