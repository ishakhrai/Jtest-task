"""Tests run against a real Postgres and RabbitMQ (testcontainers): the guarantees under test are
row locks, unique indexes and broker confirms, which no fake reproduces."""

import os
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID

import pytest
from alembic import command
from alembic.config import Config
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine
from testcontainers.community.postgres import PostgresContainer
from testcontainers.community.rabbitmq import RabbitMqContainer

if TYPE_CHECKING:
    from app.db import Sessions

postgres = PostgresContainer("postgres:17-alpine", driver="asyncpg")
rabbitmq = RabbitMqContainer("rabbitmq:4.3-alpine")


def pytest_configure(config: pytest.Config) -> None:
    # Before collection: app.config reads the environment on first import, which is why the
    # fixtures below import the app lazily while test modules import it at the top.
    postgres.start()
    rabbitmq.start()
    os.environ["DB__HOST"] = postgres.get_container_host_ip()
    os.environ["DB__PORT"] = str(postgres.get_exposed_port(5432))
    os.environ["DB__NAME"] = postgres.dbname
    os.environ["DB__USER"] = postgres.username
    os.environ["DB__PASSWORD"] = postgres.password
    os.environ["RABBITMQ__URL"] = (
        f"amqp://guest:guest@{rabbitmq.get_container_host_ip()}:{rabbitmq.get_exposed_port(5672)}/"
    )
    os.environ["OUTBOX__POLL_INTERVAL"] = "0.05"
    os.environ["BILLING__RETRY_DELAY"] = "0"
    command.upgrade(Config("alembic.ini"), "head")


def pytest_unconfigure(config: pytest.Config) -> None:
    rabbitmq.stop()
    postgres.stop()


@pytest.fixture(scope="session")
async def engine() -> AsyncGenerator[AsyncEngine]:
    from app.db import make_engine

    engine = make_engine()
    yield engine
    await engine.dispose()


@pytest.fixture(scope="session")
def sessions(engine: AsyncEngine) -> Sessions:
    from app.db import make_sessions

    return make_sessions(engine)


@pytest.fixture(autouse=True)
async def clean_db(engine: AsyncEngine) -> AsyncGenerator[None]:
    yield
    async with engine.begin() as conn:
        await conn.execute(text("TRUNCATE visits.visits, visits.outbox, billing.billing_records"))


@pytest.fixture
async def client(engine: AsyncEngine) -> AsyncGenerator[AsyncClient]:
    from app.factory import create_app

    async with AsyncClient(transport=ASGITransport(app=create_app(engine)), base_url="http://test") as client:
        yield client


async def create_visit(
    client: AsyncClient, *, status: str = "in_progress", hours: float = 2, rate: str = "25.00"
) -> UUID:
    start = datetime(2026, 12, 1, 9, tzinfo=UTC)
    body = {
        "start_date_time": start.isoformat(),
        "end_date_time": (start + timedelta(hours=hours)).isoformat(),
        "description": "Morning care",
        "rate": rate,
        "status": status,
    }
    response = await client.post("/api/visits", json=body)
    assert response.status_code == 201, response.text
    return UUID(response.json()["id"])


async def unpublished_count(sessions: Sessions) -> int:
    from app.visits.models import OutboxEvent

    async with sessions() as session:
        count = await session.scalar(
            select(func.count()).select_from(OutboxEvent).where(OutboxEvent.published_at.is_(None))
        )
    return count or 0
