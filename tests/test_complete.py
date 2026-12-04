import asyncio
from uuid import uuid7

import pytest
from httpx import AsyncClient
from sqlalchemy import select

from app.config import settings
from app.db import Sessions
from app.visits.models import OutboxEvent
from tests.conftest import create_visit


async def outbox_events(sessions: Sessions) -> list[OutboxEvent]:
    async with sessions() as session:
        return list(await session.scalars(select(OutboxEvent)))


async def test_complete_marks_the_visit_and_records_the_event(client: AsyncClient, sessions: Sessions) -> None:
    visit_id = await create_visit(client, rate="25.50")

    response = await client.post(f"/api/visits/{visit_id}/complete")

    assert response.status_code == 200
    assert response.json()["status"] == "completed"
    assert response.json()["completed_at"] is not None
    [event] = await outbox_events(sessions)
    assert event.event_type == settings.rabbitmq.visit_completed_key
    assert event.published_at is None
    assert event.payload["event_id"] == str(event.id)
    assert event.payload["visit_id"] == str(visit_id)
    assert event.payload["rate"] == "25.50"


async def test_completing_twice_is_a_noop(client: AsyncClient, sessions: Sessions) -> None:
    visit_id = await create_visit(client)

    first = await client.post(f"/api/visits/{visit_id}/complete")
    second = await client.post(f"/api/visits/{visit_id}/complete")

    assert second.status_code == 200
    assert second.json() == first.json()
    assert len(await outbox_events(sessions)) == 1


async def test_concurrent_completes_record_one_event(client: AsyncClient, sessions: Sessions) -> None:
    visit_id = await create_visit(client)

    # Each request runs on its own pooled connection, so they really race for the row.
    responses = await asyncio.gather(*(client.post(f"/api/visits/{visit_id}/complete") for _ in range(10)))

    assert [r.status_code for r in responses] == [200] * 10
    assert len(await outbox_events(sessions)) == 1


@pytest.mark.parametrize("status", ["scheduled", "canceled", "missed"])
async def test_only_a_visit_in_progress_can_be_completed(client: AsyncClient, sessions: Sessions, status: str) -> None:
    visit_id = await create_visit(client, status=status)

    response = await client.post(f"/api/visits/{visit_id}/complete")

    assert response.status_code == 409
    assert (await client.get(f"/api/visits/{visit_id}")).json()["status"] == status
    assert await outbox_events(sessions) == []


async def test_unknown_visit_is_404(client: AsyncClient) -> None:
    response = await client.post(f"/api/visits/{uuid7()}/complete")

    assert response.status_code == 404


async def test_created_visit_answers_the_rate_as_stored(client: AsyncClient) -> None:
    body = {"start_date_time": "2026-12-01T09:00:00Z", "end_date_time": "2026-12-01T10:00:00Z", "rate": "24.1"}

    created = (await client.post("/api/visits", json=body)).json()

    assert created["rate"] == "24.10"
    assert (await client.get(f"/api/visits/{created['id']}")).json()["rate"] == "24.10"


async def test_a_visit_cannot_be_created_completed(client: AsyncClient) -> None:
    body = {
        "start_date_time": "2026-12-01T09:00:00Z",
        "end_date_time": "2026-12-01T10:00:00Z",
        "rate": "10.00",
        "status": "completed",
    }

    assert (await client.post("/api/visits", json=body)).status_code == 422


@pytest.mark.parametrize("start", ["0001-01-01T00:00:00Z", "1969-12-31T23:59:59Z"])
async def test_visit_before_the_supported_dates_is_refused(client: AsyncClient, start: str) -> None:
    body = {"start_date_time": start, "end_date_time": "2026-12-01T10:00:00Z", "rate": "25.00"}

    response = await client.post("/api/visits", json=body)

    assert response.status_code == 422


async def test_description_postgres_cannot_store_is_refused(client: AsyncClient) -> None:
    body = {
        "start_date_time": "2026-12-01T09:00:00Z",
        "end_date_time": "2026-12-01T10:00:00Z",
        "rate": "25.00",
        "description": "care\x00notes",
    }

    assert (await client.post("/api/visits", json=body)).status_code == 422
