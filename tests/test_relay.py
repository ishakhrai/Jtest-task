from httpx import AsyncClient

from app.db import Sessions
from app.visits.models import OutboxEvent
from app.visits.outbox import publish_pending
from tests.conftest import create_visit, unpublished_count


async def test_event_stays_in_the_outbox_until_the_broker_takes_it(client: AsyncClient, sessions: Sessions) -> None:
    visit_id = await create_visit(client)
    sent: list[OutboxEvent] = []

    async def broker_down(event: OutboxEvent) -> None:
        raise ConnectionError("broker is down")

    async def broker_up(event: OutboxEvent) -> None:
        sent.append(event)

    # The broker plays no part in completing a visit.
    assert (await client.post(f"/api/visits/{visit_id}/complete")).status_code == 200

    assert await publish_pending(sessions, broker_down, batch_size=10) == 0
    assert await unpublished_count(sessions) == 1

    assert await publish_pending(sessions, broker_up, batch_size=10) == 1
    assert await unpublished_count(sessions) == 0
    assert [event.payload["visit_id"] for event in sent] == [str(visit_id)]

    # Nothing is published twice.
    assert await publish_pending(sessions, broker_up, batch_size=10) == 0
    assert len(sent) == 1


async def test_a_failed_publish_keeps_the_events_already_sent(client: AsyncClient, sessions: Sessions) -> None:
    for _ in range(3):
        await client.post(f"/api/visits/{await create_visit(client)}/complete")
    sent: list[OutboxEvent] = []

    async def fails_on_second(event: OutboxEvent) -> None:
        if sent:
            raise ConnectionError("broker went down")
        sent.append(event)

    assert await publish_pending(sessions, fails_on_second, batch_size=10) == 1
    assert await unpublished_count(sessions) == 2
