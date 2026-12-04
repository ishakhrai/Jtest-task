"""Visits use cases. They run inside the caller's transaction and never commit."""

import logging
from datetime import UTC, datetime
from uuid import UUID, uuid7

from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.visits.events import VisitCompleted
from app.visits.models import OutboxEvent, Visit, VisitStatus

logger = logging.getLogger(__name__)


class VisitNotFound(Exception):
    pass


class VisitNotCompletable(Exception):
    def __init__(self, status: VisitStatus) -> None:
        super().__init__(f"a visit in status '{status}' cannot be completed")


async def get_visit(session: AsyncSession, visit_id: UUID) -> Visit:
    visit = await session.get(Visit, visit_id)
    if visit is None:
        raise VisitNotFound
    return visit


async def complete_visit(session: AsyncSession, visit_id: UUID) -> Visit:
    """Complete an in-progress visit and record VisitCompleted in the same transaction.

    Completing a visit that is already completed is a no-op, so a client may retry safely.
    Raises VisitNotFound, VisitNotCompletable.
    """
    now = datetime.now(UTC)
    # The status check and the change are one statement. Of two concurrent requests the second
    # blocks on the row lock, re-checks the WHERE after the first commits (READ COMMITTED) and
    # matches nothing, so exactly one request ever writes the event.
    visit: Visit | None = await session.scalar(
        update(Visit)
        .where(Visit.id == visit_id, Visit.status == VisitStatus.IN_PROGRESS)
        .values(status=VisitStatus.COMPLETED, completed_at=now)
        .returning(Visit)
    )
    if visit is None:
        visit = await get_visit(session, visit_id)
        if visit.status != VisitStatus.COMPLETED:
            raise VisitNotCompletable(visit.status)
        return visit

    event = VisitCompleted(
        event_id=uuid7(),
        visit_id=visit.id,
        start_date_time=visit.start_date_time,
        end_date_time=visit.end_date_time,
        rate=visit.rate,
        occurred_at=now,
    )
    # mode="json": the rate goes out as a string, never a float.
    session.add(
        OutboxEvent(
            id=event.event_id,
            event_type=settings.rabbitmq.visit_completed_key,
            payload=event.model_dump(mode="json"),
        )
    )
    logger.info(f"visit {visit.id} completed, event {event.event_id}")
    return visit
