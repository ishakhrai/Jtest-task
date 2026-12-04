"""Billing rules. They run inside the caller's transaction and never commit."""

from datetime import datetime, timedelta
from decimal import Decimal
from uuid import UUID

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.billing.events import VisitCompleted
from app.billing.models import BillingRecord, BillingStatus

MICROSECONDS_PER_HOUR = 3_600_000_000


def billable_amount(start: datetime, end: datetime, rate: Decimal) -> Decimal:
    """rate x hours, rounded half up to cents."""
    # In integers (cents x microseconds): dividing first rounds the hours and can lose an exact half cent.
    cents, rest = divmod(int(rate * 100) * ((end - start) // timedelta(microseconds=1)), MICROSECONDS_PER_HOUR)
    return Decimal(cents + (rest * 2 >= MICROSECONDS_PER_HOUR)).scaleb(-2)


async def record_visit_completed(session: AsyncSession, event: VisitCompleted) -> UUID | None:
    """Create the billing record for a completed visit; returns its id, or None if it was already billed."""
    # No conflict target: either unique constraint (event_id, active visit_id) makes it a no-op.
    # A concurrent duplicate blocks on the index until the first insert commits, then does nothing.
    record_id: UUID | None = await session.scalar(
        insert(BillingRecord)
        .values(
            visit_id=event.visit_id,
            event_id=event.event_id,
            amount=billable_amount(event.start_date_time, event.end_date_time, event.rate),
            status=BillingStatus.CREATED,
        )
        .on_conflict_do_nothing()
        .returning(BillingRecord.id)
    )
    return record_id
