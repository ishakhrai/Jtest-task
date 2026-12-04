from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid7

from sqlalchemy import CheckConstraint, DateTime, Enum, Index, MetaData, Numeric, Text, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    metadata = MetaData(schema="visits")


class VisitStatus(StrEnum):
    SCHEDULED = "scheduled"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    CANCELED = "canceled"
    MISSED = "missed"


class Visit(Base):
    __tablename__ = "visits"
    __table_args__ = (
        CheckConstraint(
            "status IN ('scheduled', 'in_progress', 'completed', 'canceled', 'missed')", name="visits_status_check"
        ),
        # A positive length and a non-negative rate; the bounds on dates and on the rate are in the HTTP schema.
        CheckConstraint("end_date_time > start_date_time", name="visits_period_check"),
        CheckConstraint("rate >= 0", name="visits_rate_check"),
        # status and completed_at always agree. (That a completed visit has its event is the transaction's job.)
        CheckConstraint("(status = 'completed') = (completed_at IS NOT NULL)", name="visits_completed_at_check"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid7)
    start_date_time: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    end_date_time: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    description: Mapped[str] = mapped_column(Text)
    rate: Mapped[Decimal] = mapped_column(Numeric(10, 2))  # per hour
    # Stored as varchar + CHECK: no Postgres enum type to manage.
    status: Mapped[VisitStatus] = mapped_column(
        Enum(VisitStatus, native_enum=False, values_callable=lambda e: [m.value for m in e]),
        default=VisitStatus.SCHEDULED,
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class OutboxEvent(Base):
    """An event written in the same transaction as the state change it describes."""

    __tablename__ = "outbox"
    __table_args__ = (
        # The relay only ever looks for unpublished rows: the index holds the backlog, not the whole table.
        Index("outbox_unpublished_idx", "created_at", postgresql_where="published_at IS NULL"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid7)  # the event id consumers de-duplicate by
    event_type: Mapped[str] = mapped_column(Text)  # used as the routing key
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
