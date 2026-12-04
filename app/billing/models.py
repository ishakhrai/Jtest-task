from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from uuid import UUID, uuid7

from sqlalchemy import CheckConstraint, DateTime, Enum, Index, MetaData, Numeric, UniqueConstraint, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    metadata = MetaData(schema="billing")


class BillingStatus(StrEnum):
    CREATED = "created"
    REVERSED = "reversed"


class BillingRecord(Base):
    __tablename__ = "billing_records"
    __table_args__ = (
        CheckConstraint("status IN ('created', 'reversed')", name="billing_records_status_check"),
        # De-duplication: one record per event, for good (a reversed record still blocks a replay).
        UniqueConstraint("event_id", name="billing_records_event_id_key"),
        # One active billing record per visit.
        Index("billing_records_active_visit_key", "visit_id", unique=True, postgresql_where="status = 'created'"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid7)
    visit_id: Mapped[UUID]  # no foreign key: the visit belongs to another module
    event_id: Mapped[UUID]  # the event this record was created from
    # Wide enough for any event the model accepts: rate < 10^8, and no period is longer than ~10^8 hours.
    amount: Mapped[Decimal] = mapped_column(Numeric(20, 2))
    status: Mapped[BillingStatus] = mapped_column(
        Enum(BillingStatus, native_enum=False, values_callable=lambda e: [m.value for m in e]),
        default=BillingStatus.CREATED,
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
