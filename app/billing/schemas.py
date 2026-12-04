"""What crosses the HTTP API of Billing."""

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from app.billing.models import BillingStatus


class BillingRecordOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    visit_id: UUID
    amount: Decimal
    status: BillingStatus
    created_at: datetime


class BillingRecordPage(BaseModel):
    items: list[BillingRecordOut]
    total: int
