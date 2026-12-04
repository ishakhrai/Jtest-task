"""What Visits publishes. The payload is the contract with consumers; the exchange and key names are settings."""

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel


class VisitCompleted(BaseModel):
    """Carries everything a consumer needs: nobody may read visits.visits."""

    event_id: UUID
    visit_id: UUID
    start_date_time: datetime
    end_date_time: datetime
    rate: Decimal
    occurred_at: datetime
