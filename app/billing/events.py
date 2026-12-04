"""What Billing consumes: its own model of the event, the modules share no code."""

from decimal import Decimal
from typing import Self
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field, model_validator


class VisitCompleted(BaseModel):
    """Billing's own view of the event: only the fields it uses, unknown ones are ignored."""

    event_id: UUID
    visit_id: UUID
    start_date_time: AwareDatetime
    end_date_time: AwareDatetime
    # The range Billing can price. Anything else is a malformed message: rejected before the handler, to the DLQ.
    rate: Decimal = Field(ge=0, max_digits=10, decimal_places=2)

    @model_validator(mode="after")
    def _ends_after_start(self) -> Self:
        if self.end_date_time <= self.start_date_time:
            raise ValueError("end_date_time must be after start_date_time")
        return self
