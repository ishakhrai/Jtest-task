"""What crosses the HTTP API of Visits: request validation and response shapes."""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Self
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from app.visits.models import VisitStatus

# A visit is a real appointment. The bounds also keep out the two instants asyncpg writes as
# -infinity / infinity (the first of year 1 and the last of year 9999), which do not survive the round trip to an event.
EARLIEST = datetime(1970, 1, 1, tzinfo=UTC)
LATEST = datetime(2100, 1, 1, tzinfo=UTC)


class VisitIn(BaseModel):
    start_date_time: AwareDatetime = Field(ge=EARLIEST, le=LATEST, examples=["2026-12-01T09:00:00Z"])
    end_date_time: AwareDatetime = Field(ge=EARLIEST, le=LATEST, examples=["2026-12-01T11:30:00Z"])
    # No NUL: Postgres cannot store it in text, the insert would fail with a 500.
    description: str = Field(default="", max_length=2000, pattern=r"^[^\x00]*$")
    rate: Decimal = Field(ge=0, max_digits=10, decimal_places=2, description="Per hour", examples=["24.00"])
    # Settable so a demo can create a visit that is already in progress.
    status: VisitStatus = Field(default=VisitStatus.SCHEDULED, examples=["in_progress"])

    @field_validator("status")
    @classmethod
    def _not_completed(cls, value: VisitStatus) -> VisitStatus:
        if value == VisitStatus.COMPLETED:
            # Only /complete makes a visit completed: it is what writes the event.
            raise ValueError("a visit cannot be created completed, use POST /api/visits/{id}/complete")
        return value

    @field_validator("rate")
    @classmethod
    def _to_cents(cls, value: Decimal) -> Decimal:
        # As Postgres will store it: "24.1" -> 24.10, "1E+2" -> 100.00, "-0" -> 0.00 (abs: the rate is never negative).
        return abs(value.quantize(Decimal("0.01")))

    @model_validator(mode="after")
    def _ends_after_start(self) -> Self:
        if self.end_date_time <= self.start_date_time:
            raise ValueError("end_date_time must be after start_date_time")
        return self


class VisitOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    start_date_time: datetime
    end_date_time: datetime
    description: str
    rate: Decimal
    status: VisitStatus
    completed_at: datetime | None


class ErrorOut(BaseModel):
    detail: str
