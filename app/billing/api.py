from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query
from sqlalchemy import func, select

from app.billing.models import BillingRecord
from app.billing.schemas import BillingRecordOut, BillingRecordPage
from app.config import settings
from app.db import SessionDep

router = APIRouter(prefix="/billing-records", tags=["billing"])


@router.get("")
async def list_billing_records(
    session: SessionDep,
    visit_id: UUID | None = None,
    limit: Annotated[int, Query(ge=1, le=settings.api.max_page_size)] = min(50, settings.api.max_page_size),
    offset: Annotated[int, Query(ge=0)] = 0,
) -> BillingRecordPage:
    where = [] if visit_id is None else [BillingRecord.visit_id == visit_id]
    total = await session.scalar(select(func.count()).select_from(BillingRecord).where(*where))
    records = await session.scalars(
        select(BillingRecord)
        .where(*where)
        .order_by(BillingRecord.created_at, BillingRecord.id)
        .limit(limit)
        .offset(offset)
    )
    return BillingRecordPage(items=[BillingRecordOut.model_validate(r) for r in records], total=total or 0)
