from typing import Any
from uuid import UUID

from fastapi import APIRouter, status

from app.db import SessionDep
from app.visits import service
from app.visits.models import Visit
from app.visits.schemas import ErrorOut, VisitIn, VisitOut

router = APIRouter(prefix="/visits", tags=["visits"])

NOT_FOUND: dict[int | str, dict[str, Any]] = {status.HTTP_404_NOT_FOUND: {"model": ErrorOut}}
CONFLICT: dict[int | str, dict[str, Any]] = {status.HTTP_409_CONFLICT: {"model": ErrorOut}}


@router.post("", status_code=status.HTTP_201_CREATED, response_model=VisitOut)
async def create_visit(body: VisitIn, session: SessionDep) -> Visit:
    visit = Visit(**body.model_dump())
    async with session.begin():
        session.add(visit)
    return visit


@router.get("/{visit_id}", response_model=VisitOut, responses=NOT_FOUND)
async def get_visit(visit_id: UUID, session: SessionDep) -> Visit:
    return await service.get_visit(session, visit_id)


@router.post(
    "/{visit_id}/complete",
    response_model=VisitOut,
    responses=NOT_FOUND | CONFLICT,
    summary="Complete an in-progress visit",
    description="Idempotent: completing an already completed visit returns it unchanged. "
    "The billing record is created asynchronously.",
)
async def complete_visit(visit_id: UUID, session: SessionDep) -> Visit:
    async with session.begin():
        return await service.complete_visit(session, visit_id)
