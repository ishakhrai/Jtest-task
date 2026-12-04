from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

from app.visits.service import VisitNotCompletable, VisitNotFound


def add_error_handlers(app: FastAPI) -> None:
    """Map the errors of Visits to HTTP answers."""

    @app.exception_handler(VisitNotFound)
    async def _not_found(request: Request, exc: VisitNotFound) -> JSONResponse:
        return JSONResponse({"detail": "visit not found"}, status.HTTP_404_NOT_FOUND)

    @app.exception_handler(VisitNotCompletable)
    async def _not_completable(request: Request, exc: VisitNotCompletable) -> JSONResponse:
        return JSONResponse({"detail": str(exc)}, status.HTTP_409_CONFLICT)
