from fastapi import APIRouter, FastAPI
from fastapi.responses import RedirectResponse

from app.billing.api import router as billing_router
from app.visits.api import router as visits_router


def add_routers(app: FastAPI) -> None:
    """Every HTTP route of the application is mounted here."""
    api = APIRouter()
    api.include_router(visits_router)
    api.include_router(billing_router)
    app.include_router(api, prefix="/api")

    # Liveness only: it must not fail when Postgres blips, or a healthy process gets restarted.
    @app.get("/health", tags=["service"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/", include_in_schema=False)
    async def root() -> RedirectResponse:
        return RedirectResponse("/docs")
