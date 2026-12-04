from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine

from app.db import make_engine, make_sessions
from app.logging import setup_logging
from app.middleware import add_request_log
from app.routers import add_routers
from app.visits.errors import add_error_handlers


def create_app(engine: AsyncEngine | None = None) -> FastAPI:
    """Build the HTTP application. It never connects to the broker, so a broker outage cannot stop it."""
    engine = engine or make_engine()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        setup_logging()  # here and not at import: uvicorn configures its loggers after importing the app
        yield
        await engine.dispose()

    app = FastAPI(title="Visits & Billing", lifespan=lifespan)
    app.state.sessions = make_sessions(engine)
    add_routers(app)
    add_error_handlers(app)
    add_request_log(app)
    return app
