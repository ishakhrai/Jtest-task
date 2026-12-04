from collections.abc import AsyncGenerator
from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings

type Sessions = async_sessionmaker[AsyncSession]


def make_engine() -> AsyncEngine:
    # Nothing connects here: the pool opens connections on first use.
    return create_async_engine(
        settings.db.url,
        pool_size=settings.db.pool_size,
        pool_pre_ping=True,
        connect_args={"command_timeout": settings.db.command_timeout},
    )


def make_sessions(engine: AsyncEngine) -> Sessions:
    return async_sessionmaker(engine, expire_on_commit=False)


async def get_session(request: Request) -> AsyncGenerator[AsyncSession]:
    sessions: Sessions = request.app.state.sessions
    async with sessions() as session:
        yield session


# The handler opens the transaction itself (`async with session.begin()`), so the commit
# happens before the response is sent, not when the dependency is torn down after it.
SessionDep = Annotated[AsyncSession, Depends(get_session)]
