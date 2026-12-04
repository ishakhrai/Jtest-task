import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import Connection
from sqlalchemy.ext.asyncio import create_async_engine

from app.billing.models import Base as BillingBase
from app.config import settings
from app.visits.models import Base as VisitsBase

if context.config.config_file_name:
    fileConfig(context.config.config_file_name, disable_existing_loggers=False)


async def run() -> None:
    engine = create_async_engine(settings.db.url)
    async with engine.connect() as connection:
        await connection.run_sync(_migrate)
    await engine.dispose()


def _migrate(connection: Connection) -> None:
    # Both modules' models, so `alembic revision --autogenerate` and `alembic check` see every table.
    context.configure(
        connection=connection,
        target_metadata=[VisitsBase.metadata, BillingBase.metadata],
        include_schemas=True,
    )
    with context.begin_transaction():
        context.run_migrations()


asyncio.run(run())
