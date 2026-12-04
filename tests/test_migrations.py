from alembic import command
from alembic.config import Config


def test_migrations_match_the_models() -> None:
    # Raises on drift Alembic can detect (tables, columns, indexes, unique constraints; not CHECK expressions
    # or server defaults). conftest has already upgraded the database.
    command.check(Config("alembic.ini"))
