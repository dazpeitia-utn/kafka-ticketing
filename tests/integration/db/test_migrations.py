from alembic import command
from sqlalchemy import create_engine, inspect

from ..conftest import alembic_config, temporary_database


def test_tables_match_the_migrations(database_url: str) -> None:
    command.check(alembic_config(database_url))


def test_migrations_can_be_reverted_and_reapplied(server_url: str) -> None:
    with temporary_database(server_url) as url:
        config = alembic_config(url)
        command.upgrade(config, "head")
        command.downgrade(config, "base")

        engine = create_engine(url)
        assert inspect(engine).get_table_names() == ["alembic_version"]
        engine.dispose()

        command.upgrade(config, "head")
