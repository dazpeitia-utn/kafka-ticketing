from alembic import context
from sqlalchemy import create_engine, pool

from ticketing.adapters.outbound.db.tables import metadata
from ticketing.infrastructure.config import DatabaseSettings


def run_migrations() -> None:
    # Tests set the URL on the config. Everyone else uses DATABASE_URL.
    url = context.config.get_main_option("sqlalchemy.url")
    if url is None:
        url = DatabaseSettings().url.get_secret_value()
    engine = create_engine(url, poolclass=pool.NullPool)
    with engine.connect() as connection:
        context.configure(connection=connection, target_metadata=metadata)
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    raise SystemExit("offline migrations are not supported")
run_migrations()
