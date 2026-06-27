"""Alembic environment for zeitq.

Reads the database URL from ``ZEITQ_DATABASE_URL`` (falling back to
``sqlalchemy.url`` in alembic.ini) and targets :data:`zeitq.db.base.Base`
metadata. Runs migrations with an async engine so no synchronous driver
(psycopg2) is required.
"""

import asyncio
import os

from alembic import context
from sqlalchemy.ext.asyncio import create_async_engine

from zeitq.db.base import SCHEMA, Base
from zeitq.db.engine import make_async_url

# Import models so their tables are registered on Base.metadata.
from zeitq.db import models  # noqa: F401

config = context.config

target_metadata = Base.metadata


def _database_url() -> str:
    url = os.getenv("ZEITQ_DATABASE_URL") or config.get_main_option("sqlalchemy.url")
    if not url:
        raise RuntimeError(
            "No database URL configured. Set ZEITQ_DATABASE_URL or sqlalchemy.url."
        )
    return make_async_url(url)


def run_migrations_offline() -> None:
    context.configure(
        url=_database_url(),
        target_metadata=target_metadata,
        literal_binds=True,
        include_schemas=True,
        version_table_schema=SCHEMA,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def _do_run_migrations(connection) -> None:
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        include_schemas=True,
        version_table_schema=SCHEMA,
    )
    with context.begin_transaction():
        context.run_migrations()


async def run_migrations_online() -> None:
    engine = create_async_engine(_database_url(), pool_pre_ping=True)
    async with engine.connect() as connection:
        await connection.run_sync(_do_run_migrations)
    await engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    asyncio.run(run_migrations_online())
