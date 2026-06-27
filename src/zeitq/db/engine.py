"""Async engine, session factory, and repo-factory helpers.

zeitq builds and owns its own async engine from a DSN (batteries-included), but
a host that already manages an engine can instead pass its own
``session_factory`` to :func:`make_repo_factory` and inject the resulting
``repo_factory`` into :class:`zeitq.SchedulerService`.
"""

from contextlib import asynccontextmanager
from typing import AsyncContextManager, Callable

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from .base import SCHEMA, Base
from .repository import ScheduledTaskRepository

# A ``RepoFactory`` is any callable returning an async context manager that
# yields a repository; tests substitute one yielding an in-memory fake.
RepoFactory = Callable[[], AsyncContextManager[ScheduledTaskRepository]]


def make_async_url(database_url: str) -> str:
    """Upgrade a plain ``postgresql://`` DSN to the asyncpg driver.

    Already-async URLs (containing ``+`` in the driver, e.g.
    ``postgresql+asyncpg://``) are returned unchanged.
    """
    driver, sep, rest = database_url.partition("://")
    if not sep:
        return database_url
    if "+" in driver:
        return database_url
    if driver == "postgresql" or driver == "postgres":
        return f"postgresql+asyncpg://{rest}"
    return database_url


def make_async_engine(database_url: str, **kwargs) -> AsyncEngine:
    """Create an async engine from a DSN, defaulting to safe pooling.

    Uses ``pool_pre_ping`` so stale connections are detected. Extra kwargs are
    forwarded to ``create_async_engine``.
    """
    kwargs.setdefault("pool_pre_ping", True)
    return create_async_engine(make_async_url(database_url), **kwargs)


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Build an ``async_sessionmaker`` bound to ``engine``."""
    return async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


def make_repo_factory(
    session_factory: async_sessionmaker[AsyncSession],
) -> RepoFactory:
    """Build a repo factory that yields a repository over a fresh session.

    Each call opens a short-lived session (closed on exit), which is the safe
    pattern for the scheduler's concurrent background loops.
    """

    @asynccontextmanager
    async def factory():
        async with session_factory() as session:
            yield ScheduledTaskRepository(session)

    return factory


async def create_all(engine: AsyncEngine) -> None:
    """Create the ``scheduler`` schema and all zeitq tables (non-Alembic setup).

    Convenience for tests/dev or projects not using Alembic. Creates the schema
    first (Postgres requires it to exist before tables are created in it), then
    issues ``Base.metadata.create_all`` which also creates the enum types and
    indexes. Safe to call repeatedly.
    """
    from sqlalchemy import text

    async with engine.begin() as conn:
        await conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))
        await conn.run_sync(Base.metadata.create_all)


__all__ = [
    "RepoFactory",
    "make_async_url",
    "make_async_engine",
    "create_session_factory",
    "make_repo_factory",
    "create_all",
]
