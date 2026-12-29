"""SQL connection context for orchestration.

Provides the SQL engine ContextVar and session accessor for the orchestration layer,
analogous to ch_client.py for ClickHouse.

The engine is set by orch_context() and accessed via get_sql_session().
"""

from __future__ import annotations

import sqlite3
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar

from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

_sql_engine_var: ContextVar[AsyncEngine | None] = ContextVar("sql_engine", default=None)

# SQLite stores a Uuid column as 32 hex characters. A raw ``text()`` statement
# has no column type to convert its parameters, so teach the driver the same
# spelling. Process-wide by nature: sqlite3 keeps one adapter table.
sqlite3.register_adapter(uuid.UUID, lambda value: value.hex)


def _enable_sqlite_foreign_keys(dbapi_connection, _record) -> None:
    cursor = dbapi_connection.cursor()
    cursor.execute("PRAGMA foreign_keys=ON")
    # WAL: a commit no longer waits for readers to finish, so a writer and a
    # read-then-write session (shutdown vs a background pass) cannot deadlock
    # into "database is locked" after the busy timeout.
    cursor.execute("PRAGMA journal_mode=WAL")
    cursor.close()


def _rollback_discarded_sqlite(dbapi_connection, _record, _exception) -> None:
    """Roll back a connection SQLAlchemy is discarding (a cancel landed inside
    a DBAPI call). SQLite only closes it once the interrupted query's cursor is
    garbage collected; until then its open transaction holds the write lock."""
    with suppress(Exception):
        dbapi_connection.rollback()


def create_sql_engine(url: str) -> AsyncEngine:
    """Async engine for ``url``; on SQLite, turns on ``PRAGMA foreign_keys`` and
    WAL per connection, and rolls back connections discarded mid-transaction."""
    engine = create_async_engine(url, echo=False)
    if engine.dialect.name == "sqlite":
        event.listen(engine.sync_engine, "connect", _enable_sqlite_foreign_keys)
        event.listen(engine.sync_engine, "invalidate", _rollback_discarded_sqlite)
    return engine


@asynccontextmanager
async def get_sql_session() -> AsyncIterator[AsyncSession]:
    """Yield an AsyncSession from the active orchestration context engine."""
    engine = _sql_engine_var.get()
    if engine is None:
        raise RuntimeError("No active orch_context — use 'async with orch_context()'")
    async with AsyncSession(engine, expire_on_commit=False) as session:
        yield session
