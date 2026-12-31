"""
aaiclick.oplog.models - startup entry point for the internal ClickHouse
schema (``operation_log``), driven by the migration runner
in ``aaiclick.oplog.migrate``. DDL lives in ``aaiclick/oplog/migrations/``.

See docs/architecture/data_model.md — "operation_log (ClickHouse)".
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from functools import lru_cache
from pathlib import Path

from aaiclick.backend import get_chdb_data_path, internal_db, is_chdb, is_local
from aaiclick.data.object_context import ChClient
from aaiclick.data.sql_utils import quote_sql_literal

from .migrate import ch_pending, ch_upgrade

try:
    import fcntl
except ImportError:
    # Windows: chdb does not run there, so no local task processes share a data directory.
    fcntl = None  # type: ignore[assignment]

INTERNAL_TABLES = ("operation_log",)


@lru_cache(maxsize=1)
def _schema_cache() -> dict[str, dict[str, str]]:
    """Process-wide store for column types read from ``system.columns``.

    ``lru_cache`` cannot wrap the async reader itself, so it holds the
    mutable store instead — same once-per-process semantics, and
    ``cache_clear()`` resets it (used by ``aaiclick.testing`` between tests).
    """
    return {}


def clear_schema_cache() -> None:
    """Drop the cached column types so the next read hits ``system.columns``."""
    _schema_cache.cache_clear()


async def get_column_types(ch_client: ChClient, table: str) -> dict[str, str]:
    """Column name → ClickHouse type for an internal table, in schema order.

    Reads ``system.columns`` once per process (all internal tables in one
    query) and serves every later call from the cache. The tables must
    exist — call after ``init_oplog_tables``.
    """
    cache = _schema_cache()
    if set(cache) != set(INTERNAL_TABLES):
        tables_in = ", ".join(f"'{t}'" for t in INTERNAL_TABLES)
        result = await ch_client.query(
            f"SELECT table, name, type FROM system.columns"
            f" WHERE database = {quote_sql_literal(internal_db())} AND table IN ({tables_in})"
            f" ORDER BY table, position"
        )
        for table_name, column, ch_type in result.result_rows:
            cache.setdefault(table_name, {})[column] = ch_type
    if table not in cache:
        raise RuntimeError(f"No columns found for ClickHouse table '{table}' — run init_oplog_tables first.")
    return cache[table]


@asynccontextmanager
async def _local_migration_lock() -> AsyncIterator[None]:
    """A file lock beside the chdb data directory, held across processes.

    Only an on-disk chdb is shared between task processes. Taken in a thread:
    a second holder in this process must wait for the first without blocking
    the event loop the first one needs.
    """
    data_path = get_chdb_data_path() if is_chdb() else ":memory:"
    if fcntl is None or data_path == ":memory:":
        yield
        return
    lock_path = Path(data_path.rstrip("/") + ".migrate.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("w") as lock_file:
        await asyncio.to_thread(fcntl.flock, lock_file, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock_file, fcntl.LOCK_UN)


async def init_oplog_tables(ch_client: ChClient) -> None:
    """Bring the internal CH schema up to date, or fail asking for a migrate.

    Local mode (SQLite) applies pending migrations directly —
    single-process, zero-ops, mirrors SQLite's create-on-setup. Distributed
    mode never writes: the operator runs ``aaiclick migrate upgrade``.
    The task processes of one local server start together, so they migrate
    one at a time.
    """
    if is_local():
        async with _local_migration_lock():
            await ch_upgrade(ch_client)
        return

    pending = await ch_pending(ch_client)
    if pending:
        raise RuntimeError(
            f"ClickHouse schema is behind (pending: {', '.join(pending)}). Run: aaiclick migrate upgrade"
        )
