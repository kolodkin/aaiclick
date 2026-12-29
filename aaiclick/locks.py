"""
aaiclick.locks - Cross-process insert serialization for shared CH tables.

This module exposes ``table_insert_lock(advisory_id)``, a per-table session-
level PostgreSQL advisory lock taken around the CH INSERT. Concurrent
workers inserting into the same shared ClickHouse table need this to keep
each INSERT's rows from interleaving with another worker's. In local mode
(chdb + SQLite) it is a no-op — chdb's single-process constraint already
prevents the race.

The ``advisory_id`` is the 64-bit Snowflake stored on
``table_context_refs.advisory_id`` and minted once per table_name by
``OrchLifecycleHandler``'s INCREF handler. ``load_advisory_id(table_name)``
looks it up from SQL (cached per-process by table_name).
"""

from __future__ import annotations

import secrets
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import text

from .backend import is_distributed
from .uuid7 import NIL_ID

# Sentinel context_id for "lock-only" registrations of persistent tables
# (p_*) that bypass the regular incref/decref lifecycle. Real context IDs
# are positive Snowflake values; a negative value cannot be produced by
# any legitimate code path. The background cleanup query already excludes
# p_* tables, so this row is inert.
_LOCK_ONLY_CONTEXT_ID = NIL_ID

# Per-process cache: table_name -> advisory_id. Safe because advisory_id
# never changes for a table's lifetime; entries become stale only after the
# table is dropped, in which case nothing else uses the lock anyway.
_advisory_id_cache: dict[str, int] = {}


async def lookup_advisory_id(session, table_name: str) -> int | None:
    """Return the advisory_id bound to ``table_name``, or None if unregistered.

    In distributed mode, first acquires a transient
    ``pg_advisory_xact_lock(hashtext(table_name))`` so two concurrent callers
    cannot bind different advisory_ids to the same table_name. The caller
    decides how to handle None (mint + INSERT, sentinel, etc.).
    """
    if is_distributed():
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:n))"),
            {"n": table_name},
        )
    return (
        await session.execute(
            text("SELECT advisory_id FROM table_context_refs WHERE table_name = :n LIMIT 1"),
            {"n": table_name},
        )
    ).scalar_one_or_none()


async def load_advisory_id(table_name: str) -> int | None:
    """Return the advisory_id bound to ``table_name`` in table_context_refs.

    For tables registered through the regular incref path (temp ``t_*``
    tables), the advisory_id is read directly. For persistent tables
    (``p_*``) — which bypass incref — this function mints a fresh
    advisory_id and inserts a sentinel row on first call.

    Returns None only when there is no active orch_context (e.g. ad-hoc
    operations outside the orchestration layer); the caller should treat
    that as "no lock needed".

    Cached per-process by table_name once read.
    """
    cached = _advisory_id_cache.get(table_name)
    if cached is not None:
        return cached

    # Lazy import — aaiclick.orchestration.sql_context pulls in the
    # orchestration package, which transitively imports object_context. Top-
    # level import here would create a cycle.
    from .orchestration.sql_context import _sql_engine_var, get_sql_session  # noqa: PLC0415

    if _sql_engine_var.get() is None:
        return None

    async with get_sql_session() as session:
        existing = await lookup_advisory_id(session, table_name)

        if existing is not None:
            advisory_id = existing
        else:
            advisory_id = secrets.randbits(63)
            await session.execute(
                text(
                    "INSERT INTO table_context_refs "
                    "(table_name, context_id, advisory_id) "
                    "VALUES (:n, :c, :a) "
                    "ON CONFLICT (table_name, context_id) DO NOTHING"
                ),
                {"n": table_name, "c": _LOCK_ONLY_CONTEXT_ID, "a": advisory_id},
            )
            await session.commit()

    _advisory_id_cache[table_name] = advisory_id
    return advisory_id


@asynccontextmanager
async def table_insert_lock(advisory_id: int | None) -> AsyncIterator[None]:
    """Serialize concurrent inserts targeting the same advisory_id.

    Acquires a session-level PostgreSQL advisory lock on the given key for
    the lifetime of the ``async with`` block. PG releases session-level
    locks on backend disconnect, so a worker crash mid-INSERT cannot strand
    the lock.

    Yields immediately (no lock) when:
    - ``advisory_id`` is None — caller could not resolve a key.
    - ``is_distributed()`` is False — local mode is single-process.
    - No active orch_context — the SQL engine is not available.
    """
    if advisory_id is None or not is_distributed():
        yield
        return

    # Circular dep: orchestration imports the data package at import time.
    from .orchestration.sql_context import _sql_engine_var  # noqa: PLC0415

    engine = _sql_engine_var.get()
    if engine is None:
        yield
        return
    async with engine.connect() as conn:
        await conn.execute(text("SELECT pg_advisory_lock(:k)"), {"k": advisory_id})
        try:
            yield
        finally:
            await conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": advisory_id})
