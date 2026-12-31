"""Local-mode worker startup/shutdown helper.

See docs/architecture/topology.md — "Topology".

Used by the FastAPI lifespan in ``aaiclick.server.app`` to start the
``BackgroundWorker`` and the execution workers for the
duration of a single local-mode server process.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from aaiclick.backend import get_local_execution_workers, has_clickhouse
from aaiclick.cli_renderers import render_setup_result
from aaiclick.internal_api.setup import (
    STALE_DB_REMEDY,
    is_setup_done,
    missing_local_tables,
    setup,
    stale_local_db_reason,
)
from aaiclick.oplog.models import init_oplog_tables

from .background import BackgroundWorker
from .execution import execution_worker_main_loop
from .execution.mp_worker import local_workers_main_loop
from .orch_context import get_ch_client, orch_context

# Seconds a stopping worker may take to finish its iteration before it is cancelled.
STOP_GRACE_S = 5.0


@asynccontextmanager
async def local_runtime() -> AsyncIterator[None]:
    """Run BackgroundWorker + the execution workers for the duration of the block.

    One worker runs its tasks in this process; several run each in a child.
    """
    workers = get_local_execution_workers()
    # The marker can outlive the database it vouches for — an interrupted setup
    # or a wiped data dir leaves it beside an empty local.db. Re-running setup()
    # is idempotent (``create_all`` adds only missing tables), so treat that as
    # not-set-up rather than starting workers that fail on "no such table".
    if not is_setup_done() or missing_local_tables():
        render_setup_result(setup())
    else:
        # The marker carries no schema version, so an upgrade over an existing
        # install skips setup() entirely. Without this check the workers start
        # against a database missing columns and fail on the first query.
        reason = stale_local_db_reason()
        if reason:
            raise RuntimeError(f"{reason} {STALE_DB_REMEDY}")

    # One orch_context for both workers: the BackgroundWorker shares its SQL
    # engine and CH client instead of opening a second pool on local.db.
    async with orch_context():
        if workers > 1 and has_clickhouse():
            # Task processes starting together on a fresh data directory would
            # each apply the ClickHouse migrations; here they find none pending.
            await init_oplog_tables(get_ch_client())
        background = BackgroundWorker()
        await background.start()
        try:
            # uvicorn (or the outer process) owns SIGTERM/SIGINT — the worker must not steal them.
            stop = asyncio.Event()
            worker_task = asyncio.create_task(
                execution_worker_main_loop(install_signal_handlers=False, stop=stop)
                if workers == 1
                else local_workers_main_loop(workers, stop)
            )
            try:
                yield
            finally:
                # Ask the worker to stop between iterations instead of cancelling it.
                # A cancel that lands inside a SQLite call (claim, heartbeat) makes
                # SQLAlchemy discard that aiosqlite connection without closing it;
                # orch_context then disposes the engine, and garbage collection later
                # raises aiosqlite's ResourceWarning in whatever test or request is
                # running (the intermittent "Server local" CI failure). Cancel only a
                # worker still busy with a task after STOP_GRACE_S.
                stop.set()
                try:
                    await asyncio.wait({worker_task}, timeout=STOP_GRACE_S)
                finally:
                    # Also reached when this block is itself cancelled mid-wait.
                    worker_task.cancel()  # no-op once the worker has stopped
                    with suppress(asyncio.CancelledError):
                        await worker_task
        finally:
            await background.stop()
