"""Shared fixtures and helpers for background worker tests.

``bg_db`` gives each test its own SQLite engine, separate from ``orch_ctx``,
as the active ``orch_context`` engine for the ``BackgroundWorker`` built by
``make_worker``.
"""

from __future__ import annotations

import os
import secrets
import shutil
import tempfile
from datetime import timedelta
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.ext.asyncio import AsyncSession

from aaiclick.data.object_context.ch_client import _ch_client_var, get_ch_client
from aaiclick.orchestration.background.background_worker import BackgroundWorker
from aaiclick.orchestration.background.sqlite_handler import SqliteBackgroundHandler
from aaiclick.orchestration.models import SQLModel
from aaiclick.orchestration.sql_context import _sql_engine_var, create_sql_engine
from aaiclick.testing import as_id, tid

from ...datetime_utils import utc_now


@pytest.fixture
async def bg_db(request):
    """Yield an async engine on a temp SQLite DB with the full schema, as the
    active ``orch_context`` engine; dispose and delete it after.

    ClickHouse is mocked unless the test also takes ``orch_ctx``, whose real
    client it keeps. ``orch_ctx`` must come first: its per-test reset has to
    run on the real engine, not this one.
    """
    names = request.fixturenames
    with_orch_ctx = "orch_ctx" in names
    if with_orch_ctx and names.index("orch_ctx") > names.index("bg_db"):
        raise RuntimeError("request orch_ctx before bg_db")
    tmpdir = tempfile.mkdtemp(prefix="aaiclick_bgtest_")
    db_path = os.path.join(tmpdir, "test.db")
    sync_engine = create_engine(f"sqlite:///{db_path}")
    SQLModel.metadata.create_all(sync_engine)
    sync_engine.dispose()
    engine = create_sql_engine(f"sqlite+aiosqlite:///{db_path}")
    sql_token = _sql_engine_var.set(engine)
    ch_token = None if with_orch_ctx else _ch_client_var.set(AsyncMock())
    try:
        yield engine
    finally:
        if ch_token is not None:
            _ch_client_var.reset(ch_token)
        _sql_engine_var.reset(sql_token)
        await engine.dispose()
        shutil.rmtree(tmpdir, ignore_errors=True)


def make_worker() -> BackgroundWorker:
    """A BackgroundWorker with the SQLite handler, on the ``bg_db`` engine and client."""
    worker = BackgroundWorker()
    worker._handler = SqliteBackgroundHandler()
    return worker


def mock_ch() -> AsyncMock:
    """The mocked ClickHouse client ``bg_db`` set."""
    client = get_ch_client()
    assert isinstance(client, AsyncMock)
    return client


async def insert_job(engine, job_id, *, status="RUNNING", preservation_mode="NONE"):
    async with AsyncSession(engine) as session:
        await session.execute(
            text(
                "INSERT INTO jobs (id, name, status, run_type, preservation_mode, created_at) "
                "VALUES (:id, 'test_job', :status, 'MANUAL', :mode, :now)"
            ),
            {"id": as_id(job_id), "status": status, "mode": preservation_mode, "now": utc_now()},
        )
        await session.commit()


WORKER_ID = tid(999)


async def insert_task(
    engine,
    task_id,
    job_id,
    *,
    status,
    attempt=0,
    max_retries=0,
    error=None,
    execution_worker_id=None,
    claim_expired_by=None,
):
    """``claim_expired_by`` (a timedelta) sets ``claim_expires_at`` that far in the past."""
    now = utc_now()
    async with AsyncSession(engine) as session:
        await session.execute(
            text(
                "INSERT INTO tasks (id, job_id, entrypoint, name, kwargs, status, "
                "created_at, max_retries, attempt, error, execution_worker_id, claim_expires_at) "
                "VALUES (:id, :job_id, 'test.func', 'test', '{}', :status, "
                ":now, :max_retries, :attempt, :error, :execution_worker_id, :claim_expires_at)"
            ),
            {
                "id": as_id(task_id),
                "job_id": as_id(job_id),
                "status": status,
                "now": now,
                "max_retries": max_retries,
                "attempt": attempt,
                "error": error,
                "execution_worker_id": as_id(execution_worker_id),
                "claim_expires_at": None if claim_expired_by is None else now - claim_expired_by,
            },
        )
        await session.commit()


async def insert_task_run(engine, run_id, task_id, *, status="COMPLETED"):
    async with AsyncSession(engine) as session:
        await session.execute(
            text(
                "INSERT INTO task_runs (run_id, task_id, status, started_at) VALUES (:run_id, :task_id, :status, :now)"
            ),
            {"run_id": as_id(run_id), "task_id": as_id(task_id), "status": status, "now": utc_now()},
        )
        await session.commit()


async def task_run_statuses(engine, task_id) -> list[str]:
    async with AsyncSession(engine) as session:
        result = await session.execute(
            text("SELECT status FROM task_runs WHERE task_id = :task_id ORDER BY run_id"), {"task_id": as_id(task_id)}
        )
        return [row[0] for row in result.fetchall()]


async def insert_worker(engine, worker_id, *, stale_by=timedelta(0)):
    """Insert an ACTIVE execution worker whose heartbeat is ``stale_by`` old."""
    async with AsyncSession(engine) as session:
        await session.execute(
            text(
                "INSERT INTO execution_workers (id, hostname, pid, status, created_at, started_at, last_heartbeat, "
                "tasks_completed, tasks_failed) "
                "VALUES (:id, 'host', 1, 'ACTIVE', :now, :now, :heartbeat, 0, 0)"
            ),
            {"id": as_id(worker_id), "now": utc_now(), "heartbeat": utc_now() - stale_by},
        )
        await session.commit()


async def insert_context_ref(engine, table_name, context_id, advisory_id=None):
    # Auto-mint so separate tables never silently share a lock key in tests.
    if advisory_id is None:
        advisory_id = secrets.randbits(63)
    async with AsyncSession(engine) as session:
        await session.execute(
            text("INSERT INTO table_context_refs (table_name, context_id, advisory_id) VALUES (:t, :c, :a)"),
            {"t": table_name, "c": as_id(context_id), "a": advisory_id},
        )
        await session.commit()


async def insert_pin_ref(engine, table_name, task_id):
    async with AsyncSession(engine) as session:
        await session.execute(
            text("INSERT INTO table_pin_refs (table_name, task_id) VALUES (:t, :tid)"),
            {"t": table_name, "tid": as_id(task_id)},
        )
        await session.commit()


async def insert_run_ref(engine, table_name, run_id):
    async with AsyncSession(engine) as session:
        await session.execute(
            text("INSERT INTO table_run_refs (table_name, run_id) VALUES (:t, :r)"),
            {"t": table_name, "r": as_id(run_id)},
        )
        await session.commit()


async def insert_table_registry(engine, table_name, job_id=None, task_id=None, run_id=None, schema_doc=None):
    async with AsyncSession(engine) as session:
        await session.execute(
            text(
                "INSERT INTO table_registry (table_name, job_id, task_id, run_id, created_at, schema_doc) "
                "VALUES (:tn, :jid, :tid, :rid, :now, :sd)"
            ),
            {
                "tn": table_name,
                "jid": as_id(job_id),
                "tid": as_id(task_id),
                "rid": as_id(run_id),
                "now": utc_now(),
                "sd": schema_doc,
            },
        )
        await session.commit()


async def get_run_refs(engine, table_name):
    async with AsyncSession(engine) as session:
        result = await session.execute(
            text("SELECT run_id FROM table_run_refs WHERE table_name = :t"),
            {"t": table_name},
        )
        return {UUID(str(row[0])) for row in result.fetchall()}
