"""Tests for background worker cleanup logic.

Verifies that _cleanup_unreferenced_tables respects table_pin_refs
and table_run_refs for table protection.
Also tests clean_task_run for crash recovery.
"""

from __future__ import annotations

from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from aaiclick import create_object_from_value, open_object
from aaiclick.backend import internal_table
from aaiclick.data.object_context import ChClient, get_ch_client, get_data_lifecycle
from aaiclick.log_models import STDOUT_STREAM, LogLine
from aaiclick.orchestration.background.handler import BackgroundHandler
from aaiclick.orchestration.background.sqlite_handler import SqliteBackgroundHandler
from aaiclick.orchestration.logging import flush_task_logs
from aaiclick.testing import create_ch_tables, list_ch_tables, tid

from ...datetime_utils import utc_now
from .conftest import (
    get_run_refs,
    insert_context_ref,
    insert_job,
    insert_pin_ref,
    insert_run_ref,
    insert_table_registry,
    insert_task,
    insert_task_run,
    make_worker,
    mock_ch,
    task_run_statuses,
)


async def _table_names(engine, table: str) -> set[str]:
    async with AsyncSession(engine) as session:
        result = await session.execute(text(f"SELECT DISTINCT table_name FROM {table}"))
        return {row[0] for row in result.fetchall()}


# req: object, cleanup, pin ref
async def test_cleanup_skips_pinned_tables(bg_db):
    """Tables with a pin_ref are NOT dropped even when no run refs exist."""
    await insert_context_ref(bg_db, "t_unpinned", 100)
    await insert_context_ref(bg_db, "t_pinned", 200)
    await insert_pin_ref(bg_db, "t_pinned", 300)

    worker = make_worker()

    await worker._cleanup_unreferenced_tables()

    remaining = await _table_names(bg_db, "table_context_refs")
    assert "t_pinned" in remaining, "Pinned table was dropped"
    assert "t_unpinned" not in remaining, "Unpinned table was not cleaned up"


# req: object, cleanup, run ref, active
async def test_cleanup_skips_tables_with_active_runs(bg_db):
    """Tables with run refs in table_run_refs are NOT dropped."""
    await insert_context_ref(bg_db, "t_active", 100)
    await insert_run_ref(bg_db, "t_active", tid(1))
    await insert_context_ref(bg_db, "t_empty", 200)

    worker = make_worker()

    await worker._cleanup_unreferenced_tables()

    remaining = await _table_names(bg_db, "table_context_refs")
    assert "t_active" in remaining, "Active table was dropped"
    assert "t_empty" not in remaining, "Empty table was not cleaned up"


async def test_clean_task_run_removes_run_refs(bg_db):
    """clean_task_run deletes all table_run_refs rows for that run_id."""
    await insert_run_ref(bg_db, "t1", tid(1))
    await insert_run_ref(bg_db, "t1", tid(2))
    await insert_run_ref(bg_db, "t2", tid(1))
    await insert_run_ref(bg_db, "t3", tid(3))

    async with AsyncSession(bg_db) as session:
        await BackgroundHandler.clean_task_run(session, tid(1))
        await session.commit()

    assert await get_run_refs(bg_db, "t1") == {tid(2)}
    assert await get_run_refs(bg_db, "t2") == set()
    assert await get_run_refs(bg_db, "t3") == {tid(3)}


async def test_clean_task_runs_batch_removes_multiple_run_ids(bg_db):
    """clean_task_runs batch-deletes table_run_refs rows for multiple run_ids."""
    await insert_run_ref(bg_db, "t1", tid(1))
    await insert_run_ref(bg_db, "t1", tid(2))
    await insert_run_ref(bg_db, "t2", tid(2))
    await insert_run_ref(bg_db, "t3", tid(3))

    handler = SqliteBackgroundHandler()
    async with AsyncSession(bg_db) as session:
        await handler.clean_task_runs(session, [tid(1), tid(2)])
        await session.commit()

    assert await get_run_refs(bg_db, "t1") == set()
    assert await get_run_refs(bg_db, "t2") == set()
    assert await get_run_refs(bg_db, "t3") == {tid(3)}


# req: object, cleanup, crashed run
async def test_clean_task_run_then_cleanup_drops_table(bg_db):
    """After clean_task_run removes run refs, cleanup drops the table."""
    await insert_context_ref(bg_db, "t_orphan", 100)
    await insert_run_ref(bg_db, "t_orphan", "crashed_run")

    async with AsyncSession(bg_db) as session:
        await BackgroundHandler.clean_task_run(session, "crashed_run")
        await session.commit()

    worker = make_worker()

    await worker._cleanup_unreferenced_tables()

    remaining = await _table_names(bg_db, "table_context_refs")
    assert "t_orphan" not in remaining, "Orphaned table was not cleaned up"


# req: object, cleanup, mode, full
# req: job, preservation, full
async def test_cleanup_full_mode_skips_drop(bg_db):
    """Tables belonging to a FULL-mode job are preserved by cleanup."""
    await insert_job(bg_db, 777, preservation_mode="FULL")
    await insert_context_ref(bg_db, "t_full", 100)
    await insert_table_registry(bg_db, "t_full", job_id=tid(777))

    worker = make_worker()

    await worker._cleanup_unreferenced_tables()

    # Table still present, no drop was attempted on CH.
    remaining = await _table_names(bg_db, "table_context_refs")
    assert "t_full" in remaining
    mock_ch().command.assert_not_called()


# req: object, cleanup, mode, none
# req: job, preservation, none
# req: worker, background, tables
async def test_cleanup_none_mode_drops(bg_db):
    """Tables belonging to a NONE-mode job are dropped as normal."""
    await insert_job(bg_db, 888, preservation_mode="NONE")
    await insert_context_ref(bg_db, "t_none", 100)
    await insert_table_registry(bg_db, "t_none", job_id=tid(888))

    worker = make_worker()

    await worker._cleanup_unreferenced_tables()

    remaining = await _table_names(bg_db, "table_context_refs")
    assert "t_none" not in remaining


async def _fail_drop_of(sql: str) -> None:
    if "t_stuck" in sql:
        raise RuntimeError("ClickHouse unavailable")


async def test_cleanup_keeps_refs_when_drop_fails(bg_db):
    """A table whose DROP failed stays registered so the next sweep retries it."""
    await insert_context_ref(bg_db, "t_stuck", 100)
    await insert_table_registry(bg_db, "t_stuck")
    await insert_context_ref(bg_db, "t_fine", 101)
    await insert_table_registry(bg_db, "t_fine")

    worker = make_worker()
    mock_ch().command.side_effect = _fail_drop_of

    await worker._cleanup_unreferenced_tables()

    assert await _table_names(bg_db, "table_context_refs") == {"t_stuck"}
    assert await _table_names(bg_db, "table_registry") == {"t_stuck"}


async def test_orphan_cleanup_keeps_registry_row_when_drop_fails(bg_db):
    """The orphan sweep deletes registry rows only for tables it actually dropped."""
    await insert_table_registry(bg_db, "t_stuck")
    await insert_table_registry(bg_db, "t_fine")

    worker = make_worker()
    mock_ch().command.side_effect = _fail_drop_of

    await worker._cleanup_orphaned_resources(ttl_days=0)

    assert await _table_names(bg_db, "table_registry") == {"t_stuck"}


async def test_delete_job_data_keeps_job_until_every_table_drops(bg_db):
    """Job expiry forgets the dropped tables, then raises so the job is retried next cycle."""
    await insert_job(bg_db, 998, status="COMPLETED")
    await insert_table_registry(bg_db, "t_stuck", job_id=tid(998))
    await insert_table_registry(bg_db, "t_fine", job_id=tid(998))

    worker = make_worker()
    mock_ch().command.side_effect = _fail_drop_of

    with pytest.raises(RuntimeError, match="not dropped yet"):
        await worker._delete_job_data(tid(998))

    assert await _table_names(bg_db, "table_registry") == {"t_stuck"}
    async with AsyncSession(bg_db) as session:
        assert (
            await session.execute(text("SELECT count(*) FROM jobs WHERE id = :id"), {"id": tid(998)})
        ).scalar_one() == 1


async def test_delete_job_removes_task_runs(bg_db):
    """Job expiry takes the job's ``task_runs`` rows with its tasks."""
    await insert_job(bg_db, 998, status="COMPLETED")
    await insert_task(bg_db, 100, 998, status="COMPLETED")
    await insert_task_run(bg_db, 111, 100)
    await insert_task_run(bg_db, 222, 100)

    await make_worker()._delete_job_data(tid(998))

    assert await task_run_statuses(bg_db, 100) == []


async def test_delete_job_data_removes_remote_task_results(bg_db):
    """A task that ran on a remote runner leaves a ``remote_task_results`` row; job expiry must take it too."""
    await insert_job(bg_db, 998, status="COMPLETED")
    await insert_task(bg_db, 100, 998, status="COMPLETED")
    async with AsyncSession(bg_db) as session:
        await session.execute(
            text(
                "INSERT INTO remote_task_results (task_id, run_epoch, success, created_at) VALUES (:task_id, 0, 1, :now)"
            ),
            {"now": utc_now(), "task_id": tid(100)},
        )
        await session.commit()

    await make_worker()._delete_job_data(tid(998))

    async with AsyncSession(bg_db) as session:
        assert (
            await session.execute(text("SELECT count(*) FROM tasks WHERE job_id = :id"), {"id": tid(998)})
        ).scalar_one() == 0
        assert (await session.execute(text("SELECT count(*) FROM remote_task_results"))).scalar_one() == 0


async def test_drop_tables_gives_up_after_consecutive_failures(bg_db):
    """An unreachable ClickHouse costs a bounded number of attempts per sweep, and nothing is forgotten."""
    for i in range(5):
        await insert_context_ref(bg_db, f"t_{i}", 100 + i)

    worker = make_worker()
    mock_ch().command.side_effect = RuntimeError("ClickHouse unavailable")

    await worker._cleanup_unreferenced_tables()

    assert mock_ch().command.call_count == 3
    assert await _table_names(bg_db, "table_context_refs") == {f"t_{i}" for i in range(5)}


# req: object, scope, kept, refcount
async def test_cleanup_skips_persistent_and_job_scoped_tables(bg_db):
    """``p_*`` and ``j_<id>_*`` tables are exempt from refcount-based cleanup."""
    await insert_context_ref(bg_db, "p_user_catalog", 100)
    await insert_context_ref(bg_db, "j_0000000000007000800000000000002a_intermediate", 101)
    await insert_context_ref(bg_db, "t_scratch", 102)

    worker = make_worker()

    await worker._cleanup_unreferenced_tables()

    remaining = await _table_names(bg_db, "table_context_refs")
    assert "p_user_catalog" in remaining, "Persistent global table was dropped"
    assert "j_0000000000007000800000000000002a_intermediate" in remaining, "Job-scoped table was dropped before TTL"
    assert "t_scratch" not in remaining, "Temp table was not cleaned up"


# req: object, scope, kept, global
# req: object, scope, kept, job expiry
async def test_delete_job_data_exempts_persistent_tables(orch_ctx, bg_db):
    """``_delete_job_data`` drops ``t_*`` and ``j_*`` but never ``p_*``."""
    job_id = tid(555)
    await insert_job(bg_db, job_id, preservation_mode="NONE")
    ch = get_ch_client()
    job_tables = {"p_user_catalog", "j_0000000000007000800000000000022b_intermediate", "t_scratch"}
    await create_ch_tables(ch, *job_tables)
    for table_name in job_tables:
        await insert_table_registry(bg_db, table_name, job_id=job_id)

    worker = make_worker()

    await worker._delete_job_data(job_id)

    assert await list_ch_tables(ch) & job_tables == {"p_user_catalog"}, "Only the user-managed p_* table survives"


async def _log_job_ids(ch: ChClient, table: str) -> set[int]:
    result = await ch.query(f"SELECT DISTINCT job_id FROM {internal_table(table)}")
    return {row[0] for row in result.result_rows}


# req: task, logs, retention
# req: worker, background, expired job
async def test_delete_job_data_purges_log_tables(orch_ctx, bg_db):
    """``_delete_job_data`` deletes the job's operation_log and task_logs rows, and no other job's."""
    job_id, other_job_id = tid(556), tid(557)
    await insert_job(bg_db, job_id, preservation_mode="NONE")
    ch = get_ch_client()
    for jid in (job_id, other_job_id):
        await ch.command(
            f"INSERT INTO {internal_table('operation_log')} (result_table, operation, kwargs, job_id, created_at) "
            f"VALUES ('t_{jid.hex}', 'create', map(), '{jid}', now64(3))"
        )
        await flush_task_logs(jid, jid, jid, [LogLine(stream=STDOUT_STREAM, text="hello")])

    worker = make_worker()

    await worker._delete_job_data(job_id)

    assert await _log_job_ids(ch, "operation_log") == {other_job_id}
    async with AsyncSession(bg_db) as session:
        remaining = (await session.execute(text("SELECT DISTINCT job_id FROM task_logs"))).scalars().all()
    assert {UUID(str(r)) for r in remaining} == {other_job_id}


async def test_delete_job_data_keeps_job_when_log_purge_fails(orch_ctx, bg_db):
    """A log-purge mutation that fails while running keeps the job's SQL rows for the next cycle.

    The ``throwIf`` alias raises only when the mutation executes, which a
    ClickHouse server does after the ALTER has returned.
    """
    job_id = tid(558)
    await insert_job(bg_db, job_id, status="COMPLETED")
    ch = get_ch_client()
    await ch.command(f"DROP TABLE {internal_table('operation_log')}")
    await ch.command(
        f"CREATE TABLE {internal_table('operation_log')} (raw UUID, job_id UUID ALIAS if(throwIf(raw = toUUID('{job_id}'), 'purge failed') = 0, raw, raw)) "
        "ENGINE = MergeTree ORDER BY raw"
    )
    await ch.command(f"INSERT INTO {internal_table('operation_log')} (raw) VALUES ('{job_id}')")

    worker = make_worker()

    with pytest.raises(Exception, match="purge failed"):
        await worker._delete_job_data(job_id)

    async with AsyncSession(bg_db) as session:
        assert (
            await session.execute(text("SELECT count(*) FROM jobs WHERE id = :id"), {"id": job_id})
        ).scalar_one() == 1


# req: worker, background, failing pass
async def test_failing_pass_does_not_stop_the_others(bg_db, monkeypatch):
    """One pass raising (e.g. a DB restart) is logged; the passes after it still run."""
    worker = make_worker()

    async def _process_failure_cleanup():
        raise RuntimeError("db down")

    later = AsyncMock(__name__="_run_sandbox_files")
    monkeypatch.setattr(worker, "_process_failure_cleanup", _process_failure_cleanup)
    monkeypatch.setattr(worker, "_run_sandbox_files", later)

    await worker._do_cleanup()

    later.assert_awaited_once()


# req: object, persistent, open, global
async def test_global_object_opens_after_its_job_expired(orch_ctx):
    lifecycle = get_data_lifecycle()
    assert lifecycle is not None
    job_id = lifecycle.current_job_id()
    assert job_id is not None
    await create_object_from_value({"a": [1, 2]}, name="outlives_job", scope="global")

    await make_worker()._delete_job_data(job_id)

    assert await (await open_object("outlives_job", scope="global")).data() == {"a": [1, 2]}


# req: deploy, modes, no clickhouse, cleanup
async def test_delete_job_data_without_clickhouse_deletes_the_job(bg_db, monkeypatch):
    """With ClickHouse off there is no oplog to purge: the job goes, and nothing is sent."""
    monkeypatch.delenv("AAICLICK_CH_URL")
    await insert_job(bg_db, 998, status="COMPLETED")

    await make_worker()._delete_job_data(tid(998))

    mock_ch().command.assert_not_called()
    async with AsyncSession(bg_db) as session:
        assert (
            await session.execute(text("SELECT count(*) FROM jobs WHERE id = :id"), {"id": tid(998)})
        ).scalar_one() == 0


async def test_delete_job_data_without_clickhouse_keeps_a_job_with_leftover_tables(bg_db, monkeypatch):
    """A table registered while ClickHouse was on cannot be dropped: the job stays for a later pass."""
    monkeypatch.delenv("AAICLICK_CH_URL")
    await insert_job(bg_db, 998, status="COMPLETED")
    await insert_table_registry(bg_db, "t_left", job_id=tid(998))
    mock_ch().command.side_effect = RuntimeError("ClickHouse is not set up")

    with pytest.raises(RuntimeError, match="not dropped yet"):
        await make_worker()._delete_job_data(tid(998))

    assert await _table_names(bg_db, "table_registry") == {"t_left"}
