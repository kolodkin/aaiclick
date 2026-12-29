# `a >> b` wires a dependency as a bare statement; pyright flags every such binary operation.
# pyright: reportUnusedExpression=false
"""Tests for execution_worker management and task claiming."""

import asyncio
import time
from datetime import timedelta
from typing import cast
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import select

from aaiclick.backend import is_sqlite
from aaiclick.testing import tid

from ...datetime_utils import utc_now
from ...uuid7 import new_id
from ..factories import create_job, create_task
from ..jobs.queries import get_job, get_task, get_tasks_for_job
from ..logging import task_logs_destination
from ..models import (
    EXECUTION_WORKER_ACTIVE,
    EXECUTION_WORKER_STOPPED,
    EXECUTION_WORKER_STOPPING,
    JOB_CANCELLED,
    JOB_RUNNING,
    TASK_COMPLETED,
    TASK_PENDING_CANCELLED_CLEANUP,
    TASK_RUNNING,
    Group,
    Job,
    Task,
)
from ..orch_context import commit_tasks, get_sql_session
from ..task_registry import get_task_registry
from . import execution_worker
from .claiming import cancel_job, claim_next_task, renew_claim, update_task_status
from .execution_worker import (
    RunnerResult,
    WorkerStopped,
    deregister_execution_worker,
    drive_vehicle,
    execution_worker_heartbeat,
    get_execution_worker,
    list_execution_workers,
    register_execution_worker,
    request_execution_worker_stop,
)
from .runner import OUTPUT_FOLLOWER_DRAIN_TIMEOUT, execute_task
from .sqlite_handler import SqliteDbHandler


# req: task, logs, destination, both
# req: task, logs, destination, db
# req: task, logs, destination, console
@pytest.mark.parametrize(
    "value, expected",
    [
        pytest.param("", "both", id="unset_defaults_to_both"),
        pytest.param("db", "db", id="db"),
        pytest.param("console", "console", id="console"),
    ],
)
def test_task_logs_destination(monkeypatch, value, expected):
    monkeypatch.setenv("AAICLICK_TASK_LOGS", value)
    assert task_logs_destination() == expected


# req: task, logs, destination, unknown
@pytest.mark.parametrize("value", ["stdout", "clickhouse"])
def test_task_logs_destination_rejects_unknown_value(monkeypatch, value):
    monkeypatch.setenv("AAICLICK_TASK_LOGS", value)
    with pytest.raises(ValueError, match="AAICLICK_TASK_LOGS must be one of"):
        task_logs_destination()


# req: worker, execution, register
async def test_register_worker(orch_ctx):
    """Test execution_worker registration."""
    execution_worker = await register_execution_worker()

    assert execution_worker.id is not None
    assert execution_worker.status == EXECUTION_WORKER_ACTIVE
    assert execution_worker.hostname is not None
    assert execution_worker.pid is not None
    assert execution_worker.tasks_completed == 0
    assert execution_worker.tasks_failed == 0

    # Verify in database
    db_worker = await get_execution_worker(execution_worker.id)
    assert db_worker is not None
    assert db_worker.status == EXECUTION_WORKER_ACTIVE


async def test_register_worker_custom_values(orch_ctx):
    """Test execution_worker registration with custom hostname and pid."""
    execution_worker = await register_execution_worker(hostname="test-host", pid=12345)

    db_worker = await get_execution_worker(execution_worker.id)
    assert db_worker is not None
    assert db_worker.hostname == "test-host"
    assert db_worker.pid == 12345


async def test_worker_heartbeat(orch_ctx):
    """Test execution_worker heartbeat updates."""
    execution_worker = await register_execution_worker()
    original_heartbeat = execution_worker.last_heartbeat

    # Wait a bit and send heartbeat
    await asyncio.sleep(0.1)
    result = await execution_worker_heartbeat(execution_worker.id)

    assert result == EXECUTION_WORKER_ACTIVE

    # Verify heartbeat was updated
    db_worker = await get_execution_worker(execution_worker.id)
    assert db_worker is not None
    assert db_worker.last_heartbeat > original_heartbeat


async def test_worker_heartbeat_nonexistent(orch_ctx):
    """An unknown worker is told to stop."""
    assert await execution_worker_heartbeat(tid(999999999)) == EXECUTION_WORKER_STOPPED


# req: worker, execution, heartbeat, stopped worker
async def test_heartbeat_never_revives_stopped_worker(orch_ctx):
    """A worker the sweep marked STOPPED stays STOPPED; the heartbeat reports it."""
    execution_worker = await register_execution_worker()
    await deregister_execution_worker(execution_worker.id)
    before = await get_execution_worker(execution_worker.id)
    assert before is not None
    await asyncio.sleep(0.01)

    assert await execution_worker_heartbeat(execution_worker.id) == EXECUTION_WORKER_STOPPED

    after = await get_execution_worker(execution_worker.id)
    assert after is not None
    assert (after.status, after.last_heartbeat) == (EXECUTION_WORKER_STOPPED, before.last_heartbeat)


async def test_deregister_worker(orch_ctx):
    """Test execution_worker deregistration."""
    execution_worker = await register_execution_worker()

    result = await deregister_execution_worker(execution_worker.id)
    assert result is True

    # Verify status changed
    db_worker = await get_execution_worker(execution_worker.id)
    assert db_worker is not None
    assert db_worker.status == EXECUTION_WORKER_STOPPED


async def test_deregister_worker_nonexistent(orch_ctx):
    """Test deregistering non-existent execution_worker returns False."""
    result = await deregister_execution_worker(tid(999999999))
    assert result is False


async def test_list_workers(orch_ctx):
    """Test listing execution_workers."""
    # Register multiple execution_workers
    worker1 = await register_execution_worker(hostname="host1", pid=1001)
    worker2 = await register_execution_worker(hostname="host2", pid=1002)

    # Deregister one
    await deregister_execution_worker(worker1.id)

    # List all execution_workers
    all_workers = await list_execution_workers()
    assert len(all_workers) >= 2

    # List only active execution_workers
    active_workers = await list_execution_workers(status=EXECUTION_WORKER_ACTIVE)
    active_ids = [w.id for w in active_workers]
    assert worker2.id in active_ids

    # List only stopped execution_workers
    stopped_workers = await list_execution_workers(status=EXECUTION_WORKER_STOPPED)
    stopped_ids = [w.id for w in stopped_workers]
    assert worker1.id in stopped_ids


# =============================================================================
# Graceful Stop Tests
# =============================================================================


async def test_request_worker_stop(orch_ctx):
    """Test requesting a execution_worker to stop sets status to STOPPING."""
    execution_worker = await register_execution_worker()

    result = await request_execution_worker_stop(execution_worker.id)
    assert result is True

    db_worker = await get_execution_worker(execution_worker.id)
    assert db_worker is not None
    assert db_worker.status == EXECUTION_WORKER_STOPPING


async def test_request_worker_stop_nonexistent(orch_ctx):
    """Test requesting stop for non-existent execution_worker returns False."""
    result = await request_execution_worker_stop(tid(999999999))
    assert result is False


async def test_request_worker_stop_already_stopped(orch_ctx):
    """Test requesting stop for already-stopped execution_worker returns False."""
    execution_worker = await register_execution_worker()
    await deregister_execution_worker(execution_worker.id)

    result = await request_execution_worker_stop(execution_worker.id)
    assert result is False


async def test_request_worker_stop_already_stopping(orch_ctx):
    """Test requesting stop for already-stopping execution_worker returns False."""
    execution_worker = await register_execution_worker()
    await request_execution_worker_stop(execution_worker.id)

    result = await request_execution_worker_stop(execution_worker.id)
    assert result is False


async def test_heartbeat_preserves_stopping_status(orch_ctx):
    """Test that heartbeat does not reset STOPPING back to ACTIVE."""
    execution_worker = await register_execution_worker()
    await request_execution_worker_stop(execution_worker.id)

    # Heartbeat should return STOPPING, not reset to ACTIVE
    result = await execution_worker_heartbeat(execution_worker.id)
    assert result == EXECUTION_WORKER_STOPPING


# =============================================================================
# Task Claiming Tests
# =============================================================================


async def test_claim_next_task_no_tasks(orch_ctx):
    """Test claiming when no tasks are available for the execution_worker."""
    execution_worker = await register_execution_worker()

    # Claim all available tasks first to get to empty state
    while True:
        task = await claim_next_task(execution_worker.id)
        if task is None:
            break

    # Now verify no more tasks are available
    task = await claim_next_task(execution_worker.id)
    assert task is None


# req: worker, execution, pick, cancelled
@pytest.mark.skipif(not is_sqlite(), reason="SQLite claims with SELECT then UPDATE; Postgres locks the row")
async def test_sqlite_claim_loses_to_a_cancel_between_select_and_update(orch_ctx):
    """Race window: the claim's SELECT saw the task PENDING, then a cancel
    committed. The claim must not run the task or put the job back to RUNNING."""
    worker = await register_execution_worker()
    job = await create_job("test_claim_race", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")

    async with get_sql_session() as session:
        claimed = await SqliteDbHandler.claim_next_task(
            cast(AsyncSession, _CancelBeforeClaim(session, job.id)), worker.id, utc_now(), [], True
        )
        await session.commit()

    assert claimed is None
    cancelled = await get_job(job.id)
    assert cancelled is not None and cancelled.status == JOB_CANCELLED
    (task,) = await get_tasks_for_job(job.id)
    assert task.status == TASK_PENDING_CANCELLED_CLEANUP


class _CancelBeforeClaim:
    """A session that commits ``cancel_job`` just before the claim's UPDATE runs."""

    def __init__(self, session, job_id: UUID):
        self._session = session
        self._job_id = job_id

    async def execute(self, statement, *args, **kwargs):
        if "UPDATE tasks" in str(statement):
            await cancel_job(self._job_id)
        return await self._session.execute(statement, *args, **kwargs)


# req: worker, execution, pick, job running
async def test_claim_next_task_basic(orch_ctx):
    """Test basic task claiming."""
    # Register execution_worker
    execution_worker = await register_execution_worker()

    # Create a job with a task
    job = await create_job(
        "test_claim_job",
        "aaiclick.orchestration.fixtures.sample_tasks.simple_task",
    )

    # Claim the task we just created
    task = await claim_next_task(execution_worker.id)

    assert task is not None
    assert task.job_id == job.id
    assert task.status == TASK_RUNNING
    assert task.execution_worker_id == execution_worker.id
    assert task.started_at is not None
    assert task.claim_expires_at is not None

    # Verify job status changed to RUNNING
    async with get_sql_session() as session:
        result = await session.execute(select(Job).where(Job.id == job.id))
        db_job = result.scalar_one()
        assert db_job.status == JOB_RUNNING
        assert db_job.started_at is not None


async def test_claim_skips_excluded_jobs(orch_ctx):
    """A job named in ``exclude_job_ids`` is skipped even when its task is first in order."""
    worker = await register_execution_worker()
    job_a = await create_job("claim_excl_a", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")
    job_b = await create_job("claim_excl_b", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")

    task = await claim_next_task(worker.id, exclude_job_ids={job_a.id})

    assert task is not None and task.job_id == job_b.id


async def test_claim_skips_host_tasks_when_disallowed(orch_ctx):
    """``allow_host_tasks=False`` leaves ``image_source IS NULL`` tasks in the queue."""
    worker = await register_execution_worker()
    await create_job("claim_host_first", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")
    image_job = await create_job(
        "claim_image_second",
        create_task("aaiclick.orchestration.fixtures.sample_tasks.simple_task", image="reg/img:1"),
    )

    task = await claim_next_task(worker.id, allow_host_tasks=False)

    assert task is not None and task.job_id == image_job.id and task.image_source is not None


async def test_claim_next_task_does_not_register_claimed_task(orch_ctx):
    """A claimed (persisted) task never enters the active registry, or a long-lived worker leaks it."""
    execution_worker = await register_execution_worker()
    await create_job("test_claim_registry_job", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")
    registry = get_task_registry()
    assert registry is not None
    registry.clear()

    task = await claim_next_task(execution_worker.id)

    assert task is not None
    assert task.id not in registry


# req: worker, execution, pick, one worker
@pytest.mark.skipif(
    is_sqlite(),
    reason="FOR UPDATE SKIP LOCKED requires PostgreSQL",
)
async def test_claim_next_task_skip_locked(orch_ctx):
    """Test that concurrent execution_workers don't claim the same task."""
    # Register execution_workers first
    worker1 = await register_execution_worker(hostname="worker1", pid=1001)
    worker2 = await register_execution_worker(hostname="worker2", pid=1002)

    # Create multiple jobs with tasks
    await create_job(
        "test_claim_job1",
        "aaiclick.orchestration.fixtures.sample_tasks.simple_task",
    )
    await create_job(
        "test_claim_job2",
        "aaiclick.orchestration.fixtures.sample_tasks.async_task",
    )

    # Both execution_workers claim tasks concurrently
    task1, task2 = await asyncio.gather(
        claim_next_task(worker1.id),
        claim_next_task(worker2.id),
    )

    # Each execution_worker should get a different task
    assert task1 is not None
    assert task2 is not None
    assert task1.id != task2.id
    assert task1.execution_worker_id == worker1.id
    assert task2.execution_worker_id == worker2.id


# req: worker, execution, pick, oldest job
async def test_claim_next_task_prioritizes_oldest_job(orch_ctx):
    """Test that older running jobs are prioritized."""
    # Create execution_worker first
    execution_worker = await register_execution_worker()

    # Create first job and start it
    job1 = await create_job(
        "test_job_old",
        "aaiclick.orchestration.fixtures.sample_tasks.simple_task",
    )

    # Claim the first task to start job1
    task1 = await claim_next_task(execution_worker.id)
    assert task1 is not None
    assert task1.job_id == job1.id

    # Execute and complete the task
    await execute_task(task1)

    # Mark task as completed
    await update_task_status(task1.id, TASK_COMPLETED)

    # Now create a second job (newer)
    await create_job(
        "test_job_new",
        "aaiclick.orchestration.fixtures.sample_tasks.async_task",
    )

    # Add another task to job1 (which is already running)
    # Using standalone apply function
    extra_task = create_task("aaiclick.orchestration.fixtures.sample_tasks.simple_task")
    await commit_tasks(extra_task, job_id=job1.id)

    # Claim next task - should prioritize job1 (older running job)
    next_task = await claim_next_task(execution_worker.id)
    assert next_task is not None
    assert next_task.job_id == job1.id


# req: worker, execution, pick, dependencies
async def test_claim_respects_task_dependency(orch_ctx):
    """Test that claim_next_task respects task -> task dependencies."""
    # Register execution_worker
    execution_worker = await register_execution_worker()

    # Create job with two dependent tasks
    job = await create_job(
        "test_deps_claim_job",
        "aaiclick.orchestration.fixtures.sample_tasks.simple_task",
    )

    # Get the initial task created by create_job
    async with get_sql_session() as session:
        result = await session.execute(select(Task).where(Task.job_id == job.id))
        initial_task = result.scalar_one()

    # Create a second task that depends on the first
    # Using standalone apply function
    task2 = create_task("aaiclick.orchestration.fixtures.sample_tasks.async_task")
    initial_task >> task2  # task2 depends on initial_task
    await commit_tasks(task2, job_id=job.id)

    # First claim should get initial_task (no dependencies)
    claimed1 = await claim_next_task(execution_worker.id)
    assert claimed1 is not None
    assert claimed1.id == initial_task.id

    # Second claim should return None (task2 depends on uncompleted initial_task)
    claimed2 = await claim_next_task(execution_worker.id)
    assert claimed2 is None

    # Mark initial_task as completed
    await update_task_status(initial_task.id, TASK_COMPLETED)

    # Now task2 should be claimable
    claimed3 = await claim_next_task(execution_worker.id)
    assert claimed3 is not None
    assert claimed3.id == task2.id


# req: worker, execution, pick, dependencies
async def test_claim_respects_group_dependency(orch_ctx):
    """Test that claim_next_task respects group -> task dependencies."""
    # Register execution_worker
    execution_worker = await register_execution_worker()

    # Create job
    job = await create_job(
        "test_group_deps_job",
        "aaiclick.orchestration.fixtures.sample_tasks.simple_task",
    )

    # Using standalone apply function

    # Get initial task
    async with get_sql_session() as session:
        result = await session.execute(select(Task).where(Task.job_id == job.id))
        initial_task = result.scalar_one()

    # Create a group and add initial_task to it
    group1 = Group(id=new_id(), name="group1")
    await commit_tasks(group1, job_id=job.id)

    # Update initial_task to be in group1
    async with get_sql_session() as session:
        await session.execute(
            text("UPDATE tasks SET group_id = :group_id WHERE id = :task_id"),
            {"group_id": group1.id, "task_id": initial_task.id},
        )
        await session.commit()

    # Create a task that depends on group1
    task2 = create_task("aaiclick.orchestration.fixtures.sample_tasks.async_task")
    group1 >> task2
    await commit_tasks(task2, job_id=job.id)

    # Claim initial_task (in group1)
    claimed1 = await claim_next_task(execution_worker.id)
    assert claimed1 is not None
    assert claimed1.id == initial_task.id

    # task2 should not be claimable (depends on group1 which has uncompleted task)
    claimed2 = await claim_next_task(execution_worker.id)
    assert claimed2 is None

    # Complete initial_task
    await update_task_status(initial_task.id, TASK_COMPLETED)

    # Now task2 should be claimable (group1 is complete)
    claimed3 = await claim_next_task(execution_worker.id)
    assert claimed3 is not None
    assert claimed3.id == task2.id


class _StillRunningVehicle:
    """Reports a timeout while its container (a ``sleep``) keeps running, as a
    timed-out Pod does until ``cleanup`` deletes it."""

    async def launch(self, task, execution_worker_id):
        return None

    async def wait(self, handle, timeout):
        return -1, "Task timed out after 1s", None

    async def terminate(self, handle):
        pass

    def collect(self, handle, exit_code, error, was_cancelled, payload):
        return RunnerResult(False, None, error)

    async def cleanup(self, handle):
        pass

    async def output_argv(self, handle):
        return ["sleep", "60"]


async def test_drive_vehicle_does_not_drain_a_still_running_vehicle(orch_ctx):
    """Internal: timing. After a vehicle error the follower gets only a short
    grace, not the full drain timeout, before cleanup runs."""
    task = Task(id=new_id(), job_id=tid(1), entrypoint="", name="t")
    start = time.monotonic()
    result = await drive_vehicle(
        task,
        tid(1),
        _StillRunningVehicle(),
        timeout=None,
        poll_interval=60,
        heartbeat_fn=AsyncMock(),
        log_run_id=new_id(),
    )
    assert result.error == "Task timed out after 1s"
    assert time.monotonic() - start < OUTPUT_FOLLOWER_DRAIN_TIMEOUT / 2


class _FinishedVehicle(_StillRunningVehicle):
    """Exits cleanly with a result; its output is not followed by the host."""

    async def wait(self, handle, timeout):
        return 0, None, None

    def collect(self, handle, exit_code, error, was_cancelled, payload):
        return RunnerResult(True, None, None)

    async def output_argv(self, handle):
        return ["true"]


async def test_drive_vehicle_survives_a_failing_output_collection(orch_ctx, monkeypatch):
    """Internal: failure injection. Log handling is best-effort — a DB error
    while deciding what to do with a finished vehicle's output must not turn
    a successful run into a failed one."""
    monkeypatch.setattr(execution_worker, "get_run_count", AsyncMock(side_effect=RuntimeError("db down")))
    task = Task(id=new_id(), job_id=tid(1), entrypoint="", name="t")
    result = await drive_vehicle(
        task, tid(1), _FinishedVehicle(), timeout=None, poll_interval=60, heartbeat_fn=AsyncMock()
    )
    assert result.success


# req: worker, execution, claim, renewed
async def test_renew_claim(orch_ctx):
    """Renewal pushes ``claim_expires_at`` out while the run owns the task and
    refuses once the task was cleared to a new epoch."""
    execution_worker = await register_execution_worker()
    job = await create_job("test_renew_claim", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")
    task = await claim_next_task(execution_worker.id)
    assert task is not None
    await asyncio.sleep(0.01)

    assert await renew_claim(task.id, execution_worker.id, task.run_epoch)
    assert await renew_claim(task.id, execution_worker.id, task.run_epoch + 1) is False
    assert await renew_claim(task.id, execution_worker.id + 1, task.run_epoch) is False

    renewed = await get_task(task.id)
    assert renewed is not None and renewed.claim_expires_at is not None and task.claim_expires_at is not None
    assert renewed.claim_expires_at > task.claim_expires_at

    # A cancelled run keeps ownership while the worker kills it.
    await cancel_job(job.id)
    assert await renew_claim(task.id, execution_worker.id, task.run_epoch)


# req: worker, execution, self stop
@pytest.mark.parametrize(
    "heartbeat, self_stop_after",
    [
        pytest.param(AsyncMock(return_value=EXECUTION_WORKER_STOPPED), timedelta(hours=1), id="marked_stopped"),
        pytest.param(AsyncMock(side_effect=RuntimeError("db down")), timedelta(0), id="no_heartbeat"),
    ],
)
async def test_heartbeat_self_stop_aborts_the_run(orch_ctx, monkeypatch, heartbeat, self_stop_after):
    """Internal: race window. The worker aborts its run and stops when a
    heartbeat finds it STOPPED or none has reached the DB for SELF_STOP_AFTER."""
    monkeypatch.setattr(execution_worker, "SELF_STOP_AFTER", self_stop_after)
    task = Task(id=new_id(), job_id=tid(1), entrypoint="", name="t")
    aborted = asyncio.Event()

    async def abort():
        aborted.set()

    await asyncio.wait_for(
        execution_worker._heartbeat_while_waiting(tid(1), task, asyncio.Event(), 0.01, heartbeat, abort), timeout=5
    )
    assert aborted.is_set()


class _HangingVehicle(_StillRunningVehicle):
    """Runs until terminated."""

    def __init__(self):
        self.terminated = asyncio.Event()

    async def wait(self, handle, timeout):
        await self.terminated.wait()
        return -1, "terminated", None

    async def terminate(self, handle):
        self.terminated.set()


# req: worker, execution, self stop, no report
async def test_drive_vehicle_raises_when_worker_self_stops(orch_ctx):
    """A self-stopped worker's run is terminated and surfaces as WorkerStopped,
    never as a task result."""
    task = Task(id=new_id(), job_id=tid(1), entrypoint="", name="t")
    with pytest.raises(WorkerStopped):
        await drive_vehicle(
            task,
            tid(1),
            _HangingVehicle(),
            timeout=None,
            poll_interval=60,
            heartbeat_fn=AsyncMock(return_value=EXECUTION_WORKER_STOPPED),
            heartbeat_interval=0.01,
        )
