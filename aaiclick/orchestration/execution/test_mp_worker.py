"""Tests for multiprocessing worker."""

import asyncio
from unittest.mock import Mock
from uuid import UUID

import pytest
from sqlmodel import select

from ...testing import get_task_runs, until
from ..background.test_cancelled_cleanup import run_cancelled_cleanup
from ..factories import create_job, create_task
from ..models import TASK_CANCELLED, TASK_COMPLETED, TASK_PENDING_FAILURE_CLEANUP, TASK_RUNNING, Task
from ..orch_context import get_ch_client, get_sql_session
from . import mp_worker
from .claiming import cancel_job
from .execution_worker import register_execution_worker
from .mp_worker import _ChildHandle, _MpVehicle, mp_worker_main_loop

pytestmark = pytest.mark.usefixtures("fast_poll")


# req: worker, execution, child process
async def test_mp_worker_executes_task(orch_ctx_no_ch):
    """Test that mp worker executes a task in a child process."""
    job = await create_job(
        "test_mp_job",
        "aaiclick.orchestration.fixtures.sample_tasks.simple_task",
    )

    tasks_executed = await mp_worker_main_loop(
        max_tasks=1,
        install_signal_handlers=False,
        max_empty_polls=1,
    )

    assert tasks_executed == 1

    async with get_sql_session() as session:
        result = await session.execute(select(Task).where(Task.job_id == job.id))
        task = result.scalar_one()
        assert task.status == TASK_COMPLETED


async def test_mp_worker_handles_failure(orch_ctx_no_ch):
    """Test that mp worker handles task failures from child process.

    Asserts the recorded error matches the message raised by ``failing_task``
    so a child crash on chdb setup, an exit-code-only failure, or a timeout
    can't masquerade as a passing test.
    """
    job = await create_job(
        "test_mp_failing_job",
        "aaiclick.orchestration.fixtures.sample_tasks.failing_task",
    )

    tasks_executed = await mp_worker_main_loop(
        max_tasks=1,
        install_signal_handlers=False,
        max_empty_polls=1,
    )

    assert tasks_executed == 0

    async with get_sql_session() as session:
        result = await session.execute(select(Task).where(Task.job_id == job.id))
        task = result.scalar_one()
        assert task.status == TASK_PENDING_FAILURE_CLEANUP
        assert task.error == "This task failed intentionally"


async def test_mp_worker_no_tasks(orch_ctx_no_ch):
    """Test that mp worker exits after max_empty_polls with no tasks."""
    tasks_executed = await mp_worker_main_loop(
        install_signal_handlers=False,
        max_empty_polls=1,
    )

    assert tasks_executed == 0


async def test_mp_worker_main_loop_rejects_bad_runner(monkeypatch):
    """The loop that dispatches container tasks validates AAICLICK_RUNNER
    before claiming anything, whoever starts it (CLI or e2e harness)."""
    monkeypatch.setenv("AAICLICK_RUNNER", "podman")
    with pytest.raises(ValueError, match="AAICLICK_RUNNER"):
        await mp_worker_main_loop(max_tasks=1, install_signal_handlers=False, max_empty_polls=1)


async def test_mp_worker_main_loop_refuses_clickhouse(orch_ctx_no_ch, monkeypatch):
    """The parent claims and updates tasks over SQL only; a ClickHouse call
    there would take the chdb lock its children need."""

    async def loop_body(**_kwargs) -> int:
        with pytest.raises(RuntimeError, match="must not query ClickHouse"):
            await get_ch_client().query("SELECT 1")
        return 0

    monkeypatch.setattr(mp_worker, "_execution_worker_loop", loop_body)
    assert await mp_worker_main_loop(install_signal_handlers=False) == 0


async def _task_row(job_id: UUID) -> Task:
    async with get_sql_session() as session:
        return (await session.execute(select(Task).where(Task.job_id == job_id))).scalar_one()


# req: job, cancel, running task
async def test_mp_worker_kills_cancelled_module_task(orch_ctx_no_ch):
    """Cancelling a running module task kills its child instead of waiting for
    it to finish; the task then settles to CANCELLED."""
    job = await create_job(
        "test_mp_cancel",
        create_task("aaiclick.orchestration.fixtures.sample_tasks.slow_task", {"seconds": 60.0, "steps": 600}),
    )
    loop = asyncio.create_task(mp_worker_main_loop(max_tasks=1, install_signal_handlers=False, max_empty_polls=1))

    async def running() -> bool:
        return [r.status for r in await get_task_runs((await _task_row(job.id)).id)] == [TASK_RUNNING]

    await until(running, timeout=15)

    await cancel_job(job.id)
    await asyncio.wait_for(loop, timeout=15)

    assert (await _task_row(job.id)).execution_worker_id is None
    await run_cancelled_cleanup()
    assert (await _task_row(job.id)).status == TASK_CANCELLED


async def test_cleanup_kills_live_child_and_releases(orch_ctx_no_ch):
    """A run that unwinds while its child still runs (the worker is stopping)
    leaves no process behind, and gives the hand-off back after the child is gone."""
    job = await create_job(
        "test_mp_cleanup",
        create_task("aaiclick.orchestration.fixtures.sample_tasks.slow_task", {"seconds": 60.0, "steps": 600}),
    )
    worker = await register_execution_worker()
    vehicle = _MpVehicle()
    handle = await vehicle.launch(await _task_row(job.id), worker.id)
    alive_at_release: list[bool] = []
    handle = handle._replace(
        release=Mock(side_effect=lambda _timeout: alive_at_release.append(handle.proc.is_alive()) or True)
    )

    await vehicle.cleanup(handle)

    assert not handle.proc.is_alive()
    assert alive_at_release == [False]


async def _finished_child_handle(release: Mock) -> _ChildHandle:
    job = await create_job("test_mp_release", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")
    handle = await _MpVehicle().launch(await _task_row(job.id), (await register_execution_worker()).id)
    await asyncio.to_thread(handle.proc.join, 30)
    return handle._replace(release=release)


# req: deploy, modes, local, workers, query end
async def test_cleanup_waits_for_the_childs_running_query(orch_ctx_no_ch):
    """A cancelled task ends only once its last query has returned, as if the
    query ran inside the task: nothing is written after the task is reported."""
    release = Mock(side_effect=[False, False, True])

    await _MpVehicle().cleanup(await _finished_child_handle(release))

    assert release.call_count == 3


async def test_cleanup_of_a_stopping_worker_does_not_wait_for_the_query(orch_ctx_no_ch):
    """Failure path: the server is stopping, so a long query must not hold it."""
    release = Mock(return_value=False)
    handle = await _finished_child_handle(release)

    async def stopping() -> None:
        try:
            await asyncio.Event().wait()
        finally:
            await _MpVehicle().cleanup(handle)

    task = asyncio.create_task(stopping())
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=10)

    release.assert_called_once()
