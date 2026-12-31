"""Tests for the execution workers of ``local start`` when it runs several.

The pytest process plays the server: it owns the chdb session (``orch_ctx``),
and the task children reach ClickHouse through it.
"""

import asyncio
import multiprocessing
from contextlib import suppress

import pytest
from sqlmodel import select

from aaiclick.backend import is_chdb
from aaiclick.testing import get_task_runs, until

from ..factories import create_job, create_task
from ..models import TASK_COMPLETED, TASK_PENDING_FAILURE_CLEANUP, TASK_RUNNING, Job, Task
from ..orch_context import get_sql_session
from .execution_worker import list_execution_workers
from .mp_worker import local_workers_main_loop

pytestmark = pytest.mark.usefixtures("fast_poll")

SAMPLE = "aaiclick.orchestration.fixtures.sample_tasks"


async def _task(job: Job) -> Task:
    async with get_sql_session() as session:
        return (await session.execute(select(Task).where(Task.job_id == job.id))).scalar_one()


# req: deploy, modes, local, workers
async def test_two_workers_overlap_tasks(orch_ctx):
    jobs = [await create_job(f"overlap_{i}", create_task(f"{SAMPLE}.slow_task", {"seconds": 3.0})) for i in range(2)]

    assert await local_workers_main_loop(2, asyncio.Event(), max_empty_polls=1) == 2

    first, second = [(await get_task_runs((await _task(job)).id))[0] for job in jobs]
    assert first.started_at < second.completed_at
    assert second.started_at < first.completed_at


# req: deploy, modes, local, workers, one chdb
@pytest.mark.skipif(not is_chdb(), reason="only chdb needs the server's session")
async def test_child_uses_the_servers_chdb(orch_ctx):
    """This process holds the chdb directory lock, so a child that opened chdb
    itself would fail: the task completes only through the hand-off."""
    job = await create_job("piped_object", f"{SAMPLE}.object_task")

    assert await local_workers_main_loop(2, asyncio.Event(), max_empty_polls=1) == 1

    assert (await _task(job)).status == TASK_COMPLETED


# req: deploy, modes, local, workers, claim once
async def test_each_task_is_claimed_once(orch_ctx):
    jobs = [await create_job(f"once_{i}", f"{SAMPLE}.simple_task") for i in range(12)]

    assert await local_workers_main_loop(4, asyncio.Event(), max_empty_polls=1) == 12

    for job in jobs:
        task = await _task(job)
        assert task.status == TASK_COMPLETED
        assert len(await get_task_runs(task.id)) == 1


# req: deploy, modes, local, workers, stop
async def test_stop_kills_running_children(orch_ctx):
    job = await create_job("stopped", create_task(f"{SAMPLE}.slow_task", {"seconds": 60.0, "steps": 600}))
    loop = asyncio.create_task(local_workers_main_loop(2, asyncio.Event()))

    async def running() -> bool:
        return [r.status for r in await get_task_runs((await _task(job)).id)] == [TASK_RUNNING]

    await until(running, timeout=15)
    assert multiprocessing.active_children()

    loop.cancel()
    with suppress(asyncio.CancelledError):
        await loop

    await until(lambda: not multiprocessing.active_children(), timeout=10)


# req: deploy, modes, local, workers, images
async def test_image_task_is_refused(orch_ctx):
    refused = await create_job("needs_image", create_task(f"{SAMPLE}.simple_task", image="reg/img:1"))
    plain = await create_job("plain", f"{SAMPLE}.simple_task")

    assert await local_workers_main_loop(2, asyncio.Event(), max_empty_polls=1) == 1

    task = await _task(refused)
    assert task.status == TASK_PENDING_FAILURE_CLEANUP
    assert "no container runner" in (task.error or "")
    assert (await _task(plain)).status == TASK_COMPLETED


async def test_each_loop_registers_a_worker(orch_ctx):
    await local_workers_main_loop(3, asyncio.Event(), max_empty_polls=1)

    assert len(await list_execution_workers()) == 3
