"""Tests for the execution workers of ``local start`` when it runs several.

The pytest process plays the server: it owns the chdb session (``orch_ctx``),
and the task children reach ClickHouse through it.
"""

import asyncio
import multiprocessing
import os
import subprocess
import sys
from contextlib import suppress

import pytest
from sqlmodel import select

from aaiclick.backend import is_chdb
from aaiclick.testing import get_task_runs, until

from ..ch_migrate import MIGRATIONS_DIR, list_migration_files
from ..events import STATE_LISTENING, EventBus, event_bus, get_transport
from ..factories import create_job, create_task
from ..models import TASK_COMPLETED, TASK_PENDING_FAILURE_CLEANUP, TASK_RUNNING, Job, Task
from ..orch_context import get_sql_session
from . import mp_worker
from .claiming import cancel_job
from .execution_worker import list_execution_workers
from .mp_worker import local_workers_main_loop

pytestmark = pytest.mark.usefixtures("fast_poll")

SAMPLE = "aaiclick.orchestration.fixtures.sample_tasks"

# A server on a data directory nothing has migrated yet: four tasks start at once.
_FRESH_SERVER = f"""
import asyncio
from aaiclick.backend import internal_table
from aaiclick.internal_api.setup import setup
from aaiclick.orchestration.factories import create_job
from aaiclick.orchestration.jobs.queries import get_job
from aaiclick.orchestration.local_runtime import local_runtime
from aaiclick.orchestration.orch_context import get_ch_client, orch_context

async def main():
    setup()
    async with local_runtime(), orch_context():
        jobs = [await create_job(f"fresh_{{i}}", "{SAMPLE}.object_task") for i in range(4)]
        while not all([(await get_job(job.id)).status == "COMPLETED" for job in jobs]):
            await asyncio.sleep(0.2)
        rows = await get_ch_client().command(f"SELECT count() FROM {{internal_table('schema_migrations')}}")
        print(f"done={{len(jobs)}} migrations={{rows}}")

asyncio.run(main())
"""


async def _task(job: Job) -> Task:
    async with get_sql_session() as session:
        return (await session.execute(select(Task).where(Task.job_id == job.id))).scalar_one()


# req: deploy, modes, local, workers
async def test_two_workers_overlap_tasks(orch_ctx):
    jobs = [await create_job(f"overlap_{i}", create_task(f"{SAMPLE}.slow_task", {"seconds": 3.0})) for i in range(2)]

    assert await local_workers_main_loop(2, asyncio.Event(), max_empty_polls=1) == 2

    first, second = [(await get_task_runs((await _task(job)).id))[0] for job in jobs]
    assert first.completed_at is not None and second.completed_at is not None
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


# req: deploy, modes, local, workers, live updates
async def test_a_running_childs_writes_signal_the_server(orch_ctx):
    """An open page re-reads the task on each signal. The run is registered by
    the child, so only its own signal can show it before the task ends."""
    job = await create_job("signalled", create_task(f"{SAMPLE}.slow_task", {"seconds": 3.0}))
    bus = EventBus()
    seen: list[tuple[str, int]] = []

    # As the server does; only Postgres has a feed that takes a moment to connect.
    transport, stop = get_transport(), asyncio.Event()
    feed = asyncio.create_task(transport.feed(bus, stop=stop))

    async def listening() -> bool:
        return transport.state == STATE_LISTENING

    await until(listening, timeout=15)
    with event_bus(bus), bus.subscription() as signals:
        loop = asyncio.create_task(local_workers_main_loop(2, asyncio.Event(), max_empty_polls=1))
        loop.add_done_callback(lambda _: bus.close())
        async for _ in signals:
            task = await _task(job)
            seen.append((task.status, len(await get_task_runs(task.id))))
        assert await loop == 1
    stop.set()
    await feed

    assert (TASK_RUNNING, 1) in seen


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


# req: deploy, modes, local, workers, migrate
@pytest.mark.skipif(not is_chdb(), reason="local mode migrates its embedded ClickHouse by itself")
def test_fresh_data_directory_is_migrated_once(tmp_path):
    """Runs in its own process: this one's chdb directory is already migrated."""
    env = os.environ | {
        "AAICLICK_LOCAL_ROOT": str(tmp_path),
        "AAICLICK_CH_URL": f"chdb://{tmp_path}/chdb_data",
        "AAICLICK_LOCAL_EXECUTION_WORKERS": "4",
    }
    env.pop("AAICLICK_SQL_URL", None)

    result = subprocess.run([sys.executable, "-c", _FRESH_SERVER], env=env, capture_output=True, text=True, timeout=120)

    assert result.returncode == 0, result.stderr[-2000:]
    applied_once = len(list_migration_files(MIGRATIONS_DIR))
    assert f"done=4 migrations={applied_once}" in result.stdout, result.stdout + result.stderr[-2000:]


# req: deploy, modes, local, workers, worker failure
async def test_a_failing_worker_does_not_stop_the_others(monkeypatch, caplog):
    """Failure path no real run reaches cheaply: one loop dies on a database
    error while its siblings are mid-task. They finish; the error is logged at
    once and raised when the last one ends."""
    finished: list[int] = []
    calls = iter(range(3))

    async def loop(**_kwargs: object) -> int:
        n = next(calls)
        if n == 0:
            raise RuntimeError("database is locked")
        await asyncio.sleep(0.2)
        finished.append(n)
        return 1

    monkeypatch.setattr(mp_worker, "_execution_worker_loop", loop)

    with pytest.raises(RuntimeError, match="database is locked"):
        await local_workers_main_loop(3, asyncio.Event())

    assert sorted(finished) == [1, 2]
    assert "database is locked" in caplog.text


# req: deploy, modes, local, workers, shell cancel
async def test_cancelled_shell_task_stops_its_command(orch_ctx):
    """The child itself ends a cancelled shell command; killing the child
    alone would leave the command running."""
    marker = "61.375"
    job = await create_job("shell_cancel", create_task(None, entry_type="shell", command=["sleep", marker]))
    stop = asyncio.Event()
    loop = asyncio.create_task(local_workers_main_loop(2, stop))

    def command_pids() -> str:
        return subprocess.run(["pgrep", "-f", f"sleep {marker}"], capture_output=True, text=True).stdout.strip()

    await until(command_pids, timeout=20)
    await cancel_job(job.id)
    await until(lambda: not command_pids(), timeout=20)

    stop.set()
    await asyncio.wait_for(loop, timeout=20)
