"""Tests for the worker-side sweep of finished jobs' cache folders."""

import asyncio
import logging
from pathlib import Path

from aaiclick.orchestration.execution import cache_sweep
from aaiclick.orchestration.execution.cache_sweep import job_cache_sweeper, sweep_job_caches
from aaiclick.orchestration.execution.debug import ajob_test
from aaiclick.orchestration.factories import create_job, create_task
from aaiclick.orchestration.fixtures.cache_pipelines import cache_probe_pipeline
from aaiclick.orchestration.models import JOB_COMPLETED
from aaiclick.testing import until

_PROBE = "aaiclick.orchestration.fixtures.cache_pipelines.probe"


async def _finished_job_folder(cache_root: Path) -> Path:
    """Run a job that writes its job cache; return that job's folder."""
    job = await ajob_test(cache_probe_pipeline)
    assert job.status == JOB_COMPLETED, job.error
    folder = cache_root / "jobs" / str(job.id)
    assert (folder / "s").is_dir()
    return folder


# req: user_guide/orchestration/runners/cache-job-removed, designs/orchestration/cache-sweep
async def test_sweep_removes_only_finished_jobs(orch_ctx, cache_root):
    finished = await _finished_job_folder(cache_root)
    pending_job = await create_job("cache_pending", create_task(_PROBE, name="cache_pending"))
    jobs = cache_root / "jobs"
    kept = [jobs / str(pending_job.id), jobs / "999999", jobs / "notes"]
    for folder in kept:
        folder.mkdir()
    (jobs / "README").write_text("not a job")

    await sweep_job_caches(set())

    assert not finished.exists()
    assert all(folder.is_dir() for folder in kept)
    assert (jobs / "README").is_file()
    assert (cache_root / "global" / "probe").is_dir()


# req: designs/orchestration/cache-sweep
async def test_undeletable_folder_warns_once(orch_ctx, cache_root, monkeypatch, caplog):
    finished = await _finished_job_folder(cache_root)
    # rmtree(ignore_errors=True) leaves what it cannot delete and returns.
    monkeypatch.setattr(cache_sweep.shutil, "rmtree", lambda path, ignore_errors: None)
    warned: set[str] = set()
    with caplog.at_level(logging.WARNING, logger=cache_sweep.__name__):
        await sweep_job_caches(warned)
        await sweep_job_caches(warned)

    assert [p.name for p in finished.parent.glob(f".{finished.name}.*.removing")]
    assert [r.levelname for r in caplog.records] == ["WARNING"]
    assert finished.name in caplog.records[0].getMessage()


# req: designs/orchestration/cache-sweep
async def test_sweep_finishes_a_removal_an_earlier_sweep_started(orch_ctx, cache_root):
    interrupted = cache_root / "jobs" / ".5.removing"
    (interrupted / "tiles").mkdir(parents=True)

    await sweep_job_caches(set())

    assert not interrupted.exists()


# req: designs/orchestration/cache-sweep
async def test_stuck_removal_does_not_block_the_next_one(orch_ctx, cache_root):
    finished = await _finished_job_folder(cache_root)
    stuck = finished.with_name(f".{finished.name}.removing")
    (stuck / "undeletable").mkdir(parents=True)

    await sweep_job_caches({stuck.name})

    assert not finished.exists()


# req: designs/orchestration/cache-sweep
async def test_two_workers_sweeping_one_root_do_not_warn(orch_ctx, cache_root, caplog):
    finished = await _finished_job_folder(cache_root)
    with caplog.at_level(logging.WARNING, logger=cache_sweep.__name__):
        await asyncio.gather(*(sweep_job_caches(set()) for _ in range(4)))

    assert not any(cache_root.joinpath("jobs").iterdir()), finished
    assert caplog.records == []


# req: designs/orchestration/cache-sweep
async def test_sweeper_runs_while_the_worker_does(orch_ctx, cache_root):
    finished = await _finished_job_folder(cache_root)
    async with job_cache_sweeper(interval=0.01):
        await until(lambda: not finished.exists(), what="job cache swept")
