"""Tests for task cache directories (``aaiclick.orchestration.cache``)."""

import stat
from pathlib import Path

import pytest

from aaiclick.data.object_context import object_context
from aaiclick.orchestration import get_job_result
from aaiclick.orchestration.cache import (
    ENV_CACHE_DIR,
    ENV_CACHE_GLOBAL_DIR,
    ENV_CACHE_JOB_DIR,
    CacheDirectory,
    GlobalCache,
    ScopeDirs,
    cache_params,
    make_shared_dir,
    task_scope_dirs,
)
from aaiclick.orchestration.execution.debug import ajob_test
from aaiclick.orchestration.execution.runner import run_job_tasks
from aaiclick.orchestration.factories import create_job, create_task
from aaiclick.orchestration.fixtures.cache_pipelines import cache_probe_pipeline, probe
from aaiclick.orchestration.models import JOB_COMPLETED

_PROBE = "aaiclick.orchestration.fixtures.cache_pipelines.probe"


@pytest.fixture
def cache_root(monkeypatch, tmp_path) -> Path:
    """The worker's cache root pinned to a temp dir, outside any container."""
    monkeypatch.setenv(ENV_CACHE_DIR, str(tmp_path))
    monkeypatch.delenv(ENV_CACHE_GLOBAL_DIR, raising=False)
    monkeypatch.delenv(ENV_CACHE_JOB_DIR, raising=False)
    return tmp_path


@pytest.mark.parametrize("name", ["", ".", "..", "a/b", "a b"])
def test_invalid_cache_name_raises(name):
    with pytest.raises(ValueError, match="cache name"):
        GlobalCache(name)


def test_unbound_cache_path_raises():
    with pytest.raises(RuntimeError, match="not bound"):
        _ = GlobalCache("clip").path


def test_cache_directory_is_abstract():
    with pytest.raises(TypeError, match="GlobalCache or JobCache"):
        CacheDirectory()


def test_task_scope_dirs_prefers_task_env(monkeypatch, tmp_path):
    monkeypatch.setenv(ENV_CACHE_DIR, str(tmp_path))
    monkeypatch.delenv(ENV_CACHE_GLOBAL_DIR, raising=False)
    monkeypatch.delenv(ENV_CACHE_JOB_DIR, raising=False)
    assert task_scope_dirs(7) == ScopeDirs(tmp_path / "global", tmp_path / "jobs" / "7")

    monkeypatch.setenv(ENV_CACHE_GLOBAL_DIR, "/c/global")
    monkeypatch.setenv(ENV_CACHE_JOB_DIR, "/c/job")
    assert [str(p) for p in task_scope_dirs(7)] == ["/c/global", "/c/job"]


def test_make_shared_dir_is_world_writable_and_idempotent(tmp_path):
    leaf = tmp_path / "global" / "clip"
    make_shared_dir(leaf)
    make_shared_dir(leaf)
    assert stat.S_IMODE(leaf.stat().st_mode) == 0o777


async def _probe_result(job) -> dict:
    assert job.status == JOB_COMPLETED, f"Job failed: {job.error}"
    async with object_context():
        return await get_job_result(job)


# req: user_guide/orchestration/runners/cache-scopes, user_guide/orchestration/runners/cache-injection, user_guide/orchestration/runners/cache-names
async def test_two_jobs_share_global_and_split_job_cache(orch_ctx, cache_root):
    first = await ajob_test(cache_probe_pipeline)
    second = await ajob_test(cache_probe_pipeline)
    a, b = await _probe_result(first), await _probe_result(second)

    assert a["root"] == b["root"] == str(cache_root / "global")
    assert a["global"] == b["global"] == str(cache_root / "global" / "probe")
    assert a["job"] == str(cache_root / "jobs" / str(first.id) / "s")
    assert b["job"] == str(cache_root / "jobs" / str(second.id) / "s")
    assert all(Path(p).is_dir() for p in (*a.values(), *b.values()))


# req: user_guide/orchestration/runners/cache-injection
def test_passing_a_cache_parameter_raises():
    with pytest.raises(TypeError, match="filled by the framework"):
        probe(cache=GlobalCache("x"))


async def test_stored_kwarg_does_not_override_cache(orch_ctx, cache_root):
    """A kwarg stored under a cache parameter's name (a hand-built task, a
    job submitted with kwargs) never reaches the function."""
    job = await create_job("cache_junk", create_task(_PROBE, {"cache": "junk"}, name="cache_junk"))
    await run_job_tasks(job)
    assert (await _probe_result(job))["global"] == str(cache_root / "global" / "probe")


def _unresolvable(x: "Missing", cache: "GlobalCache" = GlobalCache("d")):  # noqa: F821
    return x, cache


def test_cache_default_injected_when_hints_unresolvable():
    """An annotation that cannot be evaluated must not hide a cache carried by a default."""
    assert [(n, c.name) for n, c in cache_params(_unresolvable).items()] == [("cache", "d")]
