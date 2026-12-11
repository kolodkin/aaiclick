"""Tests for task cache directories (``aaiclick.orchestration.cache``)."""

import stat
from pathlib import Path

import pytest

from aaiclick.data.object.refs import native_ref
from aaiclick.data.object_context import object_context
from aaiclick.orchestration import get_job_result
from aaiclick.orchestration.cache import (
    ENV_CACHE_DIR,
    ENV_CACHE_GLOBAL_DIR,
    ENV_CACHE_JOB_DIR,
    ENV_DOCKER_CACHE_DIR,
    ENV_K8S_CACHE_PVC,
    CacheDirectory,
    GlobalCache,
    ScopeDirs,
    bind_caches,
    cache_params,
    host_scope_dirs,
    make_shared_dir,
    prepare_host_scope_dirs,
    task_scope_dirs,
    validate_cache_config,
)
from aaiclick.orchestration.execution.debug import ajob_test
from aaiclick.orchestration.execution.runner import run_job_tasks
from aaiclick.orchestration.factories import create_job, create_task
from aaiclick.orchestration.fixtures.cache_pipelines import cache_probe_pipeline, probe
from aaiclick.orchestration.jobs import get_tasks_for_job
from aaiclick.orchestration.models import JOB_COMPLETED

_PROBE = "aaiclick.orchestration.fixtures.cache_pipelines.probe"


# req: user_guide/orchestration/runners/cache-names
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


def test_task_scope_dirs_prefers_task_env(cache_root, monkeypatch):
    assert task_scope_dirs(7) == ScopeDirs(cache_root / "global", cache_root / "jobs" / "7")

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


# Annotations set at runtime: a name no checker can resolve, as in a task module with a broken import.
def _unresolvable(x, cache=GlobalCache("d")):
    return x, cache


_unresolvable.__annotations__ = {"x": "Missing", "cache": "GlobalCache"}


def test_cache_default_injected_when_hints_unresolvable():
    """An annotation that cannot be evaluated must not hide a cache carried by a default."""
    assert [(n, c.name) for n, c in cache_params(_unresolvable).items()] == [("cache", "d")]


def _annotated_only(root, x):
    return root, x


_annotated_only.__annotations__ = {"root": "GlobalCache", "x": "Missing"}


def test_cache_annotation_found_beside_an_unresolvable_one():
    assert list(cache_params(_annotated_only)) == ["root"]


def test_file_in_place_of_a_cache_folder_is_refused(cache_root, monkeypatch):
    monkeypatch.setenv(ENV_DOCKER_CACHE_DIR, "/host/c")
    (cache_root / "global").mkdir()
    (cache_root / "global" / "probe").write_text("")
    with pytest.raises(FileExistsError):
        bind_caches(probe.func, 7)


# req: user_guide/task_interface/cache-env
async def test_shell_task_sees_the_folders_python_tasks_get(orch_ctx, cache_root):
    command = (
        'printf \'{"global": "%s", "job": "%s"}\' "$AAICLICK_CACHE_GLOBAL_DIR" "$AAICLICK_CACHE_JOB_DIR"'
        ' > "$AAICLICK_IO_DIR/out.json"'
    )
    job = await create_job("cache_shell", create_task(None, entry_type="shell", command=["sh", "-c", command]))
    await run_job_tasks(job)

    assert job.status == JOB_COMPLETED, job.error
    dirs = host_scope_dirs(job.id)
    task = (await get_tasks_for_job(job.id))[0]
    assert task.result == native_ref({"global": str(dirs.global_dir), "job": str(dirs.job_dir)})


# req: designs/orchestration/cache-layout
@pytest.mark.parametrize("setting", [ENV_DOCKER_CACHE_DIR, ENV_K8S_CACHE_PVC])
def test_worker_creates_world_writable_scope_folders_for_containers(cache_root, monkeypatch, setting):
    prepare_host_scope_dirs(7)
    assert not (cache_root / "global").exists()

    monkeypatch.setenv(setting, "/host/c")
    prepare_host_scope_dirs(7)
    for folder in (cache_root / "global", cache_root / "jobs" / "7"):
        assert stat.S_IMODE(folder.stat().st_mode) == 0o777


# req: designs/orchestration/cache-layout
def test_scope_roots_stay_writable_for_containers_after_a_worker_side_task(cache_root, monkeypatch):
    monkeypatch.setenv(ENV_DOCKER_CACHE_DIR, "/host/c")
    bind_caches(probe.func, 7)
    prepare_host_scope_dirs(7)
    for folder in (cache_root / "global", cache_root / "jobs" / "7"):
        assert stat.S_IMODE(folder.stat().st_mode) == 0o777


def test_symlinked_cache_folder_is_refused_when_shared_with_containers(cache_root, monkeypatch, tmp_path_factory):
    monkeypatch.setenv(ENV_DOCKER_CACHE_DIR, "/host/c")
    (cache_root / "global").mkdir()
    (cache_root / "global" / "probe").symlink_to(tmp_path_factory.mktemp("outside"))
    with pytest.raises(RuntimeError, match="symlink"):
        bind_caches(probe.func, 7)


# req: designs/orchestration/cache-config-validation
@pytest.mark.parametrize("docker_dir", ["relative/c", "/host/c:ro", "/host/c,x", "/"])
def test_validate_cache_config_rejects_a_bad_docker_dir(cache_root, monkeypatch, docker_dir):
    monkeypatch.setenv(ENV_DOCKER_CACHE_DIR, docker_dir)
    with pytest.raises(ValueError, match=ENV_DOCKER_CACHE_DIR):
        validate_cache_config(container_cache=True)


# req: designs/orchestration/cache-config-validation
def test_validate_cache_config_requires_an_explicit_root(cache_root, monkeypatch):
    monkeypatch.delenv(ENV_CACHE_DIR)
    with pytest.raises(ValueError, match=f"{ENV_CACHE_DIR} must be set"):
        validate_cache_config(container_cache=True)


# req: designs/orchestration/cache-config-validation
def test_validate_cache_config_requires_the_root_to_exist(cache_root, monkeypatch):
    monkeypatch.setenv(ENV_CACHE_DIR, str(cache_root / "not-mounted"))
    with pytest.raises(ValueError, match=f"{ENV_CACHE_DIR}.*does not exist"):
        validate_cache_config(container_cache=True)
    assert not (cache_root / "not-mounted").exists()


def test_validate_cache_config_accepts_a_usable_setup(cache_root, monkeypatch):
    validate_cache_config(container_cache=False)
    monkeypatch.setenv(ENV_DOCKER_CACHE_DIR, "/host/c")
    validate_cache_config(container_cache=True)
