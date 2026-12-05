"""Tests for registered jobs CRUD operations."""

from datetime import datetime
from unittest.mock import AsyncMock

import pytest
from sqlmodel import select

from ..datetime_utils import utc_now
from . import docker_config
from . import registered_jobs as registered_jobs_module
from .docker_config import GitDetectionError
from .factories import resolve_job_config
from .models import PRESERVATION_FULL, PRESERVATION_NONE, RUN_MANUAL, RegisteredJob, Task
from .orch_context import get_sql_session
from .registered_jobs import (
    compute_next_run,
    disable_job,
    enable_job,
    get_registered_job,
    list_registered_jobs,
    register_job,
    run_job,
)


# design: designs/orchestration/cron-scheduling
@pytest.mark.parametrize(
    "schedule, after, expected",
    [
        pytest.param(
            "0 8 * * *",
            datetime(2026, 4, 4, 7, 0, 0),
            datetime(2026, 4, 4, 8, 0, 0),
            id="daily-later-today",
        ),
        pytest.param(
            "0 8 * * *",
            datetime(2026, 4, 4, 9, 0, 0),
            datetime(2026, 4, 5, 8, 0, 0),
            id="daily-already-past-rolls-to-tomorrow",
        ),
        pytest.param(
            "*/5 * * * *",
            datetime(2026, 4, 4, 12, 3, 0),
            datetime(2026, 4, 4, 12, 5, 0),
            id="every-5-minutes",
        ),
    ],
)
def test_compute_next_run(schedule, after, expected):
    assert compute_next_run(schedule, after=after) == expected


# req: user_guide/orchestration/running_jobs/register-job
async def test_register_job(orch_ctx):
    """An unscheduled registration persists enabled, with no next run."""
    await register_job(
        name="test_etl",
        entrypoint="myapp.pipelines.etl_job",
    )
    job = await get_registered_job("test_etl")
    assert job is not None
    assert job.entrypoint == "myapp.pipelines.etl_job"
    assert job.enabled is True
    assert job.next_run_at is None


# req: user_guide/orchestration/running_jobs/register-job
async def test_register_job_with_schedule(orch_ctx):
    job = await register_job(
        name="scheduled_etl",
        entrypoint="myapp.pipelines.etl_job",
        schedule="0 8 * * *",
    )
    assert job.schedule == "0 8 * * *"
    assert job.next_run_at is not None
    assert job.next_run_at > utc_now()


# req: user_guide/orchestration/running_jobs/register-job
# design: designs/orchestration/registered-job-catalog
async def test_register_job_with_kwargs(orch_ctx):
    await register_job(
        name="param_etl",
        entrypoint="myapp.pipelines.etl_job",
        default_kwargs={"url": "https://example.com/data.parquet"},
    )
    job = await get_registered_job("param_etl")
    assert job is not None
    assert job.default_kwargs == {"url": "https://example.com/data.parquet"}


# req: user_guide/orchestration/running_jobs/register-job-replace
# design: designs/orchestration/registered-job-catalog
async def test_register_job_duplicate_raises(orch_ctx):
    await register_job(name="dup_job", entrypoint="myapp.dup")
    with pytest.raises(ValueError, match="already exists"):
        await register_job(name="dup_job", entrypoint="myapp.dup")


async def test_register_job_disabled_no_next_run(orch_ctx):
    job = await register_job(
        name="disabled_etl",
        entrypoint="myapp.pipelines.etl_job",
        schedule="0 8 * * *",
        enabled=False,
    )
    assert job.enabled is False
    assert job.next_run_at is None


async def test_get_registered_job(orch_ctx):
    await register_job(name="lookup_job", entrypoint="myapp.lookup")
    job = await get_registered_job("lookup_job")
    assert job is not None
    assert job.name == "lookup_job"


async def test_get_registered_job_not_found(orch_ctx):
    result = await get_registered_job("nonexistent")
    assert result is None


async def test_replace_creates_new(orch_ctx):
    job = await register_job(
        replace=True,
        name="upsert_new",
        entrypoint="myapp.upsert_new",
        schedule="*/10 * * * *",
    )
    assert job.name == "upsert_new"
    assert job.schedule == "*/10 * * * *"
    assert job.next_run_at is not None


# req: user_guide/orchestration/running_jobs/register-job-replace
# design: designs/orchestration/registered-job-catalog
async def test_replace_updates_existing(orch_ctx):
    original = await register_job(
        name="upsert_existing",
        entrypoint="myapp.old_entrypoint",
    )
    updated = await register_job(
        replace=True,
        name="upsert_existing",
        entrypoint="myapp.new_entrypoint",
        schedule="0 12 * * *",
        default_kwargs={"key": "value"},
    )
    assert updated.id == original.id
    assert updated.entrypoint == "myapp.new_entrypoint"
    assert updated.schedule == "0 12 * * *"
    assert updated.default_kwargs == {"key": "value"}
    assert updated.next_run_at is not None
    assert updated.updated_at > original.updated_at


# req: user_guide/orchestration/running_jobs/manage-registrations
# design: designs/orchestration/registered-job-catalog
async def test_enable_job(orch_ctx):
    created = await register_job(
        name="to_enable",
        entrypoint="myapp.to_enable",
        schedule="0 6 * * *",
        enabled=False,
    )
    returned = await enable_job("to_enable")
    assert returned.id == created.id
    assert returned.enabled is True
    assert returned.next_run_at is not None


async def test_enable_job_not_found(orch_ctx):
    with pytest.raises(ValueError, match="not found"):
        await enable_job("ghost_job")


# req: user_guide/orchestration/running_jobs/manage-registrations
# design: designs/orchestration/registered-job-catalog
async def test_disable_job(orch_ctx):
    created = await register_job(
        name="to_disable",
        entrypoint="myapp.to_disable",
        schedule="0 6 * * *",
    )
    returned = await disable_job("to_disable")
    assert returned.id == created.id
    assert returned.enabled is False
    assert returned.next_run_at is None


async def test_disable_job_not_found(orch_ctx):
    with pytest.raises(ValueError, match="not found"):
        await disable_job("ghost_job")


# req: user_guide/orchestration/running_jobs/manage-registrations
async def test_list_registered_jobs(orch_ctx):
    await register_job(name="list_a", entrypoint="myapp.a")
    await register_job(name="list_b", entrypoint="myapp.b", enabled=False)
    await register_job(name="list_c", entrypoint="myapp.c")

    all_jobs = await list_registered_jobs()
    names = [j.name for j in all_jobs]
    assert "list_a" in names
    assert "list_b" in names
    assert "list_c" in names

    enabled_jobs = await list_registered_jobs(enabled_only=True)
    enabled_names = [j.name for j in enabled_jobs]
    assert "list_a" in enabled_names
    assert "list_b" not in enabled_names
    assert "list_c" in enabled_names


# req: user_guide/orchestration/running_jobs/run-job
# design: designs/orchestration/run-job-links-registration
async def test_run_job_does_not_register(orch_ctx):
    job = await run_job("no_reg", "myapp.no_reg")
    assert job.run_type == RUN_MANUAL
    assert job.registered_job_id is None

    reg = await get_registered_job("no_reg")
    assert reg is None


# design: designs/orchestration/run-job-links-registration
async def test_run_job_creates_entry_task(orch_ctx):
    job = await run_job("task_check", "myapp.task_check", kwargs={"x": 1})

    async with get_sql_session() as session:
        result = await session.execute(select(Task).where(Task.job_id == job.id))
        tasks = list(result.scalars().all())

    assert len(tasks) == 1
    assert tasks[0].entrypoint == "myapp.task_check"
    assert tasks[0].kwargs == {"x": 1}


# req: user_guide/orchestration/running_jobs/run-job
# design: designs/orchestration/run-job-links-registration
async def test_run_job_merges_default_kwargs(orch_ctx):
    await register_job(
        name="merge_kw",
        entrypoint="myapp.merge_kw",
        default_kwargs={"a": 1, "b": 2},
    )
    job = await run_job("merge_kw", "myapp.merge_kw", kwargs={"b": 99, "c": 3})

    async with get_sql_session() as session:
        result = await session.execute(select(Task).where(Task.job_id == job.id))
        task = result.scalar_one()

    assert task.kwargs == {"a": 1, "b": 99, "c": 3}


# req: user_guide/orchestration/running_jobs/run-job
# design: designs/orchestration/run-job-links-registration
async def test_run_job_with_existing_registration(orch_ctx):
    reg = await register_job(
        name="existing_reg",
        entrypoint="myapp.existing",
        schedule="0 8 * * *",
    )
    job = await run_job("existing_reg", "myapp.existing")
    assert job.registered_job_id == reg.id
    assert job.run_type == RUN_MANUAL


# resolve_job_config precedence chain


# req: user_guide/orchestration/running_jobs/preservation-mode-precedence
# design: designs/orchestration/preservation-precedence
@pytest.mark.parametrize(
    "explicit, registered, expected",
    [
        pytest.param(
            PRESERVATION_NONE,
            RegisteredJob(id=1, name="x", entrypoint="foo", preservation_mode=PRESERVATION_FULL),
            PRESERVATION_NONE,
            id="explicit-wins-over-registered",
        ),
        pytest.param(None, None, PRESERVATION_NONE, id="hardcoded-fallback"),
    ],
)
def test_resolve_job_config_without_env(monkeypatch, explicit, registered, expected):
    monkeypatch.delenv("AAICLICK_DEFAULT_PRESERVATION_MODE", raising=False)
    assert resolve_job_config(explicit, registered) == expected


# req: user_guide/orchestration/running_jobs/preservation-mode-precedence
# design: designs/orchestration/preservation-precedence
@pytest.mark.parametrize(
    "env_mode, registered",
    [
        pytest.param(
            "NONE",
            RegisteredJob(id=1, name="x", entrypoint="foo", preservation_mode=PRESERVATION_FULL),
            id="registered-wins-over-env",
        ),
        pytest.param(
            "FULL",
            RegisteredJob(id=1, name="x", entrypoint="foo"),
            id="env-wins-when-no-registered-default",
        ),
    ],
)
def test_resolve_job_config_with_env(monkeypatch, env_mode, registered):
    monkeypatch.setenv("AAICLICK_DEFAULT_PRESERVATION_MODE", env_mode)
    assert resolve_job_config(None, registered) == PRESERVATION_FULL


# register_job with preservation_mode


async def test_register_job_persists_preservation_mode(orch_ctx):
    reg = await register_job(
        name="full_job",
        entrypoint="myapp.full_pipeline",
        preservation_mode=PRESERVATION_FULL,
    )
    assert reg.preservation_mode == PRESERVATION_FULL

    fetched = await get_registered_job("full_job")
    assert fetched is not None
    assert fetched.preservation_mode == PRESERVATION_FULL


# run_job inherits registered-job defaults


# req: user_guide/orchestration/running_jobs/preservation-mode-precedence
# design: designs/orchestration/preservation-precedence
async def test_run_job_inherits_registered_preservation_mode(orch_ctx, monkeypatch):
    monkeypatch.delenv("AAICLICK_DEFAULT_PRESERVATION_MODE", raising=False)
    await register_job(
        name="full_inherited",
        entrypoint="myapp.full_pipeline",
        preservation_mode=PRESERVATION_FULL,
    )
    job = await run_job("full_inherited", "myapp.full_pipeline")
    assert job.preservation_mode == PRESERVATION_FULL


# req: user_guide/orchestration/running_jobs/preservation-mode-precedence, user_guide/orchestration/running_jobs/preservation-modes
# arch: designs/architecture/job-driven-cleanup
# design: designs/orchestration/preservation-precedence
async def test_run_job_override_beats_registered_default(orch_ctx, monkeypatch):
    monkeypatch.delenv("AAICLICK_DEFAULT_PRESERVATION_MODE", raising=False)
    await register_job(
        name="override_test",
        entrypoint="myapp.foo",
        preservation_mode=PRESERVATION_FULL,
    )
    job = await run_job(
        "override_test",
        "myapp.foo",
        preservation_mode=PRESERVATION_NONE,
    )
    assert job.preservation_mode == PRESERVATION_NONE


# shell tasks and prebuilt images via the submission API


# req: user_guide/orchestration/runners/shell-tasks
async def test_run_job_shell_requires_command():
    # validate_task_entry runs before any DB access, so no fixture needed
    with pytest.raises(ValueError, match="shell.*command"):
        await run_job("j", "", entry_type="shell", command=None)


# design: designs/task_interface/jvm-validation
async def test_run_job_jvm_requires_image_source(orch_ctx):
    # No registration and no image ⇒ subprocess — jvm has no host-JVM contract
    with pytest.raises(ValueError, match="jvm.*image source"):
        await run_job("jvm_job", "com.example.Pipeline", entry_type="jvm")


# req: user_guide/orchestration/runners/image-source
# design: designs/orchestration/selecting-image-source
async def test_run_job_image_and_git_mutually_exclusive():
    with pytest.raises(ValueError, match="mutually exclusive"):
        await run_job("j", "m.f", image="python:3.12", git_sha="a" * 40)


# req: user_guide/orchestration/runners/image-source
# design: designs/orchestration/selecting-image-source
async def test_run_job_image_and_build_mutually_exclusive():
    with pytest.raises(ValueError, match="mutually exclusive"):
        await run_job("j", "m.f", image="python:3.12", build=True)


# req: user_guide/orchestration/running_jobs/register-job-runner
@pytest.mark.parametrize("replace", [False, True])
@pytest.mark.parametrize(
    "fields, message",
    [
        pytest.param({"git_remote": "git@x:r.git"}, "without build.*git_remote", id="git-remote"),
        pytest.param({"dockerfile": "Dockerfile.gpu"}, "without build.*dockerfile", id="dockerfile"),
        pytest.param({"image": "python:3.12", "build": True}, "mutually exclusive", id="image-and-build"),
        pytest.param({"resources": {"cpus": "1"}}, "resources require an image source", id="resources-on-subprocess"),
    ],
)
async def test_registration_rejects_build_modifiers_without_build(orch_ctx, replace, fields, message):
    with pytest.raises(ValueError, match=message):
        await register_job(name="bad_reg", entrypoint="myapp.bad", replace=replace, **fields)
    assert await get_registered_job("bad_reg") is None


# req: user_guide/orchestration/running_jobs/register-job-runner
# design: designs/kubernetes_runner/job-resources
async def test_register_job_persists_build_and_resources(orch_ctx):
    await register_job(
        name="built",
        entrypoint="myapp.built",
        build=True,
        git_remote="git@x:r.git",
        resources={"cpus": "1"},
    )
    fetched = await get_registered_job("built")
    assert fetched is not None
    assert fetched.build is True
    assert fetched.resources == {"cpus": "1"}


# req: user_guide/orchestration/runners/job-resources
# design: designs/kubernetes_runner/job-resources
async def test_run_job_resources_fall_back_to_registration(orch_ctx, monkeypatch):
    monkeypatch.setattr(registered_jobs_module, "is_local", lambda: False)
    await register_job(name="res_reg", entrypoint="myapp.res", image="python:3.12", resources={"cpus": "1"})
    job = await run_job("res_reg", "myapp.res")
    assert job.resources == {"cpus": "1"}
    job = await run_job("res_reg", "myapp.res", resources={"cpus": "2"})
    assert job.resources == {"cpus": "2"}


# req: user_guide/orchestration/runners/container-runners-need-distributed
# arch: designs/architecture/worker-runner, designs/architecture/backend-capabilities
async def test_run_job_rejects_container_source_in_local_mode(orch_ctx, monkeypatch):
    monkeypatch.setattr(registered_jobs_module, "is_local", lambda: True)
    with pytest.raises(ValueError, match="distributed mode"):
        await run_job("local_img", "myapp.local", image="python:3.12")


async def test_run_job_local_mode_check_precedes_git_autodetect(orch_ctx, monkeypatch):
    """A dirty tree must not mask the real problem: the local backend cannot run containers."""
    monkeypatch.setattr(registered_jobs_module, "is_local", lambda: True)
    monkeypatch.setattr(docker_config, "auto_detect_git_sha", AsyncMock(side_effect=GitDetectionError("dirty tree")))
    with pytest.raises(ValueError, match="distributed mode"):
        await run_job("local_build", "myapp.local", build=True)


# req: user_guide/orchestration/runners/shell-tasks
async def test_run_job_shell_creates_shell_task(orch_ctx):
    job = await run_job(
        "shell_task",
        "",
        entry_type="shell",
        command=["echo", "hello"],
        command_env={"FOO": "bar"},
    )
    async with get_sql_session() as session:
        result = await session.execute(select(Task).where(Task.job_id == job.id))
        task = result.scalar_one()
    assert task.entry_type == "shell"
    assert task.command == ["echo", "hello"]
    assert task.command_env == {"FOO": "bar"}


# req: user_guide/orchestration/running_jobs/register-job-runner
async def test_register_job_with_image(orch_ctx):
    await register_job(
        name="prebuilt_job",
        entrypoint="myapp.prebuilt",
        image="python:3.12",
    )
    fetched = await get_registered_job("prebuilt_job")
    assert fetched is not None
    assert fetched.image == "python:3.12"


async def test_replace_job_with_image(orch_ctx):
    await register_job(
        replace=True,
        name="upsert_prebuilt",
        entrypoint="myapp.prebuilt",
        image="python:3.12",
    )
    fetched = await get_registered_job("upsert_prebuilt")
    assert fetched is not None
    assert fetched.image == "python:3.12"
