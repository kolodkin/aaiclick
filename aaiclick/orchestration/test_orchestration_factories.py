"""Tests for orchestration factory functions."""

from datetime import datetime

import pytest
from sqlalchemy import select

from aaiclick.orchestration.decorators import TaskFactory, job, task
from aaiclick.orchestration.execution.image_build_task import IMAGE_BUILD_ENTRYPOINT
from aaiclick.orchestration.factories import create_container_job, create_job, create_task
from aaiclick.orchestration.jobs import get_task
from aaiclick.orchestration.jobs.queries import get_tasks_for_job
from aaiclick.orchestration.models import (
    JOB_PENDING,
    RUN_MANUAL,
    TASK_PENDING,
    Job,
    Task,
)
from aaiclick.orchestration.orch_context import get_sql_session
from aaiclick.orchestration.result import data_list
from aaiclick.orchestration.runner_config import (
    ENTRY_SHELL,
    ImageBuild,
    ImagePrebuilt,
    dump_image_source,
)


@job("kwarg_named_like_job_field")
def _job_with_colliding_kwargs(run_type: str, registered_job_id: int) -> None:
    pass


@task
def default_named_task() -> None:
    pass


@task(name="custom_task", max_retries=2)
def custom_named_task() -> None:
    pass


@job("positional_job")
def _positional_job() -> None:
    pass


@job(name="keyword_job")
def _keyword_job() -> None:
    pass


@job
def bare_named_job() -> None:
    pass


# arch: designs/architecture/db-models
async def test_create_task_unique_ids(orch_ctx):
    """Test that each task gets a unique snowflake ID."""
    task1 = create_task("mymodule.task1")
    task2 = create_task("mymodule.task2")

    assert task1.id != task2.id
    assert task1.id > 0
    assert task2.id > 0


async def test_create_job_with_string(orch_ctx):
    """Test job creation with string callback."""
    job = await create_job("test_job", "mymodule.task1")

    assert job.id > 0
    assert job.name == "test_job"
    assert job.status == JOB_PENDING
    assert isinstance(job.created_at, datetime)
    assert job.started_at is None
    assert job.completed_at is None
    assert job.error is None

    # Verify job was persisted to database using ORM
    async with get_sql_session() as session:
        # Query for the job
        result = await session.execute(select(Job).where(Job.id == job.id))
        db_job = result.scalar_one_or_none()
        assert db_job is not None
        assert db_job.name == "test_job"
        assert db_job.status == JOB_PENDING

        # Verify task was created and persisted
        result = await session.execute(select(Task).where(Task.job_id == job.id))
        tasks = result.scalars().all()
        assert len(tasks) == 1
        assert tasks[0].entrypoint == "mymodule.task1"
        assert tasks[0].status == TASK_PENDING
        assert tasks[0].kwargs == {}


async def test_create_job_with_task(orch_ctx):
    """Test job creation with Task object."""
    task = create_task("mymodule.task2", {"param": "value"})
    job = await create_job("test_job_2", task)

    assert job.id > 0
    assert job.name == "test_job_2"

    # Verify task has job_id assigned via the public query helper
    db_task = await get_task(task.id)
    assert db_task is not None
    assert db_task.job_id == job.id
    assert db_task.entrypoint == "mymodule.task2"
    assert db_task.kwargs == {"param": "value"}


# arch: designs/architecture/db-models
async def test_create_job_unique_ids(orch_ctx):
    """Test that each job gets a unique snowflake ID."""
    job1 = await create_job("job1", "mymodule.task1")
    job2 = await create_job("job2", "mymodule.task2")

    assert job1.id != job2.id
    assert job1.id > 0
    assert job2.id > 0


@pytest.mark.parametrize(
    "items, expected",
    [
        # A single item becomes the data itself.
        pytest.param(("only",), "only", id="single"),
        # Multiple items become a list.
        pytest.param(("a", "b", "c"), ["a", "b", "c"], id="multiple"),
    ],
)
def test_data_list(orch_ctx, items, expected):
    """data_list() returns a TaskResult carrying the items as data and no tasks."""
    result = data_list(*items)
    assert result.data == expected
    assert result.tasks == []


# design: designs/task_interface/jvm-entry-type
def test_create_task_jvm_takes_class_name_string():
    task = create_task("com.example.Pipeline#aggregate", {"window": 7}, entry_type="jvm")
    assert task.entrypoint == "com.example.Pipeline#aggregate"
    assert task.name == "Pipeline#aggregate"


# design: designs/task_interface/jvm-entry-type
def test_create_task_jvm_rejects_callable():
    with pytest.raises(ValueError, match="jvm.*class name"):
        create_task(lambda: None, entry_type="jvm")


# req: user_guide/orchestration/runners/image-source
def test_create_task_image_kwarg_sets_prebuilt_source():
    t = create_task("m.f", image="ghcr.io/x/y:1")
    assert t.image_source == {"type": "prebuilt", "image_tag": "ghcr.io/x/y:1"}


# req: user_guide/orchestration/runners/image-source
def test_create_task_git_kwargs_set_build_source():
    t = create_task("m.f", git_remote="https://example.com/r.git", git_sha="a" * 40, dockerfile="Dockerfile.gpu")
    assert t.image_source is not None
    assert t.image_source["type"] == "build"
    assert t.image_source["git_sha"] == "a" * 40


@pytest.mark.parametrize(
    "image_kwargs, match",
    [
        pytest.param({"image": "ghcr.io/x/y:1", "git_sha": "a" * 40}, "mutually exclusive", id="image-and-git"),
        # Container code reaches create_task directly, so it must not be the one unvalidated surface.
        pytest.param(
            {"git_remote": "https://example.com/r.git", "git_sha": "--upload-pack=touch /tmp/pwned"},
            "40-char lowercase hex",
            id="git-option-as-sha",
        ),
        pytest.param({"git_sha": "a" * 40}, "git_remote and git_sha", id="build-without-remote"),
    ],
)
def test_create_task_rejects_invalid_image_kwargs(image_kwargs, match):
    with pytest.raises(ValueError, match=match):
        create_task("m.f", **image_kwargs)


def test_create_task_shell_has_no_entrypoint_and_is_named_after_command():
    t = create_task(None, entry_type=ENTRY_SHELL, command=["python", "main.py"])
    assert t.entrypoint == ""  # shell tasks have no module entrypoint
    assert t.name == "python"


async def _task_entrypoints(job_id: int) -> list[str]:
    async with get_sql_session() as session:
        rows = (await session.execute(select(Task).where(Task.job_id == job_id))).scalars().all()
    return [t.entrypoint for t in rows]


# req: user_guide/orchestration/runners/build-image-task
# design: designs/orchestration/build-task-injection
async def test_prebuilt_job_injects_no_build_task(orch_ctx_no_ch):
    source = ImagePrebuilt(image_tag="python:3.12")
    job = await create_container_job(
        name="j", entrypoint="", image_source=source, entry_type="shell", command=["echo", "hi"]
    )
    assert await _task_entrypoints(job.id) == [""]
    assert job.resources is None


# req: user_guide/orchestration/runners/job-resources
# design: designs/kubernetes_runner/job-resources
async def test_container_job_snapshots_resources(orch_ctx_no_ch):
    source = ImagePrebuilt(image_tag="python:3.12")
    job = await create_container_job(
        name="j", entrypoint="m.entry", image_source=source, resources={"limits": {"cpu": "1"}}
    )
    assert job.resources == {"limits": {"cpu": "1"}}


# req: user_guide/orchestration/runners/build-image-task
# design: designs/orchestration/build-task-injection
async def test_build_job_injects_build_task_without_registry(orch_ctx_no_ch, monkeypatch):
    """Submission never reads the build env: the build task is in the graph
    either way and the worker picks registry vs local when it runs."""
    monkeypatch.delenv("AAICLICK_REGISTRY", raising=False)
    monkeypatch.delenv("AAICLICK_LOCAL_BUILD", raising=False)
    source = ImageBuild(git_remote="git@x:r.git", git_sha="c" * 40)
    job = await create_container_job(name="j", entrypoint="mod.fn", image_source=source, entry_type="module")
    assert sorted(await _task_entrypoints(job.id)) == sorted([IMAGE_BUILD_ENTRYPOINT, "mod.fn"])


# req: user_guide/orchestration/runners/image-source
# design: designs/orchestration/child-image-inheritance
async def test_create_container_job_stamps_entry_and_injects_build_task(orch_ctx_no_ch, monkeypatch):
    monkeypatch.setenv("AAICLICK_REGISTRY", "registry.example:5000")
    source = ImageBuild(git_remote="https://example.com/r.git", git_sha="c" * 40)
    job = await create_container_job(name="j", entrypoint="m.entry", image_source=source)
    async with get_sql_session() as session:
        rows = (await session.execute(select(Task).where(Task.job_id == job.id))).scalars().all()
    by_entry = {t.entrypoint: t for t in rows}
    assert by_entry["m.entry"].image_source == dump_image_source(source)
    assert IMAGE_BUILD_ENTRYPOINT in by_entry


async def test_create_container_job_prebuilt_injects_nothing(orch_ctx_no_ch, monkeypatch):
    monkeypatch.setenv("AAICLICK_REGISTRY", "registry.example:5000")
    source = ImagePrebuilt(image_tag="ghcr.io/x/y:1")
    job = await create_container_job(name="j", entrypoint="m.entry", image_source=source)
    async with get_sql_session() as session:
        rows = (await session.execute(select(Task).where(Task.job_id == job.id))).scalars().all()
    assert [t.entrypoint for t in rows] == ["m.entry"]
    assert rows[0].image_source == dump_image_source(source)


async def test_job_factory_passes_kwargs_named_like_job_fields_to_the_task(orch_ctx_no_ch):
    """``run_type`` / ``registered_job_id`` are entry point arguments, not job settings."""
    created = await _job_with_colliding_kwargs(run_type="nightly", registered_job_id=7)

    assert created.run_type == RUN_MANUAL and created.registered_job_id is None
    (entry,) = await get_tasks_for_job(created.id)
    assert set(entry.kwargs) == {"run_type", "registered_job_id"}


def test_create_task_rejects_image_with_empty_git_remote():
    """An empty string is still a set build field: image and the build side stay exclusive."""
    with pytest.raises(ValueError, match="mutually exclusive"):
        create_task("m.f", image="python:3.12", git_remote="")


# req: user_guide/orchestration/tasks_and_jobs/task-decorator
@pytest.mark.parametrize(
    "factory, name, max_retries",
    [
        pytest.param(default_named_task, "default_named_task", 0, id="defaults"),
        pytest.param(custom_named_task, "custom_task", 2, id="explicit"),
    ],
)
def test_task_decorator_sets_name_and_max_retries(factory: TaskFactory, name: str, max_retries: int):
    created = factory()
    assert (created.name, created.max_retries) == (name, max_retries)


# req: user_guide/orchestration/tasks_and_jobs/job-decorator
@pytest.mark.parametrize(
    "factory, name",
    [
        pytest.param(_positional_job, "positional_job", id="positional"),
        pytest.param(_keyword_job, "keyword_job", id="keyword"),
        pytest.param(bare_named_job, "bare_named_job", id="bare"),
    ],
)
async def test_job_decorator_forms_name_the_created_job(orch_ctx_no_ch, factory, name):
    """Calling the decorated function creates the job with its entry task."""
    created = await factory()

    assert created.name == name
    (entry,) = await get_tasks_for_job(created.id)
    assert entry.entrypoint == factory.entrypoint
