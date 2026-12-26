# `a >> b` wires a dependency as a bare statement; pyright flags every such binary operation.
# pyright: reportUnusedExpression=false
"""Tests for orchestration execution and Job.test() functionality."""

import asyncio
import inspect
from datetime import datetime
from functools import cached_property
from typing import Annotated, Generic, TypeVar

import numpy as np
import pytest
from pydantic import BaseModel, ConfigDict, Field, PlainSerializer, PlainValidator, SecretStr, computed_field
from sqlalchemy import select, text
from sqlmodel import SQLModel, col

from aaiclick import create_object_from_value
from aaiclick.data.models import FIELDTYPE_ARRAY, FIELDTYPE_DICT, ColumnInfo, Computed, ViewSchema
from aaiclick.data.object import Object, View
from aaiclick.data.object.refs import ViewRef, callable_ref, group_results_ref, native_ref, upstream_ref
from aaiclick.data.object_context import object_context
from aaiclick.internal_api.tasks import get_task_logs
from aaiclick.log_models import STDOUT_STREAM
from aaiclick.orchestration.decorators import job, task
from aaiclick.orchestration.examples.orchestration_dynamic import (
    chain_pipeline,
    dynamic_pipeline,
)
from aaiclick.orchestration.execution.claiming import TaskNotFound, update_task_status
from aaiclick.orchestration.execution.db_handler import DEPENDENCY_WHERE
from aaiclick.orchestration.execution.debug import ajob_test
from aaiclick.orchestration.execution.execution_worker_context import get_current_task_info
from aaiclick.orchestration.execution.log_test_helpers import IO_DOUBLE_COMMAND
from aaiclick.orchestration.execution.runner import (
    _pump_stream,
    deserialize_task_params,
    execute_shell_task,
    execute_task,
    finish_shell_result,
    get_run_count,
    import_callback,
    register_returned_tasks,
    register_run,
    resolve_plain_kwargs,
    run_job_tasks,
    serialize_task_result,
)
from aaiclick.orchestration.factories import create_job, create_task
from aaiclick.orchestration.fixtures.dict_return_pipelines import (
    spawn_bad_entry_type,
    spawn_duplicate_handle,
    spawn_group,
    spawn_group_data,
    spawn_group_depends_on,
    spawn_native_data,
    spawn_raw_task_id,
    spawn_result_without_tasks,
    spawn_unknown_handle,
    spawn_wrong_handle_kind,
)
from aaiclick.orchestration.jobs import get_job_result, get_task
from aaiclick.orchestration.jobs.queries import get_tasks_for_job
from aaiclick.orchestration.logging import ChLogSink, read_task_logs
from aaiclick.orchestration.models import (
    JOB_COMPLETED,
    JOB_FAILED,
    JOB_PENDING,
    TASK_COMPLETED,
    TASK_FAILED,
    TASK_RUNNING,
    Dependency,
    Group,
    Task,
)
from aaiclick.orchestration.orch_context import commit_tasks, get_sql_session
from aaiclick.orchestration.result import TaskResult, task_result, tasks_list
from aaiclick.orchestration.runner_config import ImageBuild
from aaiclick.snowflake import get_snowflake_id
from aaiclick.testing import get_task_runs, seed_registry_row, until


class _SampleModel(BaseModel):
    """Breaks a naive dump and load: strict non-JSON-native, aliased, and computed under ``extra="forbid"``."""

    model_config = ConfigDict(extra="forbid", strict=True, serialize_by_alias=True)

    name: str
    count: int
    ratio: float | None = None
    since: datetime
    tags: set[str]
    label: str = Field(alias="Label")

    @computed_field
    @cached_property
    def title(self) -> str:
        return f"{self.name} {self.count}"


class _SampleSQLModel(SQLModel):
    count: int


class _Measurements(BaseModel):
    """Values that never compare equal to their reloaded copy, and one its author keeps out of the store."""

    ratio: float = float("nan")
    limits: set[float] = {float("nan")}
    vector: Annotated[np.ndarray, PlainValidator(np.asarray), PlainSerializer(np.ndarray.tolist)]
    scratch: int = Field(default=0, exclude=True)


ItemT = TypeVar("ItemT")


class _Box(BaseModel, Generic[ItemT]):
    item: ItemT


class _IntBox(_Box[int]):
    pass


class _Credentials(BaseModel):
    token: SecretStr


SAMPLE_MODEL = _SampleModel(name="hello", count=7, since=datetime(2026, 1, 2), tags={"a", "b"}, Label="x")


# --- Tasks and jobs (module-level so entrypoints resolve) ---


@task
async def make_object(value: list | dict) -> Object:
    return await create_object_from_value(value)


@task
async def add_lazily() -> Object:
    a = await create_object_from_value([1, 2, 3], aai_id=True)
    b = await create_object_from_value([10, 20, 30], aai_id=True)
    return a + b  # LazyOperator — the runner materializes it


@task
async def add_lazily_in_task_result() -> TaskResult:
    a = await create_object_from_value([1, 2, 3], aai_id=True)
    b = await create_object_from_value([10, 20, 30], aai_id=True)
    return task_result(data=a + b)  # the runner unwraps and materializes .data


@task
def echo(value: int | str) -> int | str:
    return value


@task
def make_model() -> _SampleModel:
    assert SAMPLE_MODEL.title  # cached on the instance: not a field value to compare
    return SAMPLE_MODEL


@task
def bump_model(model: _SampleModel) -> _SampleModel:
    return model.model_copy(update={"count": model.count + 1})


@task
def object_fieldtype(obj: Object) -> str:
    return obj.schema.fieldtype


@task
async def explode_genres(obj: Object) -> list[str]:
    exploded = obj.with_split_by_char("genre", ",", element_type="String", alias="g").explode("g")
    return sorted((await (await exploded.copy()).data())["g"])


_VALUE_COLUMNS = {"value": ColumnInfo("Int64", fieldtype=FIELDTYPE_ARRAY)}

_MAKE_VIEW = {
    "with_columns": lambda obj: obj.with_columns({"n": Computed("UInt64", "length(tags)")}),
    "explode": lambda obj: obj.explode("tags"),
    "left_explode": lambda obj: obj.explode("tags", left=True),
    "rename": lambda obj: obj.rename({"user": "who"}),
    "explode_computed": lambda obj: obj.with_columns(
        {"t2": Computed("Array(String)", "arrayMap(t -> upper(t), tags)")}
    ).explode("t2"),
}


@task
async def make_view(modifier: str) -> View:
    obj = await create_object_from_value([{"user": "a", "tags": ["x", "y"]}, {"user": "b", "tags": []}])
    return _MAKE_VIEW[modifier](obj)


@task
async def view_data(view: View) -> dict:
    return await view.data()


@job("view_boundary_job")
def view_boundary_job(modifier: str):
    view = make_view(modifier=modifier)
    data = view_data(view=view)
    return task_result(data=data, tasks=[view, data])


@task
def first_step() -> None:
    pass


@task
def second_step() -> None:
    pass


@job("object_result_job")
def object_result_job():
    obj = make_object(value=[10, 20, 30])
    return task_result(data=obj, tasks=[obj])


@job("lazy_result_job")
def lazy_result_job():
    total = add_lazily()
    return task_result(data=total, tasks=[total])


@job("lazy_task_result_job")
def lazy_task_result_job():
    total = add_lazily_in_task_result()
    return task_result(data=total, tasks=[total])


@job("native_result_job")
def native_result_job(value: int | str | BaseModel):
    echoed = echo(value=value)
    return task_result(data=echoed, tasks=[echoed])


@task
def make_measurements() -> _Measurements:
    return _Measurements(vector=np.array([1, 2]), scratch=5)


@task
def describe_measurements(value: _Measurements) -> list:
    return [str(value.ratio), len(value.limits), value.vector.tolist(), value.scratch]


@job("measurements_job")
def measurements_job():
    made = make_measurements()
    described = describe_measurements(value=made)
    return task_result(data=described, tasks=[made, described])


@job("secret_with_child_job")
def secret_with_child_job():
    return task_result(data=_Credentials(token=SecretStr("t")), tasks=[make_model()])


@job("pydantic_handoff_job")
def pydantic_handoff_job():
    made = make_model()
    bumped = bump_model(model=made)
    return task_result(data=bumped, tasks=[made, bumped])


@job("object_fieldtype_job")
def object_fieldtype_job(value: list | dict):
    obj = make_object(value=value)
    fieldtype = object_fieldtype(obj=obj)
    return task_result(data=fieldtype, tasks=[obj, fieldtype])


@job("explode_after_handoff_job")
def explode_after_handoff_job():
    obj = make_object(value={"genre": ["Action,Drama", "Comedy"], "title": ["A", "B"]})
    genres = explode_genres(obj=obj)
    return task_result(data=genres, tasks=[obj, genres])


@job("shell_to_python_job")
def shell_to_python_job():
    doubled = create_task(None, {"n": 21}, name="double", entry_type="shell", command=IO_DOUBLE_COMMAND)
    echoed = echo(value=doubled)
    return task_result(data=echoed, tasks=[doubled, echoed])


@job("explicit_dependency_job")
def explicit_dependency_job():
    first = first_step()
    second = second_step()
    first >> second
    return tasks_list(second)  # only ``second`` is returned; the >> edge must pull ``first`` in


# Shell task output streaming


async def _persisted_shell_task(command, command_env=None) -> Task:
    """A shell Task committed under a real job, so register_run has a row."""
    job = await create_job("shell_stream_job", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")
    task = create_task(None, entry_type="shell", command=command, command_env=command_env)
    await commit_tasks(task, job.id)
    return task


# req: designs/orchestration/task-logs-stream
async def test_execute_shell_task_streams_mid_run(orch_ctx, monkeypatch, tmp_path):
    """Shell output reaches task_logs while the process is still running."""
    monkeypatch.setattr("aaiclick.orchestration.logging.LOG_FLUSH_INTERVAL", 0.05)
    # The process blocks on a gate file the test controls, so "second" cannot be
    # emitted until the mid-run state has been verified.
    gate = tmp_path / "gate"
    script = f"echo first; until [ -e '{gate}' ]; do sleep 0.05; done; echo second"
    task = await _persisted_shell_task(["sh", "-c", script])

    exec_task = asyncio.create_task(execute_shell_task(task))

    async def _current_lines() -> list[str]:
        return [line.text for line in (await get_task_logs(task.id)).lines]

    try:
        mid = await until(_current_lines, timeout=30, what="'first' in task_logs")
    finally:
        # An assertion failure must not orphan the gate-blocked shell.
        gate.touch()
        await asyncio.wait_for(exec_task, timeout=30)

    assert mid == ["first"]
    assert await _current_lines() == ["first", "second"]


# req: designs/orchestration/task-log-rows
async def test_execute_shell_task_splits_streams(orch_ctx):
    """Shell stdout and stderr keep their streams."""
    task = await _persisted_shell_task(["sh", "-c", "echo out line; echo err line 1>&2"])
    await execute_shell_task(task)
    refreshed = await get_task(task.id)
    assert refreshed is not None
    lines = await read_task_logs(task.id, (await get_task_runs(task.id))[-1].run_id)
    # Cross-stream ordering is approximate (two pipes) — compare as a set.
    assert {(line.stream, line.text) for line in lines} == {("stdout", "out line"), ("stderr", "err line")}


_DESTINATION_CASES = [
    pytest.param("both", True, True, id="both"),
    pytest.param("clickhouse", False, True, id="clickhouse_only"),
    pytest.param("console", True, False, id="console_only"),
]


@pytest.mark.parametrize("destination, on_console, in_task_logs", _DESTINATION_CASES)
async def test_shell_output_goes_to_task_logs_destination(
    orch_ctx, monkeypatch, capsys, destination, on_console, in_task_logs
):
    monkeypatch.setenv("AAICLICK_TASK_LOGS", destination)
    task = await _persisted_shell_task(["sh", "-c", "echo out line"])
    await execute_shell_task(task)
    assert ("out line" in capsys.readouterr().out) is on_console
    refreshed = await get_task(task.id)
    assert refreshed is not None
    texts = [line.text for line in await read_task_logs(task.id, (await get_task_runs(task.id))[-1].run_id)]
    assert ("out line" in texts) is in_task_logs


@pytest.mark.parametrize("destination, on_console, in_task_logs", _DESTINATION_CASES)
async def test_module_output_goes_to_task_logs_destination(
    orch_ctx, monkeypatch, capsys, destination, on_console, in_task_logs
):
    monkeypatch.setenv("AAICLICK_TASK_LOGS", destination)
    job = await create_job("test_job_destination", "aaiclick.orchestration.fixtures.sample_tasks.task_with_output")
    await run_job_tasks(job)
    assert ("This is stdout" in capsys.readouterr().out) is on_console
    task = (await get_tasks_for_job(job.id))[0]
    texts = [line.text for line in await read_task_logs(task.id, (await get_task_runs(task.id))[-1].run_id)]
    assert ("This is stdout" in texts) is in_task_logs


# req: designs/orchestration/run-registration
async def test_register_run_inserts_running_rows(orch_ctx):
    """Each register_run call mints a distinct run_id and inserts an open RUNNING row."""
    job = await create_job("register_run_job", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")
    task = (await get_tasks_for_job(job.id))[0]

    run1 = await register_run(task.id)
    run2 = await register_run(task.id)

    assert run1 != run2
    runs = await get_task_runs(task.id)
    assert [r.run_id for r in runs] == [run1, run2]
    assert [r.status for r in runs] == [TASK_RUNNING, TASK_RUNNING]
    assert all(r.completed_at is None for r in runs)


async def test_register_run_missing_task_raises(orch_ctx):
    """A run row cannot be orphaned: registering against a missing task raises."""
    with pytest.raises(TaskNotFound):
        await register_run(999999999)


# Execution tests


async def test_import_callback_basic(orch_ctx):
    """Test importing a callback function."""
    func = import_callback("aaiclick.orchestration.fixtures.sample_tasks.simple_task")

    assert callable(func)
    func()  # Should not raise


async def test_import_callback_async(orch_ctx):
    """Test importing an async callback function."""
    func = import_callback("aaiclick.orchestration.fixtures.sample_tasks.async_task")

    assert callable(func)
    assert inspect.iscoroutinefunction(func)
    await func()  # Should not raise


async def test_import_callback_invalid_format(orch_ctx):
    """Test that invalid entrypoint format raises error."""
    with pytest.raises(ValueError, match="Invalid entrypoint format"):
        import_callback("no_dot_in_name")


async def test_deserialize_task_params_empty(orch_ctx):
    """Test deserializing empty parameters."""
    result = await deserialize_task_params({}, job_id=0)
    assert result == {}


async def test_deserialize_task_params_native_python(orch_ctx):
    """Test that native Python values are passed through unchanged."""
    kwargs = {"x": 5, "y": 10, "name": "test", "items": [1, 2, 3]}

    result = await deserialize_task_params(kwargs, job_id=0)
    assert result["x"] == 5
    assert result["y"] == 10
    assert result["name"] == "test"
    assert result["items"] == [1, 2, 3]


async def _completed_task(result: dict | None, group: Group | None = None) -> Task:
    """Commit a task whose stored result is ``result``, for upstream refs."""
    job = await create_job("upstream_src", create_task("m.src"))
    src = create_task("m.src2")
    if group is not None:
        group.add_task(src)
    await commit_tasks([group or src], job.id)
    await update_task_status(src.id, TASK_COMPLETED, result=result)
    return src


# req: user_guide/task_interface/in-json-plain, user_guide/task_interface/vocabulary, architecture/contracts/task-vocabulary, designs/task_interface/file-data-plane
async def test_resolve_plain_kwargs_unwraps_upstream_and_native(orch_ctx):
    src = await _completed_task(native_ref({"a": 1}))
    resolved = await resolve_plain_kwargs(
        {"x": upstream_ref(src.id), "y": native_ref(2), "z": [3, {"w": 4}]}, src.job_id
    )
    assert resolved == {"x": {"a": 1}, "y": 2, "z": [3, {"w": 4}]}


# req: user_guide/task_interface/plain-kwargs-only, designs/task_interface/file-data-plane
async def test_resolve_plain_kwargs_rejects_object_result(orch_ctx):
    """A producer that stored an Object cannot feed a shell task; this is only
    knowable at launch, after the producer ran."""
    src = await _completed_task({"_aaiclick_type": "object", "table": "t_1"})
    with pytest.raises(ValueError, match="kwarg 'd' resolves to a object ref"):
        await resolve_plain_kwargs({"d": upstream_ref(src.id)}, src.job_id)


# req: designs/task_interface/file-data-plane
async def test_resolve_plain_kwargs_rejects_other_jobs_task(orch_ctx):
    """A ref resolves only inside the consumer's job, so it cannot read another job's result."""
    src = await _completed_task(native_ref(1))
    with pytest.raises(ValueError, match="not found in job"):
        await resolve_plain_kwargs({"x": upstream_ref(src.id)}, src.job_id + 1)


# req: user_guide/task_interface/vocabulary, architecture/contracts/task-vocabulary
# req: task, define, group, results
async def test_group_results_resolve_only_within_job(orch_ctx):
    group = Group(id=get_snowflake_id(), name="g")
    src = await _completed_task(native_ref(1), group)
    kwargs = {"x": group_results_ref(group.id)}
    assert await deserialize_task_params(kwargs, src.job_id) == {"x": [1]}
    assert await deserialize_task_params(kwargs, src.job_id + 1) == {"x": []}


# req: task, define, group, results
async def test_group_results_come_in_task_order(orch_ctx):
    group = Group(id=get_snowflake_id(), name="ordered")
    job = await create_job("group_order", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")
    members = [create_task("mod.member", name=f"m{n}") for n in range(3)]
    for n, member in enumerate(members):
        member.status = TASK_COMPLETED
        member.result = native_ref(n)
        group.add_task(member)
    await commit_tasks([group, *reversed(members)], job_id=job.id)

    assert await deserialize_task_params({"x": group_results_ref(group.id)}, job.id) == {"x": [0, 1, 2]}


# req: user_guide/task_interface/reserved-type-key
async def test_deserialize_task_params_rejects_unknown_type(orch_ctx):
    """``_aaiclick_type`` is reserved: an unknown value is an error, not plain data."""
    kwargs = {"x": {"_aaiclick_type": "banana", "value": 5}}

    with pytest.raises(ValueError, match="Unknown _aaiclick_type"):
        await deserialize_task_params(kwargs, job_id=0)


# req: user_guide/task_api_python/inputs-and-results
async def test_deserialize_task_params_object(orch_ctx):
    """Test deserializing an Object parameter."""
    await seed_registry_row("t123")
    kwargs = {"data": {"_aaiclick_type": "object", "table": "t123"}}

    result = await deserialize_task_params(kwargs, job_id=0)
    assert "data" in result
    assert isinstance(result["data"], Object)
    assert result["data"].table == "t123"


# req: user_guide/task_api_python/inputs-and-results
async def test_deserialize_task_params_view(orch_ctx):
    """Test deserializing a View parameter with constraints."""
    await seed_registry_row("t456")
    schema = ViewSchema(
        fieldtype=FIELDTYPE_ARRAY,
        columns=_VALUE_COLUMNS,
        where="value > 10",
        limit=100,
        offset=50,
        order_by="value ASC",
    )
    kwargs = {"data": ViewRef(table="t456", view_schema=schema).to_dict()}

    result = await deserialize_task_params(kwargs, job_id=0)
    assert "data" in result
    assert isinstance(result["data"], View)
    assert result["data"].table == "t456"
    assert result["data"]._build_where() == "(value > 10)"
    assert result["data"].limit == 100
    assert result["data"].offset == 50
    assert result["data"].order_by == "value ASC"


# req: user_guide/task_api_python/inputs-and-results
async def test_serialize_task_result_none(orch_ctx):
    """Test serializing None result."""
    assert serialize_task_result(None, job_id=2) is None


# req: user_guide/task_api_python/inputs-and-results
# req: task, define, returns, object
async def test_task_object_result_round_trips(orch_ctx):
    """An Object returned by a task is stored as a reference and read back as data."""
    job = await object_result_job()
    await ajob_test(job)

    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        result = await get_job_result(job)
        assert await result.data() == [10, 20, 30]


# req: user_guide/task_api_python/inputs-and-results
# req: object, view, lifecycle, across tasks
# req: task, define, returns, object
@pytest.mark.parametrize(
    "modifier, expected",
    [
        pytest.param("with_columns", {"user": ["a", "b"], "tags": [["x", "y"], []], "n": [2, 0]}, id="with_columns"),
        pytest.param("explode", {"user": ["a", "a"], "tags": ["x", "y"]}, id="explode"),
        # LEFT ARRAY JOIN keeps the empty-array row with a default element.
        pytest.param("left_explode", {"user": ["a", "a", "b"], "tags": ["x", "y", ""]}, id="left_explode"),
        pytest.param("rename", {"who": ["a", "b"], "tags": [["x", "y"], []]}, id="rename"),
        pytest.param(
            "explode_computed",
            {"user": ["a", "a"], "tags": [["x", "y"], ["x", "y"]], "t2": ["X", "Y"]},
            id="explode_computed",
        ),
    ],
)
async def test_view_modifiers_survive_task_boundary(orch_ctx, modifier, expected):
    """Computed and exploded columns survive a View's trip as task result and kwarg."""
    job = await view_boundary_job(modifier=modifier)
    await ajob_test(job)

    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        assert await get_job_result(job) == expected


@pytest.mark.parametrize(
    "pipeline",
    [
        # A task body returning ``a + b`` without an explicit await.
        pytest.param(lazy_result_job, id="bare_lazy"),
        # TaskResult.data may be a LazyOperator — it gets unwrapped too.
        pytest.param(lazy_task_result_job, id="task_result_data_lazy"),
    ],
)
async def test_task_lazy_result_is_materialized(orch_ctx, pipeline):
    """A LazyOperator returned from a task is materialized before serialization."""
    job = await pipeline()
    await ajob_test(job)

    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        result = await get_job_result(job)
        assert await result.data() == [11, 22, 33]


# req: user_guide/task_api_python/inputs-and-results, user_guide/task_api_python/model-fields, user_guide/task_api_python/model-arguments
# req: task, define, returns, value
@pytest.mark.parametrize(
    "value",
    [
        pytest.param(42, id="int"),
        pytest.param("hello", id="str"),
        # SQLModel overrides ``model_validate`` with a narrower signature than BaseModel.
        pytest.param(_SampleSQLModel(count=3), id="sqlmodel"),
        pytest.param(_IntBox(item=1), id="generic_subclass"),
    ],
)
async def test_task_value_round_trips(orch_ctx, value):
    """A non-Object/View value is read back unchanged, as a kwarg and as a task result."""
    job = await native_result_job(value=value)
    await ajob_test(job)

    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        assert await get_job_result(job) == value


# req: user_guide/task_api_python/inputs-and-results, user_guide/task_api_python/model-fields
async def test_task_pydantic_result_passes_between_tasks(orch_ctx):
    """A pydantic model result reaches a downstream task and the job result as the model."""
    job = await pydantic_handoff_job()
    await ajob_test(job)

    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        assert await get_job_result(job) == SAMPLE_MODEL.model_copy(update={"count": 8})


# req: user_guide/task_api_python/model-fields
async def test_model_with_incomparable_fields_passes_between_tasks(orch_ctx):
    job = await measurements_job()
    await ajob_test(job)

    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        assert await get_job_result(job) == ["nan", 1, [1, 2], 0]


# req: user_guide/task_api_python/model-fields
async def test_returning_an_unstorable_model_commits_no_child_task(orch_ctx):
    job = await secret_with_child_job()
    await ajob_test(job)

    assert job.status == JOB_FAILED
    assert "_Credentials cannot be passed between tasks: JSON would change token" in (job.error or "")
    assert [t.name for t in await get_tasks_for_job(job.id)] == ["secret_with_child_job"]


@pytest.mark.parametrize(
    "entrypoint",
    [
        pytest.param("aaiclick.orchestration.fixtures.sample_tasks.simple_task", id="sync"),
        pytest.param("aaiclick.orchestration.fixtures.sample_tasks.async_task", id="async"),
    ],
)
async def test_execute_task_no_parameters(orch_ctx, entrypoint):
    """Test executing a task function with no parameters; the task info is
    scoped to the run and does not outlive it."""
    job = await create_job("execute_no_params", entrypoint)
    task = (await get_tasks_for_job(job.id))[0]

    await execute_task(task)  # Should not raise
    with pytest.raises(RuntimeError, match="No task is currently executing"):
        get_current_task_info()


# run_job_tasks tests


async def test_run_job_tasks_single_task(orch_ctx):
    """Test running a job with a single task."""
    job = await create_job("test_job", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")

    await run_job_tasks(job)

    assert job.status == JOB_COMPLETED
    assert job.completed_at is not None

    # Verify task completed in database
    async with get_sql_session() as session:
        result = await session.execute(select(Task).where(Task.job_id == job.id))
        tasks = list(result.scalars().all())
        assert len(tasks) == 1
        assert tasks[0].status == TASK_COMPLETED


# req: designs/orchestration/task-logs-stream
async def test_run_job_tasks_streams_logs_to_clickhouse(orch_ctx):
    """Task stdout/stderr is readable cross-host via the CH task_logs stream."""
    job = await create_job("test_job_ch_log", "aaiclick.orchestration.fixtures.sample_tasks.task_with_output")

    await run_job_tasks(job)

    task = (await get_tasks_for_job(job.id))[0]
    logs = await get_task_logs(task.id)

    assert logs.available is True
    by_text = {line.text: line.stream for line in logs.lines}
    assert by_text.get("This is stdout") == "stdout"
    assert by_text.get("Error message") == "stderr"


# req: designs/orchestration/task-log-rows
async def test_run_job_tasks_import_error_reaches_task_logs(orch_ctx):
    """A task whose entrypoint cannot be imported still gets a run, and the
    ImportError traceback lands in that run's task_logs — not only on the
    container's stdout, which is gone once the container is removed."""
    job = await create_job("test_job_ch_import_error", "aaiclick.orchestration.fixtures.no_such_module.task")

    await run_job_tasks(job)

    task = (await get_tasks_for_job(job.id))[0]
    assert await get_run_count(task.id) == 1
    errors = [line.text for line in (await get_task_logs(task.id)).lines if line.stream == "stderr"]
    assert errors[-1].startswith(
        "ModuleNotFoundError: No module named 'aaiclick.orchestration.fixtures.no_such_module'"
    )


# req: user_guide/task_interface/io-contract, user_guide/orchestration/runners/shell-tasks
async def test_run_job_tasks_shell_task(orch_ctx):
    """A shell entry task runs in-process and flushes its output inline to CH."""
    entry = create_task(None, entry_type="shell", command=["sh", "-c", "echo shell line"])
    job = await create_job("test_job_shell", entry)

    await run_job_tasks(job)

    assert job.status == JOB_COMPLETED
    task = (await get_tasks_for_job(job.id))[0]
    assert task.status == TASK_COMPLETED
    logs = await get_task_logs(task.id)
    assert [line.text for line in logs.lines] == ["shell line"]


# req: user_guide/task_interface/io-contract, user_guide/orchestration/runners/shell-tasks
async def test_run_job_tasks_failing_shell_task(orch_ctx):
    """A shell task's nonzero exit fails the job; output is still flushed."""
    entry = create_task(None, entry_type="shell", command=["sh", "-c", "echo boom; exit 3"])
    job = await create_job("test_job_shell_fail", entry)

    await run_job_tasks(job)

    assert job.status == JOB_FAILED
    assert "exit 3" in (job.error or "")
    task = (await get_tasks_for_job(job.id))[0]
    assert task.status == TASK_FAILED
    logs = await get_task_logs(task.id)
    assert [(line.stream, line.text) for line in logs.lines] == [("stdout", "boom"), ("stderr", "error: exit 3")]


# req: designs/task_interface/transport-details
async def test_run_job_tasks_shell_command_env(orch_ctx):
    """command_env is overlaid onto the shell task's environment."""
    cmd = ["python", "-c", "import os,sys; sys.exit(0 if os.environ.get('K')=='v' else 3)"]
    entry = create_task(None, entry_type="shell", command=cmd, command_env={"K": "v"})
    job = await create_job("test_job_shell_env", entry)

    await run_job_tasks(job)

    assert job.status == JOB_COMPLETED


# Shell data plane: in.json / out.json under AAICLICK_IO_DIR

WRITE_DOUBLE = IO_DOUBLE_COMMAND
WRITE_SUM = [
    "python",
    "-c",
    "import json,os; d=os.environ['AAICLICK_IO_DIR']; k=json.load(open(f'{d}/in.json')); "
    "json.dump(sum(k['parts']), open(f'{d}/out.json','w'))",
]


def _shell_job_coro(name: str, command: list[str], kwargs: dict | None = None):
    return create_job(name, create_task(None, kwargs, name=name, entry_type="shell", command=command))


# req: user_guide/task_interface/io-contract, user_guide/task_interface/same-files-every-runner, architecture/topology/execution-layers, designs/task_interface/file-data-plane, designs/task_interface/transport-per-runner
async def test_shell_task_reads_in_json_and_writes_out_json(orch_ctx):
    job = await _shell_job_coro("shell_io", WRITE_DOUBLE, {"n": 21})
    await run_job_tasks(job)
    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        assert await get_job_result(job) == 42


# req: user_guide/task_interface/in-json-plain
async def test_shell_task_without_out_json_has_no_result(orch_ctx):
    job = await _shell_job_coro("shell_no_out", ["true"])
    await run_job_tasks(job)
    assert job.status == JOB_COMPLETED, job.error
    assert (await get_tasks_for_job(job.id))[0].result is None


# req: user_guide/task_interface/spawn-task-result, designs/task_interface/file-data-plane
async def test_shell_task_out_json_spawns_children(orch_ctx):
    """A shell entry task returns a task_result dict: two shell workers and a
    finalize summing them; the entry's result is the finalize's (2 + 4 = 6)."""
    spawn = {
        "_aaiclick_type": "task_result",
        "data": {"_aaiclick_type": "upstream", "task_id": "fin"},
        "tasks": [
            {"_aaiclick_type": "task", "id": "w1", "entry_type": "shell", "command": WRITE_DOUBLE, "kwargs": {"n": 1}},
            {"_aaiclick_type": "task", "id": "w2", "entry_type": "shell", "command": WRITE_DOUBLE, "kwargs": {"n": 2}},
            {
                "_aaiclick_type": "task",
                "id": "fin",
                "entry_type": "shell",
                "command": WRITE_SUM,
                "kwargs": {
                    "parts": [
                        {"_aaiclick_type": "upstream", "task_id": "w1"},
                        {"_aaiclick_type": "upstream", "task_id": "w2"},
                    ]
                },
            },
        ],
    }
    write_spawn = [
        "python",
        "-c",
        f"import json,os; json.dump({spawn!r}, open(os.environ['AAICLICK_IO_DIR']+'/out.json','w'))",
    ]
    job = await _shell_job_coro("shell_spawn", write_spawn)
    await run_job_tasks(job)
    assert job.status == JOB_COMPLETED, job.error
    assert len(await get_tasks_for_job(job.id)) == 4
    async with object_context():
        assert await get_job_result(job) == 6


# req: user_guide/task_interface/downstream-plain-value, designs/task_interface/file-data-plane
async def test_shell_result_reaches_python_task_as_plain_value(orch_ctx):
    job = await shell_to_python_job()
    await ajob_test(job)
    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        assert await get_job_result(job) == 42


# req: user_guide/task_interface/io-contract, designs/task_interface/file-data-plane
async def test_shell_task_nonzero_exit_ignores_out_json(orch_ctx):
    spawn = {"_aaiclick_type": "task", "entry_type": "shell", "command": ["true"]}
    cmd = [
        "python",
        "-c",
        f"import json,os,sys; json.dump({spawn!r}, open(os.environ['AAICLICK_IO_DIR']+'/out.json','w')); sys.exit(3)",
    ]
    job = await _shell_job_coro("shell_exit_after_out", cmd)
    await run_job_tasks(job)
    assert job.status == JOB_FAILED
    assert len(await get_tasks_for_job(job.id)) == 1


async def test_shell_task_invalid_out_json_fails_task(orch_ctx):
    cmd = ["sh", "-c", "echo 'not json' > \"$AAICLICK_IO_DIR/out.json\""]
    job = await _shell_job_coro("shell_bad_out", cmd)
    await run_job_tasks(job)
    assert job.status == JOB_FAILED
    assert "out.json is not valid JSON" in (job.error or "")


# Dict-returned DAGs (the JSON form of task_result / task / group)


# req: user_guide/task_interface/spawn-group
# req: task, define, group, results
async def test_run_job_tasks_dict_return_group_results(orch_ctx):
    job = await create_job("dict_return_group", create_task(spawn_group, {"n": 1}, name="dict_return_group"))
    await run_job_tasks(job)
    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        assert await get_job_result(job) == 6


async def test_run_job_tasks_dict_return_group_depends_on_is_an_edge(orch_ctx):
    job = await create_job("dict_group_edge", create_task(spawn_group_depends_on, name="dict_group_edge"))
    await run_job_tasks(job)
    assert job.status == JOB_COMPLETED, job.error
    tasks = await get_tasks_for_job(job.id)
    prep = next(t for t in tasks if t.kwargs == {"x": 1})
    member = next(t for t in tasks if t.kwargs == {"x": 2})
    async with get_sql_session() as session:
        rows = (await session.execute(select(Dependency.next_id).where(Dependency.previous_id == prep.id))).all()
    assert member.group_id in {r[0] for r in rows}


async def test_run_job_tasks_dict_result_without_tasks(orch_ctx):
    job = await create_job("dict_no_tasks", create_task(spawn_result_without_tasks, name="dict_no_tasks"))
    await run_job_tasks(job)
    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        assert await get_job_result(job) == 5


async def test_finish_shell_result_restores_task_context(orch_ctx):
    """The host interprets out.json in the worker loop's own context, so the
    task info must not outlive the call (it would stamp the task's image onto
    unrelated tasks committed later)."""
    task = create_task(None, entry_type="shell", command=["true"])
    assert await finish_shell_result(task, None) is None
    with pytest.raises(RuntimeError, match="No task is currently executing"):
        get_current_task_info()


# req: user_guide/task_interface/spawn-group
async def test_finish_shell_result_children_of_claimed_task(orch_ctx):
    """The container worker builds the claimed task with ``Task(**row)``, which
    puts it in the loop's task registry; committing its returned children must
    not insert the already-stored parent again."""
    job = await _shell_job_coro("shell_spawn_claimed", ["true"])
    parent = Task(**(await get_tasks_for_job(job.id))[0].model_dump())
    await finish_shell_result(parent, {"_aaiclick_type": "task", "entry_type": "shell", "command": ["true"]})
    assert len(await get_tasks_for_job(job.id)) == 2


_MODULE_CHILD = {"_aaiclick_type": "task", "entry_type": "module", "entrypoint": "os.getcwd"}


# req: user_guide/task_interface/task-fields
@pytest.mark.parametrize(
    "child",
    [
        pytest.param(_MODULE_CHILD, id="explicit"),
        pytest.param({"_aaiclick_type": "task", "entrypoint": "os.getcwd"}, id="default-entry-type"),
        pytest.param({"_aaiclick_type": "group", "tasks": [_MODULE_CHILD]}, id="in-group"),
    ],
)
async def test_finish_shell_result_rejects_module_child(orch_ctx, child):
    """A module child would run with aaiclick's credentials, which a shell
    container must not grant itself."""
    task = create_task(None, entry_type="shell", command=["true"])
    with pytest.raises(ValueError, match="a shell task cannot return a module task"):
        await finish_shell_result(task, child)


_PARENT_REMOTE = "https://git/parent.git"


# req: user_guide/task_interface/task-fields, designs/orchestration/child-image-inheritance
@pytest.mark.parametrize(
    "remote, allow, ok",
    [
        pytest.param(_PARENT_REMOTE, "", True, id="parent-repo"),
        pytest.param("https://github.com/myorg/x.git", "https://github.com/myorg/", True, id="https-prefix"),
        pytest.param("git@github.com:myorg/x.git", "git@github.com:myorg/", True, id="scp-prefix"),
        pytest.param("https://github.com/myorg-evil/x.git", "https://github.com/myorg/", False, id="prefix-collision"),
        pytest.param("https://github.com/myorg/x.git", "https://github.com/myorg", True, id="prefix-no-slash"),
        pytest.param("https://github.com/myorg-evil/x.git", "https://github.com/myorg", False, id="no-slash-collision"),
        pytest.param("https://github.com/myorg/../evil/x.git", "https://github.com/myorg/", False, id="dot-segment"),
        pytest.param(
            "https://github.com/myorg/%2E%2e/evil/x.git", "https://github.com/myorg/", False, id="encoded-dot"
        ),
        pytest.param(
            "https://github.com/myorg/..%2Fevil/x.git", "https://github.com/myorg/", False, id="encoded-slash"
        ),
        pytest.param("https://github.com/myorg/..\\evil/x.git", "https://github.com/myorg/", False, id="backslash"),
        pytest.param("file:///etc", "file:///", False, id="file-scheme"),
        pytest.param("/srv/repo", "/srv/", False, id="local-path"),
        pytest.param("https://elsewhere/x.git", "", False, id="unlisted"),
        pytest.param(None, "", False, id="no-remote"),
    ],
)
async def test_finish_shell_result_child_build_allowlist(orch_ctx, monkeypatch, remote, allow, ok):
    """The worker clones what a shell/jvm child names with its own git
    credentials, so only the parent's repo or an allowlisted prefix builds."""
    monkeypatch.setenv("AAICLICK_CHILD_BUILD_REMOTES", allow)
    job = await _shell_job_coro(f"child_build_{ok}", ["true"])
    parent = (await get_tasks_for_job(job.id))[0]
    parent.image_source = ImageBuild(git_remote=_PARENT_REMOTE, git_sha="a" * 40).model_dump()
    child = {"_aaiclick_type": "task", "entry_type": "shell", "command": ["true"], "git_sha": "b" * 40}
    if remote is not None:
        child["git_remote"] = remote

    if not ok:
        with pytest.raises(ValueError, match="AAICLICK_CHILD_BUILD_REMOTES"):
            await finish_shell_result(parent, child)
        return

    await finish_shell_result(parent, child)
    tasks = await get_tasks_for_job(job.id)
    spawned = next(t for t in tasks if t.id != parent.id and not t.is_image_build)
    assert spawned.image_source is not None and spawned.image_source["git_remote"] == remote
    assert any(t.is_image_build for t in tasks)


# req: user_guide/task_interface/vocabulary, architecture/contracts/task-vocabulary
async def test_returned_native_kwarg_stays_literal(orch_ctx):
    """A ``native`` value is never interpreted, so an upstream-shaped dict inside it is plain data."""
    job = await _shell_job_coro("shell_native_literal", ["true"])
    parent = (await get_tasks_for_job(job.id))[0]
    literal = upstream_ref(5)
    child = {
        "_aaiclick_type": "task",
        "entry_type": "shell",
        "command": ["true"],
        "kwargs": {"cfg": native_ref(literal)},
    }
    await finish_shell_result(parent, child)
    spawned = next(t for t in await get_tasks_for_job(job.id) if t.id != parent.id)
    assert spawned.kwargs == {"cfg": native_ref(literal)}


async def test_run_job_tasks_dict_return_native_data(orch_ctx):
    job = await create_job("dict_native_data", create_task(spawn_native_data, name="dict_native_data"))
    await run_job_tasks(job)
    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        assert await get_job_result(job) == 5


# req: user_guide/task_interface/returned-refs-sibling-id, architecture/contracts/task-vocabulary
@pytest.mark.parametrize(
    "entry, match",
    [
        pytest.param(spawn_duplicate_handle, "duplicate handle 'w1'", id="duplicate"),
        pytest.param(spawn_unknown_handle, "unknown handle 'nope'", id="unknown"),
        pytest.param(spawn_raw_task_id, "must name a sibling handle, not 1", id="raw-task-id"),
        pytest.param(spawn_bad_entry_type, "unknown entry_type 'banana'", id="bad-entry-type"),
        pytest.param(spawn_group_data, "data may be a plain value or a task handle", id="group-data"),
        pytest.param(spawn_wrong_handle_kind, "handle 'w1' names a task, not a group", id="wrong-kind"),
    ],
)
async def test_run_job_tasks_dict_return_bad_dicts_fail_parent(orch_ctx, entry, match):
    job = await create_job("bad_handles", create_task(entry))
    await run_job_tasks(job)
    assert job.status == JOB_FAILED
    assert match in (job.error or "")


# job_test() tests


# req: job, define, test, run
async def test_job_test_simple(orch_ctx):
    """Test job_test() executes a simple task synchronously.

    Note: job_test() uses asyncio.run() internally, which is tested
    via ajob_test() in the async context to avoid nested event loops.
    """
    job = await create_job("test_sync", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")

    # Test execution via the async helper (same code path as job_test())
    await ajob_test(job)

    assert job.status == JOB_COMPLETED


# TaskResult tests


def test_task_result_both(orch_ctx):
    """TaskResult with both data and tasks."""
    t = create_task("mod.func")
    g = Group(id=get_snowflake_id(), name="g1")
    r = task_result(data="result", tasks=[t, g])
    assert r.data == "result"
    assert t in r.tasks
    assert g in r.tasks


# req: task, define, order, right shift
async def test_returned_tasks_keep_explicit_dependency(orch_ctx):
    """An explicit >> edge between returned tasks is persisted and honored."""
    job = await explicit_dependency_job()
    await ajob_test(job)

    assert job.status == JOB_COMPLETED, job.error
    tasks = {t.name: t for t in await get_tasks_for_job(job.id)}
    assert {t.status for t in tasks.values()} == {TASK_COMPLETED}
    async with get_sql_session() as session:
        result = await session.execute(
            select(Dependency).where(
                col(Dependency.previous_id) == tasks["first_step"].id,
                col(Dependency.next_id) == tasks["second_step"].id,
            )
        )
        assert result.scalar_one_or_none() is not None


# register_returned_tasks tests


async def _is_ready(task_id: int) -> bool:
    """Whether the scheduler's dependency check lets ``task_id`` be claimed."""
    async with get_sql_session() as session:
        row = await session.execute(
            text(f"SELECT t.id FROM tasks t WHERE t.id = :task_id {DEPENDENCY_WHERE}"),
            {"task_id": task_id, "completed_status": TASK_COMPLETED},
        )
        return row.first() is not None


# req: designs/orchestration/expander-hold
async def test_hold_covers_members_added_to_a_successor_group_later(orch_ctx):
    """parent >> G with G empty at registration: a member added afterwards still waits for the data task."""
    job = await create_job("hold_late_member", "mod.func")
    parent = create_task("mod.parent")
    group = Group(id=get_snowflake_id(), name="later")
    parent >> group
    await commit_tasks([parent, group], job_id=job.id)

    child = create_task("mod.child")
    await register_returned_tasks(
        task_result(data=child, tasks=[child]), parent_task_id=parent.id, job_id=job.id, parent_entry_type="module"
    )

    member = create_task("mod.member")
    member.group_id = group.id
    await commit_tasks([member], job_id=job.id)
    await update_task_status(parent.id, TASK_COMPLETED)

    assert not await _is_ready(member.id)
    await update_task_status(child.id, TASK_COMPLETED)
    assert await _is_ready(member.id)


# req: object, cleanup, pin, children
async def test_register_returned_tasks_pins_child_input_tables(orch_ctx):
    """Dynamic children are pinned on every ephemeral table their kwargs reference.

    The parent is their producer in fact but not by any edge that exists when
    it pins, so registration inserts the pins itself. Persistent refs are not
    lifecycle-managed and stay unpinned.
    """
    job = await create_job("reg_pins", "mod.func")
    parent = create_task("mod.parent")
    parent.job_id = job.id
    child = create_task(
        "mod.child",
        kwargs={
            "data": Object(table="t_source")._serialize_ref(),
            "nested": [
                ViewRef(
                    table="t_view",
                    view_schema=ViewSchema(fieldtype=FIELDTYPE_ARRAY, columns=_VALUE_COLUMNS, limit=2, offset=0),
                ).to_dict()
            ],
            "keep": {"_aaiclick_type": "object", "table": "p_keep", "persistent": True},
        },
    )

    await register_returned_tasks(
        tasks_list(child), parent_task_id=parent.id, job_id=job.id, parent_entry_type="module"
    )

    async with get_sql_session() as session:
        rows = await session.execute(text("SELECT table_name, task_id FROM table_pin_refs"))
        assert {tuple(r) for r in rows} == {("t_source", child.id), ("t_view", child.id)}


# req: user_guide/task_api_python/types
def test_task_call_serializes_kwargs_to_vocabulary(orch_ctx):
    """A Task, a Group and a @task function passed as kwargs become upstream, group_results and callable refs."""
    src = echo(value=1)
    group = Group(name="g")
    consumer = echo(value={"t": src, "g": group, "fn": echo, "n": 3})
    assert consumer.kwargs == {
        "value": {
            "t": upstream_ref(src.id),
            "g": group_results_ref(group.id),
            "fn": callable_ref(echo.entrypoint),
            "n": 3,
        }
    }


# req: user_guide/task_api_python/types
async def test_register_returned_tasks_task_result_with_data(orch_ctx):
    """TaskResult with data and tasks registers tasks and returns data."""
    job = await create_job("reg_data_test", "mod.func")
    parent = create_task("mod.parent")
    parent.job_id = job.id

    c1 = create_task("mod.child1")
    c2 = create_task("mod.child2")

    data_result = await register_returned_tasks(
        task_result(data="my_data", tasks=[c1, c2]), parent_task_id=parent.id, job_id=job.id, parent_entry_type="module"
    )
    assert data_result == "my_data"

    async with get_sql_session() as session:
        result = await session.execute(
            select(Task).where(Task.job_id == job.id, col(Task.entrypoint).in_(["mod.child1", "mod.child2"]))
        )
        children = result.scalars().all()
        assert len(children) == 2


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(None, id="none"),
        # Non-TaskResult values pass through unchanged as data.
        pytest.param(42, id="scalar_data"),
        # A list holding no Task/Group stays pure data.
        pytest.param([1, 2, 3], id="list_of_data"),
    ],
)
async def test_register_returned_tasks_passes_data_through(orch_ctx, value):
    """Returns holding no Task/Group register nothing and come back unchanged."""
    assert await register_returned_tasks(value, parent_task_id=1, job_id=1, parent_entry_type="module") == value


@pytest.mark.parametrize(
    "shape",
    [
        pytest.param(list, id="flat_list"),
        # ``return a, b`` — no brackets needed.
        pytest.param(tuple, id="bare_tuple"),
    ],
)
async def test_register_returned_tasks_flat_shapes(orch_ctx, shape):
    """A flat list or tuple of Tasks registers them and returns None data."""
    job = await create_job("reg_shape", "mod.func")
    parent = create_task("mod.parent")
    parent.job_id = job.id

    payload = shape(create_task(f"mod.child{i}") for i in range(4))

    assert (
        await register_returned_tasks(payload, parent_task_id=parent.id, job_id=job.id, parent_entry_type="module")
        is None
    )

    async with get_sql_session() as session:
        result = await session.execute(
            select(Task).where(Task.job_id == job.id, col(Task.entrypoint).like("mod.child%"))
        )
        assert len(result.scalars().all()) == 4


# req: task, define, children, no nesting
@pytest.mark.parametrize(
    "build_payload",
    [
        pytest.param(lambda a, b: ([a], [b]), id="tuple_of_lists"),
        pytest.param(lambda a, b: [(a,), (b,)], id="list_of_tuples"),
        pytest.param(lambda a, b: [a, [b]], id="deep"),
        # The same flatness rule applies to task_result(tasks=[...]).
        pytest.param(lambda a, b: task_result(tasks=[[a, b]]), id="nested_task_result"),
    ],
)
async def test_register_returned_tasks_rejects_nesting(orch_ctx, build_payload):
    """Nesting carries no meaning in the graph, so it is rejected, not flattened."""
    payload = build_payload(create_task("mod.child0"), create_task("mod.child1"))

    with pytest.raises(TypeError, match="nested"):
        await register_returned_tasks(payload, parent_task_id=1, job_id=1, parent_entry_type="module")


# req: task, define, children, no mixed list
async def test_register_returned_tasks_list_mixing_tasks_and_data(orch_ctx):
    """Mixing Tasks with data in a list is rejected rather than silently dropped."""
    job = await create_job("reg_mixed_test", "mod.func")
    parent = create_task("mod.parent")
    parent.job_id = job.id

    with pytest.raises(TypeError, match="task_result"):
        await register_returned_tasks(
            [create_task("mod.child1"), "my_data"], parent_task_id=parent.id, job_id=job.id, parent_entry_type="module"
        )


# Dynamic pipeline integration tests


async def test_dynamic_pipeline_creates_entry_task(orch_ctx):
    """@job creates a Job with an entry point task."""
    job = await dynamic_pipeline()

    assert job.status == JOB_PENDING

    # Verify entry point task was created
    async with get_sql_session() as session:
        result = await session.execute(select(Task).where(Task.job_id == job.id))
        tasks = list(result.scalars().all())
        assert len(tasks) == 1
        assert tasks[0].name == "dynamic_pipeline"
        assert "orchestration_dynamic.dynamic_pipeline" in tasks[0].entrypoint


async def test_dynamic_pipeline_execution(orch_ctx):
    """@job entry point runs and its returned tasks get registered and executed."""
    job = await dynamic_pipeline()
    await run_job_tasks(job)

    assert job.status == JOB_COMPLETED

    # Entry point + 2 child tasks = 3 tasks total
    async with get_sql_session() as session:
        result = await session.execute(select(Task).where(Task.job_id == job.id).order_by(Task.id))
        tasks = list(result.scalars().all())
        assert len(tasks) == 3

        # All tasks should be completed
        for t in tasks:
            assert t.status == TASK_COMPLETED

        # Child tasks should have results
        child_tasks = [t for t in tasks if t.name != "dynamic_pipeline"]
        assert len(child_tasks) == 2
        for ct in child_tasks:
            assert ct.result is not None


async def test_chain_pipeline_execution(orch_ctx):
    """Chained dynamic creation: task A returns task B, task B returns task C."""
    job = await chain_pipeline()
    await run_job_tasks(job)

    assert job.status == JOB_COMPLETED

    # chain_pipeline -> step_one -> step_two = 3 tasks
    async with get_sql_session() as session:
        result = await session.execute(select(Task).where(Task.job_id == job.id).order_by(Task.id))
        tasks = list(result.scalars().all())
        assert len(tasks) == 3

        for t in tasks:
            assert t.status == TASK_COMPLETED


@pytest.mark.parametrize(
    "value, expected",
    [
        # Regression: DICT task params were rebuilt as FIELDTYPE_ARRAY, breaking explode().
        pytest.param({"x": [1, 2, 3], "y": ["a", "b", "c"]}, FIELDTYPE_DICT, id="dict"),
        pytest.param([10, 20, 30], FIELDTYPE_ARRAY, id="array"),
    ],
)
async def test_object_fieldtype_preserved_between_tasks(orch_ctx, value, expected):
    """An Object handed to a downstream task keeps its fieldtype."""
    job = await object_fieldtype_job(value=value)
    await ajob_test(job)

    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        assert await get_job_result(job) == expected


async def test_dict_object_explode_works_after_handoff(orch_ctx):
    """explode() succeeds on a DICT Object received as a task parameter.

    Regression test: before the fix, _get_table_schema returned FIELDTYPE_ARRAY
    for DICT objects, causing explode() to raise 'can only be used on dict Objects'.
    """
    job = await explode_after_handoff_job()
    await ajob_test(job)

    assert job.status == JOB_COMPLETED, job.error
    async with object_context():
        assert await get_job_result(job) == ["Action", "Comedy", "Drama"]


async def test_pump_stream_keeps_a_multibyte_char_split_across_reads():
    stream = asyncio.StreamReader()
    stream.feed_data("é\n".encode()[:1])
    sink = ChLogSink()
    pump = asyncio.create_task(_pump_stream(stream, sink, STDOUT_STREAM))
    await asyncio.sleep(0)
    stream.feed_data("é\n".encode()[1:])
    stream.feed_eof()
    await pump

    assert [line.text for line in sink.drain()] == ["é"]
