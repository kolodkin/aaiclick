"""Decorators for defining tasks and jobs in aaiclick orchestration.

See docs/architecture/orchestration/orchestration.md — "Decorators".

Provides a dynamic task execution API where:
- @task decorates functions to create TaskFactory instances
- Calling a TaskFactory with Task arguments creates dependencies automatically
- @job marks a function as the entry point task of a job
- Any @task returning Task/Group objects triggers dynamic registration

Example:
    @task
    async def extract(url: str) -> Object:
        return await create_object_from_url(url)

    @task
    async def transform(data: Object) -> Object:
        return await (data * 2)

    @job("my_pipeline")
    def pipeline(url: str):
        extracted = extract(url=url)
        transformed = transform(data=extracted)
        return [extracted, transformed]

    # Creates Job + entry point task "pipeline" in DB
    # ExecutionWorker executes "pipeline" → returns [Task, Task] → those get registered
    # ExecutionWorker then executes "extract" → "transform" (respecting dependencies)
    job = await pipeline(url="https://example.com/data.parquet")
"""

from __future__ import annotations

import sys
from collections.abc import Callable
from functools import wraps
from typing import Any, overload

from pydantic import BaseModel

from aaiclick.data.object import Object
from aaiclick.data.object.refs import callable_ref, group_results_ref, pydantic_ref, upstream_ref

from .cache import cache_params
from .factories import _callable_to_string, create_task, new_job_row
from .models import (
    RUN_MANUAL,
    Group,
    Job,
    PreservationMode,
    Task,
)
from .orch_context import commit_tasks, get_sql_session, orch_context
from .sql_context import _sql_engine_var


def _collect_upstreams(value: Any, upstream_tasks: list[Task | Group]) -> None:
    """Recursively collect Task and Group instances from nested structures."""
    if isinstance(value, (Task, Group)):
        upstream_tasks.append(value)
    elif isinstance(value, (list, tuple)):
        for v in value:
            _collect_upstreams(v, upstream_tasks)
    elif isinstance(value, dict):
        for v in value.values():
            _collect_upstreams(v, upstream_tasks)


def _unwrap(value: Any) -> Any:
    """The function behind a ``TaskFactory``; anything else as is."""
    return value.func if isinstance(value, TaskFactory) else value


def _import_path(target: Any, name: str, requirement: str) -> str:
    """The ``module.name`` a worker imports ``target`` by.

    Raises:
        TypeError: If that path does not lead back to ``target``.
    """
    module = sys.modules.get(getattr(target, "__module__", None) or "")
    qualname = getattr(target, "__qualname__", None) or ""
    # Pydantic adds "Box[int]" to the module only in a process that built it.
    found = None if "[" in qualname else getattr(module, qualname, None)
    if found is None or _unwrap(found) is not _unwrap(target):
        raise TypeError(f"Argument {name!r} got {target!r}, which a worker cannot import by path; {requirement}.")
    return _callable_to_string(_unwrap(target))


def _serialize_value(value: Any, name: str) -> Any:
    """Serialize a value for storage in task kwargs.

    Handles:
    - Task: Creates upstream reference for result injection
    - Object/View: Serializes to reference dict
    - Pydantic model: Serializes with its class path
    - Native Python types (str, int, list, dict, etc.): Passed through

    Args:
        value: Any value to serialize
        name: Argument name, for error messages

    Returns:
        Serialized value suitable for JSON storage

    Raises:
        TypeError: If ``value`` is a callable a worker cannot import by path
            (lambda, nested function, bound method, ``functools.partial``),
            a model of such a class, or a model whose values JSON would change.
    """
    if isinstance(value, Task):
        return upstream_ref(value.id)
    elif isinstance(value, Group):
        return group_results_ref(value.id)
    elif isinstance(value, Object):
        return value._serialize_ref()
    elif isinstance(value, BaseModel):
        return pydantic_ref(
            value, _import_path(type(value), name, "a module-level, non-generic model class is required")
        )
    elif isinstance(value, (list, tuple)):
        return [_serialize_value(v, name) for v in value]
    elif isinstance(value, dict):
        return {k: _serialize_value(v, name) for k, v in value.items()}
    elif callable(value):
        requirement = (
            "a module-level function is required (not a lambda, nested function, bound method or functools.partial)"
        )
        return callable_ref(_import_path(value, name, requirement))
    else:
        # Native Python types: str, int, float, bool, None
        return value


class TaskFactory:
    """Factory that creates Task instances when called.

    Wraps a function and creates Tasks with proper serialization
    and automatic dependency detection when Task arguments are passed.
    """

    def __init__(self, func: Callable, *, name: str, max_retries: int = 0):
        """Initialize TaskFactory.

        Args:
            func: The function to wrap
            name: Human-readable name for created tasks
            max_retries: Maximum number of retries on failure (default: 0)
        """
        self.func = func
        self.name = name
        self.entrypoint = _callable_to_string(func)
        self.max_retries = max_retries
        # Preserve function metadata
        wraps(func)(self)

    def __call__(self, *args, **kwargs) -> Task:
        """Create a Task instance.

        When Task or Group objects are passed as arguments, automatically:
        1. Creates upstream references for result injection
        2. Sets up dependencies (upstream >> this_task)

        Args:
            *args: Positional arguments (not recommended, use kwargs)
            **kwargs: Keyword arguments for the task function

        Returns:
            Task: New Task instance with dependencies configured
        """
        if args:
            raise ValueError("TaskFactory does not support positional arguments. Use keyword arguments instead.")

        if clash := kwargs.keys() & cache_params(self.func).keys():
            raise TypeError(f"{sorted(clash)[0]!r} is filled by the framework; do not pass it")

        # Collect upstream tasks for dependency creation
        upstream_tasks: list[Task | Group] = []
        for value in kwargs.values():
            _collect_upstreams(value, upstream_tasks)

        # Serialize kwargs
        serialized_kwargs = {k: _serialize_value(v, k) for k, v in kwargs.items()}

        task = create_task(
            self.entrypoint,
            serialized_kwargs,
            name=self.name,
            max_retries=self.max_retries,
        )

        for upstream in upstream_tasks:
            task.depends_on(upstream)

        return task

    def __repr__(self) -> str:
        return f"TaskFactory({self.entrypoint})"


@overload
def task(func: Callable) -> TaskFactory: ...
@overload
def task(func: None = None, *, name: str | None = None, max_retries: int = 0) -> Callable[[Callable], TaskFactory]: ...
def task(func: Callable | None = None, *, name: str | None = None, max_retries: int = 0) -> TaskFactory | Callable:
    """Decorator to create a TaskFactory from a function.

    Supports both bare and parameterized usage:
        @task
        async def my_task(data: Object) -> Object: ...

        @task(name="custom_name")
        async def my_task(data: Object) -> Object: ...

        @task(max_retries=3)
        async def my_retryable_task(data: Object) -> Object: ...

    Args:
        func: Async or sync function to wrap (when used as bare decorator)
        name: Human-readable name for created tasks (default: function name)
        max_retries: Maximum number of retries on failure (default: 0)

    Returns:
        TaskFactory or decorator function
    """
    if func is not None:
        return TaskFactory(func, name=name or func.__name__, max_retries=max_retries)

    def decorator(f: Callable) -> TaskFactory:
        return TaskFactory(f, name=name or f.__name__, max_retries=max_retries)

    return decorator


class JobFactory:
    """Factory that creates Jobs with an entry point task when called.

    The @job-decorated function becomes the entry point task of the job.
    It runs on a worker, and if it returns Task/Group objects, those get
    dynamically registered to the job.
    """

    def __init__(self, name: str, func: Callable):
        """Initialize JobFactory.

        Args:
            name: Job name
            func: Entry point function that will run as the first task
        """
        self.name = name
        self.func = func
        self.entrypoint = _callable_to_string(func)
        wraps(func)(self)

    async def __call__(
        self,
        *,
        preservation_mode: PreservationMode | None = None,
        **kwargs,
    ) -> Job:
        """Create a Job with an entry point task.

        Manages database context automatically — no need to wrap
        in OrchContext externally.

        Args:
            preservation_mode: Override the job's preservation mode. Falls
                through to ``AAICLICK_DEFAULT_PRESERVATION_MODE`` then
                ``"NONE"`` when unset.
            **kwargs: Arguments passed to the entry point task.

        Returns:
            Job: Created job with entry point task committed
        """
        if _sql_engine_var.get() is not None:
            return await self._create_job(kwargs, preservation_mode)
        async with orch_context():
            return await self._create_job(kwargs, preservation_mode)

    async def _create_job(self, task_kwargs: dict[str, object], preservation_mode: PreservationMode | None) -> Job:
        """Create the job and its entry point task within an OrchContext.

        ``task_kwargs`` is a plain dict, not ``**kwargs``, so an entry point
        argument never binds to one of this method's own parameters.
        """
        serialized_kwargs = {k: _serialize_value(v, k) for k, v in task_kwargs.items()}

        job = new_job_row(self.name, run_type=RUN_MANUAL, preservation_mode=preservation_mode)

        # Commit job to database
        async with get_sql_session() as session:
            session.add(job)
            await session.commit()

        # Create and commit the entry point task with job_id
        entry_task = create_task(self.entrypoint, serialized_kwargs, name=self.name)
        await commit_tasks([entry_task], job.id)

        return job

    def __repr__(self) -> str:
        return f"JobFactory({self.name!r})"


@overload
def job(name_or_func: Callable, *, name: None = None) -> JobFactory: ...


@overload
def job(name_or_func: str | None = None, *, name: str | None = None) -> Callable[[Callable], JobFactory]: ...


def job(
    name_or_func: str | Callable | None = None, *, name: str | None = None
) -> JobFactory | Callable[[Callable], JobFactory]:
    """Decorator to mark a function as a job's entry point task.

    The decorated function runs on a worker as the first task of the job.
    If it returns Task/Group objects, those are dynamically registered
    to the job with a dependency on the entry point task.

    Supports multiple usage forms:
        @job("my_pipeline")
        def my_workflow(): ...

        @job(name="my_pipeline")
        def my_workflow(): ...

        @job
        def my_workflow(): ...  # name defaults to "my_workflow"

    Args:
        name_or_func: Job name string, or the function itself (bare decorator)
        name: Job name as keyword argument
    """
    if callable(name_or_func):
        return JobFactory(name_or_func.__name__, name_or_func)

    resolved_name = name_or_func or name

    def decorator(func: Callable) -> JobFactory:
        return JobFactory(resolved_name or func.__name__, func)

    return decorator
