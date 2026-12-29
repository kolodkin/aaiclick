"""
aaiclick.orchestration.models - Data models for orchestration backend.

See docs/architecture/data_model.md — "DB Models"; docs/architecture/orchestration/orchestration.md — "Registered Jobs".

This module defines SQLModel models for jobs, tasks, execution workers, groups, and dependencies.
All IDs are snowflake IDs (64-bit integers) generated using aaiclick.snowflake.
"""

from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any, ClassVar, Literal, Union, cast
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    Boolean,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    update,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped
from sqlmodel import JSON, Column, Field, Relationship, SQLModel, col, select

from ..auth.models import User
from ..datetime_utils import utc_field, utc_now
from ..log_models import LogStream
from ..uuid7 import NIL_ID, new_id
from .runner_config import ENTRY_MODULE, EntryType
from .task_registry import register_task

# Enum columns are stored as plain ``String`` and validated by their ``Literal``
# type plus boundary validation (SQLModel/Pydantic on write, the CLI's
# ``choices=``, API request models). No DB CHECK constraints — widening a closed
# set is then a code change, not a hand-written constraint migration. Native
# ENUM types stay avoided (``ALTER TYPE ADD VALUE`` is non-transactional in
# Postgres). See CLAUDE.md, "Prefer Literal".

# Dependency type constants
DEPENDENCY_TASK = "task"
DEPENDENCY_GROUP = "group"
DEPENDENCY_TYPES = [DEPENDENCY_TASK, DEPENDENCY_GROUP]

# Type alias for dependency type annotations (Literal requires hardcoded values)
DependencyType = Literal["task", "group"]


RUN_SCHEDULED = "SCHEDULED"
RUN_MANUAL = "MANUAL"
RUN_SANDBOX = "SANDBOX"
RunType = Literal["SCHEDULED", "MANUAL", "SANDBOX"]
"""How a job run was triggered."""


SANDBOX_PENDING = "pending"
SANDBOX_RUNNING = "running"
SANDBOX_SUBMITTED = "submitted"
SANDBOX_FAILED = "failed"
SandboxStatus = Literal["pending", "running", "submitted", "failed"]
"""Where a sandbox file is on its way to jobs: waiting, claimed by a
background worker that is creating them, done, or failed."""


JOB_PENDING = "PENDING"
JOB_RUNNING = "RUNNING"
JOB_COMPLETED = "COMPLETED"
JOB_FAILED = "FAILED"
JOB_CANCELLED = "CANCELLED"
JobStatus = Literal["PENDING", "RUNNING", "COMPLETED", "FAILED", "CANCELLED"]
"""Job execution status."""

TERMINAL_JOB_STATUSES: tuple[JobStatus, ...] = (JOB_COMPLETED, JOB_FAILED, JOB_CANCELLED)
"""Statuses a job never leaves. One source of truth: a consumer that misses a
newly-added terminal status waits forever on a job the domain calls finished."""


TASK_PENDING = "PENDING"
TASK_RUNNING = "RUNNING"
TASK_COMPLETED = "COMPLETED"
TASK_FAILED = "FAILED"
TASK_CANCELLED = "CANCELLED"
TASK_PENDING_FAILURE_CLEANUP = "PENDING_FAILURE_CLEANUP"
TASK_PENDING_CANCELLED_CLEANUP = "PENDING_CANCELLED_CLEANUP"
TASK_UPSTREAM_FAILED = "UPSTREAM_FAILED"
TaskStatus = Literal[
    "PENDING",
    "RUNNING",
    "COMPLETED",
    "FAILED",
    "CANCELLED",
    "PENDING_FAILURE_CLEANUP",
    "PENDING_CANCELLED_CLEANUP",
    "UPSTREAM_FAILED",
]
"""Task execution status.

The ``PENDING_*_CLEANUP`` states are transient: the background worker still
has to drop the attempt's run refs and pin refs. ``PENDING_FAILURE_CLEANUP``
then retries to ``PENDING`` or settles to ``FAILED``;
``PENDING_CANCELLED_CLEANUP`` settles to ``CANCELLED``.

``UPSTREAM_FAILED`` is a terminal state assigned by the cascade sweep when a
task's transitive upstream is ``FAILED``, ``CANCELLED``, or ``UPSTREAM_FAILED``.
Job rollup treats it as a failure."""

NON_SUCCESS_TASK_STATUSES: tuple[TaskStatus, ...] = (TASK_FAILED, TASK_CANCELLED, TASK_UPSTREAM_FAILED)
"""Terminal task statuses that a job rollup counts as a failure."""

CANCELLABLE_TASK_STATUSES: tuple[TaskStatus, ...] = (
    TASK_PENDING,
    TASK_RUNNING,
    TASK_PENDING_FAILURE_CLEANUP,
)
"""Statuses a cancellation moves to ``PENDING_CANCELLED_CLEANUP``."""


CANCELLING_TASK_STATUSES: tuple[TaskStatus, ...] = (TASK_PENDING_CANCELLED_CLEANUP, TASK_CANCELLED)
"""Statuses under which a worker aborts the run and no other status write lands."""


EXECUTION_WORKER_ACTIVE = "ACTIVE"
EXECUTION_WORKER_STOPPING = "STOPPING"
EXECUTION_WORKER_STOPPED = "STOPPED"
ExecutionWorkerStatus = Literal["ACTIVE", "STOPPING", "STOPPED"]
"""ExecutionWorker status."""


PRESERVATION_NONE = "NONE"
PRESERVATION_FULL = "FULL"
PreservationMode = Literal["NONE", "FULL"]
"""Which tables survive after a job completes.

- ``NONE``: persistent tables only (default) — intermediate tables are
  dropped as soon as their refs fall to zero.
- ``FULL``: every table the job produced stays until the job TTL expires,
  useful for development and debugging.
"""


class RegisteredJob(SQLModel, table=True):
    """
    RegisteredJob model - catalog of known jobs.

    Stores the job definition (entrypoint, schedule, defaults) separately
    from individual job runs. The background worker uses cron schedules
    to create Job rows automatically.
    """

    __tablename__: ClassVar[str] = "registered_jobs"
    __table_args__ = (UniqueConstraint("name"),)

    id: UUID = Field(sa_column=Column(Uuid, primary_key=True))
    name: str = Field(index=True)
    entrypoint: str = Field()
    enabled: bool = Field(sa_column=Column(Boolean, nullable=False, server_default="1"), default=True)
    schedule: str | None = Field(default=None)
    default_kwargs: dict[str, Any] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    preservation_mode: PreservationMode | None = Field(
        default=None,
        sa_column=Column(String, nullable=True),
    )
    dockerfile: str | None = Field(default=None)
    git_remote: str | None = Field(default=None)
    # Default prebuilt image tag — a flat default like dockerfile/git_remote,
    # feeding docker_config.resolve_image_source's precedence chain.
    image: str | None = Field(default=None)
    # Default image source kind: build the task image from the repo. Mutually
    # exclusive with ``image``; git_remote / dockerfile are its modifiers.
    build: bool = Field(sa_column=Column(Boolean, nullable=False, server_default="0"), default=False)
    # Default runner-specific container resources (docker run flags, or a Pod dict).
    resources: dict[str, Any] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    next_run_at: datetime | None = utc_field(default=None, index=True)
    created_at: datetime = utc_field(default_factory=utc_now)
    updated_at: datetime = utc_field(default_factory=utc_now)


class SandboxFile(SQLModel, table=True):
    """One file submitted through the sandbox page.

    The file itself lives in the sandbox git repo at ``git_sha``; this row
    records who submitted it, which ``@job`` functions it declares, and the
    jobs the background worker created for them.
    """

    __tablename__: ClassVar[str] = "sandbox_files"

    id: UUID = Field(default_factory=new_id, sa_column=Column(Uuid, primary_key=True))
    name: str = Field()
    path: str = Field(sa_column=Column(String, nullable=False, unique=True))
    git_remote: str = Field()
    git_sha: str = Field()
    job_names: list[str] = Field(sa_column=Column(JSON, nullable=False))
    job_ids: list[UUID] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    status: SandboxStatus = Field(
        default=SANDBOX_PENDING,
        sa_column=Column(String, nullable=False, server_default=SANDBOX_PENDING, index=True),
    )
    error: str | None = Field(default=None)
    # ``None`` in local mode, whose synthetic admin has no users row. The FK
    # names the model, not the table, so ``users`` is always in the metadata
    # a ``create_all`` sees — a process that only imports orchestration (the
    # web e2e seed, the background worker) would otherwise fail to resolve it.
    submitted_by: UUID | None = Field(default=None, sa_column=Column(Uuid, ForeignKey(User.id), nullable=True))
    created_at: datetime = utc_field(default_factory=utc_now)
    updated_at: datetime = utc_field(default_factory=utc_now)


class Job(SQLModel, table=True):
    """
    Job model - represents a workflow execution.

    Each job has a unique snowflake ID and tracks overall workflow status.
    """

    __tablename__: ClassVar[str] = "jobs"

    id: UUID = Field(sa_column=Column(Uuid, primary_key=True))
    name: str = Field(index=True)
    status: JobStatus = Field(
        default=JOB_PENDING,
        sa_column=Column(String, nullable=False, index=True),
    )
    run_type: RunType = Field(
        sa_column=Column(String, nullable=False),
    )
    registered_job_id: UUID | None = Field(
        default=None,
        sa_column=Column(Uuid, ForeignKey("registered_jobs.id"), nullable=True, index=True),
    )
    preservation_mode: PreservationMode = Field(
        default=PRESERVATION_NONE,
        sa_column=Column(String, nullable=False, server_default=PRESERVATION_NONE),
    )
    # Runner-specific container resources; snapshot of run kwarg → registration default.
    resources: dict[str, Any] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    created_at: datetime = utc_field(default_factory=utc_now, index=True)
    started_at: datetime | None = utc_field(default=None)
    completed_at: datetime | None = utc_field(default=None)
    error: str | None = Field(default=None)


# Time without a heartbeat before the sweep marks a worker STOPPED, and the
# TTL of a task claim between renewals. Minutes, so a live worker is never
# swept; a dead worker's tasks wait this long before another takes them over.
WORKER_TIMEOUT = timedelta(minutes=10)
# A worker whose last successful heartbeat is older than this stops itself,
# before the sweep can declare it dead.
SELF_STOP_AFTER = 0.8 * WORKER_TIMEOUT
# Seconds between a worker's heartbeats (and claim renewals).
HEARTBEAT_INTERVAL = 30
# A worker silent for two heartbeats is adoptable: another kubernetes worker
# may take over its runs (its Pods keep running meanwhile). The silent worker
# detaches from its runs on the same threshold, so the two never overlap.
ADOPT_AFTER = timedelta(seconds=2 * HEARTBEAT_INTERVAL)


class ExecutionWorker(SQLModel, table=True):
    """
    ExecutionWorker model - represents a worker process that executes tasks.

    Workers claim tasks from the queue and execute them.
    """

    __tablename__: ClassVar[str] = "execution_workers"

    id: UUID = Field(sa_column=Column(Uuid, primary_key=True))
    hostname: str = Field(index=True)
    pid: int = Field()
    status: ExecutionWorkerStatus = Field(
        default=EXECUTION_WORKER_ACTIVE,
        sa_column=Column(String, nullable=False, index=True),
    )
    created_at: datetime = utc_field(default_factory=utc_now)
    started_at: datetime = utc_field(default_factory=utc_now)
    last_heartbeat: datetime = utc_field(default_factory=utc_now, index=True)
    tasks_completed: int = Field(default=0)
    tasks_failed: int = Field(default=0)


class Dependency(SQLModel, table=True):
    """
    Dependency model - represents dependencies between tasks and groups.

    Supports all combinations:
    - Task → Task
    - Task → Group
    - Group → Task
    - Group → Group
    """

    __tablename__: ClassVar[str] = "dependencies"

    # Entity that must complete first
    previous_id: UUID = Field(sa_column=Column(Uuid, primary_key=True, index=True))
    previous_type: DependencyType = Field(sa_column=Column(String, primary_key=True))

    # Entity that waits (executes after previous completes)
    next_id: UUID = Field(sa_column=Column(Uuid, primary_key=True, index=True))
    next_type: DependencyType = Field(sa_column=Column(String, primary_key=True))

    created_at: datetime = utc_field(default_factory=utc_now)


class _DependencyOps:
    """Shared dependency wiring for Task and Group.

    Provides ``depends_on`` plus the ``>>`` / ``<<`` operators. Subclasses set
    ``_dep_next_type`` and define their own ``previous_dependencies``
    relationship (the primaryjoin differs per table). ``_node()`` narrows
    ``self`` to ``Task | Group`` — a bare attribute annotation here would be
    collected as a pydantic field by the SQLModel metaclass.
    """

    _dep_next_type: ClassVar[DependencyType]

    def _node(self) -> Union["Task", "Group"]:
        return cast(Union["Task", "Group"], self)

    def link_previous(self, previous_id: UUID, previous_type: DependencyType) -> None:
        """Append a Dependency on ``(previous_id, previous_type)`` unless one exists.

        ``dependencies`` has a composite primary key, so every edge onto an in-memory
        node goes through here; edges onto committed rows ride ``commit_tasks(extra_dependencies=...)``.
        """
        node = self._node()
        if any(d.previous_id == previous_id and d.previous_type == previous_type for d in node.previous_dependencies):
            return
        node.previous_dependencies.append(
            Dependency(
                previous_id=previous_id,
                previous_type=previous_type,
                next_id=node.id,
                next_type=node._dep_next_type,
            )
        )

    def depends_on(self, other: Union["Task", "Group"]) -> Union["Task", "Group"]:
        """
        Declare that this item depends on a task or group.

        Creates a Dependency record that will be committed when commit_tasks() is called.

        Args:
            other: Task or Group that must complete before this one

        Returns:
            self (for chaining)
        """
        self.link_previous(other.id, DEPENDENCY_TASK if isinstance(other, Task) else DEPENDENCY_GROUP)
        return self._node()

    def __rshift__(
        self, other: Union["Task", "Group", Sequence[Union["Task", "Group"]]]
    ) -> Union["Task", "Group", Sequence[Union["Task", "Group"]]]:
        """A >> B: B depends on A (A executes before B)."""
        if isinstance(other, (Task, Group)):
            other.depends_on(self._node())
            return other
        for item in other:
            item.depends_on(self._node())
        return other

    def __lshift__(self, other: Union["Task", "Group", list[Union["Task", "Group"]]]) -> Union["Task", "Group"]:
        """A << B: A depends on B (B executes before A)."""
        if isinstance(other, list):
            for item in other:
                self.depends_on(item)
        else:
            self.depends_on(other)
        return self._node()

    def __rrshift__(self, other: Union["Task", "Group", Sequence[Union["Task", "Group"]]]) -> Union["Task", "Group"]:
        """Reverse: [A, B] >> C means C depends on A and B (fan-in)."""
        if isinstance(other, list):
            for item in other:
                self.depends_on(item)
        else:
            self.depends_on(other)
        return self._node()

    def __rlshift__(
        self, other: Union["Task", "Group", list[Union["Task", "Group"]]]
    ) -> Union["Task", "Group", list[Union["Task", "Group"]]]:
        """Reverse: [A, B] << C means A and B depend on C (fan-out)."""
        if isinstance(other, list):
            for item in other:
                item.depends_on(self._node())
            return other
        else:
            other.depends_on(self._node())
            return other


class Group(_DependencyOps, SQLModel, table=True):
    """
    Group model - represents a logical grouping of tasks.

    Groups support nesting via parent_group_id.
    Non-DB attribute ``_tasks`` carries associated Task objects so that
    returning a Group from a @task/@job function also registers its tasks.
    """

    __tablename__: ClassVar[str] = "groups"
    _dep_next_type: ClassVar[DependencyType] = DEPENDENCY_GROUP

    id: UUID = Field(default_factory=new_id, sa_column=Column(Uuid, primary_key=True))
    job_id: UUID = Field(default=NIL_ID, sa_column=Column(Uuid, ForeignKey("jobs.id"), index=True))
    parent_group_id: UUID | None = Field(
        default=None, sa_column=Column(Uuid, ForeignKey("groups.id"), index=True, nullable=True)
    )
    name: str = Field()
    created_at: datetime = utc_field(default_factory=utc_now)

    _tasks: list = []

    def model_post_init(self, __context: Any) -> None:
        self._tasks = []
        register_task(self.id, self)

    def add_task(self, task: "Task") -> None:
        """Make ``task`` a member: sets its ``group_id`` and attaches it for co-registration."""
        task.group_id = self.id
        self._tasks.append(task)

    def get_tasks(self) -> list["Task"]:
        """Return tasks attached to this group (non-DB)."""
        return self._tasks

    # Dependencies where this group is the "next" (i.e., this group depends on previous)
    # Note: overlaps="previous_dependencies" tells SQLAlchemy that both Task and Group
    # intentionally write to Dependency.next_id (polymorphic design via next_type)
    previous_dependencies: Mapped[list[Dependency]] = Relationship(
        sa_relationship_kwargs={
            "primaryjoin": "and_(Group.id == foreign(Dependency.next_id), Dependency.next_type == 'group')",
            "cascade": "all, delete-orphan",
            "overlaps": "previous_dependencies",
        }
    )


class Task(_DependencyOps, SQLModel, table=True):
    """
    Task model - represents a unit of work to be executed.

    Tasks can be part of a group and have dependencies on other tasks/groups.
    """

    __tablename__: ClassVar[str] = "tasks"
    _dep_next_type: ClassVar[DependencyType] = DEPENDENCY_TASK
    # Composite index: the rollup aggregate and the cascade UPDATE in
    # background.handler both filter on (job_id, status) — hot path on every
    # task transition.
    __table_args__ = (Index("ix_tasks_job_id_status", "job_id", "status"),)

    id: UUID = Field(sa_column=Column(Uuid, primary_key=True))
    job_id: UUID = Field(default=NIL_ID, sa_column=Column(Uuid, ForeignKey("jobs.id"), index=True))
    group_id: UUID | None = Field(
        default=None, sa_column=Column(Uuid, ForeignKey("groups.id"), index=True, nullable=True)
    )
    entrypoint: str = Field()
    name: str = Field()
    kwargs: dict[str, Any] = Field(default_factory=dict, sa_column=Column(JSON))
    entry_type: EntryType = Field(default=ENTRY_MODULE, sa_column=Column(String, nullable=True))
    command: list[str] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    command_env: dict[str, str] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    # ImageSource JSON (see runner_config.parse_image_source). NULL means this
    # task runs as a host subprocess on any worker — the rule that host-pins
    # injected image-build tasks.
    image_source: dict[str, Any] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    # Marks the system-injected image-build task (image_injection). A real
    # column rather than an entrypoint-string comparison: the injection dedup
    # lookup filters on it in SQL, and moving/renaming the build module never
    # orphans rows written under the old dotted path.
    is_image_build: bool = Field(default=False, sa_column=Column(Boolean, nullable=False, server_default="0"))
    status: TaskStatus = Field(
        default=TASK_PENDING,
        sa_column=Column(String, nullable=False, index=True),
    )
    created_at: datetime = utc_field(default_factory=utc_now, index=True)
    # Ownership expiry, renewed by the owning worker's heartbeat; the sweep
    # reclaims a RUNNING task once it passes, whatever the worker's status.
    claim_expires_at: datetime | None = utc_field(default=None)
    started_at: datetime | None = utc_field(default=None)
    completed_at: datetime | None = utc_field(default=None)
    execution_worker_id: UUID | None = Field(
        default=None, sa_column=Column(Uuid, ForeignKey("execution_workers.id"), index=True, nullable=True)
    )
    result: dict[str, Any] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    error: str | None = Field(default=None)
    max_retries: int = Field(default=0)
    attempt: int = Field(default=0)
    retry_after: datetime | None = utc_field(default=None)
    # Fencing token bumped by clear_task. A worker captures this at claim time
    # and gates every status write on it, so a cleared run's late writes are
    # rejected — see clear_task / check_run_aborted in execution/claiming.py.
    run_epoch: int = Field(default=0, sa_column=Column(BigInteger, nullable=False, server_default="0"))

    def model_post_init(self, __context: Any) -> None:
        register_task(self.id, self)

    # Dependencies where this task is the "next" (i.e., this task depends on previous)
    # Note: overlaps="previous_dependencies" tells SQLAlchemy that both Task and Group
    # intentionally write to Dependency.next_id (polymorphic design via next_type)
    previous_dependencies: Mapped[list[Dependency]] = Relationship(
        sa_relationship_kwargs={
            "primaryjoin": "and_(Task.id == foreign(Dependency.next_id), Dependency.next_type == 'task')",
            "cascade": "all, delete-orphan",
            "overlaps": "previous_dependencies",
        }
    )


class RemoteTaskResult(SQLModel, table=True):
    """Per-attempt result handoff from a remote task vehicle (Kubernetes Pod)
    back to the host worker.

    The Pod writes one row keyed by ``(task_id, run_epoch)``; the host reads
    it at the epoch it claimed and then writes the terminal ``Task`` status
    itself. The Pod never writes ``Task.status`` or a terminal ``task_runs``
    status — preserving
    the reaper invariant (see ``docker_worker`` module docstring). ``run_epoch``
    fences stale attempts: a cleared/re-run task bumps the live epoch, so an
    old Pod's row lands under a stale key and is ignored.
    """

    __tablename__: ClassVar[str] = "remote_task_results"

    task_id: UUID = Field(
        sa_column=Column(Uuid, ForeignKey("tasks.id"), primary_key=True),
    )
    run_epoch: int = Field(sa_column=Column(BigInteger, primary_key=True))
    success: bool = Field(sa_column=Column(Boolean, nullable=False))
    result_ref: dict[str, Any] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    error: str | None = Field(default=None)
    created_at: datetime = utc_field(default_factory=utc_now)


class TaskRun(SQLModel, table=True):
    """One attempt of a task. The in-flight attempt is the task's latest row
    while its status is ``RUNNING``; attempt N is the Nth row ordered by
    ``run_id``. ``task_logs`` rows key on ``run_id``.
    """

    __tablename__: ClassVar[str] = "task_runs"

    run_id: UUID = Field(sa_column=Column(Uuid, primary_key=True))
    task_id: UUID = Field(
        sa_column=Column(Uuid, ForeignKey("tasks.id", ondelete="CASCADE"), index=True, nullable=False)
    )
    status: TaskStatus = Field(sa_column=Column(String, nullable=False))
    started_at: datetime = utc_field(default_factory=utc_now)
    completed_at: datetime | None = utc_field(default=None)


class TaskLog(SQLModel, table=True):
    """One captured output line of a task run. Rows carry no foreign keys: a
    log write is best-effort and must not fail on a row a concurrent cleanup
    removed. The database assigns ``id`` on insert, so it orders the lines of a
    run across writers; a snowflake would need ClickHouse in distributed mode.
    """

    __tablename__: ClassVar[str] = "task_logs"
    __table_args__ = (Index("ix_task_logs_run_id_id", "run_id", "id"),)

    id: UUID | None = Field(
        default=None,
        # SQLite autoincrements only an INTEGER primary key.
        sa_column=Column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True),
    )
    run_id: UUID = Field(sa_column=Column(Uuid, nullable=False))
    task_id: UUID = Field(sa_column=Column(Uuid, nullable=False))
    job_id: UUID = Field(sa_column=Column(Uuid, nullable=False, index=True))
    stream: LogStream = Field(sa_column=Column(String, nullable=False))
    line: str = Field(sa_column=Column(Text, nullable=False))
    created_at: datetime = utc_field(default_factory=utc_now)


async def end_run(session: AsyncSession, task_id: UUID, status: TaskStatus) -> None:
    """Stamp ``status`` and ``completed_at`` on the task's in-flight run: its
    latest row, while still ``RUNNING``. A finished run keeps how it ended, so
    a second ender affects no row. Callers issue this only after their
    task-level write landed, in the same transaction.
    """
    latest = (
        select(TaskRun.run_id)
        .where(col(TaskRun.task_id) == task_id)
        .order_by(col(TaskRun.run_id).desc())
        .limit(1)
        .scalar_subquery()
    )
    await session.execute(
        update(TaskRun)
        .where(col(TaskRun.run_id) == latest, col(TaskRun.status) == TASK_RUNNING)
        .values(status=status, completed_at=utc_now())
    )


# Type alias for tasks/groups that can be applied
TasksType = Task | Group | list[Task | Group]
