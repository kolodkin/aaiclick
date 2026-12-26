"""Orchestration domain view models plus SQLModel → view adapters.

See docs/architecture/ui.md — "Jobs List (`@jobs`)", "Job Detail (`@job <id>`)".

View models are plain pydantic — no SQLModel imports. The ``to_view`` /
``to_detail`` adapters pull SQLModel in and are the only path that knows about
the DB schema, keeping imports one-directional (SQLModel → pydantic).
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from datetime import datetime
from typing import Any, Literal

from pydantic import Field

from ..api_model import ApiModel
from ..log_models import LogLine, SnowflakeId
from .graph import DependencyRow, build_graph_edges, group_member_tasks, rollup_status
from .models import (
    DEPENDENCY_GROUP,
    TASK_COMPLETED,
    Dependency,
    ExecutionWorker,
    ExecutionWorkerStatus,
    Group,
    Job,
    JobStatus,
    PreservationMode,
    RegisteredJob,
    RunType,
    SandboxFile,
    SandboxStatus,
    Task,
    TaskRun,
    TaskStatus,
)


class JobView(ApiModel):
    """Compact job representation used by list endpoints."""

    id: SnowflakeId
    name: str
    status: JobStatus
    run_type: RunType
    preservation_mode: PreservationMode
    registered_job_id: SnowflakeId | None = None
    created_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    error: str | None = None
    total_tasks: int = 0
    completed_tasks: int = 0


class TaskView(ApiModel):
    """Compact task representation used by list endpoints and ``JobDetail``."""

    id: SnowflakeId
    job_id: SnowflakeId
    entrypoint: str
    name: str
    status: TaskStatus
    attempt: int
    created_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    # Surfaced in list views so a terminal status carries its reason at a
    # glance — e.g. a fail-fast group-sibling abort (status ``CANCELLED`` with
    # a sibling-aborted error) reads differently from an operator cancellation
    # (``CANCELLED`` with no error).
    error: str | None = None
    # Injected image-build task (derived from the fixed build entrypoint) —
    # lets the UI style build nodes and their outgoing edges distinctly.
    is_image_build: bool = False


class TaskDetail(TaskView):
    """Full task representation used by ``GET /tasks/{id}``."""

    kwargs: dict[str, Any] = Field(default_factory=dict)
    result: dict[str, Any] | None = None
    execution_worker_id: SnowflakeId | None = None
    max_retries: int = 0
    # Runs registered so far (``task_runs`` rows), not ``attempt``: a cleared
    # task is ``PENDING`` with ``attempt = 0`` yet still has logs to show.
    runs: int = 0


class TaskAttemptView(ApiModel):
    """One run of a task, from ``task_runs``."""

    attempt: int
    status: TaskStatus
    started_at: datetime
    completed_at: datetime | None = None


class TaskLogsView(ApiModel):
    """Captured log lines for one attempt of a task, served by
    ``GET /tasks/{id}/logs``. ``attempts`` lists every run so the UI can offer
    a selector without a second request; ``attempt`` is the one ``lines``
    belong to (``None`` when the task has never run)."""

    available: bool
    lines: list[LogLine] = Field(default_factory=list)
    attempt: int | None = None
    attempts: list[TaskAttemptView] = Field(default_factory=list)


class JobDetail(JobView):
    """Full job representation used by ``GET /jobs/{ref}``."""

    tasks: list[TaskView] = Field(default_factory=list)
    duration_ms: int | None = None


GRAPH_NODE_TASK = "task"
GRAPH_NODE_GROUP = "group"
GraphNodeKind = Literal["task", "group"]


class GraphNodeView(ApiModel):
    """A node in the job graph: a task, or a group container drawn around its
    member tasks. A group's ``status`` and timing are rolled up from every task
    beneath it; its ``entrypoint`` is empty and ``attempt`` is ``0``."""

    id: SnowflakeId
    kind: GraphNodeKind
    name: str
    parent_group_id: SnowflakeId | None = None
    status: TaskStatus
    entrypoint: str
    attempt: int
    started_at: datetime | None = None
    completed_at: datetime | None = None
    error: str | None = None
    is_image_build: bool = False


GRAPH_EDGE_DEPENDENCY = "dependency"
GRAPH_EDGE_BUILD = "build"
GraphEdgeKind = Literal["dependency", "build"]


class GraphEdgeView(ApiModel):
    """An edge to draw: one per dependency, so either endpoint may be a group
    node — ``A >> G`` is a single edge into G's container.

    ``kind`` and ``attaches_build`` are graph semantics, so they are settled
    here rather than re-derived per client: an image build gates every task
    sharing its image, and a UI that draws all of those edges buries the
    pipeline. ``attaches_build`` marks the one edge per root that keeps the
    build connected, so the rest can be collapsed.
    """

    source_id: SnowflakeId
    target_id: SnowflakeId
    kind: GraphEdgeKind = GRAPH_EDGE_DEPENDENCY
    attaches_build: bool = False


class LayoutEdgeView(ApiModel):
    """A task-to-task edge for positioning only. The layout engine cannot
    attach an edge to a container, so a group edge is expanded onto the
    group's direct member tasks here."""

    source_id: SnowflakeId
    target_id: SnowflakeId


class JobGraphView(ApiModel):
    """Job dependency graph served by ``GET /jobs/{ref}/graph``."""

    job_id: SnowflakeId
    nodes: list[GraphNodeView] = Field(default_factory=list)
    edges: list[GraphEdgeView] = Field(default_factory=list)
    layout_edges: list[LayoutEdgeView] = Field(default_factory=list)
    dropped_cycle_edges: int = 0


class TaskTimingView(ApiModel):
    """One task's timeline: when it became ready and each attempt's span."""

    id: SnowflakeId
    name: str
    status: TaskStatus
    created_at: datetime
    # Latest upstream ``completed_at``; ``created_at`` with no upstream; None while blocked.
    ready_at: datetime | None = None
    attempts: list[TaskAttemptView] = Field(default_factory=list)


class JobTimingsView(ApiModel):
    """Per-task timelines served by ``GET /jobs/{ref}/timings``."""

    job_id: SnowflakeId
    tasks: list[TaskTimingView] = Field(default_factory=list)


class ClearTaskView(ApiModel):
    """Result of ``POST /tasks/{id}/clear`` — the reactivated job plus the
    full set of tasks that were reset to ``PENDING`` (target + downstream)."""

    job: JobView
    cleared_task_ids: list[SnowflakeId] = Field(default_factory=list)


class TaskStatsView(ApiModel):
    """Per-task execution stats exposed inside ``JobStatsView``."""

    id: SnowflakeId
    entrypoint: str
    status: TaskStatus
    queue_time_ms: int | None = None
    exec_time_ms: int | None = None
    error: str | None = None


class JobStatsView(ApiModel):
    """Execution stats for a job and all its tasks."""

    job_id: SnowflakeId
    job_name: str
    job_status: JobStatus
    total_tasks: int
    status_counts: dict[str, int]
    wall_time_ms: int | None = None
    exec_time_ms: int | None = None
    tasks: list[TaskStatsView] = Field(default_factory=list)


class ExecutionWorkerView(ApiModel):
    """ExecutionWorker representation used by ``GET /execution-workers``."""

    id: SnowflakeId
    hostname: str
    pid: int
    status: ExecutionWorkerStatus
    started_at: datetime
    last_heartbeat: datetime
    tasks_completed: int
    tasks_failed: int


class RegisteredJobView(ApiModel):
    """Registered job representation used by ``GET /registered-jobs``."""

    id: SnowflakeId
    name: str
    entrypoint: str
    enabled: bool
    schedule: str | None = None
    default_kwargs: dict[str, Any] | None = None
    preservation_mode: PreservationMode | None = None
    # Image-source defaults: build / image say whether runs are containerized.
    build: bool = False
    image: str | None = None
    git_remote: str | None = None
    dockerfile: str | None = None
    resources: dict[str, Any] | None = None
    next_run_at: datetime | None = None
    created_at: datetime
    updated_at: datetime


class SandboxFileView(ApiModel):
    """A sandbox submission as listed by ``GET /sandbox``."""

    id: SnowflakeId
    name: str
    path: str
    git_sha: str
    job_names: list[str]
    job_ids: list[SnowflakeId] | None = None
    status: SandboxStatus
    error: str | None = None
    submitted_by: str | None
    created_at: datetime
    updated_at: datetime


class SandboxFileDetailView(SandboxFileView):
    """``SandboxFileView`` plus the committed source, for ``GET /sandbox/{id}``."""

    source: str


def _ms_between(start: datetime | None, end: datetime | None) -> int | None:
    if start is None or end is None:
        return None
    return int((end - start).total_seconds() * 1000)


def job_to_view(job: Job, *, total_tasks: int = 0, completed_tasks: int = 0) -> JobView:
    return JobView(
        id=job.id,
        name=job.name,
        status=job.status,
        run_type=job.run_type,
        preservation_mode=job.preservation_mode,
        registered_job_id=job.registered_job_id,
        created_at=job.created_at,
        started_at=job.started_at,
        completed_at=job.completed_at,
        error=job.error,
        total_tasks=total_tasks,
        completed_tasks=completed_tasks,
    )


def task_to_view(task: Task) -> TaskView:
    return TaskView(
        id=task.id,
        job_id=task.job_id,
        entrypoint=task.entrypoint,
        name=task.name,
        status=task.status,
        attempt=task.attempt,
        created_at=task.created_at,
        started_at=task.started_at,
        completed_at=task.completed_at,
        error=task.error,
        is_image_build=task.is_image_build,
    )


def task_to_detail(task: Task, runs: int) -> TaskDetail:
    return TaskDetail(
        id=task.id,
        job_id=task.job_id,
        entrypoint=task.entrypoint,
        name=task.name,
        status=task.status,
        attempt=task.attempt,
        created_at=task.created_at,
        started_at=task.started_at,
        completed_at=task.completed_at,
        kwargs=task.kwargs,
        result=task.result,
        execution_worker_id=task.execution_worker_id,
        error=task.error,
        max_retries=task.max_retries,
        runs=runs,
    )


def job_to_detail(job: Job, tasks: list[Task]) -> JobDetail:
    completed = sum(1 for t in tasks if t.status == TASK_COMPLETED)
    return JobDetail(
        id=job.id,
        name=job.name,
        status=job.status,
        run_type=job.run_type,
        preservation_mode=job.preservation_mode,
        registered_job_id=job.registered_job_id,
        created_at=job.created_at,
        started_at=job.started_at,
        completed_at=job.completed_at,
        error=job.error,
        tasks=[task_to_view(t) for t in tasks],
        duration_ms=_ms_between(job.started_at, job.completed_at),
        total_tasks=len(tasks),
        completed_tasks=completed,
    )


def task_to_graph_node(task: Task) -> GraphNodeView:
    return GraphNodeView(
        id=task.id,
        kind=GRAPH_NODE_TASK,
        name=task.name,
        parent_group_id=task.group_id,
        status=task.status,
        entrypoint=task.entrypoint,
        attempt=task.attempt,
        started_at=task.started_at,
        completed_at=task.completed_at,
        error=task.error,
        is_image_build=task.is_image_build,
    )


def group_to_graph_node(group: Group, members: list[Task]) -> GraphNodeView:
    """A container node summarising ``members`` (every task beneath ``group``)."""
    started = [t.started_at for t in members if t.started_at is not None]
    completed = [t.completed_at for t in members if t.completed_at is not None]
    return GraphNodeView(
        id=group.id,
        kind=GRAPH_NODE_GROUP,
        name=group.name,
        parent_group_id=group.parent_group_id,
        status=rollup_status(t.status for t in members),
        entrypoint="",
        attempt=0,
        started_at=min(started) if started else None,
        # The group is finished only once its last member is.
        completed_at=max(completed) if len(completed) == len(members) else None,
    )


def build_job_graph_view(
    job: Job,
    tasks: list[Task],
    groups: list[Group],
    dependencies: list[Dependency],
) -> JobGraphView:
    """Resolve the job's DAG into nodes, drawn edges, and layout edges."""
    group_members: dict[int, set[int]] = {g.id: set() for g in groups}
    for task in tasks:
        if task.group_id is not None:
            group_members.setdefault(task.group_id, set()).add(task.id)

    group_children: dict[int, set[int]] = {g.id: set() for g in groups}
    for group in groups:
        if group.parent_group_id is not None:
            group_children.setdefault(group.parent_group_id, set()).add(group.id)

    tasks_by_id = {t.id: t for t in tasks}
    group_nodes = []
    for group in groups:
        members = [tasks_by_id[i] for i in group_member_tasks(group.id, group_members, group_children)]
        # A group with nothing beneath it has nothing to contain.
        if members:
            group_nodes.append(group_to_graph_node(group, members))

    # A dependency row can reference a task removed by a retention sweep;
    # React Flow throws on an edge whose endpoint is missing.
    rows = [
        DependencyRow(d.previous_id, d.previous_type, d.next_id, d.next_type)
        for d in dependencies
        if (d.previous_type == DEPENDENCY_GROUP or d.previous_id in tasks_by_id)
        and (d.next_type == DEPENDENCY_GROUP or d.next_id in tasks_by_id)
    ]
    graph = build_graph_edges(rows, group_members)
    node_ids = tasks_by_id.keys() | {g.id for g in group_nodes}

    build_ids = {t.id for t in tasks if t.is_image_build}
    # A task is a pipeline root when nothing but a build precedes it.
    has_dependency_predecessor = {e.target_id for e in graph.layout if e.source_id not in build_ids}

    return JobGraphView(
        job_id=job.id,
        # Containers first: React Flow requires a parent to precede its children.
        nodes=[*group_nodes, *(task_to_graph_node(t) for t in tasks)],
        edges=[
            GraphEdgeView(
                source_id=e.source_id,
                target_id=e.target_id,
                kind=GRAPH_EDGE_BUILD if e.source_id in build_ids else GRAPH_EDGE_DEPENDENCY,
                attaches_build=e.source_id in build_ids and e.target_id not in has_dependency_predecessor,
            )
            for e in graph.drawn
            if e.source_id in node_ids and e.target_id in node_ids
        ],
        layout_edges=[LayoutEdgeView(source_id=e.source_id, target_id=e.target_id) for e in graph.layout],
        dropped_cycle_edges=graph.dropped,
    )


def _ready_at(task: Task, upstream: set[int], tasks_by_id: Mapping[int, Task]) -> datetime | None:
    # A dependency on a task removed by retention counts as met, as in the scheduler's join.
    present = [tasks_by_id[i] for i in upstream if i in tasks_by_id]
    if not present:
        return task.created_at
    # Only COMPLETED releases a dependent; failed or cancelled upstreams also stamp completed_at.
    if any(t.status != TASK_COMPLETED or t.completed_at is None for t in present):
        return None
    return max(t.completed_at for t in present if t.completed_at is not None)


def build_job_timings_view(
    job: Job,
    tasks: list[Task],
    runs: list[TaskRun],
    upstream: Mapping[int, set[int]],
) -> JobTimingsView:
    """Assemble each task's ready time and attempts (``runs`` ordered by ``run_id``)."""
    tasks_by_id = {t.id: t for t in tasks}
    attempts: dict[int, list[TaskAttemptView]] = {}
    for run in runs:
        mine = attempts.setdefault(run.task_id, [])
        mine.append(
            TaskAttemptView(
                attempt=len(mine) + 1, status=run.status, started_at=run.started_at, completed_at=run.completed_at
            )
        )
    return JobTimingsView(
        job_id=job.id,
        tasks=[
            TaskTimingView(
                id=t.id,
                name=t.name,
                status=t.status,
                created_at=t.created_at,
                ready_at=_ready_at(t, upstream.get(t.id, set()), tasks_by_id),
                attempts=attempts.get(t.id, []),
            )
            for t in tasks
        ],
    )


def clear_to_view(job: Job, cleared_task_ids: list[int]) -> ClearTaskView:
    return ClearTaskView(job=job_to_view(job), cleared_task_ids=cleared_task_ids)


def execution_worker_to_view(worker: ExecutionWorker) -> ExecutionWorkerView:
    return ExecutionWorkerView(
        id=worker.id,
        hostname=worker.hostname,
        pid=worker.pid,
        status=worker.status,
        started_at=worker.started_at,
        last_heartbeat=worker.last_heartbeat,
        tasks_completed=worker.tasks_completed,
        tasks_failed=worker.tasks_failed,
    )


def registered_job_to_view(rj: RegisteredJob) -> RegisteredJobView:
    return RegisteredJobView(
        id=rj.id,
        name=rj.name,
        entrypoint=rj.entrypoint,
        enabled=rj.enabled,
        schedule=rj.schedule,
        default_kwargs=rj.default_kwargs,
        preservation_mode=rj.preservation_mode,
        build=rj.build,
        image=rj.image,
        git_remote=rj.git_remote,
        dockerfile=rj.dockerfile,
        resources=rj.resources,
        next_run_at=rj.next_run_at,
        created_at=rj.created_at,
        updated_at=rj.updated_at,
    )


def sandbox_file_to_view(row: SandboxFile, username: str | None) -> SandboxFileView:
    return SandboxFileView(
        id=row.id,
        name=row.name,
        path=row.path,
        git_sha=row.git_sha,
        job_names=row.job_names,
        job_ids=row.job_ids,
        status=row.status,
        error=row.error,
        submitted_by=username,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _short_entrypoint(entrypoint: str) -> str:
    """Extract the short function name from a fully-qualified entrypoint."""
    if ":" in entrypoint:
        return entrypoint.rsplit(":", 1)[-1]
    if "." in entrypoint:
        return entrypoint.rsplit(".", 1)[-1]
    return entrypoint


def task_to_stats_view(task: Task) -> TaskStatsView:
    return TaskStatsView(
        id=task.id,
        entrypoint=_short_entrypoint(task.entrypoint),
        status=task.status,
        queue_time_ms=_ms_between(task.created_at, task.started_at),
        exec_time_ms=_ms_between(task.started_at, task.completed_at),
        error=task.error,
    )


def compute_job_stats_view(job: Job, tasks: list[Task]) -> JobStatsView:
    """Compute the execution-stats view model for a job and its tasks."""
    return JobStatsView(
        job_id=job.id,
        job_name=job.name,
        job_status=job.status,
        total_tasks=len(tasks),
        status_counts=dict(Counter(t.status for t in tasks)),
        wall_time_ms=_ms_between(job.created_at, job.completed_at),
        exec_time_ms=_ms_between(job.started_at, job.completed_at),
        tasks=[task_to_stats_view(t) for t in tasks],
    )
