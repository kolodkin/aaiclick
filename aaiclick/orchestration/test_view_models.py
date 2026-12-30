"""Tests for orchestration view models and SQLModel adapters."""

from datetime import datetime
from uuid import UUID

from aaiclick.testing import tid

from ..datetime_utils import utc_now
from .models import (
    DEPENDENCY_GROUP,
    DEPENDENCY_TASK,
    JOB_COMPLETED,
    JOB_FAILED,
    JOB_PENDING,
    PRESERVATION_NONE,
    RUN_MANUAL,
    TASK_COMPLETED,
    TASK_FAILED,
    TASK_PENDING,
    TASK_RUNNING,
    Dependency,
    Group,
    Job,
    JobStatus,
    RegisteredJob,
    Task,
    TaskStatus,
)
from .view_models import (
    GRAPH_EDGE_BUILD,
    GRAPH_EDGE_DEPENDENCY,
    GRAPH_NODE_GROUP,
    GRAPH_NODE_TASK,
    JobDetail,
    JobStatsView,
    TaskStatsView,
    TaskView,
    build_job_graph_view,
    compute_job_stats_view,
    job_to_detail,
    job_to_view,
    registered_job_to_view,
    task_to_detail,
    task_to_stats_view,
    task_to_view,
)


def _make_job(
    *,
    job_id: UUID = tid(1),
    name: str = "test_job",
    status: JobStatus = JOB_COMPLETED,
    created_at: datetime = datetime(2025, 1, 1, 12, 0, 0),
    started_at: datetime | None = datetime(2025, 1, 1, 12, 0, 1),
    completed_at: datetime | None = datetime(2025, 1, 1, 12, 0, 10),
    error: str | None = None,
) -> Job:
    return Job(
        id=job_id,
        name=name,
        status=status,
        run_type=RUN_MANUAL,
        preservation_mode=PRESERVATION_NONE,
        created_at=created_at,
        started_at=started_at,
        completed_at=completed_at,
        error=error,
    )


def _make_task(
    *,
    task_id: UUID = tid(100),
    job_id: UUID = tid(1),
    entrypoint: str = "pkg.mod:extract",
    status: TaskStatus = TASK_COMPLETED,
    created_at: datetime = datetime(2025, 1, 1, 12, 0, 0),
    started_at: datetime | None = datetime(2025, 1, 1, 12, 0, 2),
    completed_at: datetime | None = datetime(2025, 1, 1, 12, 0, 5),
    error: str | None = None,
    kwargs: dict | None = None,
    execution_worker_id: UUID | None = None,
    result: dict | None = None,
    attempt: int = 1,
) -> Task:
    return Task(
        id=task_id,
        job_id=job_id,
        entrypoint=entrypoint,
        name=entrypoint.rsplit(":", 1)[-1].rsplit(".", 1)[-1],
        status=status,
        created_at=created_at,
        started_at=started_at,
        completed_at=completed_at,
        error=error,
        kwargs=kwargs or {},
        execution_worker_id=execution_worker_id,
        result=result,
        attempt=attempt,
    )


def test_job_to_view_json_serializes_enums():
    view = job_to_view(_make_job(status=JOB_FAILED, error="boom"))
    payload = view.model_dump(mode="json")
    assert payload["status"] == "FAILED"
    assert payload["run_type"] == "MANUAL"
    assert payload["preservation_mode"] == "NONE"
    assert payload["error"] == "boom"


def test_task_to_view_omits_detail_fields():
    task = _make_task(kwargs={"x": 1}, execution_worker_id=tid(42))
    view = task_to_view(task)
    dumped = view.model_dump()
    assert dumped["id"] == tid(100)
    assert dumped["job_id"] == tid(1)
    assert dumped["status"] == TASK_COMPLETED
    assert "kwargs" not in dumped
    assert "execution_worker_id" not in dumped


def test_task_to_detail_counts_runs_not_attempts():
    detail = task_to_detail(_make_task(status=TASK_PENDING, attempt=0), runs=2)
    assert detail.runs == 2


def test_job_to_detail_embeds_task_views_and_duration():
    job = _make_job(
        started_at=datetime(2025, 1, 1, 12, 0, 1),
        completed_at=datetime(2025, 1, 1, 12, 0, 10, 500_000),
    )
    tasks = [
        _make_task(task_id=tid(100), entrypoint="pkg:a"),
        _make_task(task_id=tid(101), entrypoint="pkg:b"),
    ]
    detail = job_to_detail(job, tasks)
    assert isinstance(detail, JobDetail)
    assert len(detail.tasks) == 2
    assert all(isinstance(t, TaskView) for t in detail.tasks)
    assert detail.duration_ms == 9500


def test_job_to_detail_duration_none_when_not_completed():
    job = _make_job(started_at=None, completed_at=None, status=JOB_PENDING)
    detail = job_to_detail(job, [])
    assert detail.duration_ms is None


def test_compute_job_stats_view_basic():
    job = _make_job()
    tasks = [
        _make_task(task_id=tid(100), entrypoint="pkg.mod:extract"),
        _make_task(task_id=tid(101), entrypoint="pkg.mod:transform"),
    ]
    stats = compute_job_stats_view(job, tasks)
    assert isinstance(stats, JobStatsView)
    assert stats.job_id == tid(1)
    assert stats.job_status == JOB_COMPLETED
    assert stats.total_tasks == 2
    assert stats.status_counts == {"COMPLETED": 2}
    assert stats.wall_time_ms == 10_000
    assert stats.exec_time_ms == 9_000
    assert [t.entrypoint for t in stats.tasks] == ["extract", "transform"]


def test_compute_job_stats_view_mixed_statuses():
    job = _make_job(status=JOB_FAILED)
    tasks = [
        _make_task(task_id=tid(100), status=TASK_COMPLETED),
        _make_task(
            task_id=tid(101),
            status=TASK_FAILED,
            completed_at=datetime(2025, 1, 1, 12, 0, 4),
            error="boom",
        ),
        _make_task(
            task_id=tid(102),
            status=TASK_PENDING,
            started_at=None,
            completed_at=None,
        ),
    ]
    stats = compute_job_stats_view(job, tasks)
    assert stats.status_counts == {"COMPLETED": 1, "FAILED": 1, "PENDING": 1}
    assert stats.tasks[1].error == "boom"
    assert stats.tasks[2].queue_time_ms is None
    assert stats.tasks[2].exec_time_ms is None


def test_task_to_stats_view_queue_and_exec_ms():
    task = _make_task(
        created_at=datetime(2025, 1, 1, 12, 0, 0),
        started_at=datetime(2025, 1, 1, 12, 0, 3),
        completed_at=datetime(2025, 1, 1, 12, 0, 8),
    )
    sv = task_to_stats_view(task)
    assert isinstance(sv, TaskStatsView)
    assert sv.queue_time_ms == 3_000
    assert sv.exec_time_ms == 5_000


# req: ui, jobs, graph, group, layout
def test_build_job_graph_view_draws_group_dependency_as_one_edge():
    """``G >> c`` is drawn as one edge from the container, and laid out through
    every member so the layout engine, which cannot anchor a container, places c."""
    job = Job(id=tid(1), name="graph_job")
    tasks = [
        Task(id=tid(101), job_id=tid(1), group_id=tid(200), entrypoint="m.a", name="a"),
        Task(id=tid(102), job_id=tid(1), group_id=tid(200), entrypoint="m.b", name="b"),
        Task(id=tid(103), job_id=tid(1), entrypoint="m.c", name="c"),
    ]
    groups = [Group(id=tid(200), job_id=tid(1), name="g")]
    dependencies = [
        Dependency(previous_id=tid(101), previous_type=DEPENDENCY_TASK, next_id=tid(102), next_type=DEPENDENCY_TASK),
        Dependency(previous_id=tid(200), previous_type=DEPENDENCY_GROUP, next_id=tid(103), next_type=DEPENDENCY_TASK),
    ]

    view = build_job_graph_view(job, tasks, groups, dependencies)

    assert {n.id for n in view.nodes if n.kind == GRAPH_NODE_TASK} == {tid(101), tid(102), tid(103)}
    assert {(e.source_id, e.target_id) for e in view.edges} == {(tid(101), tid(102)), (tid(200), tid(103))}
    assert {(e.source_id, e.target_id) for e in view.layout_edges} == {
        (tid(101), tid(102)),
        (tid(101), tid(103)),
        (tid(102), tid(103)),
    }
    assert view.dropped_cycle_edges == 0


def test_build_job_graph_view_skips_edges_to_swept_tasks_and_missing_groups():
    """React Flow throws on an edge whose endpoint is not a node."""
    job = Job(id=tid(1), name="graph_job")
    tasks = [
        Task(id=tid(101), job_id=tid(1), group_id=tid(300), entrypoint="m.a", name="a"),
        Task(id=tid(102), job_id=tid(1), entrypoint="m.b", name="b"),
    ]
    dependencies = [
        Dependency(previous_id=tid(999), previous_type=DEPENDENCY_TASK, next_id=tid(101), next_type=DEPENDENCY_TASK),
        Dependency(previous_id=tid(300), previous_type=DEPENDENCY_GROUP, next_id=tid(102), next_type=DEPENDENCY_TASK),
    ]

    view = build_job_graph_view(job, tasks, [], dependencies)

    # Group 300's row is gone, so it has no node to draw an edge from.
    assert view.edges == []
    assert {(e.source_id, e.target_id) for e in view.layout_edges} == {(tid(101), tid(102))}


# req: ui, jobs, graph, group, rollup
def test_build_job_graph_view_emits_group_container_with_rolled_up_status():
    """A group becomes a ``"group"`` node whose status and timing summarise its
    members, and member tasks point at it via ``parent_group_id``."""
    job = Job(id=tid(1), name="graph_job")
    tasks = [
        Task(
            id=tid(101),
            job_id=tid(1),
            group_id=tid(200),
            entrypoint="m.a",
            name="a",
            status=TASK_COMPLETED,
            started_at=datetime(2025, 1, 1, 12, 0, 0),
            completed_at=datetime(2025, 1, 1, 12, 0, 5),
        ),
        Task(
            id=tid(102),
            job_id=tid(1),
            group_id=tid(200),
            entrypoint="m.b",
            name="b",
            status=TASK_RUNNING,
            started_at=datetime(2025, 1, 1, 12, 0, 3),
        ),
        Task(id=tid(103), job_id=tid(1), entrypoint="m.c", name="c"),
    ]
    groups = [Group(id=tid(200), job_id=tid(1), name="g")]

    view = build_job_graph_view(job, tasks, groups, [])

    by_id = {n.id: n for n in view.nodes}
    assert by_id[tid(200)].kind == GRAPH_NODE_GROUP
    assert by_id[tid(200)].name == "g"
    assert by_id[tid(200)].parent_group_id is None
    assert by_id[tid(200)].status == TASK_RUNNING
    assert by_id[tid(200)].started_at == datetime(2025, 1, 1, 12, 0, 0)
    assert by_id[tid(200)].completed_at is None
    assert by_id[tid(101)].parent_group_id == tid(200)
    assert by_id[tid(103)].parent_group_id is None


# req: ui, jobs, graph, group, rollup
def test_build_job_graph_view_nested_group_rolls_up_descendants():
    """A parent group's status covers tasks in nested child groups, and the
    child group carries ``parent_group_id`` so the client can nest containers."""
    job = Job(id=tid(1), name="graph_job")
    tasks = [
        Task(id=tid(101), job_id=tid(1), group_id=tid(200), entrypoint="m.a", name="a", status=TASK_COMPLETED),
        Task(id=tid(102), job_id=tid(1), group_id=tid(201), entrypoint="m.b", name="b", status=TASK_FAILED),
    ]
    groups = [
        Group(id=tid(200), job_id=tid(1), name="outer"),
        Group(id=tid(201), job_id=tid(1), parent_group_id=tid(200), name="inner"),
    ]

    view = build_job_graph_view(job, tasks, groups, [])

    by_id = {n.id: n for n in view.nodes}
    assert by_id[tid(200)].status == TASK_FAILED
    assert by_id[tid(201)].status == TASK_FAILED
    assert by_id[tid(201)].parent_group_id == tid(200)


# req: ui, jobs, graph, group, rollup
def test_build_job_graph_view_completed_group_ends_at_latest_member():
    job = Job(id=tid(1), name="graph_job")
    tasks = [
        Task(
            id=tid(101),
            job_id=tid(1),
            group_id=tid(200),
            entrypoint="m.a",
            name="a",
            status=TASK_COMPLETED,
            started_at=datetime(2025, 1, 1, 12, 0, 0),
            completed_at=datetime(2025, 1, 1, 12, 0, 9),
        ),
        Task(
            id=tid(102),
            job_id=tid(1),
            group_id=tid(200),
            entrypoint="m.b",
            name="b",
            status=TASK_COMPLETED,
            started_at=datetime(2025, 1, 1, 12, 0, 1),
            completed_at=datetime(2025, 1, 1, 12, 0, 4),
        ),
    ]
    groups = [Group(id=tid(200), job_id=tid(1), name="g")]

    view = build_job_graph_view(job, tasks, groups, [])

    group = next(n for n in view.nodes if n.kind == GRAPH_NODE_GROUP)
    assert group.status == TASK_COMPLETED
    assert group.completed_at == datetime(2025, 1, 1, 12, 0, 9)


# req: ui, jobs, graph, group, empty
def test_build_job_graph_view_omits_empty_groups():
    """A group with no tasks anywhere beneath it has nothing to contain."""
    job = Job(id=tid(1), name="graph_job")
    tasks = [Task(id=tid(101), job_id=tid(1), entrypoint="m.a", name="a")]
    groups = [
        Group(id=tid(200), job_id=tid(1), name="empty"),
        Group(id=tid(201), job_id=tid(1), parent_group_id=tid(200), name="inner"),
    ]

    view = build_job_graph_view(job, tasks, groups, [])

    assert {n.id for n in view.nodes} == {tid(101)}


def test_build_job_graph_view_classifies_build_edges_and_the_attaching_one():
    """A build gates every task sharing its image; only the edge into a task
    with no other predecessor attaches it to the pipeline."""
    job = Job(id=tid(1), name="graph_job")
    tasks = [
        Task(id=tid(100), job_id=tid(1), entrypoint="m.build", name="build", is_image_build=True),
        Task(id=tid(101), job_id=tid(1), entrypoint="m.a", name="a"),
        Task(id=tid(102), job_id=tid(1), entrypoint="m.b", name="b"),
    ]
    dependencies = [
        Dependency(previous_id=tid(101), previous_type=DEPENDENCY_TASK, next_id=tid(102), next_type=DEPENDENCY_TASK),
        Dependency(previous_id=tid(100), previous_type=DEPENDENCY_TASK, next_id=tid(101), next_type=DEPENDENCY_TASK),
        Dependency(previous_id=tid(100), previous_type=DEPENDENCY_TASK, next_id=tid(102), next_type=DEPENDENCY_TASK),
    ]

    view = build_job_graph_view(job, tasks, [], dependencies)
    by_pair = {(e.source_id, e.target_id): e for e in view.edges}

    assert by_pair[(tid(101), tid(102))].kind == GRAPH_EDGE_DEPENDENCY
    assert not by_pair[(tid(101), tid(102))].attaches_build

    # `a` is a pipeline root, so its build edge is the attaching one.
    assert by_pair[(tid(100), tid(101))].kind == GRAPH_EDGE_BUILD
    assert by_pair[(tid(100), tid(101))].attaches_build

    # `b` already depends on `a`, so its build edge is collapsible.
    assert by_pair[(tid(100), tid(102))].kind == GRAPH_EDGE_BUILD
    assert not by_pair[(tid(100), tid(102))].attaches_build


def test_registered_job_view_exposes_image_source_fields():
    rj = RegisteredJob(
        id=tid(1),
        name="r",
        entrypoint="m.f",
        build=True,
        git_remote="git@x:r.git",
        dockerfile="D",
        resources={"limits": {"cpu": "1"}},
        created_at=utc_now(),
        updated_at=utc_now(),
    )
    view = registered_job_to_view(rj)
    assert (view.build, view.image, view.git_remote, view.dockerfile) == (True, None, "git@x:r.git", "D")
    assert view.resources == {"limits": {"cpu": "1"}}
