"""Tests for pure graph flattening (``aaiclick.orchestration.graph``)."""

from __future__ import annotations

from uuid import UUID

import pytest

from aaiclick.testing import tid

from .graph import (
    DependencyRow,
    GraphEdge,
    build_graph_edges,
    drop_cycle_edges,
    group_member_tasks,
    rollup_status,
    upstream_task_ids,
)
from .models import (
    DEPENDENCY_GROUP,
    DEPENDENCY_TASK,
    TASK_CANCELLED,
    TASK_COMPLETED,
    TASK_FAILED,
    TASK_PENDING,
    TASK_PENDING_CANCELLED_CLEANUP,
    TASK_PENDING_FAILURE_CLEANUP,
    TASK_RUNNING,
    TASK_UPSTREAM_FAILED,
)


def _task_dep(previous_id: UUID, next_id: UUID) -> DependencyRow:
    return DependencyRow(previous_id, DEPENDENCY_TASK, next_id, DEPENDENCY_TASK)


@pytest.mark.parametrize(
    "dependencies, group_tasks, expected",
    [
        pytest.param([_task_dep(tid(1), tid(2))], {}, [GraphEdge(tid(1), tid(2))], id="task-to-task-passes-through"),
        # The scheduler matches ``tasks.group_id`` only, so a child group's tasks do not wait.
        pytest.param(
            [DependencyRow(tid(3), DEPENDENCY_TASK, tid(10), DEPENDENCY_GROUP)],
            {tid(10): {tid(1)}, tid(11): {tid(2)}},
            [GraphEdge(tid(3), tid(1))],
            id="group-edge-skips-nested-group-tasks",
        ),
        pytest.param(
            [DependencyRow(tid(10), DEPENDENCY_GROUP, tid(3), DEPENDENCY_TASK)], {tid(10): set()}, [], id="empty-group"
        ),
        pytest.param(
            [_task_dep(tid(1), tid(2)), _task_dep(tid(1), tid(2))],
            {},
            [GraphEdge(tid(1), tid(2))],
            id="duplicates-collapse",
        ),
    ],
)
def test_build_graph_edges_layout(dependencies, group_tasks, expected):
    assert build_graph_edges(dependencies, group_tasks).layout == expected


def test_group_member_tasks_includes_nested_children():
    members = group_member_tasks(tid(10), {tid(10): {tid(1)}, tid(11): {tid(2), tid(3)}}, {tid(10): {tid(11)}})

    assert members == {tid(1), tid(2), tid(3)}


@pytest.mark.parametrize(
    "group_dep, expected",
    [
        pytest.param(
            DependencyRow(tid(10), DEPENDENCY_GROUP, tid(3), DEPENDENCY_TASK),
            {GraphEdge(tid(1), tid(3)), GraphEdge(tid(2), tid(3))},
            id="group-to-task-from-every-member",
        ),
        pytest.param(
            DependencyRow(tid(3), DEPENDENCY_TASK, tid(10), DEPENDENCY_GROUP),
            {GraphEdge(tid(3), tid(1)), GraphEdge(tid(3), tid(2))},
            id="task-to-group-into-every-member",
        ),
        pytest.param(
            DependencyRow(tid(10), DEPENDENCY_GROUP, tid(11), DEPENDENCY_GROUP),
            {
                GraphEdge(tid(1), tid(4)),
                GraphEdge(tid(1), tid(5)),
                GraphEdge(tid(2), tid(4)),
                GraphEdge(tid(2), tid(5)),
            },
            id="group-to-group-every-pair",
        ),
    ],
)
def test_group_edges_expand_to_every_member_like_the_scheduler(group_dep, expected):
    """Intra-group ordering does not narrow a group edge: the scheduler makes every member wait."""
    dependencies = [_task_dep(tid(1), tid(2)), _task_dep(tid(4), tid(5)), group_dep]

    edges = build_graph_edges(dependencies, {tid(10): {tid(1), tid(2)}, tid(11): {tid(4), tid(5)}}).layout

    assert set(edges) == {GraphEdge(tid(1), tid(2)), GraphEdge(tid(4), tid(5))} | expected


def test_drop_cycle_edges_removes_back_edge_and_counts_it():
    kept, dropped = drop_cycle_edges([GraphEdge(tid(1), tid(2)), GraphEdge(tid(2), tid(3)), GraphEdge(tid(3), tid(1))])

    assert dropped == 1
    assert len(kept) == 2


def test_drop_cycle_edges_keeps_acyclic_graph_intact():
    edges = [GraphEdge(tid(1), tid(2)), GraphEdge(tid(1), tid(3)), GraphEdge(tid(2), tid(4)), GraphEdge(tid(3), tid(4))]

    kept, dropped = drop_cycle_edges(edges)

    assert dropped == 0
    assert kept == sorted(edges)


def test_drop_cycle_edges_handles_deep_chain_without_recursion_error():
    """A linear chain longer than Python's recursion limit must not blow the stack."""
    edges = [GraphEdge(i, i + 1) for i in range(1500)]

    kept, dropped = drop_cycle_edges(edges)

    assert dropped == 0
    assert len(kept) == 1500


def test_build_graph_edges_expands_then_drops_cycles():
    dependencies = [_task_dep(tid(1), tid(2)), _task_dep(tid(2), tid(1))]

    graph = build_graph_edges(dependencies, {})

    assert graph.dropped == 1
    assert len(graph.layout) == 1
    assert graph.drawn == graph.layout


def test_build_graph_edges_draws_group_edge_once_and_lays_it_out_per_member():
    dependencies = [_task_dep(tid(1), tid(2)), DependencyRow(tid(3), DEPENDENCY_TASK, tid(10), DEPENDENCY_GROUP)]

    graph = build_graph_edges(dependencies, {tid(10): {tid(1), tid(2)}})

    assert graph.drawn == [GraphEdge(tid(1), tid(2)), GraphEdge(tid(3), tid(10))]
    assert graph.layout == [GraphEdge(tid(1), tid(2)), GraphEdge(tid(3), tid(1)), GraphEdge(tid(3), tid(2))]


def test_build_graph_edges_skips_group_edge_with_nothing_to_anchor():
    """An empty group, or one whose every member edge is a dropped back-edge, draws nothing."""
    dependencies = [
        DependencyRow(tid(3), DEPENDENCY_TASK, tid(10), DEPENDENCY_GROUP),
        _task_dep(tid(4), tid(5)),
        DependencyRow(tid(5), DEPENDENCY_TASK, tid(11), DEPENDENCY_GROUP),
    ]

    graph = build_graph_edges(dependencies, {tid(10): set(), tid(11): {tid(4)}})

    assert graph.dropped == 1
    assert graph.drawn == [GraphEdge(tid(4), tid(5))]


@pytest.mark.parametrize(
    "statuses, expected",
    [
        pytest.param([TASK_FAILED, TASK_RUNNING], TASK_RUNNING, id="running-beats-failed"),
        pytest.param([TASK_COMPLETED, TASK_FAILED, TASK_UPSTREAM_FAILED], TASK_FAILED, id="failed-beats-upstream"),
        pytest.param([TASK_COMPLETED, TASK_UPSTREAM_FAILED, TASK_CANCELLED], TASK_UPSTREAM_FAILED, id="upstream"),
        pytest.param([TASK_COMPLETED, TASK_CANCELLED], TASK_CANCELLED, id="cancelled"),
        pytest.param([TASK_COMPLETED, TASK_COMPLETED], TASK_COMPLETED, id="all-completed"),
        pytest.param([TASK_COMPLETED, TASK_PENDING], TASK_PENDING, id="partial-progress-is-pending"),
        pytest.param([TASK_COMPLETED, TASK_PENDING_FAILURE_CLEANUP], TASK_PENDING, id="failure-cleanup-is-pending"),
        pytest.param([TASK_COMPLETED, TASK_PENDING_CANCELLED_CLEANUP], TASK_PENDING, id="cancelled-cleanup-is-pending"),
        pytest.param([], TASK_PENDING, id="empty"),
    ],
)
def test_rollup_status(statuses, expected):
    assert rollup_status(statuses) == expected


def test_upstream_task_ids_task_to_task():
    assert upstream_task_ids([_task_dep(tid(1), tid(2)), _task_dep(tid(2), tid(3))], {}) == {
        tid(2): {tid(1)},
        tid(3): {tid(2)},
    }


def test_upstream_task_ids_group_waits_on_direct_members_only():
    """Matches the scheduler: a nested group's tasks do not gate the dependent."""
    dependencies = [DependencyRow(tid(10), DEPENDENCY_GROUP, tid(9), DEPENDENCY_TASK)]

    assert upstream_task_ids(dependencies, {tid(10): {tid(1), tid(2)}, tid(11): {tid(3)}}) == {tid(9): {tid(1), tid(2)}}
