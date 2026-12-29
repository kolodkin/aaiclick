"""
Tests for oplog graph traversal: backward_oplog, forward_oplog, oplog_subgraph.
"""

from __future__ import annotations

from typing import NamedTuple

import pytest

from aaiclick.data.object_context import create_object_from_value
from aaiclick.oplog.lineage import (
    OplogGraph,
    OplogNode,
    backward_oplog,
    forward_oplog,
    lineage_context,
    oplog_subgraph,
)
from aaiclick.orchestration.orch_context import task_scope
from aaiclick.testing import tid


class PipelineTables(NamedTuple):
    a: str
    b: str
    result: str


@pytest.fixture(scope="module")
async def pipeline(orch_shared_ctx) -> PipelineTables:
    """One create/concat pipeline shared by the read-only graph tests."""
    async with task_scope(task_id=tid(1), job_id=tid(1), run_id=tid(100)):
        a = await create_object_from_value([1, 2, 3])
        b = await create_object_from_value([4, 5, 6])
        result = await a.concat(b)
        return PipelineTables(a.table, b.table, result.table)


# req: lineage, tools, graph, whole chain
async def test_backward_oplog(pipeline):
    """backward_oplog returns the 3 upstream nodes with exact structure and edges."""
    a_table, b_table, result_table = pipeline

    async with lineage_context():
        nodes = await backward_oplog(result_table)
        graph = await oplog_subgraph(result_table, direction="backward")

    by_table = {n.table: n for n in nodes}
    assert set(by_table) == {result_table, a_table, b_table}

    concat_node = by_table[result_table]
    assert concat_node.operation == "concat"
    assert concat_node.sql_template is not None and "UNION ALL" in concat_node.sql_template
    assert set(concat_node.kwargs.values()) == {a_table, b_table}

    for t in (a_table, b_table):
        assert by_table[t].operation == "create_from_value"

    assert {(e.source, e.target) for e in graph.edges} == {
        (a_table, result_table),
        (b_table, result_table),
    }


async def test_view_arithmetic_records_sql_over_live_sources(orch_shared_ctx):
    """The temp-table operator path must not record SQL against the dropped tmp_ table."""
    async with task_scope(task_id=tid(3), job_id=tid(1), run_id=tid(102)):
        a = await create_object_from_value([1, 2, 3])
        b = await create_object_from_value([10, 20, 30])
        result = await (a.view(order_by="value") + b.view(order_by="value"))

    async with lineage_context():
        [node] = [n for n in await backward_oplog(result.table) if n.table == result.table]

    assert node.sql_template is not None
    assert "row_number()" in node.sql_template and "tmp_" not in node.sql_template


class DerivedTables(NamedTuple):
    sales: str
    total: str
    joined: str
    queries: str
    docs: str
    near: str
    near_self: str


@pytest.fixture(scope="module")
async def derived(orch_shared_ctx) -> DerivedTables:
    """group_by, join and nearest results, built once so the module-scoped context stays read-only in tests."""
    async with task_scope(task_id=tid(2), job_id=tid(1), run_id=tid(101)):
        sales = await create_object_from_value({"k": ["a", "b"], "v": [1, 2]})
        total = await sales.group_by("k").sum("v")
        joined = await sales.join(total, on="k", how="inner", suffixes=True)
        queries = await create_object_from_value({"q": ["q1", "q2"], "vec": [[1.0, 0.0], [0.0, 1.0]]})
        docs = await create_object_from_value({"doc": ["a", "b"], "vec": [[1.0, 0.1], [0.1, 1.0]]})
        near = await queries.nearest(docs, on="vec", k=1)
        near_self = await queries.nearest(on="vec", k=1)
        return DerivedTables(
            sales.table, total.table, joined.table, queries.table, docs.table, near.table, near_self.table
        )


# req: lineage, log, parameters
@pytest.mark.parametrize(
    "target, operation, sources",
    [
        pytest.param("total", "group_by", ("sales",), id="group_by"),
        # join also records ``how`` and the key lists; only table-shaped values become sources
        pytest.param("joined", "join", ("sales", "total"), id="join"),
        # nearest also records on / k / metric
        pytest.param("near", "nearest", ("queries", "docs"), id="nearest"),
        pytest.param("near_self", "nearest", ("queries",), id="nearest-self"),
    ],
)
async def test_parameters_are_not_lineage_sources(derived, target, operation, sources):
    target_table = getattr(derived, target)
    source_tables = {getattr(derived, s) for s in sources}

    async with lineage_context():
        graph = await oplog_subgraph(target_table, direction="backward")

    assert {(e.source, e.target) for e in graph.edges if e.operation == operation} == {
        (s, target_table) for s in source_tables
    }
    assert graph.sources <= graph.tables and not graph.sources - set(derived)


async def test_forward_oplog(pipeline):
    """forward_oplog includes the seed table plus its downstream consumers."""
    async with lineage_context():
        nodes = await forward_oplog(pipeline.a)

    by_table = {n.table: n for n in nodes}
    assert set(by_table) == {pipeline.a, pipeline.result}
    assert by_table[pipeline.a].operation == "create_from_value"
    assert by_table[pipeline.result].operation == "concat"


@pytest.mark.parametrize(
    "direction, table",
    [
        # Closes the IN list of the forward frontier query and widens it to every row.
        pytest.param("forward", "x') OR true OR arrayExists(v -> v IN ('x", id="forward-quote"),
        # A trailing backslash neutralises quote-only escaping; the rest is live SQL.
        pytest.param("forward", "x\\' OR true --", id="forward-backslash"),
        pytest.param("backward", "x\\' OR true --", id="backward-backslash"),
    ],
)
async def test_oplog_subgraph_treats_table_name_as_data(pipeline, direction, table):
    """A hostile table name matches nothing instead of widening the query to the whole log."""
    async with lineage_context():
        graph = await oplog_subgraph(table, direction=direction)

    assert graph.nodes == []


async def test_invalid_direction(orch_shared_ctx):
    """oplog_subgraph raises ValueError for unknown direction."""
    async with lineage_context():
        with pytest.raises(ValueError, match="direction"):
            await oplog_subgraph("some_table", direction="sideways")  # type: ignore[arg-type]


def test_graph_nodes_carry_kind_operation_and_liveness():
    """p_raw -> t_1 (filter) -> t_2 (aggregate); p_raw is only read, so it has no operation."""
    graph = OplogGraph(
        nodes=[
            OplogNode(table="t_1", operation="filter", kwargs={"input": "p_raw"}),
            OplogNode(table="t_2", operation="aggregate", kwargs={"input": "t_1"}),
        ],
        edges=[],
    )

    assert graph.node_kinds() == {"p_raw": "input", "t_1": "intermediate", "t_2": "target"}
    nodes = graph.graph_nodes({"t_1": True, "t_2": True})
    assert [(n.table, n.kind, n.operation, n.live) for n in nodes] == [
        ("p_raw", "input", None, False),
        ("t_1", "intermediate", "filter", True),
        ("t_2", "target", "aggregate", True),
    ]


def test_node_kinds_persistent_target_is_a_target():
    """The p_* rule marks persistent tables the graph only reads as inputs; a
    persistent table the graph produces and nothing consumes is still the target."""
    graph = OplogGraph(nodes=[OplogNode(table="p_total", operation="sum", kwargs={"input": "p_raw"})], edges=[])
    assert graph.node_kinds() == {"p_raw": "input", "p_total": "target"}


# req: object, nearest, self search, row number
async def test_nearest_self_search_records_sql_over_live_source(derived):
    """Self search numbers rows by value, so the recorded SQL reads the live source on both sides."""
    async with lineage_context():
        [node] = [n for n in await backward_oplog(derived.near_self) if n.table == derived.near_self]

    assert node.sql_template is not None
    assert node.sql_template.count(derived.queries) == 2 and "row_number() OVER" in node.sql_template
