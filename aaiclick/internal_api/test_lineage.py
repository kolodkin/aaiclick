"""
Tests for the lineage internal_api primitives.

The underlying ``oplog_subgraph`` and the SQL-safety / scope helpers have
their own test modules; here we run each wrapper against real tables and
their recorded lineage, and assert it translates ``SandboxError`` into
``Invalid`` / ``NotFound`` exceptions.
"""

from __future__ import annotations

import pytest

from aaiclick.data.object_context import create_object_from_value
from aaiclick.internal_api import lineage as lineage_api
from aaiclick.internal_api import objects
from aaiclick.internal_api.errors import Invalid, NotFound
from aaiclick.oplog.lineage import lineage_context
from aaiclick.orchestration.orch_context import task_scope
from aaiclick.testing import tid

_REVENUE = "lineage_api_revenue"
REVENUE_TABLE = f"p_{_REVENUE}"


@pytest.fixture
async def revenue_table(orch_ctx):
    """A persistent ``[1, 2]`` object with recorded lineage; returns its table name."""
    async with task_scope(task_id=tid(1), job_id=tid(1), run_id=tid(100)):
        await create_object_from_value([1, 2], name=_REVENUE, scope="global")
    return REVENUE_TABLE


async def test_oplog_subgraph_follows_direction_and_depth(orch_ctx):
    async with task_scope(task_id=tid(1), job_id=tid(1), run_id=tid(100)):
        a = await create_object_from_value([1, 2, 3])
        b = await create_object_from_value([4, 5, 6])
        result = await a.concat(b)

    async with lineage_context():
        graph = await lineage_api.oplog_subgraph(a.table, direction="forward", max_depth=3)

    assert {n.table for n in graph.nodes} == {a.table, result.table}
    assert {(e.source, e.target) for e in graph.edges} == {(a.table, result.table), (b.table, result.table)}


async def test_query_table_runs_validated_select(revenue_table):
    result = await lineage_api.query_table(
        f"SELECT value FROM {revenue_table} ORDER BY value",
        target_table=revenue_table,
        row_limit=50,
        direction="forward",
        max_depth=3,
    )

    assert result.columns == ["value"]
    assert result.rows == [[1], [2]]
    assert result.truncated is False


# req: lineage, query, scope
# req: lineage, query, read only
@pytest.mark.parametrize(
    "sql",
    [
        pytest.param(f"DROP TABLE {REVENUE_TABLE}", id="ddl"),
        pytest.param("SELECT * FROM p_secret", id="out-of-scope"),
    ],
)
async def test_query_table_raises_invalid(revenue_table, sql):
    """The scope is the target's lineage, looked up here — a caller cannot
    widen it by naming extra tables."""
    with pytest.raises(Invalid):
        await lineage_api.query_table(sql, target_table=revenue_table)


async def test_query_table_wraps_execution_errors_as_invalid(revenue_table):
    """A column that does not exist fails inside ClickHouse, after both validators passed."""
    with pytest.raises(Invalid, match="no_such_column"):
        await lineage_api.query_table(f"SELECT no_such_column FROM {revenue_table}", target_table=revenue_table)


# req: lineage, tools, not found
async def test_query_table_without_lineage_raises_not_found(orch_ctx):
    """A target no operation produced has an empty graph, so nothing is in scope."""
    with pytest.raises(NotFound):
        await lineage_api.query_table("SELECT 1", target_table="p_nowhere")


async def test_get_table_schema_returns_describe_result(revenue_table):
    schema = await lineage_api.get_table_schema(revenue_table, target_table=revenue_table)

    assert schema.table == revenue_table
    assert "value" in [c.name for c in schema.columns]


# req: lineage, tools, schema, scope
async def test_get_table_schema_raises_invalid_when_out_of_scope(revenue_table):
    with pytest.raises(Invalid):
        await lineage_api.get_table_schema("p_secret", target_table=revenue_table)


# req: lineage, tools, not found
async def test_get_table_schema_raises_not_found_when_describe_fails(revenue_table):
    """The table was dropped after its lineage was recorded."""
    await objects.delete_object(_REVENUE)

    with pytest.raises(NotFound):
        await lineage_api.get_table_schema(revenue_table, target_table=revenue_table)


async def test_list_graph_nodes_reports_kind_and_liveness(revenue_table):
    nodes = await lineage_api.list_graph_nodes(revenue_table, direction="forward", max_depth=3)

    by_table = {n.table: n for n in nodes}
    assert by_table[revenue_table].kind == "target"
    assert by_table[revenue_table].live is True


async def test_list_graph_nodes_marks_dropped_table_not_live(revenue_table):
    """A dropped table stays in the graph but is reported as not live, not raised."""
    await objects.delete_object(_REVENUE)

    nodes = await lineage_api.list_graph_nodes(revenue_table, direction="forward", max_depth=3)

    assert {n.table: n.live for n in nodes}[revenue_table] is False


async def test_list_graph_nodes_without_lineage_raises_not_found(orch_ctx):
    with pytest.raises(NotFound):
        await lineage_api.list_graph_nodes("p_never_recorded")
