"""Tests for the FastMCP tool surface over ``internal_api``.

Router tests already cover business logic end-to-end; these tests assert
the MCP plumbing only — that every CLI verb is registered as a tool, that
tool results round-trip through the declared view models, and that
``internal_api`` errors surface as tool errors on the client.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError

from aaiclick.data.object_context import create_object_from_value
from aaiclick.data.object_context.ch_client import get_ch_client
from aaiclick.data.view_models import ObjectDetail, ObjectView
from aaiclick.oplog.lineage import GraphNode, OplogGraph
from aaiclick.oplog.query_sandbox import QueryResult, TableSchema
from aaiclick.orchestration.execution.execution_worker import register_execution_worker
from aaiclick.orchestration.factories import create_job
from aaiclick.orchestration.fixtures.sample_tasks import simple_task
from aaiclick.orchestration.jobs.queries import get_tasks_for_job
from aaiclick.orchestration.orch_context import task_scope
from aaiclick.orchestration.view_models import (
    ClearTaskView,
    ExecutionWorkerView,
    JobDetail,
    JobView,
    TaskDetail,
    TaskLogsView,
    TaskView,
)
from aaiclick.view_models import API_VERSION, Page
from aaiclick.viewer.view_models import ObjectQueryResult

from .mcp import SKILL_URI, mcp

# Exact match, so a new tool fails this test until it is listed here on
# purpose. One name must never appear: a job *waiter*. ``job_stats`` reports
# where a job is and the agent re-triggers on its own scheduled event; a tool
# that blocks for a job's lifetime would hold the agent's turn open instead.
# Blocking on a job is CLI-only by design — see ``aaiclick/cli_wait.py``.
EXPECTED_TOOLS = {
    "list_jobs",
    "get_job",
    "job_stats",
    "cancel_job",
    "run_job",
    "list_registered_jobs",
    "register_job",
    "enable_job",
    "disable_job",
    "unregister_job",
    "get_task",
    "get_task_logs",
    "list_tasks",
    "clear_task",
    "list_execution_workers",
    "list_objects",
    "get_object",
    "delete_object",
    "purge_objects",
    "lineage_graph",
    "lineage_nodes",
    "lineage_query",
    "lineage_schema",
    "setup",
    "migrate",
    "query_object",
    "list_dashboards",
    "get_dashboard",
    "save_dashboard",
    "delete_dashboard",
    "run_dashboard",
    "run_queries",
}


@pytest.fixture
async def revenue_lineage(orch_ctx):
    """A persistent ``p_mcp_revenue`` table with recorded lineage."""
    async with task_scope(task_id=1, job_id=1, run_id=100):
        await create_object_from_value({"id": [1, 2], "val": [10.0, 20.0]}, name="mcp_revenue", scope="global")


@pytest.fixture
async def mcp_client() -> AsyncIterator[Client]:
    async with Client(mcp) as client:
        yield client


# req: user_guide/interfaces/mcp/tools
async def test_registered_tools_match_expected(mcp_client):
    tools = await mcp_client.list_tools()
    names = {t.name for t in tools}
    assert names == EXPECTED_TOOLS


# req: user_guide/interfaces/mcp/tools
def test_user_guide_lists_every_tool():
    page = (Path(__file__).resolve().parents[2] / "docs/user_guide/interfaces/mcp.md").read_text()
    assert {name for name in EXPECTED_TOOLS if f"`{name}`" not in page} == set()


# req: architecture/api/auth/verbs, architecture/api/jobs/verbs, architecture/api/lineage/verbs, architecture/api/objects/verbs, architecture/api/tasks/verbs, architecture/api/workers/verbs
def test_subject_pages_list_every_tool():
    pages = "".join(p.read_text() for p in (Path(__file__).resolve().parents[2] / "docs/architecture/api").glob("*.md"))
    assert {name for name in EXPECTED_TOOLS if f"| `{name}`" not in pages} == set()


async def test_no_blocking_job_waiter_is_exposed(mcp_client):
    """Status is a question an agent asks and re-asks on its own schedule,
    never a tool it blocks inside. Catches a waiter added under any name."""
    tools = await mcp_client.list_tools()
    blocking = {t.name for t in tools if any(k in t.name.lower() for k in ("wait", "block", "poll", "watch"))}
    assert blocking == set()


async def test_list_jobs_returns_page_view(orch_ctx, mcp_client):
    await create_job("mcp_list_a", simple_task)

    result = await mcp_client.call_tool("list_jobs", {})

    page = Page[JobView].model_validate(result.structured_content)
    assert page.total is not None and page.total >= 1
    assert any(j.name == "mcp_list_a" for j in page.items)


async def test_list_tasks_returns_page_view(orch_ctx, mcp_client):
    await create_job("mcp_list_tasks", simple_task)

    result = await mcp_client.call_tool("list_tasks", {"filter": {"job": "mcp_list_tasks"}})

    page = Page[TaskView].model_validate(result.structured_content)
    assert [t.name for t in page.items] == ["simple_task"]


async def test_get_job_returns_detail(orch_ctx, mcp_client):
    job = await create_job("mcp_get_job", simple_task)

    result = await mcp_client.call_tool("get_job", {"ref": job.id})

    detail = JobDetail.model_validate(result.structured_content)
    assert detail.id == job.id
    assert detail.name == "mcp_get_job"


async def test_get_job_not_found_raises_tool_error(mcp_client, orch_ctx):
    with pytest.raises(ToolError):
        await mcp_client.call_tool("get_job", {"ref": 999_999_999})


async def test_get_task_returns_detail(orch_ctx, mcp_client):
    job = await create_job("mcp_task_job", simple_task)
    task = (await get_tasks_for_job(job.id))[0]

    result = await mcp_client.call_tool("get_task", {"task_id": task.id})

    detail = TaskDetail.model_validate(result.structured_content)
    assert detail.id == task.id


async def test_get_task_logs_returns_view(orch_ctx, mcp_client):
    job = await create_job("mcp_task_logs_job", simple_task)
    task = (await get_tasks_for_job(job.id))[0]

    result = await mcp_client.call_tool("get_task_logs", {"task_id": task.id})

    logs = TaskLogsView.model_validate(result.structured_content)
    assert logs.available is False


@pytest.mark.parametrize("params", [{"tail": 0}, {"attempt": 0}, {"attempt": 1}], ids=["tail", "attempt0", "attempt"])
async def test_get_task_logs_rejects_bad_params(orch_ctx, mcp_client, params):
    """Range bounds hold at the tool boundary; an in-range ``attempt`` still reaches ``internal_api``."""
    job = await create_job("mcp_task_logs_params", simple_task)
    task = (await get_tasks_for_job(job.id))[0]

    with pytest.raises(ToolError):
        await mcp_client.call_tool("get_task_logs", {"task_id": task.id, **params})


async def test_clear_task_returns_view(orch_ctx, mcp_client):
    job = await create_job("mcp_clear_job", simple_task)
    task = (await get_tasks_for_job(job.id))[0]

    result = await mcp_client.call_tool("clear_task", {"task_id": task.id})

    view = ClearTaskView.model_validate(result.structured_content)
    assert view.cleared_task_ids == [task.id]
    assert view.job.id == job.id


async def test_list_workers_returns_page(orch_ctx, mcp_client):
    await register_execution_worker(hostname="mcp_worker")

    result = await mcp_client.call_tool("list_execution_workers", {})

    page = Page[ExecutionWorkerView].model_validate(result.structured_content)
    assert any(w.hostname == "mcp_worker" for w in page.items)


async def test_list_objects_returns_page(orch_ctx, mcp_client):
    await create_object_from_value([1, 2, 3], name="mcp_obj_a", scope="global")

    result = await mcp_client.call_tool("list_objects", {})

    page = Page[ObjectView].model_validate(result.structured_content)
    assert any(o.name == "mcp_obj_a" for o in page.items)


async def test_get_object_returns_detail(orch_ctx, mcp_client):
    await create_object_from_value([4, 5], name="mcp_obj_detail", scope="global")

    result = await mcp_client.call_tool("get_object", {"name": "mcp_obj_detail"})

    detail = ObjectDetail.model_validate(result.structured_content)
    assert detail.name == "mcp_obj_detail"


# req: user_guide/lineage/lineage-tools, architecture/contracts/mcp-surface, designs/lineage/tool-result-types
async def test_lineage_graph_returns_graph(orch_ctx, mcp_client):
    async with task_scope(task_id=1, job_id=1, run_id=100):
        a = await create_object_from_value([1, 2])
        b = await create_object_from_value([3])
        concat = await a.concat(b)

    result = await mcp_client.call_tool(
        "lineage_graph",
        {"target_table": concat.table, "direction": "backward"},
    )

    parsed = OplogGraph.model_validate(result.structured_content)
    assert {n.table for n in parsed.nodes} == {a.table, b.table, concat.table}


# req: user_guide/lineage/lineage-tools, architecture/contracts/mcp-surface
async def test_lineage_nodes_returns_kind_and_liveness(orch_ctx, mcp_client, revenue_lineage):
    result = await mcp_client.call_tool("lineage_nodes", {"target_table": "p_mcp_revenue"})

    nodes = [GraphNode.model_validate(n) for n in result.structured_content["result"]]
    assert {n.table for n in nodes} >= {"p_mcp_revenue"}
    assert all(n.live for n in nodes)


# req: user_guide/lineage/dropped-tables
async def test_lineage_nodes_report_a_dropped_table_as_not_live(orch_ctx, mcp_client):
    async with task_scope(task_id=1, job_id=1, run_id=100):
        a = await create_object_from_value([1, 2])
        b = await create_object_from_value([3])
        concat = await a.concat(b)
    await get_ch_client().command(f"DROP TABLE {a.table}")

    result = await mcp_client.call_tool("lineage_nodes", {"target_table": concat.table})

    live = {n["table"]: n["live"] for n in result.structured_content["result"]}
    assert live[a.table] is False and live[b.table] is True


# req: user_guide/lineage/direction-depth-and-skill, designs/lineage/tool-scope
async def test_lineage_tools_follow_direction_and_max_depth(orch_ctx, mcp_client):
    async with task_scope(task_id=1, job_id=1, run_id=100):
        a = await create_object_from_value([1])
        b = await create_object_from_value([2])
        c = await create_object_from_value([3])
        ab = await a.concat(b)
        abc = await ab.concat(c)

    async def tables(target: str, **params: object) -> set[str]:
        result = await mcp_client.call_tool("lineage_graph", {"target_table": target, **params})
        return {n.table for n in OplogGraph.model_validate(result.structured_content).nodes}

    assert await tables(a.table, direction="forward") == {a.table, ab.table, abc.table}
    assert await tables(a.table, direction="forward", max_depth=1) == {a.table, ab.table}
    assert await tables(abc.table, max_depth=1) == {abc.table, ab.table, c.table}


# req: user_guide/lineage/direction-depth-and-skill
async def test_instructions_point_to_the_skill(mcp_client):
    """The instructions stay minimal and name the skill, which covers every tool and
    lists the lineage tools in the order the agent should use them."""
    assert mcp_client.server_info.version == API_VERSION
    assert SKILL_URI in mcp_client.instructions
    skill = (await mcp_client.read_resource(SKILL_URI))[0].text
    assert {name for name in EXPECTED_TOOLS if f"`{name}`" not in skill} == set()
    order = ["lineage_graph", "lineage_nodes", "lineage_schema", "lineage_query"]
    positions = [skill.index(name) for name in order]
    assert positions == sorted(positions)


# req: user_guide/lineage/lineage-tools, architecture/contracts/mcp-surface, designs/lineage/tool-result-types
async def test_lineage_query_returns_query_result(orch_ctx, mcp_client, revenue_lineage):
    result = await mcp_client.call_tool(
        "lineage_query",
        {"sql": "SELECT id, val FROM p_mcp_revenue ORDER BY id", "target_table": "p_mcp_revenue"},
    )

    parsed = QueryResult.model_validate(result.structured_content)
    assert parsed.columns == ["id", "val"]
    assert parsed.rows == [[1, 10.0], [2, 20.0]]


# req: user_guide/lineage/lineage-query-scope, designs/lineage/tool-scope, designs/lineage/tool-result-types
async def test_lineage_query_rejects_out_of_scope(orch_ctx, mcp_client, revenue_lineage):
    """Invalid from internal_api surfaces as an MCP ToolError.

    Validation itself (scope / DDL rules) is covered in
    aaiclick/internal_api/test_lineage.py — this asserts only the
    error mapping through the MCP layer.
    """
    with pytest.raises(ToolError):
        await mcp_client.call_tool(
            "lineage_query",
            {"sql": "SELECT * FROM p_secret", "target_table": "p_mcp_revenue"},
        )


# req: user_guide/lineage/lineage-tools, architecture/contracts/mcp-surface, designs/lineage/tool-result-types
async def test_lineage_schema_returns_columns(orch_ctx, mcp_client, revenue_lineage):
    result = await mcp_client.call_tool(
        "lineage_schema",
        {"table": "p_mcp_revenue", "target_table": "p_mcp_revenue"},
    )

    parsed = TableSchema.model_validate(result.structured_content)
    assert parsed.table == "p_mcp_revenue"
    assert {"id", "val"} <= {c.name for c in parsed.columns}


# req: designs/viewer/surfaces
async def test_query_object_tool_round_trips(orch_ctx, mcp_client):
    await create_object_from_value({"id": [1, 2]}, name="mcp_orders", scope="global")
    result = await mcp_client.call_tool(
        "query_object", {"request": {"object": "mcp_orders", "order_by": [["id", "DESC"]]}}
    )
    parsed = ObjectQueryResult.model_validate(result.structured_content)
    assert parsed.data == [["2"], ["1"]]


async def test_query_object_tool_maps_not_found(orch_ctx, mcp_client):
    with pytest.raises(ToolError):
        await mcp_client.call_tool("query_object", {"request": {"object": "missing"}})
