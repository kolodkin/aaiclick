"""Tests for ``aaiclick.internal_api.viewer``."""

from __future__ import annotations

import io

import pyarrow.parquet as pq
import pytest
from sqlmodel import select

from aaiclick.data.object.refs import native_ref
from aaiclick.data.object_context import create_object_from_value
from aaiclick.internal_api import errors, viewer
from aaiclick.orchestration.factories import create_job, create_task
from aaiclick.orchestration.models import Job, Task
from aaiclick.orchestration.orch_context import get_sql_session, task_scope
from aaiclick.snowflake import get_snowflake_id
from aaiclick.viewer.view_models import (
    MAX_LIMIT,
    DashboardIn,
    DashboardParam,
    ObjectExportRequest,
    ObjectQuery,
    ObjectQueryRequest,
    OrderBy,
    RunQueriesRequest,
)

pytestmark = pytest.mark.usefixtures("orch_ctx")

_SAMPLE_TASK = "aaiclick.orchestration.fixtures.sample_tasks.simple_task"


async def _seed_orders():
    return await create_object_from_value(
        {"id": [1, 2, 3], "name": ["a", "b", "c"], "amount": [10, 20, 30]}, name="orders", scope="global"
    )


# req: designs/viewer/kernel-contract, designs/viewer/raw-clickhouse-output
async def test_query_object_returns_json_compact_meta_and_data():
    await _seed_orders()
    res = await viewer.query_object(ObjectQueryRequest(object="orders", order_by=[OrderBy("id", "ASC")]))
    assert [(c.name, c.type) for c in res.meta] == [("id", "Int64"), ("name", "String"), ("amount", "Int64")]
    # 64-bit integers arrive quoted (output_format_json_quote_64bit_integers); the kernel parses by meta.type
    assert res.data == [["1", "a", "10"], ["2", "b", "20"], ["3", "c", "30"]]
    assert res.text is None


# req: designs/viewer/object-not-table, user_guide/dashboards/query-object
async def test_query_object_fields_where_order_limit_offset():
    await _seed_orders()
    res = await viewer.query_object(
        ObjectQueryRequest(
            object="orders",
            fields=["name"],
            where="amount >= 20",
            order_by=[OrderBy("amount", "DESC")],
            limit=1,
            offset=1,
        )
    )
    assert [c.name for c in res.meta] == ["name"]
    assert res.data == [["b"]]


# req: designs/viewer/raw-clickhouse-output, designs/viewer/internal-api-verbs
async def test_query_object_csv():
    await _seed_orders()
    res = await viewer.query_object(
        ObjectQueryRequest(object="orders", fields=["id"], order_by=[OrderBy("id", "ASC")], fmt="csv")
    )
    assert res.text is not None and res.text.splitlines() == ['"id"', "1", "2", "3"]
    assert res.meta == [] and res.data == []


# req: designs/viewer/scope-keys, designs/viewer/job-scope-resolution
async def test_query_object_job_scope_by_id_and_name():
    job = await create_job("viewer_job", _SAMPLE_TASK)
    async with task_scope(task_id=get_snowflake_id(), job_id=job.id, run_id=get_snowflake_id()):
        await create_object_from_value([5, 6], name="result", scope="job")

    by_id = await viewer.query_object(ObjectQueryRequest(scope=f"job:{job.id}", object="result"))
    # A where routes through the parse-tree scope check, which must accept the job's own table.
    by_name = await viewer.query_object(ObjectQueryRequest(scope="job:viewer_job", object="result", where="1 = 1"))
    assert by_id.data == by_name.data == [["5"], ["6"]]


# req: designs/viewer/job-scope-resolution, user_guide/dashboards/job-scope-follows-latest
async def test_query_object_job_name_follows_the_latest_run():
    for values in ([1], [2]):
        job = await create_job("rerun_job", _SAMPLE_TASK)
        async with task_scope(task_id=get_snowflake_id(), job_id=job.id, run_id=get_snowflake_id()):
            await create_object_from_value(values, name="result", scope="job")

    latest = await viewer.query_object(ObjectQueryRequest(scope="job:rerun_job", object="result"))
    assert latest.data == [["2"]]


# req: designs/viewer/where-guard, user_guide/dashboards/where-is-a-filter
@pytest.mark.parametrize(
    "request_kwargs",
    [
        pytest.param({"object": "orders", "where": "1 = 1; DROP TABLE x"}, id="separator"),
        pytest.param({"object": "orders", "where": "id IN (SELECT 1)"}, id="subquery"),
        pytest.param({"object": "orders", "where": "1) --"}, id="paren-breakout"),
        pytest.param({"object": "orders", "where": "name IN p_secrets OR 1"}, id="in-other-table"),
        pytest.param({"object": "orders", "where": "id IN url('http://x/y', CSV, 'a Int64')"}, id="in-table-function"),
        pytest.param({"object": "orders", "fields": ["nope"]}, id="unknown-field"),
        pytest.param({"object": "orders", "fields": ["aai_id"]}, id="aai_id-field"),
        pytest.param({"object": "orders", "order_by": [OrderBy("nope", "ASC")]}, id="unknown-order-col"),
        pytest.param({"object": "orders", "scope": "task:1"}, id="bad-scope"),
    ],
)
async def test_query_object_invalid(request_kwargs):
    await _seed_orders()
    with pytest.raises(errors.Invalid):
        await viewer.query_object(ObjectQueryRequest(**request_kwargs))


async def test_query_object_unknown_object_and_job():
    with pytest.raises(errors.NotFound):
        await viewer.query_object(ObjectQueryRequest(object="missing"))
    with pytest.raises(errors.NotFound):
        await viewer.query_object(ObjectQueryRequest(scope="job:no_such", object="x"))


# req: designs/viewer/kernel-contract, designs/viewer/internal-api-verbs, designs/viewer/dashboard-params, user_guide/dashboards/dashboard-file
async def test_dashboard_round_trip_and_run():
    await _seed_orders()
    dash = await viewer.save_dashboard(
        DashboardIn(
            name="sales",
            html="<h1>x</h1>",
            queries={
                "top": ObjectQuery(object="orders", fields=["name", "amount"], order_by=[OrderBy("amount", "DESC")])
            },
            params=[DashboardParam(name="min", options=["15"])],
        )
    )
    assert dash.queries["top"].fields == ["name", "amount"]
    assert (await viewer.get_dashboard("sales")).params == [DashboardParam(name="min", options=["15"])]
    assert [d.name for d in (await viewer.list_dashboards()).items] == ["sales"]
    assert (await viewer.get_dashboard("sales")).html == "<h1>x</h1>"

    results = await viewer.run_dashboard("sales")
    assert results.results == {"top": {"name": ["c", "b", "a"], "amount": ["30", "20", "10"]}}
    assert [c.name for c in results.meta["top"]] == ["name", "amount"]

    # What the SPA sends once it has substituted the dashboard's params.
    filtered = await viewer.run_queries(
        RunQueriesRequest(queries={"top": ObjectQuery(object="orders", fields=["name"], where="amount > '15'")})
    )
    assert sorted(filtered.results["top"]["name"]) == ["b", "c"]

    assert (await viewer.delete_dashboard("sales")).name == "sales"
    with pytest.raises(errors.NotFound):
        await viewer.get_dashboard("sales")


# req: designs/viewer/dashboard-params, designs/viewer/dashboard-storage
async def test_save_dashboard_validates_panels():
    with pytest.raises(errors.Invalid):
        await viewer.save_dashboard(DashboardIn(name="bad", html="<p/>", queries={}))
    with pytest.raises(errors.Invalid):
        await viewer.save_dashboard(
            DashboardIn(
                name="bad",
                html="<p/>",
                queries={"p": ObjectQuery(object="orders")},
                params=[DashboardParam(name="x", options_sql="SELECT 1")],
            )
        )
    with pytest.raises(errors.Invalid):
        await viewer.save_dashboard(
            DashboardIn(name="bad", html="<p/>", queries={"p": ObjectQuery(object="orders", where="x IN (SELECT 1)")})
        )


async def _job_with_task_value() -> tuple[Job, Task]:
    job = await create_job("value_job", create_task(_SAMPLE_TASK, {"n": 1}, name="t"))
    async with get_sql_session() as session:
        task = (await session.execute(select(Task).where(Task.job_id == job.id))).scalar_one()
        task.result = native_ref({"kept": 2, "id": 2**60})
        session.add(task)
        await session.commit()
    return job, task


# req: designs/viewer/task-value-query
async def test_query_object_task_value():
    job, task = await _job_with_task_value()
    res = await viewer.query_object(ObjectQueryRequest(scope=f"job:{job.id}", object=f"{task.id}"))
    # The value travels as JSON text: a bare 64-bit int would be rounded by the browser.
    assert [(c.name, c.type) for c in res.meta] == [("value", "String")]
    assert res.data == [['{"kept": 2, "id": 1152921504606846976}']]
    as_csv = await viewer.query_object(ObjectQueryRequest(scope=f"job:{job.id}", object=f"{task.id}.n", fmt="csv"))
    assert as_csv.text == "value\r\n1\r\n"


# req: designs/viewer/task-value-query
@pytest.mark.parametrize(
    "extra",
    [
        pytest.param({"where": "1"}, id="where"),
        pytest.param({"fields": ["value"]}, id="fields"),
        pytest.param({"order_by": [OrderBy("value", "ASC")]}, id="order_by"),
    ],
)
async def test_query_object_task_value_rejects_constraints(extra):
    job, task = await _job_with_task_value()
    with pytest.raises(errors.Invalid):
        await viewer.query_object(ObjectQueryRequest(scope=f"job:{job.id}", object=f"{task.id}", **extra))


# req: designs/viewer/task-value-query
async def test_query_object_address_outside_job_scope_is_not_found():
    _, task = await _job_with_task_value()
    with pytest.raises(errors.NotFound):
        await viewer.query_object(ObjectQueryRequest(object=f"{task.id}"))


_PAGE = '<p class="x">it\'s "quoted", naïve — 日本</p>\n\n<b>tail</b>\r\n'


async def _seed_page():
    await create_object_from_value({"html": [_PAGE]}, name="report_html", scope="global")


# req: user_guide/interfaces/cli/export-raw, designs/export/raw-read
async def test_export_raw_returns_the_cell_byte_for_byte():
    await _seed_page()
    assert await viewer.export_object_bytes(ObjectExportRequest(object="report_html")) == _PAGE.encode("utf-8")


# req: user_guide/interfaces/cli/export-raw
@pytest.mark.parametrize(
    "request_kwargs, message",
    [
        pytest.param({"object": "orders", "fields": ["name"]}, "exactly one row, got more", id="three-rows"),
        pytest.param(
            {"object": "orders", "fields": ["name"], "where": "id = 9"}, "exactly one row, got none", id="no-rows"
        ),
        pytest.param({"object": "orders", "fields": ["id"], "where": "id = 1"}, "got Int64", id="not-a-string"),
        pytest.param(
            {"object": "orders", "where": "id = 1"}, "got 3 columns; for a table pass --format", id="three-columns"
        ),
        pytest.param({"object": "orders", "format": "CSV; DROP TABLE x"}, "Invalid format name", id="format-name"),
    ],
)
async def test_export_invalid(request_kwargs, message):
    await _seed_orders()
    with pytest.raises(errors.Invalid, match=message):
        await viewer.export_object_bytes(ObjectExportRequest(**request_kwargs))


# req: user_guide/interfaces/cli/export-object, designs/export/scoped-select
@pytest.mark.parametrize(
    "fmt, row_count",
    [
        pytest.param("CSVWithNames", lambda raw: len(raw.splitlines()) - 1, id="csv"),
        pytest.param("Parquet", lambda raw: pq.read_table(io.BytesIO(raw)).num_rows, id="parquet"),
    ],
)
async def test_export_returns_every_row_past_the_page_limit(fmt, row_count):
    await create_object_from_value(list(range(MAX_LIMIT + 500)), name="many", scope="global")
    raw = await viewer.export_object_bytes(ObjectExportRequest(object="many", format=fmt))
    assert row_count(raw) == MAX_LIMIT + 500


# req: user_guide/interfaces/cli/export-object
async def test_export_job_scope_resolves_like_query():
    for values in (["old"], ["new"]):
        job = await create_job("export_job", _SAMPLE_TASK)
        async with task_scope(task_id=get_snowflake_id(), job_id=job.id, run_id=get_snowflake_id()):
            await create_object_from_value(values, name="result", scope="job")

    by_name = await viewer.export_object_bytes(ObjectExportRequest(scope="job:export_job", object="result"))
    by_id = await viewer.export_object_bytes(ObjectExportRequest(scope=f"job:{job.id}", object="result"))
    assert by_name == by_id == b"new"


# req: user_guide/interfaces/cli/export-raw, designs/export/task-value
async def test_export_task_value_is_its_json_text_in_any_format():
    job, task = await _job_with_task_value()
    for fmt in ("raw", "JSON"):
        request = ObjectExportRequest(scope=f"job:{job.id}", object=f"{task.id}", format=fmt)
        assert await viewer.export_object_bytes(request) == b'{"kept": 2, "id": 1152921504606846976}'
