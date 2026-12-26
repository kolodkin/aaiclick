"""Internal API for the viewer: object-scoped queries and dashboards.

Every function runs inside ``orch_context()``. Queries never see
a table name: ``open_scoped`` resolves ``(scope, object)`` and the Object API
builds the SELECT (see docs/architecture/viewer.md).
``export_object_bytes`` is described in docs/architecture/viewer.md.
"""

from __future__ import annotations

import asyncio
import csv
import io
import json
from typing import NamedTuple

from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from aaiclick.data.formats import validate_format_name
from aaiclick.data.models import AAI_ID_COLUMN
from aaiclick.data.object import Object
from aaiclick.data.object_context.ch_client import (
    CSV_WITH_NAMES,
    DEFAULT_MAX_EXECUTION_TIME,
    JSON_COMPACT,
    JSON_COMPACT_SETTINGS,
    query_bytes,
)
from aaiclick.data.sql_utils import quote_identifier, validate_where_expression
from aaiclick.data.view_models import ColumnSchema
from aaiclick.datetime_utils import utc_now
from aaiclick.oplog.query_sandbox import READONLY_SETTINGS, SandboxError, validate_scope
from aaiclick.orchestration.sql_context import get_sql_session
from aaiclick.snowflake import get_snowflake_id
from aaiclick.view_models import Deleted, Page
from aaiclick.viewer.models import DashboardRow
from aaiclick.viewer.scope import parse_scope
from aaiclick.viewer.view_models import (
    FMT_CSV,
    FORMAT_RAW,
    MAX_LIMIT,
    Dashboard,
    DashboardIn,
    DashboardParam,
    DashboardResults,
    DashboardSummary,
    ObjectExportRequest,
    ObjectQuery,
    ObjectQueryRequest,
    ObjectQueryResult,
    OrderBy,
    RunQueriesRequest,
)

from . import jobs as jobs_api
from . import objects as objects_api
from .errors import Invalid, NotFound
from .task_values import is_address, read_task_value

_VALUE_COLUMN = "value"
# An export reads a whole object, so it gets longer than a page's 30 s; kept under
# clickhouse-connect's 300 s read timeout so the server's own error arrives first.
EXPORT_MAX_EXECUTION_TIME = 240
_RAW_HINT = "; for a table pass --format (e.g. CSVWithNames) or -o with a known extension"


def _scope_job(key: str) -> str | None:
    """The job reference inside a scope key (``None`` for persistent); ``Invalid`` for a bad key."""
    try:
        return parse_scope(key).job
    except ValueError as exc:
        raise Invalid(str(exc)) from exc


def _check_where(where: str | None, prefix: str = "") -> None:
    if where is not None and (err := validate_where_expression(where)):
        raise Invalid(prefix + err)


def _projection(obj: Object, fields: list[str] | None) -> str:
    columns = [c for c in obj.schema.columns if c != AAI_ID_COLUMN]
    if fields is None:
        chosen = columns
    else:
        unknown = [f for f in fields if f not in columns]
        if unknown:
            raise Invalid(f"unknown fields: {', '.join(unknown)}")
        chosen = list(fields)
    if not chosen:
        raise Invalid("fields must name at least one column")
    return ", ".join(quote_identifier(c) for c in chosen)


def _order_clause(obj: Object, order_by: list[OrderBy]) -> str | None:
    if not order_by:
        return None
    parts = []
    for item in order_by:
        entry = OrderBy._make(item)
        if entry.name not in obj.schema.columns or entry.name == AAI_ID_COLUMN:
            raise Invalid(f"unknown order_by column: {entry.name}")
        parts.append(f"{quote_identifier(entry.name)} {entry.dir}")
    return ", ".join(parts)


async def _task_value_text(request: ObjectQueryRequest | ObjectExportRequest) -> str:
    """One task input or result as JSON text."""
    if request.where is not None or request.fields is not None or request.order_by:
        raise Invalid("a task value takes no where, fields or order_by")
    job_ref = _scope_job(request.scope)
    if job_ref is None:
        raise NotFound(f"Object not found: {request.object}")
    job = await jobs_api.resolve_job(job_ref)
    # JSON text, not a nested value: the browser would round a bare 64-bit int
    # (task and group ids inside refs), and the kernel parses JSON text cells.
    return json.dumps(await read_task_value(job.id, request.object), ensure_ascii=False)


async def _task_value_bytes(request: ObjectQueryRequest) -> bytes:
    """One task input or result as a one-row, one-column page."""
    text = await _task_value_text(request)
    if request.fmt == FMT_CSV:
        out = io.StringIO()
        csv.writer(out).writerows([[_VALUE_COLUMN], [text]])
        return out.getvalue().encode("utf-8")
    return json.dumps({"meta": [{"name": _VALUE_COLUMN, "type": "String"}], "data": [[text]], "rows": 1}).encode(
        "utf-8"
    )


class _ScopedSelect(NamedTuple):
    obj: Object
    sql: str


async def _scoped_select(
    request: ObjectQueryRequest | ObjectExportRequest, limit: int | None = None, offset: int | None = None
) -> _ScopedSelect:
    """The object a request names and the guarded SELECT over it."""
    _check_where(request.where)
    obj = await objects_api.open_scoped(request.object, _scope_job(request.scope))
    view = obj.view(where=request.where, order_by=_order_clause(obj, request.order_by), limit=limit, offset=offset)
    sql = view.select_sql(columns=_projection(obj, request.fields))
    if request.where is not None:
        # ``x IN other_table`` reads a table with no keyword the regex sees;
        # the parse tree shows every table the query touches.
        try:
            await validate_scope(sql, {obj.table})
        except SandboxError as exc:
            raise Invalid(str(exc)) from exc
    return _ScopedSelect(obj, sql)


async def query_object_bytes(request: ObjectQueryRequest) -> bytes:
    """One page of an object as ClickHouse sent it — ``JSONCompact`` or
    ``CSVWithNames``. The REST route returns these bytes verbatim, so the SPA's
    kernel reads ``{meta, data}`` with no parse or re-serialise in between.

    A task-value address (``task_values.is_address``) runs no SQL: the stored
    JSON comes back in the same shape, as one ``value`` cell."""
    if is_address(request.object):
        return await _task_value_bytes(request)
    sql = (await _scoped_select(request, limit=request.limit, offset=request.offset)).sql
    limits = {"max_execution_time": DEFAULT_MAX_EXECUTION_TIME, **READONLY_SETTINGS}
    if request.fmt == FMT_CSV:
        return await query_bytes(sql, CSV_WITH_NAMES, limits)
    return await query_bytes(sql, JSON_COMPACT, {**JSON_COMPACT_SETTINGS, **limits})


async def export_object_bytes(request: ObjectExportRequest) -> bytes:
    """Every row of an object as ClickHouse sent it in ``request.format``.

    ``"raw"`` is the one String cell of a one-column, one-row result, byte for
    byte. A task-value address is its stored JSON text, whatever the format."""
    if is_address(request.object):
        return (await _task_value_text(request)).encode("utf-8")
    try:
        validate_format_name(request.format)
    except ValueError as exc:
        raise Invalid(str(exc)) from exc
    select = await _scoped_select(request)
    limits = {"max_execution_time": EXPORT_MAX_EXECUTION_TIME, **READONLY_SETTINGS}
    if request.format != FORMAT_RAW:
        # shortcut: the whole result is held in memory, add a streaming ChClient read when exports outgrow RAM.
        return await query_bytes(select.sql, request.format, limits)
    columns = request.fields or [c for c in select.obj.schema.columns if c != AAI_ID_COLUMN]
    if len(columns) != 1:
        raise Invalid(f"raw export needs exactly one String column, got {len(columns)} columns{_RAW_HINT}")
    if (ch_type := select.obj.schema.columns[columns[0]].ch_type()) != "String":
        raise Invalid(f"raw export needs exactly one String column, got {ch_type}{_RAW_HINT}")
    # One read carries the row count ahead of the cell, so the check and the bytes cannot disagree.
    cell = f"concat(toString(count()), '\\n', any({quote_identifier(columns[0])}))"
    count, _, body = (await query_bytes(f"SELECT {cell} FROM ({select.sql} LIMIT 2)", "RawBLOB", limits)).partition(
        b"\n"
    )
    if count != b"1":
        raise Invalid(f"raw export needs exactly one row, got {'none' if count == b'0' else 'more'}{_RAW_HINT}")
    return body


async def query_object(request: ObjectQueryRequest) -> ObjectQueryResult:
    """The same page typed for MCP and the CLI: ``meta`` + ``data`` for
    ``fmt="json"``, ``text`` for ``fmt="csv"``."""
    raw = await query_object_bytes(request)
    if request.fmt == FMT_CSV:
        return ObjectQueryResult(text=raw.decode("utf-8"))
    doc = json.loads(raw)
    return ObjectQueryResult(
        meta=[ColumnSchema(name=str(m["name"]), type=str(m["type"])) for m in doc["meta"]], data=doc["data"]
    )


def _row_to_dashboard(row: DashboardRow) -> Dashboard:
    queries = {panel: ObjectQuery.model_validate(q) for panel, q in json.loads(row.queries).items()}
    return Dashboard(
        name=row.name,
        scope=row.scope,
        html=row.html,
        queries=queries,
        params=[DashboardParam.model_validate(p) for p in json.loads(row.params)],
        updated_at=row.updated_at,
    )


def _validate_dashboard(dashboard: DashboardIn) -> None:
    if not dashboard.name.strip():
        raise Invalid("name required")
    if not dashboard.html.strip():
        raise Invalid("html required")
    if not dashboard.queries:
        raise Invalid("at least one panel query required")
    _scope_job(dashboard.scope)
    for panel, query in dashboard.queries.items():
        _check_where(query.where, f"{panel}: ")
    for param in dashboard.params:
        if param.options_sql is not None:
            raise Invalid(f"param {param.name}: options_sql is not supported")


async def list_dashboards() -> Page[DashboardSummary]:
    stmt = select(DashboardRow).order_by(col(DashboardRow.name))
    async with get_sql_session() as session:
        rows = (await session.execute(stmt)).scalars().all()
    return Page[DashboardSummary](
        items=[DashboardSummary(name=r.name, scope=r.scope, updated_at=r.updated_at) for r in rows], total=len(rows)
    )


async def _find_dashboard(session: AsyncSession, name: str) -> DashboardRow | None:
    return (await session.execute(select(DashboardRow).where(DashboardRow.name == name))).scalar_one_or_none()


async def _dashboard_row(session: AsyncSession, name: str) -> DashboardRow:
    row = await _find_dashboard(session, name)
    if row is None:
        raise NotFound(f"Dashboard not found: {name}")
    return row


async def get_dashboard(name: str) -> Dashboard:
    async with get_sql_session() as session:
        return _row_to_dashboard(await _dashboard_row(session, name))


async def save_dashboard(dashboard: DashboardIn) -> Dashboard:
    """Upsert a dashboard by ``name``."""
    _validate_dashboard(dashboard)
    async with get_sql_session() as session:
        row = await _find_dashboard(session, dashboard.name)
        if row is None:
            row = DashboardRow(
                id=get_snowflake_id(),
                name=dashboard.name,
                scope="",
                html="",
                queries="{}",
            )
            session.add(row)
        row.scope = dashboard.scope
        row.html = dashboard.html
        row.queries = json.dumps({panel: q.model_dump(mode="json") for panel, q in dashboard.queries.items()})
        row.params = json.dumps([p.model_dump(exclude_none=True) for p in dashboard.params])
        row.updated_at = utc_now()
        await session.commit()
        await session.refresh(row)
        return _row_to_dashboard(row)


async def delete_dashboard(name: str) -> Deleted:
    async with get_sql_session() as session:
        row = await _dashboard_row(session, name)
        await session.delete(row)
        await session.commit()
    return Deleted(name=name)


async def _run_panels(scope: str, queries: dict[str, ObjectQuery]) -> DashboardResults:
    panels = list(queries)
    requests = [ObjectQueryRequest(**{**queries[p].model_dump(), "scope": scope, "limit": MAX_LIMIT}) for p in panels]
    pages = dict(zip(panels, await asyncio.gather(*(query_object(r) for r in requests)), strict=True))
    results = {
        panel: {c.name: [row[i] for row in page.data] for i, c in enumerate(page.meta)} for panel, page in pages.items()
    }
    return DashboardResults(results=results, meta={panel: page.meta for panel, page in pages.items()})


async def run_queries(request: RunQueriesRequest) -> DashboardResults:
    """Run every panel under ``request.scope``; column-oriented results."""
    return await _run_panels(request.scope, request.queries)


async def run_dashboard(name: str) -> DashboardResults:
    """Run a dashboard's panels as stored. ``{param}`` placeholders are
    substituted by the SPA, which runs the result through ``run_queries``."""
    dashboard = await get_dashboard(name)
    return await _run_panels(dashboard.scope, dashboard.queries)
