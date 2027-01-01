"""Internal API for persistent data-object commands.

See docs/architecture/viewer.md — "Scope Model".

Each function runs inside an active ``orch_context()`` and reads
the ClickHouse client and the SQL session via the contextvar getters.
Returns pydantic view models.

``list_objects`` covers the ``global`` tier (``p_*`` tables), one job's
``j_<id>_*`` tables (``ObjectFilter.job``), or both tiers (``scope="all"``). The other operations
target the ``global`` tier only.
"""

from __future__ import annotations

from typing import NamedTuple
from uuid import UUID

from sqlmodel import col, select

from aaiclick.backend import has_clickhouse
from aaiclick.data.object import Object
from aaiclick.data.object.adapters import object_to_detail
from aaiclick.data.object_context import (
    InvalidObjectNameError,
    ObjectNotFoundError,
    delete_persistent_object,
    get_ch_client,
    open_object,
)
from aaiclick.data.scope import (
    GLOBAL_PREFIX,
    JOB_ID_LEN,
    JOB_PREFIX,
    JOB_SCOPED_RE,
    SCOPE_GLOBAL,
    SCOPE_JOB,
    job_id_of,
    job_table_prefix,
    scope_of,
)
from aaiclick.data.sql_utils import quote_sql_literal
from aaiclick.data.view_models import (
    OBJECT_KIND_ALL,
    OBJECT_KIND_OBJECT,
    ObjectDetail,
    ObjectView,
)
from aaiclick.orchestration.models import Job
from aaiclick.orchestration.orch_context import get_sql_session
from aaiclick.view_models import (
    SCOPE_ALL,
    Deleted,
    ObjectFilter,
    Page,
    RefId,
)

from . import jobs as jobs_api
from .errors import Invalid, NotFound
from .task_values import list_task_values

_IS_JOB_TABLE = f"match(name, '{JOB_SCOPED_RE.pattern}')"


class _TablePage(NamedTuple):
    items: list[ObjectView]
    total: int


async def _list_tables(where: str, prefix: str | None, limit: int) -> _TablePage:
    """The first ``limit`` persistent tables matching ``where``, by object name, and how many match."""
    if prefix:
        where = f"({where}) AND startsWith(object_name, {quote_sql_literal(prefix)})"
    # ``object_name`` is what name_from_table derives: "p_" or "j_<job_id>_" stripped.
    result = await get_ch_client().query(
        f"SELECT if({_IS_JOB_TABLE}, substring(name, {len(JOB_PREFIX) + JOB_ID_LEN + 2}),"
        f" substring(name, {len(GLOBAL_PREFIX) + 1})) AS object_name,"
        " name, total_rows, total_bytes, count() OVER () "
        "FROM system.tables "
        f"WHERE database = currentDatabase() AND {where} "
        f"ORDER BY object_name, name LIMIT {limit}"
    )
    rows = result.result_rows
    job_ids = {job_id for _, table, *_ in rows if (job_id := job_id_of(table)) is not None}
    job_names: dict[UUID, str] = {}
    if job_ids:
        async with get_sql_session() as session:
            result = await session.execute(select(Job.id, Job.name).where(col(Job.id).in_(job_ids)))
            job_names = {row[0]: row[1] for row in result.all()}
    items = []
    for name, table, row_count, size_bytes, _ in rows:
        job_id = job_id_of(table)
        items.append(
            ObjectView(
                name=name,
                table=table,
                scope=scope_of(table),
                persistent=True,
                job_id=job_id,
                job_name=job_names.get(job_id) if job_id else None,
                row_count=row_count,
                size_bytes=size_bytes,
            )
        )
    return _TablePage(items, rows[0][-1] if rows else 0)


async def list_objects(filter: ObjectFilter | None = None) -> Page[ObjectView]:
    """Return a page of persistent objects ordered by name.

    ``filter.job`` (id, or name → latest run) lists that job's ``j_<id>_*``
    tables; ``scope="all"`` lists the ``p_*`` tables plus every job's;
    otherwise ``scope=None`` / ``"global"`` lists the ``p_*`` tables. Any
    other scope raises ``Invalid``. Job-scoped items carry ``job_id`` /
    ``job_name``. Prefix filter, order and limit run in ClickHouse.

    ``filter.kind`` other than ``"object"`` needs ``job`` and adds that job's
    task inputs and results (``task_values``) before its objects: ``"all"``
    lists both, ``"value"`` / ``"ref"`` only those task rows. ``prefix`` then
    matches a task row's label; ``total`` and ``limit`` span both parts, and a
    cut page drops task rows before objects.
    """
    filter = filter or ObjectFilter()
    if filter.kind != OBJECT_KIND_OBJECT and filter.job is None:
        raise Invalid("kind requires job (id or name)")
    job = None
    is_global = f"startsWith(name, '{GLOBAL_PREFIX}')"
    if filter.job is not None:
        job = await jobs_api.resolve_job(filter.job)
        where = f"startsWith(name, '{job_table_prefix(job.id)}')"
    elif filter.scope == SCOPE_JOB:
        raise Invalid("scope='job' requires job (id or name)")
    elif filter.scope == SCOPE_ALL:
        where = f"({is_global} OR {_IS_JOB_TABLE})"
    elif filter.scope in (None, SCOPE_GLOBAL):
        where = is_global
    else:
        raise Invalid(f"scope={filter.scope!r} not supported (global, job or all)")

    items: list[ObjectView] = []
    total = 0
    # "value" / "ref" list task rows only; without ClickHouse there are no objects.
    if filter.kind in (OBJECT_KIND_OBJECT, OBJECT_KIND_ALL) and has_clickhouse():
        items, total = await _list_tables(where, filter.prefix, filter.limit)
    if job is not None and filter.kind != OBJECT_KIND_OBJECT:
        task_rows = [
            row
            for row in await list_task_values(job)
            if filter.kind in (OBJECT_KIND_ALL, row.kind) and (row.label or "").startswith(filter.prefix or "")
        ]
        total += len(task_rows)
        # The objects keep their place on a cut page; task rows fill what is left.
        items = task_rows[: max(0, filter.limit - len(items))] + items
    return Page[ObjectView](items=items, total=total)


async def open_scoped(name: str, job: RefId | None = None) -> Object:
    """Open the persistent object ``name`` — of ``job`` (id or name) when given,
    else of the global tier. Raises ``NotFound`` for a missing object or job."""
    try:
        if job is None:
            return await open_object(name, scope=SCOPE_GLOBAL)
        resolved = await jobs_api.resolve_job(job)
        return await open_object(name, scope=SCOPE_JOB, job_id=resolved.id)
    except (ObjectNotFoundError, ValueError) as exc:
        raise NotFound(f"Object not found: {name}") from exc


async def get_object(name: str, job: RefId | None = None) -> ObjectDetail:
    """Return full object detail including its schema (see ``open_scoped``)."""
    owner = await jobs_api.resolve_job(job) if job is not None else None
    obj = await open_scoped(name, owner.id if owner else None)

    result = await get_ch_client().query(
        "SELECT total_rows, total_bytes FROM system.tables "
        f"WHERE database = currentDatabase() AND name = {quote_sql_literal(obj.table)}"
    )
    row_count, size_bytes = result.result_rows[0] if result.result_rows else (None, None)
    return object_to_detail(
        obj,
        job_id=owner.id if owner else None,
        job_name=owner.name if owner else None,
        row_count=row_count,
        size_bytes=size_bytes,
    )


async def delete_object(name: str) -> Deleted:
    """Drop a global-scope persistent object by name.

    Idempotent (``DROP TABLE IF EXISTS``). Raises ``Invalid`` for a malformed name.
    """
    try:
        await delete_persistent_object(name, scope=SCOPE_GLOBAL)
    except InvalidObjectNameError as exc:
        raise Invalid(str(exc)) from exc
    return Deleted(name=name)
