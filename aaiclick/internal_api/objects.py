"""Internal API for persistent data-object commands.

See docs/architecture/viewer.md — "Scope Model".

Each function runs inside an active ``orch_context()`` and reads
the ClickHouse client via the contextvar getter. Registry-backed paths
(``get_object`` -> ``open_object``) additionally need the SQL session that
only orch provides. Returns pydantic view models.

``list_objects`` covers the ``global`` tier (``p_*`` tables), one job's
``j_<id>_*`` tables (``ObjectFilter.job``), or both tiers (``scope="all"``). The other operations
target the ``global`` tier only.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import and_, case, func, or_
from sqlmodel import col, select

from aaiclick.data.object import Object
from aaiclick.data.object.adapters import object_to_detail
from aaiclick.data.object_context import (
    InvalidObjectNameError,
    ObjectNotFoundError,
    delete_persistent_object,
    delete_persistent_objects,
    get_ch_client,
    open_object,
)
from aaiclick.data.scope import GLOBAL_PREFIX, JOB_PREFIX, SCOPE_GLOBAL, SCOPE_JOB, scope_of
from aaiclick.data.view_models import (
    OBJECT_KIND_ALL,
    OBJECT_KIND_OBJECT,
    ObjectDetail,
    ObjectView,
)
from aaiclick.orchestration.lifecycle.db_lifecycle import TableRegistry
from aaiclick.orchestration.models import Job
from aaiclick.orchestration.orch_context import get_sql_session
from aaiclick.view_models import (
    SCOPE_ALL,
    Deleted,
    ObjectFilter,
    Page,
    PurgeObjectsRequest,
    PurgeObjectsResult,
    RefId,
)

from . import jobs as jobs_api
from .errors import Invalid, NotFound
from .task_values import list_task_values


async def _fetch_table_metadata(tables: list[str]) -> dict[str, dict[str, Any]]:
    """Look up per-table row count and size in one ``system.tables`` query.

    Returned dict is keyed by table name; each value is a kwargs dict ready to
    spread into ``ObjectView`` / ``object_to_detail`` (``row_count``,
    ``size_bytes``). ``created_at`` comes from ``table_registry`` instead:
    ``system.tables`` reports epoch 0 for Memory tables.
    """
    if not tables:
        return {}
    names_lit = ", ".join(f"'{t}'" for t in tables)
    ch = get_ch_client()
    result = await ch.query(
        "SELECT name, total_rows, total_bytes "
        "FROM system.tables "
        f"WHERE database = currentDatabase() AND name IN ({names_lit})"
    )
    return {row[0]: {"row_count": row[1], "size_bytes": row[2]} for row in result.result_rows}


async def list_objects(filter: ObjectFilter | None = None) -> Page[ObjectView]:
    """Return a page of persistent objects ordered by name.

    ``filter.job`` (id, or name → latest run) lists that job's ``j_<id>_*``
    tables; ``scope="all"`` lists the ``p_*`` tables plus every job's;
    otherwise ``scope=None`` / ``"global"`` lists the ``p_*`` tables. Any
    other scope raises ``Invalid``. Job-scoped items carry ``job_id`` /
    ``job_name``. Prefix filter, order and limit run in SQL.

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
    table_col = col(TableRegistry.table_name)
    job_id_col = col(TableRegistry.job_id)
    is_global = table_col.startswith(GLOBAL_PREFIX, autoescape=True)
    is_job = and_(table_col.startswith(JOB_PREFIX, autoescape=True), job_id_col.is_not(None))
    if filter.job is not None:
        job = await jobs_api.resolve_job(filter.job)
        clause = and_(is_job, job_id_col == job.id)
    elif filter.scope == SCOPE_JOB:
        raise Invalid("scope='job' requires job (id or name)")
    elif filter.scope == SCOPE_ALL:
        clause = or_(is_global, is_job)
    elif filter.scope in (None, SCOPE_GLOBAL):
        clause = is_global
    else:
        raise Invalid(f"scope={filter.scope!r} not supported (global, job or all)")

    # The object name, as name_from_table derives it: strip "p_" or "j_<job_id>_".
    name_col = case(
        (
            table_col.startswith(JOB_PREFIX, autoescape=True),
            # The id in a table name is always 32 hex characters.
            func.substr(table_col, len(JOB_PREFIX) + 32 + 2),
        ),
        else_=func.substr(table_col, len(GLOBAL_PREFIX) + 1),
    )
    if filter.prefix:
        clause = and_(clause, name_col.startswith(filter.prefix, autoescape=True))

    total, paged = 0, []
    # "value" / "ref" list task rows only: no registry query to run.
    if filter.kind in (OBJECT_KIND_OBJECT, OBJECT_KIND_ALL):
        async with get_sql_session() as session:
            total = (await session.execute(select(func.count()).select_from(TableRegistry).where(clause))).scalar_one()
            result = await session.execute(
                select(name_col, table_col, job_id_col, Job.name, TableRegistry.created_at)
                .outerjoin(Job, col(Job.id) == job_id_col)
                .where(clause)
                .order_by(name_col, table_col)
                .limit(filter.limit)
            )
        paged = [(row[0], row[1], row[2], row[3], row[4]) for row in result.all()]

    metadata = await _fetch_table_metadata([table for _, table, _, _, _ in paged])

    items = []
    for name, table, job_id, job_name, created_at in paged:
        scope = scope_of(table)
        # A p_* table created inside a job still has a job_id; only j_* belong to one.
        owned = scope == SCOPE_JOB
        items.append(
            ObjectView(
                name=name,
                table=table,
                scope=scope,
                persistent=True,
                job_id=job_id if owned else None,
                job_name=job_name if owned else None,
                created_at=created_at,
                **metadata.get(table, {}),
            )
        )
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

    metadata = await _fetch_table_metadata([obj.table])
    async with get_sql_session() as session:
        created_at = await session.scalar(select(TableRegistry.created_at).where(TableRegistry.table_name == obj.table))
    return object_to_detail(
        obj,
        job_id=owner.id if owner else None,
        job_name=owner.name if owner else None,
        created_at=created_at,
        **metadata.get(obj.table, {}),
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


async def purge_objects(request: PurgeObjectsRequest) -> PurgeObjectsResult:
    """Drop global-scope persistent objects filtered by creation time.

    Raises ``Invalid`` if neither ``after`` nor ``before`` is set — the
    producer refuses to purge everything unfiltered.
    """
    try:
        deleted = await delete_persistent_objects(
            after=request.after,
            before=request.before,
        )
    except ValueError as exc:
        raise Invalid(str(exc)) from exc
    return PurgeObjectsResult(deleted=deleted)
