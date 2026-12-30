"""Object → view_models adapters.

Lives next to ``Object`` (rather than in ``aaiclick/data/view_models.py``)
so the view_models module stays free of any dependency on the runtime
``Object`` class.
"""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from ..scope import name_from_table, scope_of
from ..view_models import ObjectDetail
from .object import Object


def object_to_detail(
    obj: Object,
    *,
    job_id: UUID | None = None,
    job_name: str | None = None,
    row_count: int | None = None,
    size_bytes: int | None = None,
    created_at: datetime | None = None,
    lineage_summary: str | None = None,
) -> ObjectDetail:
    """Adapt an :class:`Object` to a detail-form view.

    ``row_count`` and ``size_bytes`` come from ``system.tables``,
    ``created_at`` from ``table_registry``; all three are supplied by the
    caller (``internal_api``) because ``Object`` itself does not carry them.
    """
    return ObjectDetail(
        name=name_from_table(obj.table),
        table=obj.table,
        scope=scope_of(obj.table),
        persistent=obj.persistent,
        job_id=job_id,
        job_name=job_name,
        row_count=row_count,
        size_bytes=size_bytes,
        created_at=created_at,
        table_schema=obj.schema,
        lineage_summary=lineage_summary,
    )
