"""PostgreSQL-specific SQL operations: writable CTEs, FOR UPDATE SKIP LOCKED.

See docs/architecture/orchestration/orchestration.md — "Task Claiming".
"""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import Select

from ..models import WORKER_TIMEOUT, Task
from ..runner_config import ENTRY_TYPES
from .db_handler import DbHandler
from .sql_loader import load_sql

# Eager on purpose: a wheel that fails to package sql/*.sql breaks every
# import loudly, instead of only distributed claiming at runtime.
CLAIM_NEXT_TASK_SQL = load_sql("claim_next_task.sql")


class PgDbHandler(DbHandler):
    """PostgreSQL: writable CTEs, FOR UPDATE SKIP LOCKED."""

    @staticmethod
    async def claim_next_task(
        session: AsyncSession,
        execution_worker_id: UUID,
        now: datetime,
        exclude_job_ids: list[UUID],
        allow_host_tasks: bool,
    ) -> Task | None:
        # ORM-load: Task(**row) would register the task in the worker's registry.
        result = await session.execute(
            select(Task).from_statement(text(CLAIM_NEXT_TASK_SQL)),
            {
                "execution_worker_id": execution_worker_id,
                "now": now,
                "claim_expires_at": now + WORKER_TIMEOUT,
                # The Python worker executes every entry type and dispatches
                # image-based tasks itself, so its capability set is total.
                "entry_types": list(ENTRY_TYPES),
                "allow_image_tasks": True,
                "allow_host_tasks": allow_host_tasks,
                "exclude_job_ids": exclude_job_ids,
            },
        )

        return result.scalars().first()

    @staticmethod
    def lock_query(query: Select) -> Select:
        return query.with_for_update()
