"""SQLite-specific SQL operations: no row locking; the claim is one UPDATE ... RETURNING.

See docs/architecture/orchestration/orchestration.md — "Task Claiming".
"""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import Select
from sqlmodel import select

from ..models import (
    JOB_CANCELLED,
    JOB_FAILED,
    JOB_RUNNING,
    TASK_COMPLETED,
    TASK_PENDING,
    TASK_RUNNING,
    WORKER_TIMEOUT,
    Task,
)
from ..sql_utils import in_clause
from .db_handler import DEPENDENCY_WHERE, DbHandler


class SqliteDbHandler(DbHandler):
    """SQLite: one claim statement under the database write lock."""

    @staticmethod
    async def claim_next_task(
        session: AsyncSession,
        execution_worker_id: UUID,
        now: datetime,
        exclude_job_ids: list[UUID],
        allow_host_tasks: bool,
    ) -> Task | None:
        excluded, exclude_params = in_clause(exclude_job_ids, "xj")
        exclude_where = f"AND t.job_id NOT IN ({excluded})" if exclude_job_ids else ""
        host_where = "" if allow_host_tasks else "AND NOT (t.image_source IS NULL OR t.image_source = 'null')"
        # One statement, so a cancel or clear can't land between picking the task
        # and claiming it. ORM-load: Task(**row) would register it in the worker's registry.
        claimed = await session.execute(
            select(Task).from_statement(
                text(f"""
                    UPDATE tasks SET status = :running_status, execution_worker_id = :execution_worker_id,
                        started_at = :now, claim_expires_at = :claim_expires_at
                    WHERE id = (
                        SELECT t.id FROM tasks t
                        JOIN jobs j ON t.job_id = j.id
                        WHERE t.status = :pending_status
                        AND (t.retry_after IS NULL OR t.retry_after <= :now)
                        AND j.status NOT IN (:cancelled_job_status, :failed_job_status)
                        {exclude_where}
                        {host_where}
                        {DEPENDENCY_WHERE}
                        ORDER BY j.started_at ASC NULLS LAST, t.id ASC
                        LIMIT 1
                    )
                    RETURNING *
                """)
            ),
            {
                "running_status": TASK_RUNNING,
                "pending_status": TASK_PENDING,
                "completed_status": TASK_COMPLETED,
                "cancelled_job_status": JOB_CANCELLED,
                "failed_job_status": JOB_FAILED,
                "execution_worker_id": execution_worker_id,
                "now": now,
                "claim_expires_at": now + WORKER_TIMEOUT,
                **exclude_params,
            },
        )
        task = claimed.scalars().first()
        if task is None:
            return None

        # First claim moves the job to RUNNING; the claim holds the write lock, so nothing interleaves.
        await session.execute(
            text(
                "UPDATE jobs "
                "SET started_at = COALESCE(started_at, :now), "
                "    status = CASE WHEN started_at IS NULL THEN :running_status ELSE status END "
                "WHERE id = :job_id"
            ),
            {"now": now, "running_status": JOB_RUNNING, "job_id": task.job_id},
        )
        return task

    @staticmethod
    def lock_query(query: Select) -> Select:
        return query
