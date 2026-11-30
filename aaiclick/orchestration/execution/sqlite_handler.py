"""SQLite-specific SQL operations: sequential SELECT + UPDATE, no row locking.

See docs/designs/orchestration.md — "Task Claiming".
"""

from __future__ import annotations

from datetime import datetime
from typing import cast

from sqlalchemy import CursorResult, text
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
    """SQLite: sequential SELECT + UPDATE, no row locking."""

    @staticmethod
    async def claim_next_task(
        session: AsyncSession,
        execution_worker_id: int,
        now: datetime,
        exclude_job_ids: list[int],
        allow_host_tasks: bool,
    ) -> Task | None:
        # Step 1: find the next eligible task
        excluded, exclude_params = in_clause(exclude_job_ids, "xj")
        exclude_where = f"AND t.job_id NOT IN ({excluded})" if exclude_job_ids else ""
        host_where = "" if allow_host_tasks else "AND NOT (t.image_source IS NULL OR t.image_source = 'null')"
        find_result = await session.execute(
            text(f"""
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
            """),
            {
                "pending_status": TASK_PENDING,
                "completed_status": TASK_COMPLETED,
                "cancelled_job_status": JOB_CANCELLED,
                "failed_job_status": JOB_FAILED,
                "now": now,
                **exclude_params,
            },
        )
        row = find_result.fetchone()
        if row is None:
            return None

        task_id = row[0]

        # Step 2: claim the task, unless a cancel (or another worker) moved it
        # off PENDING since step 1's SELECT, which held no lock.
        claim = await session.execute(
            text(
                "UPDATE tasks "
                "SET status = :running_status, execution_worker_id = :execution_worker_id, started_at = :now, "
                "claim_expires_at = :claim_expires_at WHERE id = :task_id AND status = :pending_status"
            ),
            {
                "running_status": TASK_RUNNING,
                "pending_status": TASK_PENDING,
                "execution_worker_id": execution_worker_id,
                "now": now,
                "claim_expires_at": now + WORKER_TIMEOUT,
                "task_id": task_id,
            },
        )
        if cast(CursorResult, claim).rowcount == 0:
            return None

        # Step 3: update job status if first claim
        await session.execute(
            text(
                "UPDATE jobs "
                "SET started_at = COALESCE(started_at, :now), "
                "    status = CASE WHEN started_at IS NULL THEN :running_status ELSE status END "
                "WHERE id = (SELECT job_id FROM tasks WHERE id = :task_id)"
            ),
            {
                "now": now,
                "running_status": JOB_RUNNING,
                "task_id": task_id,
            },
        )

        # Step 4: fetch the claimed task
        task_result = await session.execute(select(Task).where(Task.id == task_id))
        return task_result.scalar_one()

    @staticmethod
    def lock_query(query: Select) -> Select:
        return query
