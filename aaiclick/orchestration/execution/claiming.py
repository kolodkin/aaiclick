"""Atomic task claiming and cancellation for distributed workers.

See docs/architecture/data_model.md — "Status Enums"; docs/architecture/orchestration/orchestration.md — "Task Claiming".
"""

from collections.abc import Collection
from datetime import datetime
from typing import NamedTuple, cast
from uuid import UUID

from sqlalchemy import and_, delete, exists, or_, text, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from ...datetime_utils import utc_now
from ..background.handler import cancelling_transition, roll_up_job
from ..dependency_graph import successor_task_ids
from ..lifecycle.db_lifecycle import TableRunRef
from ..models import (
    ADOPT_AFTER,
    CANCELLING_TASK_STATUSES,
    EXECUTION_WORKER_STOPPED,
    JOB_CANCELLED,
    JOB_RUNNING,
    TASK_CANCELLED,
    TASK_COMPLETED,
    TASK_FAILED,
    TASK_PENDING,
    TASK_RUNNING,
    TERMINAL_JOB_STATUSES,
    WORKER_TIMEOUT,
    ExecutionWorker,
    Job,
    JobStatus,
    Task,
    TaskRun,
    TaskStatus,
    end_run,
)
from ..orch_context import get_db_handler, get_sql_session
from ..sql_utils import batched, in_clause


class JobNotFound(ValueError):
    """Raised when no job with the given id exists."""


class JobAlreadyTerminal(ValueError):
    """Raised when attempting to cancel a job that is already in a terminal state."""


class TaskNotFound(ValueError):
    """Raised when no task with the given id exists."""


async def claim_next_task(
    execution_worker_id: UUID, *, exclude_job_ids: Collection[UUID] = (), allow_host_tasks: bool = True
) -> Task | None:
    """
    Atomically claim the next available task for a worker.

    Delegates to the backend-specific handler from the orchestration context.

    When the first task of a job is claimed:
    - Job status transitions from PENDING to RUNNING
    - Job's started_at is set to current time

    Dependency checking:
    - Task -> Task: Task waits for previous task to complete
    - Group -> Task: Task waits for all tasks in previous group to complete
    - Task -> Group: Tasks in group wait for previous task to complete
    - Group -> Group: Tasks in group wait for all tasks in previous group to complete

    Args:
        execution_worker_id: ID of the worker claiming the task
        exclude_job_ids: Jobs to skip this claim (capacity-gated on kubernetes)
        allow_host_tasks: False skips ``image_source IS NULL`` tasks

    Returns:
        Task if one was claimed, None if no tasks available
    """
    handler = get_db_handler()
    async with get_sql_session() as session:
        task = await handler.claim_next_task(
            session, execution_worker_id, utc_now(), list(exclude_job_ids), allow_host_tasks
        )
        await session.commit()
        return task


async def renew_claim(task_id: UUID, execution_worker_id: UUID, expected_epoch: int) -> bool:
    """Push the task's ``claim_expires_at`` out by ``WORKER_TIMEOUT``.

    Ownership is ``execution_worker_id`` plus ``run_epoch``, nothing else: a
    cancelled run still owns its task while the worker kills it. Returns False
    once the run no longer does (cleared, or reclaimed after its claim
    expired); the cancellation watcher aborts it.
    """
    async with get_sql_session() as session:
        result = cast(
            CursorResult,
            await session.execute(
                update(Task)
                .where(
                    col(Task.id) == task_id,
                    col(Task.execution_worker_id) == execution_worker_id,
                    col(Task.run_epoch) == expected_epoch,
                )
                .values(claim_expires_at=utc_now() + WORKER_TIMEOUT)
            ),
        )
        await session.commit()
        return result.rowcount == 1


class RunKey(NamedTuple):
    """A worker's in-flight run: the task and the epoch it was claimed at."""

    task_id: UUID
    run_epoch: int


class InFlightStatus(NamedTuple):
    """One row of :func:`in_flight_status`."""

    task_id: UUID
    aborted: bool
    run_started_at: datetime | None
    """``started_at`` of the attempt's ``RUNNING`` ``task_runs`` row; None until it exists."""


def _runs_match(runs: Collection[RunKey]):
    return or_(*(and_(col(Task.id) == r.task_id, col(Task.run_epoch) == r.run_epoch) for r in runs))


async def renew_claims(execution_worker_id: UUID, runs: Collection[RunKey]) -> set[UUID]:
    """Push ``claim_expires_at`` out by ``WORKER_TIMEOUT`` for every run this
    worker still owns; one UPDATE. Returns the task ids renewed — a missing id
    is a run the worker no longer owns (cleared, reaped, or adopted)."""
    if not runs:
        return set()
    async with get_sql_session() as session:
        rows = await session.execute(
            update(Task)
            .where(col(Task.execution_worker_id) == execution_worker_id, _runs_match(runs))
            .values(claim_expires_at=utc_now() + WORKER_TIMEOUT)
            .returning(col(Task.id))
        )
        renewed = set(rows.scalars().all())
        await session.commit()
        return renewed


async def in_flight_status(runs: Collection[RunKey]) -> list[InFlightStatus]:
    """The :func:`check_run_aborted` predicate over a set of runs plus each
    attempt's ``RUNNING`` run start, in one SELECT. A task that no longer
    exists reads as not aborted with no run."""
    if not runs:
        return []
    expected = {r.task_id: r.run_epoch for r in runs}
    async with get_sql_session() as session:
        rows = (
            await session.execute(
                select(Task.id, Task.status, Task.run_epoch, TaskRun.started_at)
                .outerjoin(TaskRun, and_(col(TaskRun.task_id) == col(Task.id), col(TaskRun.status) == TASK_RUNNING))
                .where(col(Task.id).in_(list(expected)))
            )
        ).all()
    found = {
        task_id: InFlightStatus(task_id, status in CANCELLING_TASK_STATUSES or epoch != expected[task_id], started)
        for task_id, status, epoch, started in rows
    }
    return [found.get(task_id, InFlightStatus(task_id, False, None)) for task_id in expected]


async def adopt_run(run: RunKey, previous_owner: UUID | None, execution_worker_id: UUID) -> bool:
    """Take over a ``RUNNING`` run from a worker that is ``STOPPED`` or has not
    heartbeated for ``ADOPT_AFTER``. Fenced on the previous owner and the
    epoch, so two adopters cannot both win; the claim is renewed on success."""
    adoptable = exists(
        select(ExecutionWorker.id).where(
            col(ExecutionWorker.id) == previous_owner,
            or_(
                col(ExecutionWorker.status) == EXECUTION_WORKER_STOPPED,
                col(ExecutionWorker.last_heartbeat) < utc_now() - ADOPT_AFTER,
            ),
        )
    )
    async with get_sql_session() as session:
        result = cast(
            CursorResult,
            await session.execute(
                update(Task)
                .where(
                    col(Task.id) == run.task_id,
                    col(Task.run_epoch) == run.run_epoch,
                    col(Task.status) == TASK_RUNNING,
                    col(Task.execution_worker_id) == previous_owner,
                    adoptable,
                )
                .values(execution_worker_id=execution_worker_id, claim_expires_at=utc_now() + WORKER_TIMEOUT)
            ),
        )
        await session.commit()
        return result.rowcount == 1


async def owner_adoptable(execution_worker_id: UUID | None) -> bool:
    """Whether a run's owner has let go of it: no owner, ``STOPPED``, or silent
    for ``ADOPT_AFTER`` (the predicate :func:`adopt_run` fences on)."""
    if execution_worker_id is None:
        return True
    async with get_sql_session() as session:
        row = (
            await session.execute(
                select(ExecutionWorker.status, ExecutionWorker.last_heartbeat).where(
                    col(ExecutionWorker.id) == execution_worker_id
                )
            )
        ).one_or_none()
    if row is None:
        return True
    status, last_heartbeat = row
    return status == EXECUTION_WORKER_STOPPED or last_heartbeat < utc_now() - ADOPT_AFTER


async def release_claim(run: RunKey, *, retry_after: datetime | None = None) -> bool:
    """Put a claimed-but-never-launched run back in the queue (``kubectl apply``
    refused by a ``ResourceQuota``): ``PENDING``, epoch bumped so late writes
    are fenced, ownership cleared, an open run row closed ``CANCELLED``. No
    attempt is consumed. ``retry_after`` keeps every worker — a claim already
    in flight included — off the task until then. False when the run no
    longer owns the task."""
    async with get_sql_session() as session:
        result = cast(
            CursorResult,
            await session.execute(
                update(Task)
                .where(
                    col(Task.id) == run.task_id,
                    col(Task.run_epoch) == run.run_epoch,
                    col(Task.status) == TASK_RUNNING,
                )
                .values(
                    status=TASK_PENDING,
                    run_epoch=run.run_epoch + 1,
                    execution_worker_id=None,
                    claim_expires_at=None,
                    started_at=None,
                    retry_after=retry_after,
                )
            ),
        )
        if result.rowcount != 1:
            return False
        await end_run(session, run.task_id, TASK_CANCELLED)
        await session.commit()
        return True


async def update_task_status(
    task_id: UUID,
    status: TaskStatus,
    error: str | None = None,
    result: dict | None = None,
    expected_epoch: int | None = None,
) -> bool:
    """
    Update a task's status and optional error/result.

    A ``COMPLETED`` / ``FAILED`` status also closes the task's open run.

    Args:
        task_id: Task ID to update
        status: New status
        error: Error message (for FAILED status)
        result: Result reference (for COMPLETED status)
        expected_epoch: If given, the write is rejected when the task's
            ``run_epoch`` no longer matches — the fencing guard that lets a
            ``clear_task`` invalidate an in-flight run's late writes.

    Returns:
        bool: True if task was found and updated
    """
    handler = get_db_handler()
    async with get_sql_session() as session:
        query = handler.lock_query(select(Task).where(Task.id == task_id))
        query_result = await session.execute(query)
        task = query_result.scalar_one_or_none()
        if not _owns_run(task, expected_epoch):
            return False

        _apply_task_status(task, status, error, result)
        session.add(task)
        if status in (TASK_COMPLETED, TASK_FAILED):
            await end_run(session, task_id, status)
        await session.commit()
        return True


def _owns_run(task: Task | None, expected_epoch: int | None) -> bool:
    """Whether a run may still write ``task``: it exists, is not cancelling, and
    was not cleared since ``expected_epoch`` (when given)."""
    if task is None or task.status in CANCELLING_TASK_STATUSES:
        return False
    return expected_epoch is None or task.run_epoch == expected_epoch


def _apply_task_status(task: Task, status: TaskStatus, error: str | None, result: dict | None) -> None:
    """Write ``status`` and its timestamps onto ``task``."""
    task.status = status
    if status == TASK_RUNNING:
        task.started_at = utc_now()
    elif status in (TASK_COMPLETED, TASK_FAILED):
        task.completed_at = utc_now()
        if error:
            task.error = error
        elif status == TASK_COMPLETED:
            # A success clears an earlier attempt's error; that one lives on
            # in its own run's log.
            task.error = None
        if result:
            task.result = result


async def complete_task_and_roll_up(task_id: UUID, job_id: UUID, result: dict | None, expected_epoch: int) -> bool:
    """Mark a task COMPLETED and roll its job up in one transaction — the worker's success path.

    One commit means one change signal and no crash window between the two.
    Rollup only: cascade handling belongs to the failure-transition owners
    (BackgroundWorker, ``cancel_job``).

    Locks the job row, then the task row, as ``cancel_job`` and ``clear_task``
    do. The job lock serializes sibling completions: without it, two tasks
    finishing together on Postgres each read the other as RUNNING and nobody
    completes the job.

    Returns False without writing when the run no longer owns the task (see
    ``_owns_run``).
    """
    handler = get_db_handler()
    async with get_sql_session() as session:
        await session.execute(handler.lock_query(select(Job.id).where(Job.id == job_id)))
        task = (
            await session.execute(handler.lock_query(select(Task).where(Task.id == task_id, Task.job_id == job_id)))
        ).scalar_one_or_none()
        if not _owns_run(task, expected_epoch):
            return False

        _apply_task_status(task, TASK_COMPLETED, None, result)
        session.add(task)
        await end_run(session, task_id, TASK_COMPLETED)
        await session.flush()
        await roll_up_job(session, job_id)
        await session.commit()
        return True


async def update_job_status(job_id: UUID, status: JobStatus, error: str | None = None) -> bool:
    """
    Update a job's status.

    Args:
        job_id: Job ID to update
        status: New status
        error: Error message (for FAILED status)

    Returns:
        bool: True if job was found and updated
    """
    handler = get_db_handler()
    async with get_sql_session() as session:
        query = handler.lock_query(select(Job).where(Job.id == job_id))
        query_result = await session.execute(query)
        job = query_result.scalar_one_or_none()
        if job is None:
            return False

        job.status = status
        if status in TERMINAL_JOB_STATUSES:
            job.completed_at = utc_now()
            if error:
                job.error = error

        session.add(job)
        await session.commit()
        return True


async def cancel_job(job_id: UUID) -> Job:
    """
    Cancel a job and all its non-terminal tasks.

    Atomically transitions the job to CANCELLED and every cancellable task
    (``CANCELLABLE_TASK_STATUSES``) to ``PENDING_CANCELLED_CLEANUP``; terminal
    tasks are left unchanged. The background worker settles each task to
    ``CANCELLED`` once no worker owns it (see ``release_cancelled_run``). A
    ``PENDING_FAILURE_CLEANUP`` task was already reported back, so its
    ownership is released here.

    Only PENDING and RUNNING jobs can be cancelled.

    Args:
        job_id: Job ID to cancel

    Returns:
        Job: The cancelled Job row, refreshed from the session.

    Raises:
        JobNotFound: If no job with ``job_id`` exists.
        JobAlreadyTerminal: If the job is already in a terminal state
            (COMPLETED, FAILED, CANCELLED).
    """
    handler = get_db_handler()
    async with get_sql_session() as session:
        query = handler.lock_query(select(Job).where(Job.id == job_id))
        query_result = await session.execute(query)
        job = query_result.scalar_one_or_none()
        if job is None:
            raise JobNotFound(f"Job {job_id} not found")

        if job.status in TERMINAL_JOB_STATUSES:
            raise JobAlreadyTerminal(f"Job {job_id} already in terminal state: {job.status}")

        now = utc_now()
        job.status = JOB_CANCELLED
        job.completed_at = now
        session.add(job)

        cancelling = cancelling_transition()
        await session.execute(
            text(
                f"UPDATE tasks SET {cancelling.set_sql} "
                f"WHERE job_id = :job_id AND status IN ({cancelling.cancellable_sql})"
            ),
            {**cancelling.params, "job_id": job_id},
        )

        await session.commit()
        return job


async def release_cancelled_run(task_id: UUID, expected_epoch: int | None = None) -> bool:
    """Record that a worker's run of a cancelled task has ended.

    ``execution_worker_id`` is the worker's ownership, held from claim until it
    reports back. A cancelled task refuses the normal status write, so the
    worker calls this instead: the open run is stamped ``CANCELLED`` and the
    ownership released. The cancelled-cleanup pass keys
    on that release, so it never drops the refs of a run still being stopped.

    Returns False without writing unless the task is cancelling or cancelled
    and, when ``expected_epoch`` is given, its ``run_epoch`` still matches.
    """
    handler = get_db_handler()
    async with get_sql_session() as session:
        task = (await session.execute(handler.lock_query(select(Task).where(Task.id == task_id)))).scalar_one_or_none()
        if task is None or task.status not in CANCELLING_TASK_STATUSES:
            return False
        if expected_epoch is not None and task.run_epoch != expected_epoch:
            return False

        task.execution_worker_id = None
        session.add(task)
        await end_run(session, task.id, TASK_CANCELLED)
        await session.commit()
        return True


async def check_run_aborted(task_id: UUID, expected_epoch: int) -> bool:
    """Return True when a worker's current run should abort.

    A run is aborted when its task was cancelled (``cancel_job``) or cleared
    (``clear_task`` bumps ``run_epoch``). Used by the worker's cancellation
    monitor to interrupt an in-flight task whose ownership has moved on.

    A missing task returns False — the monitor simply stops on the next poll.
    """
    async with get_sql_session() as session:
        row = (await session.execute(select(Task.status, Task.run_epoch).where(Task.id == task_id))).one_or_none()
    if row is None:
        return False
    status, run_epoch = row
    return status in CANCELLING_TASK_STATUSES or run_epoch != expected_epoch


async def _downstream_task_ids(session: AsyncSession, task_id: UUID) -> set[UUID]:
    """Return every task id transitively downstream of ``task_id`` (excluding it).

    Iterates ``successor_task_ids`` to a fixpoint. A grouped task pulls in the
    group's *consumers* — the group is no longer fully complete — but never its
    parallel siblings, which are not downstream.
    """
    downstream: set[UUID] = set()
    frontier = {task_id}
    while frontier:
        frontier = await successor_task_ids(session, frontier) - downstream - {task_id}
        downstream |= frontier
    return downstream


async def clear_task(task_id: UUID) -> tuple[list[UUID], Job]:
    """Reset a task and all its transitive downstream tasks to PENDING.

    Mirrors Airflow's "clear task": the target task and every task that
    depends on it (directly or through groups) are reset to ``PENDING`` for
    re-run. Upstream tasks and their output tables are left untouched.

    Each affected task's ``run_epoch`` is bumped so any worker currently
    executing one of them has its late writes fenced off (see
    ``check_run_aborted`` / ``update_task_status``). A terminal job
    (COMPLETED / FAILED / CANCELLED) is reactivated to ``RUNNING`` so the
    cleared tasks are claimable again.

    Args:
        task_id: Task to clear, along with its downstream.

    Returns:
        ``(cleared_task_ids, job)`` — the sorted affected ids and the job
        row (reactivated to ``RUNNING`` if it had been terminal).

    Raises:
        TaskNotFound: If no task with ``task_id`` exists.
    """
    handler = get_db_handler()
    async with get_sql_session() as session:
        job_id = (await session.execute(select(Task.job_id).where(Task.id == task_id))).scalar_one_or_none()
        if job_id is None:
            raise TaskNotFound(f"Task {task_id} not found")
        # Job before tasks, the order complete_task_and_roll_up and cancel_job lock in.
        job = (await session.execute(handler.lock_query(select(Job).where(Job.id == job_id)))).scalar_one()

        affected = sorted({task_id} | await _downstream_task_ids(session, task_id))

        for batch in batched(affected):
            # A cleared run may be killed before it drops its own run_refs; no cleanup pass sees a PENDING task.
            runs = await session.execute(
                select(TaskRun.task_id, TaskRun.run_id)
                .where(col(TaskRun.task_id).in_(batch))
                .order_by(col(TaskRun.run_id))
            )
            # Ordered by run_id, so each task's last entry wins.
            last_runs = list({r.task_id: r.run_id for r in runs}.values())
            if last_runs:
                await session.execute(delete(TableRunRef).where(col(TableRunRef.run_id).in_(last_runs)))

            # Close the cleared in-flight run so it neither reads as running forever nor absorbs the next outcome.
            await session.execute(
                update(TaskRun)
                .where(col(TaskRun.task_id).in_(batch), col(TaskRun.status) == TASK_RUNNING)
                .values(status=TASK_CANCELLED, completed_at=utc_now())
            )

            ph, params = in_clause(batch, "id")
            await session.execute(
                text(
                    f"UPDATE tasks SET status = :pending, run_epoch = run_epoch + 1, "
                    f"execution_worker_id = NULL, claim_expires_at = NULL, started_at = NULL, "
                    f"completed_at = NULL, error = NULL, result = NULL, "
                    f"retry_after = NULL WHERE id IN ({ph})"
                ),
                {**params, "pending": TASK_PENDING},
            )

        if job.status in TERMINAL_JOB_STATUSES:
            job.status = JOB_RUNNING
            job.completed_at = None
            job.error = None
            session.add(job)

        await session.commit()
        return affected, job
