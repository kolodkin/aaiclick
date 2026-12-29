"""ExecutionWorker management for orchestration backend.

See docs/architecture/orchestration/orchestration.md — "ExecutionWorker Main Loop".
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import socket
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import Any, NamedTuple, Protocol, TypeVar, cast
from uuid import UUID

from sqlalchemy import update
from sqlalchemy.engine import CursorResult
from sqlmodel import col, select

from aaiclick.async_wait import wait_or_timeout
from aaiclick.uuid7 import new_id

from ...datetime_utils import utc_now
from ..kubernetes_config import KubernetesConfig
from ..logging import TASK_LOGS_CONSOLE, TASK_LOGS_DB, task_logs_destination
from ..models import (
    CANCELLING_TASK_STATUSES,
    EXECUTION_WORKER_ACTIVE,
    EXECUTION_WORKER_STOPPED,
    EXECUTION_WORKER_STOPPING,
    HEARTBEAT_INTERVAL,
    SELF_STOP_AFTER,
    TASK_FAILED,
    TASK_PENDING_FAILURE_CLEANUP,
    ExecutionWorker,
    ExecutionWorkerStatus,
    Task,
    end_run,
)
from ..orch_context import get_sql_session
from ..runner_config import ENTRY_MODULE, EntryType, ImageSourceT
from .cache_sweep import job_cache_sweeper
from .claiming import (
    check_run_aborted,
    claim_next_task,
    complete_task_and_roll_up,
    release_cancelled_run,
    renew_claim,
)
from .runner import (
    OUTPUT_FOLLOWER_DRAIN_TIMEOUT,
    OUTPUT_FOLLOWER_ERROR_GRACE,
    execute_task,
    finish_shell_result,
    follow_vehicle_output,
    get_run_count,
    register_run,
    require_container_runner,
    serialize_task_result,
    stop_output_follower,
)
from .runner_env import WorkerRunner

logger = logging.getLogger(__name__)

# Task execution strategy used by _execution_worker_loop.
# Args: (task, execution_worker_id). Returns: (success, result_ref, error).
ExecuteFn = Callable[[Task, UUID], Awaitable[tuple[bool, dict | None, str | None]]]

# Poll interval when no tasks available
POLL_INTERVAL = 1


def parse_task_timeout() -> float | None:
    """Per-task wall-clock cap from ``AAICLICK_TASK_TIMEOUT`` (seconds), or None.

    Shared by every runner so the three ExecuteFns parse it identically (an
    empty value reads as no timeout)."""
    raw = os.environ.get("AAICLICK_TASK_TIMEOUT")
    return float(raw) if raw else None


class RunnerResult(NamedTuple):
    """Outcome of running a single task on a vehicle.

    Shared by every runner so the driver and ``_handle_task_result`` speak
    one shape instead of an anonymous tuple per module."""

    success: bool
    result_ref: dict | None
    error: str | None


class JobDispatch(NamedTuple):
    """A task's runner plus the launch spec its runner needs, resolved once
    per task in ``dispatch.resolve_dispatch``. ``runner`` None ⇒ host
    subprocess; ``pod_config`` is set only on the kubernetes runner;
    ``resources`` is the ``Job.resources`` snapshot, for every container runner."""

    runner: WorkerRunner | None
    pod_config: KubernetesConfig | None
    entry_type: EntryType = ENTRY_MODULE
    command: list[str] | None = None
    command_env: dict[str, str] | None = None
    image_source: ImageSourceT | None = None
    resources: dict | None = None


# A vehicle's opaque handle (``H``) and ``wait`` payload (``P``) are
# runner-specific: the driver only shuttles them between the vehicle's own
# methods, so they stay generic rather than ``Any``.
H = TypeVar("H")
P = TypeVar("P")


class TaskVehicle(Protocol[H, P]):
    """The varying surface between runners (subprocess / docker / k8s).

    Everything generic — heartbeating, cancellation polling, terminate-on-
    cancel, result override — lives in ``drive_vehicle``. A runner only has
    to spawn an execution vehicle, wait for it, kill it, and read its
    result back."""

    async def launch(self, task: Task, execution_worker_id: UUID) -> H:
        """Start the vehicle; return an opaque handle the other ops use."""
        ...

    async def wait(self, handle: H, timeout: float | None) -> tuple[int, str | None, P]:
        """Block until the vehicle exits; return ``(exit_code, error, payload)``.

        ``error`` is non-None when the vehicle itself failed to run to
        completion (timeout, crash) rather than the task failing. ``payload`` is
        a runner-specific result object passed straight to ``collect`` (so the
        result read happens here, in async context, not in the sync ``collect``)."""
        ...

    async def terminate(self, handle: H) -> None:
        """Forcibly stop the vehicle (cancellation / timeout path)."""
        ...

    def collect(self, handle: H, exit_code: int, error: str | None, was_cancelled: bool, payload: P) -> RunnerResult:
        """Translate the exited vehicle (and ``wait``'s ``payload``) into a ``RunnerResult``."""
        ...

    async def cleanup(self, handle: H) -> None:
        """Release vehicle resources (e.g. ``docker rm``). Always runs."""
        ...

    async def output_argv(self, handle: H) -> list[str] | None:
        """An argv that follows the vehicle's output until it exits
        (``docker logs -f``), or None when there is nothing to follow.
        Only called when ``drive_vehicle`` gets a ``log_run_id``."""
        ...


class ShellVehicle(TaskVehicle[H, Any]):
    """The shared half of a shell/jvm ``TaskVehicle`` on the file data plane:
    ``wait``'s payload is the parsed ``out.json`` (``None`` when the task wrote
    none), kept on ``out_value`` by ``collect`` for :func:`drive_shell_vehicle`,
    since a ``RunnerResult`` carries only serialized refs. Runners implement
    ``launch`` / ``wait`` / ``terminate`` / ``cleanup`` / ``output_argv``."""

    out_value: Any = None

    def collect(self, handle: H, exit_code: int, error: str | None, was_cancelled: bool, payload: Any) -> RunnerResult:
        if was_cancelled:
            return RunnerResult(False, None, "cancelled")
        if error is not None:
            return RunnerResult(False, None, error)
        if exit_code != 0:
            return RunnerResult(False, None, f"exit {exit_code}")
        self.out_value = payload
        return RunnerResult(True, None, None)


async def drive_shell_vehicle(
    task: Task, execution_worker_id: UUID, vehicle: ShellVehicle[H], *, timeout: float | None, log_run_id: UUID | None
) -> tuple[bool, dict | None, str | None]:
    """ExecuteFn body shared by the container shell runners: drive the vehicle,
    then interpret ``out.json`` host-side (``finish_shell_result`` registers
    any returned tasks) and serialize the data for the task row."""
    result = await drive_vehicle(
        task,
        execution_worker_id,
        vehicle,
        timeout=timeout,
        poll_interval=POLL_INTERVAL,
        heartbeat_fn=execution_worker_heartbeat,
        log_run_id=log_run_id,
    )
    if not result.success:
        return False, None, result.error
    return await finish_shell_outcome(task, vehicle.out_value)


async def finish_shell_outcome(task: Task, out_value: Any) -> RunnerResult:
    """Interpret a shell/jvm task's ``out.json`` value host-side
    (``finish_shell_result`` registers any returned tasks) and serialize the
    data for the task row; an interpretation error fails the run."""
    try:
        data = await finish_shell_result(task, out_value)
    except Exception as e:
        return RunnerResult(False, None, f"{type(e).__name__}: {e}")
    return RunnerResult(True, serialize_task_result(data, task.job_id), None)


class WorkerStopped(Exception):
    """The worker stopped itself mid-task: its heartbeat found it STOPPED, or
    it has not reached the DB for ``SELF_STOP_AFTER``. The run was aborted and
    its task left to its claim expiry; the loop must exit, not report."""


async def _heartbeat_while_waiting(
    execution_worker_id: UUID,
    task: Task,
    done: asyncio.Event,
    interval: float,
    heartbeat_fn: Callable[[UUID], Awaitable[Any]],
    abort: Callable[[], Awaitable[None]],
) -> bool:
    """Heartbeat every ``interval`` seconds until ``done`` is set, renewing
    the running task's claim after each successful heartbeat.

    A failed heartbeat is logged and retried next tick; one transient DB error
    must not get a long task's worker declared dead. The worker self-stops
    (``abort`` the run, return True) when a heartbeat reports it STOPPED or
    the last successful one is older than ``SELF_STOP_AFTER`` — before the
    sweep can declare it dead and hand its task to another worker."""
    last_ok = utc_now()
    while not await wait_or_timeout(done, interval):
        status = None
        try:
            status = await heartbeat_fn(execution_worker_id)
            last_ok = utc_now()
            if status != EXECUTION_WORKER_STOPPED and not await renew_claim(
                task.id, execution_worker_id, task.run_epoch
            ):
                logger.warning("ExecutionWorker %s lost task %s claim", execution_worker_id, task.id)
        except Exception:
            logger.exception("ExecutionWorker %s heartbeat failed; retrying next tick", execution_worker_id)
        stale = utc_now() - last_ok > SELF_STOP_AFTER
        if status == EXECUTION_WORKER_STOPPED or stale:
            logger.warning(
                "ExecutionWorker %s self-stopping (%s)",
                execution_worker_id,
                "marked STOPPED" if not stale else "no heartbeat",
            )
            await abort()
            return True
    return False


async def _watch_for_cancellation(
    vehicle: TaskVehicle[H, P],
    task: Task,
    handle: H,
    done: asyncio.Event,
    cancelled: asyncio.Event,
    poll_interval: float,
) -> None:
    """Poll for an aborted run (cancelled, or cleared to a new ``run_epoch``);
    terminate the vehicle and set ``cancelled``.

    ``cancelled`` is the source of truth the driver reads after gather —
    reading this task's return value is racy (it may still be sleeping in
    ``wait_for`` when ``done`` is set externally)."""
    while not await wait_or_timeout(done, poll_interval):
        try:
            aborted = await check_run_aborted(task.id, task.run_epoch)
        except Exception:
            logger.exception("Task %s cancellation poll failed; retrying next tick", task.id)
            continue
        if aborted:
            cancelled.set()
            await vehicle.terminate(handle)
            return


async def _follow_output(vehicle: TaskVehicle[H, P], task: Task, handle: H, run_id: UUID) -> None:
    argv = await vehicle.output_argv(handle)
    if argv is not None:
        await follow_vehicle_output(argv, task.id, task.job_id, run_id)


async def _collect_unfollowed_output(
    vehicle: TaskVehicle[H, P], task: Task, handle: H, runs_before: int | None
) -> None:
    """Handle an exited vehicle's output that no host follower read.

    A run the vehicle never registered (its bootstrap failed before
    ``execute_task``: bad DB URL, broken image) left no ``task_logs`` — the host
    registers the attempt and copies the output there. Otherwise the vehicle
    captured it itself, and the host only prints it when task logs go to the
    console. Best-effort, like ``follow_vehicle_output``: a failure is logged
    and never fails the run."""
    try:
        argv = await vehicle.output_argv(handle)
        if argv is None:
            return
        destination = task_logs_destination()
        rescue = destination != TASK_LOGS_CONSOLE and await get_run_count(task.id) == runs_before
        if not rescue and destination == TASK_LOGS_DB:
            return
        run_id = await register_run(task.id) if rescue else None
        with suppress(TimeoutError):
            await asyncio.wait_for(
                follow_vehicle_output(argv, task.id, task.job_id, run_id), timeout=OUTPUT_FOLLOWER_DRAIN_TIMEOUT
            )
    except Exception:
        logger.error("Failed to collect output for task %s", task.id, exc_info=True)


async def drive_vehicle(
    task: Task,
    execution_worker_id: UUID,
    vehicle: TaskVehicle[H, P],
    *,
    timeout: float | None,
    poll_interval: float,
    heartbeat_fn: Callable[[UUID], Awaitable[Any]],
    heartbeat_interval: float = HEARTBEAT_INTERVAL,
    log_run_id: UUID | None = None,
) -> RunnerResult:
    """Run ``task`` on ``vehicle``, owning the generic lifecycle.

    Launches the vehicle, heartbeats and polls for cancellation
    concurrently while it runs, then reads the result back. A fired
    cancellation overrides whatever the vehicle wrote — the host's
    explicit kill is the source of truth. With ``log_run_id`` (a host-registered
    run, see ``register_host_log_run``) the vehicle's output is followed into
    ``task_logs`` and drained before ``cleanup`` removes it — fully after a
    clean exit, briefly after a vehicle error, not at all when unwinding.
    Without one, :func:`_collect_unfollowed_output` runs before ``cleanup``."""
    # Best-effort like the output handling it feeds: a DB error here must not fail the run.
    runs_before: int | None = None
    try:
        runs_before = await get_run_count(task.id)
    except Exception:
        logger.error("Failed to count runs for task %s", task.id, exc_info=True)
    handle = await vehicle.launch(task, execution_worker_id)
    follower = None
    if log_run_id is not None:
        follower = asyncio.create_task(_follow_output(vehicle, task, handle, log_run_id))
    done = asyncio.Event()
    cancelled = asyncio.Event()
    heartbeat = asyncio.create_task(
        _heartbeat_while_waiting(
            execution_worker_id, task, done, heartbeat_interval, heartbeat_fn, lambda: vehicle.terminate(handle)
        )
    )
    cancel_watcher = asyncio.create_task(_watch_for_cancellation(vehicle, task, handle, done, cancelled, poll_interval))

    drain_timeout = 0.0
    try:
        exit_code, error, payload = await vehicle.wait(handle, timeout)
        done.set()
        await asyncio.gather(heartbeat, cancel_watcher, return_exceptions=True)
        if heartbeat.result():
            raise WorkerStopped
        drain_timeout = OUTPUT_FOLLOWER_DRAIN_TIMEOUT if error is None else OUTPUT_FOLLOWER_ERROR_GRACE
        if follower is None:
            await _collect_unfollowed_output(vehicle, task, handle, runs_before)
        return vehicle.collect(handle, exit_code, error, cancelled.is_set(), payload)
    finally:
        done.set()
        await asyncio.gather(heartbeat, cancel_watcher, return_exceptions=True)
        await stop_output_follower(follower, drain_timeout)
        await vehicle.cleanup(handle)


async def _set_pending_failure_cleanup(task_id: UUID, error: str, expected_epoch: int | None = None) -> bool:
    """Transition a failed task to PENDING_FAILURE_CLEANUP for background ref cleanup.

    Returns False without writing when the run no longer owns the task: it is
    cancelling or CANCELLED (a killed run's failure report must not resurrect
    it as a retry — mirrors ``update_task_status``), or ``expected_epoch`` no
    longer matches ``run_epoch`` (``clear_task`` reset it).

    Both guards sit in the UPDATE's WHERE clause, so they hold atomically on
    every backend, not only where ``FOR UPDATE`` locks the row; the rowcount
    is the verdict, and only a landed write closes the open run as FAILED.
    """
    async with get_sql_session() as session:
        stmt = update(Task).where(col(Task.id) == task_id, col(Task.status).not_in(CANCELLING_TASK_STATUSES))
        if expected_epoch is not None:
            stmt = stmt.where(col(Task.run_epoch) == expected_epoch)
        result = await session.execute(stmt.values(status=TASK_PENDING_FAILURE_CLEANUP, error=error))
        landed = cast(CursorResult, result).rowcount > 0
        if landed:
            await end_run(session, task_id, TASK_FAILED)
        await session.commit()
        return landed


async def register_execution_worker(
    hostname: str | None = None,
    pid: int | None = None,
) -> ExecutionWorker:
    """
    Register a new execution_worker process.

    Creates a ExecutionWorker record in the database with ACTIVE status.
    Uses system hostname and PID if not provided.

    Args:
        hostname: ExecutionWorker hostname (default: system hostname)
        pid: ExecutionWorker process ID (default: current process PID)

    Returns:
        ExecutionWorker: Registered execution_worker with ID populated
    """
    execution_worker_id = new_id()
    execution_worker = ExecutionWorker(
        id=execution_worker_id,
        hostname=hostname or socket.gethostname(),
        pid=pid or os.getpid(),
        status=EXECUTION_WORKER_ACTIVE,
        last_heartbeat=utc_now(),
        started_at=utc_now(),
    )

    async with get_sql_session() as session:
        session.add(execution_worker)
        await session.commit()
        await session.refresh(execution_worker)

    return execution_worker


async def execution_worker_heartbeat(execution_worker_id: UUID) -> ExecutionWorkerStatus:
    """Update the worker's ``last_heartbeat`` unless it is STOPPED.

    A conditional update, so a worker the sweep (or an operator) stopped is
    never revived. Returns the worker's status; STOPPED when nothing matched
    (stopped or unknown), which tells the caller to exit.
    """
    async with get_sql_session() as session:
        status = (
            await session.execute(
                update(ExecutionWorker)
                .where(
                    col(ExecutionWorker.id) == execution_worker_id,
                    col(ExecutionWorker.status) != EXECUTION_WORKER_STOPPED,
                )
                .values(last_heartbeat=utc_now())
                .returning(col(ExecutionWorker.status))
            )
        ).scalar()
        await session.commit()
    return cast(ExecutionWorkerStatus, status or EXECUTION_WORKER_STOPPED)


async def request_execution_worker_stop(execution_worker_id: UUID) -> bool:
    """
    Request a execution_worker to stop gracefully.

    Sets the execution_worker status to STOPPING. The execution_worker will finish its current
    task and exit on the next heartbeat check.

    Args:
        execution_worker_id: ExecutionWorker ID to stop

    Returns:
        bool: True if execution_worker was found and set to STOPPING,
              False if not found or already in a terminal state
    """
    async with get_sql_session() as session:
        result = await session.execute(select(ExecutionWorker).where(ExecutionWorker.id == execution_worker_id))
        execution_worker = result.scalar_one_or_none()

        if execution_worker is None:
            return False

        if execution_worker.status in (EXECUTION_WORKER_STOPPED, EXECUTION_WORKER_STOPPING):
            return False

        execution_worker.status = EXECUTION_WORKER_STOPPING
        session.add(execution_worker)
        await session.commit()

    return True


async def deregister_execution_worker(execution_worker_id: UUID) -> bool:
    """
    Mark a execution_worker as stopped.

    Updates execution_worker status to STOPPED. Does not delete the record
    to preserve history.

    Args:
        execution_worker_id: ExecutionWorker ID to deregister

    Returns:
        bool: True if execution_worker was found and updated, False otherwise
    """
    async with get_sql_session() as session:
        result = await session.execute(select(ExecutionWorker).where(ExecutionWorker.id == execution_worker_id))
        execution_worker = result.scalar_one_or_none()

        if execution_worker is None:
            return False

        execution_worker.status = EXECUTION_WORKER_STOPPED
        session.add(execution_worker)
        await session.commit()

    return True


async def list_execution_workers(status: ExecutionWorkerStatus | None = None) -> list[ExecutionWorker]:
    """
    List execution_workers, optionally filtered by status.

    Args:
        status: Filter by execution_worker status (default: all execution_workers)

    Returns:
        list[ExecutionWorker]: List of execution_workers matching criteria
    """
    async with get_sql_session() as session:
        query = select(ExecutionWorker)
        if status is not None:
            query = query.where(ExecutionWorker.status == status)
        query = query.order_by(col(ExecutionWorker.started_at).desc())

        result = await session.execute(query)
        execution_workers = result.scalars().all()

    return list(execution_workers)


async def get_execution_worker(execution_worker_id: UUID) -> ExecutionWorker | None:
    """
    Get a execution_worker by ID.

    Args:
        execution_worker_id: ExecutionWorker ID

    Returns:
        ExecutionWorker if found, None otherwise
    """
    async with get_sql_session() as session:
        result = await session.execute(select(ExecutionWorker).where(ExecutionWorker.id == execution_worker_id))
        return result.scalar_one_or_none()


async def _increment_execution_worker_stat(execution_worker_id: UUID, field: str) -> None:
    """Increment a execution_worker stat field (tasks_completed or tasks_failed)."""
    async with get_sql_session() as session:
        result = await session.execute(select(ExecutionWorker).where(ExecutionWorker.id == execution_worker_id))
        execution_worker = result.scalar_one_or_none()
        if execution_worker:
            setattr(execution_worker, field, getattr(execution_worker, field) + 1)
            session.add(execution_worker)
            await session.commit()


async def _cancellation_monitor(task_id: UUID, exec_task: asyncio.Task, expected_epoch: int) -> bool:
    """Poll task state in DB and cancel the asyncio.Task if the run is aborted.

    Returns True when this monitor cancelled ``exec_task``, False when the
    task finished (or was cancelled by someone else) first — the runner uses
    it to tell a cancelled run from a cancelled worker.

    Runs concurrently with task execution. Checks the database every
    POLL_INTERVAL seconds. When cancel_job() marks the task
    PENDING_CANCELLED_CLEANUP or clear_task() bumps its run_epoch past
    ``expected_epoch``, this monitor
    cancels the asyncio.Task, raising CancelledError at the next await point
    in the running coroutine.

    ``exec_task`` doubles as the stop signal: the poll sleep waits on it with
    a timeout, so the monitor wakes the moment the task finishes and returns
    on its own — callers just ``await`` it, no cancel needed.

    Note: asyncio cancellation is cooperative — CPU-bound code without
    await points won't be interrupted until it yields.
    """
    while not exec_task.done():
        await asyncio.wait({exec_task}, timeout=POLL_INTERVAL)
        if exec_task.done():
            return False
        try:
            aborted = await check_run_aborted(task_id, expected_epoch)
        except Exception:
            logger.exception("Task %s cancellation poll failed; retrying next tick", task_id)
            continue
        if aborted:
            exec_task.cancel()
            return True
    return False


async def _discard_run(task: Task, execution_worker_id: UUID, outcome: str) -> None:
    """A refused status write means the run no longer owns the task (cleared or
    cancelled); a cancelled task still needs its ownership released."""
    await release_cancelled_run(task.id, expected_epoch=task.run_epoch)
    logger.info("ExecutionWorker %s task %s %s discarded (cleared or cancelled)", execution_worker_id, task.id, outcome)


async def _handle_task_result(
    task: Task,
    execution_worker_id: UUID,
    success: bool,
    result_ref: dict | None,
    error: str | None,
) -> bool:
    """Process the result of a task execution. Returns True if task succeeded."""
    if success:
        if not await complete_task_and_roll_up(task.id, task.job_id, result_ref, expected_epoch=task.run_epoch):
            await _discard_run(task, execution_worker_id, "completion")
            return False
        logger.info("ExecutionWorker %s completed task %s", execution_worker_id, task.id)
        await _increment_execution_worker_stat(execution_worker_id, "tasks_completed")
        return True

    error = error or "Unknown error"
    logger.warning("ExecutionWorker %s task %s failed: %s", execution_worker_id, task.id, error)
    if not await _set_pending_failure_cleanup(task.id, error, expected_epoch=task.run_epoch):
        await _discard_run(task, execution_worker_id, "failure")
        return False
    await _increment_execution_worker_stat(execution_worker_id, "tasks_failed")
    logger.info("ExecutionWorker %s task %s set to PENDING_FAILURE_CLEANUP", execution_worker_id, task.id)
    return False


async def _execution_worker_loop(
    execute_fn: ExecuteFn,
    execution_worker_id: UUID | None = None,
    max_tasks: int | None = None,
    install_signal_handlers: bool = True,
    max_empty_polls: int | None = None,
    mode_label: str = "async",
    stop: asyncio.Event | None = None,
) -> int:
    """Shared execution_worker loop used by both async and multiprocessing execution_workers.

    Claims tasks, delegates execution to ``execute_fn``, and handles
    status updates, retries, and job completion.

    Args:
        execute_fn: Async callable (Task) -> (success, result_ref, error).
        execution_worker_id: ExecutionWorker ID (registers new execution_worker if None).
        max_tasks: Maximum tasks to execute (None for unlimited).
        install_signal_handlers: Install SIGTERM/SIGINT handlers.
        max_empty_polls: Exit after N consecutive empty polls (test helper).
        mode_label: Label for log messages (e.g. "async", "mp").
        stop: Set to end the loop between iterations, never inside a claim
            or a database call.

    Returns:
        Number of tasks successfully executed.
    """
    stop = stop or asyncio.Event()

    def signal_handler(signum, frame):
        stop.set()

    if install_signal_handlers:
        signal.signal(signal.SIGTERM, signal_handler)
        signal.signal(signal.SIGINT, signal_handler)

    if execution_worker_id is None:
        execution_worker = await register_execution_worker()
        execution_worker_id = execution_worker.id
        logger.info(
            "ExecutionWorker %s registered (host=%s, pid=%s, mode=%s)",
            execution_worker_id,
            execution_worker.hostname,
            execution_worker.pid,
            mode_label,
        )
    else:
        logger.info("ExecutionWorker %s starting (mode=%s)", execution_worker_id, mode_label)

    tasks_executed = 0
    last_heartbeat = utc_now()
    empty_polls = 0

    try:
        # Checked only between iterations: a stop never interrupts a claim or DB call (see local_runtime).
        while not stop.is_set():
            if max_tasks is not None and tasks_executed >= max_tasks:
                break

            if max_empty_polls is not None and empty_polls >= max_empty_polls:
                break

            now = utc_now()
            if (now - last_heartbeat).total_seconds() >= HEARTBEAT_INTERVAL:
                last_heartbeat = now
                try:
                    status = await execution_worker_heartbeat(execution_worker_id)
                except Exception:
                    # A blip is retried next tick; a dead DB fails the claim below and ends the loop.
                    logger.exception("ExecutionWorker %s heartbeat failed; retrying next tick", execution_worker_id)
                    status = None
                if status == EXECUTION_WORKER_STOPPING:
                    logger.info("ExecutionWorker %s received stop request", execution_worker_id)
                    stop.set()
                    continue
                if status == EXECUTION_WORKER_STOPPED:
                    logger.warning("ExecutionWorker %s marked STOPPED; exiting", execution_worker_id)
                    break

            task = await claim_next_task(execution_worker_id)

            if task is None:
                empty_polls += 1
                await wait_or_timeout(stop, POLL_INTERVAL)
                continue

            empty_polls = 0
            logger.info("ExecutionWorker %s executing task %s: %s", execution_worker_id, task.id, task.entrypoint)

            try:
                success, result_ref, error = await execute_fn(task, execution_worker_id)
            except WorkerStopped:
                # The run is already aborted; its claim, last renewed by the
                # same heartbeat, expires with the worker. Rejoining means
                # registering as a new worker.
                break
            except Exception as e:
                # Dispatch failures (missing image tag, rejected ``kubectl
                # apply``) are the task's, not the worker's: escaping would stop
                # the loop and leave the task RUNNING until its claim expires.
                logger.exception("ExecutionWorker %s task %s dispatch raised", execution_worker_id, task.id)
                success, result_ref, error = False, None, f"{type(e).__name__}: {e}"
            if await _handle_task_result(task, execution_worker_id, success, result_ref, error):
                tasks_executed += 1

    finally:
        await deregister_execution_worker(execution_worker_id)
        logger.info("ExecutionWorker %s stopped (executed %s tasks)", execution_worker_id, tasks_executed)

    return tasks_executed


async def _execute_in_process(task: Task, execution_worker_id: UUID) -> tuple[bool, dict | None, str | None]:
    """Execute a task in the current async process with cancellation monitoring.

    Heartbeats while the task runs; the loop only heartbeats between claims,
    so a task longer than the dead-worker timeout would otherwise be declared
    dead and run twice.

    ``CancelledError`` is either the monitor aborting the run (``cancel_job``
    / ``clear_task``), reported as a non-failure so the loop moves on, or the
    worker itself being cancelled (``local start`` shutdown past its grace
    period), which propagates
    so the loop exits instead of orphaning the task.
    """
    require_container_runner(task, None)
    timeout = parse_task_timeout()
    exec_task = asyncio.create_task(asyncio.wait_for(execute_task(task), timeout))
    monitor = asyncio.create_task(_cancellation_monitor(task.id, exec_task, task.run_epoch))
    done = asyncio.Event()

    async def abort() -> None:
        exec_task.cancel()

    heartbeat = asyncio.create_task(
        _heartbeat_while_waiting(execution_worker_id, task, done, HEARTBEAT_INTERVAL, execution_worker_heartbeat, abort)
    )

    try:
        data_result = await exec_task
        result_ref = serialize_task_result(data_result, task.job_id)
        return True, result_ref, None
    except asyncio.CancelledError:
        if heartbeat.done() and heartbeat.result():  # abort() returns before the cancel lands
            raise WorkerStopped from None
        if not await monitor:  # self-terminates once exec_task is done
            raise
        logger.info("Task %s cancelled", task.id)
        return False, None, None
    except TimeoutError as e:
        # With no limit set the TimeoutError is the task's own.
        return False, None, str(e) if timeout is None else f"Task timed out after {timeout}s"
    except Exception as e:
        return False, None, str(e)
    finally:
        done.set()
        await asyncio.gather(monitor, heartbeat, return_exceptions=True)


async def execution_worker_main_loop(
    execution_worker_id: UUID | None = None,
    max_tasks: int | None = None,
    install_signal_handlers: bool = True,
    max_empty_polls: int | None = None,
    stop: asyncio.Event | None = None,
) -> int:
    """Main execution_worker execution loop (in-process async execution).

    Continuously polls for and executes tasks until shutdown signal
    or max_tasks is reached. Must be called inside an active orch_context.

    Args:
        execution_worker_id: ExecutionWorker ID (registers new execution_worker if None)
        max_tasks: Maximum tasks to execute (None for unlimited)
        install_signal_handlers: Install SIGTERM/SIGINT handlers (default True)
        max_empty_polls: Exit after N consecutive empty polls (None for unlimited)
        stop: Set to end the loop between iterations (``local_runtime`` shutdown)

    Returns:
        int: Number of tasks executed
    """
    async with job_cache_sweeper():
        return await _execution_worker_loop(
            execute_fn=_execute_in_process,
            execution_worker_id=execution_worker_id,
            max_tasks=max_tasks,
            install_signal_handlers=install_signal_handlers,
            max_empty_polls=max_empty_polls,
            stop=stop,
        )
