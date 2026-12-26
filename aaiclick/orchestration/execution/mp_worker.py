"""Multiprocessing worker — runs each task in a dedicated child process.

See docs/architecture/topology.md — "Execution layers".
See docs/architecture/orchestration/task_interface.md — "Where it runs".

Architecture:
- Main process: claims tasks from SQLite, manages status, waits for child
- Child process: sets up its own orch_context (chdb + SQLite), executes task
- Only one child process runs at a time (chdb constraint)

SQLite is accessed from both processes (concurrent access safe with WAL mode).
chdb runs exclusively in the child process.
"""

from __future__ import annotations

import asyncio
import multiprocessing
import queue
from multiprocessing.process import BaseProcess
from typing import NamedTuple

from sqlmodel import select

from aaiclick.backend import is_chdb
from aaiclick.data.object_context.ch_client import ch_refused

from ..models import Task
from ..orch_context import get_sql_session, orch_context
from .cache_sweep import job_cache_sweeper
from .execution_worker import (
    POLL_INTERVAL,
    RunnerResult,
    TaskVehicle,
    _cancellation_monitor,
    _execution_worker_loop,
    drive_vehicle,
    execution_worker_heartbeat,
    parse_task_timeout,
)
from .runner import ShellSpec, execute_task, serialize_task_result
from .runner_env import get_worker_runner, validate_worker_runner

# How often the parent checks whether the child process has finished.
# Smaller than POLL_INTERVAL because this polls a local queue, not a database.
CHILD_POLL_INTERVAL = 0.5

# Backstop slack the parent adds over the child-enforced shell timeout, so the
# parent's kill only fires when the child itself wedges.
CHILD_TIMEOUT_GRACE = 30.0


# "spawn" starts a fresh interpreter — no inherited chdb C++ singleton.
_mp_ctx = multiprocessing.get_context("spawn")


# ---------------------------------------------------------------------------
# Child process (runs in spawned process)
# ---------------------------------------------------------------------------


def _child_process_target(
    task_id: int,
    job_id: int,
    result_queue: multiprocessing.Queue,
    shell_spec: ShellSpec | None = None,
) -> None:
    """Sync entry point for the child process — bridges to async."""
    try:
        asyncio.run(_child_run_task(task_id, job_id, result_queue, shell_spec))
    except BaseException as e:
        result_queue.put(
            RunnerResult(
                success=False,
                result_ref=None,
                error=str(e),
            )
        )


async def _child_run_task(
    task_id: int,
    job_id: int,
    result_queue: multiprocessing.Queue,
    shell_spec: ShellSpec | None = None,
) -> None:
    """Set up orch_context, fetch task from DB, execute, send result back.

    Shell tasks enforce their own timeout and poll cancellation here — the
    parent holds no CH client and its kill is only the backstop."""
    async with orch_context():
        async with get_sql_session() as session:
            db_result = await session.execute(select(Task).where(Task.id == task_id))
            task = db_result.scalar_one()

        if shell_spec is not None:
            timeout = parse_task_timeout()
            exec_task = asyncio.create_task(
                asyncio.wait_for(execute_task(task, shell_spec=shell_spec), timeout=timeout)
            )
            monitor = asyncio.create_task(_cancellation_monitor(task.id, exec_task, task.run_epoch))
            try:
                data_result = await exec_task
                result_queue.put(
                    RunnerResult(success=True, result_ref=serialize_task_result(data_result, job_id), error=None)
                )
            except asyncio.CancelledError:
                result_queue.put(RunnerResult(success=False, result_ref=None, error="cancelled"))
            except TimeoutError:
                result_queue.put(RunnerResult(success=False, result_ref=None, error=f"Task timed out after {timeout}s"))
            except Exception as e:
                result_queue.put(RunnerResult(success=False, result_ref=None, error=str(e)))
            finally:
                await monitor  # self-terminates once exec_task is done
            return

        data_result = await execute_task(task)
        result_ref = serialize_task_result(data_result, job_id)

        result_queue.put(
            RunnerResult(
                success=True,
                result_ref=result_ref,
                error=None,
            )
        )


# ---------------------------------------------------------------------------
# Parent process
# ---------------------------------------------------------------------------


class _ChildHandle(NamedTuple):
    """The spawned child + its result queue."""

    proc: BaseProcess
    result_queue: multiprocessing.Queue


class _MpVehicle(TaskVehicle["_ChildHandle", "RunnerResult"]):
    """``TaskVehicle`` for the multiprocessing runner.

    The driver kills the child once the run is cancelled or cleared; shell
    tasks also poll inside the child (``_child_run_task``)."""

    def __init__(self, shell_spec: ShellSpec | None = None) -> None:
        self._shell_spec = shell_spec

    async def launch(self, task: Task, execution_worker_id: int) -> _ChildHandle:
        result_queue = _mp_ctx.Queue()
        proc = _mp_ctx.Process(
            target=_child_process_target,
            args=(task.id, task.job_id, result_queue, self._shell_spec),
            daemon=True,
        )
        proc.start()
        return _ChildHandle(proc, result_queue)

    async def wait(self, handle: _ChildHandle, timeout: float | None) -> tuple[int, str | None, RunnerResult]:
        result = await _poll_child(handle.proc, handle.result_queue, timeout)
        return (0 if result.success else -1), (None if result.success else result.error), result

    async def terminate(self, handle: _ChildHandle) -> None:
        handle.proc.kill()

    def collect(
        self, handle: _ChildHandle, exit_code: int, error: str | None, was_cancelled: bool, payload: RunnerResult
    ) -> RunnerResult:
        if was_cancelled:
            return RunnerResult(False, None, "cancelled")
        return payload

    async def cleanup(self, handle: _ChildHandle) -> None:
        pass

    async def output_argv(self, handle: _ChildHandle) -> None:
        return None  # the child captures its own output


async def _run_task_in_child(
    task: Task,
    execution_worker_id: int,
    shell_spec: ShellSpec | None = None,
) -> tuple[bool, dict | None, str | None]:
    """ExecuteFn for the multiprocessing worker.

    Hands an ``_MpVehicle`` to the shared ``drive_vehicle`` driver. Shell
    tasks enforce timeout and cancellation inside the child; the parent's
    timeout gets ``CHILD_TIMEOUT_GRACE`` slack so it only fires as a backstop
    when the child itself wedges.
    """
    timeout = parse_task_timeout()
    if shell_spec is not None and timeout is not None:
        timeout += CHILD_TIMEOUT_GRACE

    result = await drive_vehicle(
        task,
        execution_worker_id,
        _MpVehicle(shell_spec),
        timeout=timeout,
        poll_interval=POLL_INTERVAL,
        heartbeat_fn=execution_worker_heartbeat,
    )
    return result.success, result.result_ref, result.error


async def _poll_child(
    proc: BaseProcess,
    result_queue: multiprocessing.Queue,
    timeout: float | None,
) -> RunnerResult:
    """Poll queue for child result, enforce timeout, detect crashes."""
    poll_interval = CHILD_POLL_INTERVAL
    elapsed = 0.0

    while True:
        try:
            result = await asyncio.to_thread(
                result_queue.get,
                timeout=poll_interval,
            )
            await asyncio.to_thread(proc.join)
            return result
        except queue.Empty:
            pass

        elapsed += poll_interval

        if timeout is not None and elapsed >= timeout:
            proc.kill()
            await asyncio.to_thread(proc.join, timeout=5)
            return RunnerResult(
                success=False,
                result_ref=None,
                error=f"Task timed out after {timeout}s",
            )

        if not proc.is_alive():
            # The child may have put its result and exited after the last get timed out.
            try:
                return result_queue.get_nowait()
            except queue.Empty:
                pass
            return RunnerResult(
                success=False,
                result_ref=None,
                error=f"Child process exited with code {proc.exitcode}",
            )


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


async def mp_worker_main_loop(
    execution_worker_id: int | None = None,
    max_tasks: int | None = None,
    install_signal_handlers: bool = True,
    max_empty_polls: int | None = None,
) -> int:
    """Main worker loop that spawns a multiprocessing.Process per task.

    Must be called inside an active orch_context(). The main process only
    needs SQL for claiming and status updates, so any ClickHouse call through
    the shared client raises. Container task logs are the exception: with a
    ClickHouse server their flusher opens its own client, but under chdb it
    would use the shared one, so chdb cannot be combined with a runner here.
    Heartbeats continue while the child is running.

    Task timeout is read from AAICLICK_TASK_TIMEOUT env var (seconds).
    When a task exceeds the timeout the child process is killed and the
    task is marked as failed.

    Per-task runner dispatch: tasks with an ``image_source`` run on the
    worker's ``AAICLICK_RUNNER``; tasks without one (including the auto-injected
    build task) run in the multiprocessing child. See ``dispatch.dispatch_execute``.

    Args:
        execution_worker_id: ExecutionWorker ID (registers new worker if None).
        max_tasks: Maximum tasks to execute (None for unlimited).
        install_signal_handlers: Install SIGTERM/SIGINT handlers.
        max_empty_polls: Exit after N consecutive empty polls (test helper).

    Returns:
        Number of tasks successfully executed.
    """
    validate_worker_runner()
    # shortcut: bans chdb with a runner; flush container logs from the child to lift it.
    if is_chdb() and get_worker_runner() is not None:
        raise ValueError("the mp worker cannot combine chdb with AAICLICK_RUNNER; use a ClickHouse server")
    # Delayed import: dispatch imports this module at top level.
    from .dispatch import dispatch_execute  # noqa: PLC0415

    with ch_refused("the mp worker parent must not query ClickHouse — chdb belongs to the task's child process"):
        async with job_cache_sweeper():
            return await _execution_worker_loop(
                execute_fn=dispatch_execute,
                execution_worker_id=execution_worker_id,
                max_tasks=max_tasks,
                install_signal_handlers=install_signal_handlers,
                max_empty_polls=max_empty_polls,
                mode_label="mp",
            )
