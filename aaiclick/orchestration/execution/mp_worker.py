"""Multiprocessing worker — runs each task in a dedicated child process.

See docs/architecture/topology.md — "Execution layers".
See docs/architecture/orchestration/task_interface.md — "Where it runs".

Architecture:
- Main process: claims tasks from SQLite, manages status, waits for child
- Child process: sets up its own orch_context, executes task
- The parent hands the child its ClickHouse access (``ch_handoff``): empty
  under ``execution-worker start``, where the child opens ClickHouse itself and
  only one child runs at a time (chdb constraint)

SQLite is accessed from both processes (concurrent access safe with WAL mode).
"""

from __future__ import annotations

import asyncio
import logging
import multiprocessing
import os
import queue
import signal
from collections.abc import Callable
from multiprocessing.connection import Connection
from multiprocessing.process import BaseProcess
from typing import NamedTuple, cast
from uuid import UUID

from sqlmodel import select

from aaiclick.data.object_context.ch_client import ch_refused
from aaiclick.data.object_context.ch_pipe import SERVE_JOIN_TIMEOUT, adopt_ch_handoff, ch_handoff

from ..events import RelayBus, event_bus, get_event_bus
from ..models import Task
from ..orch_context import get_sql_session, orch_context
from ..runner_config import ENTRY_SHELL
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
from .runner import ShellSpec, execute_task, require_container_runner, serialize_task_result
from .runner_env import validate_worker_runner

logger = logging.getLogger(__name__)

# What a child puts on its result queue: a change signal for live views, or its result.
CHANGED = None

# How often the parent checks whether the child process has finished.
# Smaller than POLL_INTERVAL because this polls a local queue, not a database.
CHILD_POLL_INTERVAL = 0.5

# Backstop slack the parent adds over the child-enforced shell timeout, so the
# parent's kill only fires when the child itself wedges.
CHILD_TIMEOUT_GRACE = 30.0

# Seconds cleanup waits for a killed child to be reaped.
CHILD_KILL_JOIN_TIMEOUT = 5.0
# How long one wait for a killed child's running query lasts.
RELEASE_POLL_INTERVAL = 0.5


# "spawn" starts a fresh interpreter — no inherited chdb C++ singleton.
_mp_ctx = multiprocessing.get_context("spawn")


def _kill_child(proc: BaseProcess) -> None:
    """Kill the child and what it started (a shell task's command)."""
    # A reaped child's pid may already name another process group.
    if proc.pid is None or not proc.is_alive():
        return
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        # Gone already, or it died before taking its own group.
        proc.kill()


# ---------------------------------------------------------------------------
# Child process (runs in spawned process)
# ---------------------------------------------------------------------------


def _child_process_target(
    task_id: UUID,
    job_id: UUID,
    result_queue: multiprocessing.Queue,
    shell_spec: ShellSpec | None = None,
    handoff: Connection | None = None,
) -> None:
    """Sync entry point for the child process — bridges to async."""
    # Its own process group: killing the child takes a shell task's command with it.
    os.setpgrp()
    adopt_ch_handoff(handoff)
    try:
        with event_bus(RelayBus(lambda: result_queue.put(CHANGED))):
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
    task_id: UUID,
    job_id: UUID,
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
    """The spawned child, its result queue, and what to call once it is gone."""

    proc: BaseProcess
    result_queue: multiprocessing.Queue
    release: Callable[[float], bool]


class _MpVehicle(TaskVehicle["_ChildHandle", "RunnerResult"]):
    """``TaskVehicle`` for the multiprocessing runner.

    The driver kills the child once the run is cancelled or cleared; shell
    tasks also poll inside the child (``_child_run_task``)."""

    def __init__(self, shell_spec: ShellSpec | None = None) -> None:
        self._shell_spec = shell_spec

    async def launch(self, task: Task, execution_worker_id: UUID) -> _ChildHandle:
        result_queue = _mp_ctx.Queue()
        handoff = ch_handoff()
        proc = _mp_ctx.Process(
            target=_child_process_target,
            args=(task.id, task.job_id, result_queue, self._shell_spec, handoff.value),
            daemon=True,
        )
        try:
            proc.start()
        except BaseException:
            handoff.release(SERVE_JOIN_TIMEOUT)
            raise
        return _ChildHandle(proc, result_queue, handoff.release)

    async def wait(self, handle: _ChildHandle, timeout: float | None) -> tuple[int, str | None, RunnerResult]:
        result = await _poll_child(handle.proc, handle.result_queue, timeout)
        return (0 if result.success else -1), (None if result.success else result.error), result

    async def terminate(self, handle: _ChildHandle) -> None:
        _kill_child(handle.proc)

    def collect(
        self, handle: _ChildHandle, exit_code: int, error: str | None, was_cancelled: bool, payload: RunnerResult
    ) -> RunnerResult:
        if was_cancelled:
            return RunnerResult(False, None, "cancelled")
        return payload

    async def cleanup(self, handle: _ChildHandle) -> None:
        """Leave no child behind: a run that unwinds early (the worker is
        stopping) still has one. The hand-off is released only after it.

        A killed child's last query still runs in this process and cannot be
        stopped, so the run ends when it returns — as if it had run inside the
        task. A stopping worker waits ``SERVE_JOIN_TIMEOUT`` at most.
        """
        if handle.proc.is_alive():
            _kill_child(handle.proc)
            await asyncio.to_thread(handle.proc.join, CHILD_KILL_JOIN_TIMEOUT)
        current = asyncio.current_task()
        if current is not None and current.cancelling():
            await asyncio.to_thread(handle.release, SERVE_JOIN_TIMEOUT)
            return
        # Short waits, so a stop request can interrupt between them.
        while not await asyncio.to_thread(handle.release, RELEASE_POLL_INTERVAL):
            pass

    async def output_argv(self, handle: _ChildHandle) -> None:
        return None  # the child captures its own output


async def _run_task_in_child(
    task: Task,
    execution_worker_id: UUID,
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
    """Wait for the child's result, passing on its change signals; enforce timeout, detect crashes."""
    clock = asyncio.get_running_loop().time
    deadline = None if timeout is None else clock() + timeout

    while True:
        # Read before the queue: all that a dead child sent is there by now.
        alive = proc.is_alive()
        try:
            message = await asyncio.to_thread(result_queue.get, timeout=CHILD_POLL_INTERVAL)
        except queue.Empty:
            if not alive:
                return RunnerResult(
                    success=False,
                    result_ref=None,
                    error=f"Child process exited with code {proc.exitcode}",
                )
        else:
            if message is not CHANGED:
                await asyncio.to_thread(proc.join)
                return message
            get_event_bus().publish()

        if deadline is not None and clock() >= deadline:
            _kill_child(proc)
            await asyncio.to_thread(proc.join, CHILD_KILL_JOIN_TIMEOUT)
            return RunnerResult(
                success=False,
                result_ref=None,
                error=f"Task timed out after {timeout}s",
            )


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


async def mp_worker_main_loop(
    execution_worker_id: UUID | None = None,
    max_tasks: int | None = None,
    install_signal_handlers: bool = True,
    max_empty_polls: int | None = None,
) -> int:
    """Main worker loop that spawns a multiprocessing.Process per task.

    Must be called inside an active orch_context(). The main process only
    needs SQL for claiming and status updates, so any ClickHouse call through
    the shared client raises. A container cannot open the worker's embedded
    chdb files, so a container task of a chdb worker runs without ClickHouse.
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


async def local_workers_main_loop(workers: int, stop: asyncio.Event, max_empty_polls: int | None = None) -> int:
    """Run ``workers`` execution workers in this process, each task in a child.

    For ``local start``: every worker is the shared ``_execution_worker_loop``,
    so claiming, heartbeats and result handling are the code any worker runs.
    The children reach ClickHouse through this process (``ch_handoff``), which
    is what lets several run at once on chdb. Image tasks are refused, as by
    the in-process worker.

    Args:
        workers: Number of execution workers, so of tasks running at once.
        stop: Set to end every worker between iterations.
        max_empty_polls: Exit a worker after N consecutive empty polls (test helper).

    Returns:
        Number of tasks successfully executed, over all workers.
    """

    async def run_in_child(task: Task, execution_worker_id: UUID) -> tuple[bool, dict | None, str | None]:
        require_container_runner(task, None)
        # With its spec the child enforces the task timeout itself.
        spec = ShellSpec(task.command or [], task.command_env) if task.entry_type == ENTRY_SHELL else None
        return await _run_task_in_child(task, execution_worker_id, shell_spec=spec)

    # A stop request for one worker sets that worker's own event, so each gets one.
    stops = [asyncio.Event() for _ in range(workers)]

    async def fan_out_stop() -> None:
        await stop.wait()
        for event in stops:
            event.set()

    async def worker(event: asyncio.Event) -> int:
        try:
            return await _execution_worker_loop(
                execute_fn=run_in_child,
                install_signal_handlers=False,
                max_empty_polls=max_empty_polls,
                mode_label="local-mp",
                stop=event,
            )
        except Exception:
            logger.exception("A local execution worker failed; %d configured, the others go on", workers)
            raise

    fan_out = asyncio.create_task(fan_out_stop())
    try:
        async with job_cache_sweeper():
            # A worker that fails must not take the others, and their running tasks, with it.
            results = await asyncio.gather(*(worker(event) for event in stops), return_exceptions=True)
    finally:
        fan_out.cancel()
    for result in results:
        if isinstance(result, BaseException):
            raise result
    return sum(cast(list[int], results))
