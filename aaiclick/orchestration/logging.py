"""Task logging utilities for orchestration backend.

See docs/architecture/orchestration/orchestration.md — "Task Logs".

Task stdout/stderr is captured to the SQL ``task_logs`` table and/or the console
(:func:`task_logs_destination`), streamed to the table every
``LOG_FLUSH_INTERVAL`` seconds through :func:`stream_to_task_logs`. Module tasks feed it from inside the task process
(:func:`capture_task_output`); shell tasks and ``jvm`` containers are fed by the
host (``execution.runner``'s ``execute_shell_task`` / ``follow_vehicle_output``).
All runs surface their logs through one cross-host read path
(:func:`read_task_logs`) no matter which host wrote them.
"""

import asyncio
import logging
import os
import sys
import traceback
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Literal, cast, get_args
from uuid import UUID

from sqlalchemy import insert
from sqlmodel import col, select

from aaiclick.async_wait import wait_or_timeout
from aaiclick.log_models import MAX_TASK_LOG_LINES, STDERR_STREAM, STDOUT_STREAM, LogLine, LogStream

from .models import TaskLog
from .sql_context import get_sql_session

logger = logging.getLogger(__name__)


TASK_LOGS_BOTH = "both"
TASK_LOGS_DB = "db"
TASK_LOGS_CONSOLE = "console"
TaskLogsDestination = Literal["both", "db", "console"]


def task_logs_destination() -> TaskLogsDestination:
    """Where captured task output goes, from ``AAICLICK_TASK_LOGS``:
    ``"both"`` (the default), ``"db"`` (``task_logs`` only — what the
    UI log panel reads) or ``"console"`` (the process's stdout/stderr only)."""
    value = os.environ.get("AAICLICK_TASK_LOGS") or TASK_LOGS_BOTH
    allowed = get_args(TaskLogsDestination)
    if value not in allowed:
        raise ValueError(f"AAICLICK_TASK_LOGS must be one of {list(allowed)}, got {value!r}")
    return cast(TaskLogsDestination, value)


# How often a running task's captured output is drained to task_logs.
# Matches the UI poll interval — flushing faster buys nothing.
LOG_FLUSH_INTERVAL = 2.0


class LogSink:
    """Split captured stdout / stderr into lines, buffered for a batch
    write (``keep``) and/or echoed to the console (``console``, each line
    prefixed with ``prefix``).

    ``write`` is sync — ``print`` drives it through ``_SinkWriter``. Each
    stream keeps its own partial-line buffer, so a line carries the stream
    that emitted it. Kept lines are drained by a periodic flusher while the
    task runs and finally on exit.
    """

    def __init__(self, *, keep: bool = True, console: bool = False, prefix: str = "") -> None:
        self._partial: dict[LogStream, str] = {STDOUT_STREAM: "", STDERR_STREAM: ""}
        self._lines: list[LogLine] = []
        self._keep = keep
        self._console = {STDOUT_STREAM: sys.stdout, STDERR_STREAM: sys.stderr} if console else None
        self._prefix = prefix

    def _emit(self, stream: LogStream, text: str) -> None:
        if self._console is not None:
            out = self._console[stream]
            out.write(f"{self._prefix}{text}\n")
            out.flush()
        if self._keep:
            self._lines.append(LogLine(stream=stream, text=text))

    def write(self, stream: LogStream, data: str) -> None:
        parts = (self._partial[stream] + data).split("\n")
        self._partial[stream] = parts.pop()
        for part in parts:
            self._emit(stream, part)

    def drain(self) -> list[LogLine]:
        """Return completed lines accumulated so far and clear them.

        Partial-line buffers stay untouched — a half-written line is never
        emitted early."""
        lines, self._lines = self._lines, []
        return lines

    def finalize(self) -> list[LogLine]:
        """Return all captured lines, flushing any unterminated trailing line."""
        for stream in (STDOUT_STREAM, STDERR_STREAM):
            if self._partial[stream]:
                self._emit(stream, self._partial[stream])
                self._partial[stream] = ""
        return self.drain()


class _SinkFlusher:
    """Incrementally write a sink's completed lines to ``task_logs``.

    ``run`` loops until ``request_stop``; the owner signals stop, awaits
    ``run`` so an in-flight flush completes (cancelling mid-write would lose
    the drained-but-unwritten batch), then calls ``flush_final`` for the tail.
    Reads ``LOG_FLUSH_INTERVAL`` through the module on every tick so tests can
    monkeypatch it.
    """

    def __init__(self, sink: LogSink, task_id: UUID, job_id: UUID, run_id: UUID) -> None:
        self._sink = sink
        self._task_id = task_id
        self._job_id = job_id
        self._run_id = run_id
        self._stop = asyncio.Event()

    def request_stop(self) -> None:
        """Signal ``run`` to exit at its next check; awaiting ``run`` after
        this drains gracefully instead of dropping an in-flight flush."""
        self._stop.set()

    async def flush_pending(self) -> None:
        await flush_task_logs(self._task_id, self._job_id, self._run_id, self._sink.drain())

    async def flush_final(self) -> None:
        await flush_task_logs(self._task_id, self._job_id, self._run_id, self._sink.finalize())

    async def run(self) -> None:
        while not await wait_or_timeout(self._stop, LOG_FLUSH_INTERVAL):
            await self.flush_pending()


class _SinkWriter:
    """File-like stand-in for ``sys.stdout`` / ``sys.stderr`` that feeds a sink.

    ``source`` tags the sink rows with the stream this writer fronts so the
    captured lines carry their origin."""

    def __init__(self, sink: LogSink, source: LogStream):
        self._sink = sink
        self._source = source

    def write(self, data: str) -> int:
        self._sink.write(self._source, data)
        return len(data)

    def flush(self) -> None:
        pass


async def flush_task_logs(task_id: UUID, job_id: UUID, run_id: UUID, lines: list[LogLine]) -> None:
    """Best-effort batch insert of captured log lines into ``task_logs``.

    The database assigns row ids in insert order, so a later flush of the same
    run, from this follower or another, sorts after the lines already stored.
    NUL characters are dropped: PostgreSQL ``TEXT`` rejects them, which would
    lose the whole batch. A failed write must not fail the task, so errors are
    logged and swallowed.
    """
    if not lines:
        return
    try:
        rows = [
            {
                "task_id": task_id,
                "job_id": job_id,
                "run_id": run_id,
                "stream": line.stream,
                "line": line.text.replace("\x00", ""),
                "created_at": line.created_at,
            }
            for line in lines
        ]
        async with get_sql_session() as session:
            await session.execute(insert(TaskLog), rows)
            await session.commit()
    except Exception:
        logger.error("Failed to write task_logs for task %s run %s", task_id, run_id, exc_info=True)


async def read_task_logs(task_id: UUID, run_id: UUID, tail: int = MAX_TASK_LOG_LINES) -> list[LogLine]:
    """Return the last ``tail`` (at most ``MAX_TASK_LOG_LINES``) captured log lines
    of one task attempt from ``task_logs``.

    Each line carries its ``stream`` and emit time. Lines come back in
    emission order, fetched with an ``id``-descending ``LIMIT``.
    """
    async with get_sql_session() as session:
        result = await session.execute(
            select(TaskLog)
            .where(col(TaskLog.run_id) == run_id, col(TaskLog.task_id) == task_id)
            .order_by(col(TaskLog.id).desc())
            .limit(min(tail, MAX_TASK_LOG_LINES))
        )
        rows = list(result.scalars())
    return [LogLine(stream=row.stream, text=row.line, created_at=row.created_at) for row in reversed(rows)]


async def last_task_log_time(task_id: UUID, run_id: UUID) -> datetime | None:
    """Emit time of the newest stored line of one attempt, or None when it has
    none. A worker resuming a log follower after adopting a Pod starts from
    here."""
    lines = await read_task_logs(task_id, run_id, tail=1)
    return lines[0].created_at.replace(tzinfo=UTC) if lines else None


@asynccontextmanager
async def stream_to_task_logs(
    task_id: UUID, job_id: UUID, run_id: UUID | None, *, console_prefix: str = ""
) -> AsyncIterator[LogSink]:
    """Yield the sink every capture path feeds, routed per
    :func:`task_logs_destination`. Lines bound for ``task_logs`` are flushed
    every ``LOG_FLUSH_INTERVAL`` seconds and finally on exit, so long-running
    tasks are tailed live; ``run_id=None`` (no run to key them by) sends to the
    console only. Console lines carry ``console_prefix``."""
    destination = task_logs_destination()
    console = destination != TASK_LOGS_DB
    if run_id is None or destination == TASK_LOGS_CONSOLE:
        sink = LogSink(keep=False, console=console, prefix=console_prefix)
        try:
            yield sink
        finally:
            sink.finalize()
        return
    sink = LogSink(console=console, prefix=console_prefix)
    flusher = _SinkFlusher(sink, task_id, job_id, run_id)
    flusher_task = asyncio.create_task(flusher.run())
    try:
        yield sink
    finally:
        flusher.request_stop()
        await flusher_task
        await flusher.flush_final()


@asynccontextmanager
async def capture_task_output(task_id: UUID, job_id: UUID, run_id: UUID):
    """
    Context manager to capture stdout and stderr for one task run.

    ``sys.stdout`` / ``sys.stderr`` are swapped for writers feeding a
    :func:`stream_to_task_logs` sink. ``logging`` is left alone: a record is
    captured only if its handler writes to the swapped streams. A body that
    never awaits starves the periodic flusher — its output lands at exit.

    Args:
        task_id: Task ID the captured rows are keyed by.
        job_id: Job ID recorded on each row.
        run_id: Per-attempt snowflake ID — each retry keeps its own log stream.
    """
    original_stdout = sys.stdout
    original_stderr = sys.stderr
    async with stream_to_task_logs(task_id, job_id, run_id) as sink:
        try:
            sys.stdout = _SinkWriter(sink, STDOUT_STREAM)
            sys.stderr = _SinkWriter(sink, STDERR_STREAM)
            try:
                yield
            except Exception:
                # The run's own log keeps why it failed; ``Task.error`` holds only
                # the latest attempt's one-line message.
                traceback.print_exc()
                raise
        finally:
            sys.stdout = original_stdout
            sys.stderr = original_stderr
