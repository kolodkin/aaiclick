from __future__ import annotations

import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta

import pytest

from aaiclick.log_models import STDERR_STREAM, STDOUT_STREAM, LogLine
from aaiclick.orchestration import logging as orch_logging
from aaiclick.orchestration.logging import (
    LogSink,
    capture_task_output,
    flush_task_logs,
    last_task_log_time,
    read_task_logs,
)
from aaiclick.snowflake.snowflake_id import SnowflakeGenerator
from aaiclick.testing import tid, until


# req: task, logs, captured, stream
def test_sink_tags_lines_with_their_stream():
    sink = LogSink()
    sink.write(STDOUT_STREAM, "out line\n")
    sink.write(STDERR_STREAM, "err line\n")
    lines = sink.finalize()
    assert [(line.stream, line.text) for line in lines] == [
        (STDOUT_STREAM, "out line"),
        (STDERR_STREAM, "err line"),
    ]


def test_sink_drain_returns_completed_lines_and_clears():
    sink = LogSink()
    sink.write(STDOUT_STREAM, "a\nb\n")
    assert [line.text for line in sink.drain()] == ["a", "b"]
    assert sink.drain() == []


def test_sink_drain_holds_back_partial_line():
    sink = LogSink()
    sink.write(STDOUT_STREAM, "complete\npartial")
    assert [line.text for line in sink.drain()] == ["complete"]
    sink.write(STDOUT_STREAM, " tail\n")
    assert [line.text for line in sink.drain()] == ["partial tail"]


def test_sink_finalize_after_drain_flushes_partials():
    sink = LogSink()
    sink.write(STDOUT_STREAM, "done\nhalf")
    sink.drain()
    assert [line.text for line in sink.finalize()] == ["half"]


# capture_task_output / read_task_logs round trips through the SQL database


# req: task, logs, captured
# req: task, logs, captured, stream
@pytest.mark.parametrize(
    "emit, stream",
    [
        # Lambdas resolve sys.stdout / sys.stderr at call time, after capture swaps them.
        pytest.param(lambda text: print(text), STDOUT_STREAM, id="stdout"),
        pytest.param(lambda text: print(text, file=sys.stderr), STDERR_STREAM, id="stderr"),
    ],
)
async def test_capture_task_output_stream(orch_ctx_no_ch, emit, stream):
    """Text printed inside the capture scope lands in task_logs under its stream."""
    task_id, job_id, run_id = tid(12345), tid(99), tid(555)

    async with capture_task_output(task_id, job_id, run_id):
        emit("Hello, world!")

    lines = await read_task_logs(task_id, run_id)
    assert any(line.text == "Hello, world!" and line.stream == stream for line in lines)


# req: task, logs, live
async def test_capture_task_output_streams_mid_run(orch_ctx_no_ch, monkeypatch):
    """Completed lines are readable from task_logs while the task body is still running."""
    monkeypatch.setattr("aaiclick.orchestration.logging.LOG_FLUSH_INTERVAL", 0.05)
    task_id, job_id, run_id = tid(71), tid(1), tid(9101)
    async with capture_task_output(task_id, job_id, run_id):
        print("early line")
        flushed = await until(lambda: read_task_logs(task_id, run_id), timeout=30, what="'early line' in task_logs")
        mid_run_lines = [line.text for line in flushed]
        print("late line")
    assert mid_run_lines == ["early line"]
    final = [line.text for line in await read_task_logs(task_id, run_id)]
    assert final == ["early line", "late line"]


async def test_last_task_log_time_is_newest_line(orch_ctx_no_ch):
    task_id, job_id, run_id = tid(777), tid(99), tid(556)
    assert await last_task_log_time(task_id, run_id) is None
    await flush_task_logs(task_id, job_id, run_id, [LogLine(stream=STDOUT_STREAM, text="first")])
    await flush_task_logs(task_id, job_id, run_id, [LogLine(stream=STDOUT_STREAM, text="second")])

    newest = await last_task_log_time(task_id, run_id)
    assert newest is not None

    lines = await read_task_logs(task_id, run_id)
    assert newest.utcoffset() == timedelta(0)
    assert newest.replace(tzinfo=None) == lines[-1].created_at >= lines[0].created_at


# req: task, logs, live, second follower
async def test_second_flush_of_a_run_appends(orch_ctx_no_ch):
    task_id, job_id, run_id = tid(9101), tid(9102), tid(9103)
    await flush_task_logs(task_id, job_id, run_id, [LogLine(stream=STDOUT_STREAM, text="first")])
    await flush_task_logs(task_id, job_id, run_id, [LogLine(stream=STDOUT_STREAM, text="second")])
    assert [line.text for line in await read_task_logs(task_id, run_id)] == ["first", "second"]


async def test_read_task_logs_returns_one_run_only(orch_ctx_no_ch):
    await flush_task_logs(tid(9201), tid(9202), tid(9203), [LogLine(stream=STDOUT_STREAM, text="run a")])
    await flush_task_logs(tid(9201), tid(9202), tid(9204), [LogLine(stream=STDERR_STREAM, text="run b")])
    assert [line.text for line in await read_task_logs(tid(9201), tid(9204))] == ["run b"]


async def test_read_task_logs_tail_keeps_the_last_lines_in_order(orch_ctx_no_ch):
    lines = [LogLine(stream=STDOUT_STREAM, text=text) for text in ("one", "two", "three")]
    await flush_task_logs(tid(9401), tid(9402), tid(9403), lines)
    assert [line.text for line in await read_task_logs(tid(9401), tid(9403), tail=2)] == ["two", "three"]


@asynccontextmanager
async def _raising_session() -> AsyncIterator[None]:
    raise RuntimeError("database unreachable")
    yield


async def test_flush_task_logs_swallows_a_failed_write(orch_ctx_no_ch, monkeypatch):
    monkeypatch.setattr(orch_logging, "get_sql_session", _raising_session)
    await flush_task_logs(tid(9301), tid(9302), tid(9303), [LogLine(stream=STDOUT_STREAM, text="lost")])


def _no_snowflake_ids(self: SnowflakeGenerator) -> int:
    raise ConnectionError("clickhouse down")


async def test_flush_task_logs_mints_no_snowflake_id(orch_ctx_no_ch, monkeypatch):
    """A log write must not reach ClickHouse, where distributed mode mints snowflake ids."""
    monkeypatch.setattr(SnowflakeGenerator, "generate", _no_snowflake_ids)
    await flush_task_logs(tid(9501), tid(9502), tid(9503), [LogLine(stream=STDOUT_STREAM, text="kept")])
    assert [line.text for line in await read_task_logs(tid(9501), tid(9503))] == ["kept"]


async def test_flush_task_logs_strips_nul_characters(orch_ctx_no_ch):
    """PostgreSQL TEXT rejects NUL, which would drop the whole batch."""
    await flush_task_logs(tid(9601), tid(9602), tid(9603), [LogLine(stream=STDOUT_STREAM, text="a\x00b")])
    assert [line.text for line in await read_task_logs(tid(9601), tid(9603))] == ["ab"]
