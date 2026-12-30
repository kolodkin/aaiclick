from __future__ import annotations

from datetime import datetime

import pytest

from aaiclick.internal_api.errors import NotFound
from aaiclick.internal_api.tasks import get_task_logs
from aaiclick.orchestration.factories import create_job
from aaiclick.orchestration.fixtures.sample_tasks import simple_task
from aaiclick.orchestration.jobs.queries import get_tasks_for_job
from aaiclick.orchestration.logging import flush_task_logs
from aaiclick.orchestration.models import TASK_COMPLETED, TASK_FAILED
from aaiclick.testing import set_task_runs, tid
from aaiclick.view_models import STDERR_STREAM, STDOUT_STREAM, LogLine


def _out(*texts: str) -> list[LogLine]:
    return [LogLine(stream=STDOUT_STREAM, text=t) for t in texts]


def _texts(lines: list[LogLine]) -> list[str]:
    return [line.text for line in lines]


async def test_logs_unavailable_when_task_never_ran(orch_ctx):
    job = await create_job("logs_none", simple_task)
    task = (await get_tasks_for_job(job.id))[0]

    result = await get_task_logs(task.id)

    assert result.available is False
    assert result.lines == []


# req: task, logs, read, latest
async def test_logs_read_from_clickhouse(orch_ctx):
    job = await create_job("logs_ch", simple_task)
    task = (await get_tasks_for_job(job.id))[0]
    run_id = tid(42)
    await flush_task_logs(task.id, job.id, run_id, _out("line one", "line two"))
    await set_task_runs(task.id, [run_id])

    result = await get_task_logs(task.id)

    assert result.available is True
    assert _texts(result.lines) == ["line one", "line two"]


async def test_logs_preserve_stream_tags(orch_ctx):
    job = await create_job("logs_streams", simple_task)
    task = (await get_tasks_for_job(job.id))[0]
    run_id = tid(5)
    await flush_task_logs(
        task.id,
        job.id,
        run_id,
        [LogLine(stream=STDOUT_STREAM, text="to stdout"), LogLine(stream=STDERR_STREAM, text="to stderr")],
    )
    await set_task_runs(task.id, [run_id])

    result = await get_task_logs(task.id)

    assert [(line.stream, line.text) for line in result.lines] == [
        (STDOUT_STREAM, "to stdout"),
        (STDERR_STREAM, "to stderr"),
    ]


@pytest.mark.parametrize(
    "attempt, expected_text, expected_attempt",
    [
        pytest.param(None, "second attempt", 2, id="defaults_to_latest"),
        # A retried task's earlier run stays reachable by its 1-based attempt.
        pytest.param(1, "first attempt", 1, id="earlier_attempt"),
    ],
)
async def test_logs_read_one_attempt(orch_ctx, attempt, expected_text, expected_attempt):
    job = await create_job("logs_attempt", simple_task)
    task = (await get_tasks_for_job(job.id))[0]
    await flush_task_logs(task.id, job.id, tid(1), _out("first attempt"))
    await flush_task_logs(task.id, job.id, tid(2), _out("second attempt"))
    await set_task_runs(task.id, [tid(1), tid(2)], [TASK_FAILED, TASK_COMPLETED])

    result = await get_task_logs(task.id, attempt=attempt)

    assert _texts(result.lines) == [expected_text]
    assert result.attempt == expected_attempt
    assert [(a.attempt, a.status) for a in result.attempts] == [(1, TASK_FAILED), (2, TASK_COMPLETED)]


async def test_logs_attempts_carry_times(orch_ctx):
    """Attempts list each run's start and end even when no run wrote logs."""
    job = await create_job("logs_attempt_times", simple_task)
    task = (await get_tasks_for_job(job.id))[0]
    await set_task_runs(task.id, [tid(11), tid(12)], [TASK_FAILED, TASK_COMPLETED])

    result = await get_task_logs(task.id)

    assert result.available is False
    assert [a.attempt for a in result.attempts] == [1, 2]
    assert all(isinstance(a.started_at, datetime) for a in result.attempts)
    assert all(a.completed_at is not None for a in result.attempts)


@pytest.mark.parametrize(
    "run_ids, attempt",
    [
        pytest.param([1, 2], 3, id="past_last_run"),
        pytest.param([1, 2], 0, id="zero_is_not_latest"),
        pytest.param([], 1, id="never_ran"),
    ],
)
async def test_logs_unknown_attempt_raises(orch_ctx, run_ids, attempt):
    job = await create_job("logs_bad_attempt", simple_task)
    task = (await get_tasks_for_job(job.id))[0]
    await set_task_runs(task.id, [tid(r) for r in run_ids])

    with pytest.raises(NotFound):
        await get_task_logs(task.id, attempt=attempt)


# req: task, logs, read, tail
async def test_logs_tail_returns_last_n_in_order(orch_ctx):
    job = await create_job("logs_tail", simple_task)
    task = (await get_tasks_for_job(job.id))[0]
    run_id = tid(99)
    await flush_task_logs(task.id, job.id, run_id, _out("a", "b", "c", "d"))
    await set_task_runs(task.id, [run_id])

    result = await get_task_logs(task.id, tail=2)

    assert result.available is True
    assert _texts(result.lines) == ["c", "d"]


async def test_logs_unavailable_when_run_has_no_lines(orch_ctx):
    job = await create_job("logs_empty", simple_task)
    task = (await get_tasks_for_job(job.id))[0]
    await set_task_runs(task.id, [tid(7)])

    result = await get_task_logs(task.id)

    assert result.available is False
    assert result.lines == []


async def test_logs_not_found_raises(orch_ctx):
    with pytest.raises(NotFound):
        await get_task_logs(tid(999999999))


async def test_logs_preserve_stream(orch_ctx):
    job = await create_job("logs_stream", simple_task)
    task = (await get_tasks_for_job(job.id))[0]
    run_id = tid(71)
    await flush_task_logs(
        task.id,
        job.id,
        run_id,
        [
            LogLine(stream=STDOUT_STREAM, text="out line"),
            LogLine(stream=STDERR_STREAM, text="err line"),
        ],
    )
    await set_task_runs(task.id, [run_id])

    result = await get_task_logs(task.id)

    assert [(line.stream, line.text) for line in result.lines] == [
        (STDOUT_STREAM, "out line"),
        (STDERR_STREAM, "err line"),
    ]


async def test_logs_preserve_per_line_created_at(orch_ctx):
    job = await create_job("logs_ts", simple_task)
    task = (await get_tasks_for_job(job.id))[0]
    run_id = tid(72)
    early = datetime(2020, 1, 1, 0, 0, 0)
    late = datetime(2020, 1, 1, 0, 0, 5)
    await flush_task_logs(
        task.id,
        job.id,
        run_id,
        [
            LogLine(stream=STDOUT_STREAM, text="first", created_at=early),
            LogLine(stream=STDOUT_STREAM, text="second", created_at=late),
        ],
    )
    await set_task_runs(task.id, [run_id])

    result = await get_task_logs(task.id)

    stamps = [line.created_at for line in result.lines]
    assert stamps[0].replace(microsecond=0) == early
    assert stamps[1].replace(microsecond=0) == late
