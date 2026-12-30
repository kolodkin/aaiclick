"""Tests for the UI change-signal bus and the session listeners that feed it."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from sqlalchemy import create_engine, text, update
from sqlalchemy.orm import Session
from sqlmodel import col

from aaiclick.backend import is_postgres
from aaiclick.testing import until

from ...uuid7 import NIL_ID
from ..background.handler import COMPLETE_JOB_SQL
from ..execution.claiming import cancel_job, complete_task_and_roll_up, update_task_status
from ..execution.execution_worker import register_execution_worker
from ..execution.pg_handler import CLAIM_NEXT_TASK_SQL
from ..execution.runner import register_run
from ..factories import create_job
from ..jobs import get_tasks_for_job
from ..models import TASK_RUNNING, Job, Task
from ..orch_context import get_sql_session
from . import (
    STATE_LISTENING,
    EventBus,
    SignalTransport,
    event_bus,
    get_event_bus,
    get_transport,
    register_session_hooks,
    signal_transport,
    unregister_session_hooks,
)
from . import transport as transport_module
from .hooks import statement_touches_watched
from .local import LocalTransport
from .state import TransportState

SAMPLE_TASK = "aaiclick.orchestration.fixtures.sample_tasks.simple_task"


# Long enough for a Postgres NOTIFY to travel through the listener connection.
SETTLE = 0.3


@asynccontextmanager
async def recording(bus: EventBus) -> AsyncIterator[list[None]]:
    """Subscribe, run the block, then settle, close the bus and return its signals.

    Subscribing first matters: a signal published with no subscriber is dropped."""
    signals: list[None] = []

    async def consume() -> None:
        with bus.subscription() as sub:
            async for signal in sub:
                signals.append(signal)

    consumer = asyncio.create_task(consume())
    await asyncio.sleep(0)
    try:
        yield signals
        await asyncio.sleep(SETTLE)
    finally:
        bus.close()
        await asyncio.wait_for(consumer, 5)


async def test_subscriber_receives_published_signal():
    bus = EventBus()
    async with recording(bus) as signals:
        bus.publish()
    assert len(signals) == 1


async def test_burst_collapses_into_one_pending_signal():
    bus = EventBus()
    async with recording(bus) as signals:
        for _ in range(10):
            bus.publish()
    assert len(signals) == 1


async def test_closed_bus_yields_no_signal():
    bus = EventBus()
    async with recording(bus) as signals:
        bus.close()
    assert signals == []


async def test_publish_after_close_yields_no_signal():
    bus = EventBus()
    async with recording(bus) as signals:
        bus.close()
        bus.publish()
    assert signals == []


def test_event_bus_context_swaps_and_restores():
    default = get_event_bus()
    scoped = EventBus()
    with event_bus(scoped):
        assert get_event_bus() is scoped
    assert get_event_bus() is default


@pytest.mark.parametrize(
    "sql, expected",
    [
        pytest.param("UPDATE tasks SET status = 'x'", True, id="update-tasks"),
        pytest.param("\n    UPDATE jobs SET status = :s WHERE id = :id", True, id="leading-whitespace"),
        pytest.param("insert into groups (id) values (1)", True, id="lowercase-insert"),
        pytest.param("DELETE FROM jobs WHERE id = :id", True, id="delete-jobs"),
        pytest.param("INSERT INTO table_run_refs (table_name) VALUES ('t')", False, id="unwatched-table"),
        pytest.param("SELECT id FROM tasks WHERE status = :s", False, id="select-only"),
        pytest.param("UPDATE tasks_archive SET x = 1", False, id="prefix-not-whole-word"),
        pytest.param(CLAIM_NEXT_TASK_SQL, True, id="claim-cte"),
        pytest.param(COMPLETE_JOB_SQL, True, id="complete-job-comment-header"),
        pytest.param("WITH t AS (SELECT id FROM tasks) SELECT * FROM t", False, id="cte-select-only"),
        pytest.param("-- callers then update tasks\nSELECT id FROM tasks", False, id="write-only-in-line-comment"),
        pytest.param("/* delete from jobs later */ SELECT 1", False, id="write-only-in-block-comment"),
        pytest.param("UPDATE public.tasks SET status = 'x'", True, id="schema-qualified"),
        pytest.param('UPDATE ONLY "public"."jobs" SET status = \'x\'', True, id="only-quoted-schema"),
    ],
)
def test_statement_touches_watched(sql, expected):
    assert statement_touches_watched(sql) is expected


async def _wait_listening(transport: SignalTransport) -> None:
    await until(lambda: transport.state == STATE_LISTENING, timeout=10, what="listening")


def test_register_session_hooks_is_idempotent():
    register_session_hooks()
    register_session_hooks()
    unregister_session_hooks()
    unregister_session_hooks()
    register_session_hooks()


async def test_unregistered_hooks_publish_nothing(orch_ctx, live_bus):
    job = await _quiet_job("events_unregistered")
    unregister_session_hooks()
    try:
        async with recording(live_bus) as signals:
            await cancel_job(job.id)
    finally:
        register_session_hooks()
    assert signals == []


@pytest.mark.skipif(is_postgres(), reason="Postgres selection is covered in test_events_postgres.py")
def test_get_transport_is_local():
    assert isinstance(get_transport(), LocalTransport)


def test_transport_follows_the_session_not_the_configured_backend(monkeypatch):
    """``AAICLICK_SQL_URL`` describes the process, not every session in it.

    Harnesses bind SQLite while the env var names Postgres, and ``pg_notify`` against
    SQLite is a hard error, not a no-op."""
    monkeypatch.setattr(transport_module, "is_postgres", lambda: True)
    engine = create_engine("sqlite://")
    try:
        with Session(engine) as session:
            assert isinstance(get_transport(session), LocalTransport)
    finally:
        engine.dispose()


class RecordingTransport:
    """Stand-in that records which commit hooks fired, in order."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    @property
    def state(self) -> TransportState:
        return STATE_LISTENING

    def before_commit(self, session: Session) -> None:
        self.calls.append("before")

    def after_commit(self, session: Session) -> None:
        self.calls.append("after")

    async def feed(self, bus: EventBus, *, stop: asyncio.Event) -> None:
        await stop.wait()


def test_signal_transport_override_swaps_and_restores():
    default = type(get_transport())
    fake = RecordingTransport()
    with signal_transport(fake):
        assert get_transport() is fake
    assert isinstance(get_transport(), default)


# req: ui, live, signal
async def test_hooks_call_transport_on_either_side_of_commit(orch_ctx):
    """One flagged commit reaches the transport exactly once before and once after."""
    job = await create_job("events_fake_transport", SAMPLE_TASK)
    fake = RecordingTransport()
    with signal_transport(fake):
        await cancel_job(job.id)
    assert fake.calls == ["before", "after"]


async def test_hooks_skip_transport_on_rollback(orch_ctx):
    job = await create_job("events_fake_rollback", SAMPLE_TASK)
    fake = RecordingTransport()
    with signal_transport(fake):
        async with get_sql_session() as session:
            await session.execute(
                text("UPDATE tasks SET status = :status WHERE job_id = :job_id"),
                {"status": TASK_RUNNING, "job_id": job.id},
            )
            await session.rollback()
    assert fake.calls == []


async def _quiet_job(name: str) -> Job:
    """Create a job without signalling, so a recording that follows hears
    only the write under test — no wait for the setup's signals to drain."""
    with signal_transport(RecordingTransport()):
        return await create_job(name, SAMPLE_TASK)


@pytest.fixture
async def live_bus() -> AsyncIterator[EventBus]:
    """A scoped bus fed by the active backend's transport, once it is listening."""
    bus = EventBus()
    stop = asyncio.Event()
    transport = get_transport()
    with event_bus(bus), signal_transport(transport):
        feed = asyncio.create_task(transport.feed(bus, stop=stop))
        await _wait_listening(transport)
        yield bus
    stop.set()
    await feed


async def test_task_status_write_publishes_one_signal(orch_ctx, live_bus):
    job = await _quiet_job("events_status")
    task = (await get_tasks_for_job(job.id))[0]
    async with recording(live_bus) as signals:
        await update_task_status(task.id, TASK_RUNNING)
    assert len(signals) == 1


async def test_register_run_publishes_one_signal(orch_ctx, live_bus):
    """A new attempt changes the task's run count, so the UI must hear about it."""
    job = await _quiet_job("events_register_run")
    task = (await get_tasks_for_job(job.id))[0]
    async with recording(live_bus) as signals:
        await register_run(task.id)
    assert len(signals) == 1


async def test_task_completion_with_job_rollup_publishes_one_signal(orch_ctx, live_bus):
    """The last task's completion and its job's completion share one commit, so one signal."""
    job = await _quiet_job("events_completion")
    task = (await get_tasks_for_job(job.id))[0]
    with signal_transport(RecordingTransport()):
        await update_task_status(task.id, TASK_RUNNING)
    async with recording(live_bus) as signals:
        assert await complete_task_and_roll_up(task.id, job.id, None, expected_epoch=0)
    assert len(signals) == 1


async def test_raw_task_update_publishes(orch_ctx, live_bus):
    job = await _quiet_job("events_raw")
    async with recording(live_bus) as signals:
        async with get_sql_session() as session:
            await session.execute(
                text("UPDATE tasks SET status = :status WHERE job_id = :job_id"),
                {"status": TASK_RUNNING, "job_id": job.id},
            )
            await session.commit()
    assert len(signals) == 1


async def test_orm_update_statement_publishes(orch_ctx, live_bus):
    """``update(Task)`` builds a Core statement, not text — it must be caught too."""
    job = await _quiet_job("events_orm_update")
    task = (await get_tasks_for_job(job.id))[0]
    async with recording(live_bus) as signals:
        async with get_sql_session() as session:
            await session.execute(update(Task).where(col(Task.id) == task.id).values(status=TASK_RUNNING))
            await session.commit()
    assert len(signals) == 1


async def test_cancel_job_publishes(orch_ctx, live_bus):
    job = await _quiet_job("events_cancel")
    async with recording(live_bus) as signals:
        await cancel_job(job.id)
    assert len(signals) == 1


async def test_unrelated_write_publishes_nothing(orch_ctx, live_bus):
    async with recording(live_bus) as signals:
        await register_execution_worker()
    assert signals == []


# req: ui, live, signal, no change
async def test_write_matching_no_row_publishes_nothing(orch_ctx, live_bus):
    """An idle worker's claim poll commits a watched write that changes nothing; it must not signal."""
    async with recording(live_bus) as signals:
        async with get_sql_session() as session:
            await session.execute(
                text("UPDATE tasks SET status = :status WHERE id = :id"), {"status": TASK_RUNNING, "id": NIL_ID}
            )
            await session.commit()
    assert signals == []


# req: ui, live, signal, no change
async def test_rolled_back_write_publishes_nothing(orch_ctx, live_bus):
    job = await _quiet_job("events_rollback")
    async with recording(live_bus) as signals:
        async with get_sql_session() as session:
            await session.execute(
                text("UPDATE tasks SET status = :status WHERE job_id = :job_id"),
                {"status": TASK_RUNNING, "job_id": job.id},
            )
            await session.rollback()
    assert signals == []


# req: ui, live, signal, one process
def test_local_transport_is_not_cross_process():
    """chdb's file lock confines local-mode writers to one process, so a
    waiter in another process can never receive their signals."""
    assert LocalTransport().cross_process is False
