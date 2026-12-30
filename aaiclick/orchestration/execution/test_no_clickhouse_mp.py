"""Jobs on a worker with ClickHouse off (``AAICLICK_CH_URL`` unset).

Own module: the mp child inherits the environment, and ``orch_ctx_no_ch`` is
module-scoped.
"""

import pytest
from sqlmodel import select

from ..factories import create_job
from ..models import TASK_COMPLETED, TASK_PENDING_FAILURE_CLEANUP, Task
from ..orch_context import get_sql_session
from .mp_worker import mp_worker_main_loop

pytestmark = pytest.mark.usefixtures("fast_poll")


async def _run(entrypoint: str) -> Task:
    job = await create_job("no_clickhouse", entrypoint)
    await mp_worker_main_loop(max_tasks=1, install_signal_handlers=False, max_empty_polls=1)
    async with get_sql_session() as session:
        return (await session.execute(select(Task).where(Task.job_id == job.id))).scalar_one()


# req: deploy, modes, no clickhouse
async def test_job_without_objects_completes(orch_ctx_no_ch, monkeypatch):
    monkeypatch.delenv("AAICLICK_CH_URL")
    task = await _run("aaiclick.orchestration.fixtures.sample_tasks.simple_task")
    assert task.status == TASK_COMPLETED


# req: deploy, modes, no clickhouse, object
async def test_task_that_makes_an_object_fails_naming_the_variable(orch_ctx_no_ch, monkeypatch):
    monkeypatch.delenv("AAICLICK_CH_URL")
    task = await _run("aaiclick.orchestration.fixtures.sample_tasks.object_task")
    assert task.status == TASK_PENDING_FAILURE_CLEANUP
    assert "ClickHouse is not set up: set AAICLICK_CH_URL" in (task.error or "")
