"""Test helpers for task-log capture tests.

``dispatch_with_fake_cli``: run a persisted task through ``dispatch_execute``
against a fake ``docker`` script (kubernetes Pods are driven by the reconciler, see ``test_k8s_worker_loop``).
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock
from uuid import UUID

import pytest

from ...testing import tid
from ..factories import create_job
from ..jobs import get_task
from ..jobs.queries import get_tasks_for_job
from ..models import Task
from . import dispatch, docker_worker, execution_worker
from .execution_worker import JobDispatch, RunnerResult
from .runner import register_run

_SUCCESS = RunnerResult(True, None, None)


# A shell command on the file data plane: reads ``n`` from in.json and writes
# its double to out.json as a native ref.
IO_DOUBLE_COMMAND = [
    "python",
    "-c",
    "import json,os; d=os.environ['AAICLICK_IO_DIR']; k=json.load(open(f'{d}/in.json')); "
    "json.dump({'_aaiclick_type':'native','value':k['n']*2}, open(f'{d}/out.json','w'))",
]


async def dispatch_with_fake_cli(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    cli_env: str,
    script: str,
    spec: JobDispatch,
    *,
    result_row: RunnerResult | None = _SUCCESS,
    container_registers_run: bool = False,
) -> Task:
    """Install ``script`` as the CLI named by ``cli_env``, dispatch a fresh
    task with ``spec`` and return the task as stored afterwards.

    The fake container "writes" ``result_row`` (None: it died before writing
    one) and, with ``container_registers_run``, registers its own run first —
    as a module image's ``execute_task`` does."""
    cli_bin = tmp_path / "cli"
    cli_bin.write_text(script)
    cli_bin.chmod(0o755)
    monkeypatch.setenv(cli_env, str(cli_bin))

    async def fake_result_read(task_id: UUID, run_epoch: int) -> RunnerResult | None:
        if container_registers_run:
            await register_run(task_id)
        return result_row

    monkeypatch.setattr(docker_worker, "read_task_run_result", fake_result_read)
    monkeypatch.setattr(docker_worker, "execution_worker_heartbeat", AsyncMock())
    monkeypatch.setattr(dispatch, "resolve_dispatch", AsyncMock(return_value=spec))

    job = await create_job("fake_cli_job", "aaiclick.orchestration.fixtures.sample_tasks.simple_task")
    task = (await get_tasks_for_job(job.id))[0]
    task.entry_type = spec.entry_type
    success, result_ref, error = await dispatch.dispatch_execute(task, execution_worker_id=tid(1))
    # Persist the outcome the way the worker loop does, so ``stored`` carries
    # status, result and error, not only the logs.
    await execution_worker._handle_task_result(task, tid(1), success, result_ref, error)
    stored = await get_task(task.id)
    assert stored is not None
    return stored
