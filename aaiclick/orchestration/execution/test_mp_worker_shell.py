"""Tests for shell tasks on the subprocess runner's task child."""

from aaiclick.data.object.refs import native_ref
from aaiclick.orchestration.execution.log_test_helpers import IO_DOUBLE_COMMAND
from aaiclick.orchestration.execution.mp_worker import _run_task_in_child
from aaiclick.orchestration.execution.runner import ShellSpec
from aaiclick.orchestration.factories import create_job, create_task
from aaiclick.orchestration.fixtures.sample_tasks import simple_task
from aaiclick.orchestration.jobs.queries import get_task
from aaiclick.orchestration.logging import read_task_logs
from aaiclick.orchestration.models import Task
from aaiclick.orchestration.orch_context import commit_tasks
from aaiclick.testing import get_task_runs, tid


async def _persisted_shell_task(command, command_env=None) -> Task:
    """A shell Task committed under a real job — the child fetches it from the DB."""
    job = await create_job("shell_host_job", simple_task)
    task = create_task(None, entry_type="shell", command=command, command_env=command_env)
    await commit_tasks(task, job.id)
    return task


# req: task, shell, place, child
async def test_shell_in_child_succeeds_on_exit_zero(orch_ctx_no_ch):
    task = await _persisted_shell_task(["true"])
    success, result_ref, error = await _run_task_in_child(task, tid(1), shell_spec=ShellSpec(["true"], None))
    assert success is True
    assert result_ref is None
    assert error is None


async def test_shell_in_child_fails_on_nonzero(orch_ctx_no_ch):
    task = await _persisted_shell_task(["false"])
    success, _, error = await _run_task_in_child(task, tid(1), shell_spec=ShellSpec(["false"], None))
    assert success is False
    assert "exit" in (error or "")


# req: task, interface, environment, host
async def test_shell_in_child_command_env_overlaid(orch_ctx_no_ch):
    cmd = ["python", "-c", "import os,sys; sys.exit(0 if os.environ.get('K')=='v' else 3)"]
    task = await _persisted_shell_task(cmd, {"K": "v"})
    success, _, _ = await _run_task_in_child(task, tid(1), shell_spec=ShellSpec(cmd, {"K": "v"}))
    assert success is True


# req: task, shell, place, child, logs
# req: task, logs, source, shell
async def test_shell_in_child_streams_logs_to_task_logs(orch_ctx_no_ch):
    """Shell output is captured to task_logs under a registered run_id."""
    cmd = ["sh", "-c", "echo first line; echo second line"]
    task = await _persisted_shell_task(cmd)

    success, _, _ = await _run_task_in_child(task, tid(1), shell_spec=ShellSpec(cmd, None))
    assert success is True

    refreshed = await get_task(task.id)
    assert refreshed is not None
    (run,) = await get_task_runs(task.id)
    lines = await read_task_logs(task.id, run.run_id)
    assert [line.text for line in lines] == ["first line", "second line"]


# req: task, interface, result, stored
# req: task, shell, place, child
async def test_mp_shell_task_result_reaches_result_ref(orch_ctx_no_ch):
    """The child reads in.json, writes out.json, and the result rides back as
    a serialized native ref."""
    job = await create_job("shell_host_job", simple_task)
    task = create_task(None, {"n": 21}, entry_type="shell", command=IO_DOUBLE_COMMAND)
    await commit_tasks(task, job.id)
    success, result_ref, error = await _run_task_in_child(task, tid(1), shell_spec=ShellSpec(IO_DOUBLE_COMMAND, None))
    assert (success, error) == (True, None)
    assert result_ref == native_ref(42)
