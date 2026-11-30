"""Default (text) output of the read-only CLI verbs, over one seeded state."""

import json

import pytest

from aaiclick.data.object_context import create_object_from_value
from aaiclick.orchestration.jobs import get_tasks_for_job
from aaiclick.orchestration.orch_context import task_scope
from aaiclick.orchestration.registered_jobs import register_job, run_job
from aaiclick.snowflake import get_snowflake_id
from aaiclick.testing import run_cli

_ENTRYPOINT = "aaiclick.orchestration.fixtures.sample_tasks.simple_task"


@pytest.fixture(scope="module")
async def seeded(orch_shared_ctx, tmp_path_factory) -> dict[str, int]:
    """A pending job, a scheduled registration, a user with a token, a global
    object and a dashboard over it."""
    job = await run_job("cli_out", _ENTRYPOINT, kwargs={"x": 1})
    (task,) = await get_tasks_for_job(job.id)
    await register_job(name="cli_reg", entrypoint=_ENTRYPOINT, schedule="0 * * * *")
    await run_cli("user", "create", "cli_alice", "--password", "pw-123456789", "--email", "a@example.com")
    await run_cli("token", "create", "cli_alice", "--name", "cli_tok")
    synthetic_id = get_snowflake_id()
    async with task_scope(task_id=synthetic_id, job_id=synthetic_id, run_id=synthetic_id):
        await create_object_from_value({"id": [1, 2], "name": ["a", "b"]}, name="cli_obj", scope="global")
    board = tmp_path_factory.mktemp("dash") / "board.json"
    board.write_text(json.dumps({"html": "<div></div>", "queries": {"rows": {"object": "cli_obj", "where": "id > 0"}}}))
    await run_cli("view", "dashboards", "save", "cli_board", "--file", str(board))
    return {"job": job.id, "task": task.id}


# req: designs/api_server/cli-rendering-contract
@pytest.mark.parametrize(
    "argv, expected",
    [
        pytest.param(("job", "list"), ["Name", "cli_out", "Showing 1-1 of 1"], id="job-list"),
        pytest.param(("job", "get", "{job}"), ["Name:         cli_out", "Started at:   -"], id="job-get"),
        pytest.param(
            ("job", "stats", "{job}"), ["## Job: cli_out", "| Task | Status | Queue | Exec |"], id="job-stats"
        ),
        pytest.param(("task", "get", "{task}"), [f"Entrypoint:   {_ENTRYPOINT}", "Kwargs:"], id="task-get"),
        pytest.param(("registered-job", "list"), ["cli_reg", "0 * * * *", "Showing 1-1 of 1"], id="registered-list"),
        pytest.param(("execution-worker", "list"), ["No execution workers found"], id="worker-list-empty"),
        pytest.param(("user", "list"), ["cli_alice", "Showing 1-1 of 1"], id="user-list"),
        pytest.param(("token", "list", "cli_alice"), ["cli_tok", "Prefix"], id="token-list"),
        pytest.param(("audit", "list"), ["No audit entries found"], id="audit-list-empty"),
        pytest.param(("data", "list"), ["cli_obj", "Total: 1"], id="data-list"),
        pytest.param(("data", "get", "cli_obj"), ["Name:      cli_obj", "Columns:", "  id: Int64"], id="data-get"),
        pytest.param(("data", "query", "cli_obj", "--csv", "--order-by", "id"), ["1,", "2,"], id="data-query-csv"),
        pytest.param(("view", "dashboards", "list"), ["cli_board", "Scope"], id="dashboards-list"),
        pytest.param(
            ("view", "dashboards", "get", "cli_board"), ["  rows: cli_obj where id > 0", "HTML:"], id="dashboard-get"
        ),
        pytest.param(
            ("view", "dashboards", "run", "cli_board"), ["rows: 2 row(s), columns id, name"], id="dashboard-run"
        ),
    ],
)
async def test_text_output(seeded, capsys, argv, expected):
    await run_cli(*(a.format(**seeded) for a in argv))
    out = capsys.readouterr().out
    for want in expected:
        assert want in out, out
