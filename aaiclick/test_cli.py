"""Tests for the argparse CLI: parsers, ``main()`` dispatch, and handler output."""

import json
import re
from pathlib import Path
from unittest.mock import MagicMock, patch
from uuid import UUID

import pytest
from sqlmodel import select

from aaiclick.__main__ import (
    _export_format,
    _parse_command_env,
    _parse_set_kwargs,
    _run_internal_api,
    build_parser,
    main,
)
from aaiclick.data.object_context import create_object_from_value
from aaiclick.orchestration import cli
from aaiclick.orchestration.models import JOB_COMPLETED, JOB_FAILED, TASK_FAILED, Job, JobStatus, RegisteredJob, Task
from aaiclick.orchestration.registered_jobs import register_job, run_job
from aaiclick.orchestration.sql_context import get_sql_session
from aaiclick.testing import run_cli, tid

# A real importable callable, so ``register-job`` passes entrypoint validation.
_VALID_ENTRYPOINT = "aaiclick.orchestration.fixtures.sample_tasks.simple_task"


async def _only_task() -> Task:
    async with get_sql_session() as session:
        return (await session.execute(select(Task))).scalar_one()


async def _only_registered_job() -> RegisteredJob:
    async with get_sql_session() as session:
        return (await session.execute(select(RegisteredJob))).scalar_one()


def test_run_job_parser_shell_flags():
    parser = build_parser()
    args = parser.parse_args(
        [
            "run-job",
            "j",
            "--entry-type",
            "shell",
            "--command",
            "python main.py",
            "--command-env",
            "K=v",
            "--command-env",
            "OTHER=2",
            "--image",
            "python:3.12",
        ]
    )
    assert args.command == "run-job"
    assert args.entry_type == "shell"
    assert args.command_str == "python main.py"
    assert args.command_env == ["K=v", "OTHER=2"]
    assert args.image == "python:3.12"


def test_parse_command_env_pairs():
    assert _parse_command_env(["K=v", "A=b=c"]) == {"K": "v", "A": "b=c"}
    assert _parse_command_env(None) is None
    assert _parse_command_env([]) is None


def test_parse_command_env_rejects_missing_equals():
    with pytest.raises(ValueError, match="KEY=VALUE"):
        _parse_command_env(["bad"])


# req: task, shell, submit
async def test_run_job_persists_shell_flags(orch_ctx):
    await run_cli(
        "run-job",
        "j",
        "--entry-type",
        "shell",
        "--command",
        "python main.py --flag",
        "--command-env",
        "K=v",
    )

    task = await _only_task()
    assert task.entry_type == "shell"
    assert task.command == ["python", "main.py", "--flag"]
    assert task.command_env == {"K": "v"}


# req: image, source, one kind
async def test_run_job_rejects_image_with_build(orch_ctx, capsys):
    """``--image`` and ``--build`` reach ``run_job`` together: the CLI reports
    the refusal and exits 1 instead of a traceback."""
    with pytest.raises(SystemExit) as exc_info:
        await run_cli("run-job", "m.j", "--image", "python:3.12", "--build")

    assert exc_info.value.code == 1
    assert "mutually exclusive" in capsys.readouterr().err


# req: job, register, build
def test_register_job_build_flag_parses():
    args = build_parser().parse_args(["register-job", "m.f", "--build", "--git-remote", "git@x:r.git"])
    assert args.build is True
    assert args.git_remote == "git@x:r.git"


@pytest.mark.parametrize("command", ["register-job", "run-job"])
def test_runner_flag_is_gone(command):
    with pytest.raises(SystemExit):
        build_parser().parse_args([command, "m.f", "--runner", "docker"])


# req: cli, output, commands
def test_cli_reference_lists_every_command():
    page = (Path(__file__).resolve().parents[1] / "docs/user_guide/cli.md").read_text()
    commands = re.findall(r"\{([a-z,-]+)\}", build_parser().format_usage())[0].split(",")
    assert {c for c in commands if f"`{c}" not in page} == set()


# req: cli, output, error
async def test_cli_reports_an_unexpected_error_without_a_traceback(capsys):
    with pytest.raises(SystemExit) as exc_info:
        await run_cli("run-job", "j", "--command-env", "bad")

    assert exc_info.value.code == 1
    err = capsys.readouterr().err
    assert err == "error: ValueError: --command-env expects KEY=VALUE, got 'bad'\n"


# req: cli, output, error, debug
async def test_cli_debug_env_reraises_for_the_traceback(monkeypatch):
    monkeypatch.setenv("AAICLICK_DEBUG", "1")

    with pytest.raises(ValueError, match="KEY=VALUE"):
        await run_cli("run-job", "j", "--command-env", "bad")


# req: job, register, image
# req: job, register, name, default
async def test_register_job_persists_image(orch_ctx, capsys):
    await run_cli("register-job", "myapp.jobs.etl", "--image", "myrepo/img:1")

    registered = await _only_registered_job()
    assert registered.image == "myrepo/img:1"
    assert f"Registered job 'etl' (id={registered.id})" in capsys.readouterr().out


def test_run_job_command_dest_not_shadowed_by_command_flag():
    """Regression: ``run-job --command`` must not overwrite the top-level
    subparser ``dest="command"``.

    The subparsers action and the ``--command`` flag both defaulted to
    ``dest="command"``, so parsing any ``run-job`` invocation left
    ``args.command`` as ``None`` (or the ``--command`` value) instead of
    ``"run-job"``. ``main()`` then matched no dispatch branch and silently
    fell through to ``print_help()`` — exit 0, nothing persisted. Only the
    distributed e2e (which calls ``run-job`` via a subprocess) caught it."""
    parser = build_parser()
    for argv in (
        ["run-job", "j"],
        ["run-job", "j", "--git-sha", "a" * 40],
        ["run-job", "j", "--command", "python main.py"],
    ):
        args = parser.parse_args(argv)
        assert args.command == "run-job", argv


def test_main_dispatches_run_job_to_handler():
    """Full ``main()`` dispatch path: ``run-job`` must route to its handler,
    not the top-level ``print_help()`` no-op fallback.

    Guards the silent-no-op regression end-to-end (argv -> dispatch ->
    handler), which the parse-only tests above would miss if ``main()``'s
    branch comparison ever drifted from the subparser name."""
    with (
        patch("sys.argv", ["aaiclick", "run-job", "myjob", "--git-sha", "b" * 40]),
        patch("aaiclick.__main__.asyncio.run"),
        # Patching an async def defaults to AsyncMock, whose call creates a
        # coroutine the mocked asyncio.run never awaits — an unraisable
        # RuntimeWarning that filterwarnings=["error"] fails the run.
        patch("aaiclick.__main__._run_run_job", new_callable=MagicMock) as handler,
    ):
        main()

    handler.assert_called_once()
    dispatched_args = handler.call_args.args[0]
    assert dispatched_args.command == "run-job"
    assert dispatched_args.name == "myjob"
    assert dispatched_args.git_sha == "b" * 40


# req: auth, admin, cli
def test_user_role_parsers():
    parser = build_parser()
    args = parser.parse_args(["user", "create", "u", "--role", "admin"])
    assert args.user_command == "create" and args.role == "admin"
    args = parser.parse_args(["user", "set-role", str(tid(7)), "member"])
    assert args.user_command == "set-role" and args.user_id == tid(7) and args.role == "member"
    with pytest.raises(SystemExit):
        parser.parse_args(["user", "set-role", str(tid(7)), "superadmin"])


async def test_run_internal_api_provides_a_sql_session():
    """``aaiclick data`` commands need an orch context, not a bare object context.

    Deliberately takes no ``orch_ctx`` fixture: an ambient orch context leaves
    the SQL engine contextvar set and hides the defect.
    """

    async def _uses_sql_session() -> bool:
        async with get_sql_session():
            return True

    assert await _run_internal_api(_uses_sql_session())


# req: job, run, cli, set types
@pytest.mark.parametrize(
    "pairs, expected",
    [
        # ``--set`` has no type annotations to lean on, so values are
        # JSON-parsed: a job expecting ``int`` must not receive ``"300"``.
        pytest.param(
            ["corpus_size=300", "generate=true", "ratio=0.5", "ids=[1,2]"],
            {"corpus_size": 300, "generate": True, "ratio": 0.5, "ids": [1, 2]},
            id="json-typed-values",
        ),
        pytest.param(
            ["name=hello", "path=/tmp/x", 'quoted="hi"'],
            {"name": "hello", "path": "/tmp/x", "quoted": "hi"},
            id="raw-string-fallback",
        ),
        pytest.param(["expr=a=b"], {"expr": "a=b"}, id="splits-on-first-equals-only"),
        pytest.param(None, {}, id="unset-is-empty"),
    ],
)
def test_parse_set_kwargs(pairs, expected):
    """``_parse_set_kwargs`` is a pure parser; its output is the contract."""
    assert _parse_set_kwargs(pairs) == expected


def test_parse_set_kwargs_rejects_missing_equals():
    with pytest.raises(ValueError, match="KEY=VALUE"):
        _parse_set_kwargs(["bad"])


# req: job, run, cli, set wins
async def test_run_job_set_takes_precedence_over_kwargs_json(orch_ctx):
    """Documented precedence: default_kwargs < --kwargs < --set."""
    await run_cli("run-job", "m.j", "--kwargs", '{"corpus_size": 10, "keep": 1}', "--set", "corpus_size=300")

    assert (await _only_task()).kwargs == {"corpus_size": 300, "keep": 1}


async def test_register_job_set_merges_into_default_kwargs(orch_ctx):
    await run_cli("register-job", _VALID_ENTRYPOINT, "--set", "corpus_size=300")

    assert (await _only_registered_job()).default_kwargs == {"corpus_size": 300}


# req: job, register, replace
# req: job, register, duplicate
async def test_register_job_replace_overwrites_existing(orch_ctx):
    await run_cli("register-job", _VALID_ENTRYPOINT, "--kwargs", '{"x": 5, "y": 6}', "--schedule", "0 8 * * *")

    with pytest.raises(SystemExit):
        await run_cli("register-job", _VALID_ENTRYPOINT, "--kwargs", '{"y": 6}')
    assert (await _only_registered_job()).default_kwargs == {"x": 5, "y": 6}

    await run_cli("register-job", _VALID_ENTRYPOINT, "--kwargs", '{"y": 6}', "--replace")
    registered = await _only_registered_job()
    assert registered.default_kwargs == {"y": 6}
    assert registered.schedule is None


async def _seed_job(job_status: JobStatus | None, entrypoint: str, *, task_error: str | None = None) -> UUID:
    """Create a one-task job; set it to ``job_status`` with a failed task when
    ``task_error`` is given. ``None`` leaves the fresh job non-terminal."""
    job = await run_job("waitable", entrypoint)
    async with get_sql_session() as session:
        if job_status is not None:
            row = await session.get(Job, job.id)
            assert row is not None
            row.status = job_status
            session.add(row)
        if task_error is not None:
            task = (await session.execute(select(Task).where(Task.job_id == job.id))).scalar_one()
            task.status = TASK_FAILED
            task.error = task_error
            session.add(task)
        await session.commit()
    return job.id


# req: job, wait, failed
async def test_job_wait_exits_nonzero_and_reports_the_failed_task(orch_ctx, capsys):
    """CI and ``set -e`` scripts key off the exit code; the operator keys off
    knowing which task blew up."""
    job_id = await _seed_job(JOB_FAILED, "mod.exploding_task", task_error="boom")

    with pytest.raises(SystemExit) as exc:
        await run_cli("job", "wait", str(job_id))

    assert exc.value.code == 1
    assert "exploding_task" in capsys.readouterr().out


# req: job, wait, submitted
async def test_job_wait_returns_cleanly_when_job_completed(orch_ctx):
    job_id = await _seed_job(JOB_COMPLETED, "mod.ok")

    await run_cli("job", "wait", str(job_id))


# req: job, wait, timeout
async def test_job_wait_timeout_exits_nonzero(orch_ctx, capsys):
    job_id = await _seed_job(None, "mod.stuck_task")

    with pytest.raises(SystemExit) as exc:
        await run_cli("job", "wait", str(job_id), "--timeout", "0")

    assert exc.value.code == 1
    assert "did not reach a terminal" in capsys.readouterr().err


# req: job, run, name, bare, unknown
async def test_run_job_bare_unregistered_name_is_rejected(orch_ctx, capsys):
    with pytest.raises(SystemExit) as exc_info:
        await run_cli("run-job", "crawl")

    assert exc_info.value.code == 1
    assert "No registered job named 'crawl'" in capsys.readouterr().err
    async with get_sql_session() as session:
        assert (await session.execute(select(Job))).first() is None


# req: job, wait, not by default
async def test_run_job_does_not_block_without_progress(orch_ctx):
    """``run-job`` stays fire-and-forget by default."""
    with patch("aaiclick.__main__.cli_wait.wait_for_job") as waiter:
        await run_cli("run-job", "m.j")

    waiter.assert_not_called()


# req: job, wait, progress
async def test_run_job_progress_waits_for_the_job(orch_ctx, capsys):
    """No worker runs here, so the wait can only end by its timeout."""
    with pytest.raises(SystemExit) as exc:
        await run_cli("run-job", "m.j", "--progress", "--timeout", "0")
    assert exc.value.code == 1
    assert "did not reach a terminal" in capsys.readouterr().err


# req: job, wait, json
# req: cli, output, json
async def test_job_wait_json_output_stays_parseable_on_failure(orch_ctx, capsys):
    """``--json`` must emit exactly one JSON document — a trailing human-readable
    failure block would break ``jq`` consumers."""
    job_id = await _seed_job(JOB_FAILED, "mod.exploding_task", task_error="boom")

    with pytest.raises(SystemExit):
        await run_cli("job", "wait", str(job_id), "--json")

    json.loads(capsys.readouterr().out)


# req: job, wait, json
# req: job, wait, timeout
async def test_job_wait_json_timeout_keeps_stdout_clean_and_diagnoses_on_stderr(orch_ctx, capsys):
    """Under --json nothing has streamed progress, so the timeout still has to
    name the stuck task — on stderr, leaving stdout parseable."""
    job_id = await _seed_job(None, "mod.stuck_task")

    with pytest.raises(SystemExit):
        await run_cli("job", "wait", str(job_id), "--json", "--timeout", "0")

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "stuck_task" in captured.err


def _stub_setup_cli(monkeypatch, *, isatty: bool) -> list[bool]:
    """Stub the setup CLI's collaborators; returns the ``force`` values forwarded."""
    calls: list[bool] = []
    monkeypatch.setattr("aaiclick.__main__.setup_api.stale_local_db_reason", lambda: "stale: jobs.error")
    monkeypatch.setattr("sys.stdin.isatty", lambda: isatty)
    monkeypatch.setattr("aaiclick.__main__.setup_api.setup", lambda *, force: calls.append(force))
    monkeypatch.setattr("aaiclick.__main__._render", lambda *a, **k: None)
    return calls


def _run_setup_main():
    with patch("sys.argv", ["aaiclick", "setup"]):
        main()


def test_setup_prompts_before_recreating_stale_local_db(monkeypatch, capsys):
    """An interactive run offers to recreate a local.db left by an older
    version, and forwards the answer as ``force``."""
    calls = _stub_setup_cli(monkeypatch, isatty=True)
    monkeypatch.setattr("builtins.input", lambda _prompt="": "y")

    _run_setup_main()

    assert calls == [True]
    assert "jobs.error" in capsys.readouterr().err


def test_setup_declined_prompt_leaves_database_alone(monkeypatch):
    """Answering no forwards ``force=False``, so setup refuses rather than
    deleting the database behind the user's back."""
    calls = _stub_setup_cli(monkeypatch, isatty=True)
    monkeypatch.setattr("builtins.input", lambda _prompt="": "")

    _run_setup_main()

    assert calls == [False]


def test_setup_does_not_prompt_when_not_a_tty(monkeypatch):
    """A piped run must never block on input — setup() reports instead."""
    calls = _stub_setup_cli(monkeypatch, isatty=False)

    def _no_input(_prompt=""):
        raise AssertionError("must not prompt without a TTY")

    monkeypatch.setattr("builtins.input", _no_input)

    _run_setup_main()

    assert calls == [False]


# req: auth, token, lifecycle
def test_token_parser_flags():
    parser = build_parser()
    args = parser.parse_args(["token", "create", "alice", "--name", "ci", "--scope", "write", "--expires-days", "30"])
    assert args.command == "token" and args.token_command == "create"
    assert args.username == "alice" and args.name == "ci" and args.scope == "write" and args.expires_days == 30
    args = parser.parse_args(["token", "create", "alice", "--name", "ro"])
    assert args.scope == "read" and args.expires_days is None
    args = parser.parse_args(["token", "revoke", "alice", str(tid(42))])
    assert args.token_command == "revoke" and args.token_id == tid(42)


def test_execution_worker_stop_takes_an_id():
    args = build_parser().parse_args(["execution-worker", "stop", str(tid(7))])
    assert args.execution_worker_id == tid(7)


# req: auth, admin, cli
def test_user_parser_new_commands():
    parser = build_parser()
    args = parser.parse_args(["user", "create", "sso_only", "--email", "s@example.com"])
    assert args.password is None and args.email == "s@example.com"
    assert parser.parse_args(["user", "enable", str(tid(7))]).user_command == "enable"
    assert parser.parse_args(["user", "reset-mfa", str(tid(7))]).user_command == "reset-mfa"
    args = parser.parse_args(["user", "set-email", str(tid(7))])
    assert args.user_command == "set-email" and args.email is None
    assert parser.parse_args(["user", "reset-link", str(tid(7))]).user_command == "reset-link"


def test_audit_parser_flags():
    parser = build_parser()
    args = parser.parse_args(
        ["audit", "list", "--username", "alice", "--method", "POST", "--path", "/api/v0/jobs", "--since", "2026-01-01"]
    )
    assert args.command == "audit" and args.audit_command == "list"
    assert (
        args.username == "alice"
        and args.method == "POST"
        and args.path == "/api/v0/jobs"
        and args.since == "2026-01-01"
    )


# req: auth, token, scope
def test_token_parser_accepts_every_scope():
    parser = build_parser()
    for level in ("read", "write", "admin"):
        args = parser.parse_args(["token", "create", "alice", "--name", "ci", "--scope", level])
        assert args.scope == level
    assert parser.parse_args(["token", "create", "alice", "--name", "ci"]).scope == "read"


def test_user_invite_parser():
    parser = build_parser()
    args = parser.parse_args(["user", "invite", "alice", "--email", "a@example.com", "--role", "admin"])
    assert args.user_command == "invite" and args.username == "alice"
    assert args.email == "a@example.com" and args.role == "admin"
    assert parser.parse_args(["user", "invite", "bob"]).role == "viewer"


# req: worker, execution, start, bad runner
async def test_execution_worker_start_rejects_bad_runner(monkeypatch, capsys):
    monkeypatch.setenv("AAICLICK_RUNNER", "podman")
    with pytest.raises(SystemExit):
        await run_cli("execution-worker", "start")
    assert "AAICLICK_RUNNER" in capsys.readouterr().err


# req: worker, background, start, any runner
async def test_background_start_does_not_validate_worker_runner(monkeypatch, capsys):
    """The background worker never dispatches tasks, so AAICLICK_RUNNER is not its concern."""
    monkeypatch.setenv("AAICLICK_RUNNER", "podman")
    monkeypatch.setattr(cli, "configure_logging", lambda: None)
    monkeypatch.setattr(cli, "BackgroundWorker", MagicMock(side_effect=RuntimeError("worker created")))
    with pytest.raises(SystemExit):
        await run_cli("background", "start")
    assert "worker created" in capsys.readouterr().err


# req: job, inspect, tasks, cli
# req: cli, output, tables
async def test_task_list_prints_the_jobs_task(orch_ctx, capsys):
    job = await run_job("cli_task_list", _VALID_ENTRYPOINT)

    await run_cli("task", "list", "--job", "cli_task_list")

    out = capsys.readouterr().out
    assert str(job.id) in out
    assert "Showing 1-1 of 1" in out


# req: cli, output, one line
async def test_job_lifecycle_verbs_confirm_in_one_line(orch_ctx, capsys):
    reg = await register_job(name="cli_life", entrypoint=_VALID_ENTRYPOINT)
    job = await run_job("cli_life", _VALID_ENTRYPOINT)

    for argv, want in [
        (("job", "cancel", str(job.id)), f"Job {job.id} cancelled"),
        (("job", "disable", "cli_life"), f"Job 'cli_life' disabled (id={reg.id})"),
        (("job", "enable", "cli_life"), f"Job 'cli_life' enabled (id={reg.id})"),
        (("job", "unregister", "cli_life"), "Deleted registered job 'cli_life'"),
    ]:
        await run_cli(*argv)
        assert capsys.readouterr().out.strip() == want


# req: cli, output, one line
async def test_data_delete_and_purge_name_what_went(orch_ctx, capsys):
    for name in ("cli_gone", "cli_purged"):
        await create_object_from_value([1], name=name, scope="global")

    await run_cli("data", "delete", "cli_gone")
    assert capsys.readouterr().out.strip() == "Deleted persistent object 'cli_gone'"

    await run_cli("data", "purge", "--after", "2000-01-01")
    assert capsys.readouterr().out.splitlines() == ["Deleted 1 persistent object(s):", "  cli_purged"]

    await run_cli("data", "purge", "--after", "2000-01-01")
    assert capsys.readouterr().out.strip() == "No persistent objects matched the filter"


# req: cli, output, one line
async def test_user_admin_verbs_show_secrets_once(orch_ctx, capsys):
    await run_cli("user", "invite", "cli_bob", "--json")
    user_id = json.loads(capsys.readouterr().out)["user"]["id"]

    await run_cli("user", "set-role", str(user_id), "admin")
    assert "cli_bob  role=admin" in capsys.readouterr().out

    await run_cli("user", "reset-link", str(user_id))
    out = capsys.readouterr().out
    assert "expires:" in out and "token:" in out

    await run_cli("token", "create", "cli_bob", "--name", "ci", "--expires-days", "1")
    out = capsys.readouterr().out
    assert "ci  scope=read" in out and "Store it now" in out


# req: viewer, export, target
# req: viewer, export, target, failed
async def test_data_export_writes_stdout_or_a_file(orch_ctx, capsysbinary, tmp_path):
    page = '<p>"q", naïve</p>\n'
    await create_object_from_value({"html": [page]}, name="cli_page", scope="global")
    await create_object_from_value({"n": [1, 2]}, name="cli_rows", scope="global")

    for argv in (("cli_page",), ("cli_page", "-o", "-")):
        await run_cli("data", "export", *argv)
        assert capsysbinary.readouterr().out == page.encode("utf-8")

    # A device is written to, not replaced by a regular file.
    await run_cli("data", "export", "cli_page", "--out", "/dev/null")
    assert Path("/dev/null").is_char_device()

    # An extension that names no format writes raw; a known one picks the format.
    html = tmp_path / "report.html"
    await run_cli("data", "export", "cli_page", "-o", str(html))
    assert html.read_bytes() == page.encode("utf-8")
    csv_file = tmp_path / "rows.csv"
    await run_cli("data", "export", "cli_rows", "--order-by", "n", "-o", str(csv_file))
    assert csv_file.read_text() == "1\n2\n"

    # A failed export leaves the existing file, and no partial beside it.
    with pytest.raises(SystemExit):
        await run_cli("data", "export", "cli_rows", "-o", str(html))
    assert b"raw export needs exactly one" in capsysbinary.readouterr().err
    assert html.read_bytes() == page.encode("utf-8")
    assert sorted(p.name for p in tmp_path.iterdir()) == ["report.html", "rows.csv"]

    with pytest.raises(SystemExit):
        await run_cli("data", "export", "cli_rows", "-o", str(tmp_path / "rows.csv.gz"))
    assert b"does not compress" in capsysbinary.readouterr().err


# req: viewer, export, format
@pytest.mark.parametrize(
    "fmt, output, expected",
    [
        pytest.param(None, None, "raw", id="stdout"),
        pytest.param(None, "a.parquet", "Parquet", id="extension"),
        pytest.param(None, "a.html", "raw", id="unknown-extension"),
        pytest.param("CSVWithNames", "a.parquet", "CSVWithNames", id="format-wins"),
    ],
)
def test_export_format(fmt, output, expected):
    """Pure function: the chosen format is the contract."""
    assert _export_format(fmt, output) == expected


@pytest.mark.parametrize(
    "argv, expected",
    [
        pytest.param(["local", "start"], None, id="unset leaves the environment in charge"),
        pytest.param(["local", "start", "--execution-workers", "3"], 3, id="flag"),
    ],
)
def test_local_start_execution_workers(argv, expected):
    assert build_parser().parse_args(argv).execution_workers == expected
