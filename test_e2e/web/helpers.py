"""Shared helpers for the web e2e suite: browser navigation and in-process job setup."""

from __future__ import annotations

import asyncio
import io
import json
import os
import time
import uuid
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from pathlib import Path
from typing import NamedTuple, TypeVar

from aaiclick import cli_wait
from aaiclick.cli_renderers import render_job_failure
from aaiclick.internal_api.jobs import get_job_graph
from aaiclick.internal_api.sandbox import list_sandbox_files
from aaiclick.orchestration import get_job_result
from aaiclick.orchestration.factories import create_job, create_task
from aaiclick.orchestration.jobs import get_job, get_tasks_for_job
from aaiclick.orchestration.models import JOB_COMPLETED, SANDBOX_FAILED, SANDBOX_SUBMITTED, TERMINAL_JOB_STATUSES
from aaiclick.orchestration.orch_context import orch_context
from aaiclick.orchestration.view_models import JobStatsView

T = TypeVar("T")

# Seeded admin credentials. In distributed mode the server enforces auth, so
# tests log in before the SPA shell renders; the server seeds this admin on
# startup from the same env vars. In local mode auth is off and login is skipped.
ADMIN_USER = os.getenv("AAICLICK_ADMIN_USERNAME", "admin")
ADMIN_PASS = os.getenv("AAICLICK_ADMIN_PASSWORD", "admin")

# Where save_frontend_coverage writes; coverage-nightly uploads it.
FRONTEND_COVERAGE_DIR = Path(__file__).resolve().parents[2] / "tmp" / "frontend-e2e-coverage"


def save_frontend_coverage(page) -> None:
    """Dump the SPA's istanbul counters to their own JSON file.

    Only a ``vite build --mode coverage`` bundle defines ``window.__coverage__``;
    other builds write nothing. A navigation resets the counters, so call this
    before every ``goto`` / ``reload`` and when the page closes.
    """
    data = page.evaluate("() => window.__coverage__ ?? null")
    if data:
        FRONTEND_COVERAGE_DIR.mkdir(parents=True, exist_ok=True)
        (FRONTEND_COVERAGE_DIR / f"{uuid.uuid4().hex}.json").write_text(json.dumps(data))


def login_if_needed(page) -> None:
    """Authenticate through the SPA login form when auth is enforced.

    Waits for either the login form (auth on) or the prompt input (auth off or
    already authenticated), then logs in only if the form is present.
    """
    page.wait_for_selector("#login-username, #prompt")
    if page.query_selector("#login-username"):
        page.fill("#login-username", ADMIN_USER)
        page.fill("#login-password", ADMIN_PASS)
        page.click("#login-submit")
        page.wait_for_selector("#prompt")


def open_page(page, url: str) -> None:
    """Navigate, wait for the SPA shell, and authenticate if the server asks."""
    save_frontend_coverage(page)
    page.goto(url)
    page.wait_for_selector("#root")
    login_if_needed(page)


# --- In-process job setup ---------------------------------------------------
#
# Tests create jobs the way seed.py does — straight into the database through
# the orchestration API, never through REST. That works identically against
# both backends and needs no credentials, which is what lets one test body run
# in local and distributed mode alike. Whichever worker the mode runs (in the
# server process locally, separate processes in distributed mode) then picks
# the job up, so status transitions arrive on their own.
#
# These helpers must never query ClickHouse: in local mode the server
# subprocess holds the chdb file lock, and a second client here would deadlock.


def run_in_process(coro_fn: Callable[[], Awaitable[T]]) -> T:
    """Run an orchestration coroutine on its own thread with a fresh loop.

    ``pytest-asyncio`` is in auto mode so a loop is already running on the
    test thread, and Playwright's sync API cannot be driven from inside one
    either. A dedicated thread gives the coroutine a clean loop.
    """
    with ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(lambda: asyncio.run(coro_fn())).result()


class TaskRow(NamedTuple):
    """A task as the SPA sees it: ids are strings, since snowflakes exceed
    JS's safe-integer range and the ``@task`` routes carry them verbatim."""

    id: str
    name: str
    status: str


def submit_job(name: str, entrypoint: str, kwargs: dict | None = None, max_retries: int = 0) -> str:
    """Create a job in-process and return its id as a string."""

    async def go() -> int:
        async with orch_context():
            job = await create_job(name, create_task(entrypoint, kwargs, max_retries=max_retries))
            return job.id

    return str(run_in_process(go))


def job_tasks(job_id: str) -> list[TaskRow]:
    """The job's tasks, in creation order."""

    async def go() -> list[TaskRow]:
        async with orch_context():
            return [TaskRow(str(t.id), t.name, t.status) for t in await get_tasks_for_job(int(job_id))]

    return run_in_process(go)


def wait_for_task(job_id: str, status: str | None = None, timeout: float = 30.0) -> TaskRow:
    """The job's first task once it exists — and has reached ``status``, if given."""

    async def go() -> TaskRow:
        async with orch_context():
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                tasks = await get_tasks_for_job(int(job_id))
                if tasks and (status is None or tasks[0].status == status):
                    task = tasks[0]
                    return TaskRow(str(task.id), task.name, task.status)
                await asyncio.sleep(0.1)
            raise AssertionError(f"job {job_id}: task did not reach {status or 'existence'} within {timeout} s")

    return run_in_process(go)


def wait_for_job_completed(job_id: str, timeout: float = 120.0) -> None:
    """Block until the job reaches a terminal status; fail unless it is COMPLETED.

    The failure message is what ``aaiclick job wait`` prints — every failed
    task's full error — so a CI log shows why the job failed, not just that it did.
    """

    async def go() -> JobStatsView:
        async with orch_context():
            return await cli_wait.wait_for_job(int(job_id), timeout=timeout)

    stats = run_in_process(go)
    if stats.job_status != JOB_COMPLETED:
        buf = io.StringIO()
        with redirect_stdout(buf):
            render_job_failure(stats)
        raise AssertionError(buf.getvalue())


def wait_for_sandbox_settled(timeout: float = 60.0) -> None:
    """Block until every sandbox submission is done and its jobs are terminal.

    A submission's jobs outlive the test that made it: their retries would
    land in a later test's idle window on the same server and read as polling.
    """

    async def go() -> None:
        async with orch_context():
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                files = (await list_sandbox_files()).items
                if all(f.status in (SANDBOX_SUBMITTED, SANDBOX_FAILED) for f in files):
                    jobs = [await get_job(job_id) for f in files for job_id in f.job_ids or []]
                    if all(job is not None and job.status in TERMINAL_JOB_STATUSES for job in jobs):
                        return
                await asyncio.sleep(0.2)
            raise AssertionError(f"sandbox jobs did not settle within {timeout} s")

    run_in_process(go)


def job_result(job_id: str):
    """The completed job's native result, as ``get_job_result`` resolves it."""

    async def go():
        async with orch_context():
            job = await get_job(int(job_id))
            assert job is not None
            return await get_job_result(job)

    return run_in_process(go)


def job_graph(job_id: str) -> dict:
    """The job's graph as ``GET /jobs/{id}/graph`` would return it, read in-process."""

    async def go() -> dict:
        async with orch_context():
            return (await get_job_graph(int(job_id))).model_dump(mode="json")

    return run_in_process(go)
