"""Seed a job whose graph exercises every task status and topology shape.

The web e2e server runs as a subprocess against whichever backend
``AAICLICK_SQL_URL`` names, so this module writes to that same database
in-process and the server reads the result back through
``GET /jobs/{ref}/graph``.

Shape (9 tasks, 16 edges), chosen so one fixture proves layout, edge routing,
and every status colour at once::

    extract ─┬─▶ [group transforms] transform_a ─▶ transform_b ─┐
             │                                                   ├─▶ report
             ├─▶ validate ───────────────────────────────────────┘
             │        └─▶ enrich ─▶ load
             └─▶ notify

    build_image ─▶ (every task above)

The build task is a hub, not a link in the chain: ``inject_build_tasks`` wires
``build >> dependent`` for every task sharing the image, and a registry-mode
job normally shares one image job-wide. Modelling it as a chain would test a
shape that never occurs.

``transforms`` is a real ``Group`` with an internal edge. ``extract >> group``
and ``group >> report`` are each drawn once, into and out of the container,
and laid out through every member — ``aaiclick.orchestration.graph``,
exercised end to end.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import NamedTuple, get_args

from sqlmodel import func, select

from aaiclick import create_object_from_value
from aaiclick.data.object.refs import native_ref, upstream_ref
from aaiclick.datetime_utils import utc_now
from aaiclick.internal_api import objects as objects_api
from aaiclick.internal_api import setup as setup_api
from aaiclick.internal_api import viewer as viewer_api
from aaiclick.orchestration.factories import create_job, create_task, new_job_row
from aaiclick.orchestration.jobs import get_job, get_job_result
from aaiclick.orchestration.models import (
    JOB_CANCELLED,
    JOB_COMPLETED,
    JOB_FAILED,
    JOB_RUNNING,
    RUN_MANUAL,
    TASK_CANCELLED,
    TASK_COMPLETED,
    TASK_FAILED,
    TASK_PENDING,
    TASK_RUNNING,
    TASK_UPSTREAM_FAILED,
    Group,
    Job,
    JobStatus,
    Task,
    TaskRun,
    TaskStatus,
)
from aaiclick.orchestration.orch_context import commit_tasks, get_sql_session, orch_context, task_scope
from aaiclick.snowflake import get_snowflake_id
from aaiclick.viewer.view_models import DashboardIn, DashboardParam, ObjectQuery

#: The job ``seed_viewer_objects`` gives job-scoped objects, for the job page's
#: Data tab.
OBJECTS_JOB = "viewer_objects_job"

ENTRYPOINT = "aaiclick.orchestration.fixtures.sample_tasks.simple_task"

# Anchored near "now" rather than a fixed date: a RUNNING task has no
# completion time, so the UI measures its duration against the current clock —
# a fixed past base would render an absurd "5096h 11m". Naive UTC, as the app
# writes everywhere: the columns are TIMESTAMP WITHOUT TIME ZONE, and asyncpg
# rejects an aware datetime for them where SQLite quietly accepted one.
_BASE = utc_now() - timedelta(seconds=90)


def _offset(seconds: int | None) -> datetime | None:
    return _BASE + timedelta(seconds=seconds) if seconds is not None else None


class TaskState(NamedTuple):
    """Seeded state for one task in the fixture graph."""

    status: TaskStatus
    error: str | None = None
    started_offset_s: int | None = None
    completed_offset_s: int | None = None


#: Default states — every status the graph can render appears at least once.
#: Pass a partial override to ``seed_graph_job`` to seed a different scenario;
#: task names not mentioned keep the default below.
DEFAULT_STATES: dict[str, TaskState] = {
    "build_image": TaskState(TASK_COMPLETED, None, 0, 42),
    "extract": TaskState(TASK_COMPLETED, None, 42, 55),
    "transform_a": TaskState(TASK_COMPLETED, None, 55, 71),
    "transform_b": TaskState(TASK_RUNNING, None, 71, None),
    "validate": TaskState(TASK_COMPLETED, None, 42, 50),
    "enrich": TaskState(TASK_FAILED, "ValueError: unexpected null in column 'amount'", 55, 63),
    "load": TaskState(TASK_UPSTREAM_FAILED, "Upstream task 'enrich' failed"),
    "notify": TaskState(TASK_CANCELLED, "Cancelled: job aborted before this task started"),
    "report": TaskState(TASK_PENDING),
}


async def _build(job_name: str, states: Mapping[str, TaskState], job_status: JobStatus) -> int:
    job = new_job_row(job_name, run_type=RUN_MANUAL)
    job.status, job.started_at = job_status, _BASE
    build_image = create_task(ENTRYPOINT, name="build_image")

    extract = create_task(ENTRYPOINT, name="extract")
    transform_a = create_task(ENTRYPOINT, name="transform_a")
    transform_b = create_task(ENTRYPOINT, name="transform_b")
    validate = create_task(ENTRYPOINT, name="validate")
    enrich = create_task(ENTRYPOINT, name="enrich")
    load = create_task(ENTRYPOINT, name="load")
    notify = create_task(ENTRYPOINT, name="notify")
    report = create_task(ENTRYPOINT, name="report")

    transforms = Group(id=get_snowflake_id(), name="transforms")
    transform_a.group_id = transforms.id
    transform_b.group_id = transforms.id

    pipeline = [extract, transform_a, transform_b, validate, enrich, load, notify, report]

    # Mirrors `inject_build_tasks`, which wires `build >> dependent` for *every*
    # task sharing the built image — not just the entry task. In a registry-mode
    # docker/k8s job `stamp_inherited_image` spreads one image across the whole
    # job, so the build node's out-degree is N-1, a hub rather than a chain.
    for task in pipeline:
        build_image >> task

    transform_a >> transform_b
    extract >> transforms
    transforms >> report
    extract >> validate
    extract >> notify
    validate >> enrich
    enrich >> load
    validate >> report

    for task in (build_image, *pipeline):
        state = states.get(task.name)
        if state is not None:
            task.status, task.error = state.status, state.error
            task.started_at = _offset(state.started_offset_s)
            task.completed_at = _offset(state.completed_offset_s)
        task.is_image_build = task is build_image

    # Every task is committed in its seeded state at once: committed PENDING
    # first, build_image would be claimable until the states landed, and a
    # worker polling in between would run it to COMPLETED. The job row goes
    # first on its own (no task, nothing to claim) since the groups insert is
    # not ordered after it within one flush.
    async with get_sql_session() as session:
        session.add(job)
        await session.commit()
    # Pass every item explicitly rather than relying on registry collection:
    # the group's members hang off ``group_id``, not off task-level edges.
    await commit_tasks([build_image, *pipeline, transforms], job_id=job.id)

    # One attempt per started task, so the Timings and Duration tabs have bars.
    async with get_sql_session() as session:
        for task in (build_image, *pipeline):
            if task.started_at is not None:
                session.add(
                    TaskRun(
                        run_id=get_snowflake_id(),
                        task_id=task.id,
                        status=task.status,
                        started_at=task.started_at,
                        completed_at=task.completed_at,
                    )
                )
        await session.commit()

    return job.id


async def seed_graph_job(
    job_name: str,
    states: Mapping[str, TaskState] | None = None,
    job_status: JobStatus = JOB_RUNNING,
) -> int:
    """Create the demo graph job and return its id.

    Args:
        job_name: Name for the seeded job.
        states: Per-task overrides merged over ``DEFAULT_STATES``; task names
            not mentioned keep their default. Pass this to seed a scenario
            other than the all-statuses default (e.g. an all-green graph).
        job_status: Status written to the job row.

    Must never query ClickHouse: the e2e server subprocess holds the chdb
    file lock, and opening a second client here would deadlock.
    """
    merged = {**DEFAULT_STATES, **(states or {})}
    async with orch_context():
        return await _build(job_name, merged, job_status)


async def seed_viewer_objects() -> None:
    """A persistent ``orders`` object and a dashboard over it, for the viewer e2e.

    Persistent scopes need the orch lifecycle handler plus a task scope (as the
    ``orch_ctx`` test fixture provides). It opens chdb, whose
    session is a per-process singleton that holds the data-directory lock for
    the life of the process — so this runs in its own short-lived process
    (``python seed.py viewer``) that exits before the e2e server starts.
    """
    seed_id = get_snowflake_id()
    async with orch_context(), task_scope(task_id=seed_id, job_id=seed_id, run_id=seed_id):
        # The local database survives between runs: drop a previous seed so the
        # row count the tests assert on stays exact.
        await objects_api.delete_object("orders")
        await create_object_from_value(
            {"id": [1, 2, 3], "name": ["a", "b", "c"], "amount": [10, 20, 30]}, name="orders", scope="global"
        )
        await viewer_api.save_dashboard(
            DashboardIn(
                name="sales",
                html=(
                    "<h1 id='title'></h1><button id='raise' onclick=\"setParams({min: '25'})\">raise</button>"
                    "<script>const show = (q) => (document.getElementById('title').textContent = "
                    "'rows:' + q.top.name.length); show(window.queries); window.onQueryResults = show</script>"
                ),
                queries={"top": ObjectQuery(object="orders", fields=["name", "amount"], where="amount > {min}")},
                params=[DashboardParam(name="min", options=["15", "25"])],
            )
        )
        # A fresh job per run: its name resolves to the latest, so earlier
        # runs' objects never leak into its Data tab.
        job_id = await _build(OBJECTS_JOB, DEFAULT_STATES, JOB_COMPLETED)
        # Task inputs and a result, for the Data view's value and ref rows.
        async with get_sql_session() as session:
            tasks = (await session.execute(select(Task).where(Task.job_id == job_id))).scalars().all()
            by_name = {task.name: task for task in tasks}
            by_name["extract"].kwargs = {"limit": 1000}
            by_name["extract"].result = native_ref({"rows": 2})
            by_name["load"].kwargs = {"df": upstream_ref(by_name["extract"].id)}
            session.add_all([by_name["extract"], by_name["load"]])
            await session.commit()
        # A task named after the job is its entry task: the job's own kwargs and result.
        entry = create_task(ENTRYPOINT, {"day": "2026-11-15"}, name=OBJECTS_JOB)
        entry.status = TASK_COMPLETED
        entry.result = native_ref({"loaded": 2})
        await commit_tasks([entry], job_id=job_id)
    async with orch_context(), task_scope(task_id=seed_id, job_id=job_id, run_id=seed_id):
        for name in ("daily_totals", "raw_sales", "customers", "orders_clean", "returns", "weekly_totals"):
            await create_object_from_value({"id": [1, 2], "amount": [5, 7]}, name=name, scope="job")


#: Filler job names, cycled so lists look like a lived-in deployment, not a fresh one.
FILLER_NAMES = ("nightly_etl", "hourly_ingest", "basic_orchestration", "nyc_taxi_pipeline", "weekly_report")
FILLER_JOBS = 100
#: Tasks in ``WIDE_JOB`` — one entry fanning out, for task-heavy pages.
WIDE_JOB = "wide_pipeline"
WIDE_TASKS = 100


async def seed_filler_jobs() -> None:
    """``FILLER_JOBS`` finished jobs plus one ``WIDE_TASKS``-task job, never run.

    Terminal statuses only, so no worker ever picks them up. Seeded once per
    database: reruns against a surviving local root skip it.
    """
    async with orch_context():
        async with get_sql_session() as session:
            # Fillers commit last, so their presence means the whole seed landed.
            if (await session.execute(select(func.count()).where(Job.name == FILLER_NAMES[0]))).scalar_one():
                return
        done = (JOB_COMPLETED, TASK_COMPLETED)
        cycle = (done, done, done, (JOB_FAILED, TASK_FAILED), (JOB_CANCELLED, TASK_CANCELLED))

        def finished(job: Job, tasks: list[Task], statuses: tuple[JobStatus, TaskStatus]) -> None:
            job.status, task_status = statuses
            for row in (job, *tasks):
                row.started_at, row.completed_at = _BASE, _offset(30)
            for task in tasks:
                task.status = task_status

        # commit_tasks persists the fan-out edges; the job row rides in the same commit.
        wide = new_job_row(WIDE_JOB, run_type=RUN_MANUAL)
        entry = create_task(ENTRYPOINT, name="fan_out")
        branches = [create_task(ENTRYPOINT, name=f"part_{i:03d}") for i in range(WIDE_TASKS - 1)]
        for task in branches:
            entry >> task
        finished(wide, [entry, *branches], done)
        await commit_tasks(branches, job_id=wide.id, job=wide)

        # shortcut: fillers bypass commit_tasks (one commit, not 100) — fine for
        # edge-less plain module tasks; route through it if they gain images or edges.
        async with get_sql_session() as session:
            for i in range(FILLER_JOBS):
                job = new_job_row(FILLER_NAMES[i % len(FILLER_NAMES)], run_type=RUN_MANUAL)
                # Distinct, older-than-wide timestamps keep list order deterministic.
                job.created_at = wide.created_at - timedelta(seconds=i + 1)
                task = create_task(ENTRYPOINT, name="main")
                task.job_id = job.id
                finished(job, [task], cycle[i % len(cycle)])
                session.add_all([job, task])
            await session.commit()


async def _graph(args: argparse.Namespace) -> dict:
    states = {name: TaskState(**state) for name, state in json.loads(args.states).items()}
    names = [args.name] if args.count == 1 else [f"{args.name}_{i}" for i in range(args.count)]
    return {"job_ids": [str(await seed_graph_job(name, states, args.job_status)) for name in names]}


async def _submit(args: argparse.Namespace) -> dict:
    task = create_task(args.entrypoint, json.loads(args.kwargs), max_retries=args.max_retries)
    async with orch_context():
        return {"job_id": str((await create_job(args.name, task)).id)}


async def _result(args: argparse.Namespace) -> dict:
    async with orch_context():
        job = await get_job(int(args.job_id))
        assert job is not None, f"no job {args.job_id}"
        return {"result": await get_job_result(job)}


async def _viewer(args: argparse.Namespace) -> None:
    await seed_filler_jobs()
    await seed_viewer_objects()


def main() -> None:
    """The specs' entry point (``test_e2e/web/api.ts``): one JSON line on stdout.

    Ids are strings: snowflakes exceed JavaScript's safe-integer range.
    """
    parser = argparse.ArgumentParser(prog="seed.py")
    sub = parser.add_subparsers(dest="cmd", required=True)

    graph = sub.add_parser("graph", help="seed the demo graph job (SQL only, safe while the server runs)")
    graph.add_argument("name")
    graph.add_argument("--count", type=int, default=1, help="jobs to seed, named <name>_<i> when more than one")
    graph.add_argument("--states", default="{}", help="JSON {task: TaskState fields}, merged over DEFAULT_STATES")
    graph.add_argument("--job-status", default=JOB_RUNNING, choices=get_args(JobStatus))
    graph.set_defaults(run=_graph)

    # The run-job API has no max_retries, so retried jobs are created here.
    submit = sub.add_parser("submit", help="create a one-task job")
    submit.add_argument("name")
    submit.add_argument("entrypoint")
    submit.add_argument("--kwargs", default="{}")
    submit.add_argument("--max-retries", type=int, default=0)
    submit.set_defaults(run=_submit)

    result = sub.add_parser("result", help="a completed job's native result, as get_job_result resolves it")
    result.add_argument("job_id")
    result.set_defaults(run=_result)

    # Before the server starts: create the local schema, seed, exit (releasing chdb).
    viewer = sub.add_parser("viewer", help="seed the viewer fixtures")
    viewer.set_defaults(run=_viewer)

    args = parser.parse_args()
    if args.cmd == "viewer":
        setup_api.setup()
    out = asyncio.run(args.run(args))
    if out is not None:
        print(json.dumps(out))


if __name__ == "__main__":
    main()
