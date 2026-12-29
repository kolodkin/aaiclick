"""Direct unit tests for try_complete_job.

Pins the contract independently of the integration paths in BackgroundWorker
and worker: when all tasks are terminal, a job transitions to COMPLETED
(or FAILED if any task failed); otherwise it stays untouched.
"""

from __future__ import annotations

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from aaiclick.orchestration.background.handler import (
    GROUP_SIBLING_ABORTED_ERROR,
    JOB_FAILED_ERROR,
    UPSTREAM_FAILED_ERROR,
    roll_up_job,
    try_complete_job,
)
from aaiclick.testing import as_id, tid

from ...datetime_utils import utc_now
from .conftest import insert_job


async def _insert_tasks(engine, job_id, statuses):
    """Insert one task per status for a given job."""
    async with AsyncSession(engine) as session:
        for idx, status in enumerate(statuses):
            await session.execute(
                text(
                    "INSERT INTO tasks (id, job_id, entrypoint, name, kwargs, "
                    "status, created_at, max_retries, attempt) "
                    "VALUES (:id, :job_id, 'test.func', 'test', '{}', "
                    ":status, :now, 0, 0)"
                ),
                {
                    "id": as_id(job_id * 100 + idx),
                    "job_id": as_id(job_id),
                    "status": status,
                    "now": utc_now(),
                },
            )
        await session.commit()


async def _insert_task(engine, *, task_id, job_id, status, group_id=None):
    async with AsyncSession(engine) as session:
        await session.execute(
            text(
                "INSERT INTO tasks (id, job_id, group_id, entrypoint, name, kwargs, "
                "status, created_at, max_retries, attempt) "
                "VALUES (:id, :job_id, :group_id, 'test.func', 'test', '{}', "
                ":status, :now, 0, 0)"
            ),
            {
                "id": as_id(task_id),
                "job_id": as_id(job_id),
                "group_id": as_id(group_id),
                "status": status,
                "now": utc_now(),
            },
        )
        await session.commit()


async def _insert_group(engine, *, group_id, job_id, name="g"):
    async with AsyncSession(engine) as session:
        await session.execute(
            text("INSERT INTO groups (id, job_id, name, created_at) VALUES (:id, :job_id, :name, :now)"),
            {"id": as_id(group_id), "job_id": as_id(job_id), "name": name, "now": utc_now()},
        )
        await session.commit()


async def _insert_dependency(engine, *, previous_id, previous_type, next_id, next_type):
    async with AsyncSession(engine) as session:
        await session.execute(
            text(
                "INSERT INTO dependencies (previous_id, previous_type, next_id, next_type, created_at) "
                "VALUES (:pid, :pt, :nid, :nt, :now)"
            ),
            {"pid": as_id(previous_id), "pt": previous_type, "nid": as_id(next_id), "nt": next_type, "now": utc_now()},
        )
        await session.commit()


async def _get_task(engine, task_id):
    async with AsyncSession(engine) as session:
        result = await session.execute(
            text("SELECT status, error FROM tasks WHERE id = :id"),
            {"id": as_id(task_id)},
        )
        row = result.fetchone()
        assert row is not None
        return row


async def _get_job(engine, job_id):
    async with AsyncSession(engine) as session:
        result = await session.execute(
            text("SELECT status, completed_at, error FROM jobs WHERE id = :id"),
            {"id": as_id(job_id)},
        )
        row = result.fetchone()
        assert row is not None
        return row


async def _run_try_complete(engine, job_id):
    async with AsyncSession(engine) as session:
        await try_complete_job(session, as_id(job_id))
        await session.commit()


async def _run_roll_up(engine, job_id):
    async with AsyncSession(engine) as session:
        await roll_up_job(session, as_id(job_id))
        await session.commit()


async def test_try_complete_job_empty_job_is_noop(bg_db):
    """Job with no tasks is a no-op — stays as-is."""
    await insert_job(bg_db, 1)

    await _run_try_complete(bg_db, 1)

    status, completed_at, error = await _get_job(bg_db, 1)
    assert status == "RUNNING"
    assert completed_at is None
    assert error is None


@pytest.mark.parametrize(
    "statuses, expected_status, expected_error",
    [
        pytest.param(["COMPLETED", "COMPLETED", "COMPLETED"], "COMPLETED", None, id="all_completed"),
        # Any FAILED task among terminal statuses → job FAILED with error message.
        pytest.param(["COMPLETED", "FAILED", "COMPLETED"], "FAILED", JOB_FAILED_ERROR, id="any_failed"),
        # CANCELLED tasks are terminal and not failed → job COMPLETED.
        pytest.param(["COMPLETED", "CANCELLED"], "COMPLETED", None, id="cancelled_is_terminal_non_failed"),
    ],
)
async def test_try_complete_job_all_terminal(bg_db, statuses, expected_status, expected_error):
    """All tasks terminal → job COMPLETED, or FAILED if any task failed; completed_at set."""
    await insert_job(bg_db, 1)
    await _insert_tasks(bg_db, 1, statuses)

    await _run_try_complete(bg_db, 1)

    status, completed_at, error = await _get_job(bg_db, 1)
    assert status == expected_status
    assert completed_at is not None
    assert error == expected_error


@pytest.mark.parametrize("non_terminal", ["PENDING", "RUNNING", "PENDING_FAILURE_CLEANUP", "PENDING_CANCELLED_CLEANUP"])
async def test_try_complete_job_non_terminal_is_noop(bg_db, non_terminal):
    """Any non-terminal task → job stays RUNNING, no completed_at set."""
    await insert_job(bg_db, 1)
    await _insert_tasks(bg_db, 1, ["COMPLETED", non_terminal])

    await _run_try_complete(bg_db, 1)

    status, completed_at, _ = await _get_job(bg_db, 1)
    assert status == "RUNNING"
    assert completed_at is None


# --- Cascade UPSTREAM_FAILED tests ---


@pytest.mark.parametrize(
    "statuses, expected_status, expected_error",
    [
        pytest.param(["COMPLETED", "COMPLETED"], "COMPLETED", None, id="all_completed"),
        pytest.param(["COMPLETED", "FAILED"], "FAILED", JOB_FAILED_ERROR, id="any_failed"),
    ],
)
async def test_roll_up_job_all_terminal(bg_db, statuses, expected_status, expected_error):
    """The shared worker recipe: all tasks terminal → job COMPLETED, or FAILED if any task failed."""
    await insert_job(bg_db, 61)
    await _insert_tasks(bg_db, 61, statuses)

    await _run_roll_up(bg_db, 61)

    status, completed_at, error = await _get_job(bg_db, 61)
    assert status == expected_status
    assert completed_at is not None
    assert error == expected_error


async def test_roll_up_job_non_terminal_is_noop(bg_db):
    await insert_job(bg_db, 63)
    await _insert_tasks(bg_db, 63, ["COMPLETED", "RUNNING"])

    await _run_roll_up(bg_db, 63)

    status, completed_at, _ = await _get_job(bg_db, 63)
    assert status == "RUNNING"
    assert completed_at is None


async def test_roll_up_job_does_not_cascade(bg_db):
    """Rollup-only by contract: a PENDING task stranded behind a FAILED
    upstream stays untouched — the UPSTREAM_FAILED sweep belongs to the
    failure-transition owners (try_complete_job), never a worker's
    success-path rollup."""
    await insert_job(bg_db, 64)
    await _insert_task(bg_db, task_id=tid(6401), job_id=tid(64), status="FAILED")
    await _insert_task(bg_db, task_id=tid(6402), job_id=tid(64), status="PENDING")
    await _insert_dependency(bg_db, previous_id=tid(6401), previous_type="task", next_id=tid(6402), next_type="task")

    await _run_roll_up(bg_db, 64)

    task_status, _ = await _get_task(bg_db, 6402)
    assert task_status == "PENDING"
    job_status, _, _ = await _get_job(bg_db, 64)
    assert job_status == "RUNNING"


async def test_cascade_task_to_task(bg_db):
    """A FAILED → B PENDING: B becomes UPSTREAM_FAILED, job FAILED."""
    await insert_job(bg_db, 1)
    await _insert_task(bg_db, task_id=tid(101), job_id=tid(1), status="FAILED")
    await _insert_task(bg_db, task_id=tid(102), job_id=tid(1), status="PENDING")
    await _insert_dependency(bg_db, previous_id=tid(101), previous_type="task", next_id=tid(102), next_type="task")

    await _run_try_complete(bg_db, 1)

    status, error = await _get_task(bg_db, 102)
    assert status == "UPSTREAM_FAILED"
    assert error == UPSTREAM_FAILED_ERROR
    job_status, _, job_error = await _get_job(bg_db, 1)
    assert job_status == "FAILED"
    assert job_error == JOB_FAILED_ERROR


async def test_cascade_transitive_chain(bg_db):
    """A FAILED → B → C → D: a single try_complete_job pass marks B, C, D UPSTREAM_FAILED."""
    await insert_job(bg_db, 1)
    await _insert_task(bg_db, task_id=tid(101), job_id=tid(1), status="FAILED")
    await _insert_task(bg_db, task_id=tid(102), job_id=tid(1), status="PENDING")
    await _insert_task(bg_db, task_id=tid(103), job_id=tid(1), status="PENDING")
    await _insert_task(bg_db, task_id=tid(104), job_id=tid(1), status="PENDING")
    await _insert_dependency(bg_db, previous_id=tid(101), previous_type="task", next_id=tid(102), next_type="task")
    await _insert_dependency(bg_db, previous_id=tid(102), previous_type="task", next_id=tid(103), next_type="task")
    await _insert_dependency(bg_db, previous_id=tid(103), previous_type="task", next_id=tid(104), next_type="task")

    await _run_try_complete(bg_db, 1)

    for task_id in (102, 103, 104):
        status, _ = await _get_task(bg_db, task_id)
        assert status == "UPSTREAM_FAILED", f"task {task_id}"
    job_status, _, _ = await _get_job(bg_db, 1)
    assert job_status == "FAILED"


@pytest.mark.parametrize(
    "upstream_status, expected_downstream, expected_job",
    [
        # CANCELLED upstream cascades to downstream the same way FAILED does, and
        # UPSTREAM_FAILED downstream counts as a failure for the job.
        pytest.param("CANCELLED", "UPSTREAM_FAILED", "FAILED", id="cancelled-cascades"),
        # A cancelling upstream is doomed already, so downstream cascades now;
        # the job waits for the cleanup pass to settle the upstream.
        pytest.param("PENDING_CANCELLED_CLEANUP", "UPSTREAM_FAILED", "RUNNING", id="cancelling-cascades"),
        # COMPLETED upstream is the success case — downstream stays PENDING.
        pytest.param("COMPLETED", "PENDING", "RUNNING", id="completed-does-not-propagate"),
    ],
)
async def test_cascade_from_upstream(bg_db, upstream_status, expected_downstream, expected_job):
    await insert_job(bg_db, 1)
    await _insert_task(bg_db, task_id=tid(101), job_id=tid(1), status=upstream_status)
    await _insert_task(bg_db, task_id=tid(102), job_id=tid(1), status="PENDING")
    await _insert_dependency(bg_db, previous_id=tid(101), previous_type="task", next_id=tid(102), next_type="task")

    await _run_try_complete(bg_db, 1)

    status, _ = await _get_task(bg_db, 102)
    assert status == expected_downstream
    job_status, _, _ = await _get_job(bg_db, 1)
    assert job_status == expected_job


async def test_cascade_group_to_task_propagates_on_first_failure(bg_db):
    """group→task: a failure in the upstream group cascades to downstream-of-group.

    The failing group's still-running sibling (102) is aborted by the
    fail-fast sweep; the job stays RUNNING until the cancelled-cleanup pass
    settles it."""
    await insert_job(bg_db, 1)
    await _insert_group(bg_db, group_id=tid(500), job_id=tid(1))
    await _insert_task(bg_db, task_id=tid(101), job_id=tid(1), status="FAILED", group_id=tid(500))
    await _insert_task(bg_db, task_id=tid(102), job_id=tid(1), status="RUNNING", group_id=tid(500))
    await _insert_task(bg_db, task_id=tid(103), job_id=tid(1), status="PENDING")
    await _insert_dependency(bg_db, previous_id=tid(500), previous_type="group", next_id=tid(103), next_type="task")

    await _run_try_complete(bg_db, 1)

    status, _ = await _get_task(bg_db, 103)
    assert status == "UPSTREAM_FAILED"
    status_102, _ = await _get_task(bg_db, 102)
    assert status_102 == "PENDING_CANCELLED_CLEANUP"
    job_status, _, _ = await _get_job(bg_db, 1)
    assert job_status == "RUNNING"


async def test_cascade_task_to_group(bg_db):
    """task→group: when prev task fails, tasks inside the dependent group are UPSTREAM_FAILED."""
    await insert_job(bg_db, 1)
    await _insert_task(bg_db, task_id=tid(101), job_id=tid(1), status="FAILED")
    await _insert_group(bg_db, group_id=tid(600), job_id=tid(1))
    await _insert_task(bg_db, task_id=tid(201), job_id=tid(1), status="PENDING", group_id=tid(600))
    await _insert_task(bg_db, task_id=tid(202), job_id=tid(1), status="PENDING", group_id=tid(600))
    await _insert_dependency(bg_db, previous_id=tid(101), previous_type="task", next_id=tid(600), next_type="group")

    await _run_try_complete(bg_db, 1)

    for task_id in (201, 202):
        status, _ = await _get_task(bg_db, task_id)
        assert status == "UPSTREAM_FAILED", f"task {task_id}"
    job_status, _, _ = await _get_job(bg_db, 1)
    assert job_status == "FAILED"


async def test_cascade_group_to_group(bg_db):
    """group→group: a failure in upstream group cascades to tasks in downstream group."""
    await insert_job(bg_db, 1)
    await _insert_group(bg_db, group_id=tid(500), job_id=tid(1), name="up")
    await _insert_group(bg_db, group_id=tid(700), job_id=tid(1), name="down")
    await _insert_task(bg_db, task_id=tid(101), job_id=tid(1), status="FAILED", group_id=tid(500))
    await _insert_task(bg_db, task_id=tid(201), job_id=tid(1), status="PENDING", group_id=tid(700))
    await _insert_dependency(bg_db, previous_id=tid(500), previous_type="group", next_id=tid(700), next_type="group")

    await _run_try_complete(bg_db, 1)

    status, _ = await _get_task(bg_db, 201)
    assert status == "UPSTREAM_FAILED"
    job_status, _, _ = await _get_job(bg_db, 1)
    assert job_status == "FAILED"


async def test_cascade_does_not_touch_running(bg_db):
    """Only PENDING tasks are cascaded. RUNNING is not — it was claimed before upstream failed."""
    await insert_job(bg_db, 1)
    await _insert_task(bg_db, task_id=tid(101), job_id=tid(1), status="FAILED")
    await _insert_task(bg_db, task_id=tid(103), job_id=tid(1), status="RUNNING")
    await _insert_dependency(bg_db, previous_id=tid(101), previous_type="task", next_id=tid(103), next_type="task")

    await _run_try_complete(bg_db, 1)

    status_103, _ = await _get_task(bg_db, 103)
    assert status_103 == "RUNNING"
    # Job stays RUNNING because task 103 is still non-terminal.
    job_status, _, _ = await _get_job(bg_db, 1)
    assert job_status == "RUNNING"


# --- Fail-fast group-sibling abort tests (default behavior) ---


@pytest.mark.parametrize("sibling_status", ["PENDING", "RUNNING", "PENDING_FAILURE_CLEANUP"])
async def test_group_sibling_abort_cancels_active_sibling(bg_db, sibling_status):
    """A FAILED group member cancels its still-active sibling regardless of how
    far the sibling had progressed. The sibling is not terminal until the
    cancelled-cleanup pass drops its refs, so the job stays RUNNING."""
    await insert_job(bg_db, 1)
    await _insert_group(bg_db, group_id=tid(500), job_id=tid(1))
    await _insert_task(bg_db, task_id=tid(101), job_id=tid(1), status="FAILED", group_id=tid(500))
    await _insert_task(bg_db, task_id=tid(102), job_id=tid(1), status=sibling_status, group_id=tid(500))

    await _run_try_complete(bg_db, 1)

    status, error = await _get_task(bg_db, 102)
    assert status == "PENDING_CANCELLED_CLEANUP"
    assert error == GROUP_SIBLING_ABORTED_ERROR
    job_status, _, _ = await _get_job(bg_db, 1)
    assert job_status == "RUNNING"


async def test_group_sibling_abort_does_not_touch_completed_sibling(bg_db):
    """The completed-race: a sibling that already reached COMPLETED is terminal
    and must not be clobbered to CANCELLED by the abort sweep."""
    await insert_job(bg_db, 1)
    await _insert_group(bg_db, group_id=tid(500), job_id=tid(1))
    await _insert_task(bg_db, task_id=tid(101), job_id=tid(1), status="FAILED", group_id=tid(500))
    await _insert_task(bg_db, task_id=tid(102), job_id=tid(1), status="COMPLETED", group_id=tid(500))

    await _run_try_complete(bg_db, 1)

    status, _ = await _get_task(bg_db, 102)
    assert status == "COMPLETED"
    job_status, _, _ = await _get_job(bg_db, 1)
    assert job_status == "FAILED"


async def test_group_sibling_abort_only_aborts_the_failing_group(bg_db):
    """Abort is scoped to the group with the failure — a healthy parallel group
    keeps running."""
    await insert_job(bg_db, 1)
    await _insert_group(bg_db, group_id=tid(500), job_id=tid(1), name="doomed")
    await _insert_group(bg_db, group_id=tid(600), job_id=tid(1), name="healthy")
    await _insert_task(bg_db, task_id=tid(101), job_id=tid(1), status="FAILED", group_id=tid(500))
    await _insert_task(bg_db, task_id=tid(102), job_id=tid(1), status="PENDING", group_id=tid(500))
    await _insert_task(bg_db, task_id=tid(201), job_id=tid(1), status="RUNNING", group_id=tid(600))
    await _insert_task(bg_db, task_id=tid(202), job_id=tid(1), status="RUNNING", group_id=tid(600))

    await _run_try_complete(bg_db, 1)

    status_102, _ = await _get_task(bg_db, 102)
    assert status_102 == "PENDING_CANCELLED_CLEANUP"
    for task_id in (201, 202):
        status, _ = await _get_task(bg_db, task_id)
        assert status == "RUNNING", f"task {task_id}"
    # Healthy group still running → job stays RUNNING.
    job_status, _, _ = await _get_job(bg_db, 1)
    assert job_status == "RUNNING"


async def test_group_sibling_abort_cascades_downstream(bg_db):
    """A sibling cancelled by the abort sweep propagates onward: a task depending
    on the now-cancelling sibling is marked UPSTREAM_FAILED in the same pass."""
    await insert_job(bg_db, 1)
    await _insert_group(bg_db, group_id=tid(500), job_id=tid(1))
    await _insert_task(bg_db, task_id=tid(101), job_id=tid(1), status="FAILED", group_id=tid(500))
    await _insert_task(bg_db, task_id=tid(102), job_id=tid(1), status="PENDING", group_id=tid(500))
    await _insert_task(bg_db, task_id=tid(103), job_id=tid(1), status="PENDING")
    await _insert_dependency(bg_db, previous_id=tid(102), previous_type="task", next_id=tid(103), next_type="task")

    await _run_try_complete(bg_db, 1)

    status_102, _ = await _get_task(bg_db, 102)
    status_103, _ = await _get_task(bg_db, 103)
    assert status_102 == "PENDING_CANCELLED_CLEANUP"
    assert status_103 == "UPSTREAM_FAILED"
    job_status, _, _ = await _get_job(bg_db, 1)
    assert job_status == "RUNNING"


async def test_try_complete_job_leaves_terminal_job_alone(bg_db):
    """A job ``cancel_job`` already closed keeps CANCELLED when its last
    cancelled task settles and the rollup runs again."""
    await insert_job(bg_db, 1, status="CANCELLED")
    await _insert_tasks(bg_db, 1, ["COMPLETED", "CANCELLED"])

    await _run_try_complete(bg_db, 1)

    job_status, _, _ = await _get_job(bg_db, 1)
    assert job_status == "CANCELLED"
