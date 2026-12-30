from __future__ import annotations

import pytest

from aaiclick.auth import security
from aaiclick.log_models import MAX_TASK_LOG_LINES
from aaiclick.orchestration.factories import _callable_to_string, create_job
from aaiclick.orchestration.fixtures.sample_tasks import simple_task
from aaiclick.orchestration.jobs.queries import get_tasks_for_job
from aaiclick.orchestration.logging import flush_task_logs
from aaiclick.orchestration.view_models import ClearTaskView, TaskDetail, TaskLogsView, TaskView
from aaiclick.testing import set_task_runs, tid
from aaiclick.view_models import STDOUT_STREAM, LogLine, Page, Problem, ProblemCode

from ..app import API_PREFIX

RBAC_SECRET = "rbac-tasks-test-secret-key-32-plus-bytes"


async def test_viewer_cannot_clear_task(orch_ctx, app_client, monkeypatch):
    """``clear_task`` bumps ``run_epoch`` and resets downstream tasks — a
    mutation, so it is admin-only like cancel/purge."""
    monkeypatch.setattr("aaiclick.auth.config.is_local", lambda: False)
    monkeypatch.setenv("AAICLICK_JWT_SECRET", RBAC_SECRET)
    job = await create_job("rbac_clear_job", simple_task)
    task = (await get_tasks_for_job(job.id))[0]
    token = security.encode_access_token(user_id=tid(2), role="viewer", secret=RBAC_SECRET, ttl=60)

    response = await app_client.post(
        f"{API_PREFIX}/tasks/{task.id}/clear", headers={"Authorization": f"Bearer {token}"}
    )

    assert response.status_code == 403


async def test_get_task(orch_ctx, app_client):
    job = await create_job("http_task_job", simple_task)
    task = (await get_tasks_for_job(job.id))[0]

    response = await app_client.get(f"{API_PREFIX}/tasks/{task.id}")

    assert response.status_code == 200
    detail = TaskDetail.model_validate(response.json())
    assert detail.id == task.id
    assert detail.entrypoint == _callable_to_string(simple_task)


async def test_get_task_logs(orch_ctx, app_client):
    job = await create_job("logs_route_job", simple_task)
    task = (await get_tasks_for_job(job.id))[0]

    response = await app_client.get(f"{API_PREFIX}/tasks/{task.id}/logs")

    assert response.status_code == 200
    logs = TaskLogsView.model_validate(response.json())
    assert logs.available is False


async def test_get_task_logs_reads_through_scope(orch_ctx, app_client):
    """A task with captured logs returns them — exercising the read
    path through the router's ``orch_scope`` dependency."""
    job = await create_job("logs_route", simple_task)
    task = (await get_tasks_for_job(job.id))[0]
    await flush_task_logs(task.id, job.id, tid(123), [LogLine(stream=STDOUT_STREAM, text="hello from the log")])
    await set_task_runs(task.id, [tid(123)])

    response = await app_client.get(f"{API_PREFIX}/tasks/{task.id}/logs")

    assert response.status_code == 200
    logs = TaskLogsView.model_validate(response.json())
    assert logs.available is True
    assert [(line.stream, line.text) for line in logs.lines] == [(STDOUT_STREAM, "hello from the log")]


async def test_get_task_logs_accepts_tail_param(orch_ctx, app_client):
    job = await create_job("logs_tail_route_job", simple_task)
    task = (await get_tasks_for_job(job.id))[0]

    response = await app_client.get(f"{API_PREFIX}/tasks/{task.id}/logs", params={"tail": 5})

    assert response.status_code == 200
    TaskLogsView.model_validate(response.json())


async def test_get_task_logs_attempt_param(orch_ctx, app_client):
    job = await create_job("logs_attempt_route", simple_task)
    task = (await get_tasks_for_job(job.id))[0]
    await flush_task_logs(task.id, job.id, tid(1), [LogLine(stream=STDOUT_STREAM, text="try one")])
    await flush_task_logs(task.id, job.id, tid(2), [LogLine(stream=STDOUT_STREAM, text="try two")])
    await set_task_runs(task.id, [tid(1), tid(2)])

    first = await app_client.get(f"{API_PREFIX}/tasks/{task.id}/logs", params={"attempt": 1})
    missing = await app_client.get(f"{API_PREFIX}/tasks/{task.id}/logs", params={"attempt": 3})

    assert first.status_code == 200
    logs = TaskLogsView.model_validate(first.json())
    assert [line.text for line in logs.lines] == ["try one"]
    assert missing.status_code == 404


async def test_get_task_logs_rejects_tail_above_cap(orch_ctx, app_client):
    job = await create_job("logs_tail_cap_job", simple_task)
    task = (await get_tasks_for_job(job.id))[0]

    response = await app_client.get(f"{API_PREFIX}/tasks/{task.id}/logs", params={"tail": MAX_TASK_LOG_LINES + 1})

    assert response.status_code == 422


async def test_clear_task(orch_ctx, app_client):
    job = await create_job("http_clear_job", simple_task)
    task = (await get_tasks_for_job(job.id))[0]

    response = await app_client.post(f"{API_PREFIX}/tasks/{task.id}/clear")

    assert response.status_code == 200
    view = ClearTaskView.model_validate(response.json())
    assert view.cleared_task_ids == [task.id]
    assert view.job.id == job.id


@pytest.mark.parametrize(
    "method, path",
    [
        pytest.param("GET", f"/tasks/{tid(999999999)}", id="get-task"),
        pytest.param("GET", f"/tasks/{tid(999999999)}/logs", id="get-task-logs"),
        pytest.param("POST", f"/tasks/{tid(999999999)}/clear", id="clear-task"),
    ],
)
async def test_unknown_task_returns_404(orch_ctx, app_client, method, path):
    response = await app_client.request(method, f"{API_PREFIX}{path}")

    assert response.status_code == 404
    problem = Problem.model_validate(response.json())
    assert problem.code is ProblemCode.NOT_FOUND


async def test_list_tasks(orch_ctx, app_client):
    job = await create_job("http_list_tasks", simple_task)
    task = (await get_tasks_for_job(job.id))[0]

    response = await app_client.get(f"{API_PREFIX}/tasks", params={"job": "http_list_tasks"})

    assert response.status_code == 200
    assert [t.id for t in Page[TaskView].model_validate(response.json()).items] == [task.id]
