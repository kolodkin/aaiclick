from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, Query

from aaiclick.internal_api import tasks as tasks_api
from aaiclick.log_models import MAX_TASK_LOG_LINES
from aaiclick.orchestration.view_models import ClearTaskView, TaskDetail, TaskLogsView, TaskView
from aaiclick.view_models import Page, TaskListFilter

from ..auth import require_admin
from ..deps import orch_scope
from ..errors import problem_responses

router = APIRouter(prefix="/tasks", tags=["tasks"], dependencies=[Depends(orch_scope)])


@router.get("", response_model=Page[TaskView])
async def list_tasks(filter: TaskListFilter = Depends()) -> Page[TaskView]:
    return await tasks_api.list_tasks(filter)


@router.get(
    "/{task_id}",
    response_model=TaskDetail,
    responses=problem_responses(404),
)
async def get_task(task_id: UUID) -> TaskDetail:
    return await tasks_api.get_task(task_id)


@router.get(
    "/{task_id}/logs",
    response_model=TaskLogsView,
    responses=problem_responses(404),
)
async def get_task_logs(
    task_id: UUID,
    tail: int = Query(
        default=MAX_TASK_LOG_LINES, ge=1, le=MAX_TASK_LOG_LINES, description="Return only the last N log lines."
    ),
    attempt: int | None = Query(default=None, ge=1, description="1-based run to read; defaults to the latest."),
) -> TaskLogsView:
    return await tasks_api.get_task_logs(task_id, tail=tail, attempt=attempt)


@router.post(
    "/{task_id}/clear",
    response_model=ClearTaskView,
    responses=problem_responses(403, 404),
    dependencies=[Depends(require_admin)],
)
async def clear_task(task_id: UUID) -> ClearTaskView:
    return await tasks_api.clear_task(task_id)
