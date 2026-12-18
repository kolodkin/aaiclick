Tasks
---

Wire contract for tasks and their logs: `aaiclick/internal_api/tasks.py` and `task_values.py`.

# Verbs

| CLI                  | Internal API                            | REST (under `/api/v0`)        | MCP tool        | UI view            |
|----------------------|-----------------------------------------|-------------------------------|-----------------|--------------------|
| `task list`          | `list_tasks(filter)`                    | `GET /tasks`                  | `list_tasks`    | `@job` tasks table |
| `task get <task_id>` | `get_task(task_id)`                     | `GET /tasks/{task_id}`        | `get_task`      | `@task`            |
| —                    | `get_task_logs(task_id, tail, attempt)` | `GET /tasks/{task_id}/logs`   | `get_task_logs` | `@task` logs       |
| —                    | `clear_task(task_id)`                   | `POST /tasks/{task_id}/clear` | `clear_task`    | —                  |

- `task_values` has no verb of its own. `list_task_values` and `read_task_value` show a task's inputs and results as rows of the job's object listing, reached through the [Objects](objects.md) verbs with a job scope.

# View Models

| Models                                                    | Defined in                              |
|-----------------------------------------------------------|-----------------------------------------|
| `TaskView`, `TaskDetail`, `TaskLogsView`, `ClearTaskView` | `aaiclick/orchestration/view_models.py` |
| `TaskListFilter`, `Page`                                  | `aaiclick/view_models.py`               |

# Errors

| Error      | Raised by              |
|------------|------------------------|
| `NotFound` | `tasks`, `task_values` |

Shapes, pagination and the error-to-status mapping: [Contracts](../contracts.md).

# See Also

- User guide: [Managing Jobs](../../user_guide/orchestration/managing_jobs.md)
- Design: [Orchestration](../../designs/orchestration.md), [Viewer](../../designs/viewer.md) for task values
