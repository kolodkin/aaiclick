Tasks
---

Wire contract for tasks and their logs: `aaiclick/internal_api/tasks.py` and `task_values.py`.

# Verbs

<!-- req: verbs -->
Every REST route, MCP tool and CLI command of the subject has one row.

| CLI                  | Internal API                            | REST (under `/api/v0`)        | MCP tool        | UI view         |
|----------------------|-----------------------------------------|-------------------------------|-----------------|-----------------|
| `task list`          | `list_tasks(filter)`                    | `GET /tasks`                  | `list_tasks`    | prompt dropdown |
| `task get <task_id>` | `get_task(task_id)`                     | `GET /tasks/{task_id}`        | `get_task`      | `@task`         |
| —                    | `get_task_logs(task_id, tail, attempt)` | `GET /tasks/{task_id}/logs`   | `get_task_logs` | `@task` logs    |
| —                    | `clear_task(task_id)`                   | `POST /tasks/{task_id}/clear` | `clear_task`    | —               |

- `GET /tasks/{task_id}/logs` returns a `TaskLogsView` whose `lines` carry `stream` (`stdout`/`stderr`) and `text`, read from the host-independent ClickHouse `task_logs` stream. `?tail=N` keeps the last N lines; `?attempt=N` (1-based, default latest, 404 if out of range) picks the run; `attempts` lists every run with its status.
- `task_values` has no verb of its own; the [Objects](objects.md) verbs reach it: [Viewer — Task Values](../../designs/viewer.md#task-values).

# See Also

- User guide: [Managing Jobs](../../user_guide/orchestration/managing_jobs.md)
- Design: [Orchestration](../../designs/orchestration.md), [Viewer](../../designs/viewer.md) for task values
- Shared rules: [Contracts](../contracts.md)
