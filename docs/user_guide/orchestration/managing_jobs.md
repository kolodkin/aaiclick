Managing Jobs
---

# Managing Jobs

## Inspect jobs

=== "Python"

    ```python
    from aaiclick.orchestration import get_job, list_jobs, orch_context

    async with orch_context():
        jobs = await list_jobs(status="RUNNING", name_like="%crawl%", limit=20)
        job = await get_job(job_id)
    ```

=== "CLI"

    ```bash
    python -m aaiclick job list [--status RUNNING] [--like "%crawl%"] [--limit 20 --offset 40]
    python -m aaiclick job get <id>
    python -m aaiclick job stats <id>
    python -m aaiclick task list [--job <ref>] [--like "%load%"] [--status FAILED] [--limit 20 --offset 40]
    ```

=== "REST"

    ```bash
    curl "http://127.0.0.1:5255/api/v0/jobs?status=RUNNING&limit=20"
    curl http://127.0.0.1:5255/api/v0/jobs/<id>
    curl http://127.0.0.1:5255/api/v0/jobs/<id>/stats
    curl "http://127.0.0.1:5255/api/v0/tasks?job=<ref>&name=%25load%25"
    ```

- `job get` finds a job by its id. <!-- req: job, inspect, get -->
- The job list is filtered by status or by a name pattern, where `%` stands for any text. <!-- req: job, inspect, list, filter: the job list can be filtered by status or by a name pattern -->
- `limit` and `offset` page through the list. <!-- req: job, inspect, list, pages -->
- `job stats` counts the tasks of a job by status. <!-- req: job, inspect, stats -->
- The task list is filtered by job, status or name pattern. <!-- req: job, inspect, tasks, filter -->
- `task list` prints the tasks of a job. <!-- req: job, inspect, tasks, cli -->

## Cancel a job

Cancels the job and all its non-terminal tasks in one step. <!-- req: job, cancel, all tasks: cancelling a job cancels all its unfinished tasks -->
Workers detect cancellation by polling task status; a CPU-bound task won't interrupt until it
yields.

- Finished tasks keep their status and result. <!-- req: job, cancel, finished tasks -->
- A job that has already ended cannot be cancelled. <!-- req: job, cancel, ended job -->
- An unknown job id is an error. <!-- req: job, cancel, unknown job -->

=== "Python"

    ```python
    from aaiclick.orchestration import cancel_job, orch_context

    async with orch_context():
        job = await cancel_job(job_id)  # raises JobNotFound / JobAlreadyTerminal
    ```

=== "CLI"

    ```bash
    python -m aaiclick job cancel <id>
    ```

=== "REST"

    ```bash
    curl -X POST http://127.0.0.1:5255/api/v0/jobs/<id>/cancel
    ```

## Re-run tasks (clear)

`clear_task` runs a task again (Airflow-style "clear task"):

- The task and all its transitive downstream tasks go back to PENDING. <!-- req: task, clear, downstream -->
- Upstream tasks and their results are untouched. <!-- req: task, clear, upstream kept -->
- A finished job is reactivated. <!-- req: task, clear, job reactivated -->

=== "Python"

    ```python
    from aaiclick.orchestration import orch_context
    from aaiclick.orchestration.execution.claiming import clear_task

    async with orch_context():
        cleared_task_ids, job = await clear_task(task_id)
    ```

=== "REST"

    ```bash
    curl -X POST http://127.0.0.1:5255/api/v0/tasks/<task_id>/clear
    ```

# Task Logs

Task output streams into the ClickHouse `task_logs` table, one
place whichever host, container, or Pod ran the task.

- A long task can be tailed live: its output is stored while it runs (flushed every ~2 s). <!-- req: task, logs, live -->
- Task stdout and stderr are captured. <!-- req: task, logs, captured --> `logging` records appear only
  when their handler writes there (e.g. `logging.basicConfig()` inside the task).
- Logs are deleted with the other data of the job. <!-- req: task, logs, retention -->
- A task's log is read back from ClickHouse, for its latest attempt by default. <!-- req: task, logs, read, latest -->
- Fetch them via `GET /api/v0/tasks/<task_id>/logs?tail=100`; `tail` returns the last lines, in order. <!-- req: task, logs, read, tail: tail returns the last lines of a task's log, in order -->

`AAICLICK_TASK_LOGS` picks where task output goes:

| Value            | ClickHouse `task_logs` (UI log panel) | Console |
|------------------|---------------------------------------|---------|
| `both` (default) | yes                                   | yes <!-- req: task, logs, destination, both: by default task output goes to ClickHouse and to the console --> |
| `clickhouse`     | yes                                   | no <!-- req: task, logs, destination, clickhouse: AAICLICK_TASK_LOGS=clickhouse keeps task output off the console --> |
| `console`        | no                                    | yes <!-- req: task, logs, destination, console: AAICLICK_TASK_LOGS=console keeps task output out of ClickHouse --> |

Any other value is an error. <!-- req: task, logs, destination, unknown: an unknown AAICLICK_TASK_LOGS value is an error -->

Console output is printed line by line. Container output carries a `[task N]`
prefix — live for followed containers, at exit for `module` containers.
aaiclick's own framework logs always go to the console.

## Worker logs

Every long-running command (`local start`, `execution-worker start`,
`background start`) writes timestamped `INFO` lines to stderr. <!-- req: worker, execution, log lines: a worker writes timestamped lines about its tasks to stderr --> The execution
worker logs `executing task` before each task and `completed task` (or the
failure state) after it, so a slow task shows up as a gap between its two
lines. Local mode also logs `chdb session ready in Ns` when the embedded
engine starts. The first task after a start is still slower than the rest: the
engine's first DDL and first insert fault more of its ~540 MB library into
memory.
