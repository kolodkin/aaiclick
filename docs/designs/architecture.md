Architecture
---

Process roles, deployment modes and where task code runs; what differs between
backends; the shared SQL and ClickHouse data model, table naming and row order.

# Topology

**Implementation**: `aaiclick/orchestration/local_runtime.py`

<!-- arch: process-topology -->
| Component         | Count | Role                                                                 |
|-------------------|-------|----------------------------------------------------------------------|
| PostgreSQL        | 1     | Orchestration + user state: jobs, tasks, workers, auth, table refs   |
| ClickHouse        | 1     | Data factory: Object tables, `task_logs`, oplog                      |
| API server        | 1     | Combined REST + MCP FastAPI app                                      |
| Background worker | 1     | Cron scheduling, dead-worker detection, sole table-cleanup authority |
| Execution worker  | N     | Claims tasks; runs each in a child process / container / Pod         |

Processes never talk to each other: claiming, heartbeats and cancellation polling go through PostgreSQL; data and logs through ClickHouse. Local mode collapses the three process roles into one process (hence exactly one execution worker) on embedded chdb + SQLite.

# Deployment Modes

**Implementation**: `aaiclick/backend.py`

<!-- arch: deployment-modes -->
The two modes and their URLs are in [Deployment](../user_guide/deployment.md#deployment-modes).
What changes inside the system between them:

| Aspect              | Local (chdb + SQLite)                     | Distributed (ClickHouse + PostgreSQL)    |
|---------------------|-------------------------------------------|------------------------------------------|
| **Detection**       | `is_local()`: CH URL `chdb://` and SQL URL `sqlite` | otherwise                      |
| **Schema**          | `create_all`, no revision chain           | Alembic revision chain                   |
| **Task claiming**   | One `UPDATE … RETURNING` statement        | Atomic CTE with `FOR UPDATE SKIP LOCKED` |
| **Table lifecycle** | `LocalLifecycleHandler` (in-process task) | `OrchLifecycleHandler` (SQL refcounts)   |

**One migration chain, not two.** Alembic revisions target PostgreSQL only — they use plain `ALTER` of constraints, which SQLite cannot run without alembic's batch (copy-and-move) mode. Supporting both would mean writing, reviewing and testing every revision twice for a local database meant to be thrown away. Local SQLite is built by `create_all` and recreated, not migrated, when it falls behind (`aaiclick setup --force`).

The cost: locally there is no `alembic_version` row to answer *is this database current?* `setup` builds a throwaway in-memory database from the same `create_all` and diffs the real one against it — tables, column types, indexes, unique constraints, foreign keys. Missing tables (`missing_local_tables`) are added by a plain `create_all`; a table in the wrong shape (`stale_local_db_reason`) means recreating the database, since SQLite cannot `ALTER` its way there.

Accepted limit: anything a revision does that `create_all` would not (a backfill, a data repair) is invisible — local databases are recreated, so there is nothing to backfill.

## Worker runner

**Implementation**: `aaiclick/orchestration/execution/runner_env.py`

<!-- arch: worker-runner -->
The runner a task gets ([Runners — Runner modes](../user_guide/orchestration/runners.md#runner-modes))
is a property of the worker's deployment, read once from `AAICLICK_RUNNER`, not
of the job: the compose stack ships the `aaiclick-docker` worker with the host
socket mounted, the helm chart the `aaiclick-kubectl` worker with a
ServiceAccount, and a claimed task runs on whatever its worker has.

- Tasks without an image (`tasks.image_source IS NULL`) run as a host subprocess on every worker.
- A `kubernetes` worker runs the concurrent reconciler of `kubernetes_runner.md` instead of the serial loop.
- No auto-detection: `aaiclick-kubectl` inherits the docker CLI, so an installed binary says nothing.
- `execution-worker start` validates the value and rejects `kubernetes` with `AAICLICK_LOCAL_BUILD` (the cluster cannot pull from the worker's daemon).

# Execution layers

**Implementation**: `aaiclick/orchestration/execution/dispatch.py`

<!-- arch: execution-layers -->
A runner's *invocation* sits at a different layer than the task it runs; the `module` path blurs the two. Every runner has the same three layers:

1. **Host worker** — the runner's ExecuteFn (`mp_worker.py`, `docker_worker.py`, `kubernetes_worker.py`): claim, heartbeat, cancellation poll, wait, result read.
2. **Runner invocation** — *what the runner launches*: the mp child target, `docker run <image> <argv>`, or the Pod `command`. **`entry_type` branches here.**
3. **Task execution** — `execute_task(task)` running the module entrypoint.

`python -m aaiclick.orchestration.execution.remote_result --task-id N --run-epoch M` (run by docker containers and Pods) is a **layer-2 bootstrap shim** — not a queue-claiming loop, not task execution: it loads one task by id, boots `orch_context()`, calls `execute_task`, writes a `RemoteTaskResult` row and exits.

| entry_type | layer-2 runner invocation                                                     | layer-3 execution                                                          |
|------------|-------------------------------------------------------------------------------|----------------------------------------------------------------------------|
| `module`   | bootstrap shim (mp child / `remote_result` shim in a container or Pod)        | shim calls `execute_task`                                                  |
| `shell`    | the user's argv directly, with `in.json` / `out.json` under `AAICLICK_IO_DIR` | none — the argv *is* the execution                                         |
| `jvm`      | the image's own `ENTRYPOINT` (the `aaiclick-task-api` shim) + the class name  | the shim reads `in.json`, invokes the `@AaiTask` method, writes `out.json` |

A `module` entrypoint runs *inside* the shim; a `shell` argv *replaces* it, bypassing bootstrap and `execute_task`. A `jvm` task is a shell task whose argv is a class name: the shim is the SDK jar embedded in the user's image (`docs/designs/task_interface.md`) and speaks the shell file data plane.

# Architecture

<!-- arch: server-layers -->
```
         ┌──────── aaiclick/internal_api/ (typed domain functions) ────────┐
         │   list_jobs(filter)  → Page[JobView]                            │
         │   get_job(ref)       → JobDetail                                │
         │   run_job(req)       → JobView                                  │
         │   ...                                                           │
         └───────────────────────────────┬─────────────────────────────────┘
                                         │
             ┌───────────────────────────┼───────────────────────────┐
             ▼                           ▼                           ▼
        CLI renderer              FastAPI routers              FastMCP tools
      (text / --json)          (response_model=...)          (typed return)
      aaiclick/__main__.py     aaiclick/server/routers/      aaiclick/server/mcp.py
```

**Key property**: every command lives in exactly one place. The surfaces only parse input, call `internal_api.*` and render the result natively.

# Backends

aaiclick runs on two backend pairs. The Object and task APIs are the same on
both; these are the differences.

<!-- arch: backend-capabilities -->
| Concern                         | Local: chdb + SQLite                            | Distributed: ClickHouse + PostgreSQL         |
|---------------------------------|-------------------------------------------------|----------------------------------------------|
| Processes                       | one: `local start` runs server and both workers | server, execution workers, background worker |
| Auth                            | off: a synthetic admin, bound to `127.0.0.1`    | required: session or API token               |
| Container runners               | none: tasks run in a child process              | `AAICLICK_RUNNER=docker` or `kubernetes`     |
| Local file paths                | read and export                                 | raise: a server would use its own disk       |
| `.bz2` export                   | raises `ValueError`                             | supported                                    |
| S3 `connection=` named sessions | ignored                                         | used                                         |
| `QueryStats`                    | `read_rows`, `read_bytes`, `elapsed_s` only     | also result and written counts               |
| Change signal for live views    | in-process bus                                  | PostgreSQL `LISTEN` / `NOTIFY`               |

<!-- arch: one-chdb-session-per-process -->
chdb holds one embedded engine per process. A nested context reuses the
outer client rather than opening a second session, and a session cannot be
reopened in the same process after cleanup — see
`docs/contributor/testing.md` — "chdb Session Constraint".

# DB Models

**Implementation**: `aaiclick/orchestration/models.py`

<!-- arch: db-models -->
All entities use **Snowflake IDs** from ClickHouse [`generateSnowflakeID()`](https://clickhouse.com/docs/sql-reference/functions/uuid-functions#generateSnowflakeID) — distributed, time-ordered, no DB round-trip — stored as `BIGINT`.

## Status Enums

| Type                    | Values                                                                                                              |
|-------------------------|---------------------------------------------------------------------------------------------------------------------|
| `JobStatus`             | PENDING, RUNNING, COMPLETED, FAILED, CANCELLED                                                                      |
| `TaskStatus`            | PENDING, RUNNING, COMPLETED, FAILED, CANCELLED, PENDING_FAILURE_CLEANUP, PENDING_CANCELLED_CLEANUP, UPSTREAM_FAILED |
| `ExecutionWorkerStatus` | ACTIVE, STOPPING, STOPPED                                                                                           |
| `RunType`               | SCHEDULED, MANUAL, SANDBOX                                                                                          |

Three `TaskStatus` values are set by the background sweep, not the worker:

- `PENDING_FAILURE_CLEANUP` — transient; a failed or dead-worker run awaiting ref cleanup before it retries to PENDING or settles to FAILED.
- `PENDING_CANCELLED_CLEANUP` — transient; set by `cancel_job` and the fail-fast group-sibling abort. The worker kills the run; the sweep drops the attempt's refs and settles the task to CANCELLED once no worker owns it (`execution_worker_id` is NULL — released on report-back or by the expired-claim sweep).
- `UPSTREAM_FAILED` — terminal; a pending task whose transitive upstream failed or was cancelled.

## Entities

- **RegisteredJob** — job catalog entry (unique `name`, cron `schedule`, defaults, `next_run_at`); see [Registered Jobs](orchestration.md#registered-jobs).
- **Job** — one workflow run, optionally linked to its `RegisteredJob`.
- **Task** — single executable unit. `run_epoch` is a fencing token bumped on every reset or reclaim.
- **Group** — logical task grouping, nestable via `parent_group_id`.
- **Dependency** — composite PK `(previous_id, previous_type, next_id, next_type)`; each side is `'task'` or `'group'`, so all four combinations are supported.
- **ExecutionWorker** — a worker process with heartbeat and task counters.

# Storage

## Databases

<!-- arch: internal-databases -->
The `AAICLICK_CH_URL` database holds only user objects. The internal tables
(`operation_log`, `task_logs`, `schema_migrations`) live beside it in
`<data_db>_internal` (`default_internal` under chdb), so grants, retention
and backups can treat them apart. A data database ending in `_internal` is
refused, so two deployments sharing a server can't collide. Every internal query names it through
`internal_table()` in `aaiclick/backend.py`; migration scripts write
`{internal_db}`, which the runner substitutes.

## operation_log (ClickHouse)

Append-only audit log. Fields: `id` (Snowflake), `result_table`, `operation`,
`kwargs` (`Map(String, String)`), `sql_template`, `task_id`, `job_id`,
`run_id`, `created_at` (`DateTime64(3, 'UTC')`, like `task_logs.created_at`
and `schema_migrations.applied_at`). ORDER BY `(result_table, created_at)`.
Deleted with the owning job when it expires (`AAICLICK_JOB_TTL_DAYS`).

`kwargs` names every input (e.g. `{"left": ..., "right": ...}` for binary
ops). Only `p_` / `j_` / `t_` values count as tables, so a join's `how` can
sit beside them. Values must be strings — a non-string makes ClickHouse
silently drop the row, so recording raises `TypeError` and callers encode
lists at the call site (`",".join(...)`).

## table_registry (SQL)

Ownership metadata for every ClickHouse data table: `table_name` (PK) →
`(job_id, task_id, run_id, created_at)`. Written once at creation through the
lifecycle handler's queue; the background worker deletes a row when it drops
the table, and on job expiry or orphan cleanup for TTL'd rows.

It once lived in ClickHouse as an append-only MergeTree table. It moved to
SQL because every consumer is a keyed lookup or an owner join during
background cleanup — not append-only audit.

## Initialization

`init_oplog_tables` brings the CH schema up to date through the migration
runner (`aaiclick/oplog/migrate.py`): local mode applies pending migrations
directly; distributed mode raises, asking for `aaiclick migrate upgrade`.

# Table Lifecycle & Cleanup

<!-- arch: job-driven-cleanup -->
All cleanup is job-driven. The per-job `preservation_mode` gates what cleanup
does:

| Mode   | Cleanup behavior                                                |
|--------|-----------------------------------------------------------------|
| `NONE` | Drop unpinned tables as soon as refs fall to zero (default).    |
| `FULL` | Skip the drop entirely — tables live until the job TTL expires. |

Jobs completed more than `AAICLICK_JOB_TTL_DAYS` ago lose all their data: CH
tables, oplog entries, SQL metadata.

# Schema Storage

<!-- arch: schema-in-sql -->
Per-table fieldtype and column metadata live as a serialised `Schema`
(Pydantic JSON) in the SQL `table_registry.schema_doc` column, read back to
hydrate the in-memory `Schema`. There is no per-column ClickHouse `COMMENT`
storage — DDL emits user columns only.

`Schema` = "what a table is" and `ViewSchema` = "how to read it", and the
registry can never see the latter: `create_object()` is the registry's only
writer and rejects a `ViewSchema`. View operators (`where`, `rename`,
`with_columns`, `explode`, column selection) never create a table or a
registry row — only `copy()` does.

# Table Naming and Scopes

<!-- arch: table-name-prefixes -->
A table's scope is recorded only in its name ([ObjectContext — Scopes](../user_guide/object_context.md#scopes-temp-temp_named-job-global)):
Python and SQL cleanup tell scopes apart by prefix alone, with no registry
lookup (`aaiclick/data/scope.py`).
