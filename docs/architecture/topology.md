Topology
---

Process roles, deployment modes and where task code runs.

# Topology

**Implementation**: `aaiclick/orchestration/local_runtime.py`

| Component         | Count | Role                                                                 |
|-------------------|-------|----------------------------------------------------------------------|
| PostgreSQL        | 1     | Orchestration + user state: jobs, tasks, `task_logs`, workers, auth  |
| ClickHouse        | 1     | Data factory: Object tables, oplog                                   |
| API server        | 1     | Combined REST + MCP FastAPI app                                      |
| Background worker | 1     | Cron scheduling, dead-worker detection, sole table-cleanup authority |
| Execution worker  | N     | Claims tasks; runs each in a child process / container / Pod         |

Processes never talk to each other: claiming, heartbeats, cancellation polling and task logs go through PostgreSQL; data through ClickHouse. Local mode collapses the three process roles into one process on embedded chdb + SQLite. Its execution workers are tasks of that process's event loop; with more than one, each task of a job runs in a child process.

# Deployment Modes

**Implementation**: `aaiclick/backend.py`

The two modes and their URLs are in [Deployment](../user_guide/deployment.md#deployment-modes).
What changes inside the system between them:

| Aspect              | Local (SQLite, chdb optional)             | Distributed (PostgreSQL, ClickHouse optional) |
|---------------------|-------------------------------------------|------------------------------------------|
| **Detection**       | `is_local()`: SQL URL `sqlite` and no ClickHouse server <!-- req: deploy, modes, no clickhouse, local: SQLite with no ClickHouse URL is local mode --> | otherwise |
| **Schema**          | `create_all`, no revision chain           | Alembic revision chain                   |
| **Task claiming**   | One `UPDATE … RETURNING` statement        | Atomic CTE with `FOR UPDATE SKIP LOCKED` |
| **Table lifecycle** | `LocalLifecycleHandler` (in-process task) | `OrchLifecycleHandler` (SQL refcounts)   |

**One migration chain, not two.** Alembic revisions target PostgreSQL only — they use plain `ALTER` of constraints, which SQLite cannot run without alembic's batch (copy-and-move) mode. Supporting both would mean writing, reviewing and testing every revision twice for a local database meant to be thrown away. Local SQLite is built by `create_all` and recreated, not migrated, when it falls behind (`aaiclick setup --force`).

The cost: locally there is no `alembic_version` row to answer *is this database current?* `setup` builds a throwaway in-memory database from the same `create_all` and diffs the real one against it — tables, column types, indexes, unique constraints, foreign keys. Missing tables (`missing_local_tables`) are added by a plain `create_all`; a table in the wrong shape (`stale_local_db_reason`) means recreating the database, since SQLite cannot `ALTER` its way there.

Accepted limit: anything a revision does that `create_all` would not (a backfill, a data repair) is invisible — local databases are recreated, so there is nothing to backfill.

## Worker runner

**Implementation**: `aaiclick/orchestration/execution/runner_env.py`

The runner a task gets ([Runners — Runner modes](../user_guide/orchestration/runners.md#runner-modes))
is a property of the worker's deployment, read once from `AAICLICK_RUNNER`, not
of the job: <!-- req: runner, mode, by worker: the worker's AAICLICK_RUNNER decides between container and Pod, not the job --> the compose stack ships the `aaiclick-docker` worker with the host
socket mounted, the helm chart the `aaiclick-kubectl` worker with a
ServiceAccount, and a claimed task runs on whatever its worker has.

- Tasks without an image (`tasks.image_source IS NULL`) run as a host subprocess on every worker.
- A `kubernetes` worker runs the concurrent reconciler of [Kubernetes Runner](orchestration/kubernetes_runner.md) instead of the serial loop.
- No auto-detection: `aaiclick-kubectl` inherits the docker CLI, so an installed binary says nothing.
- `execution-worker start` validates the value and rejects `kubernetes` with `AAICLICK_LOCAL_BUILD` (the cluster cannot pull from the worker's daemon).

# Backend differences

aaiclick runs on two backend pairs. The Object and task APIs are the same on
both; these are the differences.

| Concern                         | Local: chdb + SQLite                            | Distributed: ClickHouse + PostgreSQL         |
|---------------------------------|-------------------------------------------------|----------------------------------------------|
| Processes                       | one: `local start` runs server and all workers  | server, execution workers, background worker |
| Auth                            | off: a synthetic admin, bound to `127.0.0.1`    | required: session or API token <!-- req: deploy, modes, login, admin: in local mode every caller is an admin, over REST and over MCP --> |
| Container runners               | none: tasks run in the server or a child of it  | `AAICLICK_RUNNER=docker` or `kubernetes`     |
| Local file paths                | read and export                                 | raise: a server would use its own disk <!-- req: deploy, modes, local files: local file paths can be read and written with chdb, and are refused with a server --> |
| `.bz2` export                   | raises `ValueError`                             | supported <!-- req: deploy, modes, bz2: export to .bz2 is refused with chdb --> |
| S3 `connection=` named sessions | ignored                                         | used <!-- req: deploy, modes, cloud round trip: a file exported to the cloud can be opened again on both backends --> |
| `QueryStats`                    | `read_rows`, `read_bytes`, `elapsed_s` only     | also result and written counts <!-- req: deploy, modes, query stats: chdb reports what a query read, and a server also what it wrote and returned --> |
| Change signal for live views    | in-process bus                                  | PostgreSQL `LISTEN` / `NOTIFY`               |

chdb holds one embedded engine per process. A nested context reuses the
outer client rather than opening a second session, <!-- req: object, context, one session: a nested orchestration context reuses the outer ClickHouse client --> and a session cannot be
reopened in the same process after cleanup — see
`docs/contributor/testing.md` — "chdb Session Constraint".

A task child of `local start` never opens chdb. The server hands it one end of
a pipe (`aaiclick/data/object_context/ch_pipe.py`), and a server thread runs
each of its queries on the shared session. <!-- req: deploy, modes, local, workers, one chdb: a task child reads and writes Objects through the server's chdb session -->
The task runner passes that hand-off as an opaque value: with a ClickHouse
server, or none, it is empty and the child connects by itself.

- Each execution worker is the same claim loop as a standalone worker, so every task is claimed once. <!-- req: deploy, modes, local, workers, claim once: with several local workers each task runs once -->
- The server applies pending ClickHouse migrations before its workers start, so task processes find none. <!-- req: deploy, modes, local, workers, migrate: several tasks starting on a fresh data directory migrate it once -->
- Stopping the server kills children still running. <!-- req: deploy, modes, local, workers, stop: stopping the local server kills task children still running -->
- Killing a child kills what it started, so a cancelled shell task's command stops too. <!-- req: deploy, modes, local, workers, shell cancel: cancelling a shell task stops its command -->
- A cancelled or timed-out task ends once its running query has returned, as if the query ran inside the task; a stopping server waits 5 seconds at most. <!-- req: deploy, modes, local, workers, query end: a cancelled task ends after its running query returns -->
- The server gives each child a number no other running child has, and it goes into every temporary table name, so two tasks never share one. <!-- req: deploy, modes, local, workers, unique ids: tasks running at once mint different table IDs -->
- A worker that fails is logged and stops alone; the others go on. <!-- req: deploy, modes, local, workers, worker failure: one failing local worker does not stop the others -->
- An image task is refused under any worker count. <!-- req: deploy, modes, local, workers, images: an image task is refused under any worker count -->
- One background worker and one server process, whatever the worker count.

# Execution layers

**Implementation**: `aaiclick/orchestration/execution/dispatch.py`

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

A `module` entrypoint runs *inside* the shim; a `shell` argv *replaces* it, bypassing bootstrap and `execute_task`. A `jvm` task is a shell task whose argv is a class name: the shim is the SDK jar embedded in the user's image (`docs/architecture/orchestration/task_interface.md`) and speaks the shell file data plane.

# Architecture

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

**Key property**: every command lives in exactly one place. The surfaces only parse input, call `internal_api.*` and render the result natively. <!-- req: api, rest, resources: jobs, tasks, workers, objects and dashboards each have their REST routes -->

# Why

- **One chdb owner, queries over a pipe**: chdb locks its data directory per
  process ([clickhouse-local guide](https://clickhouse.com/docs/chdb/guides/clickhouse-local)),
  for a read-only open too, and sharing one between processes is an open
  request ([chdb discussion #214](https://github.com/chdb-io/chdb/discussions/214)).
  One session does serve several threads at once (the `chdb.session.Session`
  docstring: "Sessions are thread-safe"), so the owner answers every child
  from its own. The exception is an insert through the `Python()` table
  function: two at once mix up their tables, so the owner runs those one at a
  time.
- **Children of the server, not a socket**: a pipe handed over at spawn needs
  no discovery, stale-file handling or auth. The price: a separately started
  process cannot join.
- **The same claim loop N times, not one loop running N tasks**: claiming,
  heartbeats and result handling stay the code every worker runs.
- **Spawned, not forked**: a forked child inherits the owner's engine, and
  chdb refuses to run in one.
