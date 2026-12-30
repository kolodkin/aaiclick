Orchestration Without ClickHouse
---

Closes the four open items of `docs/future.md` — "Orchestration Without ClickHouse".

# Intent

Orchestration (jobs, tasks, workers, logs) already lives in SQL. A deployment
that never uses an `Object` should run with no ClickHouse process, no chdb
file and no ClickHouse driver installed.

**Non-goals**: moving the oplog or lineage out of ClickHouse; a UI that hides
Object screens when ClickHouse is off; changing how SQLite limits container
jobs.

# Setting

`AAICLICK_CH_URL=none` turns ClickHouse off. No new variable: the URL already
picks the backend, and a second switch could contradict it.

| Helper (`aaiclick/backend.py`) | `chdb://…` | `clickhouse://…` | `none`           |
|--------------------------------|------------|------------------|------------------|
| `has_clickhouse()` (new)       | True       | True             | False            |
| `is_chdb()`                    | True       | False            | False            |
| `is_local()`                   | if SQLite  | False            | if SQLite        |

`is_local()` becomes "SQLite and no ClickHouse server": `none` + SQLite is
local mode (`local start`, one process, no auth); `none` + PostgreSQL is
distributed.

# Behavior with ClickHouse off

- **Objects raise.** `create_ch_client()` raises `RuntimeError`: "ClickHouse
  is off (AAICLICK_CH_URL=none): Objects are unavailable. Point
  AAICLICK_CH_URL at chdb or a ClickHouse server." `orch_context` keeps its
  `LazyChClient`, so the error appears on the first ClickHouse call and
  SQL-only code never sees it. `object_context()` raises at entry.
- **Ids.** `SnowflakeGenerator` mints in memory, as with chdb, so the error a
  user sees is the one above, not a failed connect.
- **Task start.** `task_scope` skips `init_oplog_tables`.
- **Setup and migrate.** `setup` reports the ClickHouse step as skipped;
  `migrate upgrade` runs Alembic only; `current` / `history` list no
  ClickHouse versions.
- **Background worker.** No startup probe; the `operation_log` deletes of
  expired-job and orphan cleanup are skipped. Table drops need no change:
  with no Objects `table_registry` is empty.
- **Server.** An endpoint that reads an Object or lineage fails with the same
  message. REST mapping stays whatever an unhandled `RuntimeError` gives today
  (my call; a 4xx mapping is a follow-up if wanted).

# Driver as an extra

| Extra        | Adds                              |
|--------------|-----------------------------------|
| `clickhouse` | `clickhouse-connect` (new)        |
| `local`      | `chdb`, `aiosqlite`               |
| `all`        | `local`, `clickhouse`, `server`   |

- `aaiclick-client` alone: orchestration on PostgreSQL, no Objects.
- `aaiclick` (meta) and the published images install `all`: unchanged.
- `snowflake_id.py` imports the driver only when it fetches from a server;
  `clickhouse_client.py` raises an `ImportError` naming
  `aaiclick-client[clickhouse]`, as `chdb_client.py` does for chdb.
- The default task Dockerfile (`docker_scaffold.py`), the `sample_job` e2e
  Dockerfile and "Bring your own image" install `aaiclick-client[clickhouse]`,
  so container tasks keep Objects.
- `test` extra adds `clickhouse`; `uv.lock` is regenerated.

**Breaking**: a plain `pip install aaiclick-client` against a ClickHouse
server now needs `[clickhouse]`. Goes in the changelog.

# Container runner with chdb

Today an mp worker with chdb and `AAICLICK_RUNNER` refuses to start, and so
does the kubernetes worker on chdb. Both refusals go. Instead
`build_runner_env()` sends `AAICLICK_CH_URL=none` to the container when the
worker runs chdb:

- a container task that touches no Object runs;
- one that touches an Object fails with the message above;
- tasks without an image still run in the worker's child process, with chdb.

The gate in `run_job` stays: a job with an image is refused in local mode,
because a container cannot open the SQLite file.

# Approaches

| Approach                                   | Trade-off                                                        |
|--------------------------------------------|------------------------------------------------------------------|
| `AAICLICK_CH_URL=none` (picked)            | One variable; reuses `LazyChClient` and `build_runner_env`       |
| New `AAICLICK_NO_CLICKHOUSE=1`             | Can contradict the URL; second variable to pass into containers  |
| Detect Object use, start chdb on demand    | No clear error; a stray import silently opens chdb again         |

# V-model

| Layer        | Page                                         | Statement (tags)                                                                 |
|--------------|----------------------------------------------|----------------------------------------------------------------------------------|
| User         | `docs/user_guide/deployment.md`              | `deploy, modes, no clickhouse`: a job with no Object runs with `none`            |
| User         | same                                         | `deploy, modes, no clickhouse, object`: touching an Object raises, naming the variable |
| User         | same                                         | `deploy, modes, no clickhouse, migrate`: `migrate upgrade` runs with `none`      |
| User         | same                                         | `runner, mode, no chdb` reworded: a container task of a chdb worker runs without ClickHouse |
| Architecture | `docs/architecture/topology.md`              | `deploy, modes, no clickhouse, local`: `none` + SQLite is local mode             |
| Architecture | same                                         | `deploy, modes, no clickhouse, cleanup`: expired-job cleanup finishes with `none` |

Unit tests beside the modules: `has_clickhouse` / `is_local`, in-memory ids,
`build_runner_env` on chdb.

# Left to the builder

Exact wording of messages and docs; whether `none` is matched
case-insensitively (my call: exact, lowercase).
