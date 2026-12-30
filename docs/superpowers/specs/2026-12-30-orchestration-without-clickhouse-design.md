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

ClickHouse is off unless `AAICLICK_CH_URL` is set. There is no default URL and
no `none` value: the variable being absent is the switch.

| `AAICLICK_CH_URL`          | Backend                                   |
|----------------------------|-------------------------------------------|
| unset or empty             | none: orchestration on SQL only           |
| `chdb://`                  | chdb under `{AAICLICK_LOCAL_ROOT}/chdb_data` (my call: a short form for the old default) |
| `chdb:///path`             | chdb at that path                         |
| `clickhouse://…`           | ClickHouse server                         |

| Helper (`aaiclick/backend.py`) | unset     | `chdb://…` | `clickhouse://…` |
|--------------------------------|-----------|------------|------------------|
| `has_clickhouse()` (new)       | False     | True       | True             |
| `is_chdb()`                    | False     | True       | False            |
| `is_local()`                   | if SQLite | if SQLite  | False            |

`get_ch_url()` returns `None` when unset. `is_local()` becomes "SQLite and no
ClickHouse server", so the default install is local mode without ClickHouse:
`local start`, one process, no auth, no chdb file.

**Breaking**: a local install that relied on the default chdb must now set
`AAICLICK_CH_URL=chdb://`. Goes in the changelog, the README and the tutorial.

# Behavior with ClickHouse off

With a URL set, nothing changes: the stack connects and a bad URL fails as it
does today. With none set:

- **Objects raise.** `create_ch_client()` raises `RuntimeError`: "ClickHouse
  is not set up: set AAICLICK_CH_URL to chdb:// or a ClickHouse server to use
  Objects." `orch_context` keeps its `LazyChClient`, so the error appears on
  the first ClickHouse call and SQL-only code never sees it.
  `object_context()` raises at entry.
- **Other entry points raise the same error**: lineage and oplog queries,
  viewer queries, `get_chdb_data_path()`, `internal_db()`.
- **Ids.** `SnowflakeGenerator` mints in memory, as with chdb, so the error a
  user sees is the one above, not a failed connect.
- **Task start.** `task_scope` skips `init_oplog_tables`.
- **Setup and migrate.** `setup` reports the ClickHouse step as skipped ("not
  set up") and creates no chdb directory; `migrate upgrade` runs Alembic
  only; `current` / `history` list no ClickHouse versions.
- **Background worker.** No startup probe; the `operation_log` deletes of
  expired-job and orphan cleanup are skipped. Table drops need no change:
  with no Objects `table_registry` is empty.
- **Server.** An endpoint that reads an Object or lineage fails with the same
  message. REST mapping stays whatever an unhandled `RuntimeError` gives today
  (my call; a 4xx mapping is a follow-up if wanted).

# What sets the URL from now on

- **Tests**: the root `conftest.py` sets `AAICLICK_CH_URL=chdb://` when the
  variable is unset, so the suite keeps its chdb default; `test-dist` already
  sets a server URL.
- **Examples, example projects, tutorial, `npm run e2e`**: set
  `AAICLICK_CH_URL=chdb://` where they use Objects.
- **Compose and the Helm chart**: already set it.

# Install

Neither ClickHouse backend is installed by default. The user asks for one:

| Install                         | Gets                                              |
|---------------------------------|---------------------------------------------------|
| `pip install aaiclick`          | orchestration, SQLite + PostgreSQL, REST + MCP server, UI |
| `pip install aaiclick[chdb]`    | plus embedded chdb                                |
| `pip install aaiclick[clickhouse]` | plus the ClickHouse server driver (`clickhouse-connect`) |

`uv add` takes the same names. Both extras can be combined.

Packaging behind it:

- **`aaiclick-client`** (the code): `clickhouse-connect` leaves the base
  dependencies; `aiosqlite` joins them, since SQLite is the default database.
  Extras: `chdb`, `clickhouse`, `server`, and `all` (the three together).
  The `local` extra is removed; `chdb` replaces it.
- **`aaiclick`** (meta): depends on `aaiclick-client[server]` and gains
  `chdb` and `clickhouse` extras that forward to the client's.
  `meta/build.sh` pins all three.
- **Published images** keep `aaiclick-client[all]`: compose and the chart run
  a ClickHouse server.
- **Task images**: the default Dockerfile (`docker_scaffold.py`), the
  `sample_job` e2e Dockerfile and "Bring your own image" install
  `aaiclick-client[clickhouse]`, so container tasks keep Objects.
- **Missing backend**: `clickhouse_client.py` and `chdb_client.py` raise an
  `ImportError` naming the extra (`pip install aaiclick[clickhouse]` /
  `aaiclick[chdb]`). `snowflake_id.py` imports the driver only when it
  fetches from a server.
- `test` extra adds `chdb` and `clickhouse`; example projects move from
  `[local]` to `[chdb]`; `uv.lock` is regenerated.

**User guide**: the README and the Object pages say Objects need one of the
two extras plus `AAICLICK_CH_URL`; the orchestration pages need neither.

**Breaking**: `pip install aaiclick` no longer brings chdb or the server
driver, and `aaiclick-client[local]` is gone. Goes in the changelog.

# Container runner with chdb

Today an mp worker with chdb and `AAICLICK_RUNNER` refuses to start, and so
does the kubernetes worker on chdb. Both refusals go. Instead
`build_runner_env()` leaves `AAICLICK_CH_URL` out of the container's
environment when the worker runs chdb:

- a container task that touches no Object runs;
- one that touches an Object fails with the message above;
- tasks without an image still run in the worker's child process, with chdb.

The gate in `run_job` stays: a job with an image is refused in local mode,
because a container cannot open the SQLite file.

# Approaches

| Approach                                   | Trade-off                                                        |
|--------------------------------------------|------------------------------------------------------------------|
| Off unless `AAICLICK_CH_URL` is set (picked) | One variable, SQL-only by default; local chdb users set a URL  |
| chdb default, `AAICLICK_CH_URL=none` to opt out | Nothing breaks, but the default install still starts chdb   |
| New `AAICLICK_NO_CLICKHOUSE=1`             | Can contradict the URL; second variable to pass into containers  |

# V-model

| Layer        | Page                                         | Statement (tags)                                                                 |
|--------------|----------------------------------------------|----------------------------------------------------------------------------------|
| User         | `docs/user_guide/deployment.md`              | `deploy, modes, no clickhouse`: a job with no Object runs with no `AAICLICK_CH_URL`            |
| User         | same                                         | `deploy, modes, no clickhouse, object`: touching an Object raises, naming the variable |
| User         | same                                         | `deploy, modes, no clickhouse, migrate`: `migrate upgrade` runs with no `AAICLICK_CH_URL`      |
| User         | same                                         | `runner, mode, no chdb` reworded: a container task of a chdb worker runs without ClickHouse |
| Architecture | `docs/architecture/topology.md`              | `deploy, modes, no clickhouse, local`: no URL + SQLite is local mode             |
| Architecture | same                                         | `deploy, modes, no clickhouse, cleanup`: expired-job cleanup finishes with no URL |

Unit tests beside the modules: `has_clickhouse` / `is_local`, in-memory ids,
`build_runner_env` on chdb.

# Left to the builder

Exact wording of messages and docs.
