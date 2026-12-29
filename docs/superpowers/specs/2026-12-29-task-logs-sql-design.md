Task Logs in SQL
---

Move captured task output from ClickHouse `task_logs` to the SQL database.

# Why

Orchestration and Objects become two layers: orchestration (SQL only) is the
base, and ClickHouse with the Object interface is added on top by those who
want it. Task logs are the one orchestration feature that still needs
ClickHouse, so they move first. Objects do not change.

# Goals

- Task output is written to and read from the SQL database: PostgreSQL, or
  SQLite in local mode.
- The log panel, REST and MCP `get_task_logs` return what they return today.
- `aaiclick/orchestration/logging.py` imports nothing from `aaiclick.data` or
  `aaiclick.oplog`.

# Non-goals

- `operation_log` stays in ClickHouse: it records Object operations only, so it
  belongs to the Object layer.
- Running orchestration with no ClickHouse configured. Tracked in
  `docs/future.md` — "Orchestration Without ClickHouse".
- Copying existing ClickHouse log rows. Logs of earlier runs stop showing.
- Caps on log volume.

# Approaches

| Approach                         | Trade-off                                                    |
|----------------------------------|--------------------------------------------------------------|
| SQL only (picked)                | One store, one code path; chatty tasks grow PostgreSQL       |
| Pluggable sink, ClickHouse or SQL | Keeps ClickHouse for logs where present; two paths to test   |
| Log files in a bucket            | Cheapest at volume; live tail and local mode get harder      |

Picked SQL only: the layering needs orchestration to stand without ClickHouse,
and a single path is the smallest change that gets there.

# Design

## Storage

A `task_logs` SQLModel table in `aaiclick/orchestration/models.py`:

| Column       | Type       | Notes                                   |
|--------------|------------|-----------------------------------------|
| `id`         | BigInteger | primary key, snowflake id, time-ordered |
| `run_id`     | BigInteger | indexed with `id`, for the tail read    |
| `task_id`    | BigInteger |                                         |
| `job_id`     | BigInteger | indexed, for job cleanup                |
| `stream`     | String     | `"stdout"` or `"stderr"`                |
| `line`       | Text       |                                         |
| `created_at` | DateTime   | naive UTC, like other tables            |

No `seq` column: lines are ordered by `id`. A worker that adopts a running Pod
starts a new follower, whose counter would restart at zero and collide with the
rows already stored.

No foreign keys: a log write is best-effort and must not fail on a row that a
concurrent cleanup removed. The Alembic revision comes from the
`generate-migration` skill; local SQLite gets the table from `create_all`.

## Code

- `flush_task_logs`, `read_task_logs` and `last_task_log_time` use
  `get_sql_session()`. A failed write is still logged and swallowed.
- `_SinkFlusher` loses its per-backend client choice and its `seq` offset; each
  flush opens its own session.
- `_ensure_task_logs_table` goes away: the SQL schema exists before any task
  runs.
- Job cleanup deletes `task_logs` rows by `job_id` in the transaction that
  deletes the job's other rows; the ClickHouse mutation covers `operation_log`
  only.
- A second oplog migration drops the ClickHouse `task_logs` table. Destructive:
  earlier logs are gone.

## Setting

`AAICLICK_TASK_LOGS` keeps `both` and `console`; `clickhouse` is renamed `db`.
The old value is an error, like any unknown value.

# Left to the builder

- Whether the chdb-with-runner ban in the mp worker can be lifted once the
  parent no longer writes logs through ClickHouse. Lift it only if the tests
  show it holds.
