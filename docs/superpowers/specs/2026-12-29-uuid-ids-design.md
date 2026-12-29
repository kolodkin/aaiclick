UUIDv7 Ids
---

Replace Snowflake ids with UUIDv7 for every orchestration, auth and audit
record.

# Why

Orchestration is to run on SQL alone, with ClickHouse and Objects as an add-on
(`docs/future.md` — "Orchestration Without ClickHouse"). Today every job, task,
worker, run and user id is a Snowflake fetched from ClickHouse in distributed
mode. A 64-bit id minted without a coordinator needs a machine number that is
unique per process, which nothing here can hand out. A UUIDv7 needs none: it is
minted in the process, unique without coordination, and sorts by creation time.

# Goals

- No id of a SQL table is fetched from ClickHouse.
- Ids are `uuid.UUID` in Python, `uuid` in PostgreSQL, `UUID` in ClickHouse.
- Everything that sorts by id today keeps its order, including tasks created in
  one loop within a millisecond.

# Non-goals

- Object row ids (`aai_id`, default `generateSnowflakeID()`) and the temp-table
  names the Object layer mints (`t_<id>`, `tmp_<id>`) keep the Snowflake
  generator. Objects stay ClickHouse-only.
- Running with no ClickHouse configured: the remaining steps stay in
  `docs/future.md`.
- Upgrading existing databases. There is no backwards compatibility: PostgreSQL
  and local SQLite databases are recreated, and ClickHouse `operation_log` and
  job-scoped tables of earlier runs are not converted.

# Anti-goals

- A place that still treats an id as a number and fails silently. Each one
  listed under "Silent failures" gets its own test.

# Approaches

| Approach                      | Trade-off                                                                |
|-------------------------------|--------------------------------------------------------------------------|
| UUIDv7 as `uuid.UUID` (picked) | Standard type in every store; every `int` id annotation changes          |
| UUIDv7 as a 128-bit `int`     | Little code churn; 39-digit ids for users, and SQLite cannot hold them   |
| 64-bit random or time+random  | No type change; collisions in bursts, or loss of time order              |

Picked `uuid.UUID`: it is the standard shape, the type checker finds every site,
and joins cost the same as a 128-bit integer (measured in ClickHouse: 0.32 s
against 0.30 s for 5M × 5M rows).

# Design

## Generator

`aaiclick/uuid7.py` (a leaf module, no aaiclick imports): `new_id() -> uuid.UUID`.

- RFC 9562 layout: 48-bit Unix milliseconds, version 7, variant 2.
- Monotonic within a process: the 12 `rand_a` bits are a counter that restarts
  at a random value each millisecond; on overflow the timestamp is advanced.
  The 62 `rand_b` bits are random. One process-wide lock, like the in-memory
  Snowflake generator.
- Python 3.14 has `uuid.uuid7()`; the project supports 3.11, so this is ours.

`aaiclick/snowflake/` stays, used only by the Object layer.

## Storage

- SQL: every id and foreign-key column becomes SQLAlchemy `Uuid`: native `uuid`
  in PostgreSQL, `CHAR(32)` hex in SQLite. Both sort UUIDv7 in creation order.
- Not ids, unchanged: `users.totp_last_step`, `run_epoch`, `task_logs.id`.
- `table_context_refs.advisory_id` stays `BigInteger`: PostgreSQL advisory
  locks take a bigint. It is minted with `secrets.randbits(63)`.
- `table_run_refs.run_id` becomes `Uuid` (it is a string today, written in two
  spellings).
- `sandbox_files.job_ids` and ids inside `tasks.kwargs` / `tasks.result` /
  `result_ref` JSON are canonical dashed strings.
- ClickHouse `operation_log`: `task_id`, `job_id`, `run_id` become
  `Nullable(UUID)`; its own `id` column, which nothing reads, is dropped. The
  baseline file is edited in place.
- Alembic: the ten revisions are replaced by one generated baseline.

## Raw SQL

About forty `text()` statements bind or read ids.

- Binding: `sqlite3.register_adapter(uuid.UUID, lambda u: u.hex)` once, where
  the SQL engine is created. asyncpg binds `uuid.UUID` natively.
- Reading: the statements that read an id back and use it declare it with
  `.columns(<name>=Uuid)`, so both backends return `uuid.UUID`.
- `max(run_id)` becomes `ORDER BY run_id DESC LIMIT 1`.

## Sentinels and the handle-or-id rule

- `Task.job_id` / `Group.job_id` default `0` and the lock-only
  `context_id = -1` become the nil UUID, as named constants.
- Today a committed id is an `int` and a handle is a `str`. After the change a
  committed id is a `uuid.UUID` in Python and a canonical UUID string in JSON;
  a handle is any other string. A handle that parses as a UUID is refused when
  it is declared.
- `parse_snowflake_id` (text is an id or a name) becomes a UUID parse.

## Names

- Job-scoped ClickHouse tables: `j_<32 hex>_<name>`; the scope regex follows.
  Hex, not dashed: names reach SQL unquoted.
- Pod, container and Secret names: `aaiclick-task-<32 hex>-<run_epoch>`, at
  most 58 characters. Labels carry the dashed form and are parsed as UUIDs.
- Job cache directories: `<cache_root>/jobs/<32 hex>`.
- Task-value addresses: `<uuid>[.<name>]`.

## Wire, CLI and UI

- REST and MCP: `SnowflakeId` and `RefId` give way to `uuid.UUID`
  (`UUID | str` where a name is accepted). Ids were already JSON strings; path
  and query parameters change from numbers to UUID strings.
- JWT `sub` is the UUID string. Existing sessions are rejected and users log
  in again.
- CLI: id arguments parse with `uuid.UUID`; table renderers widen to 36.
- UI: the one numeric comparison (`BigInt(t.id)`) becomes a string comparison;
  `npm run gen-types` regenerates the schema; Playwright id patterns follow.

## Local database check

`aaiclick setup` compares column types as well as names, so a local database
with integer ids is reported stale and recreated with `--force`.

## Silent failures

Each of these would misbehave without an error, so each gets a test:

- `scope_of("j_<uuid>_x")` must be the job scope, not `temp`.
- The cache sweeper must consider UUID-named job directories.
- `table_run_refs` cleanup must match the rows a task wrote.
- A username that looks numeric must not be read as an id, and an id string
  must not be read as a name.
- A local database built before this change must be reported stale.
- Tasks created in one loop must come back in creation order.

# Left to the builder

- Whether asyncpg returns `uuid.UUID` for an undeclared raw read. If it does,
  `.columns()` is still kept so SQLite agrees.
- The order of the work. Suggested: generator, then models and raw SQL together
  (the suite cannot pass half-converted), then names, API and CLI, UI, docs.
- Test ids: a helper that turns a small integer into a fixed UUID keeps the
  existing tests readable.
