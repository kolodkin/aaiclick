Viewer: Object and Dashboard Modes
---

Two prompt-driven SPA modes (`@data`, `@dashboard`) and the
`internal_api` verbs behind them, exposed through REST, MCP and CLI like every
other command. The rendering kernel comes from QueryView; everything else is
aaiclick's own. UX per mode: [UI](ui.md).

# QueryView Coupling

The only shared code is QueryView's frontend kernel, `frontend/src/core`
(React 19, Tailwind 4, `js-yaml`): result rows, complex-type cells, field
pickers, and the dashboard sandbox with its params and widgets. No Python
dependency, no runtime coupling — once aaiclick owns catalog, storage, auth
and MCP, the kernel is all that is left to reuse.

## What is copied

`src/queryview-core/` is a verbatim copy of `frontend/src/core` at the commit
recorded in its `README.md`, imported as `@qv/core` (tsconfig `paths` + Vite
and vitest `resolve.alias`). Its stylesheet, `kernel.css`, brings Tailwind
and the `glass-*` rules; `src/styles/globals.css` imports it and sets the
`--qv-*` theme variables to aaiclick's lemon accent. The folder is never
edited here: a change goes to QueryView first (its lint rules keep the kernel
free of routing, fetching, app state and imports from outside it), then the
copy is refreshed and `npm run check` / `npm test` re-run.

## The contract the kernel expects

| Input             | Shape                                                                                                                                    | aaiclick source                                           |
|-------------------|------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------|
| result rows       | `{meta: [{name, type}], data: [[…]]}` — ClickHouse `JSONCompact`, 64-bit integers / decimals / denormals quoted, named tuples as objects | `POST /viewer/query` returns ClickHouse's output verbatim |
| column types      | `meta[].type`, ClickHouse type strings                                                                                                   | same response                                             |
| presentation      | `order_by: [{name, dir}]`, `fields: [col]`                                                                                               | the object view's pickers; `order_by` goes to the server <!-- req: viewer, dashboard, order and fields: the object view sends its chosen order and shows the columns of the object --> |
| dashboard results | `{query: {column: values}}` for `window.queries`                                                                                         | `run_queries`                                             |
| dashboard params  | `[{name, kind, options, default}]`; `{name}` placeholders substitute into a string per panel                                             | `viewer_dashboards.params`, each panel's `where`          |

These are QueryView's `/api/db/query`, dashboard and `/api/runqueries`
shapes; keeping them identical is what lets the copy stay verbatim. The one
adapter, `src/lib/viewer.ts`, converts aaiclick's wire order-by pair
(`[name, dir]`) and object schema to the kernel's types.

# Scope Model

**Implementation**: `aaiclick/viewer/scope.py`

Objects are shown under a scope key — a string, so it fits the prompt, the
URL, dashboards and CLI flags:

| Scope            | Tables listed                                    |
|------------------|--------------------------------------------------|
| `all`            | `persistent` plus every job's `j_*` tables       |
| `persistent`     | `p_*` tables                                     |
| `job:<id\|name>` | `j_<job_id>_*` tables of the resolved job <!-- req: viewer, query, scope: a listing can be limited to persistent objects or to one job --> |

A job scope resolves like `get_job`: an id names one run, a name the latest
run with that name. Dashboards store the key as given, so
`job:nightly_etl` follows each new run while `job:123` stays pinned. Temp and
oplog tables never appear. The tables come from ClickHouse's `system.tables`;
without ClickHouse a listing has no objects and still shows task values. <!-- req: viewer, query, no clickhouse: without ClickHouse a listing has no objects and keeps the task values --> `all` is a listing scope only
(`GET /objects?scope=all`); each item carries its own `job_id` / `job_name`.
The SPA does not use it.

Every surface identifies an object as `(scope, name)`, which maps to
`p_<name>` or `j_<job_id>_<name>`.

## Queries name an object, not a table

A query request carries a scope, an object name and constraints — never SQL
with a `FROM`. `query_object` opens the object and builds the SELECT with the
Object API, so the table name is produced inside `aaiclick/data` like for
every other consumer; the SPA, MCP and CLI never see one.

The `where` expression is the one free-text input. Its guard
(`aaiclick/data/sql_utils.py`, shared with the lineage sandbox) rejects
comments, unbalanced parentheses, statement separators, DDL/DML keywords and
`SELECT` / `FROM` / `JOIN` / `UNION` / `WITH`, so it cannot leave its
`WHERE (...)`. The built SELECT then passes the lineage sandbox's scope check
against the object's own table (catching `x IN other_table` and table
functions) and runs with `readonly=2`. Columns come from the object's
schema, so there is no `DESCRIBE` step. Free-form SQL across
objects: [future plans](../future.md).

## Task Values

**Implementation**: `aaiclick/internal_api/task_values.py`

A job's Python inputs and results are JSON in `tasks.kwargs` /
`tasks.result` ([Task Interface](orchestration/task_interface.md)), never tables. A job listing with
`kind="all"` adds one row per top-level kwarg and per non-null result of
every task; nothing is stored for it. <!-- req: viewer, query, task values: a job listing can show the inputs and results of its tasks --> The default `kind="object"` is the
plain object listing; `"value"` / `"ref"` list only those task rows.

| Kind     | Row is                                    | `preview`                       |
|----------|-------------------------------------------|---------------------------------|
| `object` | a persistent table                        | —                               |
| `value`  | an untagged value, `native` or `pydantic` | its JSON, cut at 120 characters |
| `ref`    | any other `_aaiclick_type`                | what it points at               |

Only the top-level value decides the kind, so a list or dict holding refs is
a `value` shown as stored.

A `ref` row carries a `ref_type`, and a `target` when there is something to
open:

| `_aaiclick_type` | `ref_type` | `preview`                                                              | `target`                                |
|------------------|------------|------------------------------------------------------------------------|-----------------------------------------|
| `object`         | `object`   | the object's name                                                      | that object, if this job's              |
| `object_scalar`  | `object`   | the object's name                                                      | that object, if this job's              |
| `view`           | `view`     | its source object's name                                               | that object, if this job's              |
| `upstream`       | `task`     | `<task_name>.result`                                                   | that task's result row, once it has one |
| `group_results`  | `group`    | `group <id> results`, plus `(<n> tasks)` when direct members are found | —                                       |
| `callable`       | `function` | the entrypoint                                                         | —                                       |
| anything else    | the type   | the type                                                               | —                                       |

Order: the job's own kwargs, the job's result, the other tasks' results,
the other tasks' kwargs, then the objects. The job's own are its entry
task's — the task named after the job — and carry `owner="job"`; other task
rows carry `owner="task"`. `total` and `limit` span everything; a cut page
drops task rows before objects.

A task row is addressed by task id, since task names repeat within a job:
`<task_id>.<kwarg>` for an input, `<task_id>` for a result. Its `label` is
`<task_name>.<kwarg>` / `<task_name>.result`. An id has dashes, which no object
name can, so an address never collides with one.

`query_object` accepts an address in `object` under a job scope and runs no
SQL: it returns the stored JSON as text in one `value` cell, <!-- req: viewer, query, task value: a task value is read as JSON text, only within its own job --> in the kernel's
`{meta, data}` shape — text, so a value reaches the page exactly as stored. `native` is unwrapped; `pydantic` and refs come back as
stored. `where`, `fields` and `order_by` are rejected, <!-- req: viewer, query, task value, no filter: a task value takes no filter, columns or order --> and a value over
1 MiB is replaced by `{"truncated": true, "bytes": <n>}`. <!-- req: viewer, query, task value, too big: a value over 1 MiB is replaced by its size -->

# Backend

The viewer builds on three additions to `aaiclick/data` and
`aaiclick/internal_api`:

- Object listing and lookup filtered by job, and opening a job's object from
  outside a task.
- `Object.select_sql()`: the SELECT an object reads itself with; `View` and
  `LazyOperator` inherit it.
- A raw-bytes query on the ClickHouse client returning ClickHouse's own
  output for a named format. `JSONCompact` with the `output_format_json_*`
  quoting QueryView's driver sends means the kernel renders `{meta, data}`
  unchanged and aaiclick formats no values; <!-- req: viewer, query, json: a query answers with ClickHouse's own JSON, column types included --> CSV uses `CSVWithNames`. <!-- req: viewer, query, csv: a query can answer with CSV that has a header row -->

## Internal API

**Implementation**: `aaiclick/internal_api/viewer.py`

Every function runs under `orch_context()`. Models:
`aaiclick/viewer/view_models.py`.

| Function                                    | Returns                                | Notes                                                                                                                 |
|---------------------------------------------|----------------------------------------|-----------------------------------------------------------------------------------------------------------------------|
| `query_object(ObjectQueryRequest)`          | `ObjectQueryResult`                    | `limit ≤ 1000`, `max_execution_time` 30 s; `fmt="json"` fills `meta` + `data`, `"csv"` fills `text` (MCP, CLI)        |
| `query_object_bytes(ObjectQueryRequest)`    | `bytes`                                | the page as ClickHouse sent it — what REST returns verbatim (`application/json` / `text/csv`), no decode or re-encode |
| `export_object_bytes(ObjectExportRequest)`  | `bytes`                                | every row in any format, for `data export`: [Object Export](#object-export)                                                |
| `list_dashboards()` / `get_dashboard(name)` | `Page[DashboardSummary]` / `Dashboard` |                                                                                                                       |
| `save_dashboard(DashboardIn)`               | `Dashboard`                            | upsert on `name`; `queries` is `dict[panel, ObjectQuery]`, `params` the selector specs                                |
| `delete_dashboard(name)`                    | `Deleted`                              |                                                                                                                       |
| `run_queries(RunQueriesRequest)`            | `DashboardResults`                     | runs the panels concurrently under one scope; column-oriented, the `window.queries` contract <!-- req: viewer, dashboard, results: the page gets each panel's result by column --> |
| `run_dashboard(name)`                       | `DashboardResults`                     | `run_queries` over the dashboard's panels as stored — no param substitution                                           |

`ObjectQuery` (object, fields, where, order_by) is a dashboard panel; a
request adds `scope`, paging and `fmt`.

## Dashboard params

A dashboard's `params` are QueryView's selector specs (`name`, `kind`,
`options`, `default: none`), interpreted by the kernel in the browser. A
`{name}` placeholder in a panel's `where` takes the chosen value: a quoted
literal (backslashes escaped, as ClickHouse reads them), or a backtick-quoted
identifier for `kind: identifier`. The SPA substitutes, then sends the panels
to `run_queries`, so the result passes the same `where` guard as any query; a
panel whose selector is unchosen is held back. `save_dashboard` rejects
`options_sql` ([future plans](../future.md)).

## Storage

**Implementation**: `aaiclick/viewer/models.py`

`viewer_dashboards`, unique on `name`, migrated through the Alembic chain.
`queries` and `params` are JSON text; the server validates each panel's
`where` with the rules above. <!-- req: viewer, dashboard, checked: a dashboard without panels, or with a wrong one, is not saved -->

## Surfaces

- **REST** (`/viewer` prefix, the objects router's dependencies):
  `POST /query` (raw ClickHouse text, no parse / re-serialise on the server),
  `GET|PUT|DELETE /dashboards[/{name}]`, `POST /dashboards/{name}:run`,
  `POST /runqueries`. <!-- req: viewer, dashboard, rest: objects can be queried and dashboards saved and run over REST --> Any user may read and run; members and
  admins save; nothing here drops data.
- **MCP**: one tool per verb, each opening `orch_context()`. <!-- req: viewer, dashboard, mcp: an agent can query an object with a tool --> The
  lineage-scoped `lineage_query` stays as is.
- **CLI**: `data query <object> [--scope job:<ref>] [--where EXPR] [--fields
  a,b] [--order-by col:desc]`, `data export <object> [--format F] [-o PATH]`
  ([Object Export](#object-export)), `view dashboards list|get|save|delete|run`.

# Frontend

The object view (`@data`, a job's Data tab) and `@dashboard` are described in `ui.md`.

Local mode (`python -m aaiclick local start`) runs the API and workers in one
process, so the viewer's ClickHouse access nests into the runtime context and
the chdb lock is not an issue; distributed mode runs it inside the API server
over clickhouse-connect. Nothing in the viewer is per-process.

# Object Export

How `data export` reads an object and writes its bytes. Interface and flags:
[user guide](../user_guide/cli.md#export-an-object).

**Implementation**: `aaiclick/internal_api/viewer.py` (the read),
`aaiclick/__main__.py` (format choice and the write)

## Read

`export_object_bytes(ObjectExportRequest)` builds the same guarded `SELECT` as
a viewer query ([Queries name an object, not a table](#queries-name-an-object-not-a-table)):
the object is resolved from `(scope, object)`, <!-- req: viewer, export, job name: an export by job name reads the latest run --> `where` passes the filter guard
and the parse-tree scope check, and the statement runs with the read-only
settings. It differs in three ways:

- no `LIMIT` or `OFFSET`, so every row comes back;
- `format` is any ClickHouse format name, checked to be a bare identifier
  before it reaches the SQL;
- `max_execution_time` is `EXPORT_MAX_EXECUTION_TIME` (240 s), not a page's 30 s.

The bytes are ClickHouse's own output (`query_bytes`), so chdb and a
ClickHouse server behave the same.

A [task-value](#task-values) address runs no SQL: the stored JSON
text is returned, whatever the format.

## Raw mode

`format="raw"` is aaiclick's, not ClickHouse's. The projected columns must be
exactly one of type `String`, checked against the object's schema before any
read. One `RawBLOB` query then carries the row count ahead of the cell:

```sql
SELECT concat(toString(count()), '\n', any(col)) FROM (<select> LIMIT 2)
```

The reply is split at the first newline: a count other than `1` is an
`Invalid` error, the rest is the cell, byte for byte. One query, so the check
and the bytes cannot disagree; `LIMIT 2` bounds the scan of a wrong-shaped
object.

## Write

The CLI picks the format (`--format`, else the `-o` extension through
`format_for_extension`, else raw) and writes the bytes it gets back:

- stdout, or `-o -`: `sys.stdout.buffer`, which is what works under
  `kubectl exec`;
- a regular or missing file: a temporary file beside the target, then
  `os.replace`, so a failed export leaves an existing file untouched; <!-- req: viewer, export, target, failed: a failed export leaves the existing file as it was -->
- a device or pipe: written in place, never replaced.

## Why

**The format follows the command, not the data.** Picking it from the
object's shape would write a different file the day a report gains a row or a
column, with no error, and a table has no one right format to fall back to. So
raw mode fails instead of guessing.

**240 s, not longer.** clickhouse-connect's read timeout is 300 s; a limit
under it means the server's own error arrives before the client gives up.

**The result is held in memory.** `query_bytes` returns one `bytes` value on
both backends. Streaming, and with it REST and UI export, is in
[future plans](../future.md).

**CLI only.** Raw bytes do not fit an MCP tool result, and a REST download
has to stream.
