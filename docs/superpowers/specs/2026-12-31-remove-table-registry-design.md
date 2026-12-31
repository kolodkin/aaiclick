Remove `table_registry`: `Object` and `ObjectScalar`
---

# Intent

An Object's metadata should live with the Object: in RAM while a task holds
it, in the task JSON when it moves between tasks. Whether it is a scalar is a
decision of the code that creates or opens it, not a stored fact. With that,
the SQL `table_registry` table has no job left and is dropped.

# Goals

- Two classes, `Object` (rows) and `ObjectScalar` (one row), replace
  `fieldtype`. `Schema` and `ColumnInfo` both lose it; `ColumnInfo` also loses
  `description`, which nothing reads.
- Task refs carry the schema; receiving a task input reads no metadata table.
- `open_object()` needs only ClickHouse.
- `table_registry`, its writer and its readers are gone. No Object metadata is
  stored anywhere outside ClickHouse's own schema and the task JSON.

It also fixes a bug: job expiry deletes the registry rows of the `p_*` objects
the job created, so `open_object()` then reports a global Object missing while
its table still exists.

# Non-Goals

- Backward compatibility: no fallback, backfill or deprecated alias. Jobs in
  flight across the upgrade are not supported.
- Changing `table_context_refs`, `table_pin_refs` or `table_run_refs`.
- Named located Objects (`docs/future.md`).

# What the Registry Holds

Compared on chdb: the saved schema against `system.columns`, for 12 kinds of
values and 19 column types. Names, order, types, nullability, array depth, low
cardinality and defaults all come back from ClickHouse. The rest:

| Metadata                                                | Read today           | New home                    |
|---------------------------------------------------------|----------------------|-----------------------------|
| Scalar or array                                         | yes                  | the code                    |
| Column `description`                                    | no                   | dropped                     |
| Owning job                                              | cleanup, listing     | context refs, table name    |
| Task and run IDs                                        | one test             | dropped                     |
| Creation time                                           | listing, purge       | dropped                     |
| `location`, `format`, `connection`, `storage`, `ch_settings` | yes             | task JSON                   |

# Approaches

| Approach                                  | Trade-off                                                        |
|-------------------------------------------|------------------------------------------------------------------|
| Keep `table_registry`                     | SQL joins stay simple; metadata stays in two stores and can drift |
| Move the schema JSON to a table `COMMENT` | One store, but still stores what the code already knows          |
| **Schema in RAM and task JSON** (chosen)  | Nothing stored; reopening by name returns rows unless told not to |

For the scalar marker, a `scalar: bool` on `Schema` was considered. The class
was picked: how a table is read is the user's choice, visible in the type, and
the schema stays a description of columns.

# `Object` and `ObjectScalar`

`ObjectScalar` subclasses `Object`. The user picks one when opening by name:

```python
await create_object_from_value(5, name="x", scope="job")

obj = await open_object("x")           # Object:       await obj.data() → [5]
obj = await open_object_scalar("x")    # ObjectScalar: await obj.data() → 5
```

| Columns       | `ObjectScalar` | `Object`     |
|---------------|----------------|--------------|
| only `value`  | `5`            | `[5]`        |
| anything else | `{"a": 1}`     | `{"a": [1]}` |

- **Dict or not** comes from the columns: an Object is a plain value or list
  when its only column besides `aai_id` is `value`. So `{"value": [1, 2]}`
  reads back as `[1, 2]`. `open_object_from_url` applies the same rule.
- **More than one row**: any use of an `ObjectScalar` raises `ValueError`
  naming the table: `data()`, `copy()`, export, and as an operand of an
  operator. One shared guard does it, before a result table is created. Today
  `data()` returns the first row, and an operator cross-joins: `[1, 2, 3] * x`
  over a two-row `x` of `5` gives six rows. The check is at use, not at open,
  so rows added after opening are caught too.
- **No rows**: a scalar reads as `None`, a scalar dict as `{}`, as today.
- **`orient="records"`** returns a list of rows either way.
- **`concat()` / `insert()`** on an `ObjectScalar` raise `ValueError`. Today a
  dict of single values is let through and then reads back only its first row.

Where the code knows the shape, it picks the class:

- `create_object_from_value()` returns an `ObjectScalar` for a single value and
  for a dict without column lists (`{"id": 1, "tags": ["a"]}` included).
- Aggregations and dict `count_if()` give an `ObjectScalar`. Element-wise
  operators do when every operand is one. `group_by()`, `join()` and
  `concat()` give an `Object`.
- `LazyOperator` stays one class. It knows its result class up front, for
  planning, and awaiting it returns that class.
- `View` stays one class and always reads rows, also over an `ObjectScalar`.
  `copy()` of an `ObjectScalar` is one; `copy()` of a View is an `Object`.

**Creating a name twice** still appends, as today: the table name is fixed and
create is `CREATE TABLE IF NOT EXISTS` plus an insert. What that means is up to
the user. A retried task that saves `5` as `x` leaves two rows, and reading
them as an `ObjectScalar` raises. `delete_persistent_object()` first avoids it.
The user guide says so.

`FIELDTYPE_*`, `Fieldtype`, `ColumnFieldtype` and `with_fieldtype()` are
removed, public exports included. `src/api/schema.ts` is regenerated.

# Task JSON

An `ObjectScalar` serializes as its own ref kind, `object_scalar`, so the
receiving task rebuilds the same class.

`ObjectRef` and `ViewRef` gain a required `object_schema: Schema`, the schema
of the underlying table. `ViewRef` keeps `view_schema`. The runner builds the
Object from it; `engine` and `order_by` are dropped as they are today, and
`location` survives so a located Object stays read-only.

# Opening by Name

`open_object()` and `open_object_scalar()` take the same arguments, read `system.columns`
and build each `ColumnInfo` from the type (`parse_ch_type`) and the default
expression, which `aai_id` needs. No columns means `ObjectNotFoundError`.

# Listing

`list_persistent_objects()`, `list_job_tables()`, `list_objects()` and
`get_object()` query `system.tables` in the current database, matching with
`startsWith(name, ...)`. Prefix filter, order, limit and total run in
ClickHouse. The job ID comes from the `j_<job_id>_` name; job names are fetched
from SQL for the listed page.

Without ClickHouse configured, listing returns no objects and still returns a
job's task values, which live in SQL.

# Removed: Creation Time and Purge

Objects no longer have a creation time. chdb reports every table's as the
epoch, so keeping it would mean storing it.

- `ObjectDetail` and the CLI and UI object pages lose it. `ObjectView` keeps
  `created_at` for a job's task values, which take it from their task; it is
  null for an Object.
- Purge by date goes from every surface: `delete_persistent_objects()`,
  `purge_objects()` and its request and result models, `POST /objects:purge`,
  the MCP tool, `data purge`, and their docs, tests and `req` statements.
- `delete_persistent_object(name)` and its REST, MCP and CLI forms stay.

# Cleanup

| Sweep               | Today                      | New                                                              |
|---------------------|----------------------------|------------------------------------------------------------------|
| Unreferenced `t_*`  | registry → job             | `table_context_refs.context_id` → `tasks` → `jobs`               |
| `FULL` preservation | registry → job             | same path; kept when any referring task belongs to a `FULL` job  |
| Expired job, `t_*`  | registry rows of the job   | context refs of the job's tasks, read before the tasks go        |
| Expired job, `j_*`  | registry rows of the job   | `system.tables` names starting with `j_<job_id>_`                |
| Tables with no job  | registry `job_id IS NULL`  | removed: a registry row always has a job                         |

- `p_*` is never touched by a sweep.
- An expired job keeps its SQL rows until every one of its tables is dropped.
- Without ClickHouse configured, the table steps are skipped.
- The orphaned `operation_log` prune stays.

**Accepted risk**: a `t_*` table whose context ref failed to write is no longer
found by job expiry. The registry row, a second best-effort write, covered it.

# Phases

Each phase leaves the tests green and is committed on its own.

1. `ObjectScalar` replaces `fieldtype`.
2. Refs carry `object_schema`; the runner stops calling `read_table_schema()`.
3. `open_object()` and listing move to ClickHouse; creation time and purge go.
4. Cleanup moves to context refs and name prefixes.
5. Drop the `TableRegistry` model, its lifecycle message and `read_table_schema()`;
   generate the migration with the `generate-migration` skill; update
   `docs/architecture/` and the user guide.

Tests follow the `vmodel` skill. New ones cover: reopening `5` as each
class, the more-than-one-row error in `data()` and in an operator, a named scalar created twice, a scalar crossing a task boundary, a
global Object opened after its job expired, and each cleanup row above.

# Left to the Builder

Helper names and module placement, the exact error text, and how the listing
query is split between `data/` and `internal_api/`.
