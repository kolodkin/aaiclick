ObjectContext
---

# Overview

The `ObjectContext` is the entry point for all data operations: it owns the
ClickHouse client, tracks Objects and manages table lifecycle.

```python
async with object_context():
    obj = await create_object_from_value([1, 2, 3])
    print(await obj.sum().data())  # [6]
# obj is now stale — using it raises RuntimeError
```

As a decorator it wraps a whole async function <!-- req: object, context, decorator: @object_context() opens a context for each call of an async function --> (the parentheses are required —
`object_context` is a factory):

```python
@object_context()
async def main():
    obj = await create_object_from_value([1, 2, 3])
    print(await obj.sum().data())  # [6]
```

# Deployment Modes

`AAICLICK_CH_URL` selects the ClickHouse backend — embedded chdb (`chdb://`) or a
ClickHouse server. Unset, there is none and Objects raise. Object operations work identically on
both. URLs and setup: [Deployment — Deployment Modes](deployment.md#deployment-modes).

# Object Lifecycle and Staleness

Objects become **stale** when the context exits. <!-- req: object, context, stale, exit -->
Results of operators and `concat()` do too. <!-- req: object, context, stale, results -->

!!! warning "Create and consume Objects within the same `object_context()` block"
    Reading a stale Object raises `RuntimeError`. <!-- req: object, context, stale, read -->
    An operator, <!-- req: object, context, stale, operator: an operator on a stale Object raises RuntimeError --> an aggregation, <!-- req: object, context, stale, aggregation: an aggregation of a stale Object raises RuntimeError -->
    `copy()`, `concat()` and `insert()` <!-- req: object, context, stale, table methods: copy(), concat() and insert() on a stale Object raise RuntimeError --> raise too. Persistent objects
    survive — see [Persistent Objects](persistent_objects.md).

# Scopes: temp, temp_named, job, global

Every Object belongs to one of four scopes, identified by the table-name prefix:

| Scope        | Prefix                  | Lifetime                                          | Created by                                                  |
|--------------|-------------------------|---------------------------------------------------|-------------------------------------------------------------|
| `temp`       | `t_<id>`                | Dropped at `object_context()` / `task_scope` exit | Unnamed objects <!-- req: object, scope, table name, temp: a temp table is named t_ID --> |
| `temp_named` | `t_<name>_<id>`         | Dropped at `object_context()` / `task_scope` exit | `create_object_from_value(..., name="x")` (default) <!-- req: object, scope, table name, temp named: a temp_named table is named t_NAME_ID --> |
| `job`        | `j_<job_id>_<name>`     | Dropped when the owning job's TTL expires         | `create_object_from_value(..., name="x", scope="job")` <!-- req: object, scope, table name, job: a job table is named j_JOBID_NAME --> |
| `global`     | `p_<name>`              | Forever; only `delete_persistent_object()` drops  | `create_object_from_value(..., name="x", scope="global")` <!-- req: object, scope, table name, global: a global table is named p_NAME --> |

With `name` and no `scope=`, the scope is `"temp_named"` everywhere: the table
dies with the context, but `name` shows in `system.tables` for debugging. <!-- req: object, scope, default: an Object with a name and no scope is temp_named -->
Two callers passing `name="staging"` get two distinct tables: each name ends
in its own number. <!-- req: object, scope, same name: two temp_named Objects of one name get two tables -->

Persistent scopes (`"job"`, `"global"`) require an active `orch_context()`:
orchestration owns their lifetime. Without one, creating the Object raises `RuntimeError`. <!-- req: object, scope, needs orchestration: a job or global Object outside orch_context() raises RuntimeError -->

```python
# Bare object_context — name= produces a temp_named table.
async with object_context():
    staging = await create_object_from_value([1, 2, 3], name="staging")
    assert staging.table.startswith("t_staging_")
    assert staging.scope == "temp_named"
    assert staging.persistent is False

# Inside an orch task_scope — same default (temp_named).
async with task_scope(task_id=1, job_id=42, run_id=100):
    interim = await create_object_from_value([1, 2, 3], name="stage1")
    assert interim.scope == "temp_named"

    pinned = await create_object_from_value([1, 2, 3], name="stage1", scope="job")
    assert pinned.table == "j_019b6a3e7c1f7abc8def000000000001_stage1"

    shared = await create_object_from_value(
        [9, 9, 9],
        name="cross_job_catalog",
        scope="global",
    )
    assert shared.table == "p_cross_job_catalog"
```

- `p_*` tables are **exempt** from job-TTL cleanup, even for expired jobs. <!-- req: object, scope, kept, global -->
- `j_<id>_*` tables drop when the job expires ([`AAICLICK_JOB_TTL_DAYS`](environment.md#jobs-and-tasks)). <!-- req: object, scope, kept, job expiry -->
- Neither is dropped when no Object refers to it any more. <!-- req: object, scope, kept, refcount -->

# Table Schema and Structure

An Object's table holds only the user-declared columns — no implicit ordering
column. <!-- req: object, order, no hidden column --> Row order is opt-in: pass `data(order_by=...)` or wrap in
`View(order_by=...)`.

## Schema Patterns

| Data Type                    | Columns                | Rows     |
|------------------------------|------------------------|----------|
| Scalar                       | `value {type}`         | 1 <!-- req: object, create, scalar: a scalar becomes a value column with 1 row --> |
| Array/List                   | `value {type}`         | N <!-- req: object, create, list: a list becomes a value column with a row per element --> |
| Dict of Scalars              | `col1`, `col2`, ...    | 1 <!-- req: object, create, dict of scalars: a dict of scalars becomes 1 row with a column per key --> |
| Dict of Arrays (all lists)   | `col1`, `col2`, ...    | N <!-- req: object, create, dict of lists: a dict of lists becomes a row per element with a column per key --> |
| Dict Mixing Scalars + Lists  | `col1`, `col2`, ...    | 1        |

A dict routes to parallel arrays (one row per element) only when **all** values
are lists; a mixed dict is a single record whose lists become `Array(T)`
columns (`{"id": 1, "tags": ["a"]}` → `id` Int64, `tags` Array(String)). <!-- req: object, create, mixed dict: a dict mixing scalars and lists is one row, its lists Array columns -->

A column name with a space, or an SQL keyword, works in ingest, reads,
operators and joins. <!-- req: object, create, quoted names --> `copy()` and `group_by()` do not quote the
names they write, so such a name fails there.

# Supported Data Types

`create_object_from_value()` maps `int` → `Int64`, `float` → `Float64`, `bool` →
`Bool`, `str` → `String`, `datetime` → `DateTime64(3, 'UTC')`. <!-- req: object, create, inferred types: the Python type picks the ClickHouse column type -->

DateTime64 values return as timezone-aware `datetime(tzinfo=utc)`. <!-- req: object, create, datetime -->
For explicit schemas use `ColumnInfo("DateTime64(3, 'UTC')")`. <!-- req: object, create, datetime, schema: an explicit DateTime64 column reads back as UTC datetimes -->

# Field Specifications

`fields=` on `create_object_from_value()` maps column names to `FieldSpec`s,
overriding inferred properties without a full `Schema`. <!-- req: object, create, field spec --> It works
with every input shape: scalars, lists, dicts and records. <!-- req: object, create, field spec, shapes -->

```python
from aaiclick import create_object_from_value, FieldSpec

# Make 'category' low-cardinality and 'score' nullable
obj = await create_object_from_value(
    {"category": ["a", "b", "a"], "score": [95.5, 88.0, 72.0]},
    fields={
        "category": FieldSpec(low_cardinality=True),
        "score": FieldSpec(nullable=True),
    },
)
obj.schema.columns["category"].ch_type()  # "LowCardinality(String)"
obj.schema.columns["score"].ch_type()     # "Nullable(Float64)"

# Override inferred type
obj = await create_object_from_value(
    {"price": [1, 2, 3]},
    fields={"price": FieldSpec(type="Float32")},
)

# Works with all input shapes: scalars, lists, dicts, records
obj = await create_object_from_value(
    [10, 20, 30],
    fields={"value": FieldSpec(nullable=True)},
)

# nullable=True also admits missing / None leaf values in records
obj = await create_object_from_value(
    [{"a": 1, "score": 0.5}, {"a": 2}],
    fields={"score": FieldSpec(nullable=True)},
)
await obj.data()  # {"a": [1, 2], "score": [0.5, None]}
```

| Attribute         | Default | Description                                                    |
|-------------------|---------|----------------------------------------------------------------|
| `nullable`        | `False` | Wrap column type in `Nullable()` <!-- req: object, create, field spec, nullable: FieldSpec(nullable=True) makes a Nullable column --> |
| `low_cardinality` | `False` | Wrap column type in `LowCardinality()` <!-- req: object, create, field spec, low cardinality: FieldSpec(low_cardinality=True) makes a LowCardinality column --> |
| `type`            | `None`  | Override the inferred base type (`'Float32'` vs. `'Float64'`) <!-- req: object, create, field spec, type: FieldSpec(type=...) overrides the inferred type --> |

- Several columns can have a `FieldSpec`, each its own. <!-- req: object, create, field spec, several -->
- In records, a nullable column takes missing and `None` values. <!-- req: object, create, field spec, none -->
- An unknown column name in `fields` raises `ValueError`. <!-- req: object, create, field spec, unknown column -->

# Table Lifecycle Tracking

A temporary table is dropped once no live Object refers to it. <!-- req: object, cleanup, no references -->
On context exit every live Object is marked stale and released: locally the
table drops at once, <!-- req: object, cleanup, context exit: locally every live temporary table is dropped on context exit --> in distributed mode the background worker cleans it up.

# Preservation Modes

Which tables survive a job is set per job: [Running Jobs — Preservation modes](orchestration/running_jobs.md#preservation-modes).
