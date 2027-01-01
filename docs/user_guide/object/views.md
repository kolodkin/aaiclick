Views and copy()
---

# Views

Read-only filtered projection of an Object — same table, no data copy. See `examples/view_examples.py`.

- `obj.view(where=..., limit=..., offset=..., order_by=...)` returns only the rows it asks for, in its order. <!-- req: object, view, constraints -->
- `insert()` into a View raises `RuntimeError`. <!-- req: object, view, no insert -->

## Top N per Group: `limit=(n, expr)`

`limit` also takes `(n, expr)` or `LimitBy(n, expr)`: keep the first `n` rows for each distinct value of `expr`, in `order_by` order — ClickHouse's `LIMIT n BY expr`, one pass over the table. <!-- req: object, view, limit by: limit=(n, expr) keeps the first n rows of each group -->

- The first rows in `order_by` order are the ones kept. <!-- req: object, view, limit by, order -->
- A row `limit` or `offset`, on the same view, a chained one or `data()`, applies to the per-group result. <!-- req: object, view, limit by, row limit -->
- `copy()`, `concat()` and a chained view keep the cut. <!-- req: object, view, limit by, kept -->
- A `limit` that is neither an int nor an `(n, expr)` pair raises `TypeError`. <!-- req: object, view, limit by, malformed -->

```python
# Three highest scores per team
top = obj.view(order_by="score DESC", limit=(3, "team"))
```

## Chained WHERE Clauses

- `obj.where(cond)` — creates View with initial WHERE <!-- req: object, view, where, first: obj.where(cond) returns the rows that match -->
- `view.where(cond)` — AND-chains: `.where('x > 10').where('y < 20')` → `WHERE (x > 10) AND (y < 20)` <!-- req: object, view, where, and: a further where() narrows the rows with AND -->
- An empty condition raises `ValueError`. <!-- req: object, view, where, empty -->
- `view.or_where(cond)` — OR-chains: `.where('x > 100').or_where('y < 5')` → `WHERE (x > 100) OR (y < 5)` <!-- req: object, view, where, or: or_where() adds rows with OR -->

!!! warning "`or_where()` requires a prior `where()`"
    Calling `or_where()` without a preceding `where()` raises `ValueError`. <!-- req: object, view, where, or, prior -->
    Same applies to `or_having()` on `GroupByQuery`. <!-- req: object, group by, or having, prior: or_having() without a prior having() raises ValueError -->

## Column Selection

Select columns from a dict Object → View (same table, restricted SELECT).

- `obj["col"]` — single column → array-like View <!-- req: object, view, select, one: obj["col"] reads one column as a list -->
- The picked column keeps its name in `data()`, `copy()` and `result()`; in `where` and `order_by` it can also be called `value`. <!-- req: object, view, select, one, name -->
- `obj[["col_a", "col_b"]]` — multiple columns → dict-like View <!-- req: object, view, select, many: obj[["a", "b"]] reads the named columns as a dict -->

```python
obj = await create_object_from_value({"x": [1, 2, 3], "y": [10, 20, 30]})

# Single column — returns array-like View
await obj["x"].array()             # [1, 2, 3]
arr = await obj["x"].copy()        # new Object with the column x

# Multiple columns — returns dict-like View
await obj[["x", "y"]].data()       # {'x': [1, 2, 3], 'y': [10, 20, 30]}
```

- A selection on a filtered View keeps its WHERE. <!-- req: object, view, select, keeps where -->
- A computed column stays usable in the View's WHERE after a selection leaves it out. <!-- req: object, view, select, keeps computed -->
- Computed columns added after a multi-field selection join it. <!-- req: object, view, select, then computed -->
- A single-field selection can't take computed columns, it raises `ValueError` — add them before selecting. <!-- req: object, view, select, one, no computed -->

```python
s = {"s": Computed("Int64", "x + y")}
await obj.with_columns(s)[["x", "y"]].data()  # {'x': [...], 'y': [...]}
await obj[["x", "y"]].with_columns(s).data()  # {'x': [...], 'y': [...], 's': [...]}
```

## Computed Column Expansion: `with_columns()`

`with_columns({name: Computed(type, expression)})` adds SQL-expression columns as a View — no new table, no data copy. <!-- req: object, view, computed: with_columns() adds SQL-expression columns --> `Computed` comes from `aaiclick.data.models`.

- Synchronous (no `await`), and the original Object is unchanged. <!-- req: object, view, computed, new view -->
- On a View it keeps the existing `where` and `limit`. <!-- req: object, view, computed, constraints -->
- Always returns a dict-like View: an array source promotes to dict; an empty mapping raises `ValueError`. <!-- req: object, view, computed, sources: with_columns() rejects an empty mapping -->
- Adds, never replaces — a column name collision raises `ValueError`. <!-- req: object, view, computed, collision -->
- Expressions pass verbatim to ClickHouse; one with a semicolon or a `SELECT` is rejected. <!-- req: object, view, computed, validation --> Type mismatches surface from ClickHouse at query time.
- A further `with_columns()` adds to the earlier one. <!-- req: object, view, computed, chain -->
- `group_by()` takes a computed column as its key. <!-- req: object, view, computed, group by -->
- Two fields of one such View combine row by row. <!-- req: object, view, computed, same view -->

## `literal()` Helper

Convenience wrapper for constant columns — handles SQL quoting: <!-- req: object, view, literal: literal() adds a constant column and quotes its value -->

```python
from aaiclick import literal

# Before: manual quoting
obj.with_columns({"source": Computed("String", "'dataset_a'")})

# After: literal() handles it
obj.with_columns({"source": literal("dataset_a", "String")})
obj.with_columns({"flag": literal(True, "UInt8")})
obj.with_columns({"weight": literal(1.0, "Float64")})
```

- Supported types: `str` (quoted), `int`/`float` (bare), `bool` (`true`/`false`). <!-- req: object, view, literal, types -->
- A value of another type raises `TypeError`. <!-- req: object, view, literal, unsupported -->

## Domain Helpers

Named shortcuts that delegate to `with_columns()`. 

- Each auto-names the result column. <!-- req: object, view, helpers, default name -->
- `alias=` overrides the name. <!-- req: object, view, helpers, alias -->

| Helper                                       | Default Alias            | Type            | Expression                       |
|----------------------------------------------|--------------------------|-----------------|----------------------------------|
| `with_year(col)`                             | `{col}_year`             | `UInt16`        | `toYear(col)` <!-- req: object, view, helpers, year: with_year() adds the year --> |
| `with_month(col)`                            | `{col}_month`            | `UInt8`         | `toMonth(col)` <!-- req: object, view, helpers, month: with_month() adds the month number --> |
| `with_day_of_week(col)`                      | `{col}_dow`              | `UInt8`         | `toDayOfWeek(col)` <!-- req: object, view, helpers, day of week: with_day_of_week() adds 1 for Monday to 7 for Sunday --> |
| `with_date_diff(unit, col_a, col_b)`         | `{col_a}_{col_b}_diff`   | `Int64`         | `dateDiff('unit', col_a, col_b)` <!-- req: object, view, helpers, date diff: with_date_diff() adds the difference of two date columns in a unit --> |
| `with_lower(col)`                            | `{col}_lower`            | `String`        | `lower(col)` <!-- req: object, view, helpers, lower: with_lower() adds the lowercase text --> |
| `with_upper(col)`                            | `{col}_upper`            | `String`        | `upper(col)` <!-- req: object, view, helpers, upper: with_upper() adds the uppercase text --> |
| `with_length(col)`                           | `{col}_length`           | `UInt64`        | `length(col)` <!-- req: object, view, helpers, length: with_length() adds the text length --> |
| `with_trim(col)`                             | `{col}_trimmed`          | `String`        | `trim(col)` <!-- req: object, view, helpers, trim: with_trim() adds the text without outer spaces --> |
| `with_abs(col)`                              | `{col}_abs`              | `Float64`       | `abs(col)` <!-- req: object, view, helpers, abs: with_abs() adds the absolute value --> |
| `with_log2(col)`                             | `{col}_log2`             | `Float64`       | `log2(col)` <!-- req: object, view, helpers, log2: with_log2() adds the base-2 logarithm --> |
| `with_sqrt(col)`                             | `{col}_sqrt`             | `Float64`       | `sqrt(col)` <!-- req: object, view, helpers, sqrt: with_sqrt() adds the square root --> |
| `with_bucket(col, size)`                     | `{col}_bucket`           | `Int64`         | `intDiv(col, size)` <!-- req: object, view, helpers, bucket: with_bucket() adds the index of an equal-width bucket --> |
| `with_hash_bucket(col, n)`                   | `{col}_hash`             | `UInt64`        | `cityHash64(col) % n` <!-- req: object, view, helpers, hash bucket: with_hash_bucket() puts equal values in the same one of n buckets --> |
| `with_if(cond, then, else, *, alias)`        | required `alias`         | `String`        | `if(cond, then, else)` <!-- req: object, view, helpers, if: with_if() picks one of two values by a condition --> |
| `with_multi_if(branches, *, default, alias)` | required `alias`         | `String`        | `multiIf(c1, r1, …, default)` <!-- req: object, view, helpers, multi if: with_multi_if() picks the first of several values whose condition holds --> |
| `with_cast(col, ch_type)`                    | `{col}_{type_lower}`     | `ch_type`       | `to{Type}(col)` <!-- req: object, view, helpers, cast: with_cast() adds the column converted to another type --> |
| `with_split_by_char(col, sep)`               | `{col}_parts`            | `Array(String)` | `splitByChar(sep, col)` <!-- req: object, view, helpers, split: with_split_by_char() splits text into an array --> |
| `with_isin(col, other)`                      | `{col}_isin`             | `UInt8`         | `col IN (SELECT value FROM …)` <!-- req: object, view, helpers, isin: with_isin() marks the rows whose value is in another Object --> |
| `with_cosine_distance(col_a, col_b)`         | `{col_a}_{col_b}_cosine` | `Float64`       | `cosineDistance(col_a, col_b)` <!-- req: object, view, helpers, cosine: with_cosine_distance() adds the cosine distance of two vectors --> |
| `with_l2_distance(col_a, col_b)`             | `{col_a}_{col_b}_l2`     | `Float64`       | `L2Distance(col_a, col_b)` <!-- req: object, view, helpers, l2: with_l2_distance() adds the Euclidean distance of two vectors --> |

- A distance helper's `col_b` is a second vector column. <!-- req: object, view, helpers, distance, column -->
- `col_b` may be a constant vector (`[0.2, 0.8]`); the default alias then drops `{col_b}` (`vec_cosine`). <!-- req: object, view, helpers, distance, constant -->
- An empty constant vector raises `ValueError`. <!-- req: object, view, helpers, distance, empty -->

`with_multi_if()` takes `(condition, result)` pairs — plain 2-tuples or `Branch` from `aaiclick.data.models`.
`default` is required: ClickHouse's `multiIf` has no implicit else.

- The earliest match wins. <!-- req: object, view, helpers, multi if, first match -->
- Both halves are raw SQL, so `AND` / `OR` / `NOT` / `IN` compose in a condition, and a result may be a literal, a column, or an expression. <!-- req: object, view, helpers, multi if, raw sql -->
- An empty list of branches raises `ValueError`. <!-- req: object, view, helpers, multi if, empty -->

!!! warning "Conditions must be `UInt8`"
    ClickHouse rejects a bare numeric column with `Illegal type Int64 of argument (condition)`.
    Write `is_member = 1`, not `is_member`. <!-- req: object, view, helpers, multi if, uint8: a bare numeric condition is rejected, a comparison works -->

## Column Renaming: `rename()`

Returns a **View** aliasing column names (`old AS new`). <!-- req: object, view, rename --> Synchronous, no `await`.

```python
from aaiclick import literal

# Rename camelCase columns to snake_case for a consolidated table
kev_view = kev.rename({
    "cveID": "cve_id",
    "vendorProject": "vendor",
    "vulnerabilityName": "vulnerability_name",
}).with_columns({
    "source": literal("kev", "String"),
})
await consolidated.insert(kev_view)
```

- `data()` returns the columns under their new names. <!-- req: object, view, rename, names -->
- A renamed View can be inserted into a table that has the new names. <!-- req: object, view, rename, insert -->
- It chains with `with_columns()`. <!-- req: object, view, rename, computed -->
- It keeps the `where` of the View it is called on. <!-- req: object, view, rename, keeps where -->
- It chains with a column selection, before or after, and with an earlier `rename()`. <!-- req: object, view, rename, select -->
- `copy()` writes the new names and still orders by either name. <!-- req: object, view, rename, copy -->
- A new name that collides with another column or another new name raises `ValueError`. <!-- req: object, view, rename, collision -->
- An empty mapping or an unknown column raises. <!-- req: object, view, rename, invalid -->
- `where` and `order_by` can use the new name, also after another column is picked. <!-- req: object, view, rename, filter and sort -->
- An operator on a renamed column keeps the column's type. <!-- req: object, view, rename, operator -->

## Explode

`.explode(*columns, left=False)` flattens Array column(s) into rows. <!-- req: object, view, explode --> Returns a **View**, so downstream operators fuse into a single query. See `aaiclick/data/examples/explode.py`.

- Each element becomes a row, with the other columns repeated. <!-- req: object, view, explode, rows -->
- The column changes from `Array(T)` to `T`. <!-- req: object, view, explode, type -->
- Several columns explode in step, not as a cartesian product. <!-- req: object, view, explode, zip -->
- A row with an empty array is dropped. <!-- req: object, view, explode, empty -->
- With `left=True` a row with an empty array is kept. <!-- req: object, view, explode, left -->
- Aggregations and `group_by()` work on the exploded elements. <!-- req: object, view, explode, aggregation -->
- `where()` filters the exploded rows. <!-- req: object, view, explode, where -->
- `copy()` writes the exploded rows. <!-- req: object, view, explode, copy -->
- A computed array column can be exploded. <!-- req: object, view, explode, computed -->
- A column that is not an array, or no column, raises `ValueError`. <!-- req: object, view, explode, invalid -->

# The copy() Method

Full data copy → new Object. Works on both Objects and Views. <!-- req: object, copy -->

- A one-value Object copies with its value and type. <!-- req: object, copy, scalar -->
- An array Object copies with all its values. <!-- req: object, copy, array -->
- Each copy is a table of its own. <!-- req: object, copy, new table -->
- A View with `order_by` and `limit` copies the rows it shows, not any `n` rows. <!-- req: object, copy, ordered view -->
- A one-column selection copies into an Object with that one column, under its name. <!-- req: object, copy, one column -->
- A multi-column selection copies into a dict Object. <!-- req: object, copy, many columns -->

```python
# Copy an array Object
obj_copy = await obj.copy()

# Materialize a View into a new Object
arr = await obj["x"].copy()         # new Object with the column x
subset = await obj.where("x > 5").copy()  # filtered copy

# Sorted copy — ORDER BY is preserved
sorted_copy = await obj.view(order_by="amount DESC").copy()
await sorted_copy.data()  # returns rows sorted by amount DESC
```

The result carries the `INSERT … SELECT` [stats()](data_retrieval.md#stats).

`Schema` = "what a table is" and `ViewSchema` = "how to read it". `create_object()` rejects a View's `.schema`; materialize a View with `copy()`. See [Schema Storage](https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/data_model.md#schema-storage).

!!! warning "`copy()` is not serialized across workers"
    Unlike `insert()` and `concat()`, `copy()` does not take a per-table
    advisory lock. Two concurrent `copy()` calls into the same named
    destination will interleave their rows non-deterministically. Structure
    your pipeline so a named destination has a single writer.
