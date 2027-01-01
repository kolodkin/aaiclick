Data Retrieval
---

# Data Retrieval

## data()

- Returns the rows keyed by column name: a dict of lists or a list of dicts, chosen by `orient`. <!-- req: object, read, data, dict -->
- One column makes no exception: an Object created from a list reads under `value`, and `obj["x"]` under `x`. <!-- req: object, read, data, one column -->

**Orient**:

| Constant         | Value       | Description                                  |
|------------------|-------------|----------------------------------------------|
| `ORIENT_DICT`    | `'dict'`    | Dict with arrays as values (default) <!-- req: object, read, data, dict, orient dict: orient='dict', the default, returns a dict of arrays --> |
| `ORIENT_RECORDS` | `'records'` | List of dicts (one per row) <!-- req: object, read, data, dict, orient records: orient='records' returns one dict per row --> |

## array()

Returns the values of the one column as a list, whatever the column is called. <!-- req: object, read, array -->

- One row reads as a list of one value. <!-- req: object, read, array, one row -->
- It raises `ValueError` when the Object has more than one column; pick one with `["col"]`. <!-- req: object, read, array, one column -->
- `aai_id` does not count as a column. <!-- req: object, read, array, row id -->
- It takes the same `order_by`, `limit` and `offset` as `data()`. <!-- req: object, read, array, modifiers -->

## scalar()

Returns the one value of an Object as a plain Python value. <!-- req: object, read, scalar -->

- It raises `ValueError` unless the Object has exactly one row. <!-- req: object, read, scalar, one row -->
- It raises `ValueError` when the Object has more than one column; pick one with `["col"]`. <!-- req: object, read, scalar, one column -->

```python
await prices.data()          # {'value': [10, 20, 30]}
await prices.array()         # [10, 20, 30]
await prices.sum().scalar()  # 60
```

## markdown()

Returns the data as a plain-text markdown table with auto-sized columns. <!-- req: object, read, markdown -->

- Every Object renders, one row per line. <!-- req: object, read, markdown, table -->
- `truncate={"col": n}` caps the width of the named column. <!-- req: object, read, markdown, truncate -->
- Floats show 2 decimals and `None` shows as `N/A`. <!-- req: object, read, markdown, formats -->

## execute()

Runs the same SELECT `.data()` would issue (honoring `where`, `order_by`, `limit`, `offset`, computed columns, renames, field selection), discards every row server-side (`FORMAT Null`), and returns a `QueryStats`. <!-- req: object, read, execute: execute() runs the query, discards the rows and returns its QueryStats --> Use it to benchmark a View, warm caches, or assert a query *runs* without paying for transport. Per-call `order_by` / `limit` / `offset` mirror `.data()`. No safety row cap applies — the whole pipeline runs unless you pass `limit`.

- The stats count every row the query scanned. <!-- req: object, read, execute, scanned -->
- It creates no table. <!-- req: object, read, execute, no table -->
- It runs a filtered View and leaves the source as it was. <!-- req: object, read, execute, where -->
- It takes a per-call `limit`. <!-- req: object, read, execute, limit -->
- It runs a column selection. <!-- req: object, read, execute, selection -->

```python
view = obj.view(where="score > 10").rename({"score": "s"})
stats = await view.execute()
print(stats.read_rows)   # rows scanned by the full pipeline
print(stats.elapsed_s)   # server-side wall time
# view's table is unchanged; no result rows came back
```

`QueryStats` is a frozen value type (exported from `aaiclick`). Every field is best-effort — a backend fills what it can surface and leaves the rest `None`. <!-- req: object, read, stats fields -->

- Over HTTP, all six fields come from the ClickHouse summary. <!-- req: object, read, stats fields, http -->
- On chdb only the three scan fields are filled. <!-- req: object, read, stats fields, chdb -->

| Field           | Meaning                                  | clickhouse-connect (HTTP) | chdb                |
|-----------------|------------------------------------------|---------------------------|---------------------|
| `read_rows`     | rows ClickHouse scanned                  | summary                   | `storage_rows_read` |
| `read_bytes`    | uncompressed bytes scanned               | summary                   | `storage_bytes_read`|
| `elapsed_s`     | server-side wall time, seconds           | `elapsed_ns / 1e9`        | `elapsed`           |
| `result_rows`   | rows the SELECT produced                 | summary                   | `None`              |
| `written_rows`  | rows written by an INSERT                | summary                   | `None`              |
| `written_bytes` | bytes written by an INSERT               | summary                   | `None`              |

## stats()

Returns `QueryStats | None`: populated on objects **born from a server-side query**, `None` otherwise. <!-- req: object, read, stats --> It is async (not a property) because on an un-awaited `LazyOperator` it first materializes it, like `.data()`. <!-- req: object, read, stats, lazy: stats() on a LazyOperator materializes it first -->

| Object origin                                                  | `await .stats()`               |
|----------------------------------------------------------------|--------------------------------|
| `.copy()`                                                      | stats of the `INSERT … SELECT` <!-- req: object, read, stats, copy: a copy carries the stats of its INSERT … SELECT --> |
| `.concat()`                                                    | stats of the `INSERT … SELECT` <!-- req: object, read, stats, concat: a concat carries the stats of its INSERT … SELECT --> |
| `.join()`                                                      | stats of the `INSERT … SELECT` <!-- req: object, read, stats, join: a join carries the stats of its INSERT … SELECT --> |
| operator or transform result (incl. `await a + b`)             | stats of the materialization <!-- req: object, read, stats, operator: an operator or transform result carries the stats of its materialization --> |
| aggregation result                                             | stats of the materialization <!-- req: object, read, stats, aggregation: an aggregation result carries the stats of its materialization --> |
| `group_by` result                                              | stats of the materialization <!-- req: object, read, stats, group by: a group by result carries the stats of its materialization --> |
| plain table-backed `Object`                                    | `None` <!-- req: object, read, stats, plain: a plain Object has no stats --> |
| unexecuted `View`                                              | `None` (it never ran a query) <!-- req: object, read, stats, view: an unexecuted View has no stats --> |

```python
result = await big_view.copy()
stats = await result.stats()
print(stats.written_rows)   # how many rows the copy wrote (HTTP)
print(stats.read_rows)      # how many it scanned to produce them
```
