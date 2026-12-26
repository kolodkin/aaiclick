Object
---

Internals behind the [ObjectContext guide](../user_guide/object_context.md) and
the Object API. Schema storage: [Data Model](data_model.md#schema-storage).

# Managed Resources

**Implementation**: `aaiclick/data/object_context/`

`object_context()` sets four per-resource ContextVars for the duration of the
block and resets each by token on exit, so nested calls are safe. <!-- req: object, context, nested: a nested object_context() has its own resources and restores the outer ones on exit --> Each
resource lives in its own module, so it can be read without importing
`object_context`:

| Resource          | Holds                         | Module              |
|-------------------|-------------------------------|---------------------|
| ClickHouse client | the chdb or remote client     | `ch_client.py`      |
| Table lifecycle   | lifecycle handler, or none    | `lifecycle.py`      |
| Table engine      | default engine for new tables | `object_context.py` |
| Object registry   | weak refs to live Objects     | `object_context.py` |

Oplog recording rides the lifecycle handler:
[Lineage — Recording](lineage.md#recording).

# Arrow Ingest

Ingest inserts are Arrow-native: `create_object_from_value()` builds a
`pa.Table` and hands it to the client — chdb inserts it through pyarrow's
`Python()` table function, clickhouse-connect through its native
`insert_arrow`. Type mapping: `arrow_types.py`.

- An Arrow insert appends the table's rows. <!-- req: object, create, arrow, append -->
- Dotted column names of nested data insert too. <!-- req: object, create, arrow, dotted names -->

# Nearest Neighbours

How `Object.nearest()` runs. Behaviour and limits: [user guide](../user_guide/object/nearest.md).

**Implementation**: `aaiclick/data/object/nearest.py`

## Execution

One `INSERT … SELECT`:

```sql
SELECT __l0 AS q, tupleElement(__n, 2) AS doc, __rank AS rank, tupleElement(__n, 1) AS distance
FROM (
    SELECT l.__aai_row AS __q, any(l.q) AS __l0,
           groupArraySortedIf(k)(tuple(CAST(cosineDistance(l.vec, r.vec) AS Float64) AS __d, r.doc),
                                 NOT isNaN(__d)) AS __top
    FROM (SELECT *, rowNumberInAllBlocks() AS __aai_row FROM <self>) AS l
    CROSS JOIN <other> AS r
    WHERE notEmpty(l.vec) AND notEmpty(r.vec)
    GROUP BY l.__aai_row
) ARRAY JOIN __top AS __n, arrayEnumerate(__top) AS __rank
```

- `__aai_row` numbers query rows because `aai_id` is optional; any unique numbering works here.
- The tuple sorts by distance, then by the carried `other` columns, which gives the
  [tie rule](../user_guide/object/nearest.md#result).
- Result columns and collisions come from `build_join_schema` with `how="cross"`.

Self search (`other=None`) reads `self` on both sides and drops pairs with equal `__aai_row`. Read
order differs between two reads, so both sides number rows by value —
`row_number() OVER (ORDER BY <every column>)` — which depends only on the data. Identical rows
get interchangeable numbers. <!-- req: object, nearest, self search, row number: a self search numbers rows by value on both sides, so two reads agree --> The statement that runs is the one the oplog records.

## Why

Measured on chdb 4.4.0 (ClickHouse 26.9), 4 cores, 27,000 × 1,000 rows, 512-dim `Float32`, `k=5`;
all variants return identical neighbours:

| Approach                                                         | Time   | Peak RSS         |
|------------------------------------------------------------------|--------|------------------|
| Materialized cross join + distance (27M rows), then `LIMIT 5 BY` | 28.9 s | 1.7 GB           |
| One statement, `ORDER BY q, d LIMIT 5 BY q`                      | 24.0 s | 0.9 GB           |
| One statement, `groupArraySorted(5)` per query row (chosen)      | 27.2 s | 0.33 GB          |
| `other` as one array, `arrayPartialSort` per query row           | —      | 12 GB at 2k rows |
| NumPy: normalize, matmul, `argpartition`                         | 0.25 s | —                |

- **`groupArraySorted` over `LIMIT k BY`**: `LIMIT k BY` sorts all `|Q| × |R|` pairs.
- **Distance math dominates**: the cross join alone is 0.1 s; the 27M distances 16.5–19.7 s for
  any of `cosineDistance`, `L2Distance`, `dotProduct`.
