Object.nearest() — per-row k-nearest-neighbour search
---

# Intent

For each row of a query Object, find the `k` rows of a reference Object whose vector column is
closest, returning their distance and columns. Motivation: eurosat_landcover's "5 nearest
labelled tiles, majority vote" (83.4%) is listed as "Per-tile top-k — not in the Object API".

Non-goals: approximate search, vector indexes, beating NumPy on speed.

# Measured baseline

chdb 4.4.0 (ClickHouse 26.9), 4 cores; 27,000 query × 1,000 reference rows, 512-dim `Float32`,
`k=5`, cosine. All approaches return identical neighbours.

| Approach                                                            | Time    | Peak RSS          |
|---------------------------------------------------------------------|---------|-------------------|
| A. Today: materialized cross join + distance (27M rows), `LIMIT 5 BY` | 28.9 s  | 1.7 GB            |
| B. One statement: cross join, `ORDER BY qid, d LIMIT 5 BY qid`      | 24.0 s  | 0.9 GB            |
| C. One statement: cross join, `groupArraySorted(5)` per query row   | 27.2 s  | 0.33 GB           |
| D. Reference as one array, `arrayPartialSort` per query row         | —       | 12 GB at 2k rows  |
| NumPy: normalize, matmul, `argpartition`                            | 0.25 s  | —                 |

The cross join alone costs 0.1 s; the 27M distances cost 16.5–19.7 s whatever the function
(`cosineDistance`, `L2Distance`, `dotProduct`). D copies the reference array into every row.

# Approaches

- **C (chosen)**: one `INSERT … SELECT`, no intermediate table, bounded memory per query row.
- **B**: slightly faster but sorts all `|Q| × |R|` rows; memory grows with the product.
- **Vector similarity index**: only accelerates `ORDER BY dist(vec, <constant>) LIMIT k`, one
  query vector per statement; it does not apply to a per-row join and is approximate. Out of scope.

# API

```python
NearestMetric = Literal["cosine", "l2"]   # METRIC_COSINE, METRIC_L2 constants

async def nearest(
    self,
    reference: Object,
    *,
    on: str,
    k: int = 5,
    metric: NearestMetric = "cosine",
    suffixes: SuffixesArg = None,
    name: str | None = None,
    scope: NamedScope | None = None,
) -> Object
```

```python
tiles  = await create_object_from_value({"tile": ["t1", "t2"], "vec": [[1.0, 0.0], [0.0, 1.0]]})
labels = await create_object_from_value({"label": ["a", "b", "c"],
                                         "vec": [[1.0, 0.1], [0.1, 1.0], [-1.0, 0.0]]})
nn = await tiles.nearest(labels, on="vec", k=2)
await nn.data(orient="records")
# → [{"tile": "t1", "label": "a", "rank": 1, "distance": 0.005}, {"tile": "t1", "label": "b", "rank": 2, ...}, ...]
```

| Argument    | Meaning                                                                    |
|-------------|----------------------------------------------------------------------------|
| `reference` | Object (or View) searched for neighbours.                                  |
| `on`        | Vector column, same name on both sides; rename first if names differ.      |
| `k`         | Neighbours per query row, `>= 1`.                                          |
| `metric`    | `"cosine"` → `cosineDistance`, `"l2"` → `L2Distance`.                      |
| `suffixes`  | Same rules as `join()` for colliding non-vector columns.                   |

# Result

A new dict Object, one row per (query row, neighbour):

- every non-vector column of the query side, then every non-vector column of the reference side
  (collisions resolved exactly as `join(how="cross")`, via `build_join_schema`);
- `rank` (`UInt32`, 1 = closest) and `distance` (`Float32` for `Float32` vectors, else `Float64`).
- Both vector columns are dropped; join back on a key column if needed.
- A source column named `rank` or `distance` raises `ValueError`.
- No intrinsic row order, as with `join()`.

# Execution

```sql
SELECT q.<left cols>, t.2 …, rank, t.1 AS distance FROM (
    SELECT any(l.c1) AS c1, …,
           groupArraySortedIf(k)((d, r.c1, r.c2, …), NOT isNaN(d)) AS top
    FROM (SELECT *, rowNumberInAllBlocks() AS __q FROM <query>) AS l
    CROSS JOIN <reference> AS r
    WHERE notEmpty(l.<on>) AND notEmpty(r.<on>)
    GROUP BY l.__q
    -- d := cosineDistance(l.<on>, r.<on>)
) ARRAY JOIN top AS t, arrayEnumerate(top) AS rank
```

`__q` identifies query rows because `aai_id` is optional. Lives in a new
`aaiclick/data/object/nearest.py`, reusing `build_join_schema` and `emit_result`.

# Edge cases

| Case                                   | Behaviour                                                        |
|----------------------------------------|------------------------------------------------------------------|
| Ties                                   | Broken by the reference columns' values, in column order: deterministic |
| Empty vector, either side              | Row skipped; a query row with no candidates yields no rows       |
| Zero vector under cosine (`NaN`)       | Pair skipped                                                     |
| Mismatched dimensions                  | ClickHouse error (`SIZES_OF_ARRAYS_DONT_MATCH`) propagates       |
| `on` not `Array(Float32/Float64)`      | `ValueError` before any SQL                                      |
| `k > |reference|`                      | All candidates returned, fewer than `k` rows                     |
| `k < 1`, unknown `metric`              | `ValueError`                                                     |

`Array` cannot be `Nullable` in ClickHouse, so NULL vectors cannot occur.

# Lineage

`emit_result(oplog_op="nearest", oplog_kwargs={"left", "right", "on", "k", "metric"})`.
`left`/`right` are table names and become lineage sources; add the row to the
`instrumentation-points` table in `docs/designs/oplog.md`.

# Backends

Plain ClickHouse SQL (`groupArraySortedIf`, `rowNumberInAllBlocks`, distance functions) available
in chdb 26.9 and server 26.10. Tests run on both via the existing CI matrix.

# Deliverables

- `docs/user_guide/object/nearest.md` with req markers, in mkdocs nav; tests in
  `aaiclick/data/object/test_nearest.py` linked via the vmodel skill.
- `aaiclick/data/examples/nearest.py` with `# →` comments, registered in `run_all.py`.
- eurosat SPEC.md: the 83.4% row points at `Object.nearest()`; accuracy stays the design-time
  measurement (no CLIP vectors in this environment).
