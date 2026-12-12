Object.nearest() — per-row k-nearest-neighbour search
---

# Intent

General exact k-nearest-neighbour search over embedding columns: for each row of one Object,
find the `k` rows of another Object whose vector column is closest, with distance and columns.

| Use case                  | Query side       | `other`              | Then                          |
|---------------------------|------------------|----------------------|-------------------------------|
| kNN classification        | unlabelled items | labelled examples    | majority vote of `label`      |
| Retrieval / RAG           | questions        | document chunks      | feed top-k chunks to an LLM   |
| Recommendation            | users            | items                | show top-k items              |
| Entity matching           | new records      | known records        | link when `distance` is small |

Today none of these fit the Object API without a `|Q| × |R|` cross join. One example among
many: eurosat_landcover's SPEC lists "5 nearest labelled tiles, majority vote" (83.4%) as
"Per-tile top-k — not in the Object API"; its numbers are used for the baseline below.

Non-goals: approximate search, vector indexes, beating NumPy on speed, self search that skips the row itself.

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
- Naming: `other`, as in `join(other, …)`; `reference` and `among=` rejected.
- **B**: slightly faster but sorts all `|Q| × |R|` rows; memory grows with the product.
- **Vector similarity index**: only accelerates `ORDER BY dist(vec, <constant>) LIMIT k`, one
  query vector per statement; it does not apply to a per-row join and is approximate. Out of scope.

# API

```python
NearestMetric = Literal["cosine", "l2"]   # METRIC_COSINE, METRIC_L2 constants

async def nearest(
    self,
    other: Object,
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
questions = await create_object_from_value({"q": ["q1", "q2"], "vec": [[1.0, 0.0], [0.0, 1.0]]})
docs      = await create_object_from_value({"doc": ["a", "b", "c"],
                                            "vec": [[1.0, 0.1], [0.1, 1.0], [-1.0, 0.0]]})
nn = await questions.nearest(docs, on="vec", k=2)
await nn.data(orient="records")
# → q1: a (rank 1, 0.005), b (rank 2, 0.900); q2: b (rank 1, 0.005), a (rank 2, 0.900)
```

| Argument    | Type / default                        | Meaning                                                                                                                                      |
|-------------|---------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------|
| `self`      | `Object` or `View`                    | Query side: every row gets its own `k` neighbours. A View's `where` / `limit` restrict which rows are queried.                                |
| `other`     | `Object` or `View`, required          | Rows searched for neighbours, named as in `join()`. A View's `where` restricts the candidates (e.g. only labelled rows). |
| `on`        | `str`, required                       | Vector column, present under this name on both sides, typed `Array(Float32)` or `Array(Float64)`. Rename first if the names differ.          |
| `k`         | `int`, `5`                            | Neighbours kept per query row, `>= 1`. Fewer come back when the reference has fewer usable rows.                                             |
| `metric`    | `"cosine"` \| `"l2"`, `"cosine"`      | Distance function: `"cosine"` → `cosineDistance` (`1 - cos θ`, 0 = same direction), `"l2"` → `L2Distance` (Euclidean). Smaller = closer.    |
| `suffixes`  | `tuple[str, str]` \| `bool` \| `None`, `None` | Same as `join()`: a non-vector column on both sides raises `ValueError` unless `True` (`("_l", "_r")`) or a custom pair is given.  |
| `name`      | `str` \| `None`, `None`               | Optional result table name, as in `join()` / `create_object`.                                                                                |
| `scope`     | `"temp_named"` \| `"job"` \| `"global"` \| `None`, `None` | Lifetime of a named result; must be `None` when `name` is `None`.                                                 |

Raw SQL equivalent of the example (`questions` → `t_questions`, `docs` → `t_docs`):

```sql
INSERT INTO t_result (q, doc, rank, distance)
SELECT q, n.2 AS doc, rank, n.1 AS distance
FROM (
    SELECT any(l.q) AS q,
           groupArraySortedIf(2)((cosineDistance(l.vec, r.vec) AS d, r.doc), NOT isNaN(d)) AS top
    FROM (SELECT *, rowNumberInAllBlocks() AS __q FROM t_questions) AS l
    CROSS JOIN t_docs AS r
    WHERE notEmpty(l.vec) AND notEmpty(r.vec)
    GROUP BY l.__q
)
ARRAY JOIN top AS n, arrayEnumerate(top) AS rank
```

Verified on chdb 26.9:

| q  | doc | rank | distance |
|----|-----|------|----------|
| q1 | a   | 1    | 0.00496  |
| q1 | b   | 2    | 0.90050  |
| q2 | b   | 1    | 0.00496  |
| q2 | a   | 2    | 0.90050  |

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
           groupArraySortedIf(k)((<dist>(l.<on>, r.<on>) AS d, r.c1, r.c2, …), NOT isNaN(d)) AS top
    FROM (SELECT *, rowNumberInAllBlocks() AS __q FROM <query>) AS l
    CROSS JOIN <other> AS r
    WHERE notEmpty(l.<on>) AND notEmpty(r.<on>)
    GROUP BY l.__q
) ARRAY JOIN top AS t, arrayEnumerate(top) AS rank
```

`__q` identifies query rows because `aai_id` is optional. Lives in a new
`aaiclick/data/object/nearest.py`, reusing `build_join_schema` and `emit_result`.

# Self search

Not special-cased: `movies.nearest(movies, on="vec", k=6, suffixes=True)` works, but each row
finds itself at rank 1 (distance 0). Excluding it needs a stable row id, which Memory-engine
Objects lack across two reads — out of scope (listed in `docs/designs/future.md`).

# Edge cases

| Case                                   | Behaviour                                                        |
|----------------------------------------|------------------------------------------------------------------|
| Ties                                   | Broken by the reference columns' values, in column order: deterministic |
| Empty vector, either side              | Row skipped; a query row with no candidates yields no rows       |
| Zero vector under cosine (`NaN`)       | Pair skipped                                                     |
| Mismatched dimensions                  | ClickHouse error (`SIZES_OF_ARRAYS_DONT_MATCH`) propagates       |
| `on` not `Array(Float32/Float64)`      | `ValueError` before any SQL                                      |
| `k > |other|`                         | All candidates returned, fewer than `k` rows                     |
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
- `aaiclick/data/examples/nearest.py`: a generic retrieval + kNN-vote example (not EuroSAT) with
  `# →` comments, registered in `run_all.py`.
- `docs/designs/future.md`: entry for row-wise distance operators (`cosine_distance`, `l2_distance`
  between two row-aligned vector columns) — a separate gap from `nearest()` — and self search
  that skips each row's own match.
- eurosat SPEC.md: the 83.4% row points at `Object.nearest()`; accuracy stays the design-time
  measurement (no CLIP vectors in this environment).
