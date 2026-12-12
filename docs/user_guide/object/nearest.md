Nearest Neighbours
---

# nearest()

For each row, finds the `k` rows of another Object whose vector column is closest — exact
k-nearest-neighbour search for retrieval, recommendation, entity matching, or classifying by the
labels of the closest examples.

```python
async def nearest(
    self,
    other: Object | None = None,
    *,
    on: str,
    k: int = 5,
    metric: Literal["cosine", "l2"] = "cosine",
    suffixes: tuple[str, str] | bool | None = None,
    name: str | None = None,
    scope: Literal["temp_named", "job", "global"] | None = None,
) -> Object
```

| Argument   | Default    | Purpose                                                                                                          |
|------------|------------|------------------------------------------------------------------------------------------------------------------|
| `self`     | —          | Query rows; each gets its own `k` neighbours. A View's `where` / `limit` pick which rows are queried.             |
| `other`    | `None`     | Object or View searched for neighbours. A View's `where` narrows the candidates. `None` searches `self`.         |
| `on`       | required   | Vector column, `Array(Float32)` or `Array(Float64)`, under this name on both sides. Rename first if names differ. |
| `k`        | `5`        | Neighbours kept per row, 1 to 16,777,215.                                                                        |
| `metric`   | `"cosine"` | `"cosine"`: `1 - cos θ`, 0 = same direction. `"l2"`: Euclidean distance. Smaller is closer.                      |
| `suffixes` | `None`     | Non-vector column collisions, as in [`join()`](join.md#column-semantics).                                        |
| `name`     | `None`     | Optional result table name, as in `join()`.                                                                      |
| `scope`    | `None`     | Lifetime of a named result; must be `None` when `name` is `None`.                                                |

<!-- req: nearest-arguments -->
`on` missing or not a float vector on either side, `k` out of range, an unknown `metric`, a query
side with no column besides the vector, or a carried column starting with `__` raise `ValueError`
before any SQL runs.

```python
questions = await create_object_from_value({"q": ["q1", "q2"], "vec": [[1.0, 0.0], [0.0, 1.0]]})
docs = await create_object_from_value({"doc": ["a", "b", "c"], "vec": [[1.0, 0.1], [0.1, 1.0], [-1.0, 0.0]]})

nn = await questions.nearest(docs, on="vec", k=2)
await nn.data(orient="records", order_by="q, rank")
# → [{"q": "q1", "doc": "a", "rank": 1, "distance": 0.005},
#    {"q": "q1", "doc": "b", "rank": 2, "distance": 0.900},
#    {"q": "q2", "doc": "b", "rank": 1, "distance": 0.005},
#    {"q": "q2", "doc": "a", "rank": 2, "distance": 0.900}]
```

# Result

<!-- req: nearest-result -->
A new dict Object with one row per (query row, neighbour): the non-vector columns of `self`, then
those of `other`, then `rank` (`UInt32`, 1 = closest) and `distance` (`Float64`). Both vector
columns and `aai_id` are dropped — join back on a key column when you need them. A source column
named `rank` or `distance` raises `ValueError`. Rows have no intrinsic order.

<!-- req: nearest-metrics -->
`metric="cosine"` uses ClickHouse `cosineDistance`, `metric="l2"` uses `L2Distance`.

<!-- req: nearest-ties -->
Ties at the `k`-th place keep the `other` rows with the smallest column values, in column order
(`NULL` sorts first), so repeated runs return the same rows.

# Edge cases

<!-- req: nearest-skipped-vectors -->
Pairs that have no distance are skipped: an empty vector on either side, and a zero vector under
`"cosine"` (`NaN`). A query row with no candidates produces no rows.

<!-- req: nearest-fewer-than-k -->
When `other` has fewer than `k` usable rows, every one of them is returned.

Vectors of different lengths fail with ClickHouse's `SIZES_OF_ARRAYS_DONT_MATCH` error.

# Self search

<!-- req: nearest-self-search -->
`objs.nearest(on="vec", k=5)` searches the same Object and skips each row's match with itself; an
identical duplicate row is still a neighbour at distance 0. Every column then exists on both
sides, so `suffixes` defaults to `True` (`title_l`, `title_r`). A View with `limit` / `offset` is copied
first so both sides see the same rows, and every column must be sortable (no `Map`).

```python
movies = await create_object_from_value({"title": ["A", "B", "C"], "vec": [[1.0, 0.0], [0.9, 0.1], [0.0, 1.0]]})
similar = await movies.nearest(on="vec", k=1)
# → A → B, B → A, C → B  (columns: title_l, title_r, rank, distance)
```

Passing the Object explicitly — `movies.nearest(movies, …)` — is a plain search: each row finds
itself at rank 1.

# Limits

`nearest()` is the convenient default for moderate sizes, not a vector database:

- **Exact, brute force**: every query row is compared with every `other` row — about 100× slower
  than an in-RAM NumPy matrix product ([measurements](../../designs/nearest.md#why)).
- **Memory**: ClickHouse holds `other` (the right side of the join) in RAM, plus `k` neighbours
  with their carried columns per query row until the statement ends.
- **One server**: a single `nearest()` runs on one ClickHouse server; workers split tasks, not
  statements.
- **No approximate search**: ClickHouse's vector similarity index serves one constant query
  vector per statement, not a per-row join.

For heavy workloads, run NumPy or FAISS in a Python task on the vectors.

# Distance columns

For a distance between two vectors in the same row, or to one constant vector, use the
`with_cosine_distance` / `with_l2_distance` [domain helpers](views.md#domain-helpers):

```python
pairs.with_cosine_distance("vec_a", "vec_b")     # column vec_a_vec_b_cosine
docs.with_l2_distance("vec", [0.2, 0.8])         # column vec_l2
```
