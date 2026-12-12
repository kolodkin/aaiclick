Nearest Neighbours
---

# nearest()

`self.nearest(other, on="vec", k=5, metric="cosine")` finds, for each row of `self`, the `k` rows of
`other` whose vector column is closest — exact k-nearest-neighbour search. Runnable script:
[Examples: Nearest Neighbours](../../examples/nearest.md).

| Use case               | `self`           | `other`           | Then                              |
|------------------------|------------------|-------------------|-----------------------------------|
| Retrieval / RAG        | questions        | document chunks   | feed the top `k` chunks to an LLM |
| Recommendation         | users            | items             | show the top `k` items            |
| Entity matching        | new records      | known records     | link when `distance` is small     |
| Classification by vote | unlabelled items | labelled examples | `group_by` the item and label     |
| Similar items          | items            | omitted           | see [Self search](#self-search)   |

Either side may be a View: its `where` / `limit` pick the query rows or the candidates. `suffixes`,
`name` and `scope` work as in [`join()`](join.md).

<!-- req: nearest-arguments -->
`ValueError`, before any SQL runs, when `on` is missing or not `Array(Float32)` / `Array(Float64)`
on either side, `k` is outside 1 to 16,777,215, `metric` is not `"cosine"` or `"l2"`, the query
side has no column besides the vector, or a carried column starts with `__`.

# Result

<!-- req: nearest-result -->
A dict Object, one row per (query row, neighbour): the non-vector columns of `self`, then those of
`other`, then `rank` (`UInt32`, 1 = closest) and `distance` (`Float64`). Vector columns and
`aai_id` are dropped. A source column named `rank` or `distance` raises `ValueError`. Rows have no
intrinsic order.

<!-- req: nearest-metrics -->
`"cosine"` is ClickHouse `cosineDistance` (`1 - cos θ`), `"l2"` is `L2Distance`.

<!-- req: nearest-ties -->
Ties at the `k`-th place keep the `other` rows with the smallest column values, in column order
(`NULL` first), so repeated runs return the same rows.

<!-- req: nearest-skipped-vectors -->
Pairs with no distance are skipped: an empty vector on either side, or a zero vector under
`"cosine"`. A query row with no candidates produces no rows.

<!-- req: nearest-fewer-than-k -->
When `other` has fewer than `k` usable rows, all of them are returned. Vectors of different lengths
fail with ClickHouse's `SIZES_OF_ARRAYS_DONT_MATCH`.

# Self search

<!-- req: nearest-self-search -->
With `other` omitted, `self` is searched and each row's match with itself is skipped; an identical
duplicate row is still a neighbour at distance 0. `suffixes` defaults to `True` (`title_l`,
`title_r`). A View with `limit` / `offset` is copied first, and every column must be sortable (no
`Map`). Passing the Object explicitly, `movies.nearest(movies, …)`, is a plain search: each row
finds itself at rank 1.

# Limits

The convenient default for moderate sizes, not a vector database:

- **Brute force**: every query row meets every `other` row — about 100× slower than an in-RAM
  NumPy matrix product ([measurements](../../designs/nearest.md#why)).
- **Memory**: `other` stays in RAM, plus `k` neighbours per query row until the statement ends.
- **One server**: workers split tasks, not statements.
- **No approximate search**: ClickHouse's vector index serves one constant query vector, not a
  per-row join.

For heavy workloads, run NumPy or FAISS in a Python task.

For a distance within one row, or to one constant vector, use the `with_cosine_distance` /
`with_l2_distance` [domain helpers](views.md#domain-helpers).
