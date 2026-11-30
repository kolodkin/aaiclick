Join
---

# join()

Joins two Objects on one or more key columns into a new dict Object.

```python
async def join(
    self,
    other: Object,
    *,
    on: str | list[str] | None = None,
    left_on: str | list[str] | None = None,
    right_on: str | list[str] | None = None,
    how: Literal["inner", "left", "right", "full", "cross"] = "inner",
    suffixes: tuple[str, str] | None = None,
) -> Object
```

| Argument   | Purpose                                                                          |
|------------|----------------------------------------------------------------------------------|
| `other`    | Right-hand Object.                                                               |
| `on`       | Key column name(s) present under the same name in both Objects.                  |
| `left_on`  | Left-side key(s) when names differ. Requires matching-length `right_on`.         |
| `right_on` | Right-side key(s) when names differ.                                             |
| `how`      | Join type. Default `"inner"`.                                                    |
| `suffixes` | Suffixes for non-key column collisions — see [Column semantics](#column-semantics). |

<!-- req: join-key-arguments -->
Exactly one of `{on}` or `{left_on, right_on}` must be set, except `how="cross"` which forbids all three.

## Join types

<!-- req: join-types -->
| `how`    | ClickHouse keyword | Left cols nullable? | Right cols nullable? |
|----------|--------------------|---------------------|----------------------|
| `inner`  | `INNER JOIN`       | no                  | no                   |
| `left`   | `LEFT JOIN`        | no                  | yes (promoted)       |
| `right`  | `RIGHT JOIN`       | yes (promoted)      | no                   |
| `full`   | `FULL OUTER JOIN`  | yes (promoted)      | yes (promoted)       |
| `cross`  | `CROSS JOIN`       | no                  | no                   |

Outer-join SQL is emitted with `SETTINGS join_use_nulls = 1` so misses materialize as `NULL` instead of the outer-side type's default.

## Column semantics

<!-- req: join-key-dedup -->
- **Key dedup**: under `on=` the key appears once under its original name; under `left_on`/`right_on` both key columns survive. `FULL` joins with `on=` coalesce the merged key across sides.
<!-- req: join-collisions -->
- **Collisions**: non-key columns on both sides raise `ValueError` when `suffixes` is `None` / `False` (default). `suffixes=True` means `("_l", "_r")`; a tuple like `("_x", "_y")` picks custom ones. Both sides get a suffix — empty suffixes are rejected.
<!-- req: join-key-types -->
- **Key types**: compared via the same type-compatibility rule as `concat` (`String` ↔ `FixedString` OK, `String` ↔ `Int64` not).
<!-- req: join-low-cardinality -->
- **LowCardinality / Array**: preserved; `LowCardinality(String)` on the outer side becomes `LowCardinality(Nullable(String))`. Join keys themselves must be scalar.
<!-- req: join-order -->
- **Order**: none intrinsic — pass `data(order_by=...)` or `.view(order_by=...)`.

## Examples

```python
# Inner join on a shared key
users  = await create_object_from_value({"id":  [1, 2, 3], "name": ["A", "B", "C"]})
orders = await create_object_from_value({"id":  [1, 1, 4], "total": [9.5, 14.0, 2.0]})

joined = await users.join(orders, on="id")
await joined.data(orient="records")
# → [{"id": 1, "name": "A", "total": 9.5}, {"id": 1, "name": "A", "total": 14.0}]

# Left join — unmatched rows keep left, right columns become NULL
enriched = await users.join(orders, on="id", how="left")
# → rows for id=2, 3 have total=None; schema marks 'total' Nullable(Float64)

# left_on / right_on when key names differ — both keys survive
orders2 = await create_object_from_value({"user_id": [1, 2], "total": [9.5, 3.0]})
await users.join(orders2, left_on="id", right_on="user_id")
# → rows include both 'id' and 'user_id'

# Suffixes on non-key collision — True picks the default ("_l", "_r")
a = await create_object_from_value({"id": [1, 2], "score": [10, 20]})
b = await create_object_from_value({"id": [1, 2], "score": [99, 88]})
merged = await a.join(b, on="id", suffixes=True)
# → columns: id, score_l, score_r

# Or supply a custom tuple:
merged = await a.join(b, on="id", suffixes=("_old", "_new"))

# Cross join — Cartesian product
colors = await create_object_from_value({"c": ["red", "blue"]})
sizes  = await create_object_from_value({"s": ["S", "M"]})
skus   = await colors.join(sizes, how="cross")  # 4 rows
```
