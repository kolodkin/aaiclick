Join
---

# join()

Joins two Objects on one or more key columns into a new dict Object. <!-- req: object, join -->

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

Exactly one of `{on}` or `{left_on, right_on}` must be set, except `how="cross"` which forbids all three. Anything else raises `ValueError`. <!-- req: object, join, arguments: a wrong mix of on, left_on, right_on and how raises ValueError -->

A key that a side does not have raises `ValueError`. <!-- req: object, join, missing key -->

## Join types

| `how`    | ClickHouse keyword | Left cols nullable? | Right cols nullable? |
|----------|--------------------|---------------------|----------------------|
| `inner`  | `INNER JOIN`       | no                  | no <!-- req: object, join, how, inner: an inner join keeps the matching rows --> |
| `left`   | `LEFT JOIN`        | no                  | yes (promoted) <!-- req: object, join, how, left: a left join keeps every left row, with NULL where the right has no match --> |
| `right`  | `RIGHT JOIN`       | yes (promoted)      | no <!-- req: object, join, how, right: a right join keeps every right row, with NULL where the left has no match --> |
| `full`   | `FULL OUTER JOIN`  | yes (promoted)      | yes (promoted) <!-- req: object, join, how, full: a full join keeps every row of both sides, with NULL where the other has no match --> |
| `cross`  | `CROSS JOIN`       | no                  | no <!-- req: object, join, how, cross: a cross join pairs every left row with every right row --> |

Outer-join SQL is emitted with `SETTINGS join_use_nulls = 1` so misses materialize as `NULL` instead of the outer-side type's default. <!-- req: object, join, how, nullable: the columns an outer join may leave empty become Nullable -->

## Column semantics

- **Key dedup**: under `on=` the key appears once under its original name. <!-- req: object, join, keys, on -->
- Under `left_on`/`right_on` both key columns survive. <!-- req: object, join, keys, left on -->
- `FULL` joins with `on=` coalesce the merged key across sides. <!-- req: object, join, keys, full -->
- **Collisions**: non-key columns on both sides raise `ValueError` when `suffixes` is `None` / `False` (default). <!-- req: object, join, collision, no suffixes -->
- `suffixes=True` means `("_l", "_r")`; a tuple like `("_x", "_y")` picks custom ones. <!-- req: object, join, collision, suffixes: suffixes rename the colliding columns of both sides -->
- Both sides get a suffix — empty suffixes are rejected. <!-- req: object, join, collision, empty suffix -->
- **Key types**: compared via the same type-compatibility rule as `concat` (`String` ↔ `FixedString` OK, `String` ↔ `Int64` not). <!-- req: object, join, key types: incompatible key types raise ValueError, integer widths mix -->
- **LowCardinality / Array**: preserved; `LowCardinality(String)` on the outer side becomes `LowCardinality(Nullable(String))`. <!-- req: object, join, low cardinality: a LowCardinality column stays LowCardinality --> Join keys themselves must be scalar.
- **Order**: none intrinsic — pass `data(order_by=...)` or `.view(order_by=...)`. <!-- req: object, join, order: a join result is ordered by data(order_by=...) or view(order_by=...) -->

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
