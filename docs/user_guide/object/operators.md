Operators
---

# Operator Support

All operators work element-wise and create new Object tables. <!-- req: object, operators --> Full scripts:
[Basic Operators](../../examples/basic_operators.md), and [Operator Rules](../../examples/operator_rules.md) for what works and what raises.

- An operator works on an Object with one column, whatever the column is called; `aai_id` does not count. <!-- req: object, operators, one column -->
- With more than one column it raises `ValueError`; pick one with `["col"]`. <!-- req: object, operators, one column, several -->
- `count()` and `count_if()` count rows, so they take any number of columns. <!-- req: object, operators, one column, counting -->
- A Python scalar works on the right of an operator (`obj * 2`). <!-- req: object, operators, scalar right -->
- A Python scalar works on the left of an operator (`2 * obj`). <!-- req: object, operators, scalar left -->
- A Python scalar is inlined into the SQL as a typed literal, never given a table of its own. <!-- req: object, operators, scalar literal -->

## Arithmetic Type Promotion

Result types match ClickHouse's native promotion rules, verified against `SELECT toTypeName()`. <!-- req: object, operators, type promotion -->

The arithmetic operators work on integers and floats, on scalars and element by element on arrays. <!-- req: object, operators, arithmetic -->

??? note "Arithmetic Operators"

    | Python Operator | Description    | ClickHouse Equivalent | Forward Method  | Reverse Method    |
    |-----------------|----------------|-----------------------|-----------------|-------------------|
    | `+`             | Addition       | `+`                   | `__add__`       | `__radd__`        |
    | `-`             | Subtraction    | `-`                   | `__sub__`       | `__rsub__`        |
    | `*`             | Multiplication | `*`                   | `__mul__`       | `__rmul__`        |
    | `/`             | Division       | `/`                   | `__truediv__`   | `__rtruediv__`    |
    | `//`            | Floor Division | `intDiv()`            | `__floordiv__`  | `__rfloordiv__`   |
    | `%`             | Modulo         | `%`                   | `__mod__`       | `__rmod__`        |
    | `**`            | Power          | `power()`             | `__pow__`       | `__rpow__`        |

The comparison operators return 1 where the comparison holds and 0 where it does not. <!-- req: object, operators, comparison -->

??? note "Comparison Operators"

    | Python Operator | Description           | ClickHouse Equivalent | Python Method |
    |-----------------|-----------------------|-----------------------|---------------|
    | `==`            | Equal                 | `=`                   | `__eq__`      |
    | `!=`            | Not Equal             | `!=`                  | `__ne__`      |
    | `<`             | Less Than             | `<`                   | `__lt__`      |
    | `<=`            | Less Than or Equal    | `<=`                  | `__le__`      |
    | `>`             | Greater Than          | `>`                   | `__gt__`      |
    | `>=`            | Greater Than or Equal | `>=`                  | `__ge__`      |

    Comparison operators don't need explicit reverse methods — Python swaps `<`/`>` and `<=`/`>=` automatically (e.g., `5 < obj` becomes `obj > 5`).

The result column of a comparison is always `UInt8`, as in ClickHouse, whatever the operand type. <!-- req: object, operators, comparison, uint8 -->

The bitwise operators combine integers bit by bit. <!-- req: object, operators, bitwise -->

??? note "Bitwise Operators"

    | Python Operator | Description | ClickHouse Equivalent | Forward Method | Reverse Method |
    |-----------------|-------------|-----------------------|----------------|----------------|
    | `&`             | Bitwise AND | `bitAnd()`            | `__and__`      | `__rand__`     |
    | `\|`            | Bitwise OR  | `bitOr()`             | `__or__`       | `__ror__`      |
    | `^`             | Bitwise XOR | `bitXor()`            | `__xor__`      | `__rxor__`     |

## Row Order

Array Objects have no implicit row order: reads return ClickHouse's natural source order, stable within a process but not across runs. A read keeps every value, in no promised order. <!-- req: object, order, undefined -->

For a deterministic order, name the sort column in `data(order_by=...)` or `view(order_by=...)`: <!-- req: object, order, order by -->

```python
obj = await create_object_from_value([3, 1, 2])

await obj.array()                      # → [3, 1, 2] or [1, 2, 3] etc. (undefined)
await obj.array(order_by="value")      # → [1, 2, 3]
await obj.view(order_by="value").array()  # equivalent
```

!!! warning "Cross-table array ops need `order_by`"
    `a + b` between two array Objects from **different tables** raises `TypeError` unless both sides are wrapped with `.view(order_by=...)` — the join uses it as the row-pairing key. <!-- req: object, order, cross table -->

```python
a = await create_object_from_value([1, 2, 3])
b = await create_object_from_value([10, 20, 30])

# a + b   ← TypeError: cross-table op without explicit row order
result = await (a.view(order_by="value") + b.view(order_by="value"))
print(await result.array(order_by="value"))  # → [11, 22, 33]
```

`order_by` can name any column, not only the one you pick, so rows pair by a shared key such as a date. <!-- req: object, order, cross table, any column -->

```python
sales = await create_object_from_value({"day": [2, 1], "amount": [20, 10]})
costs = await create_object_from_value({"day": [1, 2], "amount": [4, 5]})

profit = sales.view(order_by="day")["amount"] - costs.view(order_by="day")["amount"]
print(await profit.array(order_by="value"))  # → [6, 15]
```

Rows pair by position in that order, so both sides need the same days. To match rows by key, use [`join()`](join.md).

Where no pairing is needed, no `order_by` is either:

- Ops over the same rows (`a + a`, `v['x'] + v['y']`) pair without `order_by`. <!-- req: object, order, same rows -->
- An operand with one row [broadcasts](#broadcasting) without `order_by`. <!-- req: object, order, broadcast -->
- Aggregations work without `order_by`. <!-- req: object, order, aggregation -->

Fields of two different Views of one table (e.g. a `with_columns()` View and its source) still need `order_by`. <!-- req: object, order, two views -->

## Broadcasting

When one operand has exactly one row, that row applies to every row of the other.

- It works with the one row on the right (`a - a.mean()`). <!-- req: object, broadcast, right -->
- It works with the one row on the left (`a.max() - a`). <!-- req: object, broadcast, left -->
- Any one-row operand counts: a View whose filter leaves one row does too. <!-- req: object, broadcast, view -->
- Column names need not match; select one column on each side. <!-- req: object, broadcast, column names -->
- `array_map()` and `coalesce()` broadcast the same way. <!-- req: object, broadcast, methods: array_map() and coalesce() broadcast a one-row operand -->
- An operand with no rows does not broadcast. <!-- req: object, broadcast, empty -->

```python
prices = await create_object_from_value([10, 20, 30])

await (prices - prices.mean()).array()  # [-10.0, 0.0, 10.0]
await (prices.max() - prices).array()   # [20, 10, 0]
```

The row count is read when the result is awaited, so both the broadcast and the
`order_by` error show up then, not when the operator is written.

## Aggregation Operators

Reduce an array to one row, so `.scalar()` reads its value.

| Method            | ClickHouse Function | Notes                                            |
|-------------------|---------------------|--------------------------------------------------|
| `.min()`          | `min()`             | <!-- req: object, aggregation, min: min() returns the smallest value --> |
| `.max()`          | `max()`             | <!-- req: object, aggregation, max: max() returns the largest value --> |
| `.sum()`          | `sum()`             | <!-- req: object, aggregation, sum: sum() adds the values --> |
| `.mean()`         | `avg()`             | <!-- req: object, aggregation, mean: mean() averages the values --> |
| `.std()`          | `stddevPop()`       | <!-- req: object, aggregation, std: std() is the population standard deviation --> |
| `.var()`          | `varPop()`          | <!-- req: object, aggregation, var: var() is the population variance --> |
| `.count()`        | `count()`           | <!-- req: object, aggregation, count: count() counts the rows --> |
| `.quantile(q)`    | `quantile(q)()`     | Approximate <!-- req: object, aggregation, quantile: quantile(q) estimates the q quantile --> |
| `.count_if(cond)` | `countIf()`         | One value (str) <!-- req: object, aggregation, count if, one: count_if(str) counts matching rows into one value --> or dict Object (dict of conditions) <!-- req: object, aggregation, count if, many: count_if(dict) counts each condition into a dict Object --> |

## Unique

| Method       | ClickHouse Implementation                  | Notes                |
|--------------|--------------------------------------------|----------------------|
| `.unique()`  | `GROUP BY`                                 | Order not guaranteed <!-- req: object, aggregation, unique: unique() returns each distinct value once, in any order --> |
| `.nunique()` | `SELECT count() FROM (... GROUP BY value)` | Fused count distinct <!-- req: object, aggregation, nunique: nunique() counts distinct values --> |

## String/Regex Operators

Pattern matching on String columns. Each method takes a `str` pattern and returns a [`LazyOperator`](lazy_results.md#lazy-operator-results-a-b-and-asum-are-plans-not-tables) — chainable, and nameable with `.as_(name, scope=...)`:

- A string method plans without touching the database. <!-- req: object, strings, lazy -->
- String methods chain, and each stage stays lazy until the outer `await`. <!-- req: object, strings, chain -->
- `.as_(name)` names the result table. <!-- req: object, strings, as -->

| Method           | ClickHouse Function           | Result Type | Description                   |
|------------------|-------------------------------|-------------|-------------------------------|
| `.match(p)`      | `match(val, p)`               | UInt8       | RE2 regex match (0 or 1) <!-- req: object, strings, match: match() is 1 where the RE2 regex matches, else 0 --> |
| `.like(p)`       | `val LIKE p`                  | UInt8       | SQL LIKE (`%`, `_` wildcards) <!-- req: object, strings, like: like() is 1 where SQL LIKE matches, with % and _ wildcards --> |
| `.ilike(p)`      | `val ILIKE p`                 | UInt8       | Case-insensitive LIKE <!-- req: object, strings, ilike: ilike() is LIKE ignoring case --> |
| `.extract(p)`    | `extract(val, p)`             | String      | Extract first capture group <!-- req: object, strings, extract: extract() returns the first capture group --> |
| `.replace(p, r)` | `replaceRegexpAll(val, p, r)` | String      | Replace all regex matches <!-- req: object, strings, replace: replace() replaces every regex match --> |

```python
obj = await create_object_from_value(["apple", "banana", "avocado"])

await obj.match("^a").array()                                   # [1, 0, 1]
hits = await obj.like("a%").as_("hits")                        # t_hits_<id>
count = await obj.extract("(an)").match("^an$").sum().scalar()   # 1 — chain stays lazy
```

ClickHouse uses RE2 regex syntax (no lookaheads/lookbehinds).

## Membership Operator: `isin()`

`.isin(other)` returns a `LazyOperator` UInt8 mask computed as
`value IN (SELECT value FROM other_table)` — all data stays in the database.

- The mask is 1 where the value is in `other`, an `Object`, and 0 elsewhere. <!-- req: object, isin, object -->
- `other` may be a Python `list`. <!-- req: object, isin, list -->
- `isin()` works on a selected column of a dict Object. <!-- req: object, isin, column -->
- The mask can be aggregated: its `sum()` counts the matches. <!-- req: object, isin, sum -->

```python
obj = await create_object_from_value(["a", "b", "c", "d"])
allowed = await create_object_from_value(["a", "c"])
await obj.isin(allowed).array()          # [1, 0, 1, 0]

# Also works with a plain Python list, and chains into an aggregation
await obj.isin(["a", "c"]).sum().scalar()  # 2

# Works on dict column selection
obj = await create_object_from_value({"category": ["a", "b", "c"], "val": [1, 2, 3]})
mask = await obj["category"].isin(allowed)
```

- A Python list is inlined as literals (`arrayJoin([...])`) rather than loaded into a table. <!-- req: object, isin, list, literals -->
- A list longer than `LITERAL_LIST_MAX` (1000) goes through a table and gives the same mask. <!-- req: object, isin, list, long -->

Runnable examples: `examples/isin.py`.

## Unary Transform Operators

Apply a ClickHouse function element-wise to the value column, returning a new Object — the Object-level counterparts of the View [Domain Helpers](views.md#domain-helpers).

| Method          | ClickHouse Function | Result Type | Category  |
|-----------------|---------------------|-------------|-----------|
| `.year()`       | `toYear()`          | UInt16      | Date/time <!-- req: object, transforms, year: year() returns the year --> |
| `.month()`      | `toMonth()`         | UInt8       | Date/time <!-- req: object, transforms, month: month() returns the month number --> |
| `.day_of_week()`| `toDayOfWeek()`     | UInt8       | Date/time <!-- req: object, transforms, day of week: day_of_week() returns 1 for Monday to 7 for Sunday --> |
| `.lower()`      | `lower()`           | String      | String <!-- req: object, transforms, lower: lower() lowercases --> |
| `.upper()`      | `upper()`           | String      | String <!-- req: object, transforms, upper: upper() uppercases --> |
| `.length()`     | `length()`          | UInt64      | String <!-- req: object, transforms, length: length() returns the string length --> |
| `.trim()`       | `trimBoth()`        | String      | String <!-- req: object, transforms, trim: trim() strips spaces from both ends --> |
| `.abs()`        | `abs()`             | Float64     | Math <!-- req: object, transforms, abs: abs() returns the absolute value as a float --> |
| `.log2()`       | `log2()`            | Float64     | Math <!-- req: object, transforms, log2: log2() returns the base-2 logarithm --> |
| `.sqrt()`       | `sqrt()`            | Float64     | Math <!-- req: object, transforms, sqrt: sqrt() returns the square root --> |

Results chain with any operator (e.g., `await obj.year().unique()`). <!-- req: object, transforms, chain --> Runnable examples: `examples/transforms.py`.

## Group By Operations

Pandas-style two-step: `obj.group_by('key')` returns a `GroupByQuery`, then `.sum('col')` etc.

| Method                       | Description                       | Result Column Type                     |
|------------------------------|-----------------------------------|----------------------------------------|
| `.sum(col)`                  | Sum per group                     | Preserves int types, Float64 for float <!-- req: object, group by, sum: group_by().sum() sums each group --> |
| `.mean(col)`                 | Average per group                 | Float64 <!-- req: object, group by, mean: group_by().mean() averages each group --> |
| `.min(col)`                  | Minimum per group                 | Preserves source type <!-- req: object, group by, min: group_by().min() takes each group's minimum and keeps the source type --> |
| `.max(col)`                  | Maximum per group                 | Preserves source type <!-- req: object, group by, max: group_by().max() takes each group's maximum and keeps the source type --> |
| `.count()`                   | Count rows per group              | UInt64 (column named `_count`) <!-- req: object, group by, count: group_by().count() counts each group's rows into _count --> |
| `.std(col)`                  | Standard deviation per group      | Float64 <!-- req: object, group by, std: group_by().std() returns each group's Float64 standard deviation --> |
| `.var(col)`                  | Variance per group                | Float64 <!-- req: object, group by, var: group_by().var() returns each group's Float64 variance --> |
| `.any(col)`                  | Arbitrary non-NULL per group      | Preserves source type <!-- req: object, group by, any: group_by().any() picks one non-NULL value per group --> |
| `.group_array_distinct(col)` | Distinct values → Array per group | `Array(T)` where T is source type <!-- req: object, group by, distinct array: group_array_distinct() collects each group's distinct values into an array --> |
| `.agg({col: op})`            | Multiple aggregations             | Per-function type rules <!-- req: object, group by, agg: agg() computes several aggregations at once --> |

**`agg()` spec formats** — each dict value accepts three forms, mixable in one call: <!-- req: object, group by, agg, mixed -->

| Form                       | Example                                                              | Behavior                              |
|----------------------------|----------------------------------------------------------------------|---------------------------------------|
| `str`                      | `{'amount': GB_SUM}`                                                 | Alias = column name (backward compat) <!-- req: object, group by, agg, op: a plain op keeps the column's name --> |
| `Agg(op, alias)`           | `{'amount': Agg(GB_SUM, 'total')}`                                   | Single op with explicit alias <!-- req: object, group by, agg, alias: Agg(op, alias) names the result column --> |
| `[Agg(op, alias), ...]`    | `{'amount': [Agg(GB_SUM, 'amt_sum'), Agg(GB_MEAN, 'amt_avg')]}`      | Multiple ops on the same column <!-- req: object, group by, agg, list: a list of Agg computes several aggregations of one column --> |

- `group_by()` takes several keys and returns one row per combination. <!-- req: object, group by, many keys -->
- Grouping a View reads only the rows the View keeps. <!-- req: object, group by, view -->
- The result is a normal dict Object. <!-- req: object, group by, dict -->
- `.having()` keeps the groups whose aggregate meets the condition. <!-- req: object, group by, having -->
- Chained `.having()` calls combine with AND. <!-- req: object, group by, having, and -->
- `.or_having()` adds a condition with OR. <!-- req: object, group by, having, or -->
- `.or_having()` without a prior `.having()` raises `ValueError`. <!-- req: object, group by, having, or first -->

See `examples/group_by.py`.

**Known gap**: No `Array(T)` column support — `groupArray()`, `groupUniqArray()`, per-group concat not available.

## Memory/Disk Settings

For large datasets, ClickHouse can spill to disk via `max_bytes_before_external_sort`, `max_bytes_in_join`, `join_algorithm`.
