Lazy Results
---

# Lazy Operator Results (`a + b` and `a.sum()` are Plans, not Tables)

Every value-column operator returns a `LazyOperator` — an `Object` subclass that captures the plan (`lhs`, `rhs`, `operator`, precomputed result schema) without touching ClickHouse. `CREATE TABLE` + `INSERT INTO ... SELECT` run when it is awaited. <!-- req: object, lazy: an operator returns a LazyOperator, a plan that touches ClickHouse only when awaited -->

| Family            | Methods                                                                                                                     |
|-------------------|-----------------------------------------------------------------------------------------------------------------------------|
| Binary            | `+`, `-`, `*`, `/`, `//`, `%`, `**`, `==`, `!=`, `<`, `<=`, `>`, `>=`, `&`, `\|`, `^` <!-- req: object, lazy, binary: a binary operator returns a LazyOperator --> |
| Aggregation       | `.min()`, `.max()`, `.sum()`, `.mean()`, `.std()`, `.var()`, `.count()`, `.count_if()`, `.quantile()`, `.unique()`, `.nunique()` <!-- req: object, lazy, aggregation: an aggregation returns a LazyOperator --> |
| Unary transform   | `.year()`, `.month()`, `.day_of_week()`, `.lower()`, `.upper()`, `.length()`, `.trim()`, `.abs()`, `.log2()`, `.sqrt()` <!-- req: object, lazy, transform: a unary transform returns a LazyOperator --> |
| String / regex    | `.match()`, `.like()`, `.ilike()`, `.extract()`, `.replace()` <!-- req: object, lazy, strings: a string or regex method returns a LazyOperator --> |
| Membership / null | `.isin()`, `.is_null()`, `.is_not_null()`, `.coalesce()` <!-- req: object, lazy, membership: a membership or null method returns a LazyOperator --> |
| Element-wise      | `.array_map()` <!-- req: object, lazy, array map: array_map() returns a LazyOperator --> |

```python
# 1. Build a plan — pure Python, no DB call
plan = a + b                                       # LazyOperator (no table yet)
total = a.sum()                                    # also a LazyOperator

# 2. Read rows — async methods auto-materialize
rows = await (a + b).data()                        # creates t_<id>, reads rows
value = await a.sum().data()                       # one await — materialize + read

# 3. Get the materialized Object (for .table, legacy APIs, etc.)
obj = await (a + b)                                # table = t_<id>
total_obj = await a.sum()                          # table = t_<id> with one row

# 4. Control the table name — use .as_()
revenue = await (prices * quantities).as_("revenue")            # t_revenue_<id>
daily_total = await orders.sum().as_("daily_total")             # t_daily_total_<id>

# 5. Persist beyond the current context
daily = await (sales + bonuses).as_("daily", scope="job")       # j_<job_id>_daily
yearly = await orders.sum().as_("yearly", scope="global")       # p_yearly
```

`await` is only needed to get the materialized `Object` back — to read `.table`, hand it to an eager API, etc. Reading rows or chaining operators (`(a + b) + c`, `obj.abs().sum()`) needs no `await` of the intermediate:

- `.data()` materializes the plan and returns its rows. <!-- req: object, lazy, read, data -->
- `.markdown()` materializes the plan and renders it. <!-- req: object, lazy, read, markdown -->
- `.result()` materializes the plan and returns the `Object`. <!-- req: object, lazy, read, result -->

## `.as_(name, scope=...)`

Names the result table and chooses its lifetime — see
[Scopes](../object_context.md#scopes-temp-temp_named-job-global) for both:

- Without `.as_()` the result is an unnamed `temp` table. <!-- req: object, lazy, as, none -->
- `.as_(name)` gives a `temp_named` table, `t_<name>_<id>`. <!-- req: object, lazy, as, temp named -->
- `.as_(name, scope="job")` gives a job table, `j_<job_id>_<name>`. <!-- req: object, lazy, as, job -->
- `.as_(name, scope="global")` gives a global table, `p_<name>`. <!-- req: object, lazy, as, global -->
- `.as_()` returns a new `LazyOperator`; the receiver stays unnamed. <!-- req: object, lazy, as, immutable -->

## `name` / `scope` on always-materializing ops

Some operations always create a new table, so they take the same `name` /
`scope` kwargs as `.as_()` directly:

- `.copy(name=..., scope=...)` names the copy. <!-- req: object, scope, eager name, copy -->
- `.concat(..., name=..., scope=...)` names the concatenation. <!-- req: object, scope, eager name, concat -->
- `.join(..., name=..., scope=...)` names the join result. <!-- req: object, scope, eager name, join -->
- Every `GroupByQuery` aggregation (`.sum()`, `.mean()`, `.min()`, `.max()`,
  `.count()`, `.std()`, `.var()`, `.any()`, `.group_array_distinct()`,
  `.agg()`) names its result the same way. <!-- req: object, scope, eager name, group by -->

```python
enriched = await a.join(b, on="user_id", name="enriched", scope="job")
# → j_<job_id>_enriched

totals = await orders.group_by("category").sum("amount", name="totals", scope="global")
# → p_totals
```

On a `LazyOperator` they forward to the materialized delegate:

- `(a + b).copy(name=..., scope=...)` names the copy. <!-- req: object, lazy, eager name, copy -->
- `(a + b).join(b, name=...)` names the join result. <!-- req: object, lazy, eager name, join -->

## Invariants

- **No DB writes until awaited.** Creating a `LazyOperator` is pure-Python. A lazy that's never awaited never creates a table. <!-- req: object, lazy, no write -->
- **Sync `.table` raises pre-materialize.** Reading `.table` (or any property derived from it — `.scope`, `.persistent`, `.order_by`) on an unawaited LazyOperator raises `RuntimeError`. <!-- req: object, lazy, no table -->
- **The schema is known before the await**, and the materialized result has the same one. <!-- req: object, lazy, schema --> The exception is `aai_id`: it is left out when only the [broadcast](operators.md#broadcasting) row has it.
- **Re-await is idempotent (single-task).** Sequential awaits of the same lazy produce one table. <!-- req: object, lazy, re-await -->

## Chained operators

`(a + b) + c` builds a tree of plans: <!-- req: object, lazy, chain, operators -->

```
LazyOperator(op="+", lhs=LazyOperator(op="+", lhs=a, rhs=b), rhs=c)
```

Each awaited node materializes into its own table — no fusion. `await ((a + b) + c).as_("outer")` writes **two** tables: an unnamed temp for the inner `a + b` and a `t_outer_<id>` for the outer. A LazyOperator that's been materialized once is reused if it appears in multiple expressions.

Aggregations and unary transforms stack the same way. <!-- req: object, lazy, chain, aggregation --> `obj.abs().sum()` builds:

```
LazyOperator(op="sum", lhs=LazyOperator(op="abs", lhs=obj, rhs=None), rhs=None)
```

`.as_()` on a chain names the outermost result. <!-- req: object, lazy, chain, as -->
`await (a + b).sum().as_("total", scope="job")` writes one unnamed temp for the inner `+` and `j_<job_id>_total` for the outer `sum` — aggregations always materialize their input first.

## Avoid: concurrent await of the same instance

`asyncio.gather(lazy.data(), lazy.data())` races: both tasks start before either has materialized, so both materialize. <!-- req: object, lazy, concurrent await: two concurrent awaits of one plan materialize it twice, into two tables --> The result is two tables (the second wins the cache slot; the first is orphaned and dropped via refcount cleanup). To share a result across tasks, `await` once and share the returned `Object`.
