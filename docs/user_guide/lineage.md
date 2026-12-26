Lineage
---

The [MCP server](mcp.md) exposes the operation log and a read-only SQL sandbox over it, so
your coding agent — Claude Code, Codex, any MCP client — can answer *how did
this value get here?* against the live tables.

# What is recorded

Every Object operation — creation, operators, aggregations, `group_by`,
`concat`, `insert`, `copy` — is appended to an operation log in ClickHouse
with its SQL template, input tables and the job, task and run that produced
it. <!-- req: lineage, log, record: each operation on an object is recorded with the job, task and run that did it --> Records live as long as their job: the background worker deletes them,
with the job's tables, [`AAICLICK_JOB_TTL_DAYS`](environment.md#jobs-and-tasks)
days after the job completes.

# Tools

| Tool                                  | Purpose                                                                                        |
|---------------------------------------|------------------------------------------------------------------------------------------------|
| `lineage_graph(target_table)`         | The operation graph behind a table — each node carries its rendered `sql_template` <!-- req: lineage, tools, graph: lineage_graph shows the operations behind a table --> |
| `lineage_nodes(target_table)`         | Every table in that graph with its kind (input / intermediate / target) and whether it is live <!-- req: lineage, tools, nodes: lineage_nodes lists every table in the graph and its kind --> |
| `lineage_schema(table, target_table)` | Columns and types for one table in the graph <!-- req: lineage, tools, schema: lineage_schema gives the columns of a table in the graph --> |
| `lineage_query(sql, target_table)`    | A read-only, row-capped `SELECT` scoped to the graph <!-- req: lineage, tools, rows: lineage_query returns rows of a table in the graph, up to a limit --> |

All four take `direction` (`"backward"` default, or `"forward"`) and
`max_depth`. <!-- req: lineage, tools, direction: the tools look backward or forward, up to a depth --> The server's [skill](mcp.md#tools) gives the agent the triage order: graph SQL first, `lineage_nodes` for dropped
tables, `lineage_schema` before any query, `lineage_query` rows as evidence. <!-- req: lineage, tools, skill: the server gives the agent a skill that explains the order of the tools -->

!!! warning "`lineage_query` reaches only the target's lineage"
    The scope is resolved server-side from `target_table`; a SQL string
    naming any other table, a table function, or a `SETTINGS` clause is
    rejected. <!-- req: lineage, query, scope: a query may read only the tables in the lineage of its target --> Write a CTE as a subquery in `FROM`, and use
    `has(column, value)` rather than `IN` for an array column.

A table that `lineage_nodes` reports as `live: false` was cleaned up
after the run. <!-- req: lineage, tools, nodes, dropped: a table that was cleaned up is marked as not live --> Re-run the job with `preservation_mode="FULL"` (`run_job`,
an admin tool — a [read-scoped token](mcp.md#connect-an-agent) cannot call it) and query the
new run's tables.

# Ask the agent

[Connect the agent](mcp.md#connect-an-agent), then ask, for example:
*"Why is `p_revenue` negative for vendor MS-001? Use the aaiclick lineage
tools."*
