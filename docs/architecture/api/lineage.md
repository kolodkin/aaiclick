Lineage
---

Wire contract for the lineage primitives: `aaiclick/internal_api/lineage.py`. MCP only.

# Verbs

<!-- req: verbs -->
Every REST route, MCP tool and CLI command of the subject has one row.

| CLI | Internal API                                                  | REST (under `/api/v0`) | MCP tool         | UI view |
|-----|---------------------------------------------------------------|------------------------|------------------|---------|
| —   | `oplog_subgraph(target_table, direction, max_depth)`          | —                      | `lineage_graph`  | —       |
| —   | `list_graph_nodes(target_table, direction, max_depth)`        | —                      | `lineage_nodes`  | —       |
| —   | `get_table_schema(table, target_table, direction, max_depth)` | —                      | `lineage_schema` | —       |
| —   | `query_table(sql, target_table, row_limit, direction)`        | —                      | `lineage_query`  | —       |

# See Also

- User guide: [Lineage](../../user_guide/lineage.md)
- Design: [Lineage](../../designs/lineage.md), [Oplog](../../designs/oplog.md)
- Shared rules: [Contracts](../contracts.md)
