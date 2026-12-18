Lineage
---

Wire contract for the lineage primitives: `aaiclick/internal_api/lineage.py`. MCP only: the calling agent composes them, so there is no CLI verb or REST route.

# Verbs

| CLI | Internal API                                                  | REST (under `/api/v0`) | MCP tool         | UI view |
|-----|---------------------------------------------------------------|------------------------|------------------|---------|
| —   | `oplog_subgraph(target_table, direction, max_depth)`          | —                      | `lineage_graph`  | —       |
| —   | `list_graph_nodes(target_table, direction, max_depth)`        | —                      | `lineage_nodes`  | —       |
| —   | `get_table_schema(table, target_table, direction, max_depth)` | —                      | `lineage_schema` | —       |
| —   | `query_table(sql, target_table, row_limit, direction)`        | —                      | `lineage_query`  | —       |

# View Models

| Models                       | Defined in                        |
|------------------------------|-----------------------------------|
| `OplogGraph`, `GraphNode`    | `aaiclick/oplog/lineage.py`       |
| `QueryResult`, `TableSchema` | `aaiclick/oplog/query_sandbox.py` |

# Errors

| Error      | Raised by |
|------------|-----------|
| `NotFound` | `lineage` |
| `Invalid`  | `lineage` |

Shapes, pagination and the error-to-status mapping: [Contracts](../contracts.md).

# See Also

- User guide: [Lineage](../../user_guide/lineage.md)
- Design: [Lineage](../../designs/lineage.md), [Oplog](../../designs/oplog.md)
