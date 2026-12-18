Objects
---

Wire contract for objects, queries and dashboards: `aaiclick/internal_api/objects.py` and `viewer.py`.

# Verbs

<!-- req: verbs -->
Every REST route, MCP tool and CLI command of the subject has one row.

## Objects

| CLI                  | Internal API             | REST (under `/api/v0`)   | MCP tool        | UI view                                     |
|----------------------|--------------------------|--------------------------|-----------------|---------------------------------------------|
| `data list`          | `list_objects(filter)`   | `GET /objects`           | `list_objects`  | `@data`                                     |
| `data get <name>`    | `get_object(name, job)`  | `GET /objects/{name}`    | `get_object`    | `@data <object>`, `@job` / `@task` data tab |
| `data delete <name>` | `delete_object(name)`    | `DELETE /objects/{name}` | `delete_object` | —                                           |
| `data purge`         | `purge_objects(request)` | `POST /objects:purge`    | `purge_objects` | —                                           |

## Queries

| CLI                    | Internal API                   | REST (under `/api/v0`)    | MCP tool       | UI view                                     |
|------------------------|--------------------------------|---------------------------|----------------|---------------------------------------------|
| `data query <object>`  | `query_object(request)`        | `POST /viewer/query`      | `query_object` | `@data <object>`, `@job` / `@task` data tab |
| `data export <object>` | `export_object_bytes(request)` | —                         | —              | —                                           |
| —                      | `run_queries(request)`         | `POST /viewer/runqueries` | `run_queries`  | `@dashboard <name>`                         |

- `POST /viewer/query` answers through `query_object_bytes`, the same read serialised in the requested format; the CLI and MCP take the typed `ObjectQueryResult`.

## Dashboards

| CLI                             | Internal API                | REST (under `/api/v0`)               | MCP tool           | UI view             |
|---------------------------------|-----------------------------|--------------------------------------|--------------------|---------------------|
| `view dashboards list`          | `list_dashboards()`         | `GET /viewer/dashboards`             | `list_dashboards`  | `@dashboard`        |
| `view dashboards get <name>`    | `get_dashboard(name)`       | `GET /viewer/dashboards/{name}`      | `get_dashboard`    | `@dashboard <name>` |
| `view dashboards save <name>`   | `save_dashboard(dashboard)` | `PUT /viewer/dashboards/{name}`      | `save_dashboard`   | —                   |
| `view dashboards delete <name>` | `delete_dashboard(name)`    | `DELETE /viewer/dashboards/{name}`   | `delete_dashboard` | —                   |
| `view dashboards run <name>`    | `run_dashboard(name)`       | `POST /viewer/dashboards/{name}:run` | `run_dashboard`    | —                   |

# See Also

- User guide: [Persistent Objects](../../user_guide/persistent_objects.md), [Queries and Dashboards](../../user_guide/dashboards.md), [Export](../../user_guide/object/export.md)
- Design: [Viewer](../../designs/viewer.md), [Export](../../designs/export.md)
- Shared rules: [Contracts](../contracts.md)
