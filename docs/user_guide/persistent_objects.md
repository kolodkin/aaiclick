Persistent Objects
---

An Object created with `scope="job"` or `scope="global"` outlives the context
that made it; table names and lifetimes are in
[Scopes](object_context.md#scopes-temp-temp_named-job-global). This page covers
reopening, listing and removing them. To read their rows from outside a job,
see [Query an object](dashboards.md#query-an-object).

# Names

<!-- req: object-name-rule -->
A persistent name is letters, digits and `_`, not starting with a digit, at
most 128 characters. Any other name raises `ValueError` when the Object is
created.

# Reopen

<!-- req: open-object -->
`open_object(name, scope=...)` returns the Object with its schema loaded.
`scope` is `"job"` (default: the active job's object) or `"global"`. A name
that does not exist raises `RuntimeError`.

```python
from aaiclick import create_object_from_value, open_object

await create_object_from_value({"id": [1, 2]}, name="catalog", scope="global")

# later, in any job
catalog = await open_object("catalog", scope="global")
```

# List, inspect and delete

<!-- req: manage-objects -->
Global objects are listed with their row count, size and creation time; `get`
adds the schema. Pass a job (id, or name for its latest run) to see that job's
objects instead.

=== "Python"

    ```python
    from datetime import datetime

    from aaiclick import delete_persistent_object, delete_persistent_objects, list_persistent_objects

    names = await list_persistent_objects()
    await delete_persistent_object("catalog", scope="global")
    dropped = await delete_persistent_objects(before=datetime(2026, 1, 1))
    ```

=== "CLI"

    ```bash
    python -m aaiclick data list [--prefix sales_] [--job <ref>]
    python -m aaiclick data get catalog [--job <ref>]
    python -m aaiclick data delete catalog
    python -m aaiclick data purge [--after 2026-01-01] [--before 2026-02-01]
    ```

=== "REST"

    ```bash
    curl "http://127.0.0.1:5255/api/v0/objects?prefix=sales_"
    curl http://127.0.0.1:5255/api/v0/objects/catalog
    curl -X DELETE http://127.0.0.1:5255/api/v0/objects/catalog
    curl -X POST http://127.0.0.1:5255/api/v0/objects:purge \
      -H "Content-Type: application/json" -d '{"before": "2026-02-01T00:00:00Z"}'
    ```

The [MCP server](interfaces/mcp.md#tools) exposes the same operations. Delete and purge
remove global objects and need the admin role in distributed mode.

!!! warning "Delete and purge cannot be undone"
    <!-- req: purge-needs-time-filter -->
    The table is dropped at once. Purge refuses to run without `after` or
    `before`, so it never drops everything by accident.
