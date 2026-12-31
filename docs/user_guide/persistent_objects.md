Persistent Objects
---

An Object created with `scope="job"` or `scope="global"` outlives the context
that made it; table names and lifetimes are in
[Scopes](object_context.md#scopes-temp-temp_named-job-global). This page covers
reopening, listing and removing them. To read their rows from outside a job,
see [Query an object](dashboards.md#query-an-object).

# Names

A persistent name is letters, digits and `_`, not starting with a digit, at
most 128 characters. <!-- req: object, persistent, name, valid: a name of letters, digits and _, up to 128 characters, is accepted --> Any other name raises `ValueError` when the Object is
created. <!-- req: object, persistent, name, invalid: any other name raises ValueError -->

# Reopen

`open_object(name, scope=...)` returns the Object with its schema loaded:

- `scope="global"` opens a global Object. <!-- req: object, persistent, open, global -->
- `scope="job"`, the default, opens the active job's Object. <!-- req: object, persistent, open, job -->
- `open_object_scalar()` takes the same arguments and returns an [`ObjectScalar`](object/data_retrieval.md#scalars), for an Object that holds one value. <!-- req: object, persistent, open, scalar -->
- A name that does not exist raises `RuntimeError`. <!-- req: object, persistent, open, missing -->

```python
from aaiclick import create_object_from_value, open_object

await create_object_from_value({"id": [1, 2]}, name="catalog", scope="global")

# later, in any job
catalog = await open_object("catalog", scope="global")
```

You choose how to read it: the table does not record whether it was created
from `5` or `[5]`. Creating a name again adds to the same table, so a scalar
created twice holds two rows, and using it raises `ValueError`. <!-- req: object, persistent, scalar twice: a named scalar created twice raises ValueError on use -->

# List, inspect and delete

- The list returns the global objects. <!-- req: object, persistent, list -->
- Each has its row count and size. <!-- req: object, persistent, list, size -->
- Each has its creation time. <!-- req: object, persistent, list, created -->
- A prefix narrows the list by name. <!-- req: object, persistent, list, prefix -->
- A job (id, or name for its latest run) lists that job's objects instead. <!-- req: object, persistent, list, job -->
- `get` returns one object with its schema. <!-- req: object, persistent, get -->
- `delete` drops the table and removes the object from the list. <!-- req: object, persistent, delete -->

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

The [MCP server](mcp.md#tools) exposes the same operations. Delete and purge
remove global objects and need the admin role in distributed mode.

!!! warning "Delete and purge cannot be undone"
    The table is dropped at once. Purge refuses to run without `after` or
    `before`, so it never drops everything by accident. <!-- req: object, persistent, purge, needs time: purge without after or before is refused -->
