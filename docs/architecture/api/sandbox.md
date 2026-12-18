Sandbox
---

Wire contract for sandbox submissions: `aaiclick/internal_api/sandbox.py`. REST and UI only.

# Verbs

<!-- req: verbs -->
Every REST route, MCP tool and CLI command of the subject has one row.

| CLI | Internal API                         | REST (under `/api/v0`)   | MCP tool | UI view         |
|-----|--------------------------------------|--------------------------|----------|-----------------|
| —   | `sandbox_config()`                   | `GET /sandbox/config`    | —        | header          |
| —   | `submit_sandbox_file(request, user)` | `POST /sandbox`          | —        | `@sandbox`      |
| —   | `list_sandbox_files(filter)`         | `GET /sandbox`           | —        | `@sandbox`      |
| —   | `get_sandbox_file(file_id)`          | `GET /sandbox/{file_id}` | —        | `@sandbox <id>` |

# See Also

- User guide: [Sandbox](../../user_guide/sandbox.md)
- Design: [Orchestration](../../designs/orchestration.md)
- Shared rules: [Contracts](../contracts.md)
