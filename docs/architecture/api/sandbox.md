Sandbox
---

Wire contract for sandbox submissions: `aaiclick/internal_api/sandbox.py`. REST and UI only.

# Verbs

| CLI | Internal API                         | REST (under `/api/v0`)   | MCP tool | UI view         |
|-----|--------------------------------------|--------------------------|----------|-----------------|
| —   | `sandbox_config()`                   | `GET /sandbox/config`    | —        | header          |
| —   | `submit_sandbox_file(request, user)` | `POST /sandbox`          | —        | `@sandbox`      |
| —   | `list_sandbox_files(filter)`         | `GET /sandbox`           | —        | `@sandbox`      |
| —   | `get_sandbox_file(file_id)`          | `GET /sandbox/{file_id}` | —        | `@sandbox <id>` |

# View Models

| Models                                                                   | Defined in                              |
|--------------------------------------------------------------------------|-----------------------------------------|
| `SandboxFileView`, `SandboxFileDetailView`                               | `aaiclick/orchestration/view_models.py` |
| `SandboxConfigView`, `SandboxFileFilter`, `SubmitSandboxRequest`, `Page` | `aaiclick/view_models.py`               |

# Errors

| Error                | Raised by |
|----------------------|-----------|
| `SandboxUnavailable` | `sandbox` |
| `NotFound`           | `sandbox` |
| `Conflict`           | `sandbox` |
| `Invalid`            | `sandbox` |

Shapes, pagination and the error-to-status mapping: [Contracts](../contracts.md).

# See Also

- User guide: [Sandbox](../../user_guide/sandbox.md)
- Design: [Orchestration](../../designs/orchestration.md)
