Audit
---

Wire contract for the audit log listing: `aaiclick/internal_api/audit.py`.

# Verbs

| CLI          | Internal API         | REST (under `/api/v0`) | MCP tool | UI view  |
|--------------|----------------------|------------------------|----------|----------|
| `audit list` | `list_audit(filter)` | `GET /audit`           | —        | `@audit` |

- Entries are written by the server's audit middleware, not through a verb.

# View Models

| Models                              | Defined in                      |
|-------------------------------------|---------------------------------|
| `AuditEntryView`, `AuditListFilter` | `aaiclick/audit/view_models.py` |
| `Page`                              | `aaiclick/view_models.py`       |

# Errors

`list_audit` raises no `internal_api.errors` type; a bad filter is rejected at the boundary.

Shapes, pagination and the error-to-status mapping: [Contracts](../contracts.md).

# See Also

- User guide: [Access](../../user_guide/access.md)
- Design: [Auth](../../designs/auth.md)
