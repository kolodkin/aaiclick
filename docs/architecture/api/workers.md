Workers
---

Wire contract for execution workers: `aaiclick/internal_api/execution_workers.py`.

# Verbs

<!-- req: verbs -->
Every REST route, MCP tool and CLI command of the subject has one row.

| CLI                          | Internal API                     | REST (under `/api/v0`)   | MCP tool                 | UI view |
|------------------------------|----------------------------------|--------------------------|--------------------------|---------|
| `execution-worker list`      | `list_execution_workers(filter)` | `GET /execution-workers` | `list_execution_workers` | —       |
| `execution-worker start`     | —                                | —                        | —                        | —       |
| `execution-worker stop <id>` | `stop_execution_worker(id)`      | —                        | —                        | —       |
| `background start`           | —                                | —                        | —                        | —       |
| `local start`                | —                                | —                        | —                        | —       |

- `execution-worker start`, `background start` and `local start` are blocking CLI loops, not internal API calls.

# Worker lifecycle — CLI only

REST and MCP only list workers. Start and stop stay on the CLI and the deployment (Compose, Helm replicas):

- **Stop is one-way**: a stopped worker never resumes. In local mode it is the only worker, so a remote stop strands every job in `PENDING` until the server restarts.
- **Start belongs to the deployment**: a server-spawned worker is an untracked process on the API host.
- **No remote workflow needs either**, and the `admin` scope alone would not keep an agent away from them.

# See Also

- User guide: [Deployment — Workers](../../user_guide/deployment.md#workers)
- Architecture: [Topology](../topology.md)
- Shared rules: [Contracts](../contracts.md)
