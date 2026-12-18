Workers
---

Wire contract for execution workers: `aaiclick/internal_api/execution_workers.py`.

# Verbs

| CLI                          | Internal API                     | REST (under `/api/v0`)   | MCP tool                 | UI view |
|------------------------------|----------------------------------|--------------------------|--------------------------|---------|
| `execution-worker list`      | `list_execution_workers(filter)` | `GET /execution-workers` | `list_execution_workers` | —       |
| `execution-worker start`     | —                                | —                        | —                        | —       |
| `execution-worker stop <id>` | `stop_execution_worker(id)`      | —                        | —                        | —       |
| `background start`           | —                                | —                        | —                        | —       |
| `local start`                | —                                | —                        | —                        | —       |

- `execution-worker start`, `background start` and `local start` are blocking CLI loops, not internal API calls. `local start` runs the server and both workers in one process.

# Worker lifecycle — CLI only

REST and MCP only list workers. Start and stop stay on the CLI and the deployment (Compose, Helm replicas):

- **Stop is one-way**: a stopped worker never resumes. In local mode it is the only worker, so a remote stop strands every job in `PENDING` until the server restarts.
- **Start belongs to the deployment**: a server-spawned worker is an untracked process on the API host.
- **No remote workflow needs either**, and the `admin` scope alone would not keep an agent away from them.

# View Models

| Models                          | Defined in                              |
|---------------------------------|-----------------------------------------|
| `ExecutionWorkerView`           | `aaiclick/orchestration/view_models.py` |
| `ExecutionWorkerFilter`, `Page` | `aaiclick/view_models.py`               |

# Errors

| Error      | Raised by           |
|------------|---------------------|
| `NotFound` | `execution_workers` |
| `Conflict` | `execution_workers` |

Shapes, pagination and the error-to-status mapping: [Contracts](../contracts.md).

# See Also

- User guide: [Deployment — Workers](../../user_guide/deployment.md#workers)
- Architecture: [Topology](../topology.md)
