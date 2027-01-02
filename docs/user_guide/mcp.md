MCP Server
---

The aaiclick server serves MCP at `/mcp`, so a coding agent —
Claude Code, Codex, any MCP client — runs jobs, reads objects, builds
dashboards with the same operations as the CLI and REST.

# Connect an agent

With the server running ([Getting Started](../getting_started.md#3-start-the-server)
or [Deployment](deployment.md)), register its `/mcp` URL with the agent.
Local mode needs no credential: <!-- req: mcp, connect, local: a local server gives an agent every tool without a credential -->

=== "Claude Code"

    ```bash
    claude mcp add --transport http aaiclick http://127.0.0.1:5255/mcp
    ```

=== "Codex"

    ```toml
    # ~/.codex/config.toml
    [mcp_servers.aaiclick]
    url = "http://127.0.0.1:5255/mcp"
    ```

In distributed mode the server requires a bearer token: <!-- req: mcp, connect, token: a distributed server answers an agent without a token with 401 --> mint an
[API token](access.md#api-tokens) with the scope the agent's tools need and
pass it as a header (`claude mcp add … --header "Authorization: Bearer aaic_…"`,
or `http_headers` in the Codex entry).

# Tools

Each tool needs the `read`, `write` or `admin` scope; <!-- req: mcp, tools, scope: a token can call only the tools that its scope and its owner's role allow --> `tools/list` shows only
what the caller's token allows. <!-- req: mcp, tools, scope, list: an agent sees only the tools it may call --> The server's `aaiclick` skill (resource
`skill://aaiclick/SKILL.md`, named in the server instructions) tells the agent
how to use them. <!-- req: mcp, tools, skill: the server gives the agent a skill that covers every tool -->

| Area       | `read`                                                             | `write`                              | `admin`                                                                                                                                                |
|------------|--------------------------------------------------------------------|--------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------|
| Jobs       | `list_jobs`, `get_job`, `job_stats`, `list_registered_jobs`        |                                      | `run_job`, `cancel_job`, `register_job`, `enable_job`, `disable_job`, `unregister_job` <!-- req: mcp, tools, listed: the MCP page names every tool --> |
| Tasks      | `list_tasks`, `get_task`, `get_task_logs`                          |                                      | `clear_task`                                                                                                                                           |
| Workers    | `list_execution_workers`                                           |                                      |                                                                                                                                                        |
| Objects    | `list_objects`, `get_object`, `query_object`                       |                                      | `delete_object`                                                                                                                                        |
| Dashboards | `list_dashboards`, `get_dashboard`, `run_dashboard`, `run_queries` | `save_dashboard`, `delete_dashboard` |                                                                                                                                                        |
| Admin      |                                                                    |                                      | `setup`, `migrate`                                                                                                                                     |

What each area does: [Running Jobs](orchestration/running_jobs.md),
[Managing Jobs](orchestration/managing_jobs.md),
[Persistent Objects](persistent_objects.md),
[Queries and Dashboards](dashboards.md).
