MCP Server
---

`local start` and the API server serve MCP at `/mcp`, so a coding agent —
Claude Code, Codex, any MCP client — runs jobs, reads objects, builds
dashboards and traces lineage with the same operations as the CLI and REST.

# Connect an agent

<!-- req: local-mode-no-credential -->
Start the server, then register `http://127.0.0.1:5255/mcp` with the agent.
Local mode needs no credential:

```bash
pip install aaiclick
python -m aaiclick local start
```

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

<!-- req: distributed-bearer-token -->
In distributed mode the server requires a bearer token. Mint one and pass it
as a header (`claude mcp add … --header "Authorization: Bearer aaic_…"`, or
`http_headers` in the Codex entry):

```bash
python -m aaiclick token create <username> --name claude-code --scope read
```

Pick the scope from the tools the agent needs — see [Access](access.md).

# Tools

<!-- req: tools -->
Each tool needs the `read`, `write` or `admin` scope; `tools/list` shows only
what the caller's token allows. The server's `aaiclick` skill (resource
`skill://aaiclick/SKILL.md`) tells the agent how to use them.

| Area       | `read`                                                              | `write`                              | `admin`                                                                                |
|------------|---------------------------------------------------------------------|--------------------------------------|----------------------------------------------------------------------------------------|
| Jobs       | `list_jobs`, `get_job`, `job_stats`, `list_registered_jobs`         |                                      | `run_job`, `cancel_job`, `register_job`, `enable_job`, `disable_job`, `unregister_job` |
| Tasks      | `list_tasks`, `get_task`, `get_task_logs`                           |                                      | `clear_task`                                                                           |
| Workers    | `list_execution_workers`                                            |                                      |                                                                                        |
| Objects    | `list_objects`, `get_object`, `query_object`                        |                                      | `delete_object`, `purge_objects`                                                       |
| Dashboards | `list_dashboards`, `get_dashboard`, `run_dashboard`, `run_queries`  | `save_dashboard`, `delete_dashboard` |                                                                                        |
| Lineage    | `lineage_graph`, `lineage_nodes`, `lineage_schema`, `lineage_query` |                                      |                                                                                        |
| Admin      |                                                                     |                                      | `setup`, `migrate`                                                                     |

What each area does: [Running Jobs](orchestration/running_jobs.md),
[Managing Jobs](orchestration/managing_jobs.md), [UI — Dashboard](ui.md#dashboard),
[Lineage](lineage.md).
