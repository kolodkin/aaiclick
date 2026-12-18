MCP Server
---

The aaiclick server serves MCP at `/mcp`, so a coding agent —
Claude Code, Codex, any MCP client — runs jobs, reads objects, builds
dashboards and traces lineage with the same operations as the CLI and REST.

# Connect an agent

<!-- req: local-mode-no-credential -->
With the server running ([Getting Started](../../getting_started.md#3-start-the-server)
or [Deployment](../deployment.md)), register its `/mcp` URL with the agent.
Local mode needs no credential:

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
In distributed mode the server requires a bearer token: mint an
[API token](../access.md#api-tokens) with the scope the agent's tools need and
pass it as a header (`claude mcp add … --header "Authorization: Bearer aaic_…"`,
or `http_headers` in the Codex entry).

# Tools

<!-- req: tools -->
Each tool needs the `read`, `write` or `admin` scope; `tools/list` shows only
what the caller's token allows. The server's `aaiclick` skill (resource
`skill://aaiclick/SKILL.md`, named in the server instructions) tells the agent
how to use them.

| Area                      | `read`                                                              | `write`                              | `admin`                                                                                |
|---------------------------|---------------------------------------------------------------------|--------------------------------------|----------------------------------------------------------------------------------------|
| [Jobs][api-jobs]          | `list_jobs`, `get_job`, `job_stats`, `list_registered_jobs`         |                                      | `run_job`, `cancel_job`, `register_job`, `enable_job`, `disable_job`, `unregister_job` |
| [Tasks][api-tasks]        | `list_tasks`, `get_task`, `get_task_logs`                           |                                      | `clear_task`                                                                           |
| [Workers][api-workers]    | `list_execution_workers`                                            |                                      |                                                                                        |
| [Objects][api-objects]    | `list_objects`, `get_object`, `query_object`                        |                                      | `delete_object`, `purge_objects`                                                       |
| [Dashboards][api-objects] | `list_dashboards`, `get_dashboard`, `run_dashboard`, `run_queries`  | `save_dashboard`, `delete_dashboard` |                                                                                        |
| [Lineage][api-lineage]    | `lineage_graph`, `lineage_nodes`, `lineage_schema`, `lineage_query` |                                      |                                                                                        |
| [Admin][api-auth]         |                                                                     |                                      | `setup`, `migrate`                                                                     |

What each area does: [Running Jobs](../orchestration/running_jobs.md),
[Managing Jobs](../orchestration/managing_jobs.md),
[Persistent Objects](../persistent_objects.md),
[Queries and Dashboards](../dashboards.md), [Lineage](../lineage.md).

Each area links to its wire contract.

[api-jobs]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/jobs.md
[api-tasks]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/tasks.md
[api-workers]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/workers.md
[api-objects]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/objects.md
[api-lineage]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/lineage.md
[api-auth]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/auth.md
