CLI
---

`python -m aaiclick <command>` drives the same operations as REST and the
[MCP server](mcp.md). Every command takes `--help`.

# Commands

<!-- req: commands -->
| Command                          | Does                                                   | Described in                                                                          |
|----------------------------------|--------------------------------------------------------|---------------------------------------------------------------------------------------|
| `setup`                          | Create the local databases                             | [Getting Started](../getting_started.md#installation)                                 |
| `migrate`                        | Apply schema migrations on distributed backends        | [Deployment](deployment.md#deployment-modes)                                          |
| `local start`                    | Run the server and both workers in one process         | [Local mode](deployment.md#local-mode)                                                |
| `execution-worker`, `background` | Start, list and stop distributed workers               | [Workers](deployment.md#workers)                                                      |
| `register-job`, `run-job`        | Register a job; run one now                            | [Running Jobs](orchestration/running_jobs.md)                                         |
| `registered-job`                 | List registrations                                     | [Running Jobs](orchestration/running_jobs.md#register-a-job)                          |
| `job`                            | List, inspect, wait for, cancel; enable and disable    | [Managing Jobs](orchestration/managing_jobs.md)                                       |
| `task`                           | List and inspect tasks                                 | [Managing Jobs](orchestration/managing_jobs.md#inspect-jobs)                          |
| `data`                           | List, inspect, query, export, delete and purge objects | [Persistent Objects](persistent_objects.md), [Export](dashboards.md#export-an-object) |
| `view`                           | Save, run and delete dashboards                        | [Dashboards](dashboards.md#dashboards)                                                |
| `docker`                         | Scaffold a `Dockerfile` for `--build` jobs             | [Default Dockerfile](orchestration/runners.md#default-dockerfile)                     |
| `user`, `token`, `audit`         | Users, API tokens and the audit log                    | [Access](access.md)                                                                   |

Commands that print a result accept `--json` for one parseable document.
Settings come from the environment — see
[Environment Variables](environment.md).

# Errors

<!-- req: cli-error-line -->
The CLI turns an unexpected exception into one `error: <Type>: <message>` line
on stderr and exit code 1. Set `AAICLICK_DEBUG=1` to get the full traceback
instead — include it in bug reports.
