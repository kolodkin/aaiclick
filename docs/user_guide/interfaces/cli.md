CLI
---

`python -m aaiclick <command>` drives the same operations as REST and the
[MCP server](mcp.md). Every command takes `--help`.

# Commands

<!-- req: commands -->
| Command                          | Does                                                   | Described in                                                                | Contract                             |
|----------------------------------|--------------------------------------------------------|-----------------------------------------------------------------------------|--------------------------------------|
| `setup`                          | Create the local databases                             | [Getting Started](../../getting_started.md#installation)                    | [Auth][api-auth]                     |
| `migrate`                        | Apply schema migrations on distributed backends        | [Deployment](../deployment.md#deployment-modes)                             | [Auth][api-auth]                     |
| `local start`                    | Run the server and both workers in one process         | [Local mode](../deployment.md#local-mode)                                   | [Workers][api-workers]               |
| `execution-worker`, `background` | Start, list and stop distributed workers               | [Workers](../deployment.md#workers)                                         | [Workers][api-workers]               |
| `register-job`, `run-job`        | Register a job; run one now                            | [Running Jobs](../orchestration/running_jobs.md)                            | [Jobs][api-jobs]                     |
| `registered-job`                 | List registrations                                     | [Running Jobs](../orchestration/running_jobs.md#register-a-job)             | [Jobs][api-jobs]                     |
| `job`                            | List, inspect, wait for, cancel; enable and disable    | [Managing Jobs](../orchestration/managing_jobs.md)                          | [Jobs][api-jobs]                     |
| `task`                           | List and inspect tasks                                 | [Managing Jobs](../orchestration/managing_jobs.md#inspect-jobs)             | [Tasks][api-tasks]                   |
| `data`                           | List, inspect, query, export, delete and purge objects | [Persistent Objects](../persistent_objects.md), [Export](#export-an-object) | [Objects][api-objects]               |
| `view`                           | Save, run and delete dashboards                        | [Dashboards](../dashboards.md#dashboards)                                   | [Objects][api-objects]               |
| `docker`                         | Scaffold a `Dockerfile` for `--build` jobs             | [Default Dockerfile](../orchestration/runners.md#default-dockerfile)        | [Jobs][api-jobs]                     |
| `user`, `token`, `audit`         | Users, API tokens and the audit log                    | [Access](../access.md)                                                      | [Auth][api-auth], [Audit][api-audit] |

Commands that print a result accept `--json` for one parseable document.
Settings come from the environment — see
[Environment Variables](../environment.md).

# Export an object

<!-- req: export-object -->
`data export` writes every row of an object, with no `limit`, as the bytes
ClickHouse produced. `--scope`, `--where`, `--fields` and `--order-by` work as
in [`data query`](../dashboards.md#query-an-object). CLI only.

```bash
python -m aaiclick data export orders -o orders.parquet
python -m aaiclick data export orders --format CSVWithNames > orders.csv
python -m aaiclick data export report_html --scope job:nightly_etl > report.html
```

| Flag       | Meaning                                                                    |
|------------|----------------------------------------------------------------------------|
| `-o PATH`  | File to write, replaced only when the export succeeds; `-` or none: stdout |
| `--format` | Any ClickHouse format name, or `raw`; default is the extension of `-o`     |

<!-- req: export-raw -->
`raw` writes one `String` cell byte for byte, with no header, quoting or
trailing newline: the way to get a stored HTML page or SVG back out. It
applies with `--format raw`, with neither `--format` nor `-o`, and when `-o`
has an extension that names no format (`.html`, `.txt`). The result must be
exactly one `String` column and one row; narrow it with `--fields` and
`--where`. A task value (`data export <task_id> --scope job:<ref>`) is always
its JSON text, whatever the format.

!!! warning "`.csv` has no header row"
    The `.csv` extension maps to ClickHouse `CSV`, as in `Object.export()`.
    Pass `--format CSVWithNames` for a header.

`-o` takes no compression suffix (`.gz`, `.zst`): the bytes are not
compressed, so the name would be wrong. Rows come in no fixed order without
`--order-by`. A query that runs longer than 240 s fails.

# Errors

<!-- req: cli-error-line -->
The CLI turns an unexpected exception into one `error: <Type>: <message>` line
on stderr and exit code 1. Set `AAICLICK_DEBUG=1` to get the full traceback
instead — include it in bug reports.

[api-jobs]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/jobs.md
[api-tasks]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/tasks.md
[api-objects]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/objects.md
[api-workers]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/workers.md
[api-auth]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/auth.md
[api-audit]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/audit.md
