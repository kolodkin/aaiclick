CLI
---

`python -m aaiclick <command>` drives the same operations as REST and the
[MCP server](mcp.md). Every command takes `--help`.

# Commands

| Command                          | Does                                                   | Described in                                                             |
|----------------------------------|--------------------------------------------------------|--------------------------------------------------------------------------|
| `setup`                          | Create the local databases                             | [Getting Started](../getting_started.md#installation) <!-- req: cli, output, commands: the command reference page lists every command --> |
| `migrate`                        | Apply schema migrations on distributed backends        | [Deployment](deployment.md#deployment-modes)                             |
| `local start`                    | Run the server and both workers in one process         | [Local mode](deployment.md#local-mode)                                   |
| `execution-worker`, `background` | Start, list and stop distributed workers               | [Workers](deployment.md#workers)                                         |
| `register-job`, `run-job`        | Register a job; run one now                            | [Running Jobs](orchestration/running_jobs.md)                            |
| `registered-job`                 | List registrations                                     | [Running Jobs](orchestration/running_jobs.md#register-a-job)             |
| `job`                            | List, inspect, wait for, cancel; enable and disable    | [Managing Jobs](orchestration/managing_jobs.md)                          |
| `task`                           | List and inspect tasks                                 | [Managing Jobs](orchestration/managing_jobs.md#inspect-jobs)             |
| `data`                           | List, inspect, query, export, delete and purge objects | [Persistent Objects](persistent_objects.md), [Export](#export-an-object) |
| `view`                           | Save, run and delete dashboards                        | [Dashboards](dashboards.md#dashboards)                                   |
| `docker`                         | Scaffold a `Dockerfile` for `--build` jobs             | [Default Dockerfile](orchestration/runners.md#default-dockerfile)        |
| `user`, `token`, `audit`         | Users, API tokens and the audit log                    | [Access](access.md)                                                      |

Commands that print a result accept `--json` for one parseable document.
Settings come from the environment — see
[Environment Variables](environment.md).

# Export an object

`data export` writes every row of an object, with no `limit`, as the bytes
ClickHouse produced. <!-- req: viewer, export, all rows: an export has every row of the object --> `--scope`, `--where`, `--fields` and `--order-by` work as
in [`data query`](dashboards.md#query-an-object). CLI only.

```bash
python -m aaiclick data export orders -o orders.parquet
python -m aaiclick data export orders --format CSVWithNames > orders.csv
python -m aaiclick data export report_html --scope job:nightly_etl > report.html
```

| Flag       | Meaning                                                                    |
|------------|----------------------------------------------------------------------------|
| `-o PATH`  | File to write, replaced only when the export succeeds; `-` or none: stdout <!-- req: viewer, export, target: an export goes to stdout or to the file you name --> |
| `--format` | Any ClickHouse format name, or `raw`; default is the extension of `-o` <!-- req: viewer, export, format: the format is the one you give, or the one of the file extension --> |

`raw` writes one `String` cell byte for byte, with no header, quoting or
trailing newline: <!-- req: viewer, export, raw: a raw export is the exact bytes of one text cell --> the way to get a stored HTML page or SVG back out. It
applies with `--format raw`, with neither `--format` nor `-o`, and when `-o`
has an extension that names no format (`.html`, `.txt`). The result must be
exactly one `String` column and one row; <!-- req: viewer, export, raw, one cell: a raw export of more than one cell, or of another type, is refused --> narrow it with `--fields` and
`--where`. A task value (`data export <task_id> --scope job:<ref>`) is always
its JSON text, whatever the format. <!-- req: viewer, export, task value: a task value is exported as its JSON text in any format -->

!!! warning "`.csv` has no header row"
    The `.csv` extension maps to ClickHouse `CSV`, as in `Object.export()`.
    Pass `--format CSVWithNames` for a header.

`-o` takes no compression suffix (`.gz`, `.zst`): the bytes are not
compressed, so the name would be wrong. Rows come in no fixed order without
`--order-by`. A query that runs longer than 240 s fails.

# Errors

- The CLI turns an unexpected exception into one `error: <Type>: <message>` line
  on stderr and exit code 1. <!-- req: cli, output, error: an unexpected error is one line on stderr and exit code 1 -->
- Set `AAICLICK_DEBUG=1` to get the full traceback instead — include it in bug reports. <!-- req: cli, output, error, debug: with AAICLICK_DEBUG=1 the full traceback is shown -->
