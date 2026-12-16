Queries and Dashboards
---

Read an object's rows without writing a job, and save a set of such queries
with an HTML page as a dashboard. Both work from the CLI, REST and the
[MCP server](mcp.md); the UI shows them under `@data` and `@dashboard`
([Web UI](ui.md#data)).

# Query an object

<!-- req: query-object -->
A query names an object, never a table or SQL with a `FROM`:

| Input      | Meaning                                                           |
|------------|-------------------------------------------------------------------|
| `object`   | The object's name within the scope                                |
| `scope`    | `persistent` (default) or `job:<id\|name>`                        |
| `where`    | A SQL boolean expression over the object's columns                |
| `fields`   | Columns to return; default all                                    |
| `order_by` | Columns with `asc` / `desc`                                       |
| `limit`    | Rows per page, at most 1000 (default 100); `offset` pages through |

=== "CLI"

    ```bash
    python -m aaiclick data query orders --where "amount > 15" \
        --fields name,amount --order-by amount:desc --limit 20
    python -m aaiclick data query daily_totals --scope job:nightly_etl --csv
    ```

=== "REST"

    ```bash
    curl -X POST http://127.0.0.1:5255/api/v0/viewer/query \
      -H "Content-Type: application/json" \
      -d '{"object": "orders", "where": "amount > 15", "fields": ["name", "amount"], "limit": 20}'
    ```

=== "MCP"

    The `query_object` tool takes the same fields.

<!-- req: job-scope-follows-latest -->
`job:<name>` reads the latest run with that name, so it follows each new run;
`job:<id>` stays on one run.

!!! warning "`where` is a filter, nothing more"
    <!-- req: where-is-a-filter -->
    A subquery, another table, a table function, a comment or a second
    statement in `where` is rejected. To combine objects, do it in a job and
    query the result.

# Export an object

<!-- req: export-object -->
`data export` writes every row of an object, with no `limit`, as the bytes
ClickHouse produced. `--scope`, `--where`, `--fields` and `--order-by` work as
in `data query`. CLI only.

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

## Why the format follows the command

The format comes from `--format` or the `-o` extension, never from the
object's shape. Otherwise the same command would write a different file the
day a report gains a row or a column, with no error; and a table has no one
right format to fall back to. So raw mode fails instead of guessing.

# Dashboards

<!-- req: dashboard-file -->
A dashboard is a name, an HTML page, and named panel queries in the shape
above. Save it from a JSON file:

```json
{
  "scope": "persistent",
  "html": "<h1 id='total'></h1><script>document.getElementById('total').textContent = window.queries.top.amount.length + ' orders'</script>",
  "queries": {"top": {"object": "orders", "fields": ["name", "amount"], "where": "amount > {min}"}},
  "params": [{"name": "min", "options": ["15", "25"]}]
}
```

```bash
python -m aaiclick view dashboards save sales --file sales.json
python -m aaiclick view dashboards list | get sales | run sales | delete sales
```

Saving an existing name replaces it. A dashboard holds at most 50 panels, and
`scope` applies to all of them. Open it in the UI with `@dashboard sales`.
Agents use the `save_dashboard` and `run_dashboard` tools.

<!-- req: members-save -->
In distributed mode every role reads and runs dashboards; saving and deleting
need the `member` role or higher — see [Access](access.md#roles).

## The HTML page

<!-- req: dashboard-html -->
The page runs in a sandboxed frame and receives the results; it never sends
SQL.

| In the page                                      | What it is                                                          |
|--------------------------------------------------|---------------------------------------------------------------------|
| `window.queries`                                 | `{panel: {column: [values…]}}`, one array per column                |
| `window.params`                                  | The selectors with their current values                             |
| `window.setParams({name: value})`                | Ask for a re-run with new selector values; the page is not reloaded |
| `window.onQueryResults = (queries, params, err)` | Called after each re-run; `err` is the message when it failed       |

The page draws its own tables, charts and selector controls. QueryView's
`<qv-*>` widget tags are not rendered.

## Selectors

<!-- req: dashboard-params -->
Each entry of `params` is a selector. A `{name}` placeholder in a panel's
`where` takes the chosen value as a quoted literal, or as a quoted column name
with `"kind": "identifier"`. A selector opens on its first option; with
`"default": "none"` it opens unchosen and its panels wait for a choice.
`view dashboards run` and the `run_dashboard` tool run the panels as stored,
without substituting selectors.
