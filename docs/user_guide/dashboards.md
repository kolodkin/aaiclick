Queries and Dashboards
---

Read an object's rows without writing a job, and save a set of such queries
with an HTML page as a dashboard. Both work from the CLI, REST and the
[MCP server](mcp.md); the UI shows them under `@data` and `@dashboard`
([Web UI](ui.md#data)).

# Query an object

A query names an object, never a table or SQL with a `FROM`: <!-- req: viewer, query, object: a query names an object and picks its columns, rows and order -->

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

`job:<name>` reads the latest run with that name, so it follows each new run; <!-- req: viewer, query, job name: a query by job name reads the latest run -->
`job:<id>` stays on one run. <!-- req: viewer, query, job id: a query by job id stays on that run -->

To write every row to a file or stdout, use
[`data export`](cli.md#export-an-object).

!!! warning "`where` is a filter, nothing more"
    A subquery, another table, a table function, a comment or a second
    statement in `where` is rejected. <!-- req: viewer, query, where: a where expression can only filter the object --> To combine objects, do it in a job and
    query the result.

# Dashboards

A dashboard is a name, an HTML page, and named panel queries in the shape
above. <!-- req: viewer, dashboard, saved: a dashboard can be saved, listed, run and deleted --> Save it from a JSON file:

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

In distributed mode every role reads and runs dashboards; <!-- req: viewer, dashboard, run: every role can read and run dashboards --> saving and deleting
need the `member` role or higher <!-- req: viewer, dashboard, members save: saving and deleting a dashboard needs the member role --> — see [Access](access.md#roles).

## The HTML page

The page runs in a sandboxed frame and receives the results; it never sends
SQL. <!-- req: viewer, dashboard, page: the dashboard page runs in a closed frame and shows the results it is given -->

| In the page                                      | What it is                                                          |
|--------------------------------------------------|---------------------------------------------------------------------|
| `window.queries`                                 | `{panel: {column: [values…]}}`, one array per column                |
| `window.params`                                  | The selectors with their current values                             |
| `window.setParams({name: value})`                | Ask for a re-run with new selector values; the page is not reloaded <!-- req: viewer, dashboard, selectors, change: a new selector value runs the panels again without a page reload --> |
| `window.onQueryResults = (queries, params, err)` | Called after each re-run; `err` is the message when it failed       |

The page draws its own tables, charts and selector controls. QueryView's
`<qv-*>` widget tags are not rendered.

## Selectors

Each entry of `params` is a selector. A `{name}` placeholder in a panel's
`where` takes the chosen value as a quoted literal, or as a quoted column name
with `"kind": "identifier"`. A selector opens on its first option; <!-- req: viewer, dashboard, selectors: a selector opens on its first option and filters the panels --> with
`"default": "none"` it opens unchosen and its panels wait for a choice.
`view dashboards run` and the `run_dashboard` tool run the panels as stored,
without substituting selectors.
