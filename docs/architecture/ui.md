UI Specification
---

**Implementation**: `src/App.tsx`

Single-screen, prompt-driven dashboard for aaiclick operators, served by the
FastAPI backend. Every view refreshes when an SSE `changed` signal invalidates
the query cache, falling back to 2 s polling only while that stream is down.
Tech stack, build, and the live-update chain: `docs/architecture/frontend.md`.

# Navigation

Layout, routes and the click-to-prompt flow: [Web UI](../user_guide/ui.md).

Home lists no `@task` command — tasks are reached through a job, or by typing `@task <id>`.

## Ids and Names

Behaviour: [UI — The prompt](../user_guide/ui.md#the-prompt).

- **Why ids in links**: a job name is shared by every rerun, so a name link
  silently moves to a newer run. Table rows, tabs, chips, Cancel and the
  post-Run redirect therefore use ids, and a page reached by name switches to
  its id on the first click.
- **Why names when typed**: nobody types a snowflake. A name is the short
  way to "what did the last run do".

## Prompt dropdown

**Implementation**: `src/components/Header.tsx`

Draft, commit and Esc: [Web UI](../user_guide/ui.md#the-prompt). Clicks inside
views commit directly. After `<command> ` the dropdown lists that command's
values:

Each prefix's source ([UI — The prompt](../user_guide/ui.md#the-prompt)) narrows
by `name contains`, except objects, which narrow by name prefix, and sandbox
files, which do not narrow. <!-- req: ui, prompt, list, source: each command lists its own values, and a picked row inserts the id or name -->

- Paged sources load 50 rows at a time as the list scrolls; <!-- req: ui, prompt, list, pages: a list asks for the next 50 rows only while there are more --> objects and dashboards come in one page. <!-- req: ui, prompt, list, one page: dashboards come in one page and are narrowed in the browser -->
- `@job <ref> task ` lists that job's tasks. <!-- req: ui, prompt, list, tasks of a job -->
- Jobs and tasks narrow through the lists' `search` filter, which also matches a whole id, so a pasted id finds its row.
- `enable` / `disable` open a confirm view, like `cancel`, then return to `@registered`.

# Modes

## Home (empty prompt)

**Implementation**: `src/views/Home.tsx`

**Prompt**: _(empty)_ or `help`

Command reference. In local mode (auth disabled) the Account and Administration groups are greyed out and marked "(Distributed mode only)"; the dropdown labels those commands the same way.

One registry, `src/components/commands.ts`, feeds Home, the prompt dropdown and the "Unknown command" chips. <!-- req: ui, prompt, commands: every command that the UI offers is one it understands -->

## Jobs List (`@jobs`)

**Implementation**: `src/views/Jobs.tsx`

Columns and badges: [UI — Jobs and registered jobs](../user_guide/ui.md#jobs-and-registered-jobs). Progress and duration are computed client-side from `completed_tasks / total_tasks` and `started_at` / `completed_at`.

## Job Detail (`@job <id>`)

**Implementation**: `src/views/JobDetail.tsx`

What the header, tasks table and tabs show: [UI — Job detail](../user_guide/ui.md#job-detail). The prompt carries the tab (`@job <id> graph`, …), so a view is a URL.

**Graph**: one edge per dependency, so a `Group` dependency is a single edge
on the group's container — every member waits, as the scheduler enforces.
dagre cannot anchor an edge on a container, so the response's `layout_edges`
carry each group edge expanded onto its direct members, for positioning
only. <!-- req: ui, jobs, graph, group, layout: a group edge is drawn once but places every member of the group --> Node colour follows task status; image-build tasks and
their edges are styled distinctly.

Groups render as nested containers around their members: `"group"` nodes with
a status rolled up server-side from every task beneath them (activity outranks
outcome) and timing spanning the earliest member start
to the latest finish. <!-- req: ui, jobs, graph, group, rollup: the server sends each group with the status and time span of all tasks below it --> Empty groups are omitted. <!-- req: ui, jobs, graph, group, empty: a group without tasks is not shown --> Containers are dagre clusters
drawn as React Flow subflows; clicking one does nothing, since only tasks have
a detail view.

**Timings** (`src/components/timings/`) is a Gantt view from
`GET /jobs/{ref}/timings`: one row per task in start order, one bar per
attempt (`task_runs`), earlier attempts faded. <!-- req: ui, jobs, timings, order: rows are in start order, and tasks that never ran come last --> Before the first bar, grey dots
mark time **blocked** on upstream tasks and yellow hatching time **queued**
with no free worker; hatching also marks the wait between attempts. <!-- req: ui, jobs, timings, waits: the chart shows time blocked, time queued and the wait between attempts --> A task's
`ready_at` — the latest upstream `completed_at`, groups expanded to direct
members as the scheduler does — is computed on read. <!-- req: ui, jobs, timings, ready: a task is ready when the last task or group before it ended --> A strip under the rows
counts attempts running at once; <!-- req: ui, jobs, timings, parallel: a strip counts the attempts that ran at the same time --> Total runs from `ready_at` to the last
attempt's end.

**Duration** reads the same endpoint and ranks every attempt by run time,
longest first, labelled `name #n` when a task ran more than once. Both tabs
tick every second while the job is active, so running bars grow.

## Task Detail (`@task <id>`)

**Implementation**: `src/views/TaskDetail.tsx`

**Top section**: status bar with task metadata — name, status badge, entrypoint, job name, worker ID, attempt info, timestamps, error (if any).

A Log / Data toggle switches the main section; `@task <id> data` lists the
task's own inputs and result, each row opening in the job's Data tab.

**Main section**: scrolling log viewer filling the rest of the screen. Lines come from ClickHouse `task_logs` for one run of the task, so they resolve whichever host ran it. A retried task gets an Airflow-style "Task tries" row: one button per run, colored by how it ended; the latest is selected and polled. A failed run's log ends with its traceback on stderr (shell: `error: exit N`); the header shows only the latest error and clears on success. Returns `available=false` when the task has not run yet or the selected run captured no output. Lines are colored by keyword (`src/lib/logTone.ts`), stderr lines carry a marker bar, and an opt-in "Show timestamps" toggle reveals each line's `created_at`.

## Data (`@data [<object>]`)

**Implementation**: `src/components/ScopeData.tsx`

What the listing and object view show: [UI — Data](../user_guide/ui.md#data). The job and task Data tabs share this body; a job scope lists its tasks' values before its objects (`viewer.md` — "Task Values"), and opening a task row renders the stored JSON as one cell of the same `ResultsTable`, with no paging or pickers.

The object view is QueryView's explorer over one object: its pickers are fed
from `GET /objects/{name}[?job=…]`; an order-by change re-runs
`POST /viewer/query` at once, the previous page staying dimmed meanwhile.

A cell value too wide for its column, or spanning lines, gets a button that
opens the cell popup: <!-- req: ui, data, long value: a value that does not fit in its cell has a button that shows all of it --> JSON or YAML as a collapsible tree with a Raw toggle, <!-- req: ui, data, long value, json: a JSON value opens as a tree, or as raw text -->
anything else as wrapped text. <!-- req: ui, data, long value, text: a long text opens with wrapped lines --> Close or a backdrop click dismisses it.

## Dashboard (`@dashboard [name]`)

**Implementation**: `src/views/Dashboard.tsx`

A dashboard picker, a Refresh button, and the dashboard's HTML in a
sandboxed iframe with the panel results as `window.queries` and its
selectors as `window.params` (`POST /viewer/runqueries`). The page calls
`window.setParams({…})`; the view substitutes the values into the panels'
`where` and posts the new results back without reloading the frame.
Authoring stays with agents and the CLI (`view dashboards save`).

## Account & Administration

Prompt-driven like the rest of the UI; flows and the role matrix are in
`docs/architecture/auth.md` — SPA.

| Prompt          | View                                             | Implementation                |
|-----------------|--------------------------------------------------|-------------------------------|
| `@account`      | Change password, MFA setup / disable             | `src/views/Account.tsx`       |
| `@tokens`       | List / create / revoke the caller's API tokens   | `src/views/Tokens.tsx`        |
| `@users`        | Admin user table                                 | `src/views/Users.tsx`         |
| `@invite`       | Invite a user — admin only                       | `src/views/Invite.tsx`        |
| `@audit`        | Admin audit-log table with filters               | `src/views/Audit.tsx`         |
| `reset <token>` | New-password form from a reset link (no session) | `src/views/ResetPassword.tsx` |

`src/components/Header.tsx` shows the signed-in username (opens `@account`)
and sign-out; `src/views/Login.tsx` adds the MFA code field.
