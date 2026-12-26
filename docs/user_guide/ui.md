Web UI
---

The [server](deployment.md) serves a single-screen dashboard at its root
(`http://127.0.0.1:5255` by default). One prompt drives every view; views
refresh on their own as jobs change.

# Layout

```
┌──────────────────────────────────────────┐
│ [aaiclick]  [ prompt input.............. ]│  ← fixed header
├──────────────────────────────────────────┤
│                                          │
│   dynamic content area                   │  ← follows the prompt
│                                          │
└──────────────────────────────────────────┘
```

Clicks update the prompt, and the prompt drives the view; the URL carries the
prompt, so any view is shareable <!-- req: ui, prompt, address: the page address carries the prompt --> and Back restores the previous one. <!-- req: ui, prompt, back: the Back button restores the previous view -->

```
(empty prompt)  ──────▶  Help / command reference
@jobs           ──────▶  Jobs list
@registered     ──────▶  Registered jobs
@job <id>       ──────▶  Job detail (tasks, graph, timings, data)
@task <id>      ──────▶  Task detail (log, data)
@data …         ──────▶  Persistent objects and their rows
@dashboard …    ──────▶  Saved dashboard
@sandbox        ──────▶  Sandbox submissions
```

# The prompt

The input edits a draft; the view follows only the committed prompt. <!-- req: ui, prompt, draft: typing does not change the view -->

- **Commit**: pick a row, press Enter, or type a whole argument-less command (`@jobs`, `@data`, `help`). <!-- req: ui, prompt, commit: picking a row opens it -->
- **Esc** drops the draft back to the committed prompt. <!-- req: ui, prompt, draft, escape -->
- **Before a command** the dropdown lists matching commands; **after `<command> `** it lists that command's values, narrowed by the rest of the draft. Lists load more rows as you scroll. <!-- req: ui, prompt, list, more rows: a list loads more rows as you scroll -->

| Prefix                                   | Lists                | Picked row inserts  |
|------------------------------------------|----------------------|---------------------|
| `@task`                                  | tasks, newest first  | `@task <id>`        |
| `@job`, `cancel`                         | jobs, newest first   | `<cmd> <id>`        |
| `run`, `enable`, `disable`, `unregister` | registered jobs      | `<cmd> <name>`      |
| `@data`, `@job <id> data`                | objects of the scope | `<cmd> … <name>`    |
| `@dashboard`                             | dashboards           | `@dashboard <name>` |
| `@sandbox`                               | sandbox files        | `@sandbox <id>`     |

A link the UI makes always carries an id; <!-- req: ui, prompt, ids: a link uses the id, and changing tabs keeps the page in place --> a typed name means "the latest". So
`@job <name>` and `cancel <name>` open the latest run of that name, and
`@job <ref> task <name>` that run's latest task of that name. <!-- req: ui, prompt, names: a typed name opens the latest job or task with that name --> Dropdown rows
read `name (short id)` so same-named runs can be told apart. Registered jobs,
objects and dashboards have no id: their name is their identity.

# Views

## Home

The empty prompt (or `help`) shows the command reference; <!-- req: ui, prompt, home: the empty prompt shows the home page --> clicking a row runs
it. In local mode the Account and Administration commands are greyed out and
marked "(Distributed mode only)". <!-- req: ui, prompt, home, local mode: the account commands are greyed out in local mode -->

## Jobs and registered jobs

`@jobs` lists jobs newest first: name, status, progress (`completed / total`
tasks), created and duration. <!-- req: ui, jobs, list: the prompt @jobs opens the list of jobs --> Status badges, shared by jobs and tasks:
`PENDING` gray, `RUNNING` blue, `COMPLETED` green, `FAILED` red, `CANCELLED`
yellow.

`@registered` lists registered jobs:

- `register` opens the registration form. <!-- req: ui, jobs, register: the register form adds a registered job -->
- `run <name>` asks, runs the job and opens it. <!-- req: ui, jobs, run -->
- `run <name> ?` lets you edit the params first. <!-- req: ui, jobs, run, params -->
- `enable` and `disable` ask for confirmation, then return to the list. <!-- req: ui, jobs, enable: enable and disable ask first, then return to the list -->
- `unregister` asks too; past runs survive it. <!-- req: ui, jobs, unregister: unregistering a job keeps its past runs -->
- `cancel <id>` asks too, then returns to the job. <!-- req: ui, jobs, cancel: cancel asks first, then returns to the job -->

## Job detail

`@job <id>` shows the job header (name, status, times, error) and its tasks:
name, status, entrypoint, attempt (`attempt / max_retries`), started and
duration. A Table / Graph / Timings / Duration / Data toggle switches the
body; <!-- req: ui, jobs, detail: a job page switches between its table, graph and other tabs --> the prompt carries the mode (`@job <id> graph`, `timings`, `duration`,
`data`).

- **Graph**: one node per task, coloured by status, one edge per dependency. <!-- req: ui, jobs, graph: the graph has one node per task and one edge per dependency -->
    - A task's colour shows its status. <!-- req: ui, jobs, graph, colour -->
    - A group is drawn as a container around its members, <!-- req: ui, jobs, graph, group: a group is a frame around its tasks --> its status rolled up from them. <!-- req: ui, jobs, graph, group, status: the status of a group comes from its tasks -->
    - A `Group` dependency is a single edge into the container. <!-- req: ui, jobs, graph, group, edge: a dependency on a group is one edge -->
    - Image-build dependencies show as badges on the task; a toggle reveals their edges. <!-- req: ui, jobs, graph, build: image-build dependencies are badges, and a switch shows their edges -->
    - Clicking a task opens it; clicking a group does nothing. <!-- req: ui, jobs, graph, click: clicking a task opens it, and clicking a group does nothing -->

- **Timings**: a Gantt chart, one row per task in start order and one bar
  per attempt. <!-- req: ui, jobs, timings: the timings tab has one row per task and one bar per attempt --> Grey dots mark time blocked on upstream tasks, yellow hatching
  time queued with no free worker. **Duration** ranks every attempt by run
  time, longest first. <!-- req: ui, jobs, duration: the duration tab lists the longest attempt first --> Both tick every second while the job runs.

- **Data**: the job's task inputs, results and objects (see [Data](#data)).

## Task detail

`@task <id>` shows the task's metadata (name, status, entrypoint, job,
worker, attempt, times, error) above its log. The log streams while the task
runs, whichever host ran it. `@task <id> data` lists its own inputs and result.

- The log shows stdout and stderr, with a marker bar on stderr lines. <!-- req: ui, task, log -->
- Lines are coloured by keyword: `error` / `exception` / `traceback` red, `warn` yellow, `debug` dim. <!-- req: ui, task, log, colours: log lines are coloured by words such as error -->
- "Show timestamps" reveals each line's time. <!-- req: ui, task, log, times: a switch shows the time of each log line -->
- A retried task gets one button per run, coloured by how it ended; the latest is selected. <!-- req: ui, task, attempts: each attempt of a task has a button that shows its log -->
- A task that has not started says so. <!-- req: ui, task, not started -->

## Data

`@data` lists persistent objects (name, rows, size, created); <!-- req: ui, data, list: @data lists persistent objects only --> `@data <object>`
opens one. A job's Data tab lists its tasks' inputs and results before its
objects, <!-- req: ui, data, job tab: the Data tab of a job lists task values and objects, and opens them --> with chips to filter job / tasks / objects / all; a cut page says
"Showing N of M rows". An object opens as a table with Refresh, Limit,
Previous / Next, a Fields picker (hides columns) and an Order by picker (runs
the query again). <!-- req: ui, data, object: an object opens as a table that you can order and page through -->

## Dashboard

`@dashboard <name>` renders a saved dashboard: its HTML with live panel
results, and its selectors re-running the panels without a reload. <!-- req: ui, data, dashboard: @dashboard opens a saved dashboard with its results --> Dashboards
are authored by agents and the CLI — see [Dashboards](dashboards.md#dashboards).

## Sandbox

`@sandbox` submits a single-file job and lists submissions; `@sandbox <id>`
opens one. See [Sandbox](sandbox.md).

## Account and administration

In distributed mode the header shows the signed-in user (opens `@account`)
and a sign-out control. Admin-only actions (run, cancel, register, enable / disable) are shown to
viewers and members **disabled with a tooltip**, not hidden. <!-- req: ui, access, admin actions: actions that need an admin are disabled for others --> Account
and admin views: [Access](access.md#account-pages).
