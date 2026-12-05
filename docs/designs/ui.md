UI Specification
---

**Implementation**: `src/App.tsx`

Single-screen, prompt-driven dashboard for aaiclick operators, served by the
FastAPI backend. Every view refreshes when an SSE `changed` signal invalidates
the query cache, falling back to 2 s polling only while that stream is down.
Tech stack, build and the live-update chain follow the UX sections.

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

<!-- design: dropdown-sources -->
Each prefix's source ([UI — The prompt](../user_guide/ui.md#the-prompt)) narrows
by `name contains`, except objects, which narrow by name prefix, and sandbox
files, which do not narrow.

<!-- design: dropdown-paging -->
- Paged sources load 50 rows at a time as the list scrolls; objects and dashboards come in one page.
- `@job <ref> task ` lists that job's tasks.
- Jobs and tasks narrow through the lists' `search` filter, which also matches a whole id, so a pasted id finds its row.
- `enable` / `disable` open a confirm view, like `cancel`, then return to `@registered`.

# Modes

## Home (empty prompt)

**Implementation**: `src/views/Home.tsx`

**Prompt**: _(empty)_ or `help`

Command reference. In local mode (auth disabled) the Account and Administration groups are greyed out and marked "(Distributed mode only)"; the dropdown labels those commands the same way.

<!-- design: command-registry -->
One registry, `src/components/commands.ts`, feeds Home, the prompt dropdown and the "Unknown command" chips.

## Jobs List (`@jobs`)

**Implementation**: `src/views/Jobs.tsx`

Columns and badges: [UI — Jobs and registered jobs](../user_guide/ui.md#jobs-and-registered-jobs). Progress and duration are computed client-side from `completed_tasks / total_tasks` and `started_at` / `completed_at`.

## Job Detail (`@job <id>`)

**Implementation**: `src/views/JobDetail.tsx`

What the header, tasks table and tabs show: [UI — Job detail](../user_guide/ui.md#job-detail). The prompt carries the tab (`@job <id> graph`, …), so a view is a URL.

<!-- design: graph-layout-edges -->
**Graph**: one edge per dependency, so a `Group` dependency is a single edge
on the group's container — every member waits, as the scheduler enforces.
dagre cannot anchor an edge on a container, so the response's `layout_edges`
carry each group edge expanded onto its direct members, for positioning
only. Node colour follows task status; image-build tasks and
their edges are styled distinctly.

<!-- design: graph-groups -->
Groups render as nested containers around their members: `"group"` nodes with
a status rolled up server-side from every task beneath them (activity outranks
outcome) and timing spanning the earliest member start
to the latest finish. Empty groups are omitted. Containers are dagre clusters
drawn as React Flow subflows; clicking one does nothing, since only tasks have
a detail view.

<!-- design: timings-spans -->
**Timings** (`src/components/timings/`) is a Gantt view from
`GET /jobs/{ref}/timings`: one row per task in start order, one bar per
attempt (`task_runs`), earlier attempts faded. Before the first bar, grey dots
mark time **blocked** on upstream tasks and yellow hatching time **queued**
with no free worker; hatching also marks the wait between attempts. A task's
`ready_at` — the latest upstream `completed_at`, groups expanded to direct
members as the scheduler does — is computed on read. A strip under the rows
counts attempts running at once; Total runs from `ready_at` to the last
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

<!-- design: cell-popup -->
A cell value too wide for its column, or spanning lines, gets a button that
opens the cell popup: JSON or YAML as a collapsible tree with a Raw toggle,
anything else as wrapped text. Close or a backdrop click dismisses it.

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
`docs/designs/auth.md` — SPA.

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

# Tech stack

| Layer        | Choice                  | Why                                            |
|--------------|-------------------------|------------------------------------------------|
| UI framework | React 19 + TypeScript   | Largest ecosystem, first-class TanStack Query  |
| Styling      | TailwindCSS 4           | Utility-first, no design-system overhead       |
| Build        | Vite 6                  | Fast HMR, native ESM, zero-config TS           |
| Data fetch   | TanStack Query 5        | Caching, retries, invalidation                 |
| Real-time    | SSE `/api/v0/events`    | Change signals; 2 s polling only as fallback   |
| Client state | None (URL is the state) | The prompt drives navigation; no Redux/Zustand |
| Graph        | React Flow 12 + dagre 3 | Layered DAG view of job tasks (both MIT)       |

??? info "Why React Flow + dagre for the graph"
    [React Flow](https://reactflow.dev) renders nodes as React components, so
    `StatusBadge` and the status CSS variables are reused directly; Cytoscape.js
    scales better but draws to canvas, forcing the visual language to be rebuilt
    in its own stylesheet language. React Flow ships no layout algorithm, so an
    engine is needed either way — d3 cannot supply one (`d3-hierarchy` is trees
    only and tasks fan in, which is why `d3-dag` exists separately).

    The maintained dagre package is `@dagrejs/dagre`; the unscoped `dagre` has
    not shipped since 2022. The graph hides React Flow's corner attribution
    (`proOptions.hideAttribution`); this credit replaces it.

    dagre is imported only by `src/lib/graphLayout.ts`. Group containers use its
    compound mode, which pads a cluster symmetrically and ignores label size, so
    the layout carves header room itself by shifting everything below each
    container's top edge down by a fixed gap.

# Project layout

`package.json`, `vite.config.ts`, `tsconfig.json` and `index.html` live at the
repo root alongside the Python package; TypeScript source lives at `src/` (Vite
default).

```
src/
  main.tsx, App.tsx       ← providers + prompt router
  prompt.ts               ← URL ↔ route parser
  api/                    ← typed REST client, generated types, React Query hooks, SSE
  views/                  ← one file per UI mode
  components/             ← StatusBadge, ProgressBar, LogViewer, …
  lib/                    ← viewer adapters, graph layout, formatting
  queryview-core/         ← verbatim QueryView kernel, imported as @qv/core (docs/designs/viewer.md)
  styles/                 ← Tailwind import + mockup theme; the kernel's glass-* classes
aaiclick/server/static/   ← Vite build output (gitignored)
```

Python tooling (`ruff`, `pyright`, `pytest`) skips `src/` and `node_modules/`.

# Build & dev workflow

| Command                | What it does                                                              |
|------------------------|---------------------------------------------------------------------------|
| `npm run dev`          | Vite dev server at `:5173` with HMR; proxies `/api/*` to FastAPI          |
| `npm run build`        | Type-checks then bundles to `aaiclick/server/static/`                     |
| `npm run check`        | `tsc --noEmit` only (CI gate)                                             |
| `npm run format`       | Prettier over `src/**/*.{ts,tsx}`; config in `.prettierrc`                |
| `npm run format:check` | Same files, fails on drift (CI gate)                                      |
| `npm run gen-types`    | Regenerates `src/api/schema.ts` — see [API types](#api-types)             |
| `npm test`             | `vitest run` — the kernel's tests, `prompt.test.ts`, `lib/viewer.test.ts` |

In production FastAPI mounts `aaiclick/server/static/` and serves `index.html`
for unknown routes (SPA fallback): one process, one port, no CORS.

!!! warning "Build output is gitignored"
    `aaiclick/server/static/` is regenerated by `npm run build`.
    Never commit it. Release wheels include it via the build step.

# Data layer

REST is the sole source of truth. Hooks refetch when the server signals a
change over `/api/v0/events` (see [Live updates](#live-updates)), and fall back
to a 2 s `refetchInterval` only while that stream is down.

No global store: the `?p=` URL param drives which view mounts, React Query owns
server state, and component state holds only UI ephemera.

**Backend endpoints consumed** (routers in `aaiclick/server/routers/`):

| Hook                                                       | Endpoint                                             |
|------------------------------------------------------------|------------------------------------------------------|
| `useJobs`                                                  | `GET /api/v0/jobs`                                   |
| `useJob`                                                   | `GET /api/v0/jobs/{ref}`                             |
| `useJobGraph`                                              | `GET /api/v0/jobs/{ref}/graph`                       |
| `useTask`                                                  | `GET /api/v0/tasks/{id}`                             |
| `useTaskLogs`                                              | `GET /api/v0/tasks/{id}/logs`                        |
| `useRegisteredJobs`                                        | `GET /api/v0/registered-jobs`                        |
| `useRunJob`                                                | `POST /api/v0/jobs:run`                              |
| `useCancelJob`                                             | `POST /api/v0/jobs/{ref}/cancel`                     |
| `useRegisterJob`                                           | `POST /api/v0/registered-jobs`                       |
| `useObjects`                                               | `GET /api/v0/objects`                                |
| `useObject`                                                | `GET /api/v0/objects/{name}[?job=…]`                 |
| `useObjectRows`                                            | `POST /api/v0/viewer/query` (raw JSONCompact)        |
| `useDashboards` / `useDashboard`                           | `/api/v0/viewer/dashboards[/{name}]`                 |
| `runQueries`                                               | `POST /api/v0/viewer/runqueries`                     |

## API types

Two files, made two different ways:

- **`src/api/schema.ts`** — generated, never hand-edited. `npm run gen-types`
  pipes the server's schema (`python -m aaiclick.server.dump_openapi`, which
  prints `app.openapi()`) through `openapi-typescript`. It mirrors the *entire*
  API; treat it like a lockfile. Defaulted fields are required in responses and
  optional in requests — see `docs/designs/api.md` — "Required fields on
  the wire".
- **`src/api/types.ts`** — hand-written, ~30 lines, no field definitions: it
  re-exports the models the SPA uses under ergonomic names, borrowing their
  shapes from `schema.ts`:

```ts
import type { components } from "./schema";
type S = components["schemas"];
export type JobView = S["JobView"];
export type TaskLogs = S["TaskLogsView"];   // bridge a server name diff
```

Generating the shapes keeps `types.ts` in lock-step with the server (it used to
be hand-typed and drifted silently). Generated types are erased at build time,
so `schema.ts`'s size costs nothing in the bundle. The shim also absorbs what
codegen can't express: the `TaskLogs → TaskLogsView` rename and the `Page<T>`
generic (FastAPI emits a concrete `Page_JobView_`, … per instantiation).

When the server adds a model, run `npm run gen-types` and add one re-export
line. **CI runs `gen-types` and fails on any diff**, so the types can't fall
behind the server.

## Timestamps

<!-- design: naive-utc-timestamps -->
The server returns every datetime as naive UTC: ISO with no `Z` or offset.
`new Date()` reads that as local time, so parse with `parseUtc`
(`src/lib/format.ts`). New server datetime fields must stay naive UTC.

# Live updates

**Implementation**: `aaiclick/orchestration/events/`

<!-- design: live-updates -->
One SSE connection per UI session carries a single event kind, `changed`, with
no payload. The client invalidates its React Query cache on each frame and REST
supplies authoritative state — events are signals, not data.

The signal is not a UI concept: it means "a `jobs`, `tasks`, `groups` or
`task_runs` row committed". The SSE stream is its first consumer, not its only
one — see [Consumers](#consumers). Layers 1-3 are shared; 4-7 are the browser's
path.

## Layers

```
DB commit ─▶ change signal ─▶ EventBus ─▶ SSE frame ─▶ browser ─▶ query invalidation ─▶ REST refetch
```

Each hop has its own protocol and one handler that speaks it. Nothing on the
path carries job or user data; only the final REST refetch does.

| Layer            | Protocol                                                                        | Producer → consumer                                               | Handler                                                                                      |
|------------------|---------------------------------------------------------------------------------|-------------------------------------------------------------------|----------------------------------------------------------------------------------------------|
| 1. DB commit     | SQLAlchemy `Session` events                                                     | any writer of `jobs` / `tasks` / `groups` / `task_runs` → session | `events/hooks.py` — flags the session, then calls the transport on either side of the commit |
| 2. Change signal | Postgres: `NOTIFY aaiclick_events` in the same transaction                      | committing process → every `LISTEN` connection                    | `events/postgres.py` — notifies before commit; one `LISTEN` connection per consuming process |
| 3. EventBus      | in-process pub/sub, depth-1 queue per subscriber                                | transport → each subscriber                                       | `events/bus.py`                                                                              |
| 4. SSE transport | `text/event-stream`: `event: changed`, `: keepalive` / 15 s, ≤ 1 frame / 500 ms | `GET /api/v0/events` → browser                                    | `aaiclick/server/events.py` — owns bus + listener per server lifespan                        |
| 5. Browser       | `fetch` + `ReadableStream`, bearer header                                       | response body → frame parser                                      | `src/api/events.ts` — reconnect backoff 1 s → 30 s                                           |
| 6. Query cache   | TanStack Query invalidation                                                     | `changed` / (re)connect → every live query                        | `src/api/events.ts`; `src/main.tsx` — `refetchInterval` falls back to 2 s while disconnected |
| 7. REST refetch  | existing JSON endpoints                                                         | hooks → `/jobs`, `/jobs/{ref}`, `/tasks/{id}`, …                  | `src/api/hooks.ts` (unchanged)                                                               |

## Consumers

Two subscribe to the bus in-process; anything else reads Postgres directly.

| Consumer                        | Subscribes via                      | Falls back to                                   | Notes                                              |
|---------------------------------|-------------------------------------|-------------------------------------------------|----------------------------------------------------|
| SSE stream (`server/events.py`) | a bus subscription per open request | nothing — the browser polls instead, 2 s        | Runs inside the server, so it always has a fed bus |
| `cli_wait.wait_for_job`         | same, plus it runs the feed itself  | 10 s safety poll while listening, 1 s otherwise | Only where `cross_process` is true                 |

- **A CLI waiter owns the whole pipeline** for one wait: scopes a bus, runs the
  feed as a task, tears it down in a `finally`. Its subscription opens *before*
  the first stats read — the mailbox is depth-1, so a commit landing mid-fetch
  is queued rather than lost.
- **`cross_process` decides whether it bothers**; the transport `state` cannot:
  `LocalTransport` reports `listening` unconditionally, since a direct
  in-process call can neither connect nor drop. Only `cross_process` says
  whether signals committed *elsewhere* arrive.
- **No MCP or REST waiter, deliberately.** MCP exposes `job_stats` and REST the
  stream itself; neither should hold a call open for a job's lifetime, and
  agents re-trigger on their own scheduled events. `cli_wait` therefore stays
  in the CLI layer — it is not a promotion candidate.
- **External tools** in distributed mode can `LISTEN aaiclick_events` on
  Postgres directly, with no aaiclick code in the path.

## What the signal does not do

It is an observation layer, not a scheduling one. Nothing that performs work is
woken by it.

| Wait                                  | Driven by                     | Why not the signal                                                                                                 |
|---------------------------------------|-------------------------------|--------------------------------------------------------------------------------------------------------------------|
| Execution worker claiming a task      | 1 s poll of `claim_next_task` | A task becoming claimable publishes a signal, but no worker subscribes; pickup latency is the poll, not the signal |
| Background worker cleanup             | 10 s poll                     | Time-driven work, not row-driven                                                                                   |
| Task log panel                        | poll while the task runs      | `task_logs` is written to ClickHouse, outside the SQL commit the hooks watch                                       |
| Vehicle cancellation / child liveness | 1 s, 0.5 s polls              | Container and process state, not database rows                                                                     |

## Local mode vs distributed mode

Layer 2 is the only backend-specific layer. It sits behind a transport protocol
(`events/transport.py`): `before_commit` / `after_commit` on the writer side,
`feed` on the server side, and a `state` (`idle` / `listening` /
`reconnecting`). The instance lives in a `ContextVar`: the server lifespan
scopes the one it feeds from, the same way the bus is scoped, and tests inject a
recording transport. An unscoped caller (a worker's commit hook) gets a
throwaway, which is fine because the hooks need no instance state. The
implementation is picked from `AAICLICK_SQL_URL`, so neither the session hooks
nor the server branch on the backend. Layers 3 → 7 are identical in both modes.

| Aspect              | Local mode (chdb + SQLite)                                                             | Distributed mode (Postgres)                                                                                |
|---------------------|----------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------|
| Processes           | API server, execution worker and background worker share one process (`local_runtime`) | API hosts, execution workers and the background worker are separate processes, often separate hosts        |
| Transport           | `LocalTransport` (`events/local.py`)                                                   | `PostgresTransport` (`events/postgres.py`)                                                                 |
| Commit hook         | `after_commit` → publish onto the bus — a direct call, nothing leaves the process      | `before_commit` → `SELECT pg_notify('aaiclick_events', '')` inside the committing transaction              |
| Who feeds the bus   | the committing session itself                                                          | `feed`: one autocommit `LISTEN` connection per API host, forwarding each `NOTIFY`                          |
| Writers seen        | only this process — by design, since the chdb file lock already forbids a second one   | every writer anywhere; Postgres fans each `NOTIFY` out to all listeners                                    |
| `cross_process`     | `False` — a waiter in another process never hears these signals and must poll          | `True` — any process holding a `LISTEN` connection hears every writer                                      |
| Failure mode        | none: no network hop                                                                   | `feed` reconnects with backoff and publishes one resync signal, since NOTIFYs sent during the gap are lost |
| Extra configuration | none                                                                                   | none: the listener reuses `AAICLICK_SQL_URL`                                                               |

**Layer 1 — why a session hook.** Roughly twenty call sites mutate the watched
tables, many through raw SQL. Hooking the `Session` catches ORM flushes
(`before_flush`), Core DML like `update(Task)` and raw `text()` statements
(`do_orm_execute`) in one place, and covers sites not written yet. A textual or
Core write flags only when it changed rows, so an idle worker's empty claim
(every second on Postgres) does not signal. The flag lives in `session.info`;
`after_rollback` discards it. The listeners are process-global, so their
(idempotent) registration is called explicitly from the two entry points every
writer passes through: `orch_context()` and the background worker's start.

**Layer 2 — why the two commit hooks.**

- **Distributed (Postgres)** — `before_commit` runs `pg_notify` inside the
  transaction:
    - `pg_notify` only queues; Postgres releases at commit. Rollback sends
      nothing, and a committed write is never left unannounced.
    - `after_commit` cannot emit SQL through the session (SQLAlchemy: session
      is in the `committed` state).
    - The workaround, a second pooled connection in `after_commit`, is about
      0.4 ms slower per write and deadlocks on a single-connection pool.
    - One `NOTIFY` reaches every `LISTEN` connection: N API hosts, N
      connections, no broker.
- **Local (SQLite)** — `after_commit` publishes straight onto the in-process
  bus. The workers run inside the server process, so a direct call reaches the
  streams with no network hop; it must run after the commit so a subscriber
  that refetches immediately sees the row.

**Layer 2 — how a dead listener is noticed.** A `LISTEN` connection carries no
traffic, so a dead link looks exactly like an idle one and nothing raises on
its own.

- The listener pings `SELECT 1` every `PING_INTERVAL`, purely to make a dead
  socket raise instead of hanging.
- That raise drives the reconnect backoff and the one resync publish on
  reconnect, since `NOTIFY` has no replay.
- Without it, a listener killed by a blip, an idle-connection reaper or a
  restart keeps reporting `listening` while dropping every signal — and its SSE
  streams stay open, so the browser never falls back to polling and freezes on
  stale state with nothing logged.

!!! warning "Not the SSE keepalive"
    Layer 4's `: keepalive` stops proxies reaping the browser's stream. This
    ping keeps the server's own Postgres link honest.

**Layer 4 — why no `EventSource`.** The browser API cannot send the bearer
header, so the stream is read through the same `fetch` chokepoint as every other
request, including its silent 401 refresh.

**Fallback.** The QueryClient's default `refetchInterval` returns `false` while
the stream is up and `2000` otherwise, so a proxy that buffers SSE degrades to
polling rather than a frozen UI. The interval function is re-read only when a
query settles, so the invalidation on every (re)connect does double duty: it
catches up on anything missed *and* applies the mode switch at once rather than
a tick later.

**Showing it.** The `LiveStatus` badge renders the refresh mode plus `updated Ns
ago`. Both halves are needed: the mode makes a dead stream visible instead of
letting it degrade silently, and the timestamp distinguishes a stream that is
connected but delivering nothing from an idle one. The connection flag is a
plain module variable read from a non-React closure, so the badge subscribes
through `useSyncExternalStore`. The age text re-renders on a timer matched to
its own resolution — one render per visible change, and no requests.

A badge reports one query: the call site names the key, and the badge derives
the cadence from `LIVE_KEYS` (`src/api/events.ts`) rather than restating it — so
no caller can claim a mode its query does not run in, and a key dropped from the
stream cannot leave a badge still saying "live". Freshness is that query's own
`dataUpdatedAt`; a borrowed one would lie. Every query the UI has, and each
view's one badge for the query backing what is on screen:

<!-- design: badge-refresh-modes -->
| View / panel                      | Query key                         | Kept current by                                 | Badge    |
|-----------------------------------|-----------------------------------|-------------------------------------------------|----------|
| Jobs list                         | `["jobs"]`                        | `/events`                                       | `stream` |
| Job detail — header + tasks table | `["job", ref]`                    | `/events`                                       | `stream` |
| Job detail — graph                | `["job-graph", ref]`              | `/events`                                       | `stream` |
| Job detail — timings, duration    | `["job-timings", ref]`            | `/events`                                       | `stream` |
| Task detail — record              | `["task", id]`                    | `/events`                                       | `stream` |
| Task detail — logs                | `["task-logs", id]`               | own 2 s timer, once the task has started        | `poll`   |
| Registered jobs                   | `["registered-jobs"]`             | its own register / enable / disable mutations   | `manual` |
| Data                              | `["objects", …]`, `["object", …]` | the reader, through the badge's refresh control | `manual` |
| Dashboard                         | `["dashboard-results", name]`     | its own Refresh button                          | —        |

The first five are `LIVE_KEYS` — the only keys a `changed` frame invalidates.
While the stream is down they fall back to the 2 s `refetchInterval` and their
badge says `polling`; the rest are unaffected by the stream either way and never
claim otherwise. In graph view the job-detail header suppresses its own badge,
since the graph renders one for `["job-graph"]` a line below.

**Manual is not stale-by-accident.** A `manual` badge carries a refresh
control, because nothing else will move that data: the object views read what
jobs have written, so they go stale with no event to say so. The control sits
next to the age, so the reader who notices the staleness has the fix in the same
place. It invalidates by key *prefix*, so a compound key (`["object", scope,
name]`) refreshes along with its list.

**Task logs.** Lines reach ClickHouse from the task process on its own flush
cadence, never through a SQL commit, so no signal marks a new line. The policy
lives in `useTaskLogs`: poll at 2 s only while the task is running. A `PENDING`
task cannot have produced output, so it is not fetched at all and the panel
says so — the status change that starts it arrives over `/events` and switches
polling on. Going terminal stops the timer and triggers one final fetch — this
key is not in `LIVE_KEYS`, so nothing else would collect what the task wrote
since the last poll. A finished task's logs are immutable, so its query opts out
with `false` rather than `undefined`, which would inherit the stream's 2 s
fallback. Retiring the poll for a pushed per-line envelope would need a change
source `/events` does not have, and only pays off once a running task's log
volume makes the 2 s fetch expensive. Earlier attempts of a retried task are
kept in ClickHouse but not yet reachable from the UI — see `future.md`.
