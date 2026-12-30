Future Plans
---

Planned work across aaiclick, ordered by priority.

# Deferred

Items deferred until preconditions are met.

## Changelog

Deferred until the v1.0.0 release. `docs/changelog.md` — version history in
Keep a Changelog format.

## Sharded Joins

Deferred until a sharded backend exists.

The default chdb backend is single-shard, so a plain `JOIN` suffices. A future sharded backend would use `GLOBAL JOIN` and `join_algorithm` hints (`parallel_hash`, `partial_merge`, `grace_hash`); the API leaves room for a later `strategy=` kwarg.

Semi / anti / asof joins are not supported yet — each needs its own semantics (left-only output schema, required `order_by`, tolerance).

## Blob Storage Support

Deferred until it can be tested against real buckets — emulators (moto,
Azurite) only cover part of it. Shipped: export to a bucket, read-only
located Objects, and named-collection credentials for S3 and Azure
(`docs/architecture/blob_storage.md`). Still open:

- **Named located Objects** — `name` / `scope` so a pointer is reopenable by
  name on another server (`schema_doc` already carries the location).
- **GCS** — `gs://` via the `S3` engine with HMAC keys.
- **Azure server identity** — `az://` without `connection=`, ClickHouse
  using its managed / workload identity. Azure has no opt-in guard like
  `s3_allow_server_credentials_in_user_queries`, so every user would borrow the
  server's identity, and the ClickHouse docs disagree on whether the table
  function supports it. Needs a check on a real Azure VM.
- **Lake formats** (Iceberg, Delta) as further schemes.

Rejected: a writable located Object. The S3 engine's only append is a new file
per insert read back through a glob — export to a new key under a prefix gives
the same layout without unverified read-after-write, concurrent-writer hazards
or orphan files. Revisit only if several tasks must append in place to one
bucket-backed table.

## Kubernetes Worker Follow-ups

- **Pod-side claim renewal**: a worker outage longer than `WORKER_TIMEOUT`
  (10 min) still reaps running Pods. The module entrypoint (and a sidecar for
  shell Pods) could renew `claim_expires_at` itself, epoch-fenced, so a run
  survives any outage.
- **Node-pool targeting**: `nodeSelector` / tolerations on `pod_config`, to
  send a job to a Karpenter `NodePool` or a GPU pool.
- **Per-replica limits**: the capacity gate counts namespace-wide, so worker
  replicas share `AAICLICK_K8S_MAX_*` instead of each getting its own.

## Build Quotas

Shell/jvm children can declare image builds, so one job can queue many builds
on the shared buildkitd. Add a per-job cap on injected build tasks and
per-build buildkitd resource limits.

## GitHub Actions Image Builder

A second builder behind the injected `build-image` task, for private repos:
the worker dispatches a workflow in the job's repo instead of cloning and
running buildx, so it holds no git credentials — only a token with
`Actions: write`.

- **Seam**: `build_image_to_tag` keeps the registry cache check, then
  dispatches the workflow with the SHA and computed tag, waits for the run,
  and confirms the tag is in the registry.
- **Registry mode only**: a GitHub runner cannot load into the worker's daemon.
- **The repo carries the workflow**, so the default Dockerfile scaffolding
  does not run unless shipped as a reusable action, and pip index secrets
  move to GitHub secrets.

Until then, a private GitHub repo builds with a GitHub App key on the worker
(`docs/user_guide/orchestration/runners.md`, "Image source (docker / kubernetes)").

## Objects in Non-Python Tasks

Unsupported. Shell and jvm tasks speak the Task Interface's file data plane
([Task Interface](architecture/orchestration/task_interface.md): plain values and resolved upstream refs); `object` /
`view` refs are rejected at commit. An Object needs a per-language task
runner that owns the ClickHouse dependency and the lifecycle (refcounts,
pins, ephemeral-table ownership, oplog).

## Cache Eviction and Locks

[Cache directories](architecture/orchestration/orchestration.md#cache-directories) have no size limit, no
eviction and no lock. Candidates: a size cap with least-recently-used eviction per named folder,
and a `cache.lock()` helper for tools that write in place.

**When to revisit**: when a deployment's global cache fills its volume, or a
task corrupts a cache entry another task is writing.

## Java Cache Parameter

A jvm task reads its cache folders from `AAICLICK_CACHE_GLOBAL_DIR` and
`AAICLICK_CACHE_JOB_DIR`; the Java SDK has no typed parameter like Python's
`GlobalCache`.

**When to revisit**: when a jvm task uses a cache directory.

## Protect Upstream Outputs on Re-run

`clear_task` re-runs a task against upstream outputs that may be gone: a
consumer releases its pins once it succeeds, so cleanup can drop those
tables, and the re-run fails with `LookupError`.

Re-pinning only on clear is not enough. Deleting an upstream output and
changing it (re-running the producer) are the same hazard, so protect both
or neither.

**When to revisit**: when re-running a single task of a finished job,
without re-running its upstream, becomes a supported workflow.

## Orchestration Without ClickHouse

Two layers: orchestration on SQL alone as the base, ClickHouse and the Object
interface as an add-on. Task logs are already in SQL, and ids are minted in
Python (`aaiclick/uuid7.py`), so no row needs ClickHouse to get its id. Still
open:

- A "no ClickHouse" setting under which touching an Object raises a clear
  error instead of starting chdb.
- Startup, table cleanup and the oplog migration runner skip ClickHouse there.
- `clickhouse-connect` moves from a hard dependency to an extra, as `chdb` is.
- Workers refuse chdb with a container runner. A task that uses no Object
  needs only SQL, so the refusal could narrow to tasks that touch one.

## Compose: Environment per Service

`deploy/compose` keeps one `.env` holding every secret, which Compose
substitutes into each service's `environment:` block. Give each service its
own environment source instead, so a service's settings and secrets can be
set, stored and handed over without the others'.

A single `.env` stays supported as a convenience, mainly for development.
Compose reads a service's `env_file` list in order and later files win, so
listing the shared `.env` first and the service's own file second makes it a
fallback that never overrides. The cost: a shared `.env` reaches every
service whole, so it is not for deployments that split secrets.

Deferred from the bundled-database flags, which keep the single `.env`.

## Dedicated Internal ClickHouse Connection

Internal tables share the data client today, qualified with
`<data_db>_internal`. A second client (own URL and credentials, default
database = internal) would keep task code holding data credentials from
reading or deleting logs, and let logs move to another server.

Distributed only: chdb runs one embedded server per process, bound to its
first data path, so local mode keeps the qualified names.

## ClickHouse Settings Pass-Through

A general way to send ClickHouse settings with the queries an Object runs.
Today `create_object_from_url`, `insert_from_url` and `export` take
`ch_settings`, for their one statement.

- **Per call**: `ch_settings=` on the other calls that run a single statement
  (`data`, `open_object_from_url`).
- **Per Object**: `ch_settings` stored on the Object and in `schema_doc`, so
  it survives task boundaries; every statement reading its table passes it.
- Views inherit; an operator result is a plain table and inherits nothing;
  mixed operands merge, and a conflicting value for one setting raises.

Not a credential mechanism: ClickHouse checks
`s3_allow_server_credentials_in_user_queries` on every read, and a per-Object
value would let any caller lend themselves the server's identity
(`docs/architecture/auth.md` — "Credentials").

**When to revisit**: when a workload needs per-query tuning (memory limits,
format or inference settings) that a connection default cannot express.

## Quote Column Names in Generated SQL

`join` quotes its identifiers; other Object operations still splice raw
column names into SQL, so a column named `from` or `a b` breaks them. Known
sites: the default insert list in `aaiclick/data/object/emit.py`, the copy
path in `ingest.py` and the URL ingest in `url.py`. Fix it once at the shared
column-list builders rather than per operation, then audit the remaining
SELECT projections. Dotted names, the same gap:
`docs/contributor/technical_debt.md` — "Unquoted Identifier Interpolation in Remaining SQL Builders".

**When to revisit**: before accepting user-supplied column names from
external sources (CSV headers, parquet) as a supported path.

## Tenants — Kubernetes Control Plane

Multi-tenancy as a fleet layer rather than a filtered column: a control
plane provisions one full aaiclick installation per tenant, each in its own
Kubernetes namespace, with central identity and direct routing to each
tenant's own ingress. An installation carries no tenant state (its RBAC:
`docs/architecture/auth.md`). Kubernetes only — no Compose or local-mode
equivalent. Full design: `docs/drafts/tenants.md`.

**When to revisit**: when a deployment must serve mutually-distrusting
parties. The earlier metadata-level scheme filtered one shared database by
an active tenant and never provided that, which is why it was removed.

## Password Reset by Email

Admins mint reset links and hand them over out of band
(`docs/architecture/auth.md` — Password Reset). Self-service "email me a link"
needs an SMTP sender, its configuration, and a public request endpoint that
always answers `204` so it never discloses whether an account exists.
`users.email` is already populated (API / CLI, or the OIDC `email` claim).
An earlier `aaiclick/auth/mail.py` (`smtplib` on a worker thread via
`asyncio.to_thread`) was removed as unused; it is in git history.

**When to revisit**: when deployments have a reachable SMTP server, or when
operators mint links often enough for it to hurt.

## OIDC / SSO Login

Authorization-code login against any OpenID Connect provider was built and
removed: with no identity provider connected, nobody could run it. Recover
from git history `aaiclick/auth/oidc.py` (discovery, PKCE, code exchange,
`id_token` validation against the JWKS), `aaiclick/internal_api/oidc.py`
(config / start / callback), and the SPA half in `src/lib/auth.ts` and
`src/views/Login.tsx`.

Restoring it also needs `users.oidc_subject` (`"<issuer>|<sub>"`, unique) to
link a local user to an external identity, an `oidc_states` table with one
row per in-flight login, and `pyjwt[crypto]` again for RS256 `id_token`
signatures. The subject must stay issuer-qualified: `sub` is unique only
within an issuer, so a bare value lets two providers collide.

**When to revisit**: when a deployment has an IdP to point at.

## Viewer Follow-ups

Shipped design: `viewer.md`.

- **SQL over several objects at once** (joins, unions): `query_object` reads
  one object with a `where` filter. A `query_sql` verb would take `scope`, a
  SQL text, and a map of the object names it uses
  (`{"o": "orders", "c": "customers"}`); the user writes `SELECT … FROM o
  JOIN c ON …` and the server prepends one CTE per entry (`WITH o AS (SELECT *
  FROM p_orders), c AS (…)`), so the SQL never names a table and the scope
  rules stay server-side. Verified on chdb: such CTEs resolve inside the
  pagination wrapper and alongside the user's own `WITH`. Deferred until
  single-object queries prove insufficient.
- **Agent push to the browser**: QueryView's remote channel (an agent pushes
  a query or dashboard into a live tab) has no aaiclick equivalent. `GET
  /events` carries one payload-less `changed` kind that the SPA answers by
  invalidating its cache (`src/api/events.ts`), so a push needs a kind with
  a payload and a handler that switches the mode.
- **Git sync and YAML export** for dashboards, as QueryView
  has (its workspaces have no counterpart — one installation is one
  workspace).
- **`options_sql` params**: a dashboard param may name a query whose first
  column feeds its selector; aaiclick has no free-SQL endpoint, so
  `save_dashboard` rejects one.
- **Filtering and CSV in `@data`**: the object view orders and pages; a
  `where` box and CSV download have no UI (`data query --where … --csv`
  covers the CLI).
- **Export over REST and in the UI**: `data export` is CLI only and holds the
  whole result in memory (`export_object_bytes`). A download button needs a
  REST route that streams, so a streaming read on `ChClient` comes first.
- **Dashboard widgets** (`<qv-select-view>`, `<qv-param>`): the kernel ships
  them, but they need QueryView's second Vite build (`widgets.js`) and a host
  answering `widget-query` / `widget-describe` / `widget-csv` by panel name. A panel maps onto `query_object` with the
  widget's page and order-by. Until then a tag stays unrendered.
- **Dashboard params outside the browser**: `run_dashboard` (MCP, CLI) runs
  panels as stored, so a `where` holding a `{param}` placeholder fails there.
- **Task values in the CLI**: `data list` has no `--kind` flag or columns
  for them.
- **Task values as their own resource**: task rows ride in `ObjectView` and
  `list_objects`, and `query_object` short-circuits for an address. A
  `TaskValueView` model with its own listing and value routes would give
  them a cursor (today: one page of 1000 rows, task rows cut first), a
  bounded preview (today every value of the job is loaded and serialised per
  listing), an out-of-band truncation flag, and addresses for kwarg names
  that are not identifiers.
- **Keyboard access to chips**: `Chips` renders `<span>`s, so the Data
  view's row filters and every other chip row are mouse-only.
- **Dashboard authoring in the UI**: `@dashboard` picks and runs; HTML and
  panel queries are written through MCP, REST, or `view dashboards save`.

## Fresh Prompt Suggestions After Writes

Prompt autocomplete caches rows under `["prompt-source", key, text]` for
30 s (`src/components/PromptDropdown.tsx`). Writes in `src/api/hooks.ts`
refresh only their own list query, so after `unregister`, `register`,
`enable` or `disable` the dropdown can still offer the old row for up to
30 s; picking a deleted job then fails with 404.

- Fix once in `useInvalidating`: also invalidate `["prompt-source"]` on
  success, so every write refreshes suggestions.
- Move `useRegisterJob` and `useToggleRegisteredJob` onto
  `useInvalidating`; they call `useMutation` directly today.

**When to revisit**: when a stale suggestion confuses a real user.

## Job Graph — Collapsible Groups

Group containers are fixed frames (`src/components/graph/GroupNode.tsx`), so
a wide group — e.g. `map()`'s per-partition children — always takes its full
size. Collapsing is client-only; the graph response already carries every
group and its members.

- A collapsed group is one node (name, rolled-up status, member count). Edges
  touching a member re-point to it and are deduplicated; intra-group edges
  are hidden. Collapsing a parent hides nested groups.
- A chevron in the header toggles it; groups start expanded, state kept in
  the URL or `localStorage`.
- Collapsing re-runs dagre, so positions change — unlike the build-edge
  toggle, the point is to reclaim space.

**When to revisit**: when a real job's group makes the graph unreadable.

## Job Graph — Wide Fan-out Layout

dagre puts every sibling of a fan-out in one rank, so `wide_pipeline` (1 task
→ 99, seeded by `test_e2e/web/seed.py`) renders as a single column that
`fitView` shrinks until nodes are unreadable.

- Wrap a rank past N nodes into several columns, or
- fold siblings with the same entrypoint and status into one "×N" node that
  expands on click (same mechanics as collapsible groups above), and
- set a minimum zoom on initial fit so nodes stay legible and the canvas pans.

**When to revisit**: a real job fans out past ~20 tasks.

## Lineage — Tier 2 Full Replay

An MCP client can already do Tier 2 by hand: `run_job` with
`preservation_mode="FULL"`, then the lineage tools against the new run's
tables. Missing is a one-call `request_full_replay` that re-runs the original
job with its recorded kwargs, returns the new job's handle, and reports input
drift (row counts, old vs new). Design: `docs/architecture/lineage.md` (Tier 2).
Planned shape: `request_full_replay(reason: str) -> ReplayHandle` with
`ReplayHandle(original_job_id, replayed_job_id, drift: dict[str, int])` and
`replay_timeout` / `replay_failed` error kinds.

**When to revisit**: when Tier 1's static reasoning demonstrably fails on
real questions — a bug whose explanation lives only in an intermediate table
that cleanup has already dropped.

## Lineage in the UI

Lineage is reachable only over MCP (`aaiclick/server/mcp.py`); the UI has no
view of it. `@data` shows an object's rows but not where they came from.

- A lineage tab on the object (`@data … <object>`): the operation subgraph
  (`aaiclick/oplog/lineage.py`) rendered like the job graph (same dagre +
  React Flow stack), one node per table with its operation and rendered
  `sql_template`, dropped tables greyed out.
- Click a live node to open it in `@data`.
- Needs a REST route over the subgraph under the same read scope the MCP
  tools use; the SPA does not speak MCP.

**When to revisit**: when users ask "how did this value get here?" in the UI
rather than through an agent.

## ClickHouse ADBC Driver and Arrow-Native Results

**Revisit: 2027-02.** Assessed 2026-10 against ClickHouse's
[ADBC driver](https://clickhouse.com/blog/introducing-the-clickhouse-adbc-driver)
(Rust, v0.1.0). Not adopted:

- Sync-only API; aaiclick's ClickHouse client is async end to end.
- Speaks ClickHouse HTTP, same as clickhouse-connect — no transport gain.
- Ships as a native binary via `dbc install clickhouse`, not a wheel, so it
  cannot ride `pip install aaiclick` or the runner images.
- No `JSON` type, no schema discovery, Arrow↔ClickHouse type gaps.
- Local mode (chdb) already returns Arrow natively.

Adopt when the driver gains async, publishes to PyPI, and returns `JSON`.

Independent of ADBC, an Arrow-native read path is worth adding: the chdb
client already fetches an Arrow table and transposes it into row tuples, and
clickhouse-connect has `query_arrow`. An `Object.to_arrow()` / `to_polars()`
would skip the Python-list round trip on both backends.

## Binary-Safe Object Data

`.data()` returns `String` columns as text, so binary content — PNG bytes from a Parquet image
struct, for example — raises `UnicodeDecodeError` on read. `eurosat_landcover` works around it
with `base64Encode(...)` in a `Computed` column. A binary-safe read (a per-column `bytes` option,
or returning `bytes` for non-UTF-8 values) would drop the round trip.
