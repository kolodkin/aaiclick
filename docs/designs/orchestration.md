aaiclick Orchestration Backend Specification
---

Topology, deployment modes, execution layers and DB models: `docs/designs/architecture.md`.

Internal design reference, not published on the docs site. User guide: [docs/user_guide/orchestration/](../user_guide/orchestration/index.md).

# Decorators

**Implementation**: `aaiclick/orchestration/decorators.py`

<!-- design: retry-resets-to-pending -->
`@task`, `@job` and `job_test` / `ajob_test` are user API: [Tasks and Jobs](../user_guide/orchestration/tasks_and_jobs.md). A failure with retries left resets the task to `PENDING` with `attempt` incremented.

# Runners & Entry Types

**Implementation**: `aaiclick/orchestration/runner_config.py`

Three orthogonal dials:

- **image source** (per *task*, chosen by the user) — `NULL` (host subprocess), `prebuilt` (a named image) or `build` (built from the repo).
- **runner** (per *worker*, chosen by the deployment) — `docker` or `kubernetes`: container or Pod. See [Worker runner](architecture.md#worker-runner).
- **entry type** (per *task*) — `module` (import and run a Python entrypoint, default), `shell` (a literal argv) or `jvm` (a Java class name resolved by the `aaiclick-task-api` shim inside the image — `docs/designs/task_interface.md`).

<!-- design: entry-types-compose -->
They compose freely: a `shell` task means "run this argv, success = exit 0" on a host subprocess, container or Pod alike. `jvm` tasks are container-only.

## Image source

**Implementation**: `aaiclick/orchestration/image_injection.py`

The image is a **task** property: nullable `tasks.image_source` JSON (`build` or `prebuilt`); **`NULL` runs a host subprocess** on any worker. The job row carries no runner state, only the optional `resources` snapshot (`docs/designs/orchestration.md — "Kubernetes Runner"` "Configuration").

| Source     | How                                                                                               | When built              |
|------------|---------------------------------------------------------------------------------------------------|-------------------------|
| `build`    | git repo → `aaiclick-job:<sha>` image built from `git clone` + `docker buildx build` on buildkitd | build task in the graph |
| `prebuilt` | `image="python:3.12"` run verbatim, no build stage                                                | never                   |

<!-- design: selecting-image-source -->
**Selecting a source.** The user names the source and nothing else: `image=` (`run-job --image`, or `register-job --image` as default) for prebuilt; `build=True` (`--build`) for a git build, modified by `git_remote` / `git_sha` / `git_branch` / `dockerfile`. Each modifier falls through to the registration's default, then the remote's branch head (the working tree only when the remote is unknown too). Defaults resolve **at submission**, so `image_source` always names a concrete commit. `image` and the build fields are **mutually exclusive** (`runner_config.py`, `docker_config.py`). First match wins:

1. run `image` → `prebuilt`
2. run `build` or any build modifier → `build`
3. registration `image` → `prebuilt`
4. registration `build` → `build`
5. otherwise → `NULL`, a host subprocess

A run cannot turn a containerized registration back into a subprocess.

<!-- design: child-image-inheritance -->
**Children.** `run_job` stamps the resolved source onto the **entry task**; dynamic children inherit the committing task's image unless they declare their own (`create_task(image=... / git_*=...)`). `jvm` tasks must declare their own (`docs/designs/task_interface.md`). A shell/jvm parent's children may declare a build only from the parent's own `git_remote` (trusted, any scheme) or a prefix in the worker's `AAICLICK_CHILD_BUILD_REMOTES` (`https://` or `git@host:` only): the worker clones with its own git credentials, so the container must not name an arbitrary repo.

<!-- design: build-task-injection -->
**Build tasks.** Commit points inject one **ordinary build task** per distinct image identity (`sha256(git_remote, git_sha, dockerfile)`), host-pinned (`image_source=NULL`) and wired `build >> dependent` for every task on that image — the scheduler's dependency filter already guarantees no task is claimed before its image exists. Submission reads no build env; the **worker** running the build task picks the mode from two mutually exclusive variables:

<!-- design: build-modes -->
| Env var                    | Mode     | Build body                                                                       | Launch path   |
|----------------------------|----------|----------------------------------------------------------------------------------|---------------|
| `AAICLICK_REGISTRY=<host>` | registry | registry-first (`buildx imagetools inspect` → done), else clone + build `--push` | `docker pull` |
| `AAICLICK_LOCAL_BUILD=1`   | local    | daemon-cache-first (`docker image inspect` → done), else clone + build `--load`  | run directly  |

- Both set, or neither, fails the build task naming both variables.
- Local mode is single-host by construction (the image lives only in the building daemon), so a kubernetes worker refuses to start with it.
- Crash recovery is the ordinary task retry/reaper path.
- Cross-job dedup is the registry (or daemon cache) itself: concurrent same-SHA jobs may double-build — wasteful but correct.
- The container launch path never builds; it only derives the tag: `aaiclick-job:<sha>`, suffixed `-<dockerfile>` for a non-default Dockerfile, so two Dockerfiles at one commit are two images.

<!-- design: buildkitd-builds -->
**Builds run on buildkitd**, never on the host daemon: the build task drives the buildx remote driver at `AAICLICK_BUILDKIT_ADDR` (one builder per address + TLS settings, created on first use; optional `AAICLICK_BUILDKIT_TLS_{CACERT,CERT,KEY}`). Clone, default-Dockerfile scaffolding and push credentials stay in the worker; Dockerfile steps run in buildkitd's sandbox and see neither the worker's env nor `docker.sock`. `AAICLICK_PIP_INDEX_URL` / `AAICLICK_PIP_EXTRA_INDEX_URL` may carry a token, so they reach builds as BuildKit secrets (`pip_index_url`, `pip_extra_index_url`), never build-args. buildkitd does not know dockerd's `host-gateway`, so the worker resolves it in `AAICLICK_DOCKER_BUILD_ADD_HOST` to the bridge gateway IP. With `AAICLICK_GITHUB_APP_ID` + `AAICLICK_GITHUB_APP_PEM_FILE` set, a `github.com` clone (`execution/github_app.py`) mints an installation token per build — that repo only, `contents: read` — and passes it to the `git fetch` alone, through git's environment; it never reaches argv, the remote URL or buildkitd. If GitHub will not issue one, the clone proceeds without credentials under a logged warning; an unusable key fails the build. The compose stack and helm chart run a rootless buildkitd; the helm chart also confines its egress with a NetworkPolicy.

<!-- design: private-repo-split -->
**Private repos: the submitter resolves, the worker clones.** Git touches the remote twice, and each side uses its own access:

| Step                               | Where                                  | Credentials                               |
|------------------------------------|----------------------------------------|-------------------------------------------|
| Branch → SHA (`git ls-remote`)     | Submitter (CLI, API server, scheduler) | The submitting process's own git access   |
| Clone at the SHA (`git fetch`)     | Worker, in the build task              | GitHub App token, minted per build        |

- Private-repo jobs are submitted from the CLI, on a machine whose git already reaches the repo, so the first step needs nothing new.
- The App key lives on the worker alone. Giving it to the API server too would put a key that can read every installed repo on the most exposed process, to save typing `--git-sha`.
- Consequence: the API server and scheduler cannot resolve a private branch; they need an explicit `git_sha`. The upgrade path, if that ever matters, is a git credential helper command wired into the images, which covers every git call.

<!-- design: worker-prerequisites -->
**Worker prerequisites** beyond the [Worker runner](architecture.md#worker-runner) table (every `build` also needs `AAICLICK_BUILDKIT_ADDR`):

- **`docker`** — Docker daemon + CLI (`AAICLICK_DOCKER_BIN`, default `docker`) on every worker that may run the job, to `docker run` tasks and `--load` local builds.
- **`kubernetes` + `build`** — **requires `AAICLICK_REGISTRY`** (startup rejects `AAICLICK_LOCAL_BUILD`; a missing registry fails the build task). The build task needs the docker CLI with buildx but no daemon; the Pod pulls from the registry.
- **`kubernetes` + `prebuilt`** — no Docker; only cluster access (`kubectl`), the cluster pulls the image.
- **unset** — no Docker; subprocess tasks only, and a container task fails with a message naming the variable.

<!-- design: builder-preflight -->
After the cache check, a `build` preflights the builder (`docker buildx inspect --bootstrap`): a missing CLI, failed `buildx create`, unset `AAICLICK_BUILDKIT_ADDR` or unreachable buildkitd fails with an actionable error. Nothing falls back to the host daemon.

<!-- design: default-dockerfile -->
**Default Dockerfile.** When `dockerfile` is unset and the checkout has none, the build task writes a default (`execution/docker_scaffold.py`, from the detected root manifest) plus a `.dockerignore` for `.git` if the repo has none: a thin layer on `BASE_IMAGE` that copies the repo to `/src` and runs the install step the manifest calls for (`docs/user_guide/orchestration/runners.md` "Default Dockerfile"). Entrypoints import from there, so each directory on an entrypoint's path must be an importable package name.

- `BASE_IMAGE` is a build-arg forwarded on every build: `AAICLICK_BASE_IMAGE` on the worker (rc workers whose release tag is not promoted yet, dev installs), else `ghcr.io/kolodkin/aaiclick:v<worker's version>`. buildkitd pulls it, so a locally built base must be pushed to a registry first.
- A checked-in `Dockerfile` wins; an explicit `dockerfile=` path that is absent or resolves outside the checkout fails.
- The image key is unchanged — the fallback is a build-time detail, so a cached image keeps the base version of the worker that built it until the SHA changes (mixed-version fleets are unsupported anyway).
- This lets a repo of submitted job files (the sandbox) build without a platform-authored Dockerfile: the sandbox calls `run_job` with only `git_remote` / `git_sha` (`docs/user_guide/sandbox.md`).

# Task Execution

**Implementation**: `aaiclick/orchestration/execution/`

## ExecutionWorker Main Loop

**Implementation**: `aaiclick/orchestration/execution/execution_worker.py`

<!-- design: worker-main-loop -->
Polls for tasks, executes, updates status. Handles registration, heartbeats (30s), graceful shutdown and per-task lifecycle creation.

<!-- design: stop-between-iterations -->
`local_runtime` stops its worker with a `stop` event (also set by SIGTERM and a
STOPPING heartbeat), not a cancel: the loop ends between iterations, so a claim
in progress and its task finish first. Only a worker still busy after
`STOP_GRACE_S` (5 s) is cancelled. Why: a cancel inside a SQLite call makes
SQLAlchemy discard the connection unclosed, and its later garbage collection
raises aiosqlite's `ResourceWarning` wherever the process happens to be.

## Worker Liveness

Constants live in `models.py`.

<!-- design: worker-liveness -->
1. **`WORKER_TIMEOUT` is 10 minutes** — long enough that a live worker is never swept. Trade-off: a dead worker's tasks wait that long before takeover.
2. **Worker self-stop.** A worker stops itself when a heartbeat reports it STOPPED (the conditional update matched no row) or its last successful heartbeat is older than `SELF_STOP_AFTER` (80% of `WORKER_TIMEOUT`). It aborts its running task without reporting it, exits, and rejoins only as a new `execution_workers` row. Since `SELF_STOP_AFTER < WORKER_TIMEOUT`, a worker cut off from the DB has stopped by the time it is swept.
3. **Heartbeat never revives a STOPPED worker** — it updates only where `status != STOPPED`. This depends on rule 2, or a revived worker keeps running unseen.
4. **Worker lifetime and task lifetime are independent.** Ownership lives on the task (`tasks.execution_worker_id` + `tasks.claim_expires_at`), never on worker status. Sweeping a worker STOPPED leaves its tasks alone; a task is reclaimed to `PENDING_FAILURE_CLEANUP` only when its own claim expires. Each heartbeat renews the running task's claim; a refused renewal means the run was aborted, and the cancellation watcher terminates it. A task can outlive its worker (retried elsewhere); a worker outlives many tasks.
5. **Double processing cannot be fully avoided.** Tasks must be idempotent. Reclaiming an expired claim bumps `run_epoch`, so the lost owner's late status writes are rejected; a side effect that cannot be repeated safely (payments, emails) must carry the epoch itself and reject an old one.

## Task Claiming

**Implementation**: `aaiclick/orchestration/execution/claiming.py`

<!-- design: task-claiming -->
Atomically claims the oldest pending task whose dependencies are all satisfied, moving its job PENDING→RUNNING on first claim (per-backend strategy: [Deployment Modes](architecture.md#deployment-modes)).

# Job Management

**Implementation**: `aaiclick/orchestration/jobs/`

Queries live in `jobs/`; cancel and clear in `execution/claiming.py`.

<!-- design: cancel-and-clear -->
What cancel and clear do: [Managing Jobs](../user_guide/orchestration/managing_jobs.md).
Cancel updates the job and every non-terminal task in one transaction; clear
bumps each reset task's `run_epoch`, so an in-flight worker's late writes are
rejected.

<!-- design: cancel-detection -->
Workers detect cancellation by polling task status. **Known limitation**: CPU-bound tasks don't interrupt until they yield.

# Registered Jobs

**Implementation**: `aaiclick/orchestration/registered_jobs.py`

<!-- design: registered-job-catalog -->
Catalog of known jobs, separate from runs. Each entry stores entrypoint, optional cron schedule, default kwargs, preservation-mode default and enabled flag. Re-registering needs `replace=True`; enable/disable recompute `next_run_at`. Unregistering deletes the entry and nulls `registered_job_id` on its past runs.

## Preservation Config Precedence

<!-- design: preservation-precedence -->
`factories.py` resolves `preservation_mode` through the chain in
[Running Jobs — Preservation modes](../user_guide/orchestration/running_jobs.md#preservation-modes);
`create_job()` follows it like `run_job()`. `None` at a level falls through to
the next. Scheduled runs take the registration's default; manual runs can
override it.

## run_job

<!-- design: run-job-links-registration -->
Links to the `RegisteredJob` matching `name` if one exists (merging `kwargs` over its `default_kwargs`); otherwise runs standalone with `registered_job_id=None`. Creates a `MANUAL` Job plus its entry Task. Mode semantics: [ObjectContext — Preservation Modes](../user_guide/object_context.md#preservation-modes).

## Cron Scheduling

<!-- design: cron-scheduling -->
`BackgroundWorker` polls enabled jobs with `next_run_at <= NOW()` (~10s). Optimistic locking on `next_run_at` prevents duplicates; once the lock commits, each run goes through `run_job(run_type="SCHEDULED")`, so registration config (preservation mode, runner, image source) applies as for a manual run. Cron is parsed by `croniter`; `next_run_at` is recomputed on registration, enable, and after each run.

# CLI

**Implementation**: `aaiclick/orchestration/cli.py`

Worker and server commands are user-facing: [Deployment — Workers](../user_guide/deployment.md#workers) and [Deployment — Local mode](../user_guide/deployment.md#local-mode).

# Orchestration Operators

**Implementation**: `aaiclick/orchestration/operators.py`

<!-- design: operator-tasks -->
`map()` and `reduce()` return an **expander** task that fans out at runtime; the names below are the tasks it adds to the job graph.

| Task                                                | Role                                                                                          |
|-----------------------------------------------------|-----------------------------------------------------------------------------------------------|
| `map(cbk, obj, partition, args, kwargs) -> Task`    | Partitions the Object into Views, creates N `_map_part` children; result is the output.       |
| `_map_part`                                         | Applies `cbk(row, *args, **kwargs)` to each record; non-None returns are inserted into `out`. |
| `reduce(cbk, obj, partition, args, kwargs) -> Task` | Layered parallel reduction; result is the final single-row Object.                            |
| `_reduce_part`                                      | Calls `cbk(partition, output)`; the callback writes directly into the layer Object.           |
| `_finalize`                                         | Join task after the parts (or last layer); the expander returns it as data.                   |

## reduce()

<!-- design: reduce-layers -->
The callback contract is in [Parallel Operators](../user_guide/orchestration/parallel_operators.md). All layer Objects and tasks are created at once; each layer depends on the previous.

```
Layer 0  input=N      tasks=⌈N/P⌉   → layer_0_obj
Layer 1  input=⌈N/P⌉  tasks=⌈.../P⌉ → layer_1_obj
…continues until 1 row remains
```

<!-- design: reduce-empty-raises -->
Empty input raises `TypeError("reduce() of empty sequence with no initial value")`.

<!-- design: expander-hold -->
Consumers of the expander wait for every layer: the expander's data is the `_finalize` task after the last layer, and registering returned tasks copies every edge leaving the expander (or its group) onto `_finalize` (`execution/runner.py`). A group consumer stays a group edge, so members it gains later are held too. The same hold applies to any `task_result` whose data is one of its returned tasks.

## Graph Frame

<!-- design: graph-frame -->
Each call draws as one frame in the job graph:

- `map()` / `foreach()` / `reduce()` put the expander in a `map` / `foreach` / `reduce` group at definition time.
- At runtime the expander nests its parts group(s) (`parts`, or `layer_N`) under its own group and adds `_finalize` to it.

The frame commits one extra `groups` row per call but changes no scheduling:

- No edge touches the frame, so the dependency filter and the hold on `_finalize` are unchanged.
- The expander and `_finalize` are its direct members, hence fail-fast siblings; they never run at the same time, so the sibling abort has nothing to cancel.
- Job cleanup deletes the frame with the job's other groups.

The frame is linked only through membership (`group_id` / `parent_group_id`), so task registration (`orch_context.py`) visits a task's group and a group's parent before the node; otherwise the frame is never committed. If a user moves the expander into a group of their own, the frame is never committed and the parts nest under the user's group.

# Distributed Object Lifecycle

**Implementation**: `aaiclick/orchestration/lifecycle/`

<!-- design: lifecycle-refs -->
In distributed mode, Object table lifecycle lives in three PostgreSQL tables:

| Table                | PK                         | Purpose                                      |
|----------------------|----------------------------|----------------------------------------------|
| `table_context_refs` | `(table_name, context_id)` | Registry of which tasks created/used a table |
| `table_run_refs`     | `(table_name, run_id)`     | Active run references (incref/decref)        |
| `table_pin_refs`     | `(table_name, task_id)`    | Per-consumer pins protecting result tables   |

The background worker is the sole cleanup authority.

```
ExecutionWorker Process (spawns child per task)
├── OrchLifecycleHandler (per task, per child process)
│   ├── incref → insert into table_context_refs + table_run_refs
│   ├── decref → delete from table_run_refs
│   ├── pin → fan out: insert one pin_ref per downstream consumer
│   └── release_pins → delete every pin_ref held for this task
├── task_scope exit → decrefs ALL objects, stale-marks
├── BackgroundWorker (sole cleanup authority)
│   ├── DROP where no pin_refs AND no run_refs
│   ├── deletes context_refs + pin_refs alongside dropped tables
│   └── reclaims expired task claims → PENDING_FAILURE_CLEANUP
└── orch_context() — shared SQL session
```

- **Write-ahead incref**: `create_object()` increfs before `CREATE TABLE`, so a crash between the two is harmless (`DROP TABLE IF EXISTS`).
- **Local mode**: `LocalLifecycleHandler` wraps an asyncio table worker — immediate DROP on refcount 0, no PostgreSQL. See [ObjectContext](../user_guide/object_context.md).

## Pin Lifecycle

<!-- design: pin-lifecycle -->
Only at runtime — when a producer returns an Object — are both the `table_name` and the upstream `task_id` known; the consumers are found through the dependencies table. This is the only point where the table→task mapping exists.

```
Task A executes, returns Object(table=T)
  ├── PIN fans out one hop via the dependencies table:
  │   → inserts pin_ref(T, B.task_id), pin_ref(T, C.task_id)
  └── task_scope exit: decref all → run_refs removed, pin_refs protect T

Task B deserializes its inputs and runs
  ├── incref → run_ref(T, B.run_id)     ← FIFO queue
  └── on success: release_pins → delete pin_ref(*, B.task_id)  ← FIFO: after every incref

Task C fails
  └── pins kept: pin_ref(T, C.task_id) holds T for the retry;
      the failure pass drops it only once C settles to FAILED

All consumers succeeded or settled → 0 pin_refs, 0 run_refs → eligible for cleanup
```

<!-- design: child-pins -->
Dynamic children (map / reduce parts) exist only after their parent has pinned, so registering returned tasks pins each child on every ephemeral table its kwargs reference. The child releases them like any consumer.

## OrchLifecycleHandler

**Implementation**: `aaiclick/orchestration/orch_context.py`

<!-- design: pin-fanout-edges -->
Uses `task_id` as the `context_id` of context_refs. Pin fans out to consumers one dependency hop away through all four edge shapes (`dependency_graph.py`). A consumer releases all its pin_refs once its function returns successfully, including pins on tables it never reads (ordering edges).

## BackgroundWorker

**Implementation**: `aaiclick/orchestration/background/background_worker.py`

<!-- design: background-passes -->
Runs these passes every `poll_interval` (default 10s), in order:

1. **Failure / cancelled cleanup** — drops refs of failed and cancelled runs and settles them. Failure runs first: its fail-fast sweep cancels group siblings, which the cancelled pass then settles in the same cycle.
2. **Table cleanup** — DROPs tables with no pin_refs and no run_refs, skipping jobs with `"FULL"` preservation.
3. **Expired jobs** — deletes all data of jobs past `AAICLICK_JOB_TTL_DAYS` (CH tables, oplog, `task_logs`, SQL metadata), plus orphans: tables registered without a job (`job_id IS NULL`) older than the same TTL.
4. **Liveness** — expired heartbeats → workers STOPPED (cutoff `WORKER_TIMEOUT`); expired claims → tasks PENDING_FAILURE_CLEANUP.
5. **Job scheduling** — creates runs for registered jobs whose `next_run_at` is due.
6. **Sandbox files** — submits every `@job` of a pending sandbox file once.

<!-- design: failing-pass-isolated -->
One failing pass (e.g. a DB restart) is logged and does not stop the loop or the other passes.

<!-- design: background-shares-engine -->
Uses the caller's `orch_context` engine and CH client and owns neither: `local_runtime`
starts it in the server's context, `background start` in its own. The scheduled-run and
sandbox-run passes nest an `orch_context` only for a fresh task registry.

## View Lifecycle

Views share the underlying ClickHouse table with their source Object, which interacts with `table_run_refs` in a non-obvious way.

**`table_run_refs` is a set, not a counter.** The PK `(table_name, run_id)` allows one row per table per run (`INSERT … ON CONFLICT DO NOTHING`). A second `incref` in the same run is a no-op; the matching `decref` still deletes the one row.

<!-- design: view-lifecycle -->
**Views do not own lifecycle refs.** Only the source Object that registered the table (and actually inserted the `table_run_refs` row) issues the matching `decref`, so a View's `__del__` cannot delete the source's run_ref while the source is still alive.

**Within a task**, a View holds a Python reference to its source, keeping it alive as long as the View is. When the View is GC'd and the source has no other refs, the source is GC'd too and its `decref` fires normally.

**Across tasks**, Views use the same PIN mechanism as Objects:

```
Task A returns View(table=T)
  ├── pin fans out → pin_ref(T, B.task_id)
  └── task_scope exit → decref(T) [run_refs → 0, pin protects]

Task B deserializes View
  ├── fresh source = Object(table=T); registering it → INCREF(T)
  ├── view = View(source=source)   [view keeps source alive]
  └── release_pins() on success     [FIFO: after INCREF commits]
```

The deserialized source owns its ref and issues a normal `decref` at `task_scope` exit.

# Operation Provenance (Oplog)

With `object_context(oplog=...)` active, every Object operation in a task is logged. Spec: `docs/designs/lineage.md`.

# Task Logs

**Implementation**: `aaiclick/orchestration/logging.py`

<!-- design: task-logs-stream -->
Task stdout/stderr stream into the ClickHouse `task_logs` table every `LOG_FLUSH_INTERVAL` (2 s) with a running `seq` offset — long tasks are tailable live, and a killed run keeps everything flushed up to the last tick.

<!-- design: task-log-rows -->
- Only stdout/stderr are captured; `logging` is left alone, so a record reaches the log only if its handler writes there. A failing task prints its traceback to stderr.
- Each row carries its `stream` (`stdout`/`stderr`, kept apart by separate pipes) and a per-line `created_at` (emit time, not flush time); the UI colors lines by keyword (`src/lib/logTone.ts`).
- Rows are job-scoped: the background worker drops a job's `task_logs` with its `operation_log` on TTL expiry, so logs share the job's retention.

<!-- design: log-sink-per-runner -->
Every entry type writes through one sink, so log reads hit one host-independent source wherever the task ran. `module` tasks feed it in-process; otherwise the host pumps the process's pipes:

| Entry type | subprocess                        | docker                           | kubernetes                                          |
|------------|-----------------------------------|----------------------------------|-----------------------------------------------------|
| `module`   | task child: `capture_task_output` | container: `capture_task_output` | Pod: `capture_task_output`                          |
| `shell`    | task child: argv pipes            | host: `docker logs -f`           | host: `kubectl logs -f -c task` (merged → `stdout`) |
| `jvm`      | — (rejected at commit)            | host: `docker logs -f`           | host: `kubectl logs -f -c task` (merged → `stdout`) |

Host-side following is the default for every container entry type except `module`, so a new language SDK needs no logging code. A `module` container that exits without registering a run (bootstrap failed before `execute_task`: bad DB URL, broken image) has its output copied in by the host.

`AAICLICK_TASK_LOGS` (where output goes) is in the [user guide](../user_guide/orchestration/managing_jobs.md#task-logs).

## Run registration

<!-- design: run-registration -->
Each attempt is a `task_runs` row keyed by a snowflake `run_id`, opened by a
shared helper in `aaiclick/orchestration/execution/runner.py` that shell
vehicles call at launch. Shell log rows carry a real `run_id`, so task-log
reads (latest `task_runs` row by default) work for them unchanged.

## Flushing from the worker parent

<!-- design: shell-in-task-child -->
The worker parent runs `orch_context()` but never queries ClickHouse, so it
never opens the chdb session its children need. Shell tasks therefore run
inside the same spawned task child module tasks use, which opens its own
`orch_context` and streams inline — one code path for local (chdb) and
distributed (remote CH). A run killed mid-flight keeps everything flushed up
to the last 2 s tick.

# Kubernetes Runner

The Kubernetes runner executes each task in a fresh Pod built from the user's
repo at a specific git SHA — the [Docker runner](#runners--entry-types) model with
`docker run` swapped for a Pod. Both hand results back through the shared
`remote_task_results` transport.

Unlike the other runners, one kubernetes worker drives **many Pods at once**: a
reconciler over the namespace's task Pods, bounded by what the cluster can
schedule rather than by worker replicas, that re-adopts its Pods after a
restart.

<!-- design: cli-helper -->
`docker` and `kubectl` are both driven through one subprocess helper
(`aaiclick/orchestration/execution/cli.py`) that either captures output or tees
it live, which `kubectl logs -f` needs.

!!! info "Why the CLI, not `aiodocker` / `kubernetes_asyncio`"
    Neither Docker nor Kubernetes ships an *official* async client — both async
    libraries are third-party, so adopting them means two unrelated
    dependencies, not unification. The build path (`docker buildx build` on a
    remote buildkitd, secrets, `--add-host`, registry auth) is also far simpler
    via the CLI. A host that runs k8s jobs already has `kubectl`, exactly as
    docker jobs assume `docker`.

# Launch unit: a bare Pod

<!-- design: bare-pod -->
The worker creates a bare Pod with `restartPolicy: Never`, not a Kubernetes
`Job`. aaiclick already owns retries (`Task.max_retries` / `attempt`) and
dead-worker reaping; a `Job` controller's own backoff and re-creation would
duplicate and fight that. The worker is the sole authority on the Pod's
lifecycle.

<!-- design: pod-labels -->
Every Pod carries the labels `aaiclick/managed=true`, `aaiclick/job-id`,
`aaiclick/task-id` and `aaiclick/run-epoch`; the watch, the gate and restart
reclaim all key on them. The Pod kind (module / shell / jvm) comes from the
task's `entry_type`, not a label.

## Secrets owned by their Pod

<!-- design: secret-owned-by-pod -->
The per-attempt Secret holds the DB URLs (module) or `command_env` (shell), and
the worker may not list Secrets (`rbac.yaml`: create / delete only), so no
Secret may outlive its Pod. The Pod is created first (`kubectl apply -o json`
returns its `uid`), then the Secret with an `ownerReferences` entry to that uid;
the garbage collector removes the Secret however the Pod goes — worker delete,
eviction, manual delete. Until the Secret exists the Pod waits in
`CreateContainerConfigError`; a worker crash in between leaves a Pod that never
starts, which the not-started deadline fails and deletes.

# Result handoff via `remote_task_results`

**Implementation**: `aaiclick/orchestration/execution/remote_result.py`

<!-- design: remote-task-results -->
A Pod may land on a different node, so a bind-mounted file handoff has no
equivalent. The container writes a `remote_task_results` row — `success`,
`result_ref` (the serialized task result) or `error` — that the host reads back.
The Docker runner shares this transport.

<!-- design: result-epoch-fencing -->
The primary key is `(task_id, run_epoch)`. `run_epoch` is the fencing token
`clear_task` bumps and the worker captures at claim time. The host launches the
Pod with the epoch it claimed and reads the row back at that epoch. A concurrent
`clear_task` bumps the live epoch, so the Pod's row lands under the old epoch
(ignored), the host reads its own captured epoch, and terminal status writes
stay fenced as for every runner.

!!! warning "The Pod must never write `Task.status` or a terminal `task_runs` status"
    <!-- design: pod-never-writes-status -->
    Terminal writes happen only in the host's result handler, or in the
    background worker's expired-claim release. The Pod writes only its own
    `remote_task_results` row and, for module images, the `RUNNING` `task_runs`
    row `register_run` opens. Violating this reintroduces the double-write race
    the reaper invariant exists to prevent.

# Logs: Pod streams to ClickHouse

<!-- design: pod-logs -->
Module Pods stream stdout/stderr into the ClickHouse `task_logs` table from
inside the Pod, so `get_task_logs` reads them on the host with no node
coordination. Shell Pods have no aaiclick harness, so the host follows `kubectl
logs -f -c task` into `task_logs` once the task container runs, with
`command_env` in the per-attempt Secret and `in.json` / `out.json` moved through
the `io-in` / `io` helper containers — see `task_interface.md`.

# The reconciler

**Implementation**: `aaiclick/orchestration/execution/k8s_worker_loop.py`

`execution-worker start` runs the reconciler when `AAICLICK_RUNNER` is
`kubernetes` (the serial mp loop otherwise). Everything runs on one asyncio
event loop; per-tick cost is fixed, not per Pod.

```
+------------------------------------------------------+
| ExecutionWorker  (AAICLICK_RUNNER=kubernetes)        |
| +-----------+   +-----------------+   +------------+ |
| | Pod watch |-->| Pod-state map   |-->| Gate       | |
| +-----------+   +-----------------+   +------------+ |
|    | futures          | wake event        | open     |
|    |        +------------------------------------+   |
|    |        | Dispatcher: reclaim, claim, spawn  |   |
|    |        +------------------------------------+   |
|    v                   | create_task                 |
| +---------------------------+ +-----------+ +------+ |
| | Module coro | Shell coro  | | Heartbeat | |Status| |
| | Host task (mp child) x 1  | | 30 s      | | 1 s  | |
| +---------------------------+ +-----------+ +------+ |
+------------------------------------------------------+
```

<!-- design: reconciler -->
| Component   | Behaviour                                                                                                                                                                                                                                                                                          |
|-------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Pod watch   | One `kubectl get pods --watch-only --output-watch-events -l aaiclick/managed=true -o json` stream; updates the map, resolves per-Pod stage futures, wakes the dispatcher. On stream end: re-list, re-watch; a re-list on every heartbeat tick backstops events lost between list and stream start. |
| Pod state   | Labels, `spec.nodeName`, phase, `io-in` / `task` container states. **Done** = the `task` container terminated, or the Pod is gone — one rule for module and shell Pods (a shell Pod's `io` sidecar never exits).                                                                                   |
| Gate        | Pure function over the map, see [Capacity gate](#capacity-gate).                                                                                                                                                                                                                                   |
| Dispatcher  | Wakes on a Pod event or a 1 s tick; while the gate is open, claims (skipping capped jobs and, while one runs, host tasks) and spawns one coroutine per task. The first pass is restart reclaim.                                                                                                    |
| Module coro | Pod, then owned Secret → await done → read `remote_task_results` → delete the Pod.                                                                                                                                                                                                                 |
| Shell coro  | Stage `in.json` → Pod (+ Secret when `command_env`) → `io-in` running: `kubectl cp` → `task` running: `register_run`, follow logs → done: `kubectl exec` reads `out.json` → delete the Pod.                                                                                                        |
| Host task   | `image_source IS NULL` tasks (image builds, plain host tasks) keep the mp child, one at a time; the claim query skips them while one runs.                                                                                                                                                         |
| Heartbeat   | Every 30 s: worker heartbeat, one claim-renew UPDATE for every in-flight Pod run, then the stale-Pod sweep.                                                                                                                                                                                        |
| Status      | Every 1 s: one SELECT of each in-flight run's abort state plus its attempt's `RUNNING` `task_runs.started_at`. Drives cancellation and both deadlines.                                                                                                                                             |

<!-- design: pod-cancellation -->
A coroutine registers its Pod's futures **before** `kubectl apply`, so no event
is missed. Cancellation is delivered as `Task.cancel(reason)`: a plain cancel
(`cancel_job` / `clear_task`) deletes the Pod and reports `"cancelled"`; a
deadline reason deletes the Pod and reports that reason as the failure.

## Capacity gate

<!-- design: capacity-gate -->
Unscheduled Pods are the backpressure signal: Kubernetes (and any autoscaler —
cluster-level, outside aaiclick's RBAC) does the capacity accounting; the worker
only stops claiming while too many of its Pods wait for a node. A Pod is
unscheduled when it has no `spec.nodeName`; Pod tasks the watch has not reported
yet count as unscheduled too, so a burst of claims within one tick cannot
overshoot.

| Setting                 | Env var                          | Default           | Effect                                                |
|-------------------------|----------------------------------|-------------------|-------------------------------------------------------|
| `max_pending` (per job) | `AAICLICK_K8S_MAX_PENDING`       | 10                | A job at the cap is skipped by the claim; others flow |
| `max_pending_total`     | `AAICLICK_K8S_MAX_PENDING_TOTAL` | 4 × `max_pending` | Claiming pauses                                       |
| `max_pods`              | `AAICLICK_K8S_MAX_PODS`          | unset             | Optional cap on live (not done) Pods                  |
| `pending_timeout`       | `AAICLICK_K8S_PENDING_TIMEOUT`   | 900 s             | Not-started deadline, see [Deadlines](#deadlines)     |

<!-- design: quota-release -->
Counts are namespace-wide, so with several worker replicas the limits —
`max_pods` included — are shared, not per replica. A `ResourceQuota` rejection
of `kubectl apply` (`exceeded quota`) releases the claim back to `PENDING` under
a new epoch, with no attempt consumed. The task's `retry_after` keeps every
replica off it for 30 s, and the refused worker claims nothing meanwhile.

<!-- design: quota-in-flight-claim -->
A claim already in flight when the refusal lands cannot take the task back; it
may return another task, which is refused once too:

```mermaid
sequenceDiagram
    participant D as Dispatcher
    participant A as Task A run
    participant DB as Database
    participant K as Kubernetes
    D->>DB: claim
    DB-->>D: task A
    D->>A: start
    A->>K: kubectl apply
    D->>DB: claim (pause not set yet)
    K-->>A: exceeded quota
    Note over A: set the worker's pause
    A->>DB: release A, retry_after = now + 30 s
    DB-->>D: task B (A is skipped)
    D->>K: start B, apply refused, B released the same way
    Note over D: pause seen, no further claim
```

## Deadlines

<!-- design: deadlines -->
Both deadlines come from the aaiclick DB only — no Kubernetes timestamps, no
worker-local launch time — so they survive a restart and match what the UI
shows. A task counts as **started** once the attempt's `RUNNING` `task_runs`
row exists: `register_run` inside a module Pod, or the host's `register_run`
when a shell Pod's `task` container starts.

| Phase       | Deadline                              | On expiry                                                                                                                                                        |
|-------------|---------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Not started | `tasks.started_at + pending_timeout`  | Delete the Pod; fail with the scheduler message or container waiting reason (`ImagePullBackOff: …`), or "Pod running but the task never started"; normal retries |
| Started     | `task_runs.started_at + task timeout` | Delete the Pod; fail through normal retries                                                                                                                      |

One rule covers "never fits" and stuck image pulls: no event parsing, no message
classification, no extra RBAC. A doomed task costs `pending_timeout ×
(max_retries + 1)` before it fails for good; the error carries the reason.
Fail-fast was rejected because Kubernetes documents no reason meaning
"permanent": `ImagePullBackOff` covers transient and permanent causes,
`InvalidImageName` / `ErrImagePull` exist only in kubelet source, the
autoscaler's `NotTriggerScaleUp` also fires on "max size reached", and OCI
registry codes reach the Pod only as free text.

## Ownership and restart

<!-- design: ownership-restart -->
Ownership is `execution_worker_id` + `run_epoch`, as for every worker. A Pod
coroutine is **detached** before its cancel whenever the worker lets go of a
running Pod without finishing it; a detached coroutine deletes nothing.

- **Shutdown** (`SIGTERM`, `execution-worker stop`): stop claiming, detach every
  Pod coroutine, finish host tasks, deregister. The Pods keep running.
- **Heartbeat outage**: 1.5 heartbeat intervals of silence (failed calls are
  retried at a quarter interval, each bounded by it) detach every Pod coroutine
  — before `ADOPT_AFTER`, so no adopter overlaps a live driver. The next good
  heartbeat re-lists and takes the worker's own Pods back unless another worker
  adopted them; a bounded worker (`--max-tasks`) stays up for that even with
  nothing in flight. This replaces `SELF_STOP_AFTER` on kubernetes.
- **Shutdown before the Pod exists**: a detached coroutine whose Pod never
  reached the cluster releases the claim, so a rollout costs no attempt.
- **One cancel per coroutine**: deadlines and aborts cancel a coroutine once;
  its cleanup (`kubectl delete --wait=false`, log drain) runs shielded, so a
  result is never lost to a second cancel.
- **Lost ownership**: a claim-renew row that did not match is re-read — epoch
  changed (cleared / reaped) → cancel and delete the Pod; unchanged (adopted) →
  detach.
- **Adoption**: a worker may take a run whose owner is `STOPPED` or silent for
  `ADOPT_AFTER` (2 × `HEARTBEAT_INTERVAL`); adoption is fenced on the previous
  owner and the epoch, so two restarting replicas cannot both win.

<!-- design: restart-reclaim -->
On start (and after an outage) the worker lists the managed Pods, loads their
tasks and settles each one; the same pass without adoption runs on every
heartbeat tick as the **stale-Pod sweep**, so Pods of tasks reaped or cleared
during a long outage do not hold capacity:

| Task row                                  | Action                                                         |
|-------------------------------------------|----------------------------------------------------------------|
| `RUNNING`, epoch matches, owner gone      | Adopt → resume the coroutine at the Pod's stage (reclaim only) |
| Cancelling, epoch matches, owner gone     | Delete the Pod, release the cancelled run                      |
| Missing, epoch stale, or any other status | Delete the Pod                                                 |
| Owner alive                               | Leave                                                          |

<!-- design: adopted-pod-resume -->
An adopted module Pod is awaited where it is. An adopted shell Pod re-stages
`in.json` from the DB if `io-in` still waits, reuses the open `task_runs` row
and resumes the log follower with `--since-time` set to the last stored line
(second precision, so that line may repeat — log delivery across a restart is
at-least-once), or reads `out.json` if it is already done. Deadlines are
unchanged by adoption. An outage longer than `WORKER_TIMEOUT` (10 min) still
falls back to claim expiry and a retry; Pod-side claim renewal is in
`future.md`.

# Image build is shared

<!-- design: k8s-build-needs-registry -->
Kubernetes reuses the Docker build pipeline unchanged ("Image
source"): the injected build task builds and pushes on the worker host, and the
Pod pulls by tag. A `build` source therefore needs `AAICLICK_REGISTRY`:
`execution-worker start` rejects `AAICLICK_LOCAL_BUILD` on a kubernetes worker,
and a missing registry fails in the build task (prebuilt-only clusters need
none).

# Configuration

**Implementation**: `aaiclick/orchestration/kubernetes_config.py`

<!-- design: pod-config-env -->
The runner itself is the worker's: `AAICLICK_RUNNER=kubernetes` on the worker
Deployment ("Worker runner"). Cluster settings follow it —
they describe the cluster the worker is in, are the same for every job, and are
bound by the worker's RBAC (the helm Role is namespaced), so they live only in
the worker's environment, mirroring `AAICLICK_REGISTRY` and matching Argo's
`workflowDefaults` / Airflow's `AIRFLOW__KUBERNETES__*`:

| Field               | Environment variable                        |
|---------------------|---------------------------------------------|
| `namespace`         | `AAICLICK_K8S_NAMESPACE` (else `"default"`) |
| `service_account`   | `AAICLICK_K8S_SERVICE_ACCOUNT`              |
| `image_pull_secret` | `AAICLICK_K8S_IMAGE_PULL_SECRET`            |

The concurrency limits (`AAICLICK_K8S_MAX_PENDING`, `…_MAX_PENDING_TOTAL`,
`…_MAX_PODS`, `…_PENDING_TIMEOUT`) sit beside them, see
[Capacity gate](#capacity-gate).

<!-- design: job-resources -->
`resources` is the one per-job setting: a nullable JSON column
on `RegisteredJob` (default) and `Job` (per-run snapshot: `run_job` kwarg →
registration default → `None`), exposed on the Python API, `RegisterJobRequest`
and `RunJobRequest`, and checked to be a mapping at submission. It rides on the
job's dispatch record, not the Pod config, and is runner-shaped: the Pod
container `resources` here, `docker run` flags on docker
([Resources](../user_guide/orchestration/runners.md#resources)).

<!-- design: resolved-at-dispatch -->
Both are resolved on the **worker at dispatch** — the runner is picked from the
task and the worker, never from the job (a `NULL` `image_source` is a host
subprocess) — and handed to the Pod coroutines.
