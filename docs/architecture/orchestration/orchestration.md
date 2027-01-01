aaiclick Orchestration Backend Specification
---

Topology, deployment modes, execution layers and DB models: `docs/architecture/topology.md`, `docs/architecture/data_model.md`.

Internal design reference, not published on the docs site. User guide: [docs/user_guide/orchestration/](../../user_guide/orchestration/index.md).

# Decorators

**Implementation**: `aaiclick/orchestration/decorators.py`

`@task`, `@job` and `job_test` / `ajob_test` are user API: [Tasks and Jobs](../../user_guide/orchestration/tasks_and_jobs.md). A failure with retries left resets the task to `PENDING` with `attempt` incremented. <!-- req: task, define, retries, pending: a failure with retries left sets the task back to PENDING with the next attempt number -->

# Runners & Entry Types

**Implementation**: `aaiclick/orchestration/runner_config.py`

Three orthogonal dials:

- **image source** (per *task*, chosen by the user) — `NULL` (host subprocess), `prebuilt` (a named image) or `build` (built from the repo).
- **runner** (per *worker*, chosen by the deployment) — `docker` or `kubernetes`: container or Pod. See [Worker runner](../topology.md#worker-runner).
- **entry type** (per *task*) — `module` (import and run a Python entrypoint, default), `shell` (a literal argv) or `jvm` (a Java class name resolved by the `aaiclick-task-api` shim inside the image — `docs/architecture/orchestration/task_interface.md`).

They compose freely: a `shell` task means "run this argv, success = exit 0" on a host subprocess, container or Pod alike. A task without an image runs on the host, whatever runner the worker has. <!-- req: task, shell, place, no image --> `jvm` tasks are container-only. <!-- req: task, java, container only: a jvm task without a container runner fails -->

## Image source

**Implementation**: `aaiclick/orchestration/image_injection.py`

The image is a **task** property: nullable `tasks.image_source` JSON (`build` or `prebuilt`); **`NULL` runs a host subprocess** on any worker. The job row carries no runner state, only the optional `resources` snapshot (`docs/architecture/orchestration/kubernetes_runner.md` "Configuration").

| Source     | How                                                                                               | When built              |
|------------|---------------------------------------------------------------------------------------------------|-------------------------|
| `build`    | git repo → `aaiclick-job:<sha>` image built from `git clone` + `docker buildx build` on buildkitd | build task in the graph |
| `prebuilt` | `image="python:3.12"` run verbatim, no build stage                                                | never                   |

**Selecting a source.** The user names the source and nothing else: `image=` (`run-job --image`, or `register-job --image` as default) for prebuilt; `build=True` (`--build`) for a git build, modified by `git_remote` / `git_sha` / `git_branch` / `dockerfile`. Each modifier falls through to the registration's default, then the remote's branch head (the working tree only when the remote is unknown too). Defaults resolve **at submission**, so `image_source` always names a concrete commit. `image` and the build fields are **mutually exclusive** (`runner_config.py`, `docker_config.py`). First match wins:

1. run `image` → `prebuilt` <!-- req: image, source, order, run image: the image of a run beats a registered build -->
2. run `build` or any build modifier → `build` <!-- req: image, source, order, run build: a build asked for by the run beats a registered image -->
3. registration `image` → `prebuilt` <!-- req: image, source, order, registered image: a run without a source uses the registered image -->
4. registration `build` → `build` <!-- req: image, source, order, registered build: a run without a source uses the registered build -->
5. otherwise → `NULL`, a host subprocess <!-- req: image, source, order, none: with no source anywhere the task runs without an image -->

A run cannot turn a containerized registration back into a subprocess.

**Children.** `run_job` stamps the resolved source onto the **entry task**; dynamic children inherit the committing task's image unless they declare their own (`create_task(image=... / git_*=...)`). `jvm` tasks must declare their own (`docs/architecture/orchestration/task_interface.md`), <!-- req: image, source, child, inherited, by type: a jvm child does not inherit its parent's image, and no child inherits a jvm image --> and no child inherits a jvm image. A shell/jvm parent's children may declare a build only from the parent's own `git_remote` (trusted, any scheme) or a prefix in the worker's `AAICLICK_CHILD_BUILD_REMOTES` (`https://` or `git@host:` only): the worker clones with its own git credentials, so the container must not name an arbitrary repo.

**Build tasks.** Commit points inject one **ordinary build task** per distinct image identity (`sha256(git_remote, git_sha, dockerfile)`), host-pinned (`image_source=NULL`) <!-- req: image, build, task, one per image: tasks share a build task when repo, commit and Dockerfile are the same --> and wired `build >> dependent` for every task on that image — the scheduler's dependency filter already guarantees no task is claimed before its image exists. Submission reads no build env; <!-- req: image, build, task, any mode: the build task is created whatever the submitter's build settings --> the **worker** running the build task picks the mode from two mutually exclusive variables:

| Env var                    | Mode     | Build body                                                                       | Launch path   |
|----------------------------|----------|----------------------------------------------------------------------------------|---------------|
| `AAICLICK_REGISTRY=<host>` | registry | registry-first (`buildx imagetools inspect` → done), else clone + build `--push` | `docker pull` <!-- req: image, build, skipped: an image that the registry or the daemon already has is not built again --> |
| `AAICLICK_LOCAL_BUILD=1`   | local    | daemon-cache-first (`docker image inspect` → done), else clone + build `--load`  | run directly  |

- Both set, or neither, fails the build task naming both variables.
- Local mode is single-host by construction (the image lives only in the building daemon), so a kubernetes worker refuses to start with it.
- Crash recovery is the ordinary task retry/reaper path.
- A plain-HTTP registry (an in-cluster `registry:2`) answers the registry-first check too: when `imagetools inspect` is refused for speaking HTTPS, the worker asks the registry for the manifest over HTTP, directly (no proxy), with the Basic login from its Docker config when it has one. <!-- req: image, build, skipped, plain http: the check for an existing image also works against a plain HTTP registry, with its login -->
- Cross-job dedup is the registry (or daemon cache) itself: concurrent same-SHA jobs may double-build — wasteful but correct.
- The container launch path never builds; <!-- req: image, build, launch: starting a container never builds an image --> it only derives the tag: `aaiclick-job:<sha>`, suffixed `-<dockerfile>` for a non-default Dockerfile, so two Dockerfiles at one commit are two images. <!-- req: image, build, tag: the image tag is the commit, plus the Dockerfile when it is not the default -->

**Builds run on buildkitd**, never on the host daemon: the build task drives the buildx remote driver at `AAICLICK_BUILDKIT_ADDR` (one builder per address + TLS settings, created on first use; <!-- req: image, build, buildkitd, builder: each buildkitd address gets its own builder on first use --> optional `AAICLICK_BUILDKIT_TLS_{CACERT,CERT,KEY}`). <!-- req: image, build, buildkitd, tls: the TLS files are passed to the builder --> Clone, default-Dockerfile scaffolding and push credentials stay in the worker; Dockerfile steps run in buildkitd's sandbox and see neither the worker's env nor `docker.sock`. `AAICLICK_PIP_INDEX_URL` / `AAICLICK_PIP_EXTRA_INDEX_URL` may carry a token, so they reach builds as BuildKit secrets (`pip_index_url`, `pip_extra_index_url`), never build-args. <!-- req: image, dockerfile, secrets, not build args: the build command passes index URLs as secrets, not as build arguments --> buildkitd does not know dockerd's `host-gateway`, so the worker resolves it in `AAICLICK_DOCKER_BUILD_ADD_HOST` to the bridge gateway IP. <!-- req: image, build, buildkitd, host gateway: host-gateway is replaced by the bridge gateway IP --> With `AAICLICK_GITHUB_APP_ID` + `AAICLICK_GITHUB_APP_PEM_FILE` set, a `github.com` clone (`execution/github_app.py`) mints an installation token per build — that repo only, `contents: read` — and passes it to the `git fetch` alone, through git's environment; <!-- req: image, private repo, token, fetch only: only the git fetch command sees the token --> it never reaches argv, the remote URL or buildkitd. If GitHub will not issue one, the clone proceeds without credentials under a logged warning; an unusable key fails the build. <!-- req: image, private repo, settings, bad key: a key file that cannot sign fails the build --> The compose stack and helm chart run a rootless buildkitd; the helm chart also confines its egress with a NetworkPolicy.

**Private repos: the submitter resolves, the worker clones.** Git touches the remote twice, and each side uses its own access:

| Step                               | Where                                  | Credentials                               |
|------------------------------------|----------------------------------------|-------------------------------------------|
| Branch → SHA (`git ls-remote`)     | Submitter (CLI, API server, scheduler) | The submitting process's own git access <!-- req: image, private repo, branch: the submitter resolves a branch to its commit with its own git access --> |
| Clone at the SHA (`git fetch`)     | Worker, in the build task              | GitHub App token, minted per build <!-- req: image, private repo, token, clone: the worker clones with the App token --> |

- Private-repo jobs are submitted from the CLI, on a machine whose git already reaches the repo, so the first step needs nothing new.
- The App key lives on the worker alone. Giving it to the API server too would put a key that can read every installed repo on the most exposed process, to save typing `--git-sha`.
- Consequence: the API server and scheduler cannot resolve a private branch; they need an explicit `git_sha`. The upgrade path, if that ever matters, is a git credential helper command wired into the images, which covers every git call.

**Worker prerequisites** beyond the [Worker runner](../topology.md#worker-runner) table (every `build` also needs `AAICLICK_BUILDKIT_ADDR`):

- **`docker`** — Docker daemon + CLI (`AAICLICK_DOCKER_BIN`, default `docker`) on every worker that may run the job, to `docker run` tasks and `--load` local builds.
- **`kubernetes` + `build`** — **requires `AAICLICK_REGISTRY`** (startup rejects `AAICLICK_LOCAL_BUILD`; a missing registry fails the build task). The build task needs the docker CLI with buildx but no daemon; the Pod pulls from the registry.
- **`kubernetes` + `prebuilt`** — no Docker; only cluster access (`kubectl`), the cluster pulls the image.
- **unset** — no Docker; subprocess tasks only, and a container task fails with a message naming the variable.

After the cache check, a `build` preflights the builder (`docker buildx inspect --bootstrap`): a missing CLI, failed `buildx create`, unset `AAICLICK_BUILDKIT_ADDR` or unreachable buildkitd fails with an actionable error. <!-- req: image, build, buildkitd, unusable: a build without a working builder fails and names the reason --> Nothing falls back to the host daemon. <!-- req: image, build, buildkitd, no fallback -->

**Default Dockerfile.** When `dockerfile` is unset and the checkout has none, the build task writes a default (`execution/docker_scaffold.py`, from the detected root manifest) plus a `.dockerignore` for `.git` if the repo has none: <!-- req: image, dockerfile, default, dockerignore: the default build leaves .git out, and keeps a .dockerignore the repo has --> a thin layer on `BASE_IMAGE` that copies the repo to `/src` and runs the install step the manifest calls for (`docs/user_guide/orchestration/runners.md` "Default Dockerfile"). Entrypoints import from there, so each directory on an entrypoint's path must be an importable package name.

- `BASE_IMAGE` is a build-arg forwarded on every build: `AAICLICK_BASE_IMAGE` on the worker (rc workers whose release tag is not promoted yet, dev installs), else `ghcr.io/kolodkin/aaiclick:v<worker's version>`. <!-- req: image, dockerfile, base, choice: AAICLICK_BASE_IMAGE wins over the released image of the worker's version --> buildkitd pulls it, so a locally built base must be pushed to a registry first.
- A checked-in `Dockerfile` wins. <!-- req: image, dockerfile, checked in: a Dockerfile in the repo is used as it is -->
- An explicit `dockerfile=` path that resolves outside the checkout fails. <!-- req: image, dockerfile, explicit, outside -->
- The image key is unchanged — <!-- req: image, dockerfile, default, same image: every way to name the default Dockerfile gives the same image --> the fallback is a build-time detail, so a cached image keeps the base version of the worker that built it until the SHA changes (mixed-version fleets are unsupported anyway).
- This lets a repo of submitted job files (the sandbox) build without a platform-authored Dockerfile: the sandbox calls `run_job` with only `git_remote` / `git_sha` (`docs/user_guide/sandbox.md`).

# Task Execution

**Implementation**: `aaiclick/orchestration/execution/`

## ExecutionWorker Main Loop

**Implementation**: `aaiclick/orchestration/execution/execution_worker.py`

Polls for tasks, executes, updates status.

- A worker registers itself with its host and process id. <!-- req: worker, execution, register -->
- It sends a heartbeat every 30 s, also while a task runs. <!-- req: worker, execution, heartbeat: a worker sends heartbeats while a task runs -->
- A multi-process worker runs each task in a child process. <!-- req: worker, execution, child process -->

`local_runtime` stops its worker with a `stop` event (also set by SIGTERM and a
STOPPING heartbeat), not a cancel: the loop ends between iterations, so a claim
in progress and its task finish first. <!-- req: worker, execution, stop, claim finishes: a local worker that stops finishes the task it has just taken --> Only a worker still busy after
`STOP_GRACE_S` (5 s) is cancelled. <!-- req: worker, execution, stop, still busy: a server that shuts down never leaves its worker running --> Why: a cancel inside a SQLite call makes
SQLAlchemy discard the connection unclosed, and its later garbage collection
raises aiosqlite's `ResourceWarning` wherever the process happens to be.

## Worker Liveness

Constants live in `models.py`.

1. **`WORKER_TIMEOUT` is 10 minutes** — long enough that a live worker is never swept. Trade-off: a dead worker's tasks wait that long before takeover.
2. **Worker self-stop.** A worker stops itself when a heartbeat reports it STOPPED (the conditional update matched no row) or its last successful heartbeat is older than `SELF_STOP_AFTER` (80% of `WORKER_TIMEOUT`). <!-- req: worker, execution, self stop: a worker that was marked stopped, or cannot send heartbeats, stops itself --> It aborts its running task without reporting it, exits, <!-- req: worker, execution, self stop, no report: a worker that stops itself ends its task without reporting a result --> and rejoins only as a new `execution_workers` row. Since `SELF_STOP_AFTER < WORKER_TIMEOUT`, a worker cut off from the DB has stopped by the time it is swept.
3. **Heartbeat never revives a STOPPED worker** — it updates only where `status != STOPPED`. <!-- req: worker, execution, heartbeat, stopped worker: a heartbeat does not bring a stopped worker back --> This depends on rule 2, or a revived worker keeps running unseen.
4. **Worker lifetime and task lifetime are independent.** Ownership lives on the task (`tasks.execution_worker_id` + `tasks.claim_expires_at`), never on worker status. Sweeping a worker STOPPED leaves its tasks alone; <!-- req: worker, execution, claim, dead worker: a task of a dead worker runs on until its own claim expires --> a task is reclaimed to `PENDING_FAILURE_CLEANUP` only when its own claim expires. Each heartbeat renews the running task's claim; <!-- req: worker, execution, claim, renewed: a claim is renewed while its worker owns the task, and refused after a clear --> a refused renewal means the run was aborted, and the cancellation watcher terminates it. A task can outlive its worker (retried elsewhere); a worker outlives many tasks.
5. **Double processing cannot be fully avoided.** Tasks must be idempotent. Reclaiming an expired claim bumps `run_epoch`, so the lost owner's late status writes are rejected; <!-- req: worker, execution, claim, late write: a task that was taken back gets a new attempt number, so its old worker can no longer write --> a side effect that cannot be repeated safely (payments, emails) must carry the epoch itself and reject an old one.

## Task Claiming

**Implementation**: `aaiclick/orchestration/execution/claiming.py`

How a worker picks its next task (per-backend strategy: [Deployment Modes](../topology.md#deployment-modes)):

- The oldest job comes first. <!-- req: worker, execution, pick, oldest job -->
- A task is picked only when all tasks and groups before it have completed. <!-- req: worker, execution, pick, dependencies -->
- The first pick sets the job to RUNNING. <!-- req: worker, execution, pick, job running -->
- Two workers never get the same task. <!-- req: worker, execution, pick, one worker -->
- A cancel that comes between the look and the pick wins. <!-- req: worker, execution, pick, cancelled -->

# Cache Directories

**Implementation**: `aaiclick/orchestration/cache.py`

What a task sees:
[Cache directories](../../user_guide/orchestration/runners.md#cache-directories).

One root per deployment, `AAICLICK_CACHE_DIR` on the worker, holding
`global/` and `jobs/<job_id>/`. A task reaches its two folders per runner:

| Runner     | The task's global and job folder                                                                    |
|------------|-----------------------------------------------------------------------------------------------------|
| subprocess | The worker's own paths                                                                              |
| docker     | `<host root>/global` and `/jobs/<job_id>`, bind-mounted <!-- req: task, cache, volume, docker: a docker task gets its two cache folders as bind mounts --> |
| kubernetes | Claim `AAICLICK_K8S_CACHE_PVC`, `subPath` `global` and `jobs/<job_id>`, in the `task` container only <!-- req: task, cache, volume, kubernetes: a Pod's task container gets the cache claim, its helpers do not --> |

The docker host root is `AAICLICK_DOCKER_CACHE_DIR`, else an explicitly set
`AAICLICK_CACHE_DIR`.

- **Container paths are fixed**: `/tmp/aaiclick-cache/global` and
  `/tmp/aaiclick-cache/job`, always in the two variables, mounted or not.
- **The worker creates** the two scope folders before a container launch,
  world-writable like the docker IO dir, so an image of any uid can write. <!-- req: task, cache, volume, any user: the scope folders are writable for any user -->
  It must therefore see the root. A task running in the worker does the same
  for its scope, <!-- req: task, cache, volume, any user, worker task: a task in the worker leaves the scope folders writable for containers --> and refuses a named folder that is a symlink: a container
  could point it anywhere on the worker's host.
- **Injection**: the runner binds each cache parameter after resolving
  kwargs, so a stored kwarg of that name never reaches the function. In a
  container the path comes from the two variables; in a worker process from
  the root and the job id, since tasks of several jobs share its environment.

**Why `/tmp`:** it is writable for a non-root image when nothing is mounted,
and outside `AAICLICK_IO_DIR`, which docker copies back whole.

**Why operator config, not a job setting:** `--volume` stays off the per-job
docker allowlist; a job choosing its mounts would own the worker host.

Startup checks:
[Cache volume](../../user_guide/deployment.md#cache-volume). The host path goes
into a `-v` flag verbatim, hence no `:` or `,`.

## Job cache sweep

**Implementation**: `aaiclick/orchestration/execution/cache_sweep.py`

Every worker sweeps its own root at start and every 60 s, removing each folder
under `jobs/` whose job row has ended. <!-- req: task, cache, removal, only ended: folders of running or unknown jobs stay -->

- A folder with no job row, or with a non-numeric name, is left alone: another
  deployment may share the root.
- A folder is renamed to `.<job_id>.<ns>.removing` and deleted under that
  name, so a job re-run meanwhile starts on a new folder; a worker's first
  sweep finishes removals that were interrupted. <!-- req: task, cache, removal, resumes: a sweep finishes a removal that was cut short -->
- Removal is best effort: a folder the worker cannot delete, written by
  another uid, is logged once and skipped from then on. <!-- req: task, cache, removal, warns once: a folder that cannot be deleted is logged once --> It does not block the job's next removal. <!-- req: task, cache, removal, resumes, stuck -->
- Several workers may sweep one root at the same time. <!-- req: task, cache, removal, several workers -->

**Why the worker, not the background worker:** the worker always sees its own
root, in local mode and with no volume configured too, and already needs it to
create the scope folders.

# Job Management

**Implementation**: `aaiclick/orchestration/jobs/`

Queries live in `jobs/`; cancel and clear in `execution/claiming.py`.

What cancel and clear do: [Managing Jobs](../../user_guide/orchestration/managing_jobs.md).
Cancel updates the job and every non-terminal task in one transaction; clear
bumps each reset task's `run_epoch`, so an in-flight worker's late writes are
rejected. <!-- req: task, clear, late writes: after a clear, the old run can no longer write the task's status -->

Workers detect cancellation by polling task status and kill the running task. <!-- req: job, cancel, running task: a worker kills the running task of a cancelled job --> **Known limitation**: CPU-bound tasks don't interrupt until they yield.

# Registered Jobs

**Implementation**: `aaiclick/orchestration/registered_jobs.py`

Catalog of known jobs, separate from runs. Each entry stores entrypoint, optional cron schedule, default kwargs, preservation-mode default and enabled flag. Re-registering needs `replace=True`; enable/disable recompute `next_run_at`. Unregistering deletes the entry and nulls `registered_job_id` on its past runs.

## Preservation Config Precedence

`factories.py` resolves `preservation_mode` through the chain in
[Running Jobs — Preservation modes](../../user_guide/orchestration/running_jobs.md#preservation-modes);
`create_job()` follows it like `run_job()`. <!-- req: job, preservation, order, environment, create job: create_job takes the mode from the environment too --> `None` at a level falls through to
the next. Scheduled runs take the registration's default; manual runs can
override it.

## run_job

Links to the `RegisteredJob` matching `name` if one exists (merging `kwargs` over its `default_kwargs`); otherwise runs standalone with `registered_job_id=None`. Creates a `MANUAL` Job plus its entry Task. <!-- req: job, run, entry task: a run creates a MANUAL job with one entry task --> Mode semantics: [ObjectContext — Preservation Modes](../../user_guide/object_context.md#preservation-modes).

## Cron Scheduling

`BackgroundWorker` polls enabled jobs with `next_run_at <= NOW()` (~10s). Optimistic locking on `next_run_at` prevents duplicates; <!-- req: job, schedule, due, once: one due time gives one run, even when the check runs twice --> once the lock commits, each run goes through `run_job(run_type="SCHEDULED")`, so registration config (preservation mode, runner, image source) applies as for a manual run. Cron is parsed by `croniter`; `next_run_at` is recomputed on registration, enable, and after each run. <!-- req: job, schedule, next run: the next run is the first cron time after now -->

# CLI

**Implementation**: `aaiclick/orchestration/cli.py`

Worker and server commands are user-facing: [Deployment — Workers](../../user_guide/deployment.md#workers) and [Deployment — Local mode](../../user_guide/deployment.md#local-mode).

# Orchestration Operators

**Implementation**: `aaiclick/orchestration/operators.py`

`map()` and `reduce()` return an **expander** task that fans out at runtime; the names below are the tasks it adds to the job graph.

| Task                                                | Role                                                                                          |
|-----------------------------------------------------|-----------------------------------------------------------------------------------------------|
| `map(cbk, obj, partition, args, kwargs) -> Task`    | Partitions the Object into Views, creates N `_map_part` children; result is the output.       |
| `_map_part`                                         | Applies `cbk(row, *args, **kwargs)` to each record; non-None returns are inserted into `out`. |
| `reduce(cbk, obj, partition, args, kwargs) -> Task` | Layered parallel reduction; result is the final single-row Object.                            |
| `_reduce_part`                                      | Calls `cbk(partition, output)`; the callback writes directly into the layer Object.           |
| `_finalize`                                         | Join task after the parts (or last layer); the expander returns it as data.                   |

## reduce()

The callback contract is in [Parallel Operators](../../user_guide/orchestration/parallel_operators.md). All layer Objects and tasks are created at once; each layer depends on the previous. <!-- req: task, parallel, reduce, layers: reduce() creates one layer of tasks after another until a single row remains -->

```
Layer 0  input=N      tasks=⌈N/P⌉   → layer_0_obj
Layer 1  input=⌈N/P⌉  tasks=⌈.../P⌉ → layer_1_obj
…continues until 1 row remains
```

Empty input raises `TypeError("reduce() of empty sequence with no initial value")`. <!-- req: task, parallel, reduce, empty: reduce() of an empty Object fails with a TypeError -->

Consumers of the expander wait for every layer: the expander's data is the `_finalize` task after the last layer, and registering returned tasks copies every edge leaving the expander (or its group) onto `_finalize` (`execution/runner.py`). A group consumer stays a group edge, so members it gains later are held too. <!-- req: task, parallel, hold, late member: a task added later to a consumer group also waits for the last layer --> The same hold applies to any `task_result` whose data is one of its returned tasks.

## Graph Frame

Each call draws as one frame in the job graph: <!-- req: task, parallel, frame: a map, foreach or reduce call is one group in the job graph, with its parts nested in it -->

- `map()` / `foreach()` / `reduce()` put the expander in a `map` / `foreach` / `reduce` group at definition time.
- At runtime the expander nests its parts group(s) (`parts`, or `layer_N`) under its own group and adds `_finalize` to it.

The frame commits one extra `groups` row per call but changes no scheduling:

- No edge touches the frame, so the dependency filter and the hold on `_finalize` are unchanged.
- The expander and `_finalize` are its direct members, hence fail-fast siblings; they never run at the same time, so the sibling abort has nothing to cancel.
- Job cleanup deletes the frame with the job's other groups.

The frame is linked only through membership (`group_id` / `parent_group_id`), so task registration (`orch_context.py`) visits a task's group and a group's parent before the node; otherwise the frame is never committed. If a user moves the expander into a group of their own, the frame is never committed and the parts nest under the user's group.

# Distributed Object Lifecycle

**Implementation**: `aaiclick/orchestration/lifecycle/`

In distributed mode, Object table lifecycle lives in three PostgreSQL tables:

| Table                | PK                         | Purpose                                      |
|----------------------|----------------------------|----------------------------------------------|
| `table_context_refs` | `(table_name, context_id)` | Which tasks created/used a table             |
| `table_run_refs`     | `(table_name, run_id)`     | Active run references (incref/decref)        |
| `table_pin_refs`     | `(table_name, task_id)`    | Per-consumer pins protecting result tables   |

The background worker is the sole cleanup authority:

- A table with a run ref is kept. <!-- req: object, cleanup, run ref, active -->
- A table with a pin ref is kept. <!-- req: object, cleanup, pin ref -->
- A crashed run's refs are removed, and then its tables are dropped. <!-- req: object, cleanup, crashed run -->
- A run ref lasts until `task_scope` exit, even when the task no longer refers to the table. <!-- req: object, cleanup, run ref, until exit -->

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
- **Local mode**: `LocalLifecycleHandler` wraps an asyncio table worker — immediate DROP on refcount 0, no PostgreSQL. See [ObjectContext](../../user_guide/object_context.md).

## Pin Lifecycle

Only at runtime — when a producer returns an Object — are both the `table_name` and the upstream `task_id` known; the consumers are found through the dependencies table. This is the only point where the table→task mapping exists.

- The result is pinned once for each consumer. <!-- req: object, cleanup, pin, per consumer -->
- A consumer that succeeds releases its pins. <!-- req: object, cleanup, pin, released -->
- A consumer that will retry keeps its pins, so the retry finds its inputs. <!-- req: object, cleanup, pin, retry -->
- A consumer that settles to FAILED loses its pins. <!-- req: object, cleanup, pin, failed -->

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

Dynamic children (map / reduce parts) exist only after their parent has pinned, so registering returned tasks pins each child on every ephemeral table its kwargs reference. <!-- req: object, cleanup, pin, children: a dynamic child is pinned on every temporary table its arguments name --> The child releases them like any consumer.

## OrchLifecycleHandler

**Implementation**: `aaiclick/orchestration/orch_context.py`

Uses `task_id` as the `context_id` of context_refs. Pin fans out to consumers one dependency hop away through all four edge shapes (`dependency_graph.py`); task to task is the plain case:

- A task before a group pins its result for each member. <!-- req: object, cleanup, pin, task to group -->
- A group before a task pins each member's result for the task. <!-- req: object, cleanup, pin, group to task -->
- A group before a group pins each member's result for the members of the next, not for its siblings. <!-- req: object, cleanup, pin, group to group -->
- A consumer also releases the pins on tables it never reads (ordering edges). <!-- req: object, cleanup, pin, ordering edge -->

## BackgroundWorker

**Implementation**: `aaiclick/orchestration/background/background_worker.py`

Runs these passes every `poll_interval` (default 10s), in order:

1. **Failure / cancelled cleanup** — drops refs of failed and cancelled runs and settles them. Failure runs first: its fail-fast sweep cancels group siblings, which the cancelled pass then settles in the same cycle. <!-- req: worker, background, failed job: a job fails once its cancelled sibling tasks are settled -->
2. **Table cleanup** — DROPs tables with no pin_refs and no run_refs, <!-- req: worker, background, tables: a table that nothing uses is dropped --> except one that a task of a `"FULL"` preservation job refers to.
3. **Expired jobs** — deletes all data of jobs past `AAICLICK_JOB_TTL_DAYS`:
    - It deletes the job's ClickHouse tables, operation log and SQL rows including `task_logs`, and nothing of any other job. <!-- req: worker, background, expired job: deleting a job deletes its logs and operation log, and those of no other job -->
    - Operation log rows without a job go once they are older than the same TTL.
    - A job's tables are its `j_<job_id>_*` ones and the `t_*` ones its tasks have in `table_context_refs`.
    - A `t_*` table that several jobs use is dropped with the last of them. <!-- req: worker, background, shared table: a table that several jobs use is dropped with the last of them -->
    - The job's SQL rows stay until all its tables are dropped. <!-- req: worker, background, expired job, failed drop: a job is kept until all its tables are dropped -->
    - With ClickHouse off there is no operation log to purge, and the job's SQL rows are deleted. <!-- req: deploy, modes, no clickhouse, cleanup -->
4. **Liveness** — handles expired heartbeats and claims:
    - A worker without heartbeats for `WORKER_TIMEOUT` becomes STOPPED. <!-- req: worker, background, dead worker: a worker without heartbeats is marked stopped -->
    - A task whose claim expired becomes PENDING_FAILURE_CLEANUP.
5. **Job scheduling** — creates runs for registered jobs whose `next_run_at` is due.
6. **Sandbox files** — submits every `@job` of a pending sandbox file once. <!-- req: worker, background, sandbox: every job of a sandbox file is started once -->

One failing pass (e.g. a DB restart) is logged and does not stop the loop or the other passes. <!-- req: worker, background, failing pass: a failing pass does not stop the others -->

Uses the caller's `orch_context` engine and CH client and owns neither: <!-- req: worker, background, shared engine: the background worker uses the server's database connection pool --> `local_runtime`
starts it in the server's context, `background start` in its own. The scheduled-run and
sandbox-run passes nest an `orch_context` only for a fresh task registry.

## View Lifecycle

Views share the underlying ClickHouse table with their source Object, which interacts with `table_run_refs` in a non-obvious way.

**`table_run_refs` is a set, not a counter.** The PK `(table_name, run_id)` allows one row per table per run (`INSERT … ON CONFLICT DO NOTHING`). A second `incref` in the same run is a no-op; the matching `decref` still deletes the one row.

**Views do not own lifecycle refs.** Dropping a View never drops the table its source still uses. <!-- req: object, view, lifecycle, source kept --> Only the source Object that registered the table (and actually inserted the `table_run_refs` row) issues the matching `decref`, so a View's `__del__` cannot delete the source's run_ref while the source is still alive.

**Within a task**, a View holds a Python reference to its source, keeping it alive as long as the View is. When the View is GC'd and the source has no other refs, the source is GC'd too and its `decref` fires normally.

**Across tasks**, Views use the same PIN mechanism as Objects, and arrive with their computed, renamed and exploded columns: <!-- req: object, view, lifecycle, across tasks: a View passed to another task keeps its computed, renamed and exploded columns -->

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

With `object_context(oplog=...)` active, every Object operation in a task is logged. Spec: `docs/architecture/lineage.md`.

# Task Logs

**Implementation**: `aaiclick/orchestration/logging.py`

Task stdout/stderr stream into the SQL `task_logs` table every `LOG_FLUSH_INTERVAL` (2 s) — long tasks are tailable live, and a killed run keeps everything flushed up to the last tick. Lines are ordered by a row id the database assigns on insert, not a per-run counter, so a second follower of the same run appends after the lines already stored. <!-- req: task, logs, live, second follower: a worker that adopts a running Pod loses none of the lines stored before it -->

- Only stdout/stderr are captured; `logging` is left alone, so a record reaches the log only if its handler writes there. A failing task prints its traceback to stderr, even when its entrypoint cannot be imported. <!-- req: task, logs, captured, traceback: a task that cannot be imported still leaves its traceback in the log -->
- Each row carries its `stream` (`stdout`/`stderr`, kept apart by separate pipes) <!-- req: task, logs, captured, stream: each log line keeps whether it came from stdout or stderr --> and a per-line `created_at` (emit time, not flush time); the UI colors lines by keyword (`src/lib/logTone.ts`).
- Rows are job-scoped: the background worker deletes a job's `task_logs` with its other SQL rows on TTL expiry, so logs share the job's retention.

Every entry type writes through one sink, so log reads hit one host-independent source wherever the task ran. `module` tasks feed it in-process; otherwise the host pumps the process's pipes:

| Entry type | subprocess                        | docker                           | kubernetes                                          |
|------------|-----------------------------------|----------------------------------|-----------------------------------------------------|
| `module`   | task child: `capture_task_output` | container: `capture_task_output` | Pod: `capture_task_output` <!-- req: task, logs, source, module: a module container captures its own output, so the host adds nothing --> |
| `shell`    | task child: argv pipes            | host: `docker logs -f`           | host: `kubectl logs -f -c task` (merged → `stdout`) <!-- req: task, logs, source, shell: a shell task's output is pumped into the log by the process that started it --> |
| `jvm`      | — (rejected at commit)            | host: `docker logs -f`           | host: `kubectl logs -f -c task` (merged → `stdout`) <!-- req: task, logs, source, jvm: the host follows a jvm container's output into the log --> |

Host-side following is the default for every container entry type except `module`, so a new language SDK needs no logging code. A `module` container that exits without registering a run (bootstrap failed before `execute_task`: bad DB URL, broken image) has its output copied in by the host. <!-- req: task, logs, source, bootstrap failure: the output of a module container that died before the task ran is copied in by the host -->

`AAICLICK_TASK_LOGS` (where output goes) is in the [user guide](../../user_guide/orchestration/managing_jobs.md#task-logs).

## Run registration

Each attempt is a `task_runs` row keyed by its `run_id`, <!-- req: task, logs, attempt: each attempt has its own run row and its own log --> opened by a
shared helper in `aaiclick/orchestration/execution/runner.py` that shell
vehicles call at launch. Shell log rows carry a real `run_id`, so task-log
reads (latest `task_runs` row by default) work for them unchanged.

## Flushing from the worker parent

The worker parent runs `orch_context()` but never queries ClickHouse, so it
never opens the chdb session its children need. Shell tasks therefore run
inside the same spawned task child module tasks use, <!-- req: task, shell, place, child, logs: a shell task in a task child streams its output to task_logs --> which opens its own
`orch_context` and streams inline — one code path for local (chdb) and
distributed (remote CH). A run killed mid-flight keeps everything flushed up
to the last 2 s tick.
