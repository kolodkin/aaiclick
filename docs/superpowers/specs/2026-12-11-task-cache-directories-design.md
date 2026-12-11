Task Cache Directories — Design
---

Two cache directories a task reads and writes by path, which outlive its
process or container. Replaces the `future.md` entry "Task Cache Directories".

# Why

A container task starts with an empty filesystem, so every run downloads its
model weights again. The first consumer is `example_projects/eurosat_landcover`
in distributed mode: N parallel `embed_part` tasks each load CLIP ViT-B/32
(~600 MB) from Hugging Face, which is N downloads per run on the docker and
kubernetes runners.

# Goals

- A **global** cache shared by every job, kept until an operator removes it.
- A **job** cache shared by one job's tasks, removed when the job ends.
- **Named** caches: a name is a folder inside its scope.
- Python tasks get the directory as an injected, typed parameter. Shell and
  jvm tasks get it as two environment variables.
- Same task code on every runner. A task never checks whether a volume is
  configured.

# Non-goals

- Wiring `eurosat_landcover`: its distributed branch is not on the remote.
  This change ships the feature and a container e2e proof; the user guide
  carries the two-line Hugging Face recipe.
- A framework lock, automatic eviction, size limits, a per-name volume, and a
  typed cache parameter in the Java Task API. Each goes to `future.md`.
- A cache for the trained classifier: it is a 10-row ClickHouse Object.

# Anti-goals

- A job choosing its own mounts. `--volume` stays off the per-job docker
  allowlist (`DOCKER_RESOURCE_FLAGS`); the backing volume is operator config
  on the worker.
- aaiclick credentials reaching a shell or jvm container. The two new
  variables are paths only. The shared write path is a separate, accepted
  risk ([Trust](#trust)).
- A cache a task must be able to rely on. Either scope may be empty at any
  time; a task repopulates what it does not find.

# Approaches

| Approach                                   | Trade-off                                                                                     |
|--------------------------------------------|-----------------------------------------------------------------------------------------------|
| A. Fixed paths, one operator volume        | Least code; locking and eviction stay with the tool and the operator                          |
| B. Helper with locked entries and eviction | Real size limits; costs a lock protocol, an entry index and a sweeper on top of everything in A |
| C. Generic operator mounts, no cache       | Smallest diff; no job scope, deployment-specific paths, reopens the volume flag               |

**Picked: A**, with the task-facing surface the user chose on top: a
framework-managed `CacheDirectory` injected by parameter type (over passing it
as an argument at graph-build time), named caches as folders, and environment
variables for shell tasks. B can be layered on later without changing a path.

# Task-facing API

## Python

```python
from aaiclick.orchestration import GlobalCache, JobCache, task

@task
async def embed_part(chunk: Object, cache: GlobalCache = GlobalCache("clip")) -> Object:
    model = CLIPModel.from_pretrained(CLIP_MODEL, cache_dir=cache.path)   # <global>/clip
    ...

@task
async def tile(scene: str, scratch: JobCache = JobCache("tiles")) -> str: ...   # <job>/tiles

@task
async def anything(cache: GlobalCache) -> None: ...   # no default: the scope root
```

- `CacheDirectory` is the base class; `GlobalCache` and `JobCache` are its two
  subclasses, one per scope. Exported next to `task` and `job`.
- **Injection rule**: a task parameter annotated with a cache type is filled
  by the framework; its default, if given, supplies the name. Callers pass
  nothing, and the cache never appears in stored task kwargs.
- `cache.path` is a `pathlib.Path` to an existing directory: the framework
  creates it before the task body runs.
- `cache.name` is the name or `None`.
- A name is one path segment matching `[A-Za-z0-9._-]+`, not `.` or `..`.
  Anything else raises `ValueError` at construction, which is import time for
  a default.
- Passing a value for a cache parameter when calling a task raises
  `TypeError` at the call: the framework owns that parameter.
- Reading `.path` on an instance the framework has not bound raises
  `RuntimeError`. A test that calls the function directly passes a bound one:
  `GlobalCache(path=tmp_path)`.
- Sync and async task functions are injected alike, and so is the entry
  function of a `@job`, which runs as a task. Callbacks handed to operators
  (`map`, `reduce`) are not tasks and are not injected.

## Shell and jvm

| Variable                    | Value                                                  |
|-----------------------------|--------------------------------------------------------|
| `AAICLICK_CACHE_GLOBAL_DIR` | The global scope root                                  |
| `AAICLICK_CACHE_JOB_DIR`    | This job's scope root                                  |

```bash
mkdir -p "$AAICLICK_CACHE_GLOBAL_DIR/clip"
hf download openai/clip-vit-base-patch32 --cache-dir "$AAICLICK_CACHE_GLOBAL_DIR/clip"
```

- Both are set for every shell and jvm task on every runner, next to
  `AAICLICK_IO_DIR`. A named cache is the folder `$VAR/<name>`.
- The task creates the folder it uses (`mkdir -p`); the root itself may not
  exist yet when no volume is configured.

## Effect on the task interface

- The contract table gains the two rows above.
- The isolation rule becomes: a container sees `command_env`,
  `AAICLICK_IO_DIR` and the two cache variables.
- `in.json`, `out.json`, the `_aaiclick_type` vocabulary and the task fields
  do not change. A task does not declare that it uses a cache.

# Layout and backing

One cache root per deployment:

```
<root>/global/            global scope root
<root>/global/<name>/     named global cache
<root>/jobs/<job_id>/     one job's scope root
```

| Setting                     | Read by            | Meaning                                                                 |
|-----------------------------|--------------------|-------------------------------------------------------------------------|
| `AAICLICK_CACHE_DIR`        | every worker       | The root as the worker sees it. Default `<AAICLICK_LOCAL_ROOT>/cache`   |
| `AAICLICK_DOCKER_CACHE_DIR` | docker worker      | The same directory as the docker daemon's host sees it. Unset: no mount |
| `AAICLICK_K8S_CACHE_PVC`    | kubernetes worker  | PersistentVolumeClaim holding the root. Unset: no mount                 |

| Runner     | What a task sees                                                                                                       |
|------------|------------------------------------------------------------------------------------------------------------------------|
| subprocess | The directories under `AAICLICK_CACHE_DIR` directly                                                                    |
| docker     | `<host>/global` and `<host>/jobs/<job_id>` bind-mounted at the container paths                                         |
| kubernetes | The claim mounted twice into the `task` container, `subPath: global` and `subPath: jobs/<job_id>`                      |

- **Container paths** are fixed: `/tmp/aaiclick-cache/global` and
  `/tmp/aaiclick-cache/job`. Both variables always carry these in a container,
  mounted or not, so an unconfigured deployment degrades to a cache that lasts
  one container. `/tmp` because it is writable for a non-root image without a
  mount, and outside `AAICLICK_IO_DIR`, which docker copies back whole.
- **The worker owns the root**: it creates the scope directories and removes
  job folders ([Lifetime](#lifetime)). The background worker never touches the
  cache, so it needs no mount. Before launching a container task the worker
  creates `global/` and `jobs/<job_id>/` under `AAICLICK_CACHE_DIR`,
  world-writable like the docker IO dir, so an image running as any uid can
  write. This is why the worker must see the root even when only containers
  use it.
- **Named folders** created by the Python types are world-writable too. What
  a tool creates below them belongs to the uid that wrote it: tasks that
  write one named cache should run as one uid; any uid can read.
- **Python resolution**: inside a container the injected path comes from the
  two variables; in a subprocess or in-process task it is computed from
  `AAICLICK_CACHE_DIR` and the task's job id, because tasks of different jobs
  share one process environment there.
- **Mounts apply to module, shell and jvm tasks**: `docker run`,
  `docker create` and both Pod manifests. The kubernetes IO helper containers
  get no cache mount.
- **Validation at worker startup**: `AAICLICK_DOCKER_CACHE_DIR` must be an
  absolute path without `:` or `,`; a container runner with its cache setting
  present requires `AAICLICK_CACHE_DIR` to exist and be writable. Failures
  raise `ValueError` naming the variable, like the existing runner checks.

## Deployment

- **Compose**: one host directory mounted into `worker` at the same path as
  on the host, and the two settings pointing at it. Shipped commented out,
  like the GitHub App key.
- **Helm**: a `cache` block (`enabled`, `existingClaim`, `size`,
  `storageClass`, `accessModes`, default `ReadWriteMany`). Enabled, the chart
  creates the claim unless `existingClaim` names one, mounts it into the
  worker at `AAICLICK_CACHE_DIR`, sets `AAICLICK_K8S_CACHE_PVC`, and sets
  `fsGroup` so the non-root worker can write.
- **Kubernetes storage**: aaiclick only mounts the claim and adds no affinity.
  `ReadWriteMany` storage serves a multi-node cluster. `ReadWriteOnce` works
  when the worker and the task Pods share one node (k3s, kind, a single-node
  cluster).

# Lifetime

- **Job scope**: every worker, local mode included, sweeps its own root on a
  timer (60 s): it lists `<root>/jobs/` and removes each directory whose job
  row is completed, failed or cancelled. Crashed and cancelled jobs are
  covered the same way; several workers on one root is safe, removal is
  idempotent. A missing `jobs/` directory is a no-op.
- **A directory with no job row is left alone**: it may belong to another
  deployment pointed at the same root.
- **Removal is best effort.** A folder a task wrote as a uid the worker cannot
  delete for (a root shell image under a non-root worker) stays; the worker
  logs one warning per folder, not one per sweep. The compose worker runs as
  root, and the aaiclick images share the Helm worker's uid, so the default
  stacks remove everything Python tasks write. The user guide states the rule:
  run the worker as root or task images as the worker's uid.
- **Re-running a task of a finished job** finds an empty job cache. That is
  the anti-goal above, stated in the user guide.
- **Global scope**: never removed by aaiclick. An operator deletes a named
  folder when no task is using it; the volume's size is the limit.

# Trust

Decided by the user: both scopes are shared and writable from every tier.

- Shell and jvm containers hold no aaiclick credentials, yet they write the
  same folders a credentialed Python task reads. A file planted by a
  third-party image can run in that task if it is loaded in a format that
  executes code, as pickle model weights do.
- Any job can write what every other job reads from the global scope.
- The cache is off until an operator configures a volume. The user guide
  carries a warning at the setup step: enable it only where the jobs and
  images trust each other, and prefer formats that do not execute on load
  (safetensors).

# Concurrent writers

No framework lock. A writer to a shared folder uses its tool's own locking or
writes to a temp file and renames within the folder. Hugging Face does both
(per-blob lock, `.incomplete` then rename), so parallel cold `embed_part`
tasks download once on a local filesystem. On network storage without working
file locks the first cold run may download more than once; the rename keeps
the result intact. The user guide states this limit.

# Documentation

Per the `vmodel` skill, each statement below gets a `req` marker and a test.

| Page                                         | Change                                                                 |
|----------------------------------------------|------------------------------------------------------------------------|
| `docs/user_guide/orchestration/runners.md`   | New section "Cache directories": scopes, names, Python and shell usage, Hugging Face recipe, limits |
| `docs/user_guide/task_interface.md`          | Two contract rows; isolation rule amended                              |
| `docs/user_guide/environment.md`             | Three worker settings; two "set for you" variables                     |
| `docs/user_guide/deployment.md`              | Compose and Helm setup; storage access modes                           |
| `docs/designs/orchestration.md`              | New section: layout, ownership, injection, lifetime                    |
| `docs/designs/task_interface.md`             | Env line in "Transport details"                                        |
| `docs/designs/kubernetes_runner.md`          | Cache volume in the Pod manifest and "Configuration"                   |
| `docs/designs/future.md`                     | Remove "Task Cache Directories"; add the follow-ups under Non-goals    |

# Tests

| Layer            | Proves                                                                                                    |
|------------------|-----------------------------------------------------------------------------------------------------------|
| Unit             | Name validation; unbound `.path`; caller-passed cache rejected                                            |
| Job, local mode  | Two jobs see one global folder and different job folders; named folder exists; job folder gone after the job ends, global kept |
| Unit, sweep      | Rowless and running-job folders kept; an undeletable folder warns once                                    |
| Unit, runners    | `docker run` / `docker create` flags and both Pod manifests, with and without the setting                 |
| Shell, subprocess | Both variables set and pointing at the same folders the Python types resolve                             |
| Docker e2e       | One job with two parallel container tasks, then a second job: across all four tasks exactly one creates the marker file (`O_EXCL`), the rest find it |
| Kubernetes e2e   | The same proof on a hostPath-backed claim in the k3s cluster (the worker runs on the runner host)         |

The e2e suites configure the cache in their existing workflows
(`_docker-e2e-reusable.yaml`, `_kubernetes-e2e-reusable.yaml`).

# Left to the builder

- Module placement and helper names; the reference for mutable state is the
  `ContextVar` rule in `CLAUDE.md`, and none is expected here.
- How annotations are resolved under `from __future__ import annotations`. A
  function whose hints cannot be resolved still gets caches carried by a
  default.
- Whether a container gets its two variables through the runner env, the Pod
  spec or the env-file, as long as shell and jvm containers gain nothing else.
- The exact Helm template shape and the e2e fixture tasks.
- Where the sweep timer hangs in the worker loops, as long as every worker
  kind runs it.
