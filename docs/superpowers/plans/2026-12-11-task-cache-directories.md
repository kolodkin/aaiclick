# Task Cache Directories Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task (inline, per `CLAUDE.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Job and global cache directories that outlive a task's process or container, injected into Python tasks as `GlobalCache` / `JobCache` and exposed to shell and jvm tasks as two env vars.

**Architecture:** A pure module `aaiclick/orchestration/cache.py` owns the types, path resolution and per-runner mount fragments; `execute_task` injects, the docker and kubernetes vehicles mount, and a worker-side sweeper removes finished jobs' folders.

**Tech Stack:** Python 3 stdlib (`inspect`, `typing`, `pathlib`, `shutil`), SQLModel, docker CLI flags, Kubernetes Pod manifests, Helm, pytest.

**Spec:** `docs/superpowers/specs/2026-12-11-task-cache-directories-design.md`

## Global Constraints

- Task env vars: `AAICLICK_CACHE_GLOBAL_DIR`, `AAICLICK_CACHE_JOB_DIR`.
- Worker settings: `AAICLICK_CACHE_DIR` (default `<AAICLICK_LOCAL_ROOT>/cache`), `AAICLICK_DOCKER_CACHE_DIR`, `AAICLICK_K8S_CACHE_PVC`.
- Container paths: `/tmp/aaiclick-cache/global`, `/tmp/aaiclick-cache/job`.
- Root layout: `<root>/global/`, `<root>/global/<name>/`, `<root>/jobs/<job_id>/`.
- Names match `[A-Za-z0-9._-]+`, not `.` or `..`.
- Framework-created directories are mode `0o777`.
- Sweep interval 60 s; only job rows that are completed, failed or cancelled are removed.
- `CLAUDE.md`: imports at top, no `__all__`, `Literal` over enums, `NamedTuple` over tuples, no `global`.
- Every doc statement added gets a `<!-- req: slug -->` marker and a test naming it (`vmodel` skill); `uv run pytest aaiclick/test_vmodel.py` must pass.
- Tests follow `python-testing-style`: flat functions, no asyncio marks, end-to-end through `ajob_test` where it can reach.

## Review Focus

1. A task function whose annotations cannot be resolved (`NameError` in `get_type_hints`): a cache carried by a default is still injected. Test in Task 2.
2. A caller-supplied or stored kwarg with the cache parameter's name: the framework's value wins. Test in Task 2.
3. `<root>/jobs/` holding a non-numeric entry or a stray file: the sweep skips it and still removes the rest. Test in Task 4.
4. Container runner with no cache setting: the launch command carries the two env vars and no mount. Tests in Task 3.
5. Two tasks asking for the same named folder at once: both get it (`mkdir` race tolerated). Test in Task 1.

---

## File Structure

| File                                                        | Responsibility                                                        |
|-------------------------------------------------------------|-----------------------------------------------------------------------|
| `aaiclick/orchestration/cache.py` (new)                     | Types, name validation, path resolution, injection, mount fragments, config validation. No database access |
| `aaiclick/orchestration/execution/cache_sweep.py` (new)     | The job-folder sweep and its background loop                          |
| `aaiclick/orchestration/decorators.py`                      | Reject a caller-passed cache parameter                                |
| `aaiclick/orchestration/execution/runner.py`                | Inject in `execute_task`; env for subprocess shell tasks              |
| `aaiclick/orchestration/execution/docker_worker.py`         | Cache flags on `docker run` / `docker create`                         |
| `aaiclick/orchestration/execution/kubernetes_worker.py`     | Cache env, mounts and volume in both Pod manifests                    |
| `aaiclick/orchestration/execution/runner_env.py`            | Startup validation                                                    |
| `aaiclick/orchestration/execution/execution_worker.py`, `k8s_worker_loop.py` | Run the sweeper                                      |
| `deploy/compose/docker-compose.yaml`, `deploy/helm/aaiclick/` | Operator setup                                                      |
| `test_e2e/`, `.github/workflows/_*-e2e-reusable.yaml`       | Container proof                                                       |

---

### Task 1: Cache types and path resolution

**Files:**
- Create: `aaiclick/orchestration/cache.py`, `aaiclick/orchestration/test_cache.py`
- Modify: `aaiclick/orchestration/__init__.py` (export `CacheDirectory`, `GlobalCache`, `JobCache`)

**Interfaces — Produces:**

```python
ENV_CACHE_DIR = "AAICLICK_CACHE_DIR"
ENV_DOCKER_CACHE_DIR = "AAICLICK_DOCKER_CACHE_DIR"
ENV_K8S_CACHE_PVC = "AAICLICK_K8S_CACHE_PVC"
ENV_CACHE_GLOBAL_DIR = "AAICLICK_CACHE_GLOBAL_DIR"
ENV_CACHE_JOB_DIR = "AAICLICK_CACHE_JOB_DIR"
CONTAINER_CACHE_GLOBAL = "/tmp/aaiclick-cache/global"
CONTAINER_CACHE_JOB = "/tmp/aaiclick-cache/job"
CONTAINER_CACHE_ENV: dict[str, str]          # the two task vars -> the two container paths
CacheScope = Literal["global", "job"]

class CacheDirectory:                        # abstract: direct construction raises TypeError
    scope: ClassVar[CacheScope]
    def __init__(self, name: str | None = None, *, path: Path | None = None) -> None
    name: str | None
    path: Path                               # property; RuntimeError when unbound
class GlobalCache(CacheDirectory)            # scope = "global"
class JobCache(CacheDirectory)               # scope = "job"

class ScopeDirs(NamedTuple):
    global_dir: Path
    job_dir: Path

def cache_root() -> Path                     # AAICLICK_CACHE_DIR or get_root() / "cache"
def host_scope_dirs(job_id: int) -> ScopeDirs    # <root>/global, <root>/jobs/<job_id>; no I/O
def task_scope_dirs(job_id: int) -> ScopeDirs    # both task env vars when set, else host_scope_dirs
def make_shared_dir(path: Path) -> None      # mkdir parents; chmod 0o777 only what it created
```

- [ ] **Step 1: Write failing tests** in `test_cache.py`:
  - `test_invalid_cache_name_raises` — parametrized over `""`, `"."`, `".."`, `"a/b"`, `"a b"`: `GlobalCache(name)` raises `ValueError` matching `"cache name"`.
  - `test_unbound_cache_path_raises` — `GlobalCache("clip").path` raises `RuntimeError`.
  - `test_cache_directory_is_abstract` — `CacheDirectory()` raises `TypeError`.
  - `test_task_scope_dirs_prefers_task_env` — with both task vars set (monkeypatch) returns them; without, returns `<AAICLICK_CACHE_DIR>/global` and `/jobs/7`.
  - `test_make_shared_dir_is_world_writable_and_idempotent` — creates nested path, mode `0o777` on the leaf, second call does not raise (Review Focus 5).
- [ ] **Step 2:** `uv run pytest aaiclick/orchestration/test_cache.py -v` → FAIL (module missing).
- [ ] **Step 3: Implement** the interface above. Module docstring: `See docs/designs/orchestration.md — "Cache Directories".`
- [ ] **Step 4:** same command → PASS.
- [ ] **Step 5: Commit** `feat: cache directory types and path resolution`.

### Task 2: Injection into Python tasks

**Files:**
- Modify: `aaiclick/orchestration/cache.py`, `aaiclick/orchestration/decorators.py` (`TaskFactory.__call__`), `aaiclick/orchestration/execution/runner.py` (`execute_task`, after `deserialize_task_params`)
- Create: `aaiclick/orchestration/fixtures/cache_pipelines.py`
- Test: `aaiclick/orchestration/test_cache.py`
- Docs: `docs/user_guide/orchestration/runners.md` — new `## Cache directories` section

**Interfaces — Produces:**

```python
def cache_params(func: Callable) -> dict[str, CacheDirectory]
    # parameter name -> template. A parameter qualifies when its default is a
    # CacheDirectory, or its resolved annotation is GlobalCache / JobCache
    # (template = that class, unnamed). get_type_hints failure -> defaults only.
def bind_caches(func: Callable, job_id: int) -> dict[str, CacheDirectory]
    # one bound copy per cache_params entry: path = scope dir [/ name], created with make_shared_dir
```

**Doc statements (user layer), each with a marker:**
- `cache-scopes`: the global cache is one folder for every job; the job cache is one folder per job.
- `cache-injection`: a parameter typed `GlobalCache` or `JobCache` is filled by the framework; callers pass nothing; passing one raises `TypeError`.
- `cache-names`: a default such as `GlobalCache("clip")` selects the folder `clip` inside the scope; a name that is not one path segment raises `ValueError`.

- [ ] **Step 1: Write the doc section** with the three statements, the Python example from the spec, and the Hugging Face recipe (`cache_dir=cache.path`).
- [ ] **Step 2: Add fixtures** in `cache_pipelines.py`: `@task probe(cache: GlobalCache = GlobalCache("probe"), scratch: JobCache = JobCache("s"), root: GlobalCache)` returning `{"global": str(cache.path), "job": str(scratch.path), "root": str(root.path)}`, and `@job cache_probe_pipeline()` returning it. Reorder parameters so the one without a default comes first.
- [ ] **Step 3: Write failing tests** (fixture `orch_ctx`; `monkeypatch.setenv("AAICLICK_CACHE_DIR", str(tmp_path))`):
  - `# req: user_guide/orchestration/runners/cache-scopes, user_guide/orchestration/runners/cache-names` `test_two_jobs_share_global_and_split_job_cache` — run `cache_probe_pipeline` twice with `ajob_test`; `global` equal and `== tmp_path/"global"/"probe"`, `root == tmp_path/"global"`, `job` paths differ and are `tmp_path/"jobs"/<job.id>/"s"`; all exist.
  - `# req: user_guide/orchestration/runners/cache-injection` `test_passing_a_cache_parameter_raises` — `probe(cache=GlobalCache("x"))` raises `TypeError` matching `"filled by the framework"`.
  - `test_cache_default_injected_when_hints_unresolvable` — a function annotated with an undefined name plus a `GlobalCache("d")` default: `cache_params` returns the default entry (Review Focus 1).
  - `test_bound_cache_replaces_stored_kwarg` — `bind_caches` result merged over `{"cache": "junk"}` yields the bound instance (Review Focus 2); assert through `execute_task` path by creating the task with `create_task(entrypoint, {"cache": "junk"})` and running `ajob_test`-style via `run_job_tasks`.
- [ ] **Step 4:** run → FAIL.
- [ ] **Step 5: Implement.** `execute_task`: `kwargs.update(bind_caches(func, task.job_id))`. `TaskFactory.__call__`: raise `TypeError(f"{name!r} is filled by the framework; do not pass it")` for any kwarg in `cache_params(self.func)`.
- [ ] **Step 6:** `uv run pytest aaiclick/orchestration/test_cache.py aaiclick/test_vmodel.py -v` → PASS.
- [ ] **Step 7: Commit** `feat: inject cache directories into Python tasks`.

### Task 3: Env vars and mounts per runner

**Files:**
- Modify: `cache.py`, `execution/runner.py` (`execute_shell_task`), `execution/docker_worker.py`, `execution/kubernetes_worker.py`, `execution/runner_env.py`
- Test: `test_cache.py`, `execution/test_docker_worker.py`, `execution/test_kubernetes_worker.py`, `execution/test_mp_worker_shell.py` or `test_execution.py` (nearest shell test), `execution/test_runner_env.py`
- Docs: `docs/user_guide/task_interface.md`, `docs/designs/orchestration.md` (new `# Cache Directories`), `docs/designs/task_interface.md`, `docs/designs/kubernetes_runner.md`

**Interfaces — Produces:**

```python
def subprocess_cache_env(job_id: int) -> dict[str, str]      # the two vars -> host_scope_dirs; no I/O
def docker_cache_flags(job_id: int) -> list[str]
    # always: -e VAR=<container path> for both vars
    # with AAICLICK_DOCKER_CACHE_DIR: creates host_scope_dirs (make_shared_dir), adds
    #   -v <docker dir>/global:<CONTAINER_CACHE_GLOBAL> -v <docker dir>/jobs/<job_id>:<CONTAINER_CACHE_JOB>
class PodCache(NamedTuple):
    env: list[dict]            # [{"name":..., "value":...}] x2, always
    volume_mounts: list[dict]  # [] or two mounts of volume "cache", subPath "global" / "jobs/<job_id>"
    volumes: list[dict]        # [] or [{"name": "cache", "persistentVolumeClaim": {"claimName": <pvc>}}]
def pod_cache(job_id: int) -> PodCache                        # with AAICLICK_K8S_CACHE_PVC: creates host_scope_dirs
def validate_cache_config(container_cache: bool) -> None
    # ValueError naming AAICLICK_DOCKER_CACHE_DIR when it is not absolute or holds ":" / ",";
    # when container_cache: ValueError naming AAICLICK_CACHE_DIR unless the root can be created and written
```

- `build_docker_create_cmd` and `_build_docker_run_cmd` gain a `cache_flags: list[str]` parameter, placed before the image; both `launch` methods pass `docker_cache_flags(task.job_id)`.
- `_build_pod_manifest` and `build_shell_pod_manifest` gain `cache: PodCache`; applied to the `task` container only, volumes appended to `spec.volumes`.
- `validate_worker_runner` calls `validate_cache_config(container_cache=<this runner's cache setting is present>)`.
- `execute_shell_task` overlays `subprocess_cache_env(task.job_id)`.

**Doc statements:**
- User, `task_interface.md`: `cache-env` (two contract rows; a named cache is `$VAR/<name>`; create what you use) and the reworded `container-env-isolation`.
- Design, `orchestration.md`: `cache-layout` (root layout, fixed container paths, the worker creates the scope directories world-writable, per-runner mounts), `cache-config-validation`.
- Design, `task_interface.md` "Transport details" env bullet and `kubernetes_runner.md`: one line each, linking to `orchestration.md#cache-directories`.

- [ ] **Step 1: Write the doc statements.**
- [ ] **Step 2: Write failing tests:**
  - `# req: user_guide/task_interface/cache-env` shell task in local mode whose command writes both vars to `out.json`: values equal `host_scope_dirs(job.id)` under the monkeypatched root.
  - `# req: designs/orchestration/cache-layout` `test_docker_cache_flags` — parametrized configured / not: not → exactly the two `-e` pairs; configured (`AAICLICK_DOCKER_CACHE_DIR=/host/c`, root `tmp_path`) → also `-v /host/c/global:/tmp/aaiclick-cache/global`, `-v /host/c/jobs/7:/tmp/aaiclick-cache/job`, and `tmp_path/global`, `tmp_path/jobs/7` exist with mode `0o777` (Review Focus 4).
  - extend `test_build_docker_create_cmd_sets_io_dir_and_env_file` (tagged `container-env-isolation` via its file) and `test_build_docker_run_cmd_shape`: the flags appear before the image.
  - `# req: designs/orchestration/cache-layout` `test_pod_manifests_mount_cache_into_task_container_only` — both manifests with a configured `PodCache`: `task` has the env and both mounts, `io` / `io-in` do not, `spec.volumes` holds the claim; with an empty `PodCache`: env only, no `cache` volume.
  - `# req: designs/orchestration/cache-config-validation` `test_validate_cache_config_rejects` — parametrized: relative docker dir, `a:b`, unwritable root → `ValueError` naming the variable.
- [ ] **Step 3:** run the four test files → FAIL.
- [ ] **Step 4: Implement.**
- [ ] **Step 5:** `uv run pytest aaiclick/orchestration -q` and `aaiclick/test_vmodel.py` → PASS.
- [ ] **Step 6: Commit** `feat: cache env vars and mounts on every runner`.

### Task 4: Job-folder sweep

**Files:**
- Create: `aaiclick/orchestration/execution/cache_sweep.py`, `aaiclick/orchestration/execution/test_cache_sweep.py`
- Modify: `execution/execution_worker.py` (`_execution_worker_loop`), `execution/k8s_worker_loop.py` (`k8s_worker_main_loop`)
- Docs: `docs/user_guide/orchestration/runners.md` (`cache-job-removed`), `docs/designs/orchestration.md` (`cache-sweep`)

**Interfaces — Produces:**

```python
SWEEP_INTERVAL = 60.0
async def sweep_job_caches(warned: set[int]) -> None
    # numeric entries of <root>/jobs whose Job row is completed/failed/cancelled are removed
    # (shutil.rmtree in a thread); a failure logs one warning and adds the id to ``warned``;
    # ids in ``warned`` are skipped. Missing jobs/ dir: return before any query.
@asynccontextmanager
async def job_cache_sweeper(interval: float = SWEEP_INTERVAL) -> AsyncIterator[None]
    # background task: sweep now, then every ``interval``; a sweep error is logged, never raised;
    # cancelled on exit
```

Both worker loops wrap their body in `async with job_cache_sweeper():`.

**Doc statements:** `cache-job-removed` (user: the job folder is removed after the job ends; the global cache is kept; a re-run task finds an empty job cache), `cache-sweep` (design: terminal rows only, rowless folders kept, best effort with one warning per folder, runs in every worker).

- [ ] **Step 1: Write the doc statements.**
- [ ] **Step 2: Write failing tests** (`orch_ctx`, root at `tmp_path`):
  - `# req: user_guide/orchestration/runners/cache-job-removed, designs/orchestration/cache-sweep` `test_sweep_removes_only_finished_jobs` — run `cache_probe_pipeline` to completion (job A), create a second job B left pending with a hand-made `jobs/<B.id>/`, plus `jobs/999999/` (no row), `jobs/notes/` and a file `jobs/README` (Review Focus 3). After `sweep_job_caches(set())`: A's folder gone; B's, `999999`, `notes`, `README` and `global/probe` remain.
  - `# req: designs/orchestration/cache-sweep` `test_undeletable_folder_warns_once` — monkeypatch `shutil.rmtree` to raise `PermissionError`; two sweeps with one shared `warned` set log exactly one warning (`caplog`).
- [ ] **Step 3:** run → FAIL. **Step 4: Implement.** **Step 5:** run `aaiclick/orchestration` and the checker → PASS.
- [ ] **Step 6: Commit** `feat: sweep finished jobs' cache folders from the worker`.

### Task 5: Deployment (compose, Helm) and reference docs

**Files:**
- Modify: `deploy/compose/docker-compose.yaml`, `deploy/helm/aaiclick/values.yaml`, `deploy/helm/aaiclick/templates/worker.yaml`, `deploy/helm/check.sh`
- Create: `deploy/helm/aaiclick/templates/cache.yaml`
- Docs: `docs/user_guide/deployment.md`, `docs/user_guide/environment.md`, `docs/user_guide/orchestration/runners.md` (limits, trust warning), `docs/designs/future.md`

- **Compose:** commented lines on `worker`: volume `/var/lib/aaiclick/cache:/var/lib/aaiclick/cache`, `AAICLICK_CACHE_DIR` and `AAICLICK_DOCKER_CACHE_DIR` both `/var/lib/aaiclick/cache`.
- **Helm values:** `cache: {enabled: false, existingClaim: "", size: 20Gi, storageClass: "", accessModes: [ReadWriteMany], mountPath: /var/cache/aaiclick}`.
- **Helm templates:** `cache.yaml` renders a PVC named `aaiclick-cache` when enabled and `existingClaim` is empty. `worker.yaml`, when enabled: env `AAICLICK_CACHE_DIR=<mountPath>` and `AAICLICK_K8S_CACHE_PVC=<claim>`, the volume and mount, and `fsGroup: 1000` (shared with the GitHub App condition).
- **`check.sh`:** default render lacks `AAICLICK_K8S_CACHE_PVC` and `kind: PersistentVolumeClaim`; `--set cache.enabled=true` has `claimName: aaiclick-cache`, `AAICLICK_K8S_CACHE_PVC`, `fsGroup: 1000`; with `cache.existingClaim=mine` has `claimName: mine` and lacks `name: aaiclick-cache`; cache plus GitHub App renders both volumes.
- **Docs:** deployment setup per stack with storage access modes; `environment.md` rows for the three settings and the two "set for you" vars; `runners.md` limits (no lock, no eviction, uid rule, empty-at-any-time) and one `!!! warning` for the trust statement; `future.md`: remove "Task Cache Directories", add "Cache Eviction and Locks" and "Java Cache Parameter".

- [ ] **Step 1:** edit compose, values, templates, `check.sh`.
- [ ] **Step 2:** `bash deploy/helm/check.sh` when `helm` is installed; otherwise it runs in CI (`_helm-e2e-reusable.yaml`). `docker compose -f deploy/compose/docker-compose.yaml config -q` when available.
- [ ] **Step 3:** write the docs; run the `shortify` checklist on touched pages.
- [ ] **Step 4:** `uv run pytest aaiclick/test_vmodel.py` → PASS. **Commit** `feat: cache volume in compose and helm; docs`.

### Task 6: Container proof (e2e)

**Files:**
- Modify: `test_e2e/fixtures/sample_job/` (add task `cache_probe`), `test_e2e/runner_flow.py`, `test_e2e/docker/test_docker_runner_e2e.py`, `test_e2e/kubernetes/test_kubernetes_runner_e2e.py`, `.github/workflows/_docker-e2e-reusable.yaml`, `.github/workflows/_kubernetes-e2e-reusable.yaml`
- Docs: `docs/user_guide/deployment.md` statement `cache-shared-across-containers`

**Interfaces — Produces:**

```python
# sample_jobs.py
@task
async def cache_probe(cache: GlobalCache = GlobalCache("e2e"), scratch: JobCache = JobCache("e2e")) -> dict
    # O_EXCL-create cache.path/"marker"; {"created": bool, "job_fresh": not any(scratch.path.iterdir())}; then touch scratch file
# runner_flow.py
async def run_cache_flow(job_name: str, user_repo: UserRepo) -> None
    # run_build_job twice (<job_name>_a, <job_name>_b): results created True then False, job_fresh True both;
    # then a shell job on python:3.12 that exits 0 only if $AAICLICK_CACHE_GLOBAL_DIR/e2e/marker exists
```

- **Docker workflow env:** `AAICLICK_CACHE_DIR` and `AAICLICK_DOCKER_CACHE_DIR` = `${{ runner.temp }}/aaiclick-cache`.
- **Kubernetes workflow:** a step creating `/tmp/aaiclick-cache` (mode 777) and applying a hostPath `PersistentVolume` + bound `PersistentVolumeClaim` `aaiclick-cache` (`storageClassName: ""`, `ReadWriteMany`); env `AAICLICK_CACHE_DIR=/tmp/aaiclick-cache`, `AAICLICK_K8S_CACHE_PVC=aaiclick-cache`.
- **Tests:** `# req: user_guide/deployment/cache-shared-across-containers` `test_docker_runner_cache` (`docker_e2e`) and `test_kubernetes_runner_cache` (`kubernetes_e2e`), each one call to `run_cache_flow`.

- [ ] **Step 1:** write the statement, fixture task, flow, two tests, workflow changes.
- [ ] **Step 2:** `uv run pytest aaiclick/test_vmodel.py` → PASS; `uv run pytest test_e2e/docker test_e2e/kubernetes --collect-only -q` collects both new tests.
- [ ] **Step 3: Commit and push**; dispatch `test-docker-nightly.yaml` and `test-k8s-nightly.yaml` on the branch and read the results (`check-pr` / `action-check` skills).

### Task 7: Finish

- [ ] `uv run pytest` (whole backend suite), `uv run ruff check`, `uv run ruff format --check`, pyright if configured.
- [ ] Delete this plan and the spec, fix references (`CLAUDE.md` step 4), commit, push.
