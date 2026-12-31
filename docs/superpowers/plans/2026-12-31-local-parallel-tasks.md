# Local Mode Parallel Tasks Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `aaiclick local start --execution-workers N` runs up to N tasks at once, each in a child process, with chdb open only in the server process.

**Architecture:** The server process stays the single chdb owner. Each task child gets one end of a `multiprocessing.Pipe()` and a `ChClient` that sends every call over it; a thread in the owner answers from the shared session. The task runner passes the pipe as an opaque hand-off and never names ClickHouse.

**Tech Stack:** Python 3.13, asyncio, `multiprocessing` (spawn), chdb ≥ 4.4.0, pyarrow, pytest.

**Spec:** `docs/superpowers/specs/2026-12-31-local-parallel-tasks-design.md`

## Global Constraints

- Only the `local start` process opens the chdb directory. A child never imports `chdb`.
- No change at any `get_ch_client()` call site.
- No ClickHouse, chdb or pipe name in `mp_worker.py`, `dispatch.py` or `local_runtime.py` beyond `ch_handoff` / `adopt_ch_handoff`.
- `N = 1` (the default) keeps `execution_worker_main_loop`, in-process, unchanged.
- `mp_worker_main_loop` (`execution-worker start`) keeps `ch_refused` and one child at a time.
- uvicorn stays single-process; one `BackgroundWorker` whatever N is.
- No change to `claim_next_task`, the DB handlers or the body of `_execution_worker_loop`: N loops call the existing code N times.
- The worker code is shared, not copied: `local_workers_main_loop` only starts `_execution_worker_loop` N times and fans out the stop. Claiming, heartbeats, stop requests, result handling, retries (`_execution_worker_loop`), the run lifecycle (`drive_vehicle`), the child launch (`_MpVehicle`, `_run_task_in_child`) and the child entry point are the existing functions. If the new function needs more than about 30 lines, stop and raise it.
- Repo rules (`CLAUDE.md`): imports at top (inline only with `# noqa: PLC0415` and a reason), no `global`, mutable process state in a private `ContextVar`, no `Any` shortcuts, no `__all__`.
- Every task follows the `vmodel`, `python-testing-style` and `markdown-style` skills; `uv run pytest aaiclick/test_vmodel.py` must pass at each commit.
- Tests that need chdb use `pytest.mark.skipif(not is_chdb(), ...)`; the suite also runs on ClickHouse + PostgreSQL.

## Review Focus

1. A child is killed mid-query: the owner's serve thread ends and other children keep working (Task 1 `test_serve_ends_when_peer_closes`, Task 4 `test_stop_kills_running_children`).
2. A query fails in the owner (bad SQL): the child sees the ClickHouse message as an exception and the pipe stays usable (Task 1 `test_error_crosses_and_pipe_survives`).
3. A payload larger than the pipe buffer (200 000 rows) round-trips both ways (Task 1 `test_large_arrow_round_trip`).
4. One child issues queries concurrently (`asyncio.gather`): each caller gets its own reply (Task 1 `test_concurrent_calls_pair_replies`).
5. `AAICLICK_LOCAL_EXECUTION_WORKERS` is `0`, negative or not a number: startup fails with a message naming the variable (Task 5 `test_local_execution_workers_rejects`).

---

### Task 1: Pipe client and serve loop

**Files:**
- Create: `aaiclick/data/object_context/chdb_pipe.py`
- Test: `aaiclick/data/object_context/test_chdb_pipe.py`

**Interfaces:**
- Produces:
  - `class PipeChClient` — `__init__(self, conn: multiprocessing.connection.Connection)`; the six `ChClient` methods with the exact signatures of `LazyChClient` in `ch_client.py`; `close()` is a no-op.
  - `def serve_ch_pipe(conn: Connection, client_factory: Callable[[], ChClient]) -> None` — blocking; returns when the peer closes.
- This module imports neither `chdb` nor `chdb_client`.

- [ ] **Step 1: Write the failing tests**

A module fixture starts `serve_ch_pipe(owner_end, factory)` in a `threading.Thread` and yields `PipeChClient(child_end)`, where `factory` returns `get_ch_client()`'s real client captured from the test's `orch_ctx` and counts its calls. Tests, all `async`:

```python
async def test_round_trip_matches_direct_client(piped, ctx):
    # command (CREATE, then SELECT count() -> int), insert, query, raw_query(fmt="CSV"), insert_arrow
    # each result == the same call on the direct client; a body-less command returns an
    # object whose .summary has keys {"read_rows", "read_bytes", "elapsed_ns"}

async def test_error_crosses_and_pipe_survives(piped):
    with pytest.raises(Exception, match="UNKNOWN_TABLE|doesn't exist|does not exist"):
        await piped.query("SELECT * FROM no_such_table_xyz")
    assert (await piped.query("SELECT 1")).result_rows == [(1,)]

async def test_unpicklable_error_becomes_runtime_error(piped_with_factory_raising_unpicklable):
    with pytest.raises(RuntimeError, match="boom"): ...

async def test_large_arrow_round_trip(piped):
    # insert_arrow of 200_000 UInt32 rows, then query -> len(result_rows) == 200_000

async def test_concurrent_calls_pair_replies(piped):
    rows = await asyncio.gather(*(piped.query(f"SELECT {i}") for i in range(20)))
    assert [r.result_rows[0][0] for r in rows] == list(range(20))

def test_factory_is_lazy(serve_thread, factory_calls):
    assert factory_calls == []          # nothing requested yet

def test_serve_ends_when_peer_closes(serve_thread, child_end):
    child_end.close(); serve_thread.join(timeout=5); assert not serve_thread.is_alive()
```

- [ ] **Step 2: Run to verify they fail**

Run: `uv run pytest aaiclick/data/object_context/test_chdb_pipe.py -q`
Expected: collection error, `No module named ...chdb_pipe`.

- [ ] **Step 3: Implement `chdb_pipe.py`**

- Request: `(method: str, kwargs: dict)`. Reply: `(True, value)` or `(False, exception)`; if pickling the exception fails, send `(False, RuntimeError(str(e)))`.
- `PipeChClient`: one `asyncio.Lock` around send + receive; `conn.send` and `conn.recv` run in `asyncio.to_thread`. Pass every argument by keyword.
- `serve_ch_pipe`: runs `asyncio.run` once for the thread; inside, loop on blocking `conn.recv()`, resolve `client_factory()` on the first request only, `await getattr(client, method)(**kwargs)`, send the reply; return on `EOFError` / `OSError`.
- Module docstring: summary line, then `See docs/architecture/topology.md — "Deployment Modes".`

- [ ] **Step 4: Run to verify they pass**

Run: `uv run pytest aaiclick/data/object_context/test_chdb_pipe.py -q`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add aaiclick/data/object_context/chdb_pipe.py aaiclick/data/object_context/test_chdb_pipe.py
git commit -m "Add a ChClient that runs over a pipe"
```

### Task 2: Hand-off in the data layer

**Files:**
- Modify: `aaiclick/data/object_context/ch_client.py`
- Modify: `aaiclick/oplog/models.py` (`init_oplog_tables`)
- Test: `aaiclick/data/object_context/test_ch_handoff.py`

**Interfaces:**
- Consumes: `PipeChClient`, `serve_ch_pipe` (Task 1).
- Produces, all in `ch_client.py`:
  - `class ChHandoff(NamedTuple)`: `value: Connection | None`, `release: Callable[[], None]`.
  - `def ch_handoff() -> ChHandoff` — owner side.
  - `def adopt_ch_handoff(value: Connection | None) -> None` — child side.
  - `def has_ch_pipe() -> bool` — true once a non-`None` value was adopted.

- [ ] **Step 1: Write the failing tests**

```python
def test_handoff_is_empty_without_chdb(monkeypatch):      # is_chdb() -> False
    h = ch_handoff(); assert h.value is None; h.release()

def test_handoff_is_empty_when_refused():
    with ch_refused("no"):
        assert ch_handoff().value is None

@chdb_only
async def test_adopted_handoff_serves_create_ch_client(orch_ctx):
    h = ch_handoff()
    ctx = contextvars.copy_context()
    ctx.run(adopt_ch_handoff, h.value)
    # inside ctx: has_ch_pipe() is True; two create_ch_client() calls return the same PipeChClient;
    # a query through it sees a table created through the direct client
    # after h.value.close(): h.release() returns within 5 s

@chdb_only
async def test_piped_child_skips_migrations(monkeypatch):  # has_ch_pipe -> True
    # init_oplog_tables(client) with ch_upgrade patched to fail: returns without calling it
```

- [ ] **Step 2: Run to verify they fail**

Run: `uv run pytest aaiclick/data/object_context/test_ch_handoff.py -q`
Expected: `ImportError: cannot import name 'ch_handoff'`.

- [ ] **Step 3: Implement**

- `_ch_pipe_client_var: ContextVar[PipeChClient | None]`, private, read only inside functions.
- `ch_handoff()`: return `ChHandoff(None, lambda: None)` unless `is_chdb()` and the active client is not refused (add `LazyChClient.refused: bool` property). Otherwise create `Pipe()`, start a daemon thread on `serve_ch_pipe(owner_end, create_chdb_client)` — importing `create_chdb_client` inline as `create_ch_client()` already does — and return the child end. `release()` closes the parent's copy of the child end, joins the thread with a 5 s timeout, then closes the owner end — in that order: the serve thread leaves `recv` on EOF, which needs every copy of the child end closed.
- `adopt_ch_handoff(value)`: when not `None`, set the var to `PipeChClient(value)`.
- `create_ch_client()`: return the adopted client first, before the `is_chdb()` branch.
- `init_oplog_tables`: in the local branch, return early when `has_ch_pipe()`.

- [ ] **Step 4: Run to verify they pass**

Run: `uv run pytest aaiclick/data/object_context aaiclick/oplog -q`
Expected: all pass, including the existing `test_lazy_ch_client.py`.

- [ ] **Step 5: Commit**

```bash
git add aaiclick/data/object_context/ch_client.py aaiclick/oplog/models.py aaiclick/data/object_context/test_ch_handoff.py
git commit -m "Hand a task child the owner's ClickHouse client"
```

### Task 3: Pass the hand-off through the task runner

**Files:**
- Modify: `aaiclick/orchestration/execution/mp_worker.py`
- Test: existing `aaiclick/orchestration/execution/test_mp_worker.py`, `test_worker_mp.py`, `test_retry_mp.py`

**Interfaces:**
- Consumes: `ch_handoff()`, `adopt_ch_handoff()` (Task 2).
- Produces: `_child_process_target(task_id, job_id, result_queue, shell_spec=None, handoff=None)`; `_ChildHandle(proc, result_queue, release)`.

- [ ] **Step 1: Add the failing test to `test_mp_worker.py`**

```python
async def test_cleanup_kills_live_child_and_releases(orch_ctx_no_ch):
    # launch a 60 s slow_task through _MpVehicle().launch(...), replace handle.release with a Mock,
    # await vehicle.cleanup(handle): proc.is_alive() is False and release was called once
```

- [ ] **Step 2: Run to verify it fails**

Run: `uv run pytest aaiclick/orchestration/execution/test_mp_worker.py -q -k cleanup_kills`
Expected: FAIL — `_ChildHandle` has no `release`.

- [ ] **Step 3: Implement**

- `launch`: `handoff = ch_handoff()`, pass `handoff.value` as the last `Process` arg, store `handoff.release` on the handle.
- `_child_process_target`: call `adopt_ch_handoff(handoff)` before `asyncio.run`.
- `cleanup`: if the process is alive, `kill()` and `join(timeout=5)` in `asyncio.to_thread`; then call `release()`. Order matters: the serve thread ends only once the child is gone.
- Update the module docstring: chdb runs in the child only under `execution-worker start`.

- [ ] **Step 4: Run the mp suites**

Run: `uv run pytest aaiclick/orchestration/execution -q -k "mp"`
Expected: all pass — under `mp_worker_main_loop` the hand-off is empty, so behavior is unchanged.

- [ ] **Step 5: Commit**

```bash
git add aaiclick/orchestration/execution/mp_worker.py aaiclick/orchestration/execution/test_mp_worker.py
git commit -m "Pass the ClickHouse hand-off to task children"
```

### Task 4: N execution-worker loops in `local start`

**Files:**
- Modify: `aaiclick/backend.py`, `aaiclick/orchestration/execution/mp_worker.py`, `aaiclick/orchestration/local_runtime.py`
- Modify: `docs/architecture/topology.md`
- Test: `aaiclick/orchestration/execution/test_local_workers.py` (new, uses `orch_ctx`: the pytest process is the chdb owner), `aaiclick/orchestration/test_local_runtime.py`

**Interfaces:**
- Consumes: Task 3's `_run_task_in_child`.
- Produces:
  - `backend.get_local_execution_workers() -> int` — reads `AAICLICK_LOCAL_EXECUTION_WORKERS`, default `1`.
  - `mp_worker.local_workers_main_loop(workers: int, stop: asyncio.Event, max_empty_polls: int | None = None) -> int` — total tasks executed.

- [ ] **Step 1: Write the architecture statements in `docs/architecture/topology.md`**

- "Topology": replace "(hence exactly one execution worker)" — local mode runs one process with N execution-worker loops, and each task of a loop runs in a child process when N > 1.
- "Deployment Modes" table, `Processes` row, and a paragraph under the chdb one, carrying these markers:
  - `<!-- req: deploy, modes, local, workers, one chdb: a task child reads and writes Objects through the server's chdb session -->`
  - `<!-- req: deploy, modes, local, workers, stop: stopping the local server kills task children still running -->`
  - `<!-- req: deploy, modes, local, workers, images: an image task is refused under any worker count -->`
- Fix the `Container runners` row: with one worker tasks run in the server process, with more in a child process.

- [ ] **Step 2: Write the failing tests**

```python
pytestmark = pytest.mark.usefixtures("fast_poll")

# req: deploy, modes, local, workers
async def test_two_workers_overlap_tasks(orch_ctx):
    # two jobs of sample_tasks.slow_task(seconds=3.0); local_workers_main_loop(2, stop, max_empty_polls=1)
    # returns 2; the two tasks' [started_at, completed_at] intervals overlap

# req: deploy, modes, local, workers, one chdb
@chdb_only
async def test_child_objects_are_visible_to_owner(orch_ctx):
    # one job of sample_tasks.object_task under workers=2; task is TASK_COMPLETED and its
    # result Object's data is readable in this process

# req: deploy, modes, local, workers, stop
async def test_stop_kills_running_children(orch_ctx):
    # start the loop as a task with a 60 s slow_task; wait until the task is RUNNING; cancel the loop;
    # within 10 s multiprocessing.active_children() is empty

# req: deploy, modes, local, workers, images
async def test_image_task_is_refused(orch_ctx):
    # a task with image_source set fails with require_container_runner's message; the loop goes on

async def test_each_task_is_claimed_once(orch_ctx):
    # 12 jobs of sample_tasks.simple_task under workers=4, max_empty_polls=1: the loop returns 12,
    # every task is TASK_COMPLETED and has exactly one run row

async def test_each_loop_registers_a_worker(orch_ctx):
    # workers=3, no tasks, max_empty_polls=1: three execution-worker rows were registered
```

In `test_local_runtime.py`: with `get_local_execution_workers` patched to `2`, `local_runtime()` calls `local_workers_main_loop(2, stop)` and not `execution_worker_main_loop`; patched to `1`, the reverse.

- [ ] **Step 3: Run to verify they fail**

Run: `uv run pytest aaiclick/orchestration/execution/test_local_workers.py -q`
Expected: `ImportError: cannot import name 'local_workers_main_loop'`.

- [ ] **Step 4: Implement**

- `get_local_execution_workers()`: `int(os.environ.get(..., "1"))`; a value below 1 or not an integer raises `ValueError` naming the variable.
- `local_workers_main_loop`: inside one `job_cache_sweeper()`, gather `workers` calls of `_execution_worker_loop(execute_fn=..., install_signal_handlers=False, max_empty_polls=..., mode_label="local-mp", stop=<own event>)`. Each loop gets its own `asyncio.Event`; one watcher task sets them all when the shared `stop` is set. The `execute_fn` calls `require_container_runner(task, None)` and then `_run_task_in_child(task, execution_worker_id)`. Return the sum.
- `local_runtime()`: `workers = get_local_execution_workers()`; create the worker task from `execution_worker_main_loop(...)` when `workers == 1`, else `local_workers_main_loop(workers, stop)`. The stop/cancel block is unchanged.

- [ ] **Step 5: Run to verify they pass**

Run: `uv run pytest aaiclick/orchestration/execution/test_local_workers.py aaiclick/orchestration/test_local_runtime.py aaiclick/test_vmodel.py -q`
Expected: all pass.

- [ ] **Step 6: Commit**

```bash
git add aaiclick/backend.py aaiclick/orchestration docs/architecture/topology.md
git commit -m "Run N execution workers under local start"
```

### Task 5: CLI flag and user docs

**Files:**
- Modify: `aaiclick/__main__.py` (`local start` parser and dispatch), `aaiclick/orchestration/cli.py` (`start_local`)
- Modify: `docs/user_guide/deployment.md`, `docs/user_guide/cli.md`, `docs/contributor/testing.md`, `docs/future.md`
- Test: `aaiclick/orchestration/execution/test_cli.py`, `aaiclick/test_backend.py` (or the existing test file beside `backend.py`)

**Interfaces:**
- Consumes: `get_local_execution_workers()` (Task 4).
- Produces: `start_local(host, port, reload, execution_workers: int = 1)`; flag `--execution-workers N`.

- [ ] **Step 1: Write the user statements**

- `docs/user_guide/deployment.md`, "Local mode": `aaiclick local start --execution-workers 4` runs up to four tasks at once, each in its own process `<!-- req: deploy, modes, local, workers: local start --execution-workers N runs N tasks at the same time -->`. Add `AAICLICK_LOCAL_EXECUTION_WORKERS` (default `1`) to the variable table. Keep the "chdb allows one process" warning; add that task processes of `local start` are the exception, because they query through the server.
- `docs/user_guide/cli.md`: the flag on the `local start` row.
- `docs/future.md`: an entry that `table_insert_lock` does not serialize same-table inserts across local task children.
- `docs/contributor/testing.md`: one paragraph — tests of `local_workers_main_loop` use `orch_ctx`, not `orch_ctx_no_ch`, because the pytest process is the chdb owner.

- [ ] **Step 2: Write the failing tests**

```python
@pytest.mark.parametrize("raw", ["0", "-1", "abc"])
def test_local_execution_workers_rejects(monkeypatch, raw):
    monkeypatch.setenv("AAICLICK_LOCAL_EXECUTION_WORKERS", raw)
    with pytest.raises(ValueError, match="AAICLICK_LOCAL_EXECUTION_WORKERS"):
        get_local_execution_workers()

def test_local_execution_workers_default(monkeypatch):     # unset -> 1

async def test_start_local_exports_worker_count(monkeypatch):
    # uvicorn.Server.serve patched to a no-op; await start_local(execution_workers=3);
    # os.environ["AAICLICK_LOCAL_EXECUTION_WORKERS"] == "3"

def test_parser_accepts_execution_workers():
    # build_parser().parse_args(["local", "start", "--execution-workers", "3"]).execution_workers == 3; default 1
```

- [ ] **Step 3: Run to verify they fail**

Run: `uv run pytest aaiclick/orchestration/execution/test_cli.py -q -k "execution_workers or worker_count"`
Expected: FAIL — unrecognized argument / unexpected keyword.

- [ ] **Step 4: Implement**

- Parser: `--execution-workers`, `type=int`, `default=1`, help "Tasks to run at once, each in its own process (default: 1)".
- `start_local`: when `execution_workers != 1`, set `os.environ["AAICLICK_LOCAL_EXECUTION_WORKERS"]` before building the uvicorn config, with a one-line comment: the `--reload` child reads it. Do not pass uvicorn's `workers`.
- Update `start_local`'s docstring: chdb's lock requires a single owner process; task children query through it.

- [ ] **Step 5: Run the whole backend suite**

Run: `uv run pytest -q`
Expected: all pass, including `aaiclick/test_vmodel.py`.

- [ ] **Step 6: Commit**

```bash
git add aaiclick docs
git commit -m "Add local start --execution-workers"
```

### Task 6: Prove it in the real app, then remove the spec and plan

**Files:**
- Delete: `docs/superpowers/specs/2026-12-31-local-parallel-tasks-design.md`, `docs/superpowers/plans/2026-12-31-local-parallel-tasks.md`

- [ ] **Step 1: Run the server with four workers**

Run `AAICLICK_LOCAL_ROOT=$(mktemp -d) uv run python -m aaiclick local start --execution-workers 4`, submit four jobs of a task that sleeps 5 s and writes an Object, and check: all four finish in under 10 s, the workers list shows four workers, each Object opens in the viewer, and stopping the server leaves no child process (`pgrep -f "multiprocessing.spawn"` prints nothing).

- [ ] **Step 2: Delete the spec and plan, fix references**

Run: `grep -rn "local-parallel-tasks" . --include=*.md --include=*.py`
Expected: no hits after deletion.

- [ ] **Step 3: Commit, push, and run the `check-pr` skill**

```bash
git add -A docs/superpowers
git commit -m "Remove the parallel local tasks spec and plan"
git push -u origin claude/lucid-wozniak-p2kokm
```
