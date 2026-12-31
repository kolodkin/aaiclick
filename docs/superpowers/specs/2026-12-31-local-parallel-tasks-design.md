Local Mode Parallel Tasks
---

# Intent

`local start` runs one task at a time, inside the server process. Run several tasks at once, each in its own child process, while chdb stays open in exactly one process.

**Why one owner**: chdb locks its data directory per process, and a second open fails with `Cannot lock file …/status` — read-write and `mode=ro` alike.

- [chDB clickhouse-local guide](https://clickhouse.com/docs/chdb/guides/clickhouse-local): "only one process can hold a lock on this directory".
- [chdb discussion #214](https://github.com/chdb-io/chdb/discussions/214): multi-process readers and writers are a request, not a feature.
- `docs/user_guide/deployment.md` — "chdb allows one process"; `docs/contributor/testing.md` — "chdb Session Constraint".
- Reproduced on chdb 4.6.0: a second process failed on both open modes while the first held the directory.

**Why a pipe works**: one chdb session serves several threads in parallel, so the owner answers every child from its single session.

- The `chdb.session.Session` docstring (`chdb/session/state.py`, chdb 4.6.0): "Sessions are thread-safe: Multiple threads can safely use the same session concurrently." The [chDB Python API](https://clickhouse.com/docs/chdb/api/python) page documents the class.
- Measured on chdb 4.6.0, 4 cores: four 2 s queries in threads took 2.0 s; four single-threaded CPU queries took 0.31 s against 0.25 s for one; concurrent inserts, reads and Arrow inserts lost and duplicated no rows.

# Goals

- `aaiclick local start --execution-workers N` runs up to N tasks at once.
- Task children read and write the same Objects the server and viewer see.
- `N = 1`, the default, behaves exactly as today: in-process, no child.

# Non-Goals

- Separately started `execution-worker start` or `background start` processes joining a running `local start`.
- CLI, notebook or script access to chdb while `local start` runs.
- Distributed mode: nothing changes there.

# Anti-Goals

- A second process opening the chdb directory.
- Changes at the ~50 `get_ch_client()` call sites.
- ClickHouse or chdb knowledge in the task runner.

# Constraints

- One data directory, opened by one process: only the `local start` process opens it. Children never open chdb — every query they make travels over the pipe to that process.
- Children are spawned, not forked, as `mp_worker.py` already does: a forked child would inherit the owner's engine, and chdb refuses to run in one (`chdb/_fork.py`).
- Arrow inserts run `SELECT * FROM Python(arrow_table)`, which reads a variable in the owner process — the table must travel to the owner.
- `ChdbClient.command()` returns `ChdbCommandSummary`. It keeps only a `summary` dict of strings, so it pickles as it is.

# Approaches

| Approach                                  | Trade-off                                                                      |
|-------------------------------------------|--------------------------------------------------------------------------------|
| A. Children of `local start` over a pipe  | No socket, discovery or auth; workers must be children of the owner. **Picked** |
| B. Owner listens on a Unix socket         | Outside processes can join; adds socket lifecycle and stale-socket handling    |
| C. Standalone chdb server process         | Every server query pays an IPC hop; a real ClickHouse server does this better  |

A was picked by the user: parallel tasks are the need, and outside clients are a non-goal.

# Design

## Pipe client

**Implementation**: `aaiclick/data/object_context/chdb_pipe.py` (new)

- `PipeChClient` satisfies the `ChClient` protocol over a `multiprocessing.connection.Connection`. Each call sends `(method, kwargs)` and awaits `(ok, value)`; an error re-raises in the child.
- Wire format is the connection's own pickling. `pyarrow.Table`, `ChdbQueryResult` and `ChdbCommandSummary` pickle as they are.
- One request at a time per connection: an `asyncio.Lock` guards send and receive, and the blocking `recv` runs in `asyncio.to_thread`.
- `serve_ch_pipe(conn)` is the owner side: a loop that receives a call, runs it on the process-wide `ChdbClient` and sends the reply, until the child closes its end. One thread per child.

## Hand-off: the task runner stays unaware of ClickHouse

The runner (`mp_worker.py`, `dispatch.py`, `local_runtime.py`) never names chdb, a pipe or a ClickHouse client. The data layer owns both ends:

- `ch_handoff()` runs in the owner at spawn and returns an opaque, picklable value plus a release callback. The runner passes the value to the child as one more spawn argument and calls the release when the child is done.
- `adopt_ch_handoff(value)` runs first thing in the child.
- With chdb the value is the child's end of a `Pipe()`, and `ch_handoff()` has started `serve_ch_pipe` on the other end. With remote ClickHouse or none it is `None`: the child builds its own client from `AAICLICK_CH_URL`, as an `execution-worker start` child does today.
- `ch_handoff()` returns `None` inside `ch_refused`, so `mp_worker_main_loop` (`execution-worker start`) keeps its parent-holds-nothing rule and its one child at a time.

So `--execution-workers N` works on every local backend, and only the chdb case uses a pipe.

## Lazy on both sides

- **Child**: `adopt_ch_handoff` stores the connection; `create_ch_client()` returns one shared `PipeChClient` over it, with a no-op `close()` like `ChdbClient.close()`. That one seam covers `LazyChClient`, `object_context`, lineage and migrations. The child never imports chdb.
- **Owner**: the serve thread resolves the process-wide session through `create_chdb_client()` on the child's first call, not at spawn. A SQL-only task opens chdb nowhere, as today.
- `ChdbClient` methods are `async` but fully synchronous, so each serve thread drives them itself and never touches the server's event loop or the `LazyChClient` lock that belongs to it.
- `is_chdb()` stays true in the child: `AAICLICK_CH_URL` is inherited, so path, `.bz2` and Azure branches behave as in the owner. Credentials and relative paths match too — the child inherits the owner's environment and working directory.
- A child holding a pipe skips the local-mode migration pass in `init_oplog_tables`: the owner migrates, and N children must not race it.
- An exception that does not pickle crosses as `RuntimeError(str(e))`; nothing in `aaiclick` catches a chdb exception class.

## Owner side

- `local_runtime()` reads the worker count. `1` keeps `execution_worker_main_loop`. `N > 1` starts N `_execution_worker_loop` tasks, each registered as its own execution worker, so the workers list shows N.
- One `job_cache_sweeper()` wraps all N loops. Each loop has its own stop event chained to the shutdown one, so a stop request for one worker leaves N − 1 running.
- Each loop runs its task in a spawned child through the existing `_MpVehicle`, which gains only the hand-off argument.
- Image tasks keep today's `local start` behavior under any N: rejected by `require_container_runner(task, None)`. `--execution-workers` changes parallelism only.

## Processes and lifecycle

| Piece                  | Count   | Lives in                    | Opens chdb          |
|------------------------|---------|-----------------------------|---------------------|
| uvicorn server         | 1       | the `local start` process   | yes, on first query |
| Background worker      | 1       | same process, asyncio task  | shares that session |
| Execution worker loops | N       | same process, asyncio tasks | never — SQL only    |
| Task children          | up to N | one process per task        | never — pipe only   |

- **One background worker, as today.** `local_runtime()` starts it once, whatever N is. It is the sole table-cleanup authority and queries the owner's session directly.
- **uvicorn stays at one process.** `local start` never passes uvicorn's own `workers` option: a second server process would be a second chdb owner. The flag is named `--execution-workers` so it cannot be read as uvicorn's `--workers`.
- **Start**: lifespan → setup check → background worker → N loops. chdb opens on the first query from anyone.
- **Stop**: loops finish their iteration for `STOP_GRACE_S`, as today, then are cancelled. `drive_vehicle` already runs `cleanup` on cancel; `_MpVehicle.cleanup` kills a live child, then releases its hand-off, which joins the serve thread. Then the background worker stops. No query is in flight when the `atexit` session cleanup in `chdb_client.py` runs.
- **`--reload`**: a stop in the old process, then a start in the new one. The old process exits before the new one's first query, so the directory lock is free.
- **Server crash**: children are daemon processes holding no lock. Their pipe is closed, so their next query fails and the task ends. The directory can be reopened at once, and the existing dead-worker detection recovers their tasks.
- A killed child's task is left as a cancelled in-process task is today; no new release path.

## Configuration

- `aaiclick local start --execution-workers N`, default `1`.
- The flag sets `AAICLICK_LOCAL_EXECUTION_WORKERS`, which the server lifespan reads — `--reload` runs the app in a child process, so an environment variable is the only value that reaches it.

# Known Limits

- A child's concurrent queries queue on its one pipe. Parallelism is across children, not inside one.
- Rows and Arrow tables are copied through the pipe, so very large reads and inserts cost a copy each way.
- Killing a child on cancel or timeout does not cancel its query in the owner; the query runs to completion.
- Each task pays a Python spawn and import, but not the ~540 MB chdb warm-up.
- Table IDs take their machine id from `pid & 1023`, so two children can in theory collide.
- `table_insert_lock` (`aaiclick/locks.py`) is a no-op outside distributed mode, so two tasks inserting into the same persistent table at once are not serialized against each other. Not built here; it goes in `docs/future.md` when this lands.

# Left to the Builder

- Tests: a module on the plain `orch_ctx` fixture — the pytest process is the chdb owner — proving two tasks overlap in time under `--execution-workers 2` and that both tasks' Objects are readable from the owner.
- Docs to update when it lands: `docs/architecture/topology.md`, `docs/user_guide/deployment.md`, `docs/user_guide/cli.md`, `docs/contributor/testing.md`.
