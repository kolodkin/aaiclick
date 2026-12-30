# Orchestration Without ClickHouse Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** ClickHouse is used only when `AAICLICK_CH_URL` is set, installed only through an extra, and deployed only when a bundled flag or URL asks for it.

**Architecture:** `aaiclick/backend.py` gains `has_clickhouse()`; every ClickHouse entry point either raises one "not set up" error or skips. Packaging moves both backends to extras. The chart and compose get one bundled flag per database.

**Tech Stack:** Python 3.11+, pytest, setuptools extras, Helm, Docker Compose profiles.

**Spec:** `docs/superpowers/specs/2026-12-30-orchestration-without-clickhouse-design.md`

## Global Constraints

- Error text, verbatim: `ClickHouse is not set up: set AAICLICK_CH_URL to chdb:// or a ClickHouse server to use Objects.` One constant, `CH_NOT_SET_UP`, in `aaiclick/backend.py`.
- No `none` value and no second variable: an unset or empty `AAICLICK_CH_URL` is the switch.
- Bare `chdb://` means `{AAICLICK_LOCAL_ROOT}/chdb_data`.
- Extras are named `chdb` and `clickhouse`; `local` is removed.
- Each task follows the `vmodel`, `python-testing-style` and `markdown-style` skills; imports at file top (`# noqa: PLC0415` only for "load only the backend in use").
- Run before each commit: `uv run ruff check . && uv run pytest <touched paths>`.

## Review Focus

- `AAICLICK_CH_URL=""` (empty, as compose writes it): treated as unset. Test in Task 1.
- URL set but its extra not installed: `ImportError` naming `aaiclick[clickhouse]` / `aaiclick[chdb]`. Test in Task 1.
- `table_registry` rows left from an earlier ClickHouse setup, variable now unset: cleanup logs and keeps the rows, does not crash the worker. Test in Task 2.
- Chart: `bundled.clickhouse.enabled=true` with `env.chUrl` set fails the render with a message naming both. Check in Task 5.
- Compose: `docker compose up` with empty `COMPOSE_PROFILES` and no `AAICLICK_SQL_URL` fails with a message naming the variable. Check in Task 6.

---

### Task 1: The switch

**Files:**
- Modify: `aaiclick/backend.py`, `aaiclick/data/object_context/ch_client.py`, `aaiclick/data/object_context/clickhouse_client.py`, `aaiclick/data/object_context/chdb_client.py`, `aaiclick/snowflake/snowflake_id.py`, `aaiclick/conftest.py`
- Test: `aaiclick/test_backend.py`, `aaiclick/data/object_context/test_ch_client.py` (nearest existing), `aaiclick/snowflake/test_snowflake_id.py`
- Docs: `docs/user_guide/deployment.md`, `docs/user_guide/object_context.md`, `docs/architecture/topology.md`

**Interfaces — produces:**
- `CH_NOT_SET_UP: str`
- `get_ch_url() -> str | None` (None when unset or empty; `chdb://` expands to the root path)
- `has_clickhouse() -> bool`
- `is_local() -> bool` = `is_sqlite() and (is_chdb() or not has_clickhouse())`
- `get_chdb_data_path()`, `parse_ch_url()`, `internal_db()` raise `RuntimeError(CH_NOT_SET_UP)` when unset
- `create_ch_client()` raises `RuntimeError(CH_NOT_SET_UP)` when unset

- [ ] **Step 1: Statements.** `deployment.md`: `deploy, modes, no clickhouse, object` (touching an Object without the variable raises, naming it); the local-mode table row for `AAICLICK_CH_URL` shows default "unset" and `chdb://`. `topology.md`: `deploy, modes, no clickhouse, local` (SQLite with no URL is local mode); update the Detection row.
- [ ] **Step 2: Failing tests.**
  - `test_backend.py`, parametrized: unset → `has_clickhouse() False`, `is_chdb() False`, `is_local() True` with SQLite, `False` with a postgres URL; `""` same as unset; `chdb://` → `get_chdb_data_path() == str(get_root() / "chdb_data")`; `clickhouse://h/db` → `has_clickhouse() True`, `is_local() False`. `# req: deploy, modes, no clickhouse, local`.
  - `# req: deploy, modes, no clickhouse, object`: with the variable unset, `async with orch_context(): await get_ch_client().query("SELECT 1")` raises `RuntimeError` matching `ClickHouse is not set up`; entering `orch_context()` alone does not raise.
  - Snowflake: unset → `SnowflakeGenerator().generate()` returns an int without importing `clickhouse_connect` (`monkeypatch.setitem(sys.modules, "clickhouse_connect", None)`).
  - Missing extra: with `clickhouse_connect` blocked the same way, `create_ch_client()` on a `clickhouse://` URL raises `ImportError` matching `aaiclick\[clickhouse\]`.
- [ ] **Step 3: Implement.** `snowflake_id.py` imports `get_client` inside `_fetch_ids_remote`; in-memory when `not has_clickhouse() or is_chdb()`. `clickhouse_client.py` wraps its import like `chdb_client.py`; both messages name `pip install "aaiclick[<extra>]"`.
- [ ] **Step 4: Keep the suite on chdb.** `aaiclick/conftest.py` sets `os.environ.setdefault("AAICLICK_CH_URL", "chdb://")` at import, before fixtures resolve; same line in `test_e2e/web/serve.py` and `test_e2e/web/seed.py` via `playwright.config.ts` (`process.env.AAICLICK_CH_URL ??= "chdb://"`).
- [ ] **Step 5:** `uv run pytest aaiclick/test_backend.py aaiclick/data aaiclick/snowflake` → pass. Commit.

### Task 2: Orchestration skips ClickHouse

**Files:**
- Modify: `aaiclick/orchestration/orch_context.py` (`task_scope`), `aaiclick/internal_api/setup.py` (`setup`, `migrate`, `_ch_versions`), `aaiclick/orchestration/background/background_worker.py`, `aaiclick/orchestration/cli.py`
- Create: `aaiclick/orchestration/test_no_clickhouse.py` (own module: it must not share a module-scoped chdb context)
- Docs: `docs/user_guide/deployment.md`, `docs/architecture/topology.md`

**Interfaces — consumes:** `has_clickhouse()` from Task 1.

- [ ] **Step 1: Statements.** `deployment.md`: `deploy, modes, no clickhouse` (a job whose tasks use no Object runs without the variable), `deploy, modes, no clickhouse, migrate`. `topology.md`: `deploy, modes, no clickhouse, cleanup`.
- [ ] **Step 2: Failing tests** in `test_no_clickhouse.py`, each with `monkeypatch.delenv("AAICLICK_CH_URL")` and a fresh `AAICLICK_LOCAL_ROOT=tmp_path`:
  - `# req: deploy, modes, no clickhouse`: `setup()`, then inside `orch_context()` create a job on `aaiclick.orchestration.fixtures.sample_tasks` (a task returning a plain value), run `mp_worker_main_loop(max_tasks=1, install_signal_handlers=False, max_empty_polls=1)`, assert the job is `COMPLETED` and `tmp_path / "chdb_data"` does not exist.
  - `# req: deploy, modes, no clickhouse, migrate`: `setup()` returns a step `name="clickhouse", status="skipped", detail="not set up"`; `_ch_versions() == []`.
  - `# req: deploy, modes, no clickhouse, cleanup`: an expired job with no tables is deleted by `BackgroundWorker()._cleanup_expired_jobs()`; with one leftover `table_registry` row the call logs a warning, keeps the job, raises nothing out of the poll loop.
- [ ] **Step 3: Implement.** Guard with `has_clickhouse()`: `init_oplog_tables` in `task_scope`; `ch_upgrade_standalone()` (→ `[]`) and `_ch_versions()` (→ `[]`) in `setup.py`; the two `operation_log` deletes in `background_worker.py`; the `SELECT 1` probe in `cli.py`. Reword the three `is_local()` error messages in `cli.py` / `local_runtime.py` from "chdb + SQLite" to "SQLite".
- [ ] **Step 4:** `uv run pytest aaiclick/orchestration aaiclick/internal_api` → pass. Commit.

### Task 3: Container runner with chdb

**Files:**
- Modify: `aaiclick/orchestration/execution/runner_env.py`, `mp_worker.py`, `k8s_worker_loop.py`
- Test: `aaiclick/orchestration/execution/test_runner_env.py`, `test_mp_worker.py`
- Docs: `docs/user_guide/deployment.md:364`, `docs/user_guide/orchestration/runners.md`

- [ ] **Step 1: Statement.** Keep the tags `runner, mode, no chdb`; new sentence: "A container started by a worker on chdb runs without ClickHouse: a task that touches an Object fails there."
- [ ] **Step 2: Failing tests.** `test_runner_env.py`, `# req: runner, mode, no chdb`: with `AAICLICK_CH_URL=chdb://…`, `"AAICLICK_CH_URL" not in build_runner_env()`; with a `clickhouse://` URL it is passed unchanged. Delete `test_mp_worker_main_loop_rejects_chdb_with_runner`.
- [ ] **Step 3: Implement.** Drop both `is_chdb()` raises and their imports; `build_runner_env()` skips `AAICLICK_CH_URL` when `is_chdb()`.
- [ ] **Step 4:** `uv run pytest aaiclick/orchestration/execution` → pass. Commit.

### Task 4: Packaging

**Files:**
- Modify: `pyproject.toml`, `meta/pyproject.toml`, `meta/build.sh`, `aaiclick/orchestration/execution/docker_scaffold.py`, `test_e2e/fixtures/sample_job/Dockerfile`, `claudeai/k8s_e2e.sh`, `example_projects/*/pyproject.toml`, `example_projects/CLAUDE.md`, `.github/actions/install-dist/action.yaml` and its callers, `uv.lock`
- Test: the scaffold's existing test beside `docker_scaffold.py`

- [ ] **Step 1: `pyproject.toml`.** Base: remove `clickhouse-connect`, add `aiosqlite>=0.22.0`. Extras: `chdb = ["chdb>=4.4.0"]`, `clickhouse = ["clickhouse-connect>=1.0.1"]`, `all = ["aaiclick-client[chdb,clickhouse,server]"]`, `test` starts from `aaiclick-client[chdb,clickhouse]`. Remove `local`.
- [ ] **Step 2: Meta.** `dependencies = ["aaiclick-client[server]"]`; `[project.optional-dependencies]` `chdb = ["aaiclick-client[chdb]"]`, `clickhouse = ["aaiclick-client[clickhouse]"]`. `build.sh` pins every `aaiclick-client[...]` spec to `==VERSION` and greps the wheel METADATA for all three.
- [ ] **Step 3: Task images.** Scaffold and `sample_job` Dockerfile install `aaiclick-client[clickhouse]==${AAICLICK_VERSION}`; update the scaffold test's expected line and `k8s_e2e.sh`'s download spec.
- [ ] **Step 4: Examples.** `[local]` → `[chdb]` in every example `pyproject.toml` and in `example_projects/CLAUDE.md`; each example's `<name>.sh` exports `AAICLICK_CH_URL="${AAICLICK_CH_URL:-chdb://}"` when it uses Objects.
- [ ] **Step 5:** `uv lock && uv sync --all-extras --dev && uv run pytest aaiclick/orchestration/execution -k scaffold` → pass; `sh meta/build.sh 0.0.1 /tmp/meta-out` → exits 0. Commit.

### Task 5: Helm chart

**Files:**
- Modify: `deploy/helm/aaiclick/values.yaml`, `templates/_helpers.tpl`, `credentials.yaml`, `clickhouse.yaml`, `postgres.yaml`, `server.yaml`, `NOTES.txt`, `deploy/helm/check.sh`, `.github/workflows/_helm-e2e-reusable.yaml`, `example_projects/eurosat_scenes/eurosat_scenes.sh`
- Docs: `docs/user_guide/deployment.md`, `docs/architecture/deployment.md`

- [ ] **Step 1: Failing checks** in `check.sh` (existing style: render, grep):
  - `--set bundled.postgres.enabled=true`: renders, no `aaiclick-clickhouse` object, no `AAICLICK_CH_URL` in any pod.
  - `--set bundled.postgres.enabled=true --set bundled.clickhouse.enabled=true`: both rendered, `AAICLICK_CH_URL` present.
  - no flags, no URLs: fails, message names `env.sqlUrl` and `bundled.postgres.enabled`.
  - `--set bundled.clickhouse.enabled=true --set env.chUrl=clickhouse://x` (and the postgres pair): fails, message names both keys.
  - `--set env.sqlUrl=… ` alone: renders without ClickHouse.
  - Replace every `devDependencies.enabled=true` with both bundled flags.
- [ ] **Step 2: Implement.** Rename `devDependencies` → `bundled`; add `enabled: false` under `postgres` and `clickhouse`, drop the shared `enabled`. A helper `aaiclick.hasClickhouse` (flag or `env.chUrl`) gates the `ch-url` secret key, the `AAICLICK_CH_URL` env entry and `ch-password`.
- [ ] **Step 3:** `sh deploy/helm/check.sh` → exits 0. Update the workflow and `eurosat_scenes.sh` to set both flags. Commit.

### Task 6: Docker Compose

**Files:**
- Modify: `deploy/compose/docker-compose.yaml`, `.env.template`, `env.init.sh`, `.github/workflows/_compose-e2e-reusable.yaml`, `.github/workflows/publish.yaml`
- Test: `test_e2e/compose/test_env_init.py`
- Docs: `docs/user_guide/deployment.md`

**Interfaces — produces:** `.env` keys `COMPOSE_PROFILES`, `AAICLICK_SQL_URL`, `AAICLICK_CH_URL`, `AAICLICK_TASK_SQL_URL`, `AAICLICK_TASK_CH_URL` (the last two: what task containers dial; for a bundled database the host is `host.docker.internal`, else equal to the first two).

- [ ] **Step 1: Failing tests** in `test_env_init.py`:
  - `env.init.sh` with no flag: `COMPOSE_PROFILES=` empty, `AAICLICK_SQL_URL=` empty, no `AAICLICK_PG_PASSWORD` generated.
  - `--postgres --clickhouse`: `COMPOSE_PROFILES=postgres,clickhouse`; both URLs point at the service names with the generated passwords; no `change-me-` left.
  - `--postgres` alone: `AAICLICK_CH_URL=` empty.
  - an unknown flag exits non-zero.
- [ ] **Step 2: Implement.** Every entry of every service's `environment:` block becomes `${NAME:-<today's value>}`; secrets and `AAICLICK_SQL_URL` stay `${NAME:?…}`; `.env.template` keeps only secrets, with the plain settings as commented-out overrides. `postgres` / `clickhouse` services get `profiles:`; dependents use `depends_on: {<db>: {condition: service_healthy, required: false}}`; services read `${AAICLICK_SQL_URL:?set AAICLICK_SQL_URL in .env or run sh env.init.sh --postgres}` and `${AAICLICK_CH_URL:-}`. A URL given together with its profile: `env.init.sh` refuses when `.env.template` has the URL filled and the flag is passed.
- [ ] **Step 3:** `uv run pytest test_e2e/compose/test_env_init.py` → pass; `docker compose config` with a flagless `.env` → fails naming `AAICLICK_SQL_URL` (skip if no docker here; CI covers it). Workflows call `env.init.sh --postgres --clickhouse`. Commit.

### Task 7: Docs, upgrade note, cleanup

**Files:**
- Modify: `README.md`, `meta/README.md` (symlink target), `docs/user_guide/deployment.md`, `docs/user_guide/environment.md`, `docs/user_guide/container_images.md`, `docs/user_guide/object_context.md`, tutorial pages that run Objects, `docs/future.md`, `pyproject.toml` header comment
- Delete: this plan and the spec

- [ ] **Step 1: Install table** from the spec in `README.md` and the user guide's install page; Object pages open with "needs `aaiclick[chdb]` or `aaiclick[clickhouse]` and `AAICLICK_CH_URL`".
- [ ] **Step 2: Upgrade note** on `docs/user_guide/deployment.md` (the changelog is deferred to v1.0.0 — `docs/future.md`), one line per break with its fix: default chdb gone (`AAICLICK_CH_URL=chdb://`); `pip install aaiclick` without backends (`aaiclick[chdb]`); `aaiclick-client[local]` → `[chdb]`; server driver (`[clickhouse]`); chart `devDependencies` → `bundled.*.enabled`; compose `env.init.sh --postgres --clickhouse`.
- [ ] **Step 3:** Remove "Orchestration Without ClickHouse" from `docs/future.md`. Delete the spec and this plan; `grep -rn "2026-12-30-orchestration" .` → nothing.
- [ ] **Step 4: Go up.** `uv run ruff check . && uv run pytest && uv run pytest aaiclick/test_vmodel.py && npm test`; then push and run the `check-pr` skill for the e2e suites. Commit.
