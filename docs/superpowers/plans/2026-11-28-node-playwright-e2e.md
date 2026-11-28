# Node Playwright e2e Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task (inline, per CLAUDE.md). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port `test_e2e/web/` from Python Playwright + pytest to `@playwright/test`, then drop the Python `playwright` dependency.

**Architecture:** `playwright.config.ts` launches the stack via `webServer` (`serve.py` + 4 execution workers + background in distributed mode). Specs set up state through the HTTP API (`api.ts`) and shell out to `seed.py` only for what has no API. One shared server; tests isolate by unique names, live-update tests run in a serial project.

**Tech Stack:** `@playwright/test` ^1.63.0, TypeScript, FastAPI server, uv.

**Spec:** `docs/superpowers/specs/2026-11-28-node-playwright-e2e-design.md`

## Global Constraints

- `@playwright/test` on the same `^1.63.0` line as `playwright` (browser revision 1243 is preinstalled at `/opt/pw-browsers`).
- Port 8765, overridable by `AAICLICK_E2E_PORT`.
- `AAICLICK_LOCAL_ROOT` = absolute `tmp/e2e-root`; `AAICLICK_SANDBOX` = `tmp/e2e-root/sandbox-remote.git`; both set in the config before `webServer`.
- Distributed mode = `AAICLICK_SQL_URL` starts with `postgres`.
- Every ported test keeps its `# req:` tags as `// req:` on the line above `test(`.
- Ids stay strings end to end (`SnowflakeId` serializes to a string).
- Screenshots: `test-results/shots/w<workerIndex>-<NN>-<name>.png`, full page.
- Each `test_*.py` is deleted in the task that ports it; the Python harness runs the rest until Task 5.

## Review Focus

- Port 8765 already taken (a dev server) → run fails fast with the port in the message, never seeds one DB and tests another: `reuseExistingServer: false`. Test: Task 1 Step 6.
- Server crashes on boot (no SPA build, bad env) → stderr shown, run fails before the 120 s timeout. Test: Task 1 Step 6.
- `seed.py` exits non-zero → the spec fails with the Python stderr, not a JSON parse error. Test: Task 2 Step 2.
- Rerun against a persistent Postgres → no test matches a previous run's rows (unique names via `uniq()`). Test: Task 4 Step 3.
- Job ends FAILED → `waitForJobCompleted` message lists each failed task's error. Test: Task 2 Step 2.

---

### Task 1: Harness + role-gating and sandbox specs

**Files:**
- Create: `playwright.config.ts`, `test_e2e/web/serve.py`, `test_e2e/web/fixtures.ts`, `test_e2e/web/api.ts`, `test_e2e/web/role_gating.spec.ts`, `test_e2e/web/sandbox.spec.ts`
- Modify: `package.json` (dep + `"e2e": "playwright test"`, Prettier globs add `test_e2e/web/**/*.ts` `playwright.config.ts`), `tsconfig.node.json` (include the same), `aaiclick/test_vmodel.py:20-25` (`TEST_GLOBS` += `"test_e2e/**/*.spec.ts"`), `.gitignore` (`playwright-report/`)
- Delete: `test_e2e/web/test_role_gating.py`, `test_e2e/web/test_sandbox.py`

**Interfaces — Produces:**
- `fixtures.ts`: `export const test` extending base with `api: APIRequestContext` (worker-scoped, Bearer token when distributed) and `shot(name: string): Promise<string>`; `export { expect }`; `export const isLocal: boolean`; `export const spaBuilt: boolean`; `export async function openPage(page: Page, path: string): Promise<void>` (goto, wait `#root`, login if `#login-username` appears, wait `#prompt`); `export function uniq(base: string): string` (`${base}_${random 8 hex}`).
- `api.ts`: `export async function waitForSandboxSettled(api: APIRequestContext, timeoutMs = 60_000): Promise<void>`.
- `serve.py --port N`: wipes root, `init_bare_repo`, local-only viewer seed in a subprocess (`seed.py viewer`), then `os.execvp` uvicorn.

- [ ] **Step 1:** `npm i -D @playwright/test@^1.63.0`; add the scripts/globs above.
- [ ] **Step 2: Write `playwright.config.ts`** — `testDir: "test_e2e/web"`, `fullyParallel: false`, `reporter: process.env.CI ? [["list"], ["junit", { outputFile: "tmp/playwright-report.xml" }], ["html", { open: "never" }]] : "list"`, `use: { baseURL }`. Projects: `parallel` (`testIgnore: /live\.spec/`) and `live` (`testMatch: /live\.spec/`, `dependencies: ["parallel"]`, `workers: 1` via `fullyParallel: false` + file-level `test.describe.configure({ mode: "serial" })`). `webServer`: serve entry with `url: ${base}/health`, `timeout: 120_000`, `reuseExistingServer: false`, `stdout: "ignore"`, `stderr: "pipe"`; when distributed, append 4 × `uv run python -m aaiclick execution-worker start` and `uv run python -m aaiclick background start --poll-interval 1` (no `url`; check `execution-worker start` logs a line to pass as `wait: { stderr }`, else omit the wait).
- [ ] **Step 3: Write `serve.py`** per Interfaces; `seed.py viewer` must exit before uvicorn starts (chdb lock).
- [ ] **Step 4: Write `fixtures.ts`, `api.ts`** per Interfaces. `waitForSandboxSettled` polls `GET /api/v0/sandbox` until every item's `status` ∈ {`submitted`, `failed`} and each `job_ids` entry's `GET /api/v0/jobs/{id}` `status` ∈ {`COMPLETED`, `FAILED`, `CANCELLED`}.
- [ ] **Step 5: Port `test_role_gating.py` and `test_sandbox.py`** 1:1 (`page.route` stubs unchanged; `test.skip(!spaBuilt, ...)`). Sandbox submit uses `uniq("hello")` as the name and asserts the row whose name cell matches it, not `.first`.
- [ ] **Step 6: Verify**
  Run: `npx playwright test` → 7 passed.
  Run: `python -m http.server 8765 & npx playwright test; kill %1` → fails fast naming port 8765.
  Run: `mv aaiclick/server/static /tmp/s; npx playwright test; mv /tmp/s aaiclick/server/static` → specs skip or server error is printed; no 120 s hang.
  Run: `uv run pytest aaiclick/test_vmodel.py -q` → pass.
- [ ] **Step 7:** `npm run check && npm run format:check`; commit `test(e2e): Node Playwright harness, port role-gating and sandbox`.

### Task 2: Seed CLI + graph, timings, operators specs

**Files:**
- Modify: `test_e2e/web/seed.py` (`__main__` → `argparse` subcommands), `test_e2e/web/api.ts`
- Create: `graph_ui.spec.ts`, `timings_ui.spec.ts`, `operators_graph.spec.ts`
- Delete: `test_graph_ui.py`, `test_timings_ui.py`, `test_operators_graph.py`

**Interfaces — Produces (`api.ts`):**
- `seed(args: string[]): unknown` — `execFileSync("uv", ["run", "python", SEED, ...args])`, `JSON.parse(stdout)`; on non-zero exit throws with stderr.
- `seedGraphJob(name: string, opts?: { states?: Record<string, TaskState>; jobStatus?: string }): string` → `seed.py graph`.
- `type TaskState = { status: string; error?: string | null; started_offset_s?: number | null; completed_offset_s?: number | null }`.
- `submitJob(api, entrypoint: string, opts?: { name?: string; kwargs?: object; maxRetries?: number }): Promise<string>` — no name/retries: `POST /api/v0/jobs:run {name: entrypoint, kwargs}`; custom name: `POST /api/v0/registered-jobs {name, entrypoint}` then `jobs:run {name}`; `maxRetries`: `seed.py submit`.
- `jobTasks(api, jobId): Promise<{id: string; name: string; status: string}[]>` from `GET /jobs/{id}`.
- `waitForTask(api, jobId, status?: string, timeoutMs = 30_000)`, `waitForJobCompleted(api, jobId, timeoutMs = 120_000): Promise<void>` (on non-COMPLETED terminal status throws with `render_job_failure`'s content: each FAILED task's id, entrypoint, error from `GET /jobs/{id}/stats`), `jobGraph(api, jobId)`, `jobResult(api, jobId)`.
- `seed.py` subcommands: `graph <name> [--states JSON] [--job-status S]` → `{"job_id"}`; `submit <name> <entrypoint> [--kwargs JSON] [--max-retries N]` → `{"job_id"}`; `result <job_id>` → `{"result"}` (only if `GET /jobs/{id}` can't give the native value); `viewer` unchanged. All print one JSON line; ids as strings.

- [ ] **Step 1:** Implement the `seed.py` subcommands; check by hand: `uv run python test_e2e/web/seed.py graph probe` prints `{"job_id": "<digits>"}`.
- [ ] **Step 2: Write `api.spec.ts`** (helper contract, 2 tests): `seed(["graph"])` (missing name) rejects with a message containing `usage:`; `waitForJobCompleted` on a job submitted with entrypoint `aaiclick.orchestration.fixtures.sample_tasks.failing_task` rejects with a message containing that entrypoint and its error.
- [ ] **Step 3:** Implement the `api.ts` functions; run `npx playwright test api.spec.ts` → 2 passed.
- [ ] **Step 4: Port the three files** 1:1; module fixtures → `test.beforeAll`; `open_graph`'s `wait_for_function` → `page.waitForFunction`.
- [ ] **Step 5: Verify** `npx playwright test` → all ported specs pass; `uv run pytest test_e2e/web -q` still passes for the unported rest.
- [ ] **Step 6:** Commit `test(e2e): seed CLI, port graph/timings/operators specs`.

### Task 3: Smoke + live specs

**Files:**
- Create: `smoke.spec.ts`, `live.spec.ts`
- Delete: `test_smoke.py`

- [ ] **Step 1:** Move the three live-update tests (`jobs_view_updates_live_without_polling`, `job_graph_updates_live_without_polling`, `task_view_separates_streamed_status_from_polled_logs`) to `live.spec.ts` with `test.describe.configure({ mode: "serial" })`; everything else to `smoke.spec.ts`. `POLL_FALLBACK_MS` read from `src/main.tsx` with the same regex and 5000 fallback.
- [ ] **Step 2:** `tmp_path` (flaky attempts test) → `testInfo.outputPath("attempts")`; `uuid` names → `uniq()`.
- [ ] **Step 3: Verify** `npx playwright test smoke.spec.ts live.spec.ts --repeat-each 3` → all pass (shakes out shared-server races).
- [ ] **Step 4:** Commit `test(e2e): port smoke and live-update specs`.

### Task 4: Prompt dropdown + viewer specs

**Files:**
- Create: `prompt_dropdown.spec.ts`, `viewer.spec.ts`
- Delete: `test_prompt_dropdown.py`, `test_viewer.py`

- [ ] **Step 1:** `prompt_dropdown`: seed the 7 jobs under `uniq("dropdown")` prefixes; the `== 50` page-size assertion stays (it's the page cap), but "second page loads" asserts rows from *this* run's prefix appear after scroll. Any assertion over all tasks filters by the prefix.
- [ ] **Step 2:** `viewer`: `test.skip(!isLocal, "the viewer seed runs through chdb (local mode)")`; seed names (`OBJECTS_JOB`, `WIDE_JOB`) come from `serve.py`'s pre-start seed, which no other spec writes, so they stay fixed; "latest job/task by typed name" stays valid as long as no spec creates jobs with those names — grep to confirm.
- [ ] **Step 3: Verify** `npx playwright test --repeat-each 2` → whole suite passes twice in one run (the second iteration sees the first's rows: the rerun case).
- [ ] **Step 4:** Commit `test(e2e): port prompt-dropdown and viewer specs`.

### Task 5: Remove Python harness, CI, docs

**Files:**
- Delete: `test_e2e/web/conftest.py`, `test_e2e/web/helpers.py`
- Modify: `pyproject.toml:82-83` (drop `playwright`), `uv.lock` (`uv lock`), `.github/workflows/_test-reusable.yaml` (`UI e2e dist` job; new `UI e2e local` job), `docs/contributor/testing.md:178-215`, `.claude/skills/python-testing-style/SKILL.md:151` (drop the `test_e2e/web` sentence), `.gitignore:240` comment
- Delete after landing: this plan and its spec

- [ ] **Step 1:** Delete the two Python files; `grep -rn "from helpers\|import playwright\|playwright.sync_api" --include=*.py .` → nothing outside `.venv`.
- [ ] **Step 2:** Drop the dependency, `uv lock`, `uv sync --extra dev`.
- [ ] **Step 3: CI** — dist job: `npm ci` → `setup-playwright` with `cli: npx playwright` → `npm run build` → migrate → `set +e; npx playwright test; echo "code=$?" >> $GITHUB_OUTPUT` with the existing env (JWT secret, admin creds, URLs) and `CI=1` → `dorny/test-reporter@v2` (`name: Playwright Results (UI e2e dist)`, `path: tmp/playwright-report.xml`, `reporter: java-junit`) → upload `playwright-report/` + `test-results/shots/` `if: failure()` → `exit` the code. Local job: same minus services/env/migrate, check name `Playwright Results (UI e2e local)`.
- [ ] **Step 4: Docs** — `testing.md` table row `End-to-end (browser) | Playwright (Node) | test_e2e/web/*.spec.ts, npx playwright test`; replace "One test body, both modes" and "Why Playwright Python" with: API + `seed.py` setup, shared server + `uniq()` rule, `live` serial project; update the warning box to name both jobs. Follow `markdown-style`.
- [ ] **Step 5: Verify** `npx playwright test` → all pass; `uv run pytest aaiclick/test_vmodel.py -q` → pass; `npm run check && npm run format:check`.
- [ ] **Step 6:** Commit, push; if a PR exists run `check-pr` and both `Playwright Results` checks must be green, else report CI as unverified. Then delete this plan and the spec, commit.
