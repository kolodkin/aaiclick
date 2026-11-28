# Browser e2e suite on Node Playwright

## Intent

Run every browser test on one Playwright stack. Component tests already use
Node Playwright through vitest browser mode (`vite.config.ts`); the e2e suite
in `test_e2e/web/` uses the Python `playwright` package under pytest. Two
stacks mean two Chromium installs, two CI setups and two APIs to know.
Success: `test_e2e/web/` is `@playwright/test` specs, the Python `playwright`
dependency is gone, and both CI modes (local, distributed) still pass with
the same coverage.

## Goals

- Port all 64 tests in `test_e2e/web/test_*.py` to `test_e2e/web/*.spec.ts`,
  same assertions, same `# req:` tags (as `// req:`).
- Server launch through Playwright's built-in `webServer` config.
- Test setup through the server's HTTP API where an endpoint exists; Python
  only for what has no API.
- Remove `playwright` from `pyproject.toml` dev extras and `uv.lock`.

## Non-goals

- No new production endpoints. Test-only routes in the server were rejected.
- No change to the server, the SPA, or vitest component tests.
- No new tests or coverage beyond the port, except where isolation forces a
  rewrite (below).

## Anti-goals

- Silent coverage loss: a test dropped or weakened to make the port easier.
- A test that passes only because it ran alone — flaky under parallel workers.
- One Python process spawned per poll (slow suite).

## Constraints

- **chdb lock.** In local mode the server process holds the chdb file lock.
  The viewer seed (`seed.py viewer`) touches ClickHouse, so it must finish
  before the server starts. Seeds run *during* tests must stay SQL-only
  (`seed_graph_job` already is).
- **Distributed auth.** With `AAICLICK_JWT_SECRET` set, the server enforces
  auth and seeds an admin from `AAICLICK_ADMIN_USERNAME` /
  `AAICLICK_ADMIN_PASSWORD`. API calls from tests log in via
  `POST /api/v0/auth/login`; local mode needs no token.
- **One shared server.** `webServer` starts once per run, not per worker.
  Parallel workers share one server and one database (see Isolation).
- **Snowflake ids** exceed JS safe integers; keep every id a string, as the
  API already returns them.
- `aaiclick/test_vmodel.py` globs `test_e2e/**/*.py` for `req` tags; its
  `TAG_RE` already accepts `//`.

## Approaches

1. **HTTP API + Python launcher/seed script (picked).** Specs use
   Playwright's `request` fixture against the real API to submit and poll
   jobs; one Python script starts the stack and seeds what the API can't.
   Least Python glue, exercises the real API, polling is cheap.
2. **Python CLI for everything.** Port `helpers.py` 1:1 behind a CLI the specs
   shell out to. Smallest behavior change, but each poll spawns Python
   (~1–2 s of imports) — slow.
3. **Test-only seed endpoints in the server.** No subprocesses, but test code
   ships in production. Rejected.

Server launch: **`webServer`, one shared server (picked)** over a hand-written
per-worker launcher fixture. The per-worker launcher keeps today's isolation
but rebuilds what `webServer` provides; the cost of the pick is making a few
global-state tests isolation-safe.

## Design

### Layout

```
playwright.config.ts          # repo root, next to vite.config.ts
test_e2e/web/
  serve.py                    # webServer command: reset root, seed viewer, exec uvicorn
  seed.py                     # kept; gains a JSON CLI for in-test seeds
  fixtures.ts                 # test.extend: api client, shot, openPage, login
  api.ts                      # submitJob, waitForTask, waitForJobCompleted, jobGraph, ...
  *.spec.ts                   # one per current test_*.py
```

`conftest.py`, `helpers.py` and every `test_*.py` in `test_e2e/web/` are
deleted. `test_e2e/conftest.py` stays (other suites use it).

### `playwright.config.ts`

- `testDir: "test_e2e/web"`, `use.baseURL`, Chromium only, headless.
- Port: fixed, e.g. `8765` (config has no free-port hook; override with
  `AAICLICK_E2E_PORT`).
- Sets `process.env.AAICLICK_LOCAL_ROOT` (`tmp/e2e-root`, absolute,
  gitignored) and `AAICLICK_SANDBOX` at the top of the config, so `webServer`
  processes *and* test workers (which spawn `seed.py`) see the same database.
  Not under `test-results/`: Playwright clears `outputDir` after `webServer`
  is up, which would delete the root under a running server. *(Builder's
  call.)*
- `webServer`:
  - always: `uv run python test_e2e/web/serve.py --port <port>`, `url:
    <base>/health`, `timeout: 120_000`, `reuseExistingServer: !process.env.CI`.
  - distributed only (`AAICLICK_SQL_URL` is Postgres): **4**
    `uv run python -m aaiclick execution-worker start` entries (one worker
    runs one task at a time; a single one would queue every Playwright
    worker's jobs and break the tight live-update waits), and
    `uv run python -m aaiclick background start --poll-interval 1`. These have
    no URL; use `wait: { stdout: /…/ }` on a startup log line if one exists,
    else start them with no readiness wait (jobs queue until they poll).
  - `stdout: "ignore"`, `stderr: "pipe"`: Playwright prints stderr in the
    run output, replacing the `pytest_terminal_summary` log tail.
- `workers`: default (parallel); `fullyParallel: false` so tests in one file
  keep their order and file-level `beforeAll` seeds.
- Reporters: `list` locally; in CI `list` + `junit` (to
  `tmp/playwright-report.xml`) + `html` (uploaded artifact on failure).

### `serve.py`

Replaces the `base_url` fixture's setup:

1. Wipe and recreate `AAICLICK_LOCAL_ROOT`; `init_bare_repo` the sandbox
   remote at `AAICLICK_SANDBOX` (from `aaiclick.testing`).
2. If `is_local()`: run the viewer seed (`setup_api.setup()`, then
   `seed_filler_jobs` + `seed_viewer_objects`) and let it release chdb —
   in-process then `os.execvp` uvicorn, or as a subprocess; builder's call.
3. Exec `uvicorn aaiclick.server.app:app --port <port> --log-level warning`.

Distributed mode: CI already runs `aaiclick migrate upgrade head`; the viewer
tests stay local-only as today.

### `seed.py` CLI

Keep the module and its `viewer` command. Add:

```
python test_e2e/web/seed.py graph <name> [--states <json>] [--job-status <S>]   # prints {"job_id": "..."}
python test_e2e/web/seed.py graphs <prefix> <count> [--states ...]              # prints {"job_ids": [...]}
python test_e2e/web/seed.py submit <name> <entrypoint> [--kwargs <json>] [--max-retries N]
```

`submit` exists because `RunJobRequest` has no `max_retries` (the flaky-task
attempts test needs `max_retries=2`). Plain submits go through the API.

Specs call these via `execFileSync("uv", ["run", "python", SEED, ...])` from
a helper in `api.ts`, in `beforeAll` / per-test setup only — never in a poll
loop. Output is JSON on stdout.

### `api.ts` — helper mapping

| Python helper              | Node replacement                                                                   |
|----------------------------|------------------------------------------------------------------------------------|
| `open_page`, `login_if_needed` | `openPage(page, path)` in `fixtures.ts`, same selectors                        |
| `submit_job(name, ep)` where name = last segment of ep | `POST /api/v0/jobs:run {name: ep}`                     |
| `submit_job` with a custom name | `POST /api/v0/registered-jobs {name, entrypoint}` then `POST /jobs:run {name}` |
| `submit_job(..., max_retries)` | `seed.py submit`                                                              |
| `job_tasks`, `wait_for_task`   | poll `GET /api/v0/jobs/{id}` (`tasks`) with `expect.poll`                     |
| `wait_for_job_completed`       | poll `GET /jobs/{id}/stats`; on non-COMPLETED fail with each failed task's error from the stats |
| `wait_for_sandbox_settled`     | poll `GET /api/v0/sandbox` + `GET /jobs/{id}`                                 |
| `job_graph`                    | `GET /api/v0/jobs/{id}/graph`                                                 |
| `job_result`                   | `GET /jobs/{id}`, read the result task's `result`; if that isn't the native value `get_job_result` resolves, a `seed.py result <job_id>` command |
| `seed_graph_job`               | `seed.py graph`                                                               |

The `api` fixture is a worker-scoped `APIRequestContext` with `baseURL` and,
when auth is on, an `Authorization: Bearer` header from one login per worker.

### Fixtures

- `shot(name)`: full-page PNG to `test-results/shots/<worker>-<NN>-<name>.png`
  (worker index prefix, per-worker counter), same as today. Playwright's
  default `outputDir` is `test-results/` and is wiped at run start, which
  gives today's "reset per run" for free; the `/screenshots` skill keeps
  finding them there.
- `isLocal`: `!AAICLICK_SQL_URL?.startsWith("postgres")` (mirrors
  `is_local()` for the CI matrix); `test.skip(!isLocal, ...)` for viewer
  tests.
- SPA-built guard: `test.skip(!existsSync("aaiclick/server/static/index.html"))`
  as in `test_sandbox.py`.
- Python module-scoped fixtures → `test.beforeAll` in a `test.describe`.

### Isolation on a shared server

Every job, task and sandbox file a test creates gets a name unique to the
run (e.g. suffix `testInfo.workerIndex` + a counter, or a random tag), and
assertions look only at rows carrying it. Known global-state tests to audit
and fix during the port:

- `test_prompt_dropdown.py` — counts dropdown rows (`== 50`) across all tasks.
- `test_viewer.py` — filler/wide jobs from the viewer seed; "latest job/task
  by typed name".
- `test_sandbox.py` — `wait_for_sandbox_settled` waits on *every* submission.
- `test_smoke.py` — live-update tests watching the whole jobs list
  ("updates live without polling").

Where a test genuinely needs a quiet server (e.g. asserts no polling while
nothing else runs), put it in a `test.describe.configure({ mode: "serial" })`
file and give that file its own Playwright project with `workers: 1` that
runs after the parallel project (`dependencies`). Builder judges per test.

### CI and repo wiring

- `package.json`: add `@playwright/test` (same version line as `playwright`,
  `^1.63.0`); script `"e2e": "playwright test"`.
- `.github/workflows/_test-reusable.yaml` `UI e2e dist` job: `setup-playwright`
  with `cli: npx playwright`; `npm ci` before it; replace the `run-pytest`
  step with `npx playwright test`, then publish the JUnit XML with
  `dorny/test-reporter` as `run-pytest` does today (capture the exit code,
  publish, re-raise). Check name becomes `Playwright Results (UI e2e dist)`.
  Upload `playwright-report/` and `test-results/shots/` on failure. Keep
  `uv sync` (server, seed). *(Builder's call.)*
- New `UI e2e local` job: same steps without the service containers, env
  or migrations. Today only the dist job runs `test_e2e/web/`, so the 11
  local-only viewer tests and `serve.py`'s chdb seed path run nowhere in CI;
  without this job a broken port of them would go unnoticed.
- `tsconfig`: add `test_e2e/web/*.ts` + `playwright.config.ts` to a config
  `npm run check` covers (e.g. `tsconfig.node.json`); extend Prettier's glob
  to `test_e2e/web/**/*.ts`.
- `aaiclick/test_vmodel.py`: add `"test_e2e/**/*.spec.ts"` to `TEST_GLOBS`.
- `pyproject.toml`: drop `playwright>=1.56.0` from `dev`; `uv lock`.
- `.gitignore`: add `playwright-report/`; update the `test-results/` comment.

### Docs

- `docs/contributor/testing.md` "Frontend tests": table row becomes
  `Playwright (Node) | test_e2e/web/, npx playwright test`; replace "One test
  body, both modes" and "Why Playwright Python" with the API + seed-script
  approach and the shared-server isolation rule.
- `.claude/skills/python-testing-style/SKILL.md`: drop the `test_e2e/web`
  fixture note.
- `docs/designs/future.md:296`: path to `seed.py` unchanged.

## Left to the builder

- Port order and per-file commits.
- Exact unique-name scheme and per-test isolation rewrites.
- Whether `serve.py` seeds in-process then execs, or runs the seed as a
  subprocess.
- Readiness signal for the distributed workers.
- `job_result` via API vs `seed.py result`.
