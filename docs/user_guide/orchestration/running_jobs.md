Running Jobs
---

# Running Jobs

Every action is available from three surfaces: Python (inside
`async with orch_context():`), the CLI, and the REST API (interactive docs at `/api/v0/docs` on the
[server](../deployment.md)). The [MCP server](../mcp.md) exposes the same
operations. In distributed mode the mutating REST endpoints require admin
scope, from a session or an [API token](../access.md#api-tokens).

## Run a job

- If a registered job matches `name`, the run links to it. <!-- req: job, run, registered -->
- The run's `kwargs` are merged over the registration's `default_kwargs`. <!-- req: job, run, registered, kwargs -->
- Otherwise the job runs standalone — registration is not a prerequisite. <!-- req: job, run, unregistered -->

=== "Python"

    ```python
    from aaiclick.orchestration import orch_context
    from aaiclick.orchestration.registered_jobs import run_job

    async with orch_context():
        job = await run_job("crawl", "myapp.pipelines.crawl", kwargs={"url": "https://example.com"})
    ```

=== "CLI"

    ```bash
    python -m aaiclick run-job crawl --kwargs '{"url": "https://example.com"}'

    # Repeatable KEY=VALUE pairs; values are JSON-parsed (depth is an int,
    # force a bool, and the unparseable url stays a string).
    python -m aaiclick run-job crawl --set url=https://example.com --set depth=3 --set force=true
    ```

    `--set` beats `--kwargs`, which beats the registration's `default_kwargs`. <!-- req: job, run, cli, set wins: a --set value beats the same key in --kwargs -->
    A value that is not valid JSON stays a string. <!-- req: job, run, cli, set types: a --set value is read as JSON, or kept as a string -->

=== "REST"

    ```bash
    curl -X POST http://127.0.0.1:5255/api/v0/jobs:run \
      -H "Content-Type: application/json" \
      -d '{"name": "crawl", "kwargs": {"url": "https://example.com"}}'
    ```

    A dotted `name` (e.g. `"myapp.pipelines.crawl"`) is used as the entrypoint
    directly, and the job is named after its last part. <!-- req: job, run, name, dotted: a dotted name is the entrypoint, and its last part names the job -->
    A bare name reuses the registered job's entrypoint. <!-- req: job, run, name, bare -->

All three surfaces also accept `preservation_mode` and the runner fields —
`entry_type` / `command` / `command_env` (see [Shell tasks](runners.md#shell-tasks)) and
`image` / `git_*` / `dockerfile` (see [Image source](runners.md#image-source-docker-kubernetes)).

## Wait for completion

- `run-job` returns as soon as the job is queued. <!-- req: job, wait, not by default -->
- `run-job --progress` blocks until the job has ended. <!-- req: job, wait, progress -->
- `job wait` does the same for an already-submitted job, by id or name. <!-- req: job, wait, submitted -->


```bash
python -m aaiclick run-job crawl --set url=https://example.com --progress
python -m aaiclick job wait crawl --timeout 900
```

Both exit **non-zero** when the run did not succeed, so `set -e` scripts and CI stop on it:

- The task table is printed again only when the status counts change. <!-- req: job, wait, table -->
- A failed job exits non-zero and prints the failing task's full error and its `task get` command. <!-- req: job, wait, failed: waiting for a failed job exits non-zero and prints the failing task's full error -->
- A cancelled job ends the wait too. <!-- req: job, wait, cancelled -->
- A timeout exits non-zero: `--timeout`, by default `AAICLICK_JOB_WAIT_TIMEOUT`, 3600 s. <!-- req: job, wait, timeout: a wait that reaches its timeout, one hour by default, exits non-zero --> It stops watching while the job keeps running.
- `--json` prints the final stats as one parseable document, with diagnostics on stderr. <!-- req: job, wait, json -->

The wait follows the returned job id, so an unregistered dotted entrypoint
blocks and reports the same way.

```bash
python -m aaiclick run-job myapp.pipelines.crawl --set depth=3 --progress

# A dotted run is named after the last segment, so it is waitable by name too:
python -m aaiclick job wait crawl
```

When several jobs have the name, the latest one is meant. <!-- req: job, wait, submitted, latest: a job name means the latest job of that name -->

!!! warning "A bare name that was never registered is not an entrypoint"
    With no `crawl` registration, `run-job crawl` is rejected before anything
    is queued: `No registered job named 'crawl'; register it or pass a dotted
    entrypoint`. <!-- req: job, run, name, bare, unknown: a bare name without a registration is rejected and nothing is queued -->

## Register a job

The catalog of known jobs, separate from individual runs. Each entry stores an
entrypoint, optional cron schedule, default kwargs, preservation-mode default,
runner defaults, and enabled flag. <!-- req: job, register, entry: a registration stores the entrypoint and the defaults of its runs -->

- A new registration is enabled. <!-- req: job, register, enabled -->
- With a schedule it gets its next run time. <!-- req: job, register, next run -->
- `register-job` takes the last dotted part of `entrypoint` as the default `name`. <!-- req: job, register, name, default -->

=== "Python"

    ```python
    from aaiclick.orchestration import orch_context
    from aaiclick.orchestration.registered_jobs import register_job

    async with orch_context():
        await register_job(
            name="crawl",
            entrypoint="myapp.pipelines.crawl",
            schedule="0 8 * * *",
            default_kwargs={"depth": 3},
        )
    ```

=== "CLI"

    ```bash
    python -m aaiclick register-job myapp.pipelines.crawl --name crawl \
        --schedule "0 8 * * *" --kwargs '{"depth": 3}'
    ```

=== "REST"

    ```bash
    curl -X POST http://127.0.0.1:5255/api/v0/registered-jobs \
      -H "Content-Type: application/json" \
      -d '{"name": "crawl", "entrypoint": "myapp.pipelines.crawl", "schedule": "0 8 * * *", "default_kwargs": {"depth": 3}}'
    ```

Where a job runs is set here too: nothing → a subprocess on the worker,
`--image` → a container from that image, <!-- req: job, register, image: a registration can name the image its runs use -->
`--build` → a container built from your repo <!-- req: job, register, build: a registration can ask for an image built from the repo -->
(Python and REST: `image` / `build`). Build options without `build` are refused. <!-- req: job, register, build, options alone --> Flags, defaults and container
vs Pod: [Runners](runners.md).

Job names follow the [object name rule](../persistent_objects.md#names): letters,
digits and `_`, not starting with a digit, at most 128 characters. Others fail with HTTP 422; <!-- req: job, register, name, rule: a job name that breaks the name rule is refused -->
names registered before the rule keep running. <!-- req: job, register, name, rule, older -->

Registering an existing name fails (HTTP 409). <!-- req: job, register, duplicate --> Pass `--replace` (Python
`replace=True`, REST/MCP `"replace": true`) to overwrite it — e.g. after a
signature change leaves stale `default_kwargs`. Every field is replaced: omitting `--schedule`
clears the schedule, and `enabled` resets to true. <!-- req: job, register, replace: replacing a registration sets every field again, also the ones left out -->

## Enable, disable, unregister, list registrations

=== "Python"

    ```python
    from aaiclick.orchestration import orch_context
    from aaiclick.orchestration.registered_jobs import (
        disable_job,
        enable_job,
        list_registered_jobs,
        unregister_job,
    )

    async with orch_context():
        await enable_job("crawl")
        await disable_job("crawl")
        registrations = await list_registered_jobs(enabled_only=True)
        await unregister_job("crawl")  # past runs stay, unlinked
    ```

=== "CLI"

    ```bash
    python -m aaiclick job enable crawl
    python -m aaiclick job disable crawl
    python -m aaiclick job unregister crawl
    python -m aaiclick registered-job list
    ```

=== "REST"

    ```bash
    curl -X POST http://127.0.0.1:5255/api/v0/registered-jobs/crawl/enable
    curl -X POST http://127.0.0.1:5255/api/v0/registered-jobs/crawl/disable
    curl -X DELETE http://127.0.0.1:5255/api/v0/registered-jobs/crawl
    curl http://127.0.0.1:5255/api/v0/registered-jobs
    ```

- Enabling a scheduled job gives it a next run time again. <!-- req: job, register, enable -->
- A disabled job has no next run. <!-- req: job, register, disable -->
- Unregistering a job keeps its past runs, no longer linked to it. <!-- req: job, register, unregister -->
- The list shows all registrations, or only the enabled ones. <!-- req: job, register, list -->

## Cron scheduling

The background worker launches a registered job with a `schedule` (standard
cron expression) when its next run is due. <!-- req: job, schedule, due: a job whose next run is due is started by the background worker -->

- The run uses the registration's `default_kwargs` and defaults; manual `run_job()` calls can override them per run. <!-- req: job, schedule, defaults: a scheduled run uses the defaults of its registration -->
- A disabled job, or one without a schedule, is not started. <!-- req: job, schedule, skipped -->
- Schedules also run in local mode. <!-- req: job, schedule, due, local -->

## Preservation modes

A `Job`'s `preservation_mode` controls which tables survive cleanup after it
completes; task execution is identical in both modes.

| Mode         | What survives after job              | Use case                       |
|--------------|--------------------------------------|--------------------------------|
| `NONE`       | Persistent tables only (default)     | Production runs <!-- req: job, preservation, none: after a NONE job only its persistent tables stay --> |
| `FULL`       | All tables until the job TTL expires | Development / debugging <!-- req: job, preservation, full: after a FULL job all its tables stay until the job expires --> |

Set the default with `AAICLICK_DEFAULT_PRESERVATION_MODE` (`NONE` or `FULL`);
override it per submission:

```python
from aaiclick.orchestration import PRESERVATION_FULL
from aaiclick.orchestration.registered_jobs import run_job

await run_job(
    "debug_run",
    "myapp.pipelines.crawl",
    preservation_mode=PRESERVATION_FULL,
)
```

The effective mode resolves by precedence:

| Level | Source                                       | Wins when                            |
|-------|----------------------------------------------|--------------------------------------|
| 1     | Explicit `run_job(...)` argument             | The caller passes a non-`None` value <!-- req: job, preservation, order, argument: the mode passed to run_job wins --> |
| 2     | Registered job's `preservation_mode`         | The registration carries a default <!-- req: job, preservation, order, registration: without an argument the registration's mode is used --> |
| 3     | `AAICLICK_DEFAULT_PRESERVATION_MODE` env var | Set in environment <!-- req: job, preservation, order, environment: without both, AAICLICK_DEFAULT_PRESERVATION_MODE is used, in any letter case --> |
| 4     | `"NONE"`                                     | Hardcoded fallback <!-- req: job, preservation, order, fallback: with nothing set, the mode is NONE --> |
