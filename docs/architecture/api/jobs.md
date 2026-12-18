Jobs
---

Wire contract for jobs and registered jobs: `aaiclick/internal_api/jobs.py` and `registered_jobs.py`.

# Verbs

## Jobs

| CLI                | Internal API           | REST (under `/api/v0`)    | MCP tool     | UI view                          |
|--------------------|------------------------|---------------------------|--------------|----------------------------------|
| `job list`         | `list_jobs(filter)`    | `GET /jobs`               | `list_jobs`  | `@jobs`                          |
| `job get <ref>`    | `get_job(ref)`         | `GET /jobs/{ref}`         | `get_job`    | `@job`                           |
| `job stats <ref>`  | `job_stats(ref)`       | `GET /jobs/{ref}/stats`   | `job_stats`  | —                                |
| —                  | `get_job_graph(ref)`   | `GET /jobs/{ref}/graph`   | —            | `@job <ref> graph`               |
| —                  | `get_job_timings(ref)` | `GET /jobs/{ref}/timings` | —            | `@job <ref> timings`, `duration` |
| `job cancel <ref>` | `cancel_job(ref)`      | `POST /jobs/{ref}/cancel` | `cancel_job` | `cancel <ref>`                   |
| `run-job <name>`   | `run_job(request)`     | `POST /jobs:run`          | `run_job`    | `run <name>`                     |
| `job wait <ref>`   | —                      | —                         | —            | —                                |
| `docker init`      | —                      | —                         | —            | —                                |

- `job wait <ref>` and `run-job --progress` are CLI-only compositions over `job_stats`. Blocking a request for up to 600s is not a valid server shape, so REST clients poll `GET /jobs/{ref}/stats`.
- `docker init` scaffolds a `Dockerfile` for `--build` jobs on the caller's machine; it calls no internal API.
- `<ref>` is a job id or name; `resolve_job` turns either into the job.

## Registered jobs

| CLI                         | Internal API                   | REST (under `/api/v0`)                 | MCP tool               | UI view                         |
|-----------------------------|--------------------------------|----------------------------------------|------------------------|---------------------------------|
| `registered-job list`       | `list_registered_jobs(filter)` | `GET /registered-jobs`                 | `list_registered_jobs` | `@registered`                   |
| `register-job <entrypoint>` | `register_job(request)`        | `POST /registered-jobs`                | `register_job`         | `register [<name>]`             |
| `job enable <name>`         | `enable_job(name)`             | `POST /registered-jobs/{name}/enable`  | `enable_job`           | `@registered`, `enable <name>`  |
| `job disable <name>`        | `disable_job(name)`            | `POST /registered-jobs/{name}/disable` | `disable_job`          | `@registered`, `disable <name>` |
| `job unregister <name>`     | `unregister_job(name)`         | `DELETE /registered-jobs/{name}`       | `unregister_job`       | `unregister <name>`             |

# View Models

| Models                                                                                           | Defined in                              |
|--------------------------------------------------------------------------------------------------|-----------------------------------------|
| `JobView`, `JobDetail`, `JobStatsView`, `JobGraphView`, `JobTimingsView`, `RegisteredJobView`    | `aaiclick/orchestration/view_models.py` |
| `JobListFilter`, `RegisteredJobFilter`, `RunJobRequest`, `RegisterJobRequest`, `Page`, `Deleted` | `aaiclick/view_models.py`               |

# Errors

| Error      | Raised by                 |
|------------|---------------------------|
| `NotFound` | `jobs`, `registered_jobs` |
| `Conflict` | `jobs`, `registered_jobs` |
| `Invalid`  | `jobs`, `registered_jobs` |

Shapes, pagination and the error-to-status mapping: [Contracts](../contracts.md).

# See Also

- User guide: [Running Jobs](../../user_guide/orchestration/running_jobs.md), [Managing Jobs](../../user_guide/orchestration/managing_jobs.md)
- Design: [Orchestration](../../designs/orchestration.md)
