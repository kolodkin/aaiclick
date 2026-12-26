Environment Variables
---

Every `AAICLICK_*` variable aaiclick reads, with the page that explains it. A
variable with no page is described here in full.

# Backends

| Variable              | Sets                                          | Described in                           |
|-----------------------|-----------------------------------------------|----------------------------------------|
| `AAICLICK_CH_URL`     | ClickHouse: embedded chdb, or a server        | [Local mode](deployment.md#local-mode) |
| `AAICLICK_SQL_URL`    | Orchestration database: SQLite, or PostgreSQL | [Local mode](deployment.md#local-mode) |
| `AAICLICK_LOCAL_ROOT` | Directory for local-mode state                | [Local mode](deployment.md#local-mode) |

The compose stack's own `.env` keys are in
[Docker Compose mode](deployment.md#docker-compose-mode).

# Server and access

| Variable                                                                     | Sets                                      | Described in                      |
|------------------------------------------------------------------------------|-------------------------------------------|-----------------------------------|
| `AAICLICK_ALLOWED_HOSTS`                                                     | Extra `Host` names a local server answers | [DNS Rebinding](dns_rebinding.md) |
| `AAICLICK_JWT_SECRET`, `AAICLICK_JWT_ACCESS_TTL`, `AAICLICK_JWT_REFRESH_TTL` | Session signing secret and lifetimes      | [Access](access.md#configuration) |
| `AAICLICK_ADMIN_USERNAME`, `AAICLICK_ADMIN_PASSWORD`                         | The first admin                           | [Access](access.md#configuration) |
| `AAICLICK_PUBLIC_URL`, `AAICLICK_PASSWORD_RESET_TTL`                         | Password-reset links                      | [Access](access.md#configuration) |
| `AAICLICK_AUDIT_LOG`                                                         | What the audit log records                | [Access](access.md#configuration) |
| `AAICLICK_SANDBOX`                                                           | Git remote that enables the sandbox       | [Sandbox](sandbox.md#enabling)    |

# Jobs and tasks

| Variable                             | Sets                                                                                                                                      | Described in                                                             |
|--------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------|
| `AAICLICK_DEFAULT_PRESERVATION_MODE` | Which tables survive a job by default                                                                                                     | [Preservation modes](orchestration/running_jobs.md#preservation-modes)   |
| `AAICLICK_JOB_TTL_DAYS`              | Days a finished job is kept, with its tables, logs and lineage, before the background worker deletes it (default 90); global objects stay | —                                                                        |
| `AAICLICK_JOB_WAIT_TIMEOUT`          | Default `--timeout` of `job wait` and `run-job --progress`                                                                                | [Wait for completion](orchestration/running_jobs.md#wait-for-completion) |
| `AAICLICK_TASK_LOGS`                 | Where task output goes                                                                                                                    | [Task Logs](orchestration/managing_jobs.md#task-logs)                    |
| `AAICLICK_TASK_TIMEOUT`              | Wall-clock limit per task, in seconds; unset means no limit                                                                               | —                                                                        |

A task that runs past `AAICLICK_TASK_TIMEOUT` fails with `Task timed out after
<n>s`, in every deployment mode. <!-- req: worker, execution, task timeout: a task that runs past AAICLICK_TASK_TIMEOUT fails -->

# Workers and runners

| Variable                                                                                                              | Sets                                                                                                      | Described in                                                                 |
|-----------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------|
| `AAICLICK_RUNNER`                                                                                                     | Where container tasks run: `docker` or `kubernetes`                                                       | [Runner modes](orchestration/runners.md#runner-modes)                        |
| `AAICLICK_DOCKER_BIN`, `AAICLICK_KUBECTL_BIN`                                                                         | The `docker` and `kubectl` binaries the worker calls (defaults `docker`, `kubectl`)                       | —                                                                            |
| `AAICLICK_REGISTRY`, `AAICLICK_REGISTRY_INSECURE`, `AAICLICK_LOCAL_BUILD`                                             | Build mode for `--build` jobs                                                                             | [Image source](orchestration/runners.md#image-source-docker-kubernetes)      |
| `AAICLICK_BUILDKIT_ADDR`                                                                                              | The buildkitd that runs builds                                                                            | [Image source](orchestration/runners.md#image-source-docker-kubernetes)      |
| `AAICLICK_BUILDKIT_TLS_CACERT`, `AAICLICK_BUILDKIT_TLS_CERT`, `AAICLICK_BUILDKIT_TLS_KEY`                             | Certificate files for a TLS-protected buildkitd                                                           | —                                                                            |
| `AAICLICK_GITHUB_APP_ID`, `AAICLICK_GITHUB_APP_PEM_FILE`                                                              | GitHub App key for private-repo builds                                                                    | [Image source](orchestration/runners.md#image-source-docker-kubernetes)      |
| `AAICLICK_CHILD_BUILD_REMOTES`                                                                                        | Remotes a shell or jvm task's children may build from                                                     | [Image source](orchestration/runners.md#image-source-docker-kubernetes)      |
| `AAICLICK_BASE_IMAGE`                                                                                                 | Base image of the default Dockerfile                                                                      | [Default Dockerfile](orchestration/runners.md#default-dockerfile)            |
| `AAICLICK_PIP_INDEX_URL`, `AAICLICK_PIP_EXTRA_INDEX_URL`, `AAICLICK_PIP_TRUSTED_HOST`                                 | Package index settings passed to builds                                                                   | [Default Dockerfile](orchestration/runners.md#default-dockerfile)            |
| `AAICLICK_DOCKER_BUILD_ADD_HOST`, `AAICLICK_DOCKER_RUN_ADD_HOST`                                                      | Comma-separated `host:ip` entries (`host-gateway` works as the ip) added to builds and to task containers | —                                                                            |
| `AAICLICK_PASSTHROUGH_ENV`                                                                                            | Comma-separated names of worker variables copied into the containers and Pods that run Python tasks       | —                                                                            |
| `AAICLICK_K8S_NAMESPACE`, `AAICLICK_K8S_SERVICE_ACCOUNT`, `AAICLICK_K8S_IMAGE_PULL_SECRET`                            | Where and as whom task Pods run (namespace default `default`)                                             | [Kubernetes dispatching worker](deployment.md#kubernetes-dispatching-worker) |
| `AAICLICK_K8S_MAX_PENDING`, `AAICLICK_K8S_MAX_PENDING_TOTAL`, `AAICLICK_K8S_MAX_PODS`, `AAICLICK_K8S_PENDING_TIMEOUT` | Pod limits of the Kubernetes worker                                                                       | [Kubernetes mode](deployment.md#kubernetes-mode)                             |
| `AAICLICK_CACHE_DIR`                                                                                                  | Root of the task cache as the worker sees it (default `<AAICLICK_LOCAL_ROOT>/cache`)                      | [Cache volume](deployment.md#cache-volume)                                   |
| `AAICLICK_DOCKER_CACHE_DIR`                                                                                           | The cache root's path on the Docker host, when it differs from `AAICLICK_CACHE_DIR`                       | [Cache volume](deployment.md#cache-volume)                                   |
| `AAICLICK_K8S_CACHE_PVC`                                                                                              | The claim mounted into task Pods as the cache                                                             | [Cache volume](deployment.md#cache-volume)                                   |
| `AAICLICK_K8S_IO_IMAGE`                                                                                               | Helper image for shell and jvm Pods                                                                       | [Task Interface](task_interface.md#kubernetes-requirements)                  |

# Set for you, and debugging

| Variable                    | Sets                                                                     | Described in                                     |
|-----------------------------|--------------------------------------------------------------------------|--------------------------------------------------|
| `AAICLICK_IO_DIR`           | Set by aaiclick for a task: the directory of `in.json` / `out.json`      | [Task Interface](task_interface.md#the-contract) |
| `AAICLICK_CACHE_GLOBAL_DIR` | Set by aaiclick for a task: its global cache folder                      | [Task Interface](task_interface.md#the-contract) |
| `AAICLICK_CACHE_JOB_DIR`    | Set by aaiclick for a task: its job cache folder                         | [Task Interface](task_interface.md#the-contract) |
| `AAICLICK_DEBUG`            | `1` prints full tracebacks from the CLI                                  | [CLI](cli.md#errors)                             |
| `AAICLICK_DEBUGGER`         | `1` lets a debugger console reach the embedded chdb client in local mode | —                                                |
