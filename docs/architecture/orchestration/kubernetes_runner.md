Kubernetes Runner
---

The Kubernetes runner executes each task in a fresh Pod built from the user's
repo at a specific git SHA — the [Docker runner](orchestration.md) model with
`docker run` swapped for a Pod. Both hand results back through the shared
`remote_task_results` transport. Image builds and task logs are
the Docker runner's too: [Image source](orchestration.md#image-source), [Task Logs](orchestration.md#task-logs).

Unlike the other runners, one kubernetes worker drives **many Pods at once**: a
reconciler over the namespace's task Pods, bounded by what the cluster can
schedule rather than by worker replicas, that re-adopts its Pods after a
restart.

`docker` and `kubectl` are both driven through one subprocess helper
(`aaiclick/orchestration/execution/cli.py`) that either captures output <!-- req: runner, kubernetes, command, output: the output of docker and kubectl is captured --> or tees
it live, which `kubectl logs -f` needs. <!-- req: runner, kubernetes, command, live: docker and kubectl output can be shown while the command runs -->

!!! info "Why the CLI, not `aiodocker` / `kubernetes_asyncio`"
    Neither Docker nor Kubernetes ships an *official* async client — both async
    libraries are third-party, so adopting them means two unrelated
    dependencies, not unification. The build path (`docker buildx build` on a
    remote buildkitd, secrets, `--add-host`, registry auth) is also far simpler
    via the CLI. A host that runs k8s jobs already has `kubectl`, exactly as
    docker jobs assume `docker`.

# Launch unit: a bare Pod

The worker creates a bare Pod with `restartPolicy: Never`, not a Kubernetes
`Job`. <!-- req: runner, kubernetes, pod, bare: each task is one Pod that the cluster never restarts --> aaiclick already owns retries (`Task.max_retries` / `attempt`) and
dead-worker reaping; a `Job` controller's own backoff and re-creation would
duplicate and fight that. The worker is the sole authority on the Pod's
lifecycle.

Every Pod carries the labels `aaiclick/managed=true`, `aaiclick/job-id`,
`aaiclick/task-id` and `aaiclick/run-epoch`; the watch, the gate and restart
reclaim all key on them. <!-- req: runner, kubernetes, pod, labels: a Pod names its job, task and attempt in its labels --> A Pod without them is ignored. <!-- req: runner, kubernetes, pod, labels, others --> The Pod kind (module / shell / jvm) comes from the
task's `entry_type`, not a label.

## Secrets owned by their Pod

The per-attempt Secret holds the DB URLs (module) or `command_env` (shell), <!-- req: runner, kubernetes, secret: database passwords and command_env are kept in a Secret, not in the Pod spec --> and
the worker may not list Secrets (`rbac.yaml`: create / delete only), so no
Secret may outlive its Pod. The Pod is created first (`kubectl apply -o json`
returns its `uid`), then the Secret with an `ownerReferences` entry to that uid; <!-- req: runner, kubernetes, secret, owned: the Secret belongs to its Pod, so it goes when the Pod goes -->
the garbage collector removes the Secret however the Pod goes — worker delete,
eviction, manual delete. Until the Secret exists the Pod waits in
`CreateContainerConfigError`; a worker crash in between leaves a Pod that never
starts, which the not-started deadline fails and deletes.

# Result handoff via `remote_task_results`

**Implementation**: `aaiclick/orchestration/execution/remote_result.py`

A Pod may land on a different node, so a bind-mounted file handoff has no
equivalent. The container writes a `remote_task_results` row — `success`,
`result_ref` (the serialized task result) or `error` — that the host reads back. <!-- req: runner, kubernetes, result: a Pod writes its result to a table that the worker reads --> When there is no row, the task fails with the exit code or the reason. <!-- req: runner, kubernetes, result, missing -->

The primary key is `(task_id, run_epoch)`. `run_epoch` is the fencing token
`clear_task` bumps and the worker captures at claim time. The host launches the
Pod with the epoch it claimed and reads the row back at that epoch. A concurrent
`clear_task` bumps the live epoch, so the Pod's row lands under the old epoch
(ignored), the host reads its own captured epoch, and terminal status writes
stay fenced as for every runner. <!-- req: runner, kubernetes, result, old attempt: a result or status written for an older attempt is ignored -->

!!! warning "The Pod must never write `Task.status` or a terminal `task_runs` status"
    Terminal writes happen only in the host's result handler, or in the
    background worker's expired-claim release. The Pod writes only its own
    `remote_task_results` row and, for module images, the `RUNNING` `task_runs`
    row `register_run` opens. <!-- req: runner, kubernetes, result, no status: the Pod never ends its own task --> Violating this reintroduces the double-write race
    the reaper invariant exists to prevent.

# The reconciler

**Implementation**: `aaiclick/orchestration/execution/k8s_worker_loop.py`

`execution-worker start` runs the reconciler when `AAICLICK_RUNNER` is
`kubernetes` (the serial mp loop otherwise). Everything runs on one asyncio
event loop; per-tick cost is fixed, not per Pod.

```
+------------------------------------------------------+
| ExecutionWorker  (AAICLICK_RUNNER=kubernetes)        |
| +-----------+   +-----------------+   +------------+ |
| | Pod watch |-->| Pod-state map   |-->| Gate       | |
| +-----------+   +-----------------+   +------------+ |
|    | futures          | wake event        | open     |
|    |        +------------------------------------+   |
|    |        | Dispatcher: reclaim, claim, spawn  |   |
|    |        +------------------------------------+   |
|    v                   | create_task                 |
| +---------------------------+ +-----------+ +------+ |
| | Module coro | Shell coro  | | Heartbeat | |Status| |
| | Host task (mp child) x 1  | | 30 s      | | 1 s  | |
| +---------------------------+ +-----------+ +------+ |
+------------------------------------------------------+
```

| Component   | Behaviour                                                                                                                                                                                                                                                                                          |
|-------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Pod watch   | One `kubectl get pods --watch-only --output-watch-events -l aaiclick/managed=true -o json` stream; updates the map, resolves per-Pod stage futures, wakes the dispatcher. On stream end: re-list, re-watch; a re-list on every heartbeat tick backstops events lost between list and stream start. <!-- req: runner, kubernetes, watch, missed events: a Pod event that was missed is picked up at the next heartbeat --> |
| Pod state   | Labels, `spec.nodeName`, phase, `io-in` / `task` container states. **Done** = the `task` container terminated, or the Pod is gone — one rule for module and shell Pods (a shell Pod's `io` sidecar never exits). <!-- req: runner, kubernetes, watch, done: a Pod is done when its task container ended or the Pod is gone --> |
| Gate        | Pure function over the map, see [Capacity gate](#capacity-gate).                                                                                                                                                                                                                                   |
| Dispatcher  | Wakes on a Pod event or a 1 s tick; while the gate is open, claims (skipping capped jobs and, while one runs, host tasks) and spawns one coroutine per task. The first pass is restart reclaim.                                                                                                    |
| Module coro | Pod, then owned Secret → await done → read `remote_task_results` → delete the Pod.                                                                                                                                                                                                                 |
| Shell coro  | Stage `in.json` → Pod (+ Secret when `command_env`) → `io-in` running: `kubectl cp` → `task` running: `register_run`, follow logs → done: `kubectl exec` reads `out.json` → delete the Pod.                                                                                                        |
| Host task   | `image_source IS NULL` tasks (image builds, plain host tasks) keep the mp child, one at a time; the claim query skips them while one runs. <!-- req: runner, kubernetes, host task: tasks without an image run one at a time next to the Pods --> |
| Heartbeat   | Every 30 s: worker heartbeat, one claim-renew UPDATE for every in-flight Pod run, then the stale-Pod sweep. <!-- req: runner, kubernetes, claims: each heartbeat renews the worker's claims on its running tasks --> |
| Status      | Every 1 s: one SELECT of each in-flight run's abort state plus its attempt's `RUNNING` `task_runs.started_at`. Drives cancellation and both deadlines. <!-- req: runner, kubernetes, status: the worker sees within a second that a task was cancelled or cleared --> |

A coroutine registers its Pod's futures **before** `kubectl apply`, so no event
is missed. <!-- req: runner, kubernetes, watch, fast pod: a Pod that ends at once is still seen --> Cancellation is delivered as `Task.cancel(reason)`: a plain cancel
(`cancel_job` / `clear_task`) deletes the Pod and reports `"cancelled"`; <!-- req: runner, kubernetes, cancel: cancelling a job deletes the Pods of its tasks --> a
deadline reason deletes the Pod and reports that reason as the failure. <!-- req: runner, kubernetes, cancel, deadline: a Pod deleted for a deadline fails with that reason -->

## Capacity gate

Unscheduled Pods are the backpressure signal: Kubernetes (and any autoscaler —
cluster-level, outside aaiclick's RBAC) does the capacity accounting; the worker
only stops claiming while too many of its Pods wait for a node. A Pod is
unscheduled when it has no `spec.nodeName`; Pod tasks the watch has not reported
yet count as unscheduled too, so a burst of claims within one tick cannot
overshoot.

| Setting                 | Env var                          | Default           | Effect                                                |
|-------------------------|----------------------------------|-------------------|-------------------------------------------------------|
| `max_pending` (per job) | `AAICLICK_K8S_MAX_PENDING`       | 10                | A job at the cap is skipped by the claim; others flow |
| `max_pending_total`     | `AAICLICK_K8S_MAX_PENDING_TOTAL` | 4 × `max_pending` | Claiming pauses                                       |
| `max_pods`              | `AAICLICK_K8S_MAX_PODS`          | unset             | Optional cap on live (not done) Pods                  |
| `pending_timeout`       | `AAICLICK_K8S_PENDING_TIMEOUT`   | 900 s             | Not-started deadline, see [Deadlines](#deadlines)     |

Counts are namespace-wide, so with several worker replicas the limits —
`max_pods` included — are shared, not per replica. A `ResourceQuota` rejection
of `kubectl apply` (`exceeded quota`) releases the claim back to `PENDING` under
a new epoch, with no attempt consumed. <!-- req: runner, kubernetes, quota: a Pod that the quota refuses goes back to the queue and loses no attempt --> The task's `retry_after` keeps every
replica off it for 30 s, and the refused worker claims nothing meanwhile. <!-- req: runner, kubernetes, quota, pause: after a refusal the worker takes no tasks for a while -->

A claim already in flight when the refusal lands cannot take the task back; <!-- req: runner, kubernetes, quota, pause, running claim: a claim already on its way does not take the refused task again --> it
may return another task, which is refused once too:

```mermaid
sequenceDiagram
    participant D as Dispatcher
    participant A as Task A run
    participant DB as Database
    participant K as Kubernetes
    D->>DB: claim
    DB-->>D: task A
    D->>A: start
    A->>K: kubectl apply
    D->>DB: claim (pause not set yet)
    K-->>A: exceeded quota
    Note over A: set the worker's pause
    A->>DB: release A, retry_after = now + 30 s
    DB-->>D: task B (A is skipped)
    D->>K: start B, apply refused, B released the same way
    Note over D: pause seen, no further claim
```

## Deadlines

Both deadlines come from the aaiclick DB only — no Kubernetes timestamps, no
worker-local launch time — so they survive a restart and match what the UI
shows. A task counts as **started** once the attempt's `RUNNING` `task_runs`
row exists: `register_run` inside a module Pod, or the host's `register_run`
when a shell Pod's `task` container starts.

| Phase       | Deadline                              | On expiry                                                                                                                                                        |
|-------------|---------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Not started | `tasks.started_at + pending_timeout`  | Delete the Pod; fail with the scheduler message or container waiting reason (`ImagePullBackOff: …`), or "Pod running but the task never started"; normal retries <!-- req: runner, kubernetes, not started, clock: the time to start counts from the claim, also for a running Pod that never opened its run --> |
| Started     | `task_runs.started_at + task timeout` | Delete the Pod; fail through normal retries <!-- req: runner, kubernetes, task timeout: the task timeout counts from the start of the run --> |

One rule covers "never fits" and stuck image pulls: no event parsing, no message
classification, no extra RBAC. A doomed task costs `pending_timeout ×
(max_retries + 1)` before it fails for good; the error carries the reason.
Fail-fast was rejected because Kubernetes documents no reason meaning
"permanent": `ImagePullBackOff` covers transient and permanent causes,
`InvalidImageName` / `ErrImagePull` exist only in kubelet source, the
autoscaler's `NotTriggerScaleUp` also fires on "max size reached", and OCI
registry codes reach the Pod only as free text.

## Ownership and restart

Ownership is `execution_worker_id` + `run_epoch`, as for every worker. A Pod
coroutine is **detached** before its cancel whenever the worker lets go of a
running Pod without finishing it; a detached coroutine deletes nothing.

- **Shutdown** (`SIGTERM`, `execution-worker stop`): stop claiming, detach every
  Pod coroutine, finish host tasks, deregister. The Pods keep running. <!-- req: runner, kubernetes, detach, shutdown: a worker that stops leaves its Pods running -->
- **Heartbeat outage**: 1.5 heartbeat intervals of silence (failed calls are
  retried at a quarter interval, each bounded by it) detach every Pod coroutine
  — before `ADOPT_AFTER`, so no adopter overlaps a live driver. <!-- req: runner, kubernetes, detach, no heartbeat: a worker that cannot send heartbeats lets its Pods go before another may take them --> The next good
  heartbeat re-lists and takes the worker's own Pods back unless another worker
  adopted them; <!-- req: runner, kubernetes, detach, back: when heartbeats work again, the worker takes its own Pods back --> a bounded worker (`--max-tasks`) stays up for that even with
  nothing in flight. This replaces `SELF_STOP_AFTER` on kubernetes.
  A heartbeat that is only slow is left to finish. <!-- req: runner, kubernetes, detach, slow heartbeat -->
- **Shutdown before the Pod exists**: a detached coroutine whose Pod never
  reached the cluster releases the claim, so a rollout costs no attempt. <!-- req: runner, kubernetes, detach, no pod yet: a worker that stops before the Pod exists gives the task back without using an attempt -->
- **One cancel per coroutine**: deadlines and aborts cancel a coroutine once;
  its cleanup (`kubectl delete --wait=false`, log drain) runs shielded, so a
  result is never lost to a second cancel. <!-- req: runner, kubernetes, cancel, once: a second cancel does not break off the clean-up of the first --> The delete does not wait for the Pod to end. <!-- req: runner, kubernetes, cancel, no wait -->
- **Lost ownership**: a claim-renew row that did not match is re-read — epoch
  changed (cleared / reaped) → cancel and delete the Pod; unchanged (adopted) →
  detach. <!-- req: runner, kubernetes, detach, adopted: a worker whose task was taken over leaves the Pod alone -->
- **Adoption**: a worker may take a run whose owner is `STOPPED` or silent for
  `ADOPT_AFTER` (2 × `HEARTBEAT_INTERVAL`); <!-- req: runner, kubernetes, adopt: a worker may take over a run only when its owner has stopped or is silent --> adoption is fenced on the previous
  owner and the epoch, so two restarting replicas cannot both win. <!-- req: runner, kubernetes, adopt, one winner: only one worker can take over a run -->

On start (and after an outage) the worker lists the managed Pods, loads their
tasks and settles each one; the same pass without adoption runs on every
heartbeat tick as the **stale-Pod sweep**, so Pods of tasks reaped or cleared
during a long outage do not hold capacity:

| Task row                                  | Action                                                         |
|-------------------------------------------|----------------------------------------------------------------|
| `RUNNING`, epoch matches, owner gone      | Adopt → resume the coroutine at the Pod's stage (reclaim only) <!-- req: runner, kubernetes, reclaim, running: a new worker takes over the running Pods of a dead one --> |
| Cancelling, epoch matches, owner gone     | Delete the Pod, release the cancelled run <!-- req: runner, kubernetes, reclaim, cancelled: the Pod of a cancelled task whose worker is gone is deleted and the task released --> |
| Missing, epoch stale, or any other status | Delete the Pod <!-- req: runner, kubernetes, reclaim, stale: a Pod whose task has moved on or ended is deleted --> |
| Owner alive                               | Leave <!-- req: runner, kubernetes, reclaim, live owner: the Pods of a live worker are left alone --> |

An adopted module Pod is awaited where it is. <!-- req: runner, kubernetes, resume, module: an adopted module Pod is waited for, not started again --> An adopted shell Pod re-stages
`in.json` from the DB if `io-in` still waits, <!-- req: runner, kubernetes, resume, input: an adopted shell Pod that still waits for its input gets it --> reuses the open `task_runs` row
and resumes the log follower with `--since-time` set to the last stored line
(second precision, so that line may repeat — log delivery across a restart is
at-least-once), <!-- req: runner, kubernetes, resume, logs: the log of an adopted shell Pod goes on from the last stored line --> or reads `out.json` if it is already done. <!-- req: runner, kubernetes, resume, output: the result of an adopted shell Pod that is done is read --> Deadlines are
unchanged by adoption. <!-- req: runner, kubernetes, resume, deadlines: a takeover does not extend a deadline --> An outage longer than `WORKER_TIMEOUT` (10 min) still
falls back to claim expiry and a retry; Pod-side claim renewal is in
[future plans](../../future.md).

# Configuration

**Implementation**: `aaiclick/orchestration/kubernetes_config.py`

The runner itself is the worker's: `AAICLICK_RUNNER=kubernetes` on the worker
Deployment ([Worker runner](../topology.md#worker-runner)). Cluster settings follow it —
they describe the cluster the worker is in, are the same for every job, and are
bound by the worker's RBAC (the helm Role is namespaced), so they live only in
the worker's environment, mirroring `AAICLICK_REGISTRY` and matching Argo's
`workflowDefaults` / Airflow's `AIRFLOW__KUBERNETES__*`:

| Field               | Environment variable                        |
|---------------------|---------------------------------------------|
| `namespace`         | `AAICLICK_K8S_NAMESPACE` (else `"default"`) <!-- req: runner, kubernetes, settings, namespace: AAICLICK_K8S_NAMESPACE sets the namespace, else it is default --> |
| `service_account`   | `AAICLICK_K8S_SERVICE_ACCOUNT` <!-- req: runner, kubernetes, settings, service account: AAICLICK_K8S_SERVICE_ACCOUNT sets the Pods' service account --> |
| `image_pull_secret` | `AAICLICK_K8S_IMAGE_PULL_SECRET` <!-- req: runner, kubernetes, settings, pull secret: AAICLICK_K8S_IMAGE_PULL_SECRET sets the Pods' pull secret --> |

The concurrency limits (`AAICLICK_K8S_MAX_PENDING`, `…_MAX_PENDING_TOTAL`,
`…_MAX_PODS`, `…_PENDING_TIMEOUT`) sit beside them, see
[Capacity gate](#capacity-gate).

`AAICLICK_K8S_CACHE_PVC` names the claim mounted into task Pods:
[Cache Directories](orchestration.md#cache-directories).

`resources` is the one per-job setting: a nullable JSON column
on `RegisteredJob` (default) <!-- req: runner, resources, choice, stored: a registration keeps the resources it was given --> and `Job` <!-- req: runner, resources, choice, snapshot: a job keeps the resources it was started with --> (per-run snapshot: `run_job` kwarg →
registration default → `None`), exposed on the Python API, `RegisterJobRequest`
and `RunJobRequest`, and checked to be a mapping at submission. It rides on the
job's dispatch record, not the Pod config, and is runner-shaped: the Pod
container `resources` here, `docker run` flags on docker <!-- req: runner, resources, passed on: the job's resources reach the container -->
([Resources](../../user_guide/orchestration/runners.md#resources)). The column
keeps only what the job set; the default is merged when the Pod manifest or
`docker run` argv is built, so a new default reaches registered jobs.

Both are resolved on the **worker at dispatch** — the runner is picked from the
task and the worker, never from the job (a `NULL` `image_source` is a host
subprocess) — and handed to the Pod coroutines.
