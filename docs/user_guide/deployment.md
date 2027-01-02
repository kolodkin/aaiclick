Deployment
---

# Deployment Modes

Three ways to run aaiclick. Local is one process with embedded databases; the
other two start the full stack — ClickHouse, PostgreSQL,
the API server, an execution worker, the background worker and a `buildkitd`
for `--build` jobs — from the published images:

| Aspect           | Local (default)                   | Docker Compose                                                 | Kubernetes                                                                                                                     |
|------------------|-----------------------------------|----------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------|
| **Data backend** | none, or chdb (embedded)          | ClickHouse container                                           | ClickHouse (in-chart dev instance or managed)                                                                                  |
| **SQL backend**  | SQLite                            | PostgreSQL container                                           | PostgreSQL (in-chart dev instance or managed)                                                                                  |
| **Tasks run as** | in the server process             | containers on the host's Docker daemon                         | Pods — one worker drives many at once                                                                                          |
| **Start**        | `python -m aaiclick local start`  | `sh env.init.sh --postgres --clickhouse` + `docker compose up` | `helm install oci://…/aaiclick`                                                                                                |
| **Auth**         | off — anyone on the port is admin | enforced, seeded `admin` login                                 | enforced, seeded `admin` login <!-- req: deploy, modes, login: local mode has no login, and every distributed mode has one --> |

Compose and Kubernetes are the distributed modes:

- Every component reads `AAICLICK_CH_URL` and `AAICLICK_SQL_URL` for shared
  servers; the worker's `AAICLICK_RUNNER` (`docker` or `kubernetes`) decides
  where a task runs — see [Orchestration — Runner modes](orchestration/runners.md#runner-modes).
- For private buckets, give the ClickHouse server its S3 identity and a
  `users.xml` profile line — see [Object — Blob Storage](object/blob_storage.md#credentials).
- Credentials are random unless you set them: compose's `env.init.sh` fills
  `.env`, and the chart generates a Secret. `.env.template` spells them
  `change-me-...`, and the server refuses to start while any is still one. <!-- req: deploy, credentials, template: the server refuses to start with a credential from the template -->
- Each secret is set in one place — compose's `.env`, the chart's Secret —
  and a bundled database's URL is built from it.
- The seed admin login: [Access — Admin bootstrap](access.md#admin-bootstrap).

!!! warning "The signing secret is what forges tokens"
    Anyone holding `AAICLICK_JWT_SECRET` can mint an admin token for your
    deployment. Keep it out of version control — the compose `.env` kept out
    of git, or the chart's `auth.existingSecret` from an external secret
    manager.

## ClickHouse

ClickHouse is off unless `AAICLICK_CH_URL` is set. Jobs, tasks, workers and
logs need only the SQL database; Objects and the data viewer need
ClickHouse.

| `AAICLICK_CH_URL`                     | Backend                                  | Install                |
|---------------------------------------|------------------------------------------|------------------------|
| unset                                 | none                                     | `aaiclick`             |
| `chdb://`                             | embedded chdb in `{root}/chdb_data`      | `aaiclick[chdb]`       |
| `chdb:///some/path`                   | embedded chdb in that directory          | `aaiclick[chdb]`       |
| `clickhouse://user:pass@host:8123/db` | ClickHouse server                        | `aaiclick[clickhouse]` |

- With the variable unset, a job whose tasks use no Object runs. <!-- req: deploy, modes, no clickhouse -->
- The first use of an Object then raises `RuntimeError` naming the variable. <!-- req: deploy, modes, no clickhouse, object -->

!!! warning "Upgrading: drop `<db>_internal`"
    Earlier versions logged every Object operation, SQL included, to a second
    ClickHouse database. It is now unused and no job expiry cleans it. Drop it
    once you won't roll back: older versions need it.

    ```bash
    # ClickHouse server, for the database `default`
    clickhouse-client --query 'DROP DATABASE IF EXISTS default_internal'

    # chdb, with `local start` stopped
    python -c "from pathlib import Path; from chdb.session import Session; Session(str(Path('~/.aaiclick/chdb_data').expanduser())).query('DROP DATABASE IF EXISTS default_internal')"
    ```

## Local mode

One server process, no infrastructure. `local start` runs the REST + MCP server
with the background and execution workers built in, <!-- req: deploy, modes, local: the local server runs the workers too --> running setup if needed:

```bash
python -m aaiclick local start [--host HOST] [--port PORT] [--execution-workers N] [--reload]
# Stop with Ctrl+C / SIGTERM.
```

`--host` defaults to `127.0.0.1`.

`--execution-workers N` runs up to N tasks at once, each in its own process. <!-- req: deploy, modes, local, workers: local start --execution-workers N runs N tasks at the same time -->
The default, `1`, runs one task at a time inside the server process.
Stopping the server ends tasks still running.

!!! warning "`--host 0.0.0.0` opens the server with no auth"
    Local mode has no login: anyone who can reach the port is admin. Use a
    distributed mode for per-user logins — see [Access](access.md). The server
    answers only loopback `Host` headers until you list other names — see
    [DNS Rebinding](dns_rebinding.md).

**Configure** (environment of the one process):

| Variable                 | Default                               | Description                                                                |
|--------------------------|---------------------------------------|----------------------------------------------------------------------------|
| `AAICLICK_LOCAL_ROOT`    | `~/.aaiclick`                         | Base directory for all local-mode state <!-- req: deploy, modes, local, files: both local databases are kept under AAICLICK_LOCAL_ROOT --> |
| `AAICLICK_CH_URL`        | unset                                 | `chdb://` turns embedded ClickHouse on — [ClickHouse](#clickhouse)         |
| `AAICLICK_SQL_URL`       | `sqlite+aiosqlite:///{root}/local.db` | Orchestration database file                                                |
| `AAICLICK_ALLOWED_HOSTS` | loopback names                        | Extra `Host` values the server answers — [DNS Rebinding](dns_rebinding.md) |
| `AAICLICK_LOCAL_EXECUTION_WORKERS` | `1`                         | Tasks run at once; `--execution-workers` sets it                           |

## Docker Compose mode

Needs [Docker Compose](https://docs.docker.com/compose/) and `openssl`.
Fetch the reference stack from a release tag, generate `.env`, and start:

```bash
V=v1.4.2
for f in docker-compose.yaml .env.template env.init.sh; do
  curl -fsSLO https://raw.githubusercontent.com/kolodkin/aaiclick/$V/deploy/compose/$f
done
sh env.init.sh --postgres --clickhouse && docker compose up
```

`env.init.sh` writes `.env` from `.env.template` with every secret as a
random value, then prints the admin login once. <!-- req: deploy, compose, env file: env.init.sh writes random credentials to .env and prints the admin login -->
It never overwrites an existing `.env`. <!-- req: deploy, compose, env file, kept -->

```text
Wrote .env (keep it out of git)
Admin login: admin / <generated>
```

Each database either comes with the stack or is one you already run:

| Database   | `env.init.sh` flag | With the flag                                          | Without it                                                                                      |
|------------|--------------------|--------------------------------------------------------|-------------------------------------------------------------------------------------------------|
| PostgreSQL | `--postgres`       | `postgres` service, generated password, URLs written   | set `AAICLICK_SQL_URL` in `.env`; empty, it points at the bundled service, which is not running |
| ClickHouse | `--clickhouse`     | `clickhouse` service, generated password, URLs written | set `AAICLICK_CH_URL` in `.env`, or leave it empty for no ClickHouse                            |

- Without flags, `.env` bundles no database and names none. <!-- req: deploy, compose, bundled, off -->
- A flag turns on that database's compose profile in `COMPOSE_PROFILES` and
  writes its password and URLs. <!-- req: deploy, compose, bundled, flags -->
- A flag for a database whose URL `.env.template` already sets is refused. <!-- req: deploy, compose, bundled, flag and url -->

**Why:** a bundled database's URL is not a setting. The stack starts the
database, generates its password and writes the URL that points at it. A URL
supplied as well names a second database, and either one winning silently
leaves you running against the one you did not mean.

`.env` holds only overrides: each service's `environment:` block in
`docker-compose.yaml` lists the parameters that configure it, each as
`${NAME:-default}`. Secrets have no default, so `up` fails naming the missing
one. `AAICLICK_SQL_URL` defaults to the bundled `postgres` service. The
compose file holds no secret and can be committed.

- A variable exported in the shell that runs `docker compose` wins over
  `.env`: unset `AAICLICK_SQL_URL` and `AAICLICK_CH_URL` there first.
- A database on the Docker host is reached as `host.docker.internal`.

`up` starts the bundled databases, a server that answers and a registered worker. <!-- req: deploy, compose, stack: docker compose up starts a server that answers and a worker that is registered --> A one-shot `migrate`
service applies the schema before the server starts. The UI is at
<http://127.0.0.1:5255>; the worker image carries the Docker CLI and runs
`--image` / `--build` tasks as containers on the host's daemon. Drive jobs
from inside the server container: <!-- req: deploy, compose, jobs: a job started inside the server container runs to its end -->

```bash
docker compose exec server python -m aaiclick register-job my_pipeline.my_pipeline
docker compose exec server python -m aaiclick run-job my_pipeline --progress
```

**Configure** (overrides in `.env`, defaults in `docker-compose.yaml`):

| Key                                                            | Purpose                                                                                                                                          |
|----------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------|
| `.env`: `AAICLICK_IMAGE_TAG`                                   | Image tag for every aaiclick service, `latest` by default — pin a release                                                                        |
| `.env`: `AAICLICK_JWT_SECRET`                                  | Token signing secret                                                                                                                             |
| `.env`: `AAICLICK_ADMIN_PASSWORD`                              | Seed admin password                                                                                                                              |
| `.env`: `AAICLICK_PG_PASSWORD`                                 | Bundled PostgreSQL's password, written by `--postgres`                                                                                           |
| `.env`: `AAICLICK_CH_PASSWORD`                                 | Bundled ClickHouse's password, written by `--clickhouse`                                                                                         |
| `.env`: `COMPOSE_PROFILES`                                     | Bundled databases: `postgres`, `clickhouse`, both, or empty                                                                                      |
| `.env`: `AAICLICK_SQL_URL`                                     | PostgreSQL every service dials; bundled if empty                                                                                                 |
| `.env`: `AAICLICK_CH_URL`                                      | ClickHouse every service dials; empty for none                                                                                                   |
| `.env`: `AAICLICK_WORKER_SQL_URL` / `_CH_URL`                  | Worker and task-container URLs of a bundled database, through `host.docker.internal`                                                             |
| `worker.AAICLICK_LOCAL_BUILD`, `worker.AAICLICK_BUILDKIT_ADDR` | Preset: build on the rootless `buildkitd`, load into the host's Docker — [Image source](orchestration/runners.md#image-source-docker-kubernetes) |
| `worker.AAICLICK_GITHUB_APP_ID`, `_PEM_FILE`                   | Commented out: GitHub App key for private-repo builds — [Image source](orchestration/runners.md#image-source-docker-kubernetes)                  |
| `worker.AAICLICK_CACHE_DIR`                                    | Commented out: a volume for task cache directories — [Cache volume](#cache-volume)                                                               |
| `server.AAICLICK_SANDBOX`                                      | Git remote that enables the [sandbox](sandbox.md) page                                                                                           |

A `--build` job's image is built from its git source on the stack's
`buildkitd`, loaded into the host's Docker daemon, and run as a container from
there, with no registry: <!-- req: image, build, compose: the compose stack builds a job image from git and runs it without a registry -->

```bash
docker compose exec server python -m aaiclick register-job my_pipeline.my_pipeline \
  --build --git-remote https://github.com/me/my_pipeline.git
docker compose exec server python -m aaiclick run-job my_pipeline --progress
```

!!! warning "`--build` on an Ubuntu 23.10+ host needs unprivileged user namespaces"
    These hosts set `kernel.apparmor_restrict_unprivileged_userns` to `1` by
    default, so rootless `buildkitd` exits with "fork/exec /proc/self/exe:
    permission denied" and `--build` jobs fail with "BuildKit daemon … is not
    reachable"; other jobs are unaffected. Run
    `sudo sysctl -w kernel.apparmor_restrict_unprivileged_userns=0`, which
    lifts the restriction for the whole host.

Build steps run on `buildkitd`, never on the worker's Docker daemon, but can
still reach host-published ports (Postgres, ClickHouse).

**Private GitHub repos for `--build`**: put the GitHub App key beside the
compose file, uncomment the worker's key mount and its two
`AAICLICK_GITHUB_APP_*` lines (set the App ID), then recreate the worker:

```bash
mkdir -p secrets && cp /path/to/app.private-key.pem secrets/github-app.pem
chmod 600 secrets/github-app.pem && echo "secrets/" >> .gitignore
docker compose up -d worker
```

!!! warning "Place the key before `up`"
    With the mount uncommented and no file at `./secrets/github-app.pem`,
    Docker creates a directory there and builds fail with "is not a file".

## Kubernetes mode

Needs [Helm](https://helm.sh/docs/) and a `kubectl` context on the cluster.
Install the published chart, then reach the UI through a port-forward:

```bash
helm install aaiclick oci://ghcr.io/kolodkin/charts/aaiclick --version 1.4.2 \
  --set bundled.postgres.enabled=true \
  --set bundled.clickhouse.enabled=true
kubectl port-forward svc/aaiclick-server 5255:5255
```

The chart version matches the aaiclick release and pins its images. Without
`auth.existingSecret`, the chart generates the Secret `aaiclick-credentials`,
and `helm upgrade` keeps its values. The install notes print how to read the
admin password:

```bash
kubectl get secret aaiclick-credentials -o jsonpath='{.data.admin-password}' | base64 -d
```

**Production credentials**: create the Secret outside Helm (External Secrets
Operator, Sealed Secrets, Vault, `kubectl`) with keys `jwt-secret`,
`admin-password`, `sql-url`, and `ch-url` when ClickHouse is used (plus
`pg-password` / `ch-password` for a bundled database), and name it with
`--set auth.existingSecret=<name>`. The chart then renders no credentials.

!!! warning "`helm template` and Argo CD rotate generated credentials"
    They render without cluster access, so the chart can't find the stored
    Secret and generates new values on every render. Set
    `auth.existingSecret` for GitOps installs.

The chart ships a server Deployment, a worker Deployment on the
`aaiclick-kubectl` image with `AAICLICK_RUNNER=kubernetes`, the background
worker and `buildkitd`. Each database either comes with the chart or is one
you already run:

| Database   | `bundled.<db>.enabled=true`                        | Flag off, URL set              | Flag off, no URL |
|------------|----------------------------------------------------|--------------------------------|------------------|
| PostgreSQL | deployed in-cluster, password generated, URL built | `env.sqlUrl` names your server | render fails     |
| ClickHouse | deployed in-cluster, password generated, URL built | `env.chUrl` names your server  | no ClickHouse    |

- Both flags are off by default. A bundled database keeps no volume: use it
  for evaluation, and your own servers for anything real.
- A flag together with its URL fails the render.

The reason is the same as for [Compose](#docker-compose-mode): a bundled
database's URL just points at it.

One worker replica drives many Pods at once, <!-- req: runner, kubernetes, many pods: one worker runs many Pods at the same time --> bounded by what the cluster
schedules. Worker replicas are for availability, not throughput.

- It takes no more tasks of a job that has `AAICLICK_K8S_MAX_PENDING` (10) unscheduled Pods; other jobs go on. <!-- req: runner, kubernetes, limits, per job: a job with too many Pods waiting for a node gets no more, while other jobs go on -->
- It takes no more tasks at all with `AAICLICK_K8S_MAX_PENDING_TOTAL` (4× that) unscheduled Pods. <!-- req: runner, kubernetes, limits, total: claiming stops when too many Pods in all wait for a node -->
- `AAICLICK_K8S_MAX_PODS` optionally caps live Pods. <!-- req: runner, kubernetes, limits, live pods -->
- A Pod not started within `AAICLICK_K8S_PENDING_TIMEOUT` (900 s) fails with the scheduler's reason and retries as any failure. <!-- req: runner, kubernetes, not started: a Pod that does not start in time fails with the scheduler's reason -->
- Pods survive a worker restart; the next worker adopts them. <!-- req: runner, kubernetes, restart: Pods go on over a worker restart, and the next worker takes them -->

The worker's ServiceAccount needs the RBAC in `rbac.yaml`, or every `kubectl`
call returns 403 — see [Kubernetes dispatching worker](#kubernetes-dispatching-worker). Run jobs with
`kubectl exec` into the server Pod, the same commands as in compose.

**Private GitHub repos for `--build`**: store the GitHub App key as a Secret
with the key name `github-app.pem`, then name it and the App ID at install or
upgrade:

```bash
kubectl create secret generic aaiclick-github-app --from-file=github-app.pem=/path/to/app.private-key.pem
helm upgrade aaiclick oci://ghcr.io/kolodkin/charts/aaiclick --version 1.4.2 --reuse-values \
  --set githubApp.appId=123456 --set githubApp.secretName=aaiclick-github-app
```

**Registry login**: for an `env.registry` that needs one, create a
`docker-registry` Secret named `aaiclick-registry-auth` with the registry
address, a username and a token, then turn it on. The worker pushes `--build`
images with it, and every task Pod gets it as its image pull Secret:

```bash
kubectl create secret docker-registry aaiclick-registry-auth \
  --docker-server=ghcr.io --docker-username=my-user --docker-password="$TOKEN"
helm upgrade aaiclick oci://ghcr.io/kolodkin/charts/aaiclick --version 1.4.2 --reuse-values \
  --set registryAuth.enabled=true
```

Nodes that pull with a cloud identity (EKS with ECR, AKS with ACR) need no
Secret for the pull, but the push still needs one: BuildKit does not use
cloud identity.

**Configure** (`values.yaml`, or `--set` / `--set-file` at install):

| Key                                                                                             | Purpose                                                                        |
|-------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------|
| `env.sqlUrl`, `env.chUrl`                                                                       | Full URLs of databases you run; leave empty for a bundled one                  |
| `env.registry`                                                                                  | Registry the worker pushes `--build` images to; empty disables building        |
| `env.registryInsecure`                                                                          | Push to `env.registry` over plain HTTP (no TLS)                                |
| `githubApp.appId`, `githubApp.secretName`                                                       | GitHub App key for private-repo builds; both or neither                        |
| `registryAuth.enabled`, `registryAuth.secretName`                                              | Registry login Secret for push and pull; name default `aaiclick-registry-auth`  |
| `auth.existingSecret`                                                                           | Secret managed outside Helm holding every credential — use it in production    |
| `auth.jwtSecret`, `auth.adminPassword`                                                          | Evaluation overrides; empty values are generated                               |
| `bundled.postgres.enabled`, `bundled.clickhouse.enabled`                                        | Deploy that database in-cluster, without a volume; its password feeds the URL  |
| `images.*`, `imagePullSecrets`                                                                  | Image repositories and tags, pull secret for private registries                |
| `worker.replicas`, `server.replicas`                                                            | Availability, not throughput — one worker already drives many Pods             |
| `cache.enabled`, `cache.existingClaim`, `cache.size`, `cache.storageClass`, `cache.accessModes` | A volume for task cache directories — [Cache volume](#cache-volume)            |
| `rbac.create`, `serviceAccount.name`                                                            | The worker's Pod permissions                                                   |
| `buildkit.networkPolicy`, `buildkit.insecureRegistries`                                         | Block private ranges from build steps; allow plain-HTTP registries             |
| `AAICLICK_K8S_MAX_PENDING`, `_MAX_PENDING_TOTAL`, `_MAX_PODS`, `_PENDING_TIMEOUT`               | Pod limits above, as env on the worker Deployment                              |

**Upgrading from `k8s init`**: earlier releases copied the chart into your
project. Delete the `images.*.tag` lines from that `values.yaml`, then
upgrade onto the published chart with it; the credentials it holds win over
generation, so the databases keep their passwords:

```bash
helm upgrade aaiclick oci://ghcr.io/kolodkin/charts/aaiclick --version 1.4.2 -f aaiclick-chart/values.yaml
```

## Registry for `--build`

The chart deploys no registry: `env.registry` names one it does not run,
reached by the worker, buildkitd and every node. `env.registryInsecure`
pushes to one without TLS, and an in-cluster one needs an egress rule:

```yaml
env:
  registry: my-registry:5000
  registryInsecure: true  # plain HTTP only
buildkit:
  networkPolicy:
    extraEgress:  # an in-cluster registry sits in a blocked private range
      - to:
          - podSelector:
              matchLabels:
                app: my-registry
        ports:
          - port: 5000
```

Each node's container runtime pulls the task image by that name, so a
plain-HTTP registry needs its own setting there too: follow the cluster's own
registry guide, [k3d](https://k3d.io/stable/usage/registries/),
[kind](https://kind.sigs.k8s.io/docs/user/local-registry/) or
[k3s](https://docs.k3s.io/installation/private-registry).

# Cache volume

Task [cache directories](orchestration/runners.md#cache-directories) live
under one root per deployment. In local mode and for tasks without an image
that is `<AAICLICK_LOCAL_ROOT>/cache` on the worker's disk, with nothing to
set up. Task containers need a volume:

| Stack      | Enable                                                                            | Backing                                      |
|------------|-----------------------------------------------------------------------------------|----------------------------------------------|
| Compose    | Uncomment the worker's cache volume and its `AAICLICK_CACHE_DIR` line             | The host directory `/var/lib/aaiclick/cache` |
| Helm       | `--set cache.enabled=true`, or `cache.existingClaim=<name>` for your own claim    | A PersistentVolumeClaim                      |
| Own worker | `AAICLICK_CACHE_DIR`, plus `AAICLICK_K8S_CACHE_PVC` on Kubernetes                 | The same, set by hand                        |

With a volume, the [scopes](orchestration/runners.md#cache-directories) hold
across task containers, whatever their job or image. <!-- req: task, cache, volume, shared: with a volume, containers of any job and image share the global cache -->

**Docker**: set `AAICLICK_CACHE_DIR` on the worker to a directory the worker
and the Docker host see at the same path — a worker in a container mounts it
there, as the compose file does; a non-root worker needs it created for its
user first. When the two paths differ, also set `AAICLICK_DOCKER_CACHE_DIR`
to the path on the Docker host:

```bash
# worker container started with -v /data/aaiclick:/cache
AAICLICK_CACHE_DIR=/cache
AAICLICK_DOCKER_CACHE_DIR=/data/aaiclick
```

**Kubernetes**: `AAICLICK_K8S_CACHE_PVC` names a claim in the task Pods'
namespace, and the worker mounts the same claim at `AAICLICK_CACHE_DIR`. The
chart's claim asks for `ReadWriteMany` and 20Gi, and survives
`helm uninstall`. Task Pods on several nodes need `ReadWriteMany` storage
(NFS, CephFS, EFS); `ReadWriteOnce` works only while they share one node.

With a cache volume set, the worker refuses to start, naming the variable, when:

- `AAICLICK_CACHE_DIR` is unset; <!-- req: task, cache, volume, check, unset: a worker with a cache volume needs AAICLICK_CACHE_DIR -->
- that folder is missing <!-- req: task, cache, volume, check, missing: the cache folder must exist when the worker starts --> or not writable for the worker;
- the Docker host path is not absolute or holds `:` or `,`. <!-- req: task, cache, volume, check, docker path: a relative Docker cache path, or one with a colon or a comma, is refused -->

# Workers

`local start` runs both workers inside the server. Everywhere else they are
independent processes; tasks run in child processes for isolation:

```bash
python -m aaiclick execution-worker start [--max-tasks N]
python -m aaiclick execution-worker stop <execution_worker_id>
python -m aaiclick execution-worker list
python -m aaiclick background start
```

- An execution worker with an unknown `AAICLICK_RUNNER` does not start. <!-- req: worker, execution, start, bad runner -->
- The background worker runs no tasks and ignores `AAICLICK_RUNNER`. <!-- req: worker, background, start, any runner -->
- Both start on SQLite too, after `aaiclick setup`. <!-- req: worker, start, sqlite: both standalone workers start on a SQLite database -->
- `execution-worker stop` lets the worker end by itself, without taking new tasks. <!-- req: worker, execution, stop -->

**Why no refusal on SQLite:** it is built for several processes on
[one host](https://www.sqlite.org/wal.html), where readers never block and
writers take turns. Its limit is load, not safety: move to PostgreSQL for many
workers, or for workers on more than one host.

!!! warning "chdb allows one process"
    A second process that opens the same chdb directory fails on its lock, so
    with `chdb://` use only `local start` — see [Local mode](#local-mode).
    Its task processes are no second opener: they query through the server.

The compose stack and the chart start these for you. To run a dispatching
worker yourself, use its [image](container_images.md):

## Docker dispatching worker

`aaiclick-docker` carries the Docker **client** only. With
`AAICLICK_RUNNER=docker` it talks to a daemon over a mounted socket
(docker-out-of-docker); the containers it spawns are **siblings** on the host
daemon, not nested:

```bash
docker run \
  -e AAICLICK_RUNNER=docker \
  -v /var/run/docker.sock:/var/run/docker.sock \
  ghcr.io/kolodkin/aaiclick-docker:vX.Y.Z \
  python -m aaiclick execution-worker start
```

A container started by a worker on chdb runs without ClickHouse: <!-- req: runner, mode, no chdb: a container started by a worker on chdb gets no ClickHouse URL --> a task that uses an Object fails there, and one that uses none runs.

The image runs as non-root `aaiclick`: add the container to the socket's group
(or run with `--user root`).

!!! warning "Mounting the docker socket grants host-daemon control"
    A container with `/var/run/docker.sock` can start, stop, and inspect any
    container on the host and mount host paths. Treat it as host-root access.

## Kubernetes dispatching worker

Run `aaiclick-kubectl` as a pod with `AAICLICK_RUNNER=kubernetes`: container
tasks become Pods, tasks without an image run in-place. Pod namespace, service
account and imagePullSecret come from `AAICLICK_K8S_NAMESPACE`,
`AAICLICK_K8S_SERVICE_ACCOUNT`, `AAICLICK_K8S_IMAGE_PULL_SECRET`.

Inside a pod, `kubectl` uses **in-cluster config**: the API address from the
injected `KUBERNETES_SERVICE_HOST` / `_PORT`, the token from
`/var/run/secrets/kubernetes.io/serviceaccount/token`, the CA from the sibling
`ca.crt`. No kubeconfig mount is needed; the worker calls plain
`kubectl apply/delete/logs -n <namespace>`.

!!! warning "A ServiceAccount + RBAC is required, or every `kubectl` call returns 403"
    `kubectl` connects fine via in-cluster config, but the API rejects it until
    the pod's ServiceAccount is bound to a Role granting exactly what the vehicle
    does: `pods` (`create`, `get`, `list`, `watch`, `delete`), `pods/log`
    (`get`), `pods/exec` (`create`, `get` — a shell task's `in.json` /
    `out.json` move through `kubectl cp` / `exec`) and `secrets` (`create`,
    `delete` — its `command_env` rides in a per-attempt Secret) in the target
    namespace.

```yaml
apiVersion: v1
kind: ServiceAccount
metadata: { name: aaiclick-worker, namespace: default }
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: { name: aaiclick-task-runner, namespace: default }
rules:
  - apiGroups: [""]
    resources: [pods]
    verbs: [create, get, list, watch, delete]
  - apiGroups: [""]
    resources: [pods/log]
    verbs: [get]
  - apiGroups: [""]
    resources: [pods/exec]
    verbs: [create, get]
  - apiGroups: [""]
    resources: [secrets]
    verbs: [create, delete]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: { name: aaiclick-task-runner, namespace: default }
subjects: [{ kind: ServiceAccount, name: aaiclick-worker, namespace: default }]
roleRef: { kind: Role, name: aaiclick-task-runner, apiGroup: rbac.authorization.k8s.io }
```

The worker Deployment sets `serviceAccountName: aaiclick-worker` and runs
`ghcr.io/kolodkin/aaiclick-kubectl`. Task pods created in a *different* namespace,
or using a private image, need the Role widened to that namespace and
`AAICLICK_K8S_IMAGE_PULL_SECRET` set.

!!! warning "`build` sources need buildkitd and a registry"
    A host-pinned `build-image` task runs `docker buildx build --push` on the
    worker against `AAICLICK_BUILDKIT_ADDR` (the chart's `buildkitd`, enabled by
    default) — no Docker daemon. <!-- req: image, build, kubernetes: a kubernetes worker builds and pushes the image without a Docker daemon --> Set `env.registry` to a registry both
    buildkitd and the cluster reach: see
    [Registry for `--build`](#registry-for-build). With prebuilt images,
    submit with `image=` and no build runs.

Out of cluster (a remote cluster), mount a kubeconfig and set `KUBECONFIG`.
