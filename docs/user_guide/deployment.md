Deployment
---

# Deployment Modes

Three ways to run aaiclick. Local is one process with embedded databases; the
other two start the full stack — ClickHouse, PostgreSQL,
the API server, an execution worker, the background worker and a `buildkitd`
for `--build` jobs — from the published images:

<!-- req: deployment-modes -->
| Aspect             | Local (default)                 | Docker Compose                                    | Kubernetes                                         |
|--------------------|---------------------------------|---------------------------------------------------|----------------------------------------------------|
| **Data backend**   | chdb (embedded ClickHouse)      | ClickHouse container                              | ClickHouse (in-chart dev instance or managed)      |
| **SQL backend**    | SQLite                          | PostgreSQL container                              | PostgreSQL (in-chart dev instance or managed)      |
| **Tasks run as**   | in the server process           | containers on the host's Docker daemon            | Pods — one worker drives many at once              |
| **Start**          | `python -m aaiclick local start`| `sh env.init.sh` + `docker compose up`            | `helm install oci://…/aaiclick`                    |
| **Auth**           | off — anyone on the port is admin | enforced, seeded `admin` login                    | enforced, seeded `admin` login                     |

Compose and Kubernetes are the distributed modes:

- Every component reads `AAICLICK_CH_URL` and `AAICLICK_SQL_URL` for shared
  servers; the worker's `AAICLICK_RUNNER` (`docker` or `kubernetes`) decides
  where a task runs — see [Orchestration — Runner modes](orchestration/runners.md#runner-modes).
<!-- req: internal-database -->
- Internal tables (task logs, oplog, migrations) live in `<db>_internal`
  beside the `AAICLICK_CH_URL` database. The user running
  `aaiclick migrate upgrade` needs `CREATE DATABASE`; every component's user
  needs read/write on `<db>_internal.*`.
- For private buckets, give the ClickHouse server its S3 identity and a
  `users.xml` profile line — see [Object — Blob Storage](object/blob_storage.md#credentials).
<!-- req: generated-credentials -->
- Credentials are random unless you set them: compose's `env.init.sh` fills
  `.env`, and the chart generates a Secret. `.env.template` spells them
  `change-me-...`, and the server refuses to start while any is still one.
- Each secret is set in one place — compose's `.env`, the chart's Secret —
  and the connection URLs are built from it.
- The seed admin login: [Access — Admin bootstrap](access.md#admin-bootstrap).

!!! warning "The signing secret is what forges tokens"
    Anyone holding `AAICLICK_JWT_SECRET` can mint an admin token for your
    deployment. Keep it out of version control — the compose `.env` kept out
    of git, or the chart's `auth.existingSecret` from an external secret
    manager.

## Local mode

<!-- req: local-start -->
Single process, no infrastructure. `local start` runs the REST + MCP server
with the background and execution workers built in, running setup if needed:

```bash
python -m aaiclick local start [--host HOST] [--port PORT] [--reload]
# Stop with Ctrl+C / SIGTERM.
```

`--host` defaults to `127.0.0.1`.

!!! warning "`--host 0.0.0.0` opens the server with no auth"
    Local mode has no login: anyone who can reach the port is admin. Use a
    distributed mode for per-user logins — see [Access](access.md). The server
    answers only loopback `Host` headers until you list other names — see
    [DNS Rebinding](dns_rebinding.md).

**Configure** (environment of the one process):

<!-- req: local-config -->
| Variable                 | Default                               | Description                                                                |
|--------------------------|---------------------------------------|----------------------------------------------------------------------------|
| `AAICLICK_LOCAL_ROOT`    | `~/.aaiclick`                         | Base directory for all local-mode state                                    |
| `AAICLICK_CH_URL`        | `chdb://{root}/chdb_data`             | Embedded ClickHouse data directory                                         |
| `AAICLICK_SQL_URL`       | `sqlite+aiosqlite:///{root}/local.db` | Orchestration database file                                                |
| `AAICLICK_ALLOWED_HOSTS` | loopback names                        | Extra `Host` values the server answers — [DNS Rebinding](dns_rebinding.md) |

## Docker Compose mode

Needs [Docker Compose](https://docs.docker.com/compose/) and `openssl`.
Fetch the reference stack from a release tag, generate `.env`, and start:

```bash
V=v1.4.2
for f in docker-compose.yaml .env.template env.init.sh; do
  curl -fsSLO https://raw.githubusercontent.com/kolodkin/aaiclick/$V/deploy/compose/$f
done
sh env.init.sh && docker compose up
```

<!-- req: env-init -->
`env.init.sh` writes `.env` from `.env.template` with every credential as a
random value, then prints the admin login once. It never overwrites an
existing `.env`. The compose file only references `.env`, so it can be
committed; `up` without `.env` fails naming the missing variable. Set
`AAICLICK_IMAGE_TAG` in `.env` to the release you fetched (`latest` by
default).

```text
Wrote .env (keep it out of git)
Admin login: admin / <generated>
```

<!-- req: compose-stack -->
`up` brings up the whole stack — there are no profiles. A one-shot `migrate`
service applies the schema before the server starts. The UI is at
<http://127.0.0.1:5255>; the worker image carries the Docker CLI and runs
`--image` / `--build` tasks as containers on the host's daemon. Drive jobs
from inside the server container:

```bash
docker compose exec server python -m aaiclick register-job my_pipeline.my_pipeline
docker compose exec server python -m aaiclick run-job my_pipeline --progress
```

**Configure** (secrets in `.env`, the rest in `docker-compose.yaml`):

| Key                                                         | Purpose                                                                                                                           |
|-------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------|
| `.env`: `AAICLICK_IMAGE_TAG`                                | Image tag for every aaiclick service — pin a release                                                                              |
| `.env`: `AAICLICK_JWT_SECRET`                               | Token signing secret                                                                                                              |
| `.env`: `AAICLICK_ADMIN_PASSWORD`                           | Seed admin password                                                                                                               |
| `.env`: `AAICLICK_PG_PASSWORD`                              | PostgreSQL password, read by the service and every URL — use URL-safe characters (letters, digits, `-`, `_`)                      |
| `.env`: `AAICLICK_CH_PASSWORD`                              | ClickHouse password, same rule                                                                                                    |
| `worker.AAICLICK_REGISTRY`, `worker.AAICLICK_BUILDKIT_ADDR` | Preset to the stack's registry and rootless `buildkitd` — [Image source](orchestration/runners.md#image-source-docker-kubernetes) |
| `worker.AAICLICK_GITHUB_APP_ID`, `_PEM_FILE`                | Commented out: GitHub App key for private-repo builds — [Image source](orchestration/runners.md#image-source-docker-kubernetes)   |
| `worker.AAICLICK_CACHE_DIR`                                 | Commented out: a volume for task cache directories — [Cache volume](#cache-volume)                                                |
| `server.AAICLICK_SANDBOX`                                   | Git remote that enables the [sandbox](sandbox.md) page                                                                            |

<!-- req: compose-git-build -->
A `--build` job's image is built from its git source on the stack's
`buildkitd`, pushed to the stack's `registry`, and run as a container from
there:

```bash
docker compose exec server python -m aaiclick register-job my_pipeline.my_pipeline \
  --build --git-remote https://github.com/me/my_pipeline.git
docker compose exec server python -m aaiclick run-job my_pipeline --progress
```

The image is `localhost:5000/...`, not `registry:5000/...`: the worker starts
the task through the host's Docker daemon, which pulls on the host's network,
where Compose service names do not resolve. `buildkitd` and the worker share
the `registry` container's network, so `localhost:5000` is the registry for
all three, over plain HTTP, without any host setup.

!!! warning "On Ubuntu 23.10 and later, allow unprivileged user namespaces"
    Rootless `buildkitd` exits with "fork/exec /proc/self/exe: permission
    denied" while `kernel.apparmor_restrict_unprivileged_userns` is `1`, and
    builds fail with "BuildKit daemon … is not reachable". Run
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

**Registry login**: for an `AAICLICK_REGISTRY` that needs one (GHCR, a cloud
or on-prem registry), the worker reads a Docker `config.json`. Its `docker
buildx build --push` sends the login to `buildkitd`, and its `docker create`
sends it to the host's daemon for the pull. Write the file with a token,
uncomment the worker's `docker-config.json` mount and its `DOCKER_CONFIG` and
`BUILDX_CONFIG` lines, then recreate the worker:

```bash
DOCKER_CONFIG=secrets docker login ghcr.io -u my-user   # paste a token with package write
mv secrets/config.json secrets/docker-config.json
docker compose up -d worker
```

!!! warning "The file must hold the login itself"
    A `config.json` with `credsStore` or `credHelpers` (Docker Desktop's
    default) points at a helper the worker does not have. Write it with
    `DOCKER_CONFIG=secrets` as above, not your own `~/.docker/config.json`.

## Kubernetes mode

Needs [Helm](https://helm.sh/docs/) and a `kubectl` context on the cluster.
Install the published chart, then reach the UI through a port-forward:

```bash
helm install aaiclick oci://ghcr.io/kolodkin/charts/aaiclick --version 1.4.2 \
  --set devDependencies.enabled=true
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
`admin-password`, `sql-url` and `ch-url` (plus `pg-password` and
`ch-password` with `devDependencies`), and name it with
`--set auth.existingSecret=<name>`. The chart then renders no credentials.

!!! warning "`helm template` and Argo CD rotate generated credentials"
    They render without cluster access, so the chart can't find the stored
    Secret and generates new values on every render. Set
    `auth.existingSecret` for GitOps installs.

The chart ships a server Deployment, a worker Deployment on the
`aaiclick-kubectl` image with `AAICLICK_RUNNER=kubernetes`, the background
worker, `buildkitd`, and dev PostgreSQL + ClickHouse under `devDependencies`,
off by default and switched on above for evaluation. They keep no volumes: for anything real,
leave them off and point `env.sqlUrl` / `env.chUrl` at managed databases.

<!-- req: worker-drives-many-pods -->
One worker replica drives many Pods at once, bounded by what the cluster
schedules: it stops claiming while a job has `AAICLICK_K8S_MAX_PENDING` (10)
unscheduled Pods, or `AAICLICK_K8S_MAX_PENDING_TOTAL` (4× that) in all, and
`AAICLICK_K8S_MAX_PODS` optionally caps live Pods. A Pod not started within
`AAICLICK_K8S_PENDING_TIMEOUT` (900 s) fails with the scheduler's reason and
retries as any failure. Pods survive a worker restart; the next worker adopts
them. Worker replicas are for availability, not throughput.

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
| `env.sqlUrl`, `env.chUrl`                                                                       | Full URLs for managed databases; empty builds them from `devDependencies`      |
| `env.registry`                                                                                  | Registry the worker pushes `--build` images to; empty disables building        |
| `githubApp.appId`, `githubApp.secretName`                                                       | GitHub App key for private-repo builds; both or neither                        |
| `registryAuth.enabled`, `registryAuth.secretName`                                              | Registry login Secret for push and pull; name default `aaiclick-registry-auth`  |
| `auth.existingSecret`                                                                           | Secret managed outside Helm holding every credential — use it in production    |
| `auth.jwtSecret`, `auth.adminPassword`                                                          | Evaluation overrides; empty values are generated                               |
| `devDependencies.enabled` + `.postgres` / `.clickhouse`                                         | In-chart dev databases without volumes; generated passwords also feed the URLs |
| `devDependencies.registry.enabled`, `.image`, `.nodePort`                                       | In-chart dev registry for `--build`; fills `env.registry` when empty           |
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

## Proposed dev setup for local k3s

`devDependencies.registry.enabled` deploys an ephemeral `registry:2` and wires
`--build` to it: `env.registry` points at it when empty, and it joins
buildkitd's plain-HTTP registries and egress rules.

```yaml
# values-k3s-dev.yaml
devDependencies:
  enabled: true
  registry:
    enabled: true
```

The node's containerd pulls through a mirror. Write it, then restart k3s; the
endpoint port is `devDependencies.registry.nodePort`:

```yaml
# /etc/rancher/k3s/registries.yaml
mirrors:
  "aaiclick-registry:5000":
    endpoint:
      - "http://127.0.0.1:30500"
```

!!! warning "Without the mirror, task Pods stay in `ImagePullBackOff`"
    The image reference is the Service name, which buildkitd and the worker
    resolve through cluster DNS. The node's containerd cannot.

!!! warning "The dev registry takes pushes from anyone who reaches the node"
    It has no authentication and listens on the NodePort of every node
    address; Pods in the cluster, task Pods included, reach it too. An image pushed under a job's tag is what that job then
    runs. Keep it to a machine only you reach, and use a real registry in
    production.

Two ways to get a job's image, both run through `kubectl exec` into the server Pod:

```bash
# From git, built in-cluster: no Docker on the host.
kubectl exec deploy/aaiclick-server -- python -m aaiclick register-job myapp.pipeline \
  --name myjob --build --git-remote https://github.com/me/myapp.git

# Built on the host and pushed: for code you have not committed.
docker build -t localhost:30500/myjob:v2 . && docker push localhost:30500/myjob:v2
kubectl exec deploy/aaiclick-server -- python -m aaiclick register-job myapp.pipeline \
  --name myjob --image aaiclick-registry:5000/myjob:v2 --replace
```

The push replaces `docker save | k3s ctr images import`. Give each build a
new tag: a node that already holds a tag does not pull it again.

**Why:** uncommitted code reaches the cluster as an image built on the host,
not as a build context uploaded to the server. An upload needs a new image
source, a volume shared by server and worker, a size cap, cleanup and an
upload endpoint, all to avoid two `docker` commands on a machine that already
has the code.

For a registry the chart does not deploy, set the same wiring by hand:

```yaml
env:
  registry: my-registry:5000
buildkit:
  insecureRegistries: ["my-registry:5000"]  # plain HTTP only
  networkPolicy:
    extraEgress:  # an in-cluster registry sits in a blocked private range
      - to:
          - podSelector:
              matchLabels:
                app: my-registry
        ports:
          - port: 5000
```

On several nodes, write the same mirror on each.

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

<!-- req: cache-shared-across-containers -->
With a volume, the [scopes](orchestration/runners.md#cache-directories) hold
across task containers, whatever their job or image.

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

<!-- req: cache-config-validation -->
With a cache volume set, the worker refuses to start, naming the variable,
when `AAICLICK_CACHE_DIR` is unset, missing or not writable for it, or when
the Docker host path is not absolute or holds `:` or `,`.

# Workers

<!-- req: worker-commands -->
In distributed mode (ClickHouse + PostgreSQL) workers are independent
processes; tasks run in child processes for isolation:

```bash
python -m aaiclick execution-worker start [--max-tasks N]
python -m aaiclick execution-worker stop <execution_worker_id>
python -m aaiclick execution-worker list
python -m aaiclick background start
```

!!! warning "`execution-worker start` / `background start` require distributed backends"
    In local mode, `local start` runs both workers inside the server — see
    [Local mode](#local-mode).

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

<!-- req: dispatching-worker-refuses-chdb -->
A dispatching worker needs a ClickHouse server; with chdb it refuses to start.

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
    <!-- req: k8s-build-on-buildkitd -->
    A host-pinned `build-image` task runs `docker buildx build --push` on the
    worker against `AAICLICK_BUILDKIT_ADDR` (the chart's `buildkitd`, enabled by
    default) — no Docker daemon. Set `env.registry` to a registry both
    buildkitd and the cluster reach, or enable the chart's own: see
    [Proposed dev setup for local k3s](#proposed-dev-setup-for-local-k3s). With prebuilt images, submit with `image=`
    and no build runs.

Out of cluster (a remote cluster), mount a kubeconfig and set `KUBECONFIG`.
