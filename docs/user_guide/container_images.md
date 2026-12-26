Container Images
---

Every `vX.Y.Z` release publishes three container images to GHCR, built for
`linux/amd64` and `linux/arm64`. Each is tagged with the exact version and, for
non-pre-releases, `latest`.

| Image                               | Bundles              | Role                                             |
|-------------------------------------|----------------------|--------------------------------------------------|
| `ghcr.io/kolodkin/aaiclick`         | wheel only           | API server (default), task base, local/mp worker |
| `ghcr.io/kolodkin/aaiclick-docker`  | `+ docker` CLI, git  | Docker-dispatching worker                        |
| `ghcr.io/kolodkin/aaiclick-kubectl` | `+ docker + kubectl` | Kubernetes-dispatching worker                    |

Each image builds on the one above it in the table, sharing its layers. Only
dispatching workers need the CLIs; the API server and task leaves never shell out.
Running a dispatching worker: [Deployment — Workers](deployment.md#workers).

# API server

The base image serves the SPA + REST API by default: <!-- req: image, release, server: the released base image runs the API server and answers /health -->

```bash
docker run -p 5255:5255 ghcr.io/kolodkin/aaiclick:vX.Y.Z
# UI + API at http://localhost:5255  (health: /health, API: /api/v0)
```

Runs as non-root `aaiclick`, with a `HEALTHCHECK` on `/health`.

# Runner base

Base a job's task image on it so per-task builds skip reinstalling the framework:

```dockerfile
FROM ghcr.io/kolodkin/aaiclick:vX.Y.Z
COPY . /src
RUN pip install --no-cache-dir /src
```

A git build (`--build`) with no `Dockerfile` gets a similar layer by default — see
[Runners — Default Dockerfile](orchestration/runners.md#default-dockerfile).

# Bring your own image

Any image runs module tasks once it has aaiclick: the Pod or container runs
`python -m aaiclick.orchestration.execution.remote_result`, which needs only
the remote drivers, not chdb:

```dockerfile
FROM my-org/python-base:3.12
RUN pip install --no-cache-dir "aaiclick-client==X.Y.Z"
```

- Pin the worker's aaiclick version: the task reads and writes the shared
  orchestration tables, and nothing checks for version skew.
- The image needs Python ≥ 3.11 and must accept aaiclick's pins
  (`sqlalchemy<2.1`, `pydantic>=2.12`, `pyarrow>=23`).
- Shell and JVM tasks need no aaiclick in the image.
