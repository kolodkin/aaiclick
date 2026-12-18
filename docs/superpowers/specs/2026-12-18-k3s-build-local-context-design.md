`--build` on k3s with the Helm chart: dev registry and local-context builds
---

# Intent

On a single-node k3s with the official chart, a job builds its image in-cluster with no host Docker and no GitHub access during the run:

```bash
tar -C eurosat-scenes -c . | aaiclick register-job eurosat_scenes.eurosat_scenes_pipeline \
  --name eurosat_scenes --build --context - --dockerfile Dockerfile
aaiclick run-job eurosat_scenes --progress
```

`aaiclick` here is `kubectl exec -i deploy/aaiclick-server -- python -m aaiclick`.

# Goals and non-goals

| Kind      | Item                                                                                              |
|-----------|---------------------------------------------------------------------------------------------------|
| Goal      | One flag deploys a dev registry and wires it up; every related value is also settable on its own  |
| Goal      | A documented "proposed dev setup for local k3s": values, `registries.yaml`, both build sources    |
| Goal      | A second build source: a context tar uploaded at submit time                                      |
| Goal      | An unchanged context is a cache hit: no rebuild                                                   |
| Goal      | Helm e2e covers git build, context build and the cache hit                                        |
| Non-goal  | Registry image garbage collection (documented as a dev-registry limit)                            |
| Non-goal  | Local contexts for child tasks (shell/jvm stay git-only, `AAICLICK_CHILD_BUILD_REMOTES`)          |
| Non-goal  | A production registry: the docs say to use a real one                                             |
| Anti-goal | Context tars in ClickHouse or Postgres                                                            |

# Approaches

Where the context tar lives between submit and build:

| Approach         | Trade-off                                                                                     | Picked |
|------------------|-----------------------------------------------------------------------------------------------|--------|
| Cache volume     | Plain file IO, any registry; needs `cache.enabled`, a server mount, ReadWriteMany on multi-node | Yes    |
| Registry blob    | No volume; server needs registry reach and credentials, so anonymous registries only          | No     |
| Object storage   | Nothing in orchestration uses it: new config and a dependency                                 | No     |

# Part 1 — chart registry, docs, git build in CI

Ships first, as its own PR.

## Chart

`devDependencies.registry` deploys `registry:2` (Deployment + NodePort Service `aaiclick-registry`), ephemeral, off by default.

| Value                                  | Default      | Purpose                              |
|----------------------------------------|--------------|--------------------------------------|
| `devDependencies.registry.enabled`     | `false`      | Deploy the registry                  |
| `devDependencies.registry.image`       | `registry:2` | Registry image                       |
| `devDependencies.registry.nodePort`    | `30500`      | Port the node's containerd pulls on  |

Enabling it also fills in the related settings, each of which an explicit value overrides or extends:

| Setting                                | With the flag on                                           | Set it yourself                         |
|----------------------------------------|------------------------------------------------------------|-----------------------------------------|
| `env.registry`                         | Empty defaults to `aaiclick-registry:5000`                 | A non-empty value wins                  |
| `buildkit.insecureRegistries`          | The dev registry is appended                               | Your entries are kept                   |
| `buildkit.networkPolicy.extraEgress`   | A rule to the registry Pod is appended                     | Your rules are kept                     |

With the flag off the chart behaves as today, so the three values alone wire up a registry you deploy yourself.

## One image reference for both sides

The reference is `aaiclick-registry:5000/aaiclick-job:<tag>`:

- buildkitd and the worker are Pods and resolve the Service name through cluster DNS.
- The node's containerd does not; a `registries.yaml` mirror maps the same name to the NodePort.

`localhost:<nodePort>` does not work as the reference: inside the buildkitd Pod it is the Pod itself.

## Proposed dev setup for local k3s (docs)

`docs/user_guide/deployment.md` gains this recipe under the "`build` sources need buildkitd and a registry" warning.

```yaml
# values-k3s-dev.yaml
cache:
  enabled: true
  accessModes: [ReadWriteOnce]
devDependencies:
  enabled: true
  registry:
    enabled: true
```

The recipe also shows the long form: the same setup with `env.registry`, `buildkit.insecureRegistries` and `buildkit.networkPolicy.extraEgress` written out, for a registry the chart does not deploy.

```yaml
# /etc/rancher/k3s/registries.yaml — restart k3s after writing
mirrors:
  "aaiclick-registry:5000":
    endpoint:
      - "http://127.0.0.1:30500"
```

Then `register-job --build` from git, and `register-job --build --context` from a directory. Multi-node: the same NodePort and mirror on every node; fine for dev.

## CI

`_helm-e2e-reusable.yaml` writes the mirror before k3s starts, installs with the values above (a `helm template` check covers the explicit-override form), then registers and runs a git-source `--build` job and checks it ran as a Pod.

The compose e2e (`test_e2e/compose/`) gains the same git-source `--build` round trip against the stack's own `registry` and `buildkitd`, which no test exercises today; the job must run as a container from the built image.

# Part 2 — local-context builds

## CLI

`register-job` and `run-job` take `--context <dir | ->`:

- `<dir>`: the CLI tars the directory, honouring its `.dockerignore`.
- `-`: a tar on stdin, used as sent.
- Implies `--build`. Mutually exclusive with `--git-remote`, `--git-sha`, `--git-branch`, `--image`.
- `--dockerfile` is a path inside the context, default `Dockerfile`. A context without the implicit `Dockerfile` gets the default aaiclick layer for its root manifest, exactly as a git checkout does; a named `--dockerfile` that is absent is an error.

## Model

A new image source next to `ImageBuild`, in the same discriminated union:

```python
class ImageContext(BaseModel):
    type: Literal["context"] = "context"
    context_sha256: str          # 64-char lowercase hex of the tar bytes
    dockerfile: str | None = None
```

- Tag: `[<registry>/]aaiclick-job:ctx-<sha256>[-<dockerfile>]`, the dockerfile suffix cut to 59 characters so the tag stays within Docker's 128.
- Dedup key: sha256 over `("context", context_sha256, dockerfile)`.
- Build task name: `build-image:context:<sha256[:8]>`.
- No `GIT_*` build-args.

Whether `ImageContext` is a new class or fields on `ImageBuild` is the builder's call; a separate class keeps `git_sha` required for git builds.

## Storage

- Path: `<AAICLICK_BUILD_CONTEXT_DIR>/<sha256>.tar`, written to a temp name and renamed. An existing file is not rewritten, but its mtime is refreshed, so cleanup counts age from the last upload.
- The directory is its own setting, shared by the server (writes), the worker (reads) and the background worker (cleanup). Task containers never see it.
- Helm: with `cache.enabled`, the chart mounts the cache volume into all three and sets the variable to `<cache.mountPath>/build-contexts`.
- Compose: a named volume `build_contexts` mounted into `server`, `worker` and `background`, with the variable preset, so `--context` works out of the box. The image creates the directory owned by uid 1000: a fresh named volume copies that ownership, and the server (the writer) does not run as root.
- Size cap: `AAICLICK_BUILD_CONTEXT_MAX_BYTES`, default 512 MiB, enforced while streaming.
- Variable unset: `--context` fails at submit with a message naming `AAICLICK_BUILD_CONTEXT_DIR` (and `cache.enabled` for the chart).
- REST: an upload endpoint behind the same auth scope as register-job returns the hash; register and run requests then carry the `ImageContext`.
- Cleanup: the background worker deletes tars older than an hour that no registered job and no unfinished job references.

## Build

The build-image task, for an `ImageContext`:

1. Registry (or local daemon) already has the tag: done.
2. Otherwise extract the tar into a temp directory (`tarfile` with the `data` filter, which rejects absolute paths, `..` and links leaving the directory) and continue as a git build does after its clone: resolve or scaffold the Dockerfile, then `docker buildx build --push`.
3. Missing tar: fail with a message saying to resubmit the context.

Same buildkitd, same NetworkPolicy, same secrets and add-host flags as a git build. Extracting rather than piping the tar to buildx is what lets the scaffold apply; the only step that differs from git is clone versus extract.

## Trust

Whoever may register a job already chooses what runs in its image. The upload sits behind register-job's auth. `context_sha256` is validated as hex, so it cannot escape the directory.

## CI

The helm e2e adds:

- `tar | register-job --build --context -` with a two-line Dockerfile, run as a Pod.
- A second submit of the same tar: the job's build task finishes without building (asserted on its log).

## Docker Compose

The stack already ships `registry` and `buildkitd`, so git `--build` works there today. Local contexts need only the shared volume above:

```bash
tar -C eurosat-scenes -c . | docker compose exec -T server python -m aaiclick register-job \
  eurosat_scenes.eurosat_scenes_pipeline --name eurosat_scenes --build --context -
```

The deployment guide's Compose section gains this command, and `_compose-e2e-reusable.yaml` the same context round trip and cache-hit check as the helm e2e.

# Left to the builder

- Which existing tar/ignore helper to use for `.dockerignore` (stdlib `tarfile` plus a pattern filter, or an installed dependency).
- The exact REST route and view-model names.
- Whether an Alembic migration is needed (image sources are JSON; use `generate-migration` if a column changes).

# Open

- The cache probe (`docker buildx imagetools inspect`, run in the worker) may speak HTTPS to a plain-HTTP registry and always miss. Part 1's plan verifies it; the cache-hit goal depends on the answer.

- Rootless buildkitd needs nested user namespaces: fine on GitHub runners, unchecked elsewhere.
