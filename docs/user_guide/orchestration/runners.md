Runners
---

# Runners

Two independent dials control how a task runs:

- **Runner mode** (per *job*) — where the execution environment lives.
- **Entry type** (per *task*) — what runs inside it: `"module"` (import and
  run a Python entrypoint, the default) or `"shell"` (run a literal argv).

## Runner modes

| Mode                     | Where the task runs                      | Worker host requirements                               |
|--------------------------|------------------------------------------|--------------------------------------------------------|
| **subprocess** (default) | Child process on the worker host         | none                                                   |
| **docker**               | Container via the worker's Docker daemon | Docker daemon + CLI (`AAICLICK_DOCKER_BIN`)            |
| **kubernetes**           | Pod in a cluster                         | `kubectl` (+ Docker & `AAICLICK_REGISTRY` for `build`) |

`docker` and `kubernetes` require PostgreSQL: a container or Pod reaches shared
servers over the network, but a local SQLite file cannot be shared into it.
Neither can embedded chdb — see [Deployment](../deployment.md#clickhouse). <!-- req: runner, mode, distributed only: a job with an image is refused on the local backends --> A task with no image runs in either
mode: in a child process of a distributed worker, inside the server in local
mode.

## Image source (docker / kubernetes)

The image is a **per-task** requirement. Each container task carries an
`image_source` from one of two kinds; a task with none runs as a host
subprocess even inside a docker/kubernetes job:

| Source     | How                                                  | When built                               |
|------------|------------------------------------------------------|------------------------------------------|
| `build`    | Your git repo, built into an image at a specific SHA | by a `build-image` task in the job graph |
| `prebuilt` | `image="python:3.12"` run verbatim                   | never                                    |

- Pass `image=` (`run_job` / `run-job --image`, or `register-job --image` for a default) to select a prebuilt image. <!-- req: image, source, prebuilt: image= selects a prebuilt image -->
- `image` and the git build fields (`build` / `git_remote` / `git_sha` / `git_branch` / `dockerfile`) cannot be used together. <!-- req: image, source, one kind: an image and git build options together are refused -->
- `run_job` puts the resolved image on the job's entry task. <!-- req: image, source, entry task -->
- Dynamic child tasks inherit their parent's image unless they declare their own. <!-- req: image, source, child, inherited -->
- A task declares its own with `create_task(image=...)` or `create_task(git_remote=..., git_sha=...)`. <!-- req: image, source, child, own: create_task takes an image or git build options -->
- A shell or jvm task may only return children built from its own repo or a prefix in the worker's `AAICLICK_CHILD_BUILD_REMOTES`. <!-- req: image, source, child, allowed repos: a shell or jvm task may only return children built from its own repo or an allowed prefix -->

| Flag           | Default                          | Auto-sets |
|----------------|----------------------------------|-----------|
| `--image`      | none                             | —         |
| `--build`      | off                              | —         |
| `--git-remote` | registered, else local `origin`  | `--build` <!-- req: image, source, defaults, remote: without --git-remote the registered remote is used, else the local origin --> |
| `--git-sha`    | remote branch head               | `--build` <!-- req: image, source, defaults, commit: without --git-sha the head of the remote branch is built --> |
| `--git-branch` | remote default branch            | `--build` <!-- req: image, source, defaults, branch: without --git-branch the remote's default branch is built --> |

Defaults resolve at submission, so the stored task always names a concrete
commit. <!-- req: image, source, defaults, at submission: the stored task names a concrete commit --> Any `--git-*` option turns the build on. <!-- req: image, source, defaults, build on -->
The working tree is read only when no remote is given or registered. <!-- req: image, source, defaults, working tree -->
A task with an image fails, naming `AAICLICK_RUNNER`, where no container
runner is set: a worker without `AAICLICK_RUNNER`, local mode, or `job_test`. <!-- req: runner, mode, not set: a task with an image fails and names AAICLICK_RUNNER where no container runner is set -->

Each distinct image gets one `build-image` task that every task on that image
depends on; <!-- req: image, build, task: each image of a job gets one build task that its tasks wait for --> it is an ordinary task in the job graph (retries, logs, UI).
A prebuilt image gets none. <!-- req: image, build, task, prebuilt: a job with a prebuilt image has no build task --> The
worker running it picks one of two mutually exclusive build modes:

| Env var                    | Mode     | What the build task does                                                              |
|----------------------------|----------|---------------------------------------------------------------------------------------|
| `AAICLICK_REGISTRY=<host>` | registry | Skips if the registry has the image, else builds and pushes; every worker pulls it <!-- req: image, build, mode, registry: with AAICLICK_REGISTRY the image is built once and pushed to that registry --> |
| `AAICLICK_LOCAL_BUILD=1`   | local    | Builds and loads into the worker's own Docker daemon, no push — single-host only <!-- req: image, build, mode, local: with AAICLICK_LOCAL_BUILD the image is loaded into the worker's own Docker daemon --> |

Either way the build runs on the buildkitd at `AAICLICK_BUILDKIT_ADDR`, <!-- req: image, build, buildkitd, address: a build needs AAICLICK_BUILDKIT_ADDR --> not on
the worker's daemon, so Dockerfile steps never see the worker's credentials.

`AAICLICK_REGISTRY_INSECURE=1` pushes to a registry without TLS over plain
HTTP, with no buildkitd config; <!-- req: image, build, registry, insecure: AAICLICK_REGISTRY_INSECURE=1 pushes over plain HTTP --> `localhost` needs no flag. Each host or node
that pulls needs its own plain-HTTP setting for that registry.

Setting both, or neither, fails the build task with an error naming the two
variables. <!-- req: image, build, mode, one only: a build with both build modes set, or with none, fails -->
Kubernetes `build` sources need registry mode: the cluster cannot
pull from a worker's daemon. <!-- req: image, build, mode, kubernetes: a kubernetes worker refuses the local build mode -->

**Private GitHub repos.** Give the worker a
[GitHub App](https://docs.github.com/en/apps/creating-github-apps) key and its
clone authenticates on its own:

| Env var                        | Value                                            |
|--------------------------------|--------------------------------------------------|
| `AAICLICK_GITHUB_APP_ID`       | The App's ID                                     |
| `AAICLICK_GITHUB_APP_PEM_FILE` | Path to the App's private key, mounted read-only |

- The App needs the **Contents: read** repository permission and must be
  installed on each repo to build.
- Any `github.com` remote works: `https://github.com/org/repo`,
  `git@github.com:org/repo.git`, `ssh://git@github.com/org/repo`. <!-- req: image, private repo, remote, github: every form of a github.com remote gets a token -->
- An SSH remote is fetched over HTTPS. <!-- req: image, private repo, remote, ssh -->
- Remotes on other hosts get no token. <!-- req: image, private repo, remote, other host -->
- Each build mints its own one-hour token, limited to that repo, read-only. <!-- req: image, private repo, token, scope: the token reads only the repo that is built -->
- When GitHub will not issue a token (App not installed on the repo, missing
  permission, outage), the clone goes ahead without credentials and the build
  task's log says why: a public repo still builds, a private one fails in git. <!-- req: image, private repo, token, refused: when GitHub gives no token, the clone goes on without credentials and the log says why -->
- A remote that carries its own password (`https://user:token@github.com/...`)
  is left alone. <!-- req: image, private repo, remote, own password: a remote with its own password gets no token -->
- Setting only one of the two fails every build that has to clone, naming
  the other. <!-- req: image, private repo, settings, both: with only one of the two App settings, a build fails and names the other -->

Setup per deployment: [Docker Compose](../deployment.md#docker-compose-mode),
[Kubernetes](../deployment.md#kubernetes-mode).

!!! warning "Submit private-repo jobs from the CLI"
    The App key authenticates the worker's clone only. Resolving a branch to
    a commit happens where the job is submitted, with that process's own git
    access: the CLI on a machine that can reach the repo works as usual. The
    API server and the scheduler have no such access, so there pass
    `--git-sha`.

!!! warning "Tasks that run on the worker can read the key"
    A task with no image runs as a subprocess of the worker and can read the
    key file, then mint tokens with everything the App is allowed. Install
    the App only on the repos to build, grant it nothing beyond
    **Contents: read**, and keep such jobs off a worker that holds the key.

For the released `aaiclick` container images, see
[Container Images](../container_images.md).

## Default Dockerfile

A git build (`--build`) whose repo has no `Dockerfile` gets a thin layer on the
[runner base image](../container_images.md#runner-base), pinned to the worker's
aaiclick version:

- It copies the repo to `/src` and sets `WORKDIR /src` without installing it, <!-- req: image, dockerfile, default: a repo without a Dockerfile is copied into the runner base image -->
  so entrypoints resolve from the copied tree: `jobs/my_job.py` is `jobs.my_job.entry`, and
  every directory on the path must be an importable package name (`abc-123` or
  `2026-10-09` cannot be imported).
- `AAICLICK_BASE_IMAGE` on the worker picks another base: an rc tag, or a
  locally built image when the worker runs from a git checkout (a developer's
  machine, or CI running the e2e from source). Such a version,
  `0.0.1.dev50+g...`, has no published image; the tag rule drops the `+...`
  segment so the reference stays valid. <!-- req: image, dockerfile, base, tag: the base image tag is the worker's version without its local part -->
- To customize, check in a `Dockerfile` (`python -m aaiclick docker init`
  scaffolds one). An explicit `dockerfile=` path that is missing still fails. <!-- req: image, dockerfile, explicit, missing: a named Dockerfile that is missing fails the build -->

The default honours a dependency manifest at the repo root:

| Found at repo root                                   | Template | Install step                                                        |
|------------------------------------------------------|----------|---------------------------------------------------------------------|
| none of the below                                    | python   | none — the thin layer alone <!-- req: image, dockerfile, manifest, none: a repo without a manifest gets no install step --> |
| `uv.lock` with `pyproject.toml`                      | python   | `uv export --frozen --no-dev` → `uv pip install` <!-- req: image, dockerfile, manifest, uv lock: a uv.lock is installed as locked --> |
| `requirements.txt` (otherwise)                       | python   | `uv pip install -r requirements.txt` <!-- req: image, dockerfile, manifest, requirements: a requirements.txt is installed --> |
| `pyproject.toml` with a `[project]` table            | python   | `uv pip install -r pyproject.toml` <!-- req: image, dockerfile, manifest, pyproject: the dependencies of a pyproject.toml are installed --> |
| `pom.xml`, no Python manifest                        | jvm      | `mvn package`, SDK shim as `ENTRYPOINT` <!-- req: image, dockerfile, manifest, maven: a pom.xml is built with Maven into a JVM image --> |
| `pom.xml` **and** a Python manifest                  | error    | build fails: check in a `Dockerfile` <!-- req: image, dockerfile, manifest, both: a pom.xml next to a Python manifest fails the build --> |

`uv` uses the worker's `PIP_*` index settings with the checkout mounted as its
working directory, so `-r` / `-c` includes, path and workspace dependencies
resolve. aaiclick and its dependencies keep the base image's versions whatever
the manifest pins, so a user lock cannot downgrade them. <!-- req: image, dockerfile, manifest, base versions: a manifest cannot change aaiclick or its dependencies in the image --> The project itself is
never `pip install .`-ed. Limits:

- Installs from the checkout must be non-editable: the mount is gone at
  runtime, so `-e .` points nowhere (a `uv.lock` export already skips the
  project). The mount has no `.git`, so a setuptools-scm project cannot build.
- Builds run on a buildkitd (`AAICLICK_BUILDKIT_ADDR`); a custom worker image
  needs `git` and the docker CLI with `buildx` like the shipped ones.
- A `.dockerignore` that excludes the manifest hides it from the install.
- Python code next to a `pom.xml` with no Python manifest gets the JVM image;
  a mixed repo adds a Python manifest.
- The image is cached per commit (`aaiclick-job:<sha>`, plus `-<dockerfile>`
  when one is named): a commit built before the worker learned manifests
  keeps its old image until a new commit lands.
- The JVM default is single-module, JDK/JRE 21 from Docker Hub, and expects
  `aaiclick-task-api` declared in the pom ([Task API: Java](../task_api_java.md)).

Beyond these, check in a `Dockerfile`.

!!! warning "Private index URLs are secrets, not build-args"
    `AAICLICK_PIP_INDEX_URL` / `AAICLICK_PIP_EXTRA_INDEX_URL` may embed a
    token, so a Dockerfile that declares `ARG PIP_INDEX_URL` no longer receives
    them. <!-- req: image, dockerfile, secrets: private index URLs reach a build only as mounted secrets --> Mount them into the step that installs:

    ```dockerfile
    # syntax=docker/dockerfile:1
    RUN --mount=type=secret,id=pip_index_url,env=PIP_INDEX_URL \
        --mount=type=secret,id=pip_extra_index_url,env=PIP_EXTRA_INDEX_URL \
        pip install --index-url "${PIP_INDEX_URL:-https://pypi.org/simple/}" -r requirements.txt
    ```

## Resources

`resources` is a per-job dict (`register-job` default, overridable per
`run_job`) <!-- req: runner, resources, choice: the resources of a run win over those of its registration --> shaped for the deployment's one runner; mixed docker / kubernetes
fleets are not supported.

```python
# AAICLICK_RUNNER=docker — docker run flags, verbatim
run_job(name, image="python:3.12", resources={"cpus": "1.5", "memory": "512m"})

# AAICLICK_RUNNER=kubernetes — Pod container resources, verbatim
run_job(name, image="python:3.12", resources={"limits": {"cpu": "500m", "memory": "512Mi"}})
```

Every task the docker or kubernetes runner launches (module, shell or jvm)
gets **1 CPU and 1 GiB** unless its `resources` set them.

- **Docker** adds `--cpus 1` unless `cpus`, `cpu-period`, `cpu-quota` or
  `cpuset-cpus` is set, and `--memory 1g` unless `memory` or
  `memory-reservation` is. <!-- req: runner, resources, default, docker: a container gets 1 CPU and 1 GiB unless the job sets them --> Both are hard caps.
- **Kubernetes** adds `requests: {cpu: "1", memory: "1Gi"}` with no limit, so
  the Pod is scheduled with room but never throttled. A key set under
  `requests` or `limits` replaces its default. <!-- req: runner, resources, default, kubernetes: a Pod requests 1 CPU and 1 GiB, without a limit, unless the job sets them -->

- **Docker** accepts resource flags only (`cpus`, `memory`, `gpus`, …) <!-- req: runner, resources, docker flags: docker resources are passed on as docker run flags -->; any
  other key fails the task with the allowed list. <!-- req: runner, resources, docker flags, others: a docker key that is no resource flag is refused --> `0` means unlimited, and
  `memory` alone allows swap: set `memory-swap` to the same value to forbid it.
- A non-mapping is rejected at register / run; <!-- req: runner, resources, mapping: resources must be a mapping --> a value the runner rejects fails
  the task.

## Shell tasks

A `shell` task runs a literal argv (`command`, a list) instead of importing a
Python entrypoint. <!-- req: task, shell, command: a shell task runs the given argv -->
Success is **exit code 0**. <!-- req: task, shell, exit code: any other exit code fails the task and the job --> A shell task without a `command` is refused. <!-- req: task, shell, command required -->
Python and the CLI both submit one. <!-- req: task, shell, submit: run_job and run-job store the command and its env --> stdout/stderr land in the normal
per-task log. The command reads its kwargs
from `$AAICLICK_IO_DIR/in.json` and may write a result — or child tasks — to
`out.json`: see [Task Interface](../task_interface.md).

```python
run_job(name, entry_type="shell", command=["python", "main.py"], command_env={"K": "v"})
```

```bash
python -m aaiclick run-job <name> --entry-type shell --command 'python main.py' --command-env K=v
```

The environment the command sees:
[Task Interface](../task_interface.md#what-a-task-can-and-cannot-receive).

## Cache directories

A task gets two folders that outlive its process or container, for files it
should not download or compute twice: model weights, datasets, package caches.

| Type          | Folder                               | Lifetime                   |
|---------------|--------------------------------------|----------------------------|
| `GlobalCache` | One, shared by the tasks of all jobs | Kept until you remove it <!-- req: task, cache, global: all jobs share one global cache folder --> |
| `JobCache`    | One per job, shared by its tasks     | Removed after the job ends <!-- req: task, cache, job: the tasks of a job share a cache folder that no other job sees --> |

Declare a parameter with one of the two types and the framework fills it in;
callers pass nothing, and passing a value raises `TypeError`. <!-- req: task, cache, parameter, not passed: passing a cache argument raises TypeError -->
`cache.path` is a `pathlib.Path` to a folder that already exists. <!-- req: task, cache, parameter, path: a cache parameter arrives with a folder that exists -->

```python
from aaiclick.orchestration import GlobalCache, JobCache, task

@task
async def embed_part(chunk: Object, cache: GlobalCache = GlobalCache("clip")) -> Object:
    model = CLIPModel.from_pretrained(CLIP_MODEL, cache_dir=cache.path)
    ...

@task
async def tile(scene: str, scratch: JobCache = JobCache("tiles")) -> str:
    (scratch.path / scene).write_bytes(...)
    ...
```

A default such as `GlobalCache("clip")` selects the folder `clip` inside the
scope; without a default the parameter is the scope's own folder. <!-- req: task, cache, name, folder: a named cache is a folder of that name inside the scope -->
A name is one path segment of letters, digits, `.`, `_` and `-`; anything else raises
`ValueError`. <!-- req: task, cache, name, invalid -->

To call a task function directly, as a test does, pass a bound one:
`GlobalCache(path=tmp_path)`.

After a job completes, fails or is cancelled, its `JobCache` folder is removed
within about a minute; <!-- req: task, cache, removal: the job cache folder is removed soon after the job ends --> aaiclick never removes the global cache. A task re-run
in a finished job finds an empty job cache, so treat both scopes as possibly
empty and refill what is missing.

Limits:

- **No lock.** Tasks write one folder at the same time; write to a temporary
  name and rename, as Hugging Face and pip caches already do.
- **No eviction, no size limit.** The global cache grows until you delete
  from it.
- **Removal runs as the worker.** Run it as root, or task images as its
  user, or files those images leave in a job cache stay.

!!! warning "Every task of the deployment can write both scopes"
    Shell and jvm containers included. A file one job leaves in the global
    cache is read by the next, so load only formats that cannot run code
    (`safetensors`, not pickled weights) or files you verify by checksum.

On the docker and kubernetes runners the folders last one container until an
operator adds a volume: [Cache volume](../deployment.md#cache-volume).
