Sandbox
---

Any signed-in user pastes one Python file of `@task` / `@job` definitions,
names it, <!-- req: sandbox, submit, any user: any signed-in user can submit a file --> and every job in it runs once. Each submission is a commit in a git
repo you own.

Sandbox jobs are the only jobs a non-admin role can issue: registering or
running a regular job stays admin-only. <!-- req: sandbox, submit, only for non-admins: a non-admin can start no other job than a sandbox job -->

# Enabling

Set `AAICLICK_SANDBOX` on the API server to a git remote URL:

```bash
AAICLICK_SANDBOX=git@github.com:acme/aaiclick-sandbox.git
```

Without it the sandbox is off and a submission is refused. <!-- req: sandbox, submit, enabled: the sandbox is on only when AAICLICK_SANDBOX names a git remote -->

!!! warning "Keep credentials out of the URL"
    The remote is stored with every submission, passed to the build, and baked
    into the task image (`ENV GIT_REMOTE`), where any submitted task can read
    it. Authenticate with an SSH deploy key or the host's git credential
    helper instead of a token in the URL.

- The server clones the remote under `<AAICLICK_LOCAL_ROOT>/sandbox/<hash of
  the remote>` and pushes one commit per submission. <!-- req: sandbox, submit, commit: each submission is one commit in the git remote --> An empty repo works. <!-- req: sandbox, submit, commit, empty repo: the first submission may go to an empty repository -->
- Only the server reads the variable; workers get the remote and commit from
  the submission.
- Sandbox jobs are container jobs: distributed backends, a worker with
  `AAICLICK_RUNNER`, and `AAICLICK_REGISTRY` or `AAICLICK_LOCAL_BUILD` — see
  [Runners](orchestration/runners.md#image-source-docker-kubernetes). Execution workers must be able to
  clone the remote.

The `@sandbox` command appears on the home page once enabled. <!-- req: sandbox, file, page: the @sandbox command is on the home page only when the sandbox is enabled -->

# Writing a file

```python
from aaiclick.orchestration import job, task


@task
async def hello():
    return "hello"


@job
def hello_job():
    return hello()
```

- Every top-level `@job` function runs once, with no arguments; <!-- req: sandbox, file, jobs: every top-level job function of the file is found --> a file
  without one is rejected. <!-- req: sandbox, file, rejected: a file with a syntax error, without a job or with a bad name is rejected --> A job returns a task, a flat list or tuple of
  tasks, or a `TaskResult` when it also carries data.
- Tasks may declare their own `image=` / `git_*` via `create_task`; the job
  itself is always built from the sandbox repo.
- The server parses the file and never imports it. <!-- req: sandbox, file, never run: the server does not run the file -->

# What happens

1. The file is committed as `YYYYMMDD/sb_<unix ts>_<name>.py`; <!-- req: sandbox, submit, path: the file is stored under its date, time and name --> the row shows
   `pending` with the short SHA. <!-- req: sandbox, submit, pending: a new submission is shown as pending with its commit -->
2. The background worker claims the row (`running`) and submits one job per
   `@job`, named `sb_<ts>_<name>.<function>` and pinned to that commit. <!-- req: sandbox, submit, jobs: each job of the file runs as its own job from that commit --> The
   row turns `submitted` with links to the jobs, <!-- req: sandbox, submit, running: a submission is shown as submitted only after its jobs exist --> or `failed` with the message. <!-- req: sandbox, submit, failed: a submission whose job cannot start is shown as failed with the reason -->
3. The build task clones the commit onto the default Dockerfile
   ([Default Dockerfile](orchestration/runners.md#default-dockerfile)), so the file imports as `YYYYMMDD.sb_<ts>_<name>`. A digits-only
   directory is fine: entrypoints resolve through importlib, not an `import`
   statement.

Click a submission's name to read its source. <!-- req: sandbox, submit, source: the source of an old submission stays readable, also after a restart or with another remote -->

# Limits

- A `requirements.txt` (or `pyproject.toml` / `uv.lock`) checked into the
  sandbox repo is installed into the default image — see
  [Default Dockerfile](orchestration/runners.md#default-dockerfile).
  Without one, only `aaiclick` and its dependencies are importable.
- A submission runs once; submit again to re-run.
