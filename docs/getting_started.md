Getting Started
---

# Installation

| Install                | Adds                                                          |
|------------------------|---------------------------------------------------------------|
| `aaiclick`             | Jobs and tasks on SQLite or PostgreSQL, REST + MCP server, UI |
| `aaiclick[chdb]`       | Objects on embedded ClickHouse (chdb)                         |
| `aaiclick[clickhouse]` | Objects on a ClickHouse server                                |
| `aaiclick-client`      | The same without the server and UI: task images, workers      |

No install brings ClickHouse on its own, and none uses it until
`AAICLICK_CH_URL` is set: see [ClickHouse](user_guide/deployment.md#clickhouse).

=== "Local (chdb + SQLite)"

    No external servers needed:

    ```bash
    pip install "aaiclick[chdb]"
    export AAICLICK_CH_URL=chdb://
    python -m aaiclick setup
    ```

    !!! warning "Upgrading over an existing `local.db`"
        SQLite databases are not migrated in place. When `local.db` predates the
        installed version, `setup` stops and names the missing columns — re-run
        with `--force` to recreate it. Local job/task history is lost; data
        objects in chdb are untouched.

=== "Distributed (ClickHouse + PostgreSQL)"

    For a remote ClickHouse server and PostgreSQL:

    ```bash
    pip install "aaiclick[clickhouse]"
    export AAICLICK_CH_URL="clickhouse://user:pass@host:8123/db"
    export AAICLICK_SQL_URL="postgresql+asyncpg://user:pass@host:5432/db"
    python -m aaiclick setup
    ```

    Percent-encode reserved characters in the user or password (`@` → `%40`, `:` → `%3A`) in either URL.

# Your First Pipeline

Run a two-task job on a local server and watch it in the UI.

## 1. Create a project

With aaiclick [installed](#installation):

```bash
mkdir my_project && cd my_project
```

## 2. Write a job

Save as `my_pipeline.py`:

```python
from aaiclick.orchestration import job, task


@task
async def add(a: int, b: int) -> int:
    return a + b


@task
async def double(x: int) -> int:
    return x * 2


@job("my_pipeline")
def my_pipeline(a: int = 1, b: int = 2):
    return double(x=add(a=a, b=b))  # double waits for add


if __name__ == "__main__":
    from aaiclick.orchestration import job_test

    job_test(my_pipeline, a=5)  # runs all tasks in-process for debugging
```

`python my_pipeline.py` runs it in-process, no server needed. The next steps use
a local server.

## 3. Start the server

In a second terminal, from the same directory so the worker can import `my_pipeline`:

```bash
python -m aaiclick local start
```

## 4. Register and run

```bash
python -m aaiclick register-job my_pipeline.my_pipeline
python -m aaiclick run-job my_pipeline --set a=5 --progress
```

```text
| Task        | Status    | Queue | Exec  |
|-------------|-----------|-------|-------|
| my_pipeline | COMPLETED | 445ms | 1.2s  |
| add         | COMPLETED | 26ms  | 19ms  |
| double      | COMPLETED | 58ms  | 23ms  |
```

Registering catalogs the job so you can run it by name, set a `--schedule`, or
launch it from the UI. To skip it, pass the dotted path:
`run-job my_pipeline.my_pipeline`.

## 5. Open the UI

Browse to <http://127.0.0.1:5255> to see the job, its task graph and logs.
The REST API docs are at <http://127.0.0.1:5255/api/v0/docs>.

## 6. Connect your agent

Register `http://127.0.0.1:5255/mcp` with your coding agent to run jobs, query
data and trace lineage from it — see [MCP Server](user_guide/mcp.md).

# Next Steps

- [Orchestration](user_guide/orchestration/index.md) — `@task` and `@job`, running and managing jobs
- [Deployment](user_guide/deployment.md) — local, compose and Helm modes, workers
- [Object API](user_guide/object/index.md) — operators, aggregations, views, group by
- [ObjectContext](user_guide/object_context.md) — lifecycle, persistent objects, data operations without orchestration
- [Container images](user_guide/container_images.md) — published images, task base image, bring your own
- [CLI](user_guide/cli.md) and [Environment Variables](user_guide/environment.md) — every command and setting
- [Examples](examples/orchestration_basic.md) — runnable scripts for every feature
