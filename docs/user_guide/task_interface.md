Task Interface
---

Write a task in any language: a process that reads its inputs from one JSON
file, writes its result to another, and can spawn more tasks by describing
them as JSON. No aaiclick library, no database access. The typed
[Task API](task_api.md) packages for Python and Java write these files for you.

Design: [task_interface.md](https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/orchestration/task_interface.md).

# The contract

| What                       | Where                                                   |
|----------------------------|---------------------------------------------------------|
| Your inputs                | `$AAICLICK_IO_DIR/in.json` — a JSON object of kwargs <!-- req: task, interface, input: the task finds its kwargs as a JSON object in $AAICLICK_IO_DIR/in.json --> |
| Your result (optional)     | `$AAICLICK_IO_DIR/out.json` — any JSON value <!-- req: task, interface, result, stored: a JSON value written to out.json is the task's result --> |
| Your logs                  | stdout / stderr, as usual <!-- req: task, interface, logs: stdout and stderr are the task's log --> |
| Success                    | exit code 0 (`out.json` is ignored on any other exit) <!-- req: task, interface, exit code: any exit code but 0 fails the task and out.json is ignored --> |
| Job cache                  | `$AAICLICK_CACHE_JOB_DIR` — shared by this job's tasks  |
| Global cache               | `$AAICLICK_CACHE_GLOBAL_DIR` — shared by every job      |

- `in.json` is plain JSON: upstream results have already been resolved into their values. <!-- req: task, interface, input, resolved -->
- No `out.json` means no result. <!-- req: task, interface, result, none -->

```js
// worker.js — Node, no dependencies
const fs = require("fs");
const dir = process.env.AAICLICK_IO_DIR;
const {n} = JSON.parse(fs.readFileSync(`${dir}/in.json`));
fs.writeFileSync(`${dir}/out.json`, JSON.stringify(n * 2));
```

```bash
# the same in bash
jq '.n * 2' "$AAICLICK_IO_DIR/in.json" > "$AAICLICK_IO_DIR/out.json"
```

The two cache variables name the same folders Python tasks get as
[`JobCache` and `GlobalCache`](orchestration/runners.md#cache-directories); <!-- req: task, interface, cache: a shell task sees the same cache folders as a Python task --> a
named cache is the folder `$VAR/<name>`. Create what you use, writable for
tasks of other users:

```bash
mkdir -p -m 777 "$AAICLICK_CACHE_GLOBAL_DIR/clip"
```

Submit it as a shell task — on the host, in a Docker image, or in a
Kubernetes Pod, the files work the same way: <!-- req: task, interface, runner: in.json and out.json work the same on the host, in a container and in a Pod -->

```python
run_job("double", entry_type="shell", command=["node", "worker.js"], kwargs={"n": 21}, image="node:22")
```

A downstream Python task receives the result as a plain value: <!-- req: task, interface, result, downstream -->

```python
@task
async def report(value: int):   # 42
    ...
```

# Vocabulary

Kwargs and results are JSON. Plain values are data; a dict carrying the
reserved key `_aaiclick_type` is one of these shapes:

| `_aaiclick_type` | Fields                                                | Meaning                                         |
|------------------|-------------------------------------------------------|-------------------------------------------------|
| `upstream`       | `task_id` (int = database id; string = sibling `id`)  | Another task's result                           |
| `group_results`  | `group_id` (int = database id; string = sibling `id`) | A group's results — Python tasks only           |
| `native`         | `value`                                               | A plain value, wrapped; same as writing it bare <!-- req: task, interface, vocabulary, native: a native value is plain data, whatever is in it --> |
| `task`           | See [Task fields](#task-fields)                       | A child task to spawn                           |
| `group`          | `id`, `name`, `tasks: [task…]`                        | A set of child tasks                            |
| `task_result`    | `data`, `tasks: [task \| group …]`                    | A result plus children to spawn                 |
| `callable`       | `entrypoint`                                          | A Python function — Python tasks only           |
| `object`         | `table`, `object_schema`, `persistent`, `job_id`      | A ClickHouse table — Python tasks only          |
| `object_scalar`  | `table`, `object_schema`, `persistent`, `job_id`      | An `object` of one value — Python tasks only    |
| `view`           | `table`, `object_schema`, `view_schema`               | A filtered `object` — Python tasks only         |
| `pydantic`       | `type` (dotted class path), `data`                    | A Pydantic model — Python tasks only            |

Refs inside returned tasks must name a sibling `id`; <!-- req: task, interface, spawn, sibling: a returned ref to an unknown, repeated or database id fails the parent --> a database id there fails the parent.

!!! warning "`_aaiclick_type` is reserved"
    A dict with that key is interpreted, never passed through as data, and an
    unknown value fails the task. <!-- req: task, interface, vocabulary, reserved: a dict with an unknown _aaiclick_type is an error, not data -->

# Spawning tasks

Write a `task_result` to `out.json`: `data` is your result, `tasks` the
children. <!-- req: task, interface, spawn, children: a task_result in out.json starts child tasks and names the result --> Children reference each other by `id`, which the framework
replaces with a database id.

```json
{"_aaiclick_type": "task_result",
 "data": {"_aaiclick_type": "upstream", "task_id": "fin"},
 "tasks": [
   {"_aaiclick_type": "task", "id": "w1", "entry_type": "shell", "command": ["node", "worker.js"], "kwargs": {"n": 1}},
   {"_aaiclick_type": "task", "id": "w2", "entry_type": "shell", "command": ["node", "worker.js"], "kwargs": {"n": 2}},
   {"_aaiclick_type": "task", "id": "fin", "entry_type": "shell", "command": ["node", "sum.js"],
    "kwargs": {"values": [{"_aaiclick_type": "upstream", "task_id": "w1"},
                          {"_aaiclick_type": "upstream", "task_id": "w2"}]}}
 ]}
```

Here `fin` runs after both workers and reads `{"values": [2, 4]}` from its
`in.json`; `data` names `fin`, so whoever consumes this task's result waits
for `fin` and gets its value (`6`).

A `group` dict (`{"_aaiclick_type": "group", "id": "g", "tasks": [...]}`)
groups children; a `group_results` ref (`{"_aaiclick_type": "group_results",
"group_id": "g"}`) in a Python task's kwarg delivers the list of their results. <!-- req: task, interface, spawn, group: a returned group of children gives a Python task the list of their results -->
Returning a single `task`, or a list of them, works too when there is no data. <!-- req: task, interface, spawn, no data: a single returned task starts a child without any data -->

# Task fields

| Field                                   | Meaning                                                     |
|-----------------------------------------|-------------------------------------------------------------|
| `id`                                    | Name siblings refer to (optional)                           |
| `entry_type`                            | `"shell"` or `"jvm"`; `"module"` only from a Python parent <!-- req: task, interface, spawn, entry type: a shell or jvm task cannot return a module task --> |
| `command` / `entrypoint`                | Argv for shell; dotted path or Java class name otherwise    |
| `kwargs`                                | JSON object; values may be `upstream` refs to sibling `id`s |
| `command_env`, `max_retries`, `name`    | Env vars for the process, retries on failure, display name  |
| `image` or `git_remote` / `git_sha` / … | Image source; omitted → your image; builds from your repo <!-- req: task, interface, spawn, build source: a returned child is built only from the parent's repo or an allowed one --> |
| `depends_on`                            | Sibling `id`s to run after, without data flow               |

# What a task can and cannot receive

Only plain values and upstream results.

- An `Object` or Python callable in a shell or jvm task's kwargs is rejected at commit. <!-- req: task, interface, input, plain only -->
- An `Object` that an upstream returned is rejected at launch. <!-- req: task, interface, input, plain only, upstream -->

Inside a container or Pod the process sees only `command_env`,
`AAICLICK_IO_DIR` and the two cache variables on top of the image's env —
never aaiclick's own database credentials. <!-- req: task, interface, environment, container: a container gets command_env but not the worker's environment -->
As a subprocess it inherits the worker's environment with `command_env` overlaid. <!-- req: task, interface, environment, host: a subprocess gets the worker's environment with command_env on top -->

# Kubernetes requirements

Shell and jvm Pods move `in.json` / `out.json` through two small helper
containers (`busybox:1.36`; set `AAICLICK_K8S_IO_IMAGE` on an air-gapped
cluster), <!-- req: task, interface, kubernetes, helpers: a shell Pod moves the two files through helper containers with a configurable image --> which is why the worker's Role needs `pods/exec`. Without it the task fails with the reason `kubectl` gives. <!-- req: task, interface, kubernetes, copy fails --> See
[Deployment](deployment.md#kubernetes-dispatching-worker).
