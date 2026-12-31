Task Interface — The JSON Contract Between a Task and the Orchestrator
---

The JSON-only contract that lets a process in any language take part in a
job: a **vocabulary** of tagged dicts and a **file data plane** for inputs
and results. Python and Java are bindings of it
([Python](../../user_guide/task_api_python.md), [Java](../../user_guide/task_api_java.md)).
The user-facing contract — files, vocabulary, spawn example, `task` fields,
limits — is in the [user guide](../../user_guide/task_interface.md); this doc
covers mechanics and decisions.

# Vocabulary

**Implementation**: `aaiclick/data/object/refs.py`

Shapes and fields: [user guide, Vocabulary](../../user_guide/task_interface.md#vocabulary).

- `job_id` on an `object` ref pins the table: the background worker skips it
  until the job completes.
- A consumer rebuilds an Object from the ref's `object_schema` alone, with no
  lookup, so what the table does not record, such as a file's location,
  survives the hand-off. <!-- req: task, interface, vocabulary, object schema: an Object is rebuilt from the schema in its ref -->
- Python return values: `None` → `null`; Object/ObjectScalar/View → ref + `job_id`;
  `BaseModel` → `pydantic`; anything else → `native`.

## Returned tasks and handles

A `task` dict is built through `create_task()`, so it gets Python's entry
validation. Rules enforced at registration:

- A string `task_id` / `group_id` is a handle naming a sibling in the same
  return value; a string that spells an id names a committed task, and is
  refused in a return value. Handles become minted ids, and
  each consumed handle becomes a dependency edge, alongside `depends_on`.
- An unknown, duplicate or wrong-kind handle (a task where a group is
  expected) fails the parent.
- `data` is a plain value (`native` unwraps) or a task handle — the parent's
  consumers then wait for that task, like `task_result(data=child)`. Any
  other handle in `data` is an error.

Lifecycle of the user guide's fan-out (`w1`, `w2` → `fin`; ids illustrative):

| Step                        | `fin`'s `values` kwarg                                         |
|-----------------------------|----------------------------------------------------------------|
| Parent writes `out.json`    | `[{"_aaiclick_type": "upstream", "task_id": "w1"}, …"w2"]`     |
| Host mints ids after exit 0 | `w1` → 7301, `w2` → 7302, `fin` → 7303                         |
| Host swaps handles, commits | `[{…, "task_id": 7301}, {…, "task_id": 7302}]` + edges to 7303 |
| `fin` launches              | `in.json`: `{"values": [2, 4]}`                                |

Handles live only in that `out.json`; the parent's result points at 7303.

# File data plane

Host side of the `in.json` / `out.json` exchange under `AAICLICK_IO_DIR`:

- **Before launch**: the host replaces each `upstream` ref with
  the producer's stored value and unwraps `native`. A ref to another job's task is an error. <!-- req: task, interface, input, resolved, same job: a ref reads only results of the task's own job --> Any other ref is rejected
  at commit; a producer that stored an
  Object fails the consumer at launch, the first point it is knowable.
  Objects in non-Python tasks: [future plans](../../future.md).
- **After exit 0**: the host reads `out.json` — a top-level
  `native` unwraps, a returned DAG registers under the task's info (children
  inherit its image), data is serialized like a Python return. Any other exit
  ignores the file.

## Transport per runner

| Runner          | `in.json` in                                                                           | `out.json` out                                                 |
|-----------------|----------------------------------------------------------------------------------------|----------------------------------------------------------------|
| host subprocess | per-attempt temp dir, `AAICLICK_IO_DIR` in the child's env                             | read from the temp dir, removed after <!-- req: task, interface, runner, host: a host shell task gets its files in a temp folder --> |
| docker          | `docker create` → `docker cp` → `docker start`                                         | `docker cp` of the IO dir back, then `docker rm` <!-- req: task, interface, runner, docker: a docker shell task gets its files by docker cp, and nothing is left behind --> |
| kubernetes      | `kubectl cp` into an `emptyDir`; init container `io-in` waits for an `in.ready` marker | `kubectl exec -c io -- cat` via a `sleep` sidecar, then delete <!-- req: task, interface, runner, kubernetes: a Pod waits for in.json, and out.json is read before the Pod is deleted --> |

- **Containers**: `AAICLICK_IO_DIR` is `/aaiclick`; the argv follows the
  image's `ENTRYPOINT`, which is how the jvm shim gets its class name.
- **Docker**: the host IO dir is world-writable (non-root images can write
  `out.json`). Copying the whole dir back tells a missing `out.json` (no result)
  from a failed copy (the task fails). <!-- req: task, interface, runner, docker, copy back: a missing out.json is no result, a failed copy fails the task -->
- **Kubernetes**: helpers use `busybox:1.36` (`AAICLICK_K8S_IO_IMAGE`).
  `io-in` waits for the `in.ready` marker, proving `in.json` is whole; `io`
  keeps the Pod alive to read `out.json`. The host watches the `task`
  container; `activeDeadlineSeconds` bounds orphaned Pods. Needs `pods/exec`.
- **Env**: `command_env` never goes on an argv (docker `--env-file`,
  kubernetes per-attempt Secret). <!-- req: task, interface, environment, container, not on argv: command_env goes by env file or by a Secret the Pod owns --> Containers get no aaiclick env beyond the
  two [cache variables](orchestration.md#cache-directories); the subprocess
  runner inherits the worker's.

## Where it runs

**Implementation**: `aaiclick/orchestration/execution/io_plane.py`

| Worker                                 | Runs the command                                               |
|----------------------------------------|----------------------------------------------------------------|
| In-process (local mode, `job_test`)    | in the worker's event loop <!-- req: task, shell, place, in process: a local worker runs a shell command in its own process --> |
| mp worker                              | in the spawned task child, which owns timeout and cancellation <!-- req: task, shell, place, child: a multi-process worker runs a shell command in the task child --> |
| Container runners (docker, kubernetes) | host-side on a `ShellVehicle` (multi-step launch) <!-- req: task, shell, place, container: a container shell task is driven from the worker, not from a task child --> |

What each runner launches for `module` / `shell` / `jvm`:
[Execution layers](../topology.md#execution-layers).

# Java SDK

Java payloads run through the shell/container path, claimed by Python
workers — no second worker implementation. A `.jar` already runs on every
runner as `entry_type="shell"` on a JVM image, speaking the Task Interface
(`in.json` / `out.json` under `AAICLICK_IO_DIR`). The `aaiclick-task-api` shim jar makes
that plane typed: the image embeds the SDK, the runner invokes the shim with
the class name, and the shim binds `in.json` to the `@AaiTask` method and
writes its return value to `out.json`. No database, no runner env.

## Architecture

`jvm` is the third row of the entry-type/layers table in
`docs/architecture/topology.md` ("Execution layers"): the layer-2 runner
invocation is the image's own `ENTRYPOINT` (the SDK shim) plus the class
name as its one argument, and layer-3 is the shim reflecting and invoking
the `@AaiTask` method.

A `jvm` task is dispatched exactly like a container `shell` task: the worker
resolves its kwargs into `in.json`, launches the container / Pod on the shell
vehicle with **only** `command_env` and `AAICLICK_IO_DIR` (no DB credentials
reach the image), waits, and reads `out.json` back. The one difference is the
argv: the class name, for the image's `ENTRYPOINT` (the SDK bootstrap); <!-- req: task, java, argument: a jvm container gets the class name as its one argument --> the
runner cannot know a JVM classpath, the image owns it. The shim never touches
`task_runs` or `task_logs`, so the host registers each attempt and follows
the container's output into `task_logs`. <!-- req: task, java, logs: the host copies a jvm container's output into the task log -->

### `jvm` entry type

**Implementation**: `aaiclick/orchestration/runner_config.py`

- `"jvm"` is an `EntryType` value on a plain String column, so adding it
  needed no migration. `tasks.entrypoint` holds the Java class name
  (`com.example.Pipeline`), or `com.example.Pipeline#method` when the class
  annotates more than one method. <!-- req: task, java, entrypoint: a jvm task takes a class name string, not a Python function -->
- `command` is rejected (like `module`); <!-- req: task, java, no command: a jvm task cannot have a command --> the runner passes the class name as
  the argv. `command_env` is injected as for `shell`.
- The CLI (`--entry-type jvm`) and `run_job` accept it; the class name rides
  in the existing `name` / `entrypoint` fields.

### Validation

Enforced at commit and at submission (`run_job`):

- A `jvm` task's kwargs may carry only plain values, `native` wrappers, and
  upstream refs — the file data plane, shared with `shell`. Object/View,
  pydantic, callable, and group refs at any depth are rejected at commit
  (each kwarg checked on its own, as the host resolves them). <!-- req: task, java, plain only: a jvm task's kwargs hold only plain values and upstream refs, at any depth -->
- A `jvm` task requires its own `image_source` on a docker/kubernetes job —
  there is no host-subprocess JVM contract, so a `jvm` task that would fall
  back to the subprocess runner is rejected. <!-- req: task, java, image required: a jvm task without an image source is rejected -->
- It never inherits the committing task's Python image, which has no JVM entrypoint. <!-- req: task, java, image required, not inherited -->
- A `jvm` task's entrypoint (class name) must be non-empty. <!-- req: task, java, entrypoint, not empty -->
- Results are never auto-converted to Objects: the shim writes `native`
  values (or a returned task DAG), which downstream Python tasks consume as
  native values.

## Data-plane contract (what the shim does)

1. Take the class name from argv (`com.example.Pipeline`, or
   `com.example.Pipeline#method`) and the directory from `AAICLICK_IO_DIR`.
2. Read `in.json`: a JSON object of kwargs the host has already resolved to
   plain values (every `upstream` ref replaced, every `native` wrapper
   unwrapped), so a parameter named `_aaiclick_type` is just a parameter.
3. Jackson-bind the kwargs to the `@AaiTask` method's parameters by name
   (requires `-parameters` compilation — see the warning below). Missing or extra keys are errors,
   mirroring Python's `TypeError` on bad kwargs; so is `null` for a
   primitive at any depth. The class loads through the thread context
   classloader (Spring Boot, layered fat jars).
4. Invoke the method and write its return value to `out.json` as is: the
   host treats untagged JSON as data and a `Map` / `JsonNode` carrying
   `_aaiclick_type` as a returned task DAG ([Returned tasks and handles](#returned-tasks-and-handles)).
   `void` / `null` writes nothing. On any exception: `Type: message` on
   stderr, exit code 1.

The shim never writes task status — the host worker owns it (the reaper
invariant) and reads `out.json` only after exit code 0.

## Java module

**Implementation**: `java/aaiclick-task-api/`

`java/` is a Maven monorepo: `java/pom.xml` (parent `aaiclick-parent`) with
one module, `aaiclick-task-api`, whose only dependency is Jackson. Packages
live under `io.github.kolodkin.aaiclick.task` to match the Maven Central
namespace. User code sees the `@AaiTask` method annotation and the typed
return-DAG classes (`TaskResult`, `Task`, `Group`, `Upstream`,
`GroupResults`), which Jackson writes as the Task Interface vocabulary;
`AaiTaskShim` is the bootstrap `main()`.

User code:

```java
public class Pipeline {
    @AaiTask
    public static Map<String, Object> aggregate(String date, int window) {
        return Map.of("rows", 42, "date", date);
    }
}
```

Image contract, submission and the `-parameters` requirement: [Task API: Java](../../user_guide/task_api_java.md#packaging-and-submission).

# Why

- **Files, not stdout**: stdout is the log channel; a result parsed from it
  breaks on a late library warning or buffered logger.
- **Files, not Kubernetes termination messages**: 4 KB cap, which a returned
  child-task list exceeds.
- **Files, not sockets**: a Unix socket needs the same shared filesystem;
  TCP needs the worker reachable plus a framing/retry client in every shim.
- **`kubectl cp`, not a Secret, for `in.json`**: a 1 MiB Secret cap would cap
  upstream results.
- **Handles on the existing `task_id` field**, not a new ref type: `str` →
  sibling, `int` → committed.
- **`task` fields = `create_task` parameters**: JSON never gains an option
  Python lacks; validation lives in one place.
- **Untagged `out.json` is data**: a shim returning a number writes `42`.
- **One discriminator, no old-key dual-read**: pre-release; older rows are
  unreadable rather than doubling every consumer.
