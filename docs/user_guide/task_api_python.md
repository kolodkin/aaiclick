Task API: Python
---

The `aaiclick.orchestration` package, layered on the
[Task Interface](task_interface.md).

# Types

| `_aaiclick_type` | Python                                   |
|------------------|------------------------------------------|
| `task_result`    | `TaskResult(data=…, tasks=[…])` <!-- req: task, values, result, tasks: TaskResult registers its tasks and returns its data --> |
| `task`           | a `@task` call, `create_task(…)`         |
| `group`          | `Group(name=…)`                          |
| `upstream`       | a `Task` passed as a kwarg <!-- req: task, values, argument, task: a Task passed as a kwarg is stored as an upstream ref --> |
| `group_results`  | a `Group` passed as a kwarg <!-- req: task, values, argument, group: a Group passed as a kwarg is stored as a group_results ref --> |
| `native`         | any JSON-serializable value              |
| `callable`       | a `@task` function passed as a value <!-- req: task, values, argument, callable: a @task function passed as a value is stored as a callable ref --> |
| `object`         | `Object`                                 |
| `object_scalar`  | `ObjectScalar`                           |
| `view`           | `View`                                   |
| `pydantic`       | a `BaseModel` instance                   |

# Example

Two workers, a sum that consumes them, and the sum as the parent's result:

```python
@task
async def fan_out() -> TaskResult:
    w1 = worker(n=1)
    w2 = worker(n=2)
    fin = add(a=w1, b=w2)
    return TaskResult(data=fin, tasks=[w1, w2, fin])
```

# Inputs and results

Kwargs arrive deserialized: upstream results as values, `Object` / `View` /
`BaseModel` as themselves. The return value is serialized:

- `None` is stored as `null`. <!-- req: task, values, none -->
- An `Object` is stored as a table ref and arrives as an `Object`. <!-- req: task, values, object -->
- A `View` is stored as a table ref with its constraints and arrives as a `View`. <!-- req: task, values, view -->
- A `BaseModel` is stored as `pydantic` and arrives as the model. <!-- req: task, values, model -->
- Anything else is stored as `native` and arrives unchanged. <!-- req: task, values, native -->

A `BaseModel` keeps its field values between tasks, including dates, sets and
aliased fields. <!-- req: task, values, model, fields: a model keeps its field values between tasks -->
Passing or returning a model raises `TypeError` when JSON cannot
restore a value: a secret (`SecretStr`), a set in an `Any` field, a subclass in
a field typed as its base. <!-- req: task, values, model, not restorable: a model that JSON cannot restore raises TypeError -->
A task that returns one fails, and none of its child tasks is created. <!-- req: task, values, model, not restorable, no children --> Computed and `exclude=True` fields are not stored.

Passing a `BaseModel` ([example](orchestration/parallel_operators.md)) raises
`TypeError` if its class is nested, local or generic (`Box[int]`), since a
worker imports it by path. <!-- req: task, values, model class, rejected: a model of a nested, local or generic class raises TypeError -->
Subclass a generic: `class IntBox(Box[int])`. <!-- req: task, values, model class, generic subclass: a subclass of a generic model can be passed -->

A model defined in the script that submits the job is stored under the script's
module name, so a worker can import it. <!-- req: task, values, model class, script -->

More: [Orchestration](orchestration/index.md).
