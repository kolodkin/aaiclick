Task API: Python
---

The `aaiclick.orchestration` package, layered on the
[Task Interface](task_interface.md).

# Types

<!-- req: types -->
| `_aaiclick_type` | Python                                   |
|------------------|------------------------------------------|
| `task_result`    | `TaskResult(data=…, tasks=[…])`          |
| `task`           | a `@task` call, `create_task(…)`         |
| `group`          | `Group(name=…)`                          |
| `upstream`       | a `Task` passed as a kwarg               |
| `group_results`  | a `Group` passed as a kwarg              |
| `native`         | any JSON-serializable value              |
| `callable`       | a `@task` function passed as a value     |
| `object`         | `Object`                                 |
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

<!-- req: inputs-and-results -->
Kwargs arrive deserialized: upstream results as values, `Object` / `View` /
`BaseModel` as themselves. The return value is serialized: `None` →
`null`, `Object` / `View` → a table ref, `BaseModel` → `pydantic`, anything
else → `native`.

<!-- req: model-fields -->
A `BaseModel` keeps its field values between tasks, including dates, sets and
aliased fields. Computed fields are not stored; they are recomputed on load.

<!-- req: model-arguments -->
Passing a `BaseModel` ([example](orchestration/parallel_operators.md)) raises
`TypeError` if its class is nested or local, since a worker imports it by path,
or if it holds a secret (`SecretStr`).

More: [Orchestration](orchestration/index.md).
