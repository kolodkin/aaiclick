Parallel Operators
---

# Parallel Operators

`map`, `foreach` and `reduce` fan a computation out over partitions of an
`Object`:

- `map(cbk, obj, partition=5000)` — partitions the Object and creates one
  child task per partition; `cbk(row, *args, **kwargs)` is applied to each row and its
  return value is appended to the output Object. <!-- req: task, parallel, map, returns: map() runs a function on each row and collects the returns in a new Object -->
  Output rows land in partition-completion order, not input order.
- In `map()` a `None` return adds no row. <!-- req: task, parallel, map, none -->
- The callback gets a plain value for an Object created from a list or for a picked column (`obj["x"]`), and a `dict` for any other. <!-- req: task, parallel, map, record -->
- `foreach(cbk, obj, partition=5000)` — `map()` for side effects (write a
  file, call an API): the return value is discarded, no output Object is
  allocated, and the expander's result is `None`. <!-- req: task, parallel, foreach: foreach() runs a function on each row and its result is None -->
- `reduce(cbk, obj, partition=5000)` — layered parallel reduction; each layer
  reduces partitions down until a single row remains. <!-- req: task, parallel, reduce: reduce() folds all rows into one, layer by layer --> `cbk(partition, output)`
  receives an input partition and a pre-allocated output Object and writes via
  `output.insert()`. The callback must be homomorphic: output schema equals
  input schema.

A View as input is partitioned as a View: the callback sees only the rows it shows. <!-- req: task, parallel, view -->

To give the callback extra values, pass them to the operator as `args` /
`kwargs`. <!-- req: task, parallel, arguments, plain: args and kwargs of an operator reach the callback -->
If a value is a `Task`, the operator waits for it and the callback
gets its result, here a `BaseModel`: <!-- req: task, parallel, arguments, task: a Task in args or kwargs reaches the callback as its result -->

```python
class Scaling(BaseModel):
    factor: int

@task
async def load_scaling() -> Scaling:
    return Scaling(factor=3)

@task
async def scale(row: int, scaling: Scaling) -> int:
    return row * scaling.factor  # a Scaling, not the Task

@job("scale_values")
def scale_values():
    values = create_values()
    scaling = load_scaling()
    scaled = map(scale, values, kwargs={"scaling": scaling})
    return task_result(data=scaled, tasks=[values, scaling, scaled])
```

All three accept a `Task` or an `Object` as input and return the expander
`Task`. Its result is the output Object (`None` for `foreach`), produced by a
finalize task that runs after every partition task, so a consumer sees it
filled. <!-- req: task, parallel, result: a consumer of an operator runs after every partition and gets the filled output --> See [Examples: Orchestration Operators](../../examples/orchestration_operators.md).

!!! warning "Callbacks must be module-level functions"
    A worker imports the callback by path, and the same holds for any function
    passed as a task argument. <!-- req: task, parallel, callable, module level: a module-level function can be passed as an argument -->
    A lambda, nested function, bound method or `functools.partial` raises
    `TypeError` when the task is created; <!-- req: task, parallel, callable, rejected: a function that a worker cannot import raises TypeError when the task is created --> pass
    extra values through `args` / `kwargs` instead.

!!! warning "Output schema equals input schema"
    Both operators allocate the output from the input's schema, and ClickHouse
    casts returned values to it on insert: a `map()` callback returning `2.5`
    for an integer column stores `2`. <!-- req: task, parallel, output type: a returned value is cast to the input's column type --> Map over a float column, or convert in
    the callback, when the type changes. Create the input with `aai_id=True`
    (or an `order_by` view) so the LIMIT/OFFSET partitions are disjoint.
