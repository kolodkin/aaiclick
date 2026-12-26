Tasks and Jobs
---

# Defining Tasks and Jobs

## @task

Wraps an async function into a task.

| Parameter     | Default       | Description                                            |
|---------------|---------------|--------------------------------------------------------|
| `name`        | function name | Task display name <!-- req: task, define, name: @task(name=...) sets the task name, the function name by default --> |
| `max_retries` | `0`           | Failed runs are retried this many times before failing <!-- req: task, define, retries, count: @task(max_retries=...) sets how often a failed run is retried, 0 by default --> |

- A failed run is retried until `max_retries` is used up, then the task fails. <!-- req: task, define, retries, used up -->
- A task may return a plain value; downstream tasks get it unchanged. <!-- req: task, define, returns, value -->
- A task may return an `Object` or a `View`; downstream tasks get it as one. <!-- req: task, define, returns, object -->

## @job

Wraps a workflow function into a job.

- Use `@job("name")`, `@job(name="name")`, or bare `@job` (the function name becomes the job name). <!-- req: job, define, name: @job takes the job name, or uses the function name -->
- Calling the decorated function creates the job with its entry task. <!-- req: job, define, create -->

## Dynamic tasks

A task may itself return child tasks to register them at runtime — the graph
grows while the job runs. <!-- req: task, define, children: a task may return child tasks, which then run in the same job --> See
[Examples: Orchestration Dynamic](../../examples/orchestration_dynamic.md).

- `tasks_list(a, b)` (or a plain list, `[a, b]`) returns tasks alone. <!-- req: task, define, children, list -->
- `task_result(data=..., tasks=[...])` returns tasks and data. <!-- req: task, define, children, with data -->

When `data` is one of the returned tasks, consumers of the parent wait for that
task and get its result. <!-- req: task, define, children, data task: when data is a returned task, consumers of the parent wait for it --> So when the data is something the children produce, return it through a
task that depends on them: `map()`, `foreach()` and `reduce()` return a
finalize task that runs after the partition tasks and hands their result on.
Any other `data` is readable as soon as the parent completes. <!-- req: task, define, children, plain data: data that is not a returned task is readable as soon as the parent completes -->

!!! warning "A list carries tasks only, unnested"
    `return [obj, group]` raises `TypeError` — use
    `task_result(data=obj, tasks=[group])` to return data alongside tasks. <!-- req: task, define, children, no mixed list: a returned list that mixes tasks and data raises TypeError -->

    So does `return [[a, b], [c, d]]`: nesting means nothing to the graph, so use a
    `Group` when tasks belong together. <!-- req: task, define, children, no nesting: a nested list of tasks raises TypeError -->

## Explicit dependencies

When no data flows between two tasks, order them:

- `a >> b` runs `b` after `a`. <!-- req: task, define, order, right shift -->
- `a << b` runs `a` after `b`. <!-- req: task, define, order, left shift -->
- `[a, b] >> c` runs `c` after both. <!-- req: task, define, order, fan in -->
- `a >> [b, c]` runs both after `a`. <!-- req: task, define, order, fan out -->
- Chains read left to right: `first >> middle >> last`. Returning the last task brings the whole chain along. <!-- req: task, define, order, chain -->
- `b.depends_on(a)` records the same edge as a method call. <!-- req: task, define, order, depends on -->

Pyright flags a bare `a >> b` as an unused expression: use `depends_on()`, or
put `# pyright: reportUnusedExpression=false` at the top of files that define jobs.

## Groups

A `Group` bundles tasks that belong together. `group.add_task(t)` makes `t` a
member, and a returned Group registers its members with it. <!-- req: task, define, group, members: a returned Group registers its members -->
Dependencies work on the whole group: `a >> group` runs every member after `a`, and
`group >> b` runs `b` once every member has completed. <!-- req: task, define, group, order: a dependency edge can start or end at a Group -->

Passing a Group as a kwarg does both at once — it wires `group >> consumer`
and hands the consumer the members' results as a list, in task order: <!-- req: task, define, group, results: a Group passed as a kwarg arrives as the list of its members' results, in task order -->

```python
group = Group(name="producers")
for _ in range(3):
    group.add_task(step_a())
total = sum_results(results=group)  # receives [42, 42, 42]
return [group, total]
```

See [Examples: Orchestration Groups](../../examples/orchestration_groups.md).

## Testing jobs

`job_test(j)` (sync) and `await ajob_test(j)` (async) execute every task of a
job in dependency order in the current process, for debugging before handing it
to workers, <!-- req: job, define, test, run: job_test() and ajob_test() run a job to the end in the current process --> and return the executed `Job`.

- Both also accept the `@job` function plus its kwargs and create the job first (`job_test(pipeline, x=3, y=4)`). <!-- req: job, define, test, factory -->
- Kwargs with a job that already exists raise `TypeError`. <!-- req: job, define, test, created job -->
