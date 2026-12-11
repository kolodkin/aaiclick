"""Sample job module installed into the docker-runner e2e test image.

The e2e container resolves entrypoints via ``importlib`` against this
module's dotted path (``sample_jobs.entry_task``). The Dockerfile installs
this directory as a real package so ``pip install /src`` puts the module
on ``sys.path`` — the same pattern a production user follows.

The entry task dynamically registers a three-step Object pipeline via
``tasks_list``. Each child runs in its own container and reads/writes
the host's ClickHouse, so the suite exercises the full multi-container
schedule path *plus* Object reference resolution across container
boundaries — not just a single spawn."""

from __future__ import annotations

import asyncio
import os

from aaiclick import Object, create_object_from_value
from aaiclick.data.object.refs import upstream_ref
from aaiclick.orchestration import GlobalCache, JobCache, task, tasks_list
from aaiclick.orchestration.factories import create_task

# Class name of the @AaiTask method in the ``jvm_task`` fixture image.
JVM_SUM_TASK = "io.github.kolodkin.aaiclick.e2e.SumTask"
JVM_FAN_OUT_TASK = "io.github.kolodkin.aaiclick.e2e.FanOutTask#fanOut"


@task
async def produce() -> Object:
    """Create the seed dataset. Returned as a ClickHouse-backed Object so
    downstream tasks (in other containers) read it via the upstream ref
    rather than a Python value handoff."""
    return await create_object_from_value([10, 20, 30], aai_id=True)


@task
async def double(data: Object) -> Object:
    """Receive an Object from an upstream task in another container and
    produce a new Object derived from it."""
    return await (data * 2)


@task
async def compute_sum(data: Object) -> dict:
    """Read the chain's final values and reduce to a scalar so the test
    can assert the Objects flowed through ClickHouse correctly."""
    summed = await data.sum()
    return {"total": await summed.data()}


@task
async def cache_probe(
    marker: str, cache: GlobalCache = GlobalCache("e2e"), scratch: JobCache = JobCache("e2e")
) -> dict:
    """Report whether this container created ``marker`` in the global cache
    and sees the file its job's entry task left in the job cache."""
    try:
        os.close(os.open(cache.path / marker, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
        created = True
    except FileExistsError:
        created = False
    return {"created": created, "job_shared": (scratch.path / marker).exists()}


@task
async def cache_entry_task(marker: str, scratch: JobCache = JobCache("e2e")):
    """Leave ``marker`` in a job cache that must start empty, then probe both
    caches from two parallel containers."""
    if any(scratch.path.iterdir()):
        raise RuntimeError("the job cache holds another job's files")
    (scratch.path / marker).touch()
    return tasks_list(cache_probe(marker=marker), cache_probe(marker=marker))


@task
async def entry_task():
    """Job entry point. Logs the build-arg-emitted env vars (so a human
    reading the task log can see the framework forwarded them) and
    spawns a produce → double → compute_sum chain. Each child receives
    the upstream Object via implicit dependency on the prior task's
    return value."""
    print(f"git_remote={os.environ.get('GIT_REMOTE')}")
    print(f"git_sha={os.environ.get('GIT_SHA')}")
    print(f"git_branch={os.environ.get('GIT_BRANCH')}")

    raw = produce()
    doubled = double(data=raw)
    summed = compute_sum(data=doubled)
    return tasks_list(raw, doubled, summed)


@task
async def produce_values() -> list[int]:
    """Seed for the jvm chain: a plain list, since the shell/jvm data plane
    carries plain values only (no Object refs)."""
    return [10, 20, 30]


@task
async def report(summary: dict) -> dict:
    """Consume the jvm task's return value on the Python side."""
    return {"total": summary["total"], "count": summary["count"]}


@task
async def jvm_entry_task(jvm_image: str):
    """Entry point for the jvm e2e: produce_values → SumTask (jvm) → report.

    The jvm task runs in the prebuilt ``jvm_image`` while the Python tasks
    inherit this task's build image, so one job mixes both image sources.
    ``create_task`` does not turn Task kwargs into upstream refs the way a
    ``@task`` factory does, so the ref and the dependency edge are explicit."""
    values = produce_values()
    summed = create_task(JVM_SUM_TASK, {"values": upstream_ref(values.id)}, entry_type="jvm", image=jvm_image)
    values >> summed
    reported = report(summary=summed)
    return tasks_list(values, summed, reported)


@task
async def jvm_fanout_entry_task(jvm_image: str):
    """Entry point for the jvm fan-out e2e: produce_values → FanOutTask (jvm,
    returns a typed TaskResult of jvm children) → report, which receives the
    value of the child the TaskResult's data names."""
    values = produce_values()
    fanned = create_task(JVM_FAN_OUT_TASK, {"values": upstream_ref(values.id)}, entry_type="jvm", image=jvm_image)
    values >> fanned
    reported = report(summary=fanned)
    return tasks_list(values, fanned, reported)


@task
async def nap(seconds: float) -> float:
    """Stay RUNNING for ``seconds``: the concurrency and worker-restart e2e
    tests need Pods that are alive long enough to be counted or adopted."""
    await asyncio.sleep(seconds)
    return seconds


@task
async def fanout_naps(seconds: float = 20, count: int = 4):
    """Fan out ``count`` independent naps, each in its own Pod."""
    return tasks_list(*[nap(seconds=seconds) for _ in range(count)])
