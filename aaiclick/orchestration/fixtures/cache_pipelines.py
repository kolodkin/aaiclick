"""Tasks that report the cache folders the framework hands them."""

from aaiclick.orchestration.cache import GlobalCache, JobCache
from aaiclick.orchestration.decorators import job, task
from aaiclick.orchestration.result import task_result


@task
async def probe(
    root: GlobalCache, cache: GlobalCache = GlobalCache("probe"), scratch: JobCache = JobCache("s")
) -> dict:
    return {"root": str(root.path), "global": str(cache.path), "job": str(scratch.path)}


@job("cache_probe")
def cache_probe_pipeline():
    probed = probe()
    return task_result(data=probed, tasks=[probed])
