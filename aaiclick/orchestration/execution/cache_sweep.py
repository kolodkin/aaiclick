"""Worker-side removal of finished jobs' cache folders.

See docs/designs/orchestration.md — "Job cache sweep".
"""

from __future__ import annotations

import asyncio
import logging
import shutil
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from sqlmodel import col, select

from ..cache import cache_root
from ..models import TERMINAL_JOB_STATUSES, Job
from ..orch_context import get_sql_session

logger = logging.getLogger(__name__)

SWEEP_INTERVAL = 60.0


async def sweep_job_caches(warned: set[int]) -> None:
    """Remove ``<root>/jobs/<job_id>`` for every job that has ended.

    Only a folder whose job row is completed, failed or cancelled goes: one
    with no row may belong to another deployment sharing the root. A folder
    that cannot be removed (written by another uid) is logged once and its id
    added to ``warned``, which later sweeps skip.
    """
    jobs_dir = cache_root() / "jobs"
    try:
        names = [entry.name for entry in jobs_dir.iterdir()]
    except OSError:
        return
    job_ids = {int(name) for name in names if name.isascii() and name.isdigit()} - warned
    if not job_ids:
        return
    async with get_sql_session() as session:
        rows = await session.execute(
            select(Job.id).where(col(Job.id).in_(job_ids), col(Job.status).in_(TERMINAL_JOB_STATUSES))
        )
        finished = [row[0] for row in rows]
    for job_id in finished:
        folder = jobs_dir / str(job_id)
        try:
            await asyncio.to_thread(shutil.rmtree, folder)
        except OSError as e:
            warned.add(job_id)
            logger.warning(
                "Job cache %s was not removed (%s); run the worker as root or task images as the worker's uid",
                folder,
                e,
            )


async def _sweep_forever(interval: float) -> None:
    warned: set[int] = set()
    while True:
        try:
            await sweep_job_caches(warned)
        except Exception:
            # A database blip must not end the sweeper: the next tick retries.
            logger.exception("Job cache sweep failed")
        await asyncio.sleep(interval)


@asynccontextmanager
async def job_cache_sweeper(interval: float = SWEEP_INTERVAL) -> AsyncIterator[None]:
    """Sweep now and every ``interval`` seconds for the duration of the block."""
    sweeper = asyncio.create_task(_sweep_forever(interval))
    try:
        yield
    finally:
        sweeper.cancel()
        with suppress(asyncio.CancelledError):
            await sweeper
