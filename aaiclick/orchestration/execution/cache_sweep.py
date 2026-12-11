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
_REMOVING = ".removing"


async def sweep_job_caches(warned: set[str]) -> None:
    """Remove ``<root>/jobs/<job_id>`` for every job that has ended.

    Only a folder whose job row is completed, failed or cancelled goes: one
    with no row may belong to another deployment sharing the root. Each is
    renamed to ``.<job_id>.removing`` first and deleted under that name, so a
    job a user re-runs meanwhile starts on a new folder. What cannot be
    deleted (written by another uid) is logged once and its name added to
    ``warned``, which later sweeps skip.
    """
    jobs_dir = cache_root() / "jobs"
    try:
        names = [entry.name for entry in jobs_dir.iterdir()]
    except OSError:
        return
    job_ids = {int(name) for name in names if name.isascii() and name.isdigit()}
    finished: list[int] = []
    if job_ids:
        async with get_sql_session() as session:
            rows = await session.execute(
                select(Job.id).where(col(Job.id).in_(job_ids), col(Job.status).in_(TERMINAL_JOB_STATUSES))
            )
            finished = [row[0] for row in rows]
    removing = {name for name in names if name.startswith(".") and name.endswith(_REMOVING)}
    for job_id in finished:
        name = f".{job_id}{_REMOVING}"
        # Already gone (another worker took it), or an earlier removal of this job is stuck.
        with suppress(OSError):
            (jobs_dir / str(job_id)).rename(jobs_dir / name)
            removing.add(name)
    for name in sorted(removing - warned):
        folder = jobs_dir / name
        await asyncio.to_thread(shutil.rmtree, folder, True)
        if folder.exists():
            warned.add(name)
            logger.warning(
                "Job cache %s was not removed; run the worker as root or task images as the worker's uid", folder
            )


async def _sweep_forever(interval: float) -> None:
    warned: set[str] = set()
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
