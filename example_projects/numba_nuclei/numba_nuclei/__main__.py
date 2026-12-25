"""Entry point for ``python -m numba_nuclei``: register the job with default params.

A running execution worker picks it up; ``numba_nuclei.sh`` starts the
workers and runs the job in one step.
"""

import asyncio

from . import numba_nuclei


async def main() -> None:
    created = await numba_nuclei()
    print(f"Registered job: {created.name} (ID: {created.id})")


if __name__ == "__main__":
    asyncio.run(main())
