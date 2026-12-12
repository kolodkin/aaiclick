"""Entry point for ``python -m eurosat_landcover``: register the job with default params.

A running execution worker picks it up; ``eurosat_landcover.sh`` starts the
workers and runs the job in one step.
"""

import asyncio

from . import eurosat_landcover_pipeline


async def main() -> None:
    created = await eurosat_landcover_pipeline()
    print(f"Registered job: {created.name} (ID: {created.id})")


if __name__ == "__main__":
    asyncio.run(main())
