"""Entry point for ``python -m eurosat_landcover`` — run the job inline (local mode).

Accepts ``--params '<JSON object>'`` to override pipeline kwargs, e.g.
``--params '{"train_per_class": 400, "infer_tiles": "all"}'``.
"""

import argparse
import asyncio
import json
import sys

from aaiclick.orchestration import ajob_test

from . import eurosat_landcover_pipeline

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        prog="python -m eurosat_landcover", description="Run the EuroSAT land-cover job inline."
    )
    parser.add_argument(
        "--params", default="{}", help="JSON object of pipeline kwargs, e.g. '{\"train_per_class\": 400}'"
    )
    job = asyncio.run(ajob_test(eurosat_landcover_pipeline, **json.loads(parser.parse_args().params)))
    sys.exit(0 if job.status == "COMPLETED" else 1)
