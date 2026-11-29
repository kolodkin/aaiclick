"""``webServer`` entry for the browser e2e suite (``playwright.config.ts``).

Resets the run's root, creates the sandbox remote, seeds the viewer fixtures in
local mode, then execs uvicorn so Playwright's stop signal reaches the server
itself. The config sets ``AAICLICK_LOCAL_ROOT`` and ``AAICLICK_SANDBOX`` for
this process and the test workers alike, so ``seed.py`` calls from specs write
to the database this server reads.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

from aaiclick.backend import is_local
from aaiclick.testing import init_bare_repo

SEED = Path(__file__).with_name("seed.py")
# The only place this script may wipe: run by hand with a real root exported
# (``~/.aaiclick``), the reset below would delete that store.
SCRATCH = Path(__file__).resolve().parents[2] / "tmp"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    port = parser.parse_args().port

    # A fresh root per run: assertions about which jobs exist are only honest
    # if a previous run's local rows are not still there.
    root = Path(os.environ["AAICLICK_LOCAL_ROOT"]).resolve()
    if not root.is_relative_to(SCRATCH):
        sys.exit(f"serve.py: refusing to reset AAICLICK_LOCAL_ROOT={root}: not under {SCRATCH}")
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    init_bare_repo(Path(os.environ["AAICLICK_SANDBOX"]))

    # chdb's session holds a per-process file lock, so the seed runs in its own
    # process and must exit before the server takes the lock.
    if is_local():
        subprocess.run([sys.executable, str(SEED), "viewer"], check=True)

    server = ["uvicorn", "aaiclick.server.app:app", "--port", str(port), "--log-level", "warning"]
    os.execvp(sys.executable, [sys.executable, "-m", *server])


if __name__ == "__main__":
    main()
