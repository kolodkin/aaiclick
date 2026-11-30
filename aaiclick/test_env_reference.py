"""The environment-variable reference lists every variable the package reads.

See docs/user_guide/environment.md.
"""

from __future__ import annotations

import re
from pathlib import Path

PACKAGE = Path(__file__).resolve().parent
REFERENCE = PACKAGE.parent / "docs/user_guide/environment.md"

# Not settings a user provides: a Python constant, a Docker build-arg, the token
# the worker hands its own git helper, and the test suite's switches.
NOT_SETTINGS = {"AAICLICK_TYPE", "AAICLICK_VERSION", "AAICLICK_GIT_TOKEN", "AAICLICK_GC_LEAK_CHECK"}
TEST_PREFIXES = ("AAICLICK_E2E_", "AAICLICK_TEST_")


# req: user_guide/environment/env-reference
def test_reference_lists_every_variable_the_package_reads():
    names: set[str] = set()
    for source in PACKAGE.rglob("*.py"):
        if not source.name.startswith("test_"):
            names.update(re.findall(r"(?<![A-Z_])AAICLICK_[A-Z0-9_]*[A-Z0-9]", source.read_text()))
    page = REFERENCE.read_text()
    assert {n for n in names - NOT_SETTINGS if not n.startswith(TEST_PREFIXES) and n not in page} == set()
