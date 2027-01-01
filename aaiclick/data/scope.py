"""
aaiclick.data.scope - Object scope helpers (table-name prefix scheme).

Four scopes share one table-name prefix convention:

- ``"temp"``       → ``t_<id>``                   — lifetime: context/task
- ``"temp_named"`` → ``t_<name>_<id>``            — lifetime: context/task (named)
- ``"job"``        → ``j_<job_id>_<name>``        — lifetime: owning job's TTL
- ``"global"``     → ``p_<name>``                — lifetime: forever (user-managed)

Prefix matching is cheap and works both in Python and in SQL cleanup queries.
"""

from __future__ import annotations

import re
from typing import Literal
from uuid import UUID

SCOPE_TEMP = "temp"
SCOPE_TEMP_NAMED = "temp_named"
SCOPE_JOB = "job"
SCOPE_GLOBAL = "global"

ObjectScope = Literal["temp", "temp_named", "job", "global"]
NamedScope = Literal["temp_named", "job", "global"]
PersistentScope = Literal["job", "global"]

GLOBAL_PREFIX = "p_"
JOB_PREFIX = "j_"
TEMP_PREFIX = "t_"
JOB_ID_LEN = 32
JOB_SCOPED_RE = re.compile(rf"^{JOB_PREFIX}[0-9a-f]{{{JOB_ID_LEN}}}_")
# ``\d+``: tables created before temp names carried UUIDs.
TEMP_NAMED_RE = re.compile(rf"^{TEMP_PREFIX}[a-zA-Z_][a-zA-Z0-9_]*_(?:[0-9a-f]{{{JOB_ID_LEN}}}|\d+)$")


def scope_of(table_name: str) -> ObjectScope:
    """Return the scope implied by a table name's prefix."""
    if table_name.startswith(GLOBAL_PREFIX):
        return SCOPE_GLOBAL
    if JOB_SCOPED_RE.match(table_name):
        return SCOPE_JOB
    if TEMP_NAMED_RE.match(table_name):
        return SCOPE_TEMP_NAMED
    return SCOPE_TEMP


def is_persistent_table(table_name: str) -> bool:
    """True for tables that survive context/task exit (``p_*`` and ``j_<id>_*``)."""
    return scope_of(table_name) in (SCOPE_JOB, SCOPE_GLOBAL)


def name_from_table(table_name: str) -> str:
    """Strip the scope prefix to recover the user-visible name.

    - ``p_<name>``                → ``<name>``
    - ``j_<job_id>_<name>``       → ``<name>``
    - ``t_<name>_<id>``           → ``<name>``
    - ``t_<id>`` (unnamed)        → the table name itself
    """
    scope = scope_of(table_name)
    if scope == SCOPE_GLOBAL:
        return table_name[len(GLOBAL_PREFIX) :]
    if scope == SCOPE_JOB:
        return table_name.split("_", 2)[2]
    if scope == SCOPE_TEMP_NAMED:
        return table_name[len(TEMP_PREFIX) :].rsplit("_", 1)[0]
    return table_name


def job_table_prefix(job_id: UUID) -> str:
    """What every table name of the job starts with. Hex, not dashed: table
    names reach SQL unquoted."""
    return f"{JOB_PREFIX}{job_id.hex}_"


def job_id_of(table_name: str) -> UUID | None:
    """The job a ``j_<job_id>_*`` table belongs to; ``None`` for any other table."""
    if not JOB_SCOPED_RE.match(table_name):
        return None
    return UUID(table_name[len(JOB_PREFIX) : len(JOB_PREFIX) + JOB_ID_LEN])


def make_scoped_table_name(
    scope: NamedScope,
    name: str,
    job_id: UUID | None = None,
    temp_id: UUID | None = None,
) -> str:
    """Build the full CH table name for a scoped named object.

    Args:
        scope: ``"temp_named"``, ``"job"``, or ``"global"``.
        name: Validated persistent name (without prefix).
        job_id: Required when ``scope="job"``.
        temp_id: Required when ``scope="temp_named"``.
    """
    if scope == SCOPE_GLOBAL:
        return f"{GLOBAL_PREFIX}{name}"
    if scope == SCOPE_TEMP_NAMED:
        if temp_id is None:
            raise ValueError("scope='temp_named' requires a temp_id")
        return f"{TEMP_PREFIX}{name}_{temp_id.hex}"
    if job_id is None:
        raise ValueError(
            "scope='job' requires a job_id; create_object_from_value(scope='job') "
            "must run inside orch_context()/task_scope(). Use scope='global' outside orch."
        )
    return f"{job_table_prefix(job_id)}{name}"
