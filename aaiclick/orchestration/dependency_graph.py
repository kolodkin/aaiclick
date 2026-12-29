"""Successor resolution over the dependency graph.

The scheduler understands four dependency edge shapes: task→task, task→group,
group→task and group→group. A grouped task inherits the edges leaving its
group, and a group target stands for every one of its member tasks. This
module is the one place the scheduler's rule is written in Python;
``DEPENDENCY_WHERE`` in ``execution/db_handler.py`` encodes the same rule in the
predecessor direction, inside the atomic claim statement. The job graph view
mirrors it in ``graph.py`` (``_member_edges``) — change all three together.
"""

from typing import NamedTuple
from uuid import UUID

from sqlalchemy import Uuid, text
from sqlalchemy.ext.asyncio import AsyncSession

from .models import DEPENDENCY_TASK, DependencyType
from .sql_utils import batched, in_clause


class EdgeTarget(NamedTuple):
    """The ``next`` end of a dependency row: a task, or a group standing for its members."""

    id: UUID
    type: DependencyType


async def successor_edges(session: AsyncSession, task_ids: set[UUID]) -> set[EdgeTarget]:
    """Targets of the edges leaving ``task_ids`` and the groups they belong to, unexpanded.

    A group target stays the group, so an edge copied onto another source
    covers the members the group has when a consumer is claimed, including
    members added after the copy.
    """
    targets: set[EdgeTarget] = set()
    for batch in batched(sorted(task_ids)):
        ph, params = in_clause(batch, "t")
        edges = await session.execute(
            text(
                f"SELECT next_id, next_type FROM dependencies "
                f"WHERE (previous_type = 'task' AND previous_id IN ({ph})) "
                f"OR (previous_type = 'group' AND previous_id IN "
                f"(SELECT group_id FROM tasks WHERE id IN ({ph}) AND group_id IS NOT NULL))"
            ).columns(next_id=Uuid),
            params,
        )
        targets.update(EdgeTarget(next_id, next_type) for next_id, next_type in edges)
    return targets


async def successor_task_ids(session: AsyncSession, task_ids: set[UUID]) -> set[UUID]:
    """Task ids one dependency hop downstream of ``task_ids``.

    ``successor_edges`` with group targets expanded to their members. The
    result never contains a task from ``task_ids``: parallel siblings are not
    downstream of one another.
    """
    successors: set[UUID] = set()
    group_ids: set[UUID] = set()
    for target in await successor_edges(session, task_ids):
        (successors if target.type == DEPENDENCY_TASK else group_ids).add(target.id)
    for batch in batched(sorted(group_ids)):
        gph, gparams = in_clause(batch, "g")
        members = await session.execute(
            text(f"SELECT id FROM tasks WHERE group_id IN ({gph})").columns(id=Uuid), gparams
        )
        successors.update(row[0] for row in members)
    return successors - task_ids
