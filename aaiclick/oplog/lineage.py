"""
aaiclick.oplog.lineage - Oplog graph traversal (backward and forward lineage).

See docs/architecture/lineage.md — "Tool Result Types".
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field

from aaiclick.backend import internal_table
from aaiclick.data.object_context.ch_client import _ch_client_var, create_ch_client, get_ch_client
from aaiclick.data.scope import GLOBAL_PREFIX, JOB_PREFIX, TEMP_PREFIX
from aaiclick.data.sql_utils import quote_sql_literal

LineageDirection = Literal["backward", "forward"]
DEFAULT_MAX_DEPTH = 10

NodeKind = Literal["input", "intermediate", "target"]


def _to_dict(kwargs_raw: Any) -> dict[str, str]:
    """Normalize kwargs from ClickHouse Map column.

    chdb returns Map(String, String) as a list of (key, value) tuples;
    clickhouse-connect returns a dict. Accept both.
    """
    if isinstance(kwargs_raw, dict):
        return kwargs_raw
    return dict(kwargs_raw)


def _row_to_oplog_node(row: tuple) -> OplogNode:
    """Build an OplogNode from a raw operation_log row tuple.

    The query must select these 6 columns in order:
    result_table, operation, kwargs, sql_template, task_id, job_id.
    """
    (result_table, operation, kwargs_raw, sql_template, task_id, job_id) = row
    return OplogNode(
        table=result_table,
        operation=operation,
        kwargs=_to_dict(kwargs_raw),
        sql_template=sql_template,
        task_id=task_id,
        job_id=job_id,
    )


class OplogNode(BaseModel):
    table: str
    operation: str
    kwargs: dict[str, str]
    sql_template: str | None = None
    task_id: UUID | None = None
    job_id: UUID | None = None


class OplogEdge(BaseModel):
    source: str
    target: str
    operation: str


class GraphNode(BaseModel):
    """One table of a lineage graph with its kind and liveness.

    ``operation`` is ``None`` for a table the graph only reads.
    """

    table: str
    kind: NodeKind
    operation: str | None = None
    live: bool
    task_id: UUID | None = None
    job_id: UUID | None = None


_TABLE_PREFIXES = (GLOBAL_PREFIX, JOB_PREFIX, TEMP_PREFIX)


def source_tables(node: OplogNode) -> list[str]:
    """The kwarg values of ``node`` that name tables; parameters (``how``, key lists) are skipped."""
    # shortcut: a join key column literally named p_*/j_*/t_* passes too; match the full name shapes if that bites
    return [v for v in node.kwargs.values() if v.startswith(_TABLE_PREFIXES)]


class OplogGraph(BaseModel):
    nodes: list[OplogNode] = Field(default_factory=list)
    edges: list[OplogEdge] = Field(default_factory=list)

    @property
    def produced(self) -> set[str]:
        """Tables a node of the graph produced."""
        return {n.table for n in self.nodes}

    @property
    def sources(self) -> set[str]:
        """Tables a node of the graph read (its table-shaped kwarg values)."""
        return {src for n in self.nodes for src in source_tables(n)}

    @property
    def tables(self) -> set[str]:
        """Every table in the graph, produced or read."""
        return self.produced | self.sources

    def node_kinds(self) -> dict[str, NodeKind]:
        """Label every table as input / intermediate / target.

        A target is produced here and never read; an input is read but never
        produced here, or persistent (``p_*``) — always queryable, whatever
        made it; the rest are intermediate.
        """
        produced, sources = self.produced, self.sources
        kinds: dict[str, NodeKind] = {}
        for table in produced | sources:
            if table in produced and table not in sources:
                kinds[table] = "target"
            elif table not in produced or table.startswith(GLOBAL_PREFIX):
                kinds[table] = "input"
            else:
                kinds[table] = "intermediate"
        return kinds

    def graph_nodes(self, alive: dict[str, bool]) -> list[GraphNode]:
        """One ``GraphNode`` per table, sorted by name; ``alive`` says which still exist."""
        kinds = self.node_kinds()
        by_table = {n.table: n for n in self.nodes}
        nodes: list[GraphNode] = []
        for table in sorted(kinds):
            node = by_table.get(table)
            nodes.append(
                GraphNode(
                    table=table,
                    kind=kinds[table],
                    operation=node.operation if node else None,
                    live=alive.get(table, False),
                    task_id=node.task_id if node else None,
                    job_id=node.job_id if node else None,
                )
            )
        return nodes


@asynccontextmanager
async def lineage_context() -> AsyncIterator[None]:
    """Async context manager for lineage queries.

    Sets up a ClickHouse client for querying the operation log.
    Intended to be used after object_context exits:

        async with object_context(oplog=True):
            ...

        async with lineage_context():
            graph = await oplog_subgraph(table, direction="backward")
    """
    ch_client = await create_ch_client()
    token = _ch_client_var.set(ch_client)
    try:
        yield
    finally:
        _ch_client_var.reset(token)
        await ch_client.close()


async def backward_oplog(
    table: str,
    max_depth: int = DEFAULT_MAX_DEPTH,
) -> list[OplogNode]:
    """Trace all upstream operations that produced `table`.

    Uses WITH RECURSIVE for a single SQL round-trip. A `visited` array
    guards against revisiting nodes in diamond-shaped lineage graphs.
    """
    ch_client = get_ch_client()
    result = await ch_client.query(f"""
        WITH RECURSIVE upstream AS (
            SELECT result_table, operation, kwargs,
                   sql_template, task_id, job_id,
                   0 AS depth, [result_table] AS visited
            FROM {internal_table("operation_log")}
            WHERE result_table = {quote_sql_literal(table)}

            UNION ALL

            SELECT ol.result_table, ol.operation, ol.kwargs,
                   ol.sql_template, ol.task_id, ol.job_id,
                   u.depth + 1, arrayConcat(u.visited, [ol.result_table])
            FROM upstream u
            INNER JOIN {internal_table("operation_log")} ol
                ON hasAny(mapValues(u.kwargs), [ol.result_table])
            WHERE u.depth < {max_depth}
              AND NOT has(u.visited, ol.result_table)
        )
        SELECT DISTINCT result_table, operation, kwargs,
               sql_template, task_id, job_id
        FROM upstream
    """)

    return [_row_to_oplog_node(row) for row in result.result_rows]


async def forward_oplog(
    table: str,
    max_depth: int = DEFAULT_MAX_DEPTH,
) -> list[OplogNode]:
    """Trace all downstream operations that consumed `table`, including the seed."""
    ch_client = get_ch_client()
    visited: set[str] = set()
    nodes: list[OplogNode] = []

    seed = await ch_client.query(f"""
        SELECT result_table, operation, kwargs,
               sql_template, task_id, job_id
        FROM {internal_table("operation_log")}
        WHERE result_table = {quote_sql_literal(table)}
        LIMIT 1
    """)
    for row in seed.result_rows:
        node = _row_to_oplog_node(row)
        visited.add(node.table)
        nodes.append(node)

    frontier = [table]
    for _ in range(max_depth):
        if not frontier:
            break

        placeholders = ", ".join(quote_sql_literal(t) for t in frontier)
        result = await ch_client.query(f"""
            SELECT result_table, operation, kwargs,
                   sql_template, task_id, job_id
            FROM {internal_table("operation_log")}
            WHERE arrayExists(v -> v IN ({placeholders}), mapValues(kwargs))
            ORDER BY created_at ASC
        """)

        next_frontier: list[str] = []
        for row in result.result_rows:
            node = _row_to_oplog_node(row)
            if node.table in visited:
                continue
            visited.add(node.table)
            nodes.append(node)
            next_frontier.append(node.table)

        frontier = next_frontier

    return nodes


async def oplog_subgraph(
    table: str,
    direction: LineageDirection = "backward",
    max_depth: int = DEFAULT_MAX_DEPTH,
) -> OplogGraph:
    """Return the lineage of ``table`` as an ``OplogGraph``."""
    if direction == "backward":
        nodes = await backward_oplog(table, max_depth)
    elif direction == "forward":
        nodes = await forward_oplog(table, max_depth)
    else:
        raise ValueError(f"direction must be 'backward' or 'forward', got '{direction}'")

    edges: list[OplogEdge] = []
    for node in nodes:
        for src in source_tables(node):
            edges.append(OplogEdge(source=src, target=node.table, operation=node.operation))

    return OplogGraph(nodes=nodes, edges=edges)
