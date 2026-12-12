"""
aaiclick.data.object.nearest - Object.nearest() implementation.

See docs/designs/nearest.md — "Execution".

One ``INSERT … SELECT``: cross join, keep the ``k`` smallest distances per
query row with ``groupArraySortedIf(k)``, then ``ARRAY JOIN`` them back into
rows. The ``|Q| × |R|`` pairs are never stored.
"""

from __future__ import annotations

from typing import Literal

from aaiclick.snowflake import get_snowflake_id

from ..models import AAI_ID_COLUMN, ColumnInfo, IngestQueryInfo, Schema
from ..scope import NamedScope
from ..sql_utils import quote_identifier
from .emit import emit_result
from .join import JoinKeys, SuffixesArg, build_join_schema

METRIC_COSINE = "cosine"
METRIC_L2 = "l2"
NearestMetric = Literal["cosine", "l2"]
METRIC_FUNCTIONS: dict[str, str] = {METRIC_COSINE: "cosineDistance", METRIC_L2: "L2Distance"}

RANK_COLUMN = "rank"
DISTANCE_COLUMN = "distance"
VECTOR_ELEMENT_TYPES = ("Float32", "Float64")
# groupArraySorted rejects a larger limit.
MAX_K = 16_777_215

_ROW_ID = "__aai_row"


def _payload_columns(columns: dict[str, ColumnInfo], on: str, side: str) -> dict[str, ColumnInfo]:
    """Validate the vector column and return the columns carried into the result."""
    col = columns.get(on)
    if col is None:
        raise ValueError(f"nearest: vector column {on!r} not found in {side} columns {sorted(columns)}")
    if col.array != 1 or col.nullable or col.type not in VECTOR_ELEMENT_TYPES:
        raise ValueError(f"nearest: {side} column {on!r} must be Array(Float32) or Array(Float64), got {col.ch_type()}")
    return {name: info for name, info in columns.items() if name not in (on, AAI_ID_COLUMN)}


def build_nearest_schema(
    left_cols: dict[str, ColumnInfo],
    right_cols: dict[str, ColumnInfo],
    suffixes: SuffixesArg,
):
    """Result schema: carried columns as ``join(how="cross")``, then ``rank`` and ``distance``."""
    for reserved in (RANK_COLUMN, DISTANCE_COLUMN):
        if reserved in left_cols or reserved in right_cols:
            raise ValueError(f"nearest: result column {reserved!r} collides with a source column; rename it first")
    try:
        jschema = build_join_schema(left_cols, right_cols, JoinKeys(left=[], right=[]), "cross", suffixes)
    except ValueError as e:
        raise ValueError(str(e).replace("join:", "nearest:", 1)) from None
    columns = {
        **jschema.schema.columns,
        RANK_COLUMN: ColumnInfo("UInt32"),
        DISTANCE_COLUMN: ColumnInfo("Float64"),
    }
    return jschema._replace(schema=Schema(fieldtype=jschema.schema.fieldtype, columns=columns))


def _nearest_select(left_source: str, right_source: str, *, jschema, on: str, k: int, metric: str, skip_self: bool):
    """SELECT producing one row per (query row, neighbour)."""
    on_q = quote_identifier(on)
    dist = f"CAST({METRIC_FUNCTIONS[metric]}(l.{on_q}, r.{on_q}) AS Float64) AS __d"
    carried_right = "".join(f", r.{quote_identifier(src)}" for src, _ in jschema.right_projection)
    inner_left = "".join(
        f", any(l.{quote_identifier(src)}) AS __l{i}" for i, (src, _) in enumerate(jschema.left_projection)
    )
    where = f"notEmpty(l.{on_q}) AND notEmpty(r.{on_q})"
    if skip_self:
        where += f" AND l.{_ROW_ID} != r.{_ROW_ID}"
    inner = (
        f"SELECT l.{_ROW_ID} AS __q{inner_left}, "
        # Ties at the k-th place resolve on the carried right columns, so the result is deterministic.
        f"groupArraySortedIf({k})(tuple({dist}{carried_right}), NOT isNaN(__d)) AS __top "
        f"FROM {left_source} AS l CROSS JOIN {right_source} AS r WHERE {where} GROUP BY l.{_ROW_ID}"
    )
    outer = [f"__l{i} AS {quote_identifier(out)}" for i, (_, out) in enumerate(jschema.left_projection)]
    outer += [
        f"tupleElement(__n, {i + 2}) AS {quote_identifier(out)}" for i, (_, out) in enumerate(jschema.right_projection)
    ]
    outer += [f"__rank AS {RANK_COLUMN}", f"tupleElement(__n, 1) AS {DISTANCE_COLUMN}"]
    return f"SELECT {', '.join(outer)} FROM ({inner}) ARRAY JOIN __top AS __n, arrayEnumerate(__top) AS __rank"


async def nearest_objects_db(
    query: IngestQueryInfo,
    other: IngestQueryInfo | None,
    *,
    on: str,
    k: int,
    metric: NearestMetric,
    suffixes: SuffixesArg,
    ch_client,
    name: str | None = None,
    scope: NamedScope | None = None,
):
    """Materialize the ``k`` nearest rows of ``other`` (or of ``query`` itself) per query row."""
    if metric not in METRIC_FUNCTIONS:
        raise ValueError(f"nearest: unknown metric={metric!r}; expected one of {sorted(METRIC_FUNCTIONS)}")
    if isinstance(k, bool) or not isinstance(k, int) or not 1 <= k <= MAX_K:
        raise ValueError(f"nearest: k must be an integer between 1 and {MAX_K}, got {k!r}")

    left_cols = _payload_columns(query.columns, on, "query")
    if other is None:
        right_cols = left_cols
        suffixes = True if suffixes is None else suffixes
    else:
        right_cols = _payload_columns(other.columns, on, "other")
    jschema = build_nearest_schema(left_cols, right_cols, suffixes)
    oplog_kwargs = {
        "left": query.base_table,
        "right": (other or query).base_table,
        "on": on,
        "k": str(k),
        "metric": metric,
    }
    emit = {
        "insert_cols": ", ".join(map(quote_identifier, jschema.schema.columns)),
        "name": name,
        "scope": scope,
        "oplog_op": "nearest",
        "oplog_kwargs": oplog_kwargs,
    }
    numbered = f"(SELECT *, rowNumberInAllBlocks() AS {_ROW_ID} FROM {query.source})"

    if other is not None:
        select = _nearest_select(numbered, other.source, jschema=jschema, on=on, k=k, metric=metric, skip_self=False)
        return await emit_result(jschema.schema, select, ch_client, **emit)

    # Self search reads the query rows twice; Memory tables have no row id stable
    # across two reads, so number them once into a temp table both sides share.
    temp = f"tmp_{get_snowflake_id()}"
    try:
        await ch_client.command(f"CREATE TABLE {temp} ENGINE = Memory AS {numbered[1:-1]}")
        select = _nearest_select(temp, temp, jschema=jschema, on=on, k=k, metric=metric, skip_self=True)
        logged = _nearest_select(numbered, numbered, jschema=jschema, on=on, k=k, metric=metric, skip_self=True)
        return await emit_result(jschema.schema, select, ch_client, oplog_sql=logged, **emit)
    finally:
        await ch_client.command(f"DROP TABLE IF EXISTS {temp}")
