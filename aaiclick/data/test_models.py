"""Tests for ``ColumnInfo`` / ``Schema`` JSON round-tripping.

The full ``ObjectDetail`` API surface is exercised by
``aaiclick/server/routers/test_objects.py`` and
``aaiclick/internal_api/test_objects.py``.
"""

from .models import ColumnInfo, QueryStats, Schema


def test_schema_round_trip():
    schema = Schema(
        columns={
            "title": ColumnInfo(type="String"),
            "votes": ColumnInfo(type="Int64", array=1),
        },
        order_by="(title)",
        engine="MergeTree",
    )
    restored = Schema.model_validate_json(schema.model_dump_json())
    assert restored == schema


def test_column_info_positional_type():
    """Historical dataclass call sites use positional ``type=``."""
    info = ColumnInfo("Int64", nullable=True)
    assert info.type == "Int64"
    assert info.nullable is True


# req: object, read, stats fields, http
# req: deploy, modes, query stats
def test_query_stats_from_http_summary():
    """Pure function: the clickhouse-connect summary mapping is the HTTP column of the field table."""
    summary = {
        "read_rows": "10",
        "read_bytes": "80",
        "elapsed_ns": "2500000000",
        "result_rows": "4",
        "written_rows": "4",
        "written_bytes": "32",
    }
    assert QueryStats.from_clickhouse_summary(summary) == QueryStats(
        read_rows=10, read_bytes=80, elapsed_s=2.5, result_rows=4, written_rows=4, written_bytes=32
    )
