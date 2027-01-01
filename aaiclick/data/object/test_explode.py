"""
Tests for Object.explode() — ARRAY JOIN flattening to rows.
"""

import pytest

from aaiclick import create_object_from_value
from aaiclick.data.models import Computed
from aaiclick.data.object import View

# =============================================================================
# Basic explode + data()
# =============================================================================


# req: object, view, explode, rows
async def test_explode_single_column_data(ctx):
    """Exploding a single Array column returns each element as its own row."""
    obj = await create_object_from_value(
        [
            {"user": "Alice", "tags": ["python", "rust"]},
            {"user": "Bob", "tags": ["python", "go"]},
        ]
    )
    flat = obj.explode("tags")
    assert isinstance(flat, View)
    result = await flat.data()
    assert result["user"] == ["Alice", "Alice", "Bob", "Bob"]
    assert result["tags"] == ["python", "rust", "python", "go"]


# req: object, view, explode, type
async def test_explode_schema_type_change(ctx):
    """Exploded column changes from Array(T) to T in the materialized schema."""
    obj = await create_object_from_value(
        [
            {"user": "Alice", "scores": [90, 85]},
        ]
    )
    columns = (await obj.explode("scores").copy()).schema.columns
    assert columns["scores"].array == 0
    assert columns["scores"].type == "Int64"
    # Non-exploded column unchanged
    assert columns["user"].array == 0
    assert columns["user"].type == "String"


# =============================================================================
# Explode + aggregation
# =============================================================================


# req: object, view, explode, aggregation
async def test_explode_unique(ctx):
    """Explode + unique() deduplicates array elements across rows."""
    obj = await create_object_from_value(
        [
            {"user": "Alice", "tags": ["python", "rust"]},
            {"user": "Bob", "tags": ["python", "go"]},
        ]
    )
    flat = obj.explode("tags")
    unique_tags = await flat["tags"].unique()
    result = sorted(await unique_tags.array())
    assert result == ["go", "python", "rust"]


# req: object, view, explode, aggregation
async def test_explode_group_by_count(ctx):
    """Explode + group_by + count aggregates per-element frequency."""
    obj = await create_object_from_value(
        [
            {"user": "Alice", "tags": ["python", "rust"]},
            {"user": "Bob", "tags": ["python", "go"]},
        ]
    )
    flat = obj.explode("tags")
    tag_counts = await flat.group_by("tags").count()
    result = await tag_counts.data()
    counts = dict(zip(result["tags"], result["_count"], strict=False))
    assert counts["python"] == 2
    assert counts["rust"] == 1
    assert counts["go"] == 1


# req: object, view, explode, aggregation
async def test_explode_scalar_max(ctx):
    """Explode + max() returns the max over all array elements."""
    obj = await create_object_from_value(
        [
            {"user": "Alice", "scores": [90, 85]},
            {"user": "Bob", "scores": [70, 95]},
        ]
    )
    result_obj = await obj.explode("scores")["scores"].max()
    assert await result_obj.array() == [95]


# req: object, view, explode, aggregation
async def test_explode_scalar_sum(ctx):
    """Explode + sum() sums all array elements across all rows."""
    obj = await create_object_from_value(
        [
            {"user": "Alice", "vals": [1, 2]},
            {"user": "Bob", "vals": [3, 4]},
        ]
    )
    result_obj = await obj.explode("vals")["vals"].sum()
    assert await result_obj.array() == [10]


# =============================================================================
# Multi-column explode (zip, not cartesian)
# =============================================================================


# req: object, view, explode, zip
async def test_explode_multi_column_zip(ctx):
    """Exploding multiple columns zips them (not a cartesian product)."""
    obj = await create_object_from_value(
        [
            {"user": "Alice", "tags": ["python", "rust"], "scores": [90, 85]},
            {"user": "Bob", "tags": ["python", "go"], "scores": [70, 95]},
        ]
    )
    flat = obj.explode("tags", "scores")
    result = await flat.data()
    # 2 rows per user = 4 total rows
    assert len(result["user"]) == 4
    assert len(result["tags"]) == 4
    assert len(result["scores"]) == 4
    # Verify zip pairing: find Alice's entries
    pairs = list(zip(result["user"], result["tags"], result["scores"], strict=False))
    alice_pairs = [(t, s) for u, t, s in pairs if u == "Alice"]
    assert sorted(alice_pairs) == [("python", 90), ("rust", 85)]


# =============================================================================
# LEFT explode
# =============================================================================


# req: object, view, explode, left
async def test_left_explode_preserves_empty_arrays(ctx):
    """LEFT ARRAY JOIN keeps rows with empty arrays.

    For non-nullable String columns, ClickHouse emits '' (empty string)
    rather than NULL for empty-array rows.
    """
    obj = await create_object_from_value(
        [
            {"user": "Alice", "tags": ["python"]},
            {"user": "Bob", "tags": []},
        ]
    )
    flat = obj.explode("tags", left=True)
    result = await flat.data()
    assert "Alice" in result["user"]
    assert "Bob" in result["user"]
    # Bob's tags entry is the type default for String: empty string
    bob_idx = result["user"].index("Bob")
    assert result["tags"][bob_idx] == ""


# req: object, view, explode, empty
async def test_default_explode_drops_empty_arrays(ctx):
    """Default ARRAY JOIN (non-left) drops rows with empty arrays."""
    obj = await create_object_from_value(
        [
            {"user": "Alice", "tags": ["python"]},
            {"user": "Bob", "tags": []},
        ]
    )
    flat = obj.explode("tags")
    result = await flat.data()
    assert "Bob" not in result["user"]
    assert "Alice" in result["user"]


# =============================================================================
# Chained operations on exploded view
# =============================================================================


# req: object, view, explode, where
async def test_explode_chained_where(ctx):
    """Explode followed by where() correctly filters exploded rows."""
    obj = await create_object_from_value(
        [
            {"user": "Alice", "tags": ["python", "rust"]},
            {"user": "Bob", "tags": ["java", "go"]},
        ]
    )
    flat = obj.explode("tags").where("user = 'Alice'")
    result = await flat.data()
    assert sorted(result["tags"]) == ["python", "rust"]
    assert all(u == "Alice" for u in result["user"])


# req: object, view, explode, copy
async def test_explode_materialized_copy(ctx):
    """copy() on an exploded view creates a real table with new IDs."""
    obj = await create_object_from_value(
        [
            {"user": "Alice", "tags": ["python", "rust"]},
            {"user": "Bob", "tags": ["go"]},
        ]
    )
    flat = obj.explode("tags")
    materialized = await flat.copy()
    result = await materialized.data()
    assert len(result["user"]) == 3
    assert sorted(result["tags"]) == ["go", "python", "rust"]


# req: object, view, explode
@pytest.mark.parametrize(
    "value, field",
    [
        pytest.param([{"id": 1, "tags": ["a", "b"]}, {"id": 2, "tags": ["c"]}], "tags", id="selected-field"),
        pytest.param([{"value": ["a", "b"]}, {"value": ["c"]}], None, id="value-column"),
    ],
)
async def test_explode_array_value_column(ctx, value, field):
    """An array column read as plain values explodes under its own name."""
    obj = await create_object_from_value(value)
    source = obj if field is None else obj[field]
    assert sorted(await source.explode(field or "value").array()) == ["a", "b", "c"]


# req: object, view, explode, copy
async def test_explode_selected_field_copy_type(ctx):
    """copy() on explode + field selection produces correct scalar type, not Array."""
    obj = await create_object_from_value(
        [
            {"user": "Alice", "tags": ["python", "rust"]},
            {"user": "Bob", "tags": ["go"]},
        ]
    )
    materialized = await obj.explode("tags")["tags"].copy()
    result = await materialized.array()
    assert sorted(result) == ["go", "python", "rust"]
    # Schema should be String (scalar), not Array(String)
    assert materialized.schema.columns["tags"].array == 0


# =============================================================================
# Validation errors
# =============================================================================


# req: object, view, explode, invalid
@pytest.mark.parametrize(
    "value, columns, match",
    [
        # explode() needs a dict Object, not an array/scalar one
        pytest.param([1, 2, 3], ("value",), "not an Array type", id="non-dict-object"),
        pytest.param([{"x": [1, 2]}], (), "at least one column", id="no-columns"),
        pytest.param([{"x": [1, 2]}], ("nonexistent",), "does not exist", id="nonexistent-column"),
        pytest.param([{"x": [1, 2], "y": "hello"}], ("y",), "not an Array type", id="non-array-column"),
    ],
)
async def test_explode_invalid_raises(ctx, value, columns, match):
    """explode() raises ValueError on invalid targets or column arguments."""
    obj = await create_object_from_value(value)
    with pytest.raises(ValueError, match=match):
        obj.explode(*columns)


# =============================================================================
# Explode computed columns (with_columns + explode)
# =============================================================================


# req: object, view, explode, computed
async def test_explode_computed_column(ctx):
    """with_columns(Computed array) + explode() produces one row per element."""
    obj = await create_object_from_value(
        [
            {"csv": "a,b,c", "n": 1},
            {"csv": "d,e", "n": 2},
        ]
    )
    exploded = obj.with_columns({"parts": Computed("Array(String)", "splitByChar(',', csv)")}).explode("parts")
    result = await exploded.data()
    assert sorted(result["parts"]) == ["a", "b", "c", "d", "e"]
    assert len(result["parts"]) == 5


# req: object, view, explode, computed
async def test_explode_computed_column_copy(ctx):
    """copy() on a with_columns + explode view materializes individual elements."""
    obj = await create_object_from_value(
        [
            {"csv": "Drama,Comedy", "id": "tt001"},
            {"csv": "Action", "id": "tt002"},
        ]
    )
    materialized = (
        await obj.with_columns({"genre": Computed("Array(String)", "splitByChar(',', csv)")}).explode("genre").copy()
    )

    result = await materialized.data()
    assert sorted(result["genre"]) == ["Action", "Comedy", "Drama"]
    assert len(result["genre"]) == 3
    # genre should be scalar String, not Array
    assert materialized.schema.columns["genre"].array == 0


async def test_explode_computed_column_keeps_column_order(ctx):
    """An exploded computed column declared before a non-exploded one keeps
    its own values — data() maps result columns in declaration order."""
    obj = await create_object_from_value({"csv": ["a,b", "c"], "n": [1, 2]})
    view = obj.with_columns(
        {
            "parts": Computed("Array(String)", "splitByChar(',', csv)"),
            "n10": Computed("Int64", "n * 10"),
        }
    ).explode("parts")

    result = await view.data()

    assert sorted(zip(result["parts"], result["n10"], strict=True)) == [("a", 10), ("b", 10), ("c", 20)]


async def test_exploded_fields_combine_on_same_view(ctx):
    """Two fields of one exploded View pair per exploded row."""
    obj = await create_object_from_value({"x": [1, 2], "arr": [[1, 2], [3]]})
    v = obj.explode("arr")

    assert sorted(await (v["arr"] + v["x"]).array()) == [2, 3, 5]
