"""
Parametrized tests for concat operations across different data types.

Tests array concatenation with objects, scalar values, and list values.
"""

import pytest

from aaiclick import create_object_from_value, delete_persistent_object
from aaiclick.data.models import Computed

THRESHOLD = 1e-5


# =============================================================================
# Basic Array Concat Tests
# =============================================================================


# req: object, concat, source, object
# req: object, concat, all rows
@pytest.mark.parametrize(
    "array_a,array_b,expected_result",
    [
        pytest.param([1, 2, 3], [4, 5, 6], [1, 2, 3, 4, 5, 6], id="int"),
        pytest.param([1.5, 2.5], [3.5, 4.5, 5.5], [1.5, 2.5, 3.5, 4.5, 5.5], id="float"),
        pytest.param(["hello", "world"], ["foo", "bar", "baz"], ["hello", "world", "foo", "bar", "baz"], id="str"),
    ],
)
async def test_array_concat(ctx, array_a, array_b, expected_result):
    """Same-type concat preserves every row from both sides."""
    obj_a = await create_object_from_value(array_a)
    obj_b = await create_object_from_value(array_b)

    result = await obj_a.concat(obj_b)
    data = await result.array()

    assert sorted(data) == pytest.approx(sorted(expected_result), abs=THRESHOLD)


# =============================================================================
# Concat with Scalar Value Tests
# =============================================================================


# req: object, concat, source, scalar
@pytest.mark.parametrize(
    "array,scalar_value,expected_result",
    [
        pytest.param([1, 2, 3], 42, [1, 2, 3, 42], id="int"),
        pytest.param([1.5, 2.5], 3.5, [1.5, 2.5, 3.5], id="float"),
        pytest.param(["hello", "world"], "test", ["hello", "world", "test"], id="str"),
    ],
)
async def test_array_concat_with_scalar_value(ctx, array, scalar_value, expected_result):
    """Test concatenating array with scalar value."""
    obj = await create_object_from_value(array)

    result = await obj.concat(scalar_value)
    data = await result.array()

    assert sorted(data) == pytest.approx(sorted(expected_result), abs=THRESHOLD)


# =============================================================================
# Concat with List Value Tests
# =============================================================================


# req: object, concat, source, list
@pytest.mark.parametrize(
    "array,list_value,expected_result",
    [
        pytest.param([1, 2, 3], [4, 5, 6], [1, 2, 3, 4, 5, 6], id="int"),
        pytest.param([1.5, 2.5], [3.5, 4.5], [1.5, 2.5, 3.5, 4.5], id="float"),
        pytest.param(["hello"], ["world", "test"], ["hello", "world", "test"], id="str"),
        # Concatenating an empty list returns the same data
        pytest.param([1, 2, 3], [], [1, 2, 3], id="empty-list"),
    ],
)
async def test_array_concat_with_list_value(ctx, array, list_value, expected_result):
    """Concat with a list value: the union of self and the value, order undefined."""
    obj = await create_object_from_value(array)

    result = await obj.concat(list_value)
    data = await result.array()

    assert sorted(data) == pytest.approx(sorted(expected_result), abs=THRESHOLD)


# =============================================================================
# Scalar Concat Failure Tests
# =============================================================================


# req: object, concat, source, list
async def test_concat_to_one_value(ctx):
    """An Object created from one value takes more rows like any other."""
    obj = await create_object_from_value(42)
    result = await obj.concat([1, 2])
    assert sorted(await result.array()) == [1, 2, 42]


# =============================================================================
# Multi-Argument Concat Tests (*args)
# =============================================================================


# req: object, concat, source, many
async def test_array_concat_mixed_types(ctx):
    """Test concatenating with mixed argument types (objects, scalars, lists)."""
    obj = await create_object_from_value([1, 2])

    result = await obj.concat(3, 4, [5, 6])
    data = await result.array()

    assert sorted(data) == [1, 2, 3, 4, 5, 6]


# req: object, concat, source, many
async def test_array_concat_many_arguments(ctx):
    """Test concatenating many objects (4+) to verify variadic support."""
    obj_a = await create_object_from_value([1, 2])
    others = [await create_object_from_value([v]) for v in [3, 4, 5, 6]]

    result = await obj_a.concat(*others)
    data = await result.array()

    assert sorted(data) == [1, 2, 3, 4, 5, 6]


# =============================================================================
# View Concat Tests
# =============================================================================


# req: object, concat, source, view
async def test_concat_view_with_where(ctx):
    """Concat a WHERE-filtered view."""
    obj_a = await create_object_from_value([1, 2, 3])
    obj_b = await create_object_from_value([10, 20, 30, 40])

    result = await obj_a.concat(obj_b.where("value > 25"))
    data = await result.array()

    assert sorted(data) == [1, 2, 3, 30, 40]


# req: object, concat, source, view
async def test_concat_view_with_limit(ctx):
    """Concat a LIMIT-constrained view."""
    obj_a = await create_object_from_value([1, 2])
    obj_b = await create_object_from_value([10, 20, 30])

    result = await obj_a.concat(obj_b.view(limit=2))
    data = await result.array()

    assert len(data) == 4
    assert 1 in data and 2 in data


# req: object, concat, source, view
async def test_concat_view_field_selection(ctx):
    """Concat a single-field view from a dict Object."""
    obj_a = await create_object_from_value([1, 2])
    obj_b = await create_object_from_value(
        {
            "x": [10, 20],
            "y": [100, 200],
        }
    )

    result = await obj_a.concat(obj_b["x"])
    data = await result.array()

    assert sorted(data) == [1, 2, 10, 20]


# req: object, concat, source, view
async def test_concat_view_with_computed_columns(ctx):
    """Concat a view with computed columns."""
    obj_a = await create_object_from_value(
        {
            "name": ["alice"],
            "active": [1],
        }
    )
    obj_b = await create_object_from_value(
        {
            "name": ["bob", "carol"],
        }
    )

    result = await obj_a.concat(
        obj_b.with_columns(
            {
                "active": Computed("UInt8", "1"),
            }
        )
    )
    data = await result.data()

    assert sorted(data["name"]) == ["alice", "bob", "carol"]
    assert data["active"] == [1, 1, 1]


# req: object, concat, source, view
async def test_concat_view_with_offset(ctx):
    """Concat a view with OFFSET."""
    obj_a = await create_object_from_value([1, 2])
    obj_b = await create_object_from_value([10, 20, 30])

    result = await obj_a.concat(obj_b.view(offset=1))
    data = await result.array()

    assert sorted(data) == [1, 2, 20, 30]


# req: object, concat, source, view
async def test_concat_view_with_order_by(ctx):
    """Concat a view with ORDER BY + LIMIT picks specific rows."""
    obj_a = await create_object_from_value([100])
    obj_b = await create_object_from_value([30, 10, 20])

    result = await obj_a.concat(obj_b.view(order_by="value ASC", limit=2))
    data = await result.array()

    assert sorted(data) == [10, 20, 100]


# req: object, concat, source, view
async def test_concat_view_chained_where(ctx):
    """Concat a view with chained WHERE conditions."""
    obj_a = await create_object_from_value([1])
    obj_b = await create_object_from_value([5, 10, 15, 20, 25])

    result = await obj_a.concat(obj_b.where("value > 5").where("value < 25"))
    data = await result.array()

    assert sorted(data) == [1, 10, 15, 20]


async def test_concat_of_dicts_is_dict(ctx):
    """concat of two dict Objects keeps the named columns, so ``data()`` returns a dict of arrays."""
    a = await create_object_from_value({"id": ["A1"], "score": [10.0]})
    b = await create_object_from_value({"id": ["B1", "B2"], "score": [20.0, 30.0]})

    result = await a.concat(b)
    data = await result.data()
    assert isinstance(data, dict)
    assert sorted(data["id"]) == ["A1", "B1", "B2"]
    assert sorted(data["score"]) == [10.0, 20.0, 30.0]


# req: object, scope, eager name, concat
async def test_concat_with_name_global_scope(ctx):
    """concat(name=..., scope='global') routes through the named-table path."""
    a = await create_object_from_value([1, 2])
    b = await create_object_from_value([3, 4])

    result = await a.concat(b, name="concat_named_global", scope="global")
    try:
        assert result.table == "p_concat_named_global"
        assert sorted(await result.array()) == [1, 2, 3, 4]
    finally:
        await delete_persistent_object("concat_named_global", scope="global")


# req: object, scope, eager name, concat
async def test_concat_with_name_temp_scope(ctx):
    """concat(name=...) defaults to temp_named scope (t_<name>_<id>)."""
    a = await create_object_from_value([1, 2])
    b = await create_object_from_value([3, 4])

    result = await a.concat(b, name="concat_named_temp")

    assert result.table.startswith("t_concat_named_temp_")
    assert sorted(await result.array()) == [1, 2, 3, 4]


# =============================================================================
# Dot-notation column names (nested-dict ingest)
# =============================================================================


async def test_concat_nested_dot_column(ctx):
    """concat() builds its own CAST list — dotted names must be quoted there too."""
    left = await create_object_from_value([{"a": 1, "m": {"x": 10}}])
    right = await create_object_from_value([{"a": 2, "m": {"x": 20}}])

    result = await left.concat(right)

    data = await result.data()
    assert sorted(zip(data["a"], data["m"], strict=True), key=lambda r: r[0]) == [(1, {"x": 10}), (2, {"x": 20})]


# =============================================================================
# Concat Tests with Mixed Types
# =============================================================================


# req: object, concat, types
@pytest.mark.parametrize(
    "arr_a,arr_b",
    [
        pytest.param([1, 2, 3], [4.5, 5.5, 6.5], id="int-float"),
        pytest.param([1.5, 2.5, 3.5], [4, 5, 6], id="float-int"),
        pytest.param([1, 2, 3], ["a", "b", "c"], id="int-str"),
    ],
)
async def test_mixed_type_concat_fails(ctx, arr_a, arr_b):
    """Concatenating incompatible types raises a type error."""
    a = await create_object_from_value(arr_a, aai_id=True)
    b = await create_object_from_value(arr_b, aai_id=True)

    with pytest.raises(ValueError, match="incompatible type"):
        await a.concat(b)


# req: object, concat, columns
async def test_concat_different_column_names_fails(ctx):
    a = await create_object_from_value({"x": [1], "y": [2]})
    b = await create_object_from_value({"x": [3], "z": [4]})

    with pytest.raises(ValueError, match=r"has columns \['x', 'z'\], expected \['x', 'y'\]"):
        await a.concat(b)


# =============================================================================
# Argument order: self first, then args left-to-right
# =============================================================================


async def test_multiple_concat_keeps_all_rows(ctx):
    """Chained concat keeps every row at each step; order is undefined."""
    obj1 = await create_object_from_value([1, 2])
    obj2 = await create_object_from_value([3, 4])
    obj3 = await create_object_from_value([5, 6])

    result = await obj1.concat(obj2)
    result = await result.concat(obj3)
    data = await result.array()
    assert sorted(data) == [1, 2, 3, 4, 5, 6]


# req: object, concat, all rows
async def test_concat_multi_arg_row_set(ctx):
    """Multi-arg concat keeps every row; order is undefined (concat is a union)."""
    obj1 = await create_object_from_value([1, 2])
    obj2 = await create_object_from_value([3, 4])
    obj3 = await create_object_from_value([5, 6])

    result = await obj3.concat(obj1, obj2)
    data = await result.array()
    assert sorted(data) == [1, 2, 3, 4, 5, 6]


# req: object, concat, same source
async def test_concat_same_source_twice_preserves_all_rows(ctx):
    """Concatenating the same source twice produces the full row set."""
    obj = await create_object_from_value([1, 2])

    result = await obj.concat(obj)
    data = await result.array()
    assert sorted(data) == [1, 1, 2, 2]


# req: object, concat, aai id
async def test_concat_copies_aai_id_reads_in_creation_order(ctx):
    """concat copies source aai_id values, so reads follow id (creation) order,
    not argument order — concat is a union, not an orderer."""
    obj_a = await create_object_from_value([1, 2], aai_id=True)
    obj_b = await create_object_from_value([3, 4], aai_id=True)

    result = await obj_b.concat(obj_a)
    assert await result.array() == [1, 2, 3, 4]


# req: object, concat, one column
@pytest.mark.parametrize("target", [[7], {"n": [7]}], ids=["list", "dict"])
async def test_concat_pairs_one_column_with_one_column(ctx, target):
    """A picked column fits a list or another one-column Object, whatever the names."""
    obj = await create_object_from_value(target)
    source = await create_object_from_value({"x": [1, 2], "y": [3, 4]})
    result = await obj.concat(source["x"])
    assert sorted(await result.array()) == [1, 2, 7]
    assert result.schema.columns.keys() == obj.schema.columns.keys()
