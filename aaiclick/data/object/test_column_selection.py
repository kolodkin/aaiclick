"""
Tests for dict selector feature - selecting fields from dict Objects.

This module tests the __getitem__ syntax for selecting columns from dict Objects
and the copy() method for materializing Views as array Objects.
"""

import pytest

from aaiclick import View, create_object_from_value

# =============================================================================
# Basic Dict Selector Tests
# =============================================================================


# req: object, view, select, one
async def test_dict_selector_basic(ctx):
    """Test basic dict field selection with __getitem__."""
    obj = await create_object_from_value({"param1": [1, 2, 3], "param2": [4, 5, 6]}, aai_id=True)

    view = obj["param1"]

    assert isinstance(view, View)
    assert view.selected_fields == ["param1"]
    assert view.is_single_field


# req: object, view, select, one
@pytest.mark.parametrize(
    "value, field, expected",
    [
        pytest.param({"param1": [10, 20, 30], "param2": [40, 50, 60]}, "param1", [10, 20, 30], id="first-field"),
        pytest.param({"param1": [10, 20, 30], "param2": [40, 50, 60]}, "param2", [40, 50, 60], id="second-field"),
        # Single element arrays
        pytest.param({"a": [42], "b": [100]}, "a", [42], id="single-element"),
        # Selector preserves original (unsorted) array order
        pytest.param(
            {"letters": ["z", "a", "m", "b"], "numbers": [4, 1, 3, 2]},
            "letters",
            ["z", "a", "m", "b"],
            id="preserves-order",
        ),
    ],
)
async def test_dict_selector_data(ctx, value, field, expected):
    """Test that selecting a field returns the correct data."""
    obj = await create_object_from_value(value, aai_id=True)

    view = obj[field]
    data = await view.array()

    assert data == expected


async def test_dict_selector_multiple_fields(ctx):
    """Test selecting different fields from the same dict."""
    obj = await create_object_from_value({"x": [1, 2, 3], "y": [10, 20, 30], "z": [100, 200, 300]}, aai_id=True)

    view_x = obj["x"]
    view_y = obj["y"]
    view_z = obj["z"]

    assert await view_x.array() == [1, 2, 3]
    assert await view_y.array() == [10, 20, 30]
    assert await view_z.array() == [100, 200, 300]


# =============================================================================
# Operator Tests with Dict Selector
# =============================================================================


async def test_dict_selector_add(ctx):
    """Test addition operator with dict selector views."""
    obj_a = await create_object_from_value({"x": [1, 2, 3], "y": [10, 20, 30]}, aai_id=True)
    obj_b = await create_object_from_value({"x": [100, 200, 300], "y": [1000, 2000, 3000]}, aai_id=True)

    view_a = obj_a["x"]
    view_b = obj_b["x"]

    result = view_a + view_b
    data = await result.array()

    assert data == [101, 202, 303]


async def test_dict_selector_multiply(ctx):
    """Test multiplication operator with dict selector views."""
    obj = await create_object_from_value({"prices": [10, 20, 30], "qty": [2, 3, 4]}, aai_id=True)

    prices = obj["prices"]
    qty = obj["qty"]

    result = prices * qty
    data = await result.array()

    assert data == [20, 60, 120]


async def test_dict_selector_with_array_object(ctx):
    """Test operation between dict selector view and array object."""
    dict_obj = await create_object_from_value({"values": [10, 20, 30]}, aai_id=True)
    array_obj = await create_object_from_value([1, 2, 3], aai_id=True)

    view = dict_obj["values"]
    result = view + array_obj
    data = await result.array()

    assert data == [11, 22, 33]


# =============================================================================
# Aggregation Tests with Dict Selector
# =============================================================================


async def test_dict_selector_sum(ctx):
    """Test sum aggregation on dict selector view."""
    obj = await create_object_from_value({"numbers": [1, 2, 3, 4, 5]}, aai_id=True)

    view = obj["numbers"]
    result = await view.sum()

    assert await result.array() == [15]


async def test_dict_selector_mean(ctx):
    """Test mean aggregation on dict selector view."""
    obj = await create_object_from_value({"numbers": [10, 20, 30, 40]}, aai_id=True)

    view = obj["numbers"]
    result = await view.mean()

    assert await result.array() == [25.0]


async def test_dict_selector_min_max(ctx):
    """Test min/max aggregation on dict selector view."""
    obj = await create_object_from_value({"values": [5, 2, 8, 1, 9]}, aai_id=True)

    view = obj["values"]

    min_result = await view.min()
    max_result = await view.max()

    assert await min_result.array() == [1]
    assert await max_result.array() == [9]


# =============================================================================
# View Repr Tests
# =============================================================================


async def test_dict_selector_repr(ctx):
    """Test that View repr includes selected_fields."""
    obj = await create_object_from_value({"param1": [1, 2, 3]}, aai_id=True)

    view = obj["param1"]

    repr_str = repr(view)
    assert "selected_fields=['param1']" in repr_str


# =============================================================================
# Multi-Field Selector Tests
# =============================================================================


# req: object, view, select, many
async def test_multi_field_selector_basic(ctx):
    """Test multi-field selection with list syntax."""
    obj = await create_object_from_value({"x": [1, 2, 3], "y": [4, 5, 6], "z": [7, 8, 9]}, aai_id=True)

    view = obj[["x", "y"]]

    assert isinstance(view, View)
    assert view.selected_fields == ["x", "y"]
    assert not view.is_single_field


# req: object, view, select, many
async def test_multi_field_selector_data(ctx):
    """Test that multi-field selector returns dict with selected columns."""
    obj = await create_object_from_value({"x": [1, 2, 3], "y": [4, 5, 6], "z": [7, 8, 9]}, aai_id=True)

    view = obj[["x", "z"]]
    data = await view.data()

    assert data == {"x": [1, 2, 3], "z": [7, 8, 9]}


async def test_multi_field_selector_repr(ctx):
    """Test that View repr includes selected_fields."""
    obj = await create_object_from_value({"x": [1], "y": [2]}, aai_id=True)

    view = obj[["x", "y"]]

    repr_str = repr(view)
    assert "selected_fields=" in repr_str
    assert "'x'" in repr_str
    assert "'y'" in repr_str


async def test_multi_field_selector_schema(ctx):
    """Test that ViewSchema includes selected_fields."""
    obj = await create_object_from_value({"x": [1, 2], "y": [3, 4], "z": [5, 6]}, aai_id=True)

    view = obj[["x", "z"]]
    schema = view.schema

    assert schema.selected_fields == ["x", "z"]


# req: object, view, select, one, name
async def test_picked_column_keeps_its_name(ctx):
    """A View that picks a column names it the same in every result; ``value`` also works in SQL."""
    picked = (await create_object_from_value({"x": [3, 1, 2], "y": [4, 5, 6]}))["x"]
    assert list(await picked.data()) == ["x"]
    assert list((await picked.result()).column_names) == ["x"]
    assert list((await picked.copy()).schema.columns) == ["x"]
    for name in ("x", "value"):
        assert await picked.view(where=f"{name} > 1", order_by=name).array() == [2, 3]
