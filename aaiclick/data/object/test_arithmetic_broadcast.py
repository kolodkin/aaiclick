"""
Tests for broadcast operators.

Verifies that a Python scalar or a one-row Object, on either side of an
operator, applies to every row of the other operand.
"""

import operator

import pytest

from aaiclick import create_object, create_object_from_value
from aaiclick.data.models import ColumnInfo, Schema

THRESHOLD = 1e-5


# =============================================================================
# Object <op> Python scalar (obj + 5, arr * 2, etc.)
# =============================================================================


# req: object, operators, scalar right
@pytest.mark.parametrize(
    "obj_val,scalar,op,expected",
    [
        pytest.param(10, 5, operator.add, [15], id="scalar-add"),
        pytest.param(10, 3, operator.sub, [7], id="scalar-sub"),
        pytest.param(10, 3, operator.mul, [30], id="scalar-mul"),
        pytest.param(10.0, 4.0, operator.truediv, [2.5], id="scalar-div"),
        pytest.param(10, 3, operator.floordiv, [3], id="scalar-floordiv"),
        pytest.param(10, 3, operator.mod, [1], id="scalar-mod"),
        pytest.param(2.0, 3.0, operator.pow, [8.0], id="scalar-pow"),
        pytest.param([1, 2, 3], 10, operator.add, [11, 12, 13], id="array-add"),
        pytest.param([10, 20, 30], 5, operator.sub, [5, 15, 25], id="array-sub"),
        pytest.param([1, 2, 3], 10, operator.mul, [10, 20, 30], id="array-mul"),
        pytest.param([10.0, 20.0, 30.0], 10.0, operator.truediv, [1.0, 2.0, 3.0], id="array-div"),
        pytest.param([10, 25, 30], 7, operator.floordiv, [1, 3, 4], id="array-floordiv"),
        pytest.param([10, 25, 30], 7, operator.mod, [3, 4, 2], id="array-mod"),
        pytest.param([2.0, 3.0, 4.0], 2.0, operator.pow, [4.0, 9.0, 16.0], id="array-pow"),
    ],
)
async def test_obj_op_scalar(ctx, obj_val, scalar, op, expected):
    """Scalar or array Object <op> Python scalar (broadcast)."""
    obj = await create_object_from_value(obj_val, aai_id=True)

    result = op(obj, scalar)

    assert await result.array() == pytest.approx(expected, abs=THRESHOLD)


# =============================================================================
# Python scalar <op> Object (5 + obj, 2 * arr, etc.) — reverse operators
# =============================================================================


# req: object, operators, scalar left
@pytest.mark.parametrize(
    "scalar,obj_val,op,expected",
    [
        pytest.param(5, 10, operator.add, [15], id="scalar-radd"),
        pytest.param(20, 7, operator.sub, [13], id="scalar-rsub"),
        pytest.param(3, 10, operator.mul, [30], id="scalar-rmul"),
        pytest.param(10.0, 4.0, operator.truediv, [2.5], id="scalar-rtruediv"),
        pytest.param(10, 3, operator.floordiv, [3], id="scalar-rfloordiv"),
        pytest.param(10, 3, operator.mod, [1], id="scalar-rmod"),
        pytest.param(2.0, 3.0, operator.pow, [8.0], id="scalar-rpow"),
        pytest.param(10, [1, 2, 3], operator.add, [11, 12, 13], id="array-radd"),
        pytest.param(100, [10, 20, 30], operator.sub, [90, 80, 70], id="array-rsub"),
        pytest.param(10, [1, 2, 3], operator.mul, [10, 20, 30], id="array-rmul"),
        pytest.param(100.0, [10.0, 20.0, 50.0], operator.truediv, [10.0, 5.0, 2.0], id="array-rtruediv"),
        pytest.param(100, [7, 13, 33], operator.floordiv, [14, 7, 3], id="array-rfloordiv"),
        pytest.param(10, [3, 4, 7], operator.mod, [1, 2, 3], id="array-rmod"),
        pytest.param(2.0, [1.0, 2.0, 3.0], operator.pow, [2.0, 4.0, 8.0], id="array-rpow"),
    ],
)
async def test_scalar_op_obj(ctx, scalar, obj_val, op, expected):
    """Python scalar <op> scalar or array Object (reverse operators)."""
    obj = await create_object_from_value(obj_val, aai_id=True)

    result = op(scalar, obj)

    assert await result.array() == pytest.approx(expected, abs=THRESHOLD)


# =============================================================================
# Chained operations mixing scalars and Objects
# =============================================================================


async def test_chained_scalar_broadcast(ctx):
    """Test chained operations with scalar broadcast: (arr * 2) + 10."""
    obj = await create_object_from_value([1, 2, 3], aai_id=True)
    result = (obj * 2) + 10
    data = await result.array()
    assert data == [12, 14, 16]


async def test_normalize_with_scalar_broadcast(ctx):
    """Test normalization pattern: arr / sum."""
    obj = await create_object_from_value([2.0, 4.0, 6.0, 8.0], aai_id=True)
    total = await obj.sum()
    normalized = obj / total
    assert await normalized.array() == pytest.approx([0.1, 0.2, 0.3, 0.4], abs=THRESHOLD)


async def test_scalar_sub_is_noncommutative(ctx):
    """Test that scalar - obj != obj - scalar (order matters)."""
    obj = await create_object_from_value([10, 20, 30], aai_id=True)

    forward = obj - 5
    reverse = 5 - obj

    forward_data = await forward.array()
    reverse_data = await reverse.array()

    assert forward_data == [5, 15, 25]
    assert reverse_data == [-5, -15, -25]


async def test_scalar_div_is_noncommutative(ctx):
    """Test that scalar / obj != obj / scalar (order matters)."""
    obj = await create_object_from_value([2.0, 4.0, 5.0], aai_id=True)

    forward = obj / 10.0
    reverse = 10.0 / obj

    forward_data = await forward.array()
    reverse_data = await reverse.array()

    assert forward_data == pytest.approx([0.2, 0.4, 0.5], abs=THRESHOLD)
    assert reverse_data == pytest.approx([5.0, 2.5, 2.0], abs=THRESHOLD)


# =============================================================================
# Cross-table operator contract: both sides must be View(order_by=...)
# =============================================================================


async def test_cross_table_add_without_views_raises(ctx):
    """Binary elementwise op on array Objects from different sources raises."""
    a = await create_object_from_value([1, 2, 3])
    b = await create_object_from_value([10, 20, 30])
    with pytest.raises(TypeError, match="explicit row order"):
        await (a + b)


async def test_cross_table_add_with_one_view_raises(ctx):
    """Left-only (or right-only) View(order_by=...) is not enough."""
    a = await create_object_from_value([1, 2, 3])
    b = await create_object_from_value([10, 20, 30])
    a_view = a.view(order_by="value")
    with pytest.raises(TypeError, match="explicit row order"):
        await (a_view + b)


async def test_cross_table_add_with_two_views_succeeds(ctx):
    """Both sides as View(order_by=...) satisfies the contract."""
    a = await create_object_from_value([1, 2, 3], aai_id=True)
    b = await create_object_from_value([10, 20, 30], aai_id=True)
    result = a.view(order_by="value") + b.view(order_by="value")
    assert sorted(await result.array(order_by="value")) == [11, 22, 33]


async def test_same_table_add_no_views_still_works(ctx):
    """Same-table fast path skips the contract check."""
    a = await create_object_from_value([1, 2, 3], aai_id=True)
    result = a + a
    assert sorted(await result.array(order_by="value")) == [2, 4, 6]


# =============================================================================
# One-row operand <op> Object
# =============================================================================


# req: object, order, broadcast
# req: object, broadcast, right
# req: object, broadcast, left
# req: object, broadcast, view
# req: object, broadcast, methods
@pytest.mark.parametrize(
    "build, expected",
    [
        pytest.param(lambda a: a - a.mean(), [-10.0, 0.0, 10.0], id="right"),
        pytest.param(lambda a: a.max() - a, [20, 10, 0], id="left"),
        pytest.param(lambda a: a + 1, [11, 21, 31], id="python-scalar"),
        pytest.param(lambda a: a * [2], [20, 40, 60], id="one-item-list"),
        pytest.param(lambda a: a + a.where("value = 20"), [30, 40, 50], id="view-right"),
        pytest.param(lambda a: a.where("value = 20") - a, [10, 0, -10], id="view-left"),
        pytest.param(lambda a: a.view(order_by="value") - a.min(), [0, 10, 20], id="ordered-view"),
        pytest.param(lambda a: a.sum() / a.count(), [20.0], id="both-one-row"),
        pytest.param(lambda a: a.array_map(a.max(), "-"), [-20, -10, 0], id="array-map-right"),
        pytest.param(lambda a: a.max().array_map(a, "-"), [20, 10, 0], id="array-map-left"),
        pytest.param(lambda a: a.coalesce(a.max()), [10, 20, 30], id="coalesce"),
    ],
)
async def test_one_row_operand_broadcasts(ctx, build, expected):
    a = await create_object_from_value([10, 20, 30])
    assert sorted(await build(a).array()) == sorted(expected)


# req: object, broadcast, column names
async def test_broadcast_between_columns_of_different_names(ctx):
    orders = await create_object_from_value({"price": [10, 20], "qty": [1, 2]})
    rates = await create_object_from_value({"country": ["US", "DE"], "tax": [0.5, 0.25]})
    result = orders["price"] * rates.where("country = 'US'")["tax"]
    assert sorted(await result.array()) == [5.0, 10.0]


# req: object, broadcast, empty
@pytest.mark.parametrize("op", [operator.add, lambda a, b: b + a], ids=["right", "left"])
async def test_empty_operand_does_not_broadcast(ctx, op):
    a = await create_object_from_value([1, 2, 3])
    with pytest.raises(TypeError, match="explicit row order"):
        await op(a, a.where("value > 9"))


async def test_broadcast_keeps_aai_id_of_the_rows(ctx):
    """The result carries the many-row side's ``aai_id``, never the one row's repeated."""
    rows = await create_object_from_value([10, 20, 30], aai_id=True)
    one = await create_object_from_value([1], aai_id=True)
    for result in (await (rows + one), await (one + rows)):
        ids = await result.ch_client.query(f"SELECT value, aai_id FROM {result.table} ORDER BY value")
        source = await rows.ch_client.query(f"SELECT value + 1, aai_id FROM {rows.table} ORDER BY value")
        assert ids.result_rows == source.result_rows


async def test_broadcast_leaves_out_aai_id_only_the_one_row_has(ctx):
    rows = await create_object_from_value([10, 20, 30])
    one = await create_object_from_value([1], aai_id=True)
    for result in (await (rows + one), await (one + rows)):
        assert list(result.schema.columns) == ["value"]
        assert sorted(await result.array()) == [11, 21, 31]


async def test_coalesce_falls_back_to_one_row(ctx):
    obj = await create_object(Schema(columns={"value": ColumnInfo("Int64", nullable=True)}))
    await obj.ch_client.command(f"INSERT INTO {obj.table} (value) VALUES (1), (NULL), (3)")
    assert sorted(await obj.coalesce(obj.max()).array()) == [1, 3, 3]
