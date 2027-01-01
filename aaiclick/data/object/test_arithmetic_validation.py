"""Tests for operand length validation in array-array binary operations.

Most happy-path operator tests live in ``test_arithmetic_parametrized.py``
and rely on ``aai_id=True`` for implicit pair ordering. This module
focuses on the **without-aai_id** path: views built from a base Object
with ``order_by="value"`` (or filtered with ``where``/``limit``) and the
length-mismatch errors they trigger.
"""

import pytest

from aaiclick import create_object_from_value
from aaiclick.data.object_context import get_ch_client
from aaiclick.testing import list_ch_tables


async def test_array_array_same_length(ctx):
    """Same-length arrays produce correct results when ordered by value."""
    a = await create_object_from_value([1, 2, 3])
    b = await create_object_from_value([10, 20, 30])
    result = a.view(order_by="value") + b.view(order_by="value")
    assert sorted(await result.array(order_by="value")) == [11, 22, 33]


async def test_array_array_length_mismatch_raises(ctx):
    """Different-length arrays raise ValueError when the lazy plan is awaited
    (validation runs at materialize time, not at the ``+``)."""
    a = await create_object_from_value([1, 2, 3])
    b = await create_object_from_value([10, 20, 30, 40])
    with pytest.raises(ValueError, match="Operand length mismatch"):
        await (a.view(order_by="value") + b.view(order_by="value"))


async def test_array_array_length_mismatch_left_longer(ctx):
    """Left operand longer than right raises ValueError on await."""
    a = await create_object_from_value([1, 2, 3, 4, 5])
    b = await create_object_from_value([10, 20])
    with pytest.raises(ValueError, match="left has 5 .* right has 2"):
        await (a.view(order_by="value") - b.view(order_by="value"))


async def test_view_length_mismatch_raises(ctx):
    """Views with different filtered lengths raise ValueError on await."""
    a = await create_object_from_value([1, 2, 3, 4, 5])
    b = await create_object_from_value([10, 20, 30, 40, 50])
    view_a = a.view(where="value <= 3", order_by="value")  # 3 elements
    view_b = b.view(where="value <= 20", order_by="value")  # 2 elements
    with pytest.raises(ValueError, match="Operand length mismatch"):
        await (view_a + view_b)


async def test_failed_join_insert_drops_temp_table(ctx):
    """A failing INSERT into the join temp table does not leak the table."""
    a = await create_object_from_value([1, 2, 3])
    b = await create_object_from_value([10, 20, 30])
    with pytest.raises(Exception, match="boom"):
        await (a.view(order_by="value") + b.view(where="throwIf(value > 10, 'boom') = 0", order_by="value"))
    assert not {t for t in await list_ch_tables(get_ch_client()) if t.startswith("tmp_")}


async def test_view_same_length_works(ctx):
    """Views with same filtered length produce correct results."""
    a = await create_object_from_value([1, 2, 3, 4, 5])
    b = await create_object_from_value([10, 20, 30, 40, 50])
    view_a = a.view(where="value >= 3", order_by="value")  # [3, 4, 5]
    view_b = b.view(limit=3, order_by="value")  # [10, 20, 30]
    result = view_a + view_b
    assert sorted(await result.array(order_by="value")) == [13, 24, 35]


async def test_coalesce_length_mismatch_raises(ctx):
    """Coalesce with different-length arrays raises ValueError."""
    a = await create_object_from_value([1, 2, 3])
    b = await create_object_from_value([10, 20])
    with pytest.raises(ValueError, match="Operand length mismatch"):
        await a.view(order_by="value").coalesce(b.view(order_by="value"))


async def test_object_view_length_mismatch_raises(ctx):
    """View + View with different lengths raises ValueError on await."""
    a = await create_object_from_value([1, 2, 3, 4, 5])
    b = await create_object_from_value([10, 20, 30, 40, 50])
    view_a = a.view(order_by="value")
    view_b = b.view(where="value <= 30", order_by="value")  # [10, 20, 30]
    with pytest.raises(ValueError, match="left has 5 .* right has 3"):
        await (view_a + view_b)


async def test_view_object_length_mismatch_raises(ctx):
    """Two Views with different filtered lengths raise ValueError on await."""
    a = await create_object_from_value([1, 2, 3, 4, 5])
    b = await create_object_from_value([10, 20])
    view_a = a.view(where="value >= 3", order_by="value")  # [3, 4, 5]
    view_b = b.view(order_by="value")
    with pytest.raises(ValueError, match="left has 3 .* right has 2"):
        await (view_a + view_b)


async def test_object_view_same_length_works(ctx):
    """View + View with same length produces correct results.

    aai_id is the more natural choice when no value-based slicing is
    needed, so ``view_b`` keeps the explicit ``limit=3, order_by="value"``
    only because the test is about value-ordered slicing.
    """
    a = await create_object_from_value([1, 2, 3], aai_id=True)
    b = await create_object_from_value([10, 20, 30, 40, 50])
    view_b = b.view(limit=3, order_by="value")  # [10, 20, 30]
    result = a + view_b
    assert sorted(await result.array(order_by="value")) == [11, 22, 33]


_ONE_COLUMN_OPS = [
    pytest.param(lambda t: t + 1, [2, 3], id="scalar-right"),
    pytest.param(lambda t: 10 - t, [9, 8], id="scalar-left"),
    pytest.param(lambda t: t * t, [1, 4], id="itself"),
    pytest.param(lambda t: t - t.min(), [0, 1], id="broadcast"),
    pytest.param(lambda t: t.sum(), [3], id="sum"),
    pytest.param(lambda t: t.quantile(1), [2.0], id="quantile"),
    pytest.param(lambda t: t.nunique(), [2], id="nunique"),
    pytest.param(lambda t: t.isin([2]), [0, 1], id="isin"),
    pytest.param(lambda t: t.coalesce(0), [1, 2], id="coalesce"),
]


# req: object, operators, one column
@pytest.mark.parametrize("op, expected", _ONE_COLUMN_OPS)
@pytest.mark.parametrize("aai_id", [False, True])
async def test_operators_take_one_column_of_any_name(ctx, op, expected, aai_id):
    table = await create_object_from_value({"x": [1, 2]}, aai_id=aai_id)
    assert sorted(await op(table).array()) == sorted(expected)


# req: object, operators, one column
async def test_operator_keeps_the_type_of_a_named_column(ctx):
    table = await create_object_from_value({"x": [1, 2]})
    assert (await (table + 1)).schema.columns["value"].type == "Int64"


# req: object, operators, one column, several
@pytest.mark.parametrize("op, expected", _ONE_COLUMN_OPS)
async def test_operators_reject_several_columns(ctx, op, expected):
    table = await create_object_from_value({"x": [1, 2], "y": [3, 4]})
    with pytest.raises(ValueError, match="needs one column"):
        op(table)


# req: object, operators, one column, several
async def test_right_operand_needs_one_column(ctx):
    table = await create_object_from_value({"x": [1, 2], "y": [3, 4]})
    with pytest.raises(ValueError, match="needs one column"):
        table["x"] + table


# req: object, operators, one column, counting
async def test_counts_take_several_columns(ctx):
    table = await create_object_from_value({"x": [1, 2], "y": [3, 4]})
    assert await table.count().scalar() == 2
    assert await table.count_if("y > 3").scalar() == 1
