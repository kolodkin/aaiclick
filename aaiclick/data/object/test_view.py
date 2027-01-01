"""
Tests for Object view functionality.
"""

import pytest

from aaiclick import create_object_from_value
from aaiclick.data.models import Computed, LimitBy


# req: object, view, constraints
@pytest.mark.parametrize(
    "value, view_kwargs, expected",
    [
        pytest.param(
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            {"where": "value > 5", "limit": 3},
            [6, 7, 8],
            id="where-limit",
        ),
        pytest.param([10, 20, 30, 40, 50], {"offset": 2, "limit": 2}, [30, 40], id="offset"),
        pytest.param([3, 1, 4, 1, 5], {"order_by": "value DESC", "limit": 3}, [5, 4, 3], id="order-by"),
    ],
)
async def test_view_constraints(ctx, value, view_kwargs, expected):
    """view() applies WHERE, LIMIT, OFFSET and ORDER BY constraints."""
    obj = await create_object_from_value(value, aai_id=True)
    view = obj.view(**view_kwargs)
    assert await view.array() == expected


TEAMS = {"team": ["a", "a", "a", "b", "b", "c"], "score": [1, 5, 3, 4, 2, 6]}


# req: object, view, limit by, order
@pytest.mark.parametrize(
    "view_kwargs, expected",
    [
        pytest.param({"limit": (2, "team")}, [6, 5, 4, 3, 2], id="two-per-team"),
        pytest.param({"limit": LimitBy(1, "team")}, [6, 5, 4], id="named-tuple"),
        pytest.param({"limit": [1, "team"]}, [6, 5, 4], id="list"),
        pytest.param({"limit": (2, "team"), "offset": 1}, [5, 4, 3, 2], id="then-offset"),
        pytest.param({"limit": (1, "team"), "where": "team != 'c'"}, [5, 4], id="where-first"),
    ],
)
async def test_view_limit_by(ctx, view_kwargs, expected):
    """A per-group limit keeps the first n rows of each group in order_by order; offset skips over the result."""
    obj = await create_object_from_value(TEAMS)
    view = obj.view(order_by="score DESC", **view_kwargs)
    assert await view["score"].array() == expected


# req: object, view, limit by, row limit
@pytest.mark.parametrize(
    "read, expected",
    [
        # Lowest score per team is 1, 2, 6; the lowest three overall would be 1, 2, 3.
        pytest.param(lambda v: v.view(limit=3)["score"].array(), [1, 2, 6], id="chained-row-limit"),
        pytest.param(lambda v: v["score"].array(limit=3), [1, 2, 6], id="data-row-limit"),
        pytest.param(lambda v: v.view(offset=1)["score"].array(), [2, 6], id="chained-offset"),
        pytest.param(lambda v: v["score"].array(limit=(2, "team")), [1, 2, 3, 4, 6], id="data-per-group"),
    ],
)
async def test_limit_stacks_on_per_group_cut(ctx, read, expected):
    """A row limit or offset added later applies to the per-group result; a per-group override replaces the cut."""
    obj = await create_object_from_value(TEAMS)
    assert await read(obj.view(order_by="score", limit=(1, "team"))) == expected


# req: object, view, limit by, malformed
async def test_view_limit_rejects_malformed_pair(ctx):
    """A limit that is neither an int nor an (n, expr) pair fails before any SQL runs."""
    obj = await create_object_from_value(TEAMS)
    with pytest.raises(TypeError, match="limit must be"):
        obj.view(limit=("team", 2))


# req: object, view, limit by, kept
@pytest.mark.parametrize(
    "materialize, expected",
    [
        pytest.param(lambda v: v.copy(), [4, 5, 6], id="copy"),
        pytest.param(lambda v: v.concat(v), [4, 4, 5, 5, 6, 6], id="concat"),
        pytest.param(lambda v: v.where("score > 0").copy(), [4, 5, 6], id="chained-view"),
    ],
)
async def test_view_limit_by_survives_materialize(ctx, materialize, expected):
    """copy(), concat() and chained views keep the per-group cut."""
    obj = await create_object_from_value(TEAMS)
    view = obj.view(order_by="score DESC", limit=(1, "team"))
    result = await materialize(view)
    assert sorted(await result["score"].array()) == expected


# req: object, view, no insert
async def test_view_insert_blocked(ctx):
    """Test that insert() is blocked on views."""
    obj = await create_object_from_value([1, 2, 3], aai_id=True)
    view = obj.view(limit=2)
    with pytest.raises(RuntimeError, match="Cannot insert into a view"):
        await view.insert(4)


async def test_view_operator_addition(ctx):
    """Test that operators work with views — length must match."""
    obj_a = await create_object_from_value([10, 20, 30, 40, 50], aai_id=True)
    obj_b = await create_object_from_value([1, 2, 3], aai_id=True)
    view = obj_a.view(where="value > 20")  # [30, 40, 50] — 3 elements
    result = view + obj_b
    data = await result.array()
    assert data == [31, 42, 53]


async def test_view_operator_with_limit(ctx):
    """Test operators with view having LIMIT — length must match."""
    obj_a = await create_object_from_value([100, 200, 300, 400], aai_id=True)
    obj_b = await create_object_from_value([1, 2], aai_id=True)
    view = obj_a.view(limit=2)  # [100, 200] — 2 elements
    result = view * obj_b
    data = await result.array()
    assert data == [100, 400]


async def test_view_both_sides(ctx):
    """Test operators when both operands are views — length must match."""
    obj_a = await create_object_from_value([5, 10, 15, 20, 25], aai_id=True)
    obj_b = await create_object_from_value([1, 2, 3, 4, 5], aai_id=True)
    view_a = obj_a.view(where="value >= 10")  # [10, 15, 20, 25] — 4 elements
    view_b = obj_b.view(limit=4)  # [1, 2, 3, 4] — 4 elements
    result = view_a + view_b
    data = await result.array()
    assert data == [11, 17, 23, 29]


# =============================================================================
# Filtered Views keep their WHERE through column selection and rename
# =============================================================================


# req: object, view, select, keeps where
async def test_view_getitem_preserves_where(ctx):
    """__getitem__ on a filtered View preserves the WHERE clause."""
    obj = await create_object_from_value(
        {
            "category": ["A", "B", "C", "A", "B"],
            "amount": [10, 20, 30, 40, 50],
        },
        aai_id=True,
    )
    filtered = obj.where("amount > 25")
    # Without the fix, ["category"] would create a fresh View losing the WHERE
    col_view = filtered["category"]
    result = await col_view.array()
    assert result == ["C", "A", "B"]


# req: object, view, select, keeps computed
async def test_view_getitem_preserves_computed_columns(ctx):
    """__getitem__ on a View with computed columns preserves them."""
    obj = await create_object_from_value(
        {
            "x": [1, 2, 3, 4, 5],
            "y": [10, 20, 30, 40, 50],
        },
        aai_id=True,
    )
    tagged = obj.with_columns({"big": Computed("UInt8", "y > 25")})
    filtered = tagged.where("big")
    col = filtered["x"]
    result = await col.array()
    assert result == [3, 4, 5]


# req: object, view, computed, same view
async def test_computed_field_combines_with_source_field(ctx):
    """A computed field and a plain field of the same View pair row-for-row."""
    obj = await create_object_from_value({"x": [1, 2], "y": [10, 20]})
    v = obj.with_columns({"d": Computed("Int64", "x * 100")})

    assert await (v["d"] + v["x"]).array() == [101, 202]


async def test_computed_field_with_other_projection_needs_row_order(ctx):
    """A computed field and a field of the un-projected source read different
    projections, so pairing them needs an explicit row order."""
    obj = await create_object_from_value({"x": [1, 2], "y": [10, 20]})
    v = obj.with_columns({"d": Computed("Int64", "x * 100")})

    with pytest.raises(TypeError, match="explicit row order"):
        await (v["d"] + obj["y"])


# req: object, view, rename, keeps where
async def test_view_rename_preserves_where(ctx):
    """rename() on a filtered View preserves the WHERE clause."""
    obj = await create_object_from_value(
        {
            "category": ["A", "B", "C"],
            "amount": [10, 20, 30],
        },
        aai_id=True,
    )
    filtered = obj.where("amount > 15")
    renamed = filtered.rename({"category": "cat"})
    result = await renamed.data()
    assert result["cat"] == ["B", "C"]
    assert result["amount"] == [20, 30]


async def test_views_differing_only_in_order_pair_by_position(ctx):
    """Views that differ only in order_by read rows in different orders, so
    they pair by position rather than row-for-row."""
    obj = await create_object_from_value([1, 2, 3])

    result = obj.view(order_by="value ASC") + obj.view(order_by="value DESC")

    assert await result.array() == [4, 4, 4]
