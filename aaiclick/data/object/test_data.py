"""
Tests for Object.data() — return shapes, orient modes, and keyword-only kwargs.

Covers:
- the Python type data() returns for array and dict Objects
- ``orient="dict"`` / ``orient="records"`` on Objects and Views
- ``limit=1000`` safety default for array reads
- ``order_by``, ``offset``, ``limit`` keyword-only args
- View kwargs override ``View._order_by`` / ``_offset`` / ``_limit`` only
  when the caller explicitly passes them.
"""

import pytest

from aaiclick import create_object_from_value
from aaiclick.data.models import ORIENT_DICT, ORIENT_RECORDS, FieldSpec

# =============================================================================
# Return type by Object type (default orient)
# =============================================================================


# req: object, read, data, one row
@pytest.mark.parametrize(
    "value",
    [
        pytest.param(42, id="int-scalar"),
        pytest.param(3.14, id="float-scalar"),
        pytest.param(True, id="bool-scalar"),
        pytest.param("hello", id="str-scalar"),
    ],
)
async def test_one_row_returns_one_item_list(ctx, value):
    """An Object created from one value reads as a list of that value."""
    obj = await create_object_from_value(value)
    assert await obj.data() == [value]


# req: object, read, data, one row
async def test_aggregation_returns_one_item_list(ctx):
    obj = await create_object_from_value([1, 2, 3])
    assert await obj.sum().data() == [6]


# req: object, read, data, value column
async def test_only_a_value_column_reads_as_plain_values(ctx):
    obj = await create_object_from_value({"value": [1, 2]})
    assert await obj.data() == [1, 2]


# req: object, read, data, value column
async def test_view_with_only_a_value_column_reads_like_its_copy(ctx):
    obj = await create_object_from_value({"id": [1, 2]})
    view = obj.rename({"id": "value"})
    assert await view.data() == [1, 2]
    assert await (await view.copy()).data() == [1, 2]


# req: object, read, data, array
@pytest.mark.parametrize(
    "values",
    [
        pytest.param([1, 2, 3], id="int-array"),
        pytest.param([1.1, 2.2, 3.3], id="float-array"),
        pytest.param(["a", "b", "c"], id="str-array"),
        pytest.param([True, False, True], id="bool-array"),
    ],
)
async def test_array_returns_list(ctx, values):
    """Array Object.data() returns a list."""
    obj = await create_object_from_value(values)
    result = await obj.data()
    assert isinstance(result, list)
    assert result == values


# =============================================================================
# Dict orient modes — Objects and Views
# =============================================================================


# req: object, read, data, dict, orient dict
# req: object, read, data, dict, orient records
@pytest.mark.parametrize(
    "value, select, kwargs, expected",
    [
        # Default orient is ORIENT_DICT — dict of lists.
        pytest.param(
            {"x": [1, 2], "y": [3, 4]}, lambda obj: obj, {}, {"x": [1, 2], "y": [3, 4]}, id="object-default-orient"
        ),
        pytest.param(
            {"a": [10, 20], "b": [30, 40]},
            lambda obj: obj,
            {"orient": ORIENT_DICT},
            {"a": [10, 20], "b": [30, 40]},
            id="object-orient-dict",
        ),
        # ORIENT_RECORDS — list of dicts.
        pytest.param(
            {"a": [10, 20], "b": [30, 40]},
            lambda obj: obj,
            {"orient": ORIENT_RECORDS},
            [{"a": 10, "b": 30}, {"a": 20, "b": 40}],
            id="object-orient-records",
        ),
        pytest.param(
            {"x": [1, 2, 3, 4], "y": [10, 20, 30, 40]},
            lambda obj: obj.where("x > 2"),
            {"orient": ORIENT_RECORDS},
            [{"x": 3, "y": 30}, {"x": 4, "y": 40}],
            id="view-orient-records",
        ),
        pytest.param(
            {"x": [1, 2, 3], "y": [10, 20, 30]},
            lambda obj: obj.view(limit=2),
            {"orient": ORIENT_DICT},
            {"x": [1, 2], "y": [10, 20]},
            id="view-orient-dict",
        ),
    ],
)
async def test_dict_data_orient(ctx, value, select, kwargs, expected):
    """dict Object / View data() honours ``orient``."""
    obj = await create_object_from_value(value)
    assert await select(obj).data(**kwargs) == expected


# req: object, read, data, dict, orient records
@pytest.mark.parametrize(
    "rows",
    [
        pytest.param([{"name": "alice", "score": 90}, {"name": "bob", "score": 75}], id="str-int"),
        pytest.param([{"x": 1.0, "y": 2.0}, {"x": 3.0, "y": 4.0}], id="float-float"),
    ],
)
async def test_orient_records_round_trip(ctx, rows):
    """Round-trip: list-of-dicts → Object → data(orient=ORIENT_RECORDS)."""
    obj = await create_object_from_value(rows)
    result = await obj.data(orient=ORIENT_RECORDS)
    assert result == rows


# =============================================================================
# Keyword-only kwargs: limit / order_by / offset
# =============================================================================


async def test_data_limit_default_caps_at_1000(ctx):
    obj = await create_object_from_value(list(range(2500)))
    rows = await obj.data()
    assert len(rows) == 1000


async def test_data_limit_none_returns_all(ctx):
    obj = await create_object_from_value(list(range(2500)))
    rows = await obj.data(limit=None)
    assert len(rows) == 2500


async def test_data_order_by_returns_deterministic_rows(ctx):
    obj = await create_object_from_value([3, 1, 2])
    assert await obj.data(order_by="value") == [1, 2, 3]


async def test_data_offset_and_limit(ctx):
    obj = await create_object_from_value([1, 2, 3, 4, 5])
    assert await obj.data(order_by="value", offset=1, limit=2) == [2, 3]


async def test_data_without_order_by_does_not_raise(ctx):
    """Spec: .data() does not raise on missing order_by — limit=1000 is the safety cap."""
    obj = await create_object_from_value([1, 2, 3])
    rows = await obj.data()
    assert sorted(rows) == [1, 2, 3]


async def test_view_kwargs_override_view_attrs(ctx):
    obj = await create_object_from_value([1, 2, 3, 4, 5])
    v = obj.view(order_by="value", limit=2)
    assert await v.data() == [1, 2]
    assert await v.data(limit=3) == [1, 2, 3]


async def test_view_attrs_used_when_kwargs_absent(ctx):
    obj = await create_object_from_value([3, 1, 2])
    v = obj.view(order_by="value")
    assert await v.data() == [1, 2, 3]


# =============================================================================
# scalar()
# =============================================================================


# req: object, read, scalar
@pytest.mark.parametrize(
    "value, expected",
    [
        pytest.param(42, 42, id="int"),
        pytest.param("hello", "hello", id="str"),
        pytest.param([7], 7, id="one-item-list"),
        pytest.param({"total": 7}, 7, id="one-column-dict"),
        pytest.param({"stats": {"total": 7}}, 7, id="nested-column"),
    ],
)
async def test_scalar_returns_the_one_value(ctx, value, expected):
    obj = await create_object_from_value(value)
    assert await obj.scalar() == expected


# req: object, read, scalar
async def test_scalar_reads_an_unawaited_aggregation(ctx):
    obj = await create_object_from_value([10, 20, 30])
    assert await obj.sum().scalar() == 60


# req: object, read, scalar
async def test_scalar_returns_a_stored_null(ctx):
    obj = await create_object_from_value([None, 1], fields={"value": FieldSpec(nullable=True)})
    assert await obj.view(where="value IS NULL").scalar() is None


# req: object, read, scalar, one row
async def test_scalar_counts_the_rows_a_view_returns(ctx):
    obj = await create_object_from_value([10, 20, 30])
    assert await obj.view(order_by="value DESC", limit=1).scalar() == 30


# req: object, read, scalar, one row
@pytest.mark.parametrize(
    "where",
    [pytest.param("value > 99", id="no-rows"), pytest.param("value > 10", id="two-rows")],
)
async def test_scalar_rejects_other_row_counts(ctx, where):
    obj = await create_object_from_value([10, 20, 30])
    with pytest.raises(ValueError, match="exactly one row"):
        await obj.view(where=where).scalar()


# req: object, read, scalar, one column
async def test_scalar_needs_one_column(ctx):
    obj = await create_object_from_value({"x": 1, "y": 2})
    with pytest.raises(ValueError, match="one column"):
        await obj.scalar()
    assert await obj["y"].scalar() == 2
