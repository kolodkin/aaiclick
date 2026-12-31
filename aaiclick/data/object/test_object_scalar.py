"""Tests for ``ObjectScalar`` — ``docs/user_guide/object/data_retrieval.md``, "Scalars"."""

import pytest

from aaiclick import (
    Object,
    ObjectScalar,
    create_object_from_value,
    delete_persistent_object,
    open_object,
    open_object_scalar,
)
from aaiclick.data.models import Computed


@pytest.fixture
async def two_row_scalar(ctx):
    """A global scalar created twice, reopened as a scalar."""
    for _ in range(2):
        await create_object_from_value(5, name="scalar_twice", scope="global")
    yield await open_object_scalar("scalar_twice", scope="global")
    await delete_persistent_object("scalar_twice", scope="global")


# req: object, scalar, create
# req: object, scalar, dict
# req: object, read, data, value column
@pytest.mark.parametrize(
    "value, expected_class, expected",
    [
        pytest.param(5, ObjectScalar, 5, id="value"),
        pytest.param([5], Object, [5], id="one-item-list"),
        pytest.param({"a": 1, "b": "x"}, ObjectScalar, {"a": 1, "b": "x"}, id="dict"),
        pytest.param({"a": 1, "tags": ["x"]}, ObjectScalar, {"a": 1, "tags": ["x"]}, id="dict-with-list"),
        pytest.param({"a": {"b": 1}}, ObjectScalar, {"a": {"b": 1}}, id="nested-dict"),
        pytest.param({"a": [1]}, Object, {"a": [1]}, id="dict-of-lists"),
        pytest.param([{"a": 1}], Object, {"a": [1]}, id="records"),
        pytest.param({"value": [1, 2]}, Object, [1, 2], id="value-column"),
        pytest.param({"value": 5}, ObjectScalar, 5, id="value-key"),
    ],
)
async def test_class_and_data_by_value(ctx, value, expected_class, expected):
    obj = await create_object_from_value(value)
    assert type(obj) is expected_class
    assert await obj.data() == expected


# req: object, scalar, operator
@pytest.mark.parametrize(
    "build, expected_class, expected",
    [
        pytest.param(lambda a, x: a.sum(), ObjectScalar, 6, id="aggregation"),
        pytest.param(lambda a, x: a.count_if({"big": "value > 1"}), ObjectScalar, {"big": 2}, id="count-if-dict"),
        pytest.param(lambda a, x: x + 1, ObjectScalar, 6, id="scalar-literal"),
        pytest.param(lambda a, x: x * x, ObjectScalar, 25, id="scalar-scalar"),
        pytest.param(lambda a, x: x.is_null(), ObjectScalar, 0, id="unary"),
        pytest.param(lambda a, x: a * x, Object, [5, 10, 15], id="rows-scalar"),
        pytest.param(lambda a, x: x * a, Object, [5, 10, 15], id="scalar-rows"),
        pytest.param(lambda a, x: x.unique(), Object, [5], id="unique"),
        pytest.param(lambda a, x: x.copy(), ObjectScalar, 5, id="copy"),
    ],
)
async def test_operator_result_class(ctx, build, expected_class, expected):
    a = await create_object_from_value([1, 2, 3])
    x = await create_object_from_value(5)
    result = await build(a, x)
    assert type(result) is expected_class
    assert await result.data() == expected


# req: object, scalar, view
@pytest.mark.parametrize(
    "build, expected",
    [
        pytest.param(lambda x, d: x.view(), [5], id="view"),
        pytest.param(lambda x, d: x.where("value > 9"), [], id="where"),
        pytest.param(
            lambda x, d: x.with_columns({"y": Computed("Int64", "value + 1")}),
            {"value": [5], "y": [6]},
            id="with-columns",
        ),
        pytest.param(lambda x, d: x.rename({"value": "y"}), {"y": [5]}, id="rename"),
        pytest.param(lambda x, d: d["a"], [1], id="column"),
    ],
)
async def test_view_of_scalar_reads_rows(ctx, build, expected):
    x = await create_object_from_value(5)
    d = await create_object_from_value({"a": 1})
    view = build(x, d)
    assert await view.data() == expected
    copy = await view.copy()
    assert type(copy) is Object
    assert await copy.data() == expected


# req: object, read, data, value column
async def test_view_with_only_a_value_column_reads_like_its_copy(ctx):
    obj = await create_object_from_value({"id": [1, 2]})
    view = obj.rename({"id": "value"})
    assert await view.data() == [1, 2]
    assert await (await view.copy()).data() == [1, 2]


async def test_dict_scalar_as_records(ctx):
    d = await create_object_from_value({"a": 1})
    assert await d.data(orient="records") == [{"a": 1}]


# req: object, persistent, open, scalar
async def test_one_table_opens_as_either_class(ctx):
    await create_object_from_value(5, name="either_class", scope="global")
    try:
        assert await (await open_object("either_class", scope="global")).data() == [5]
        assert await (await open_object_scalar("either_class", scope="global")).data() == 5
    finally:
        await delete_persistent_object("either_class", scope="global")


# req: object, scalar, one row
# req: object, persistent, scalar twice
@pytest.mark.parametrize(
    "use",
    [
        pytest.param(lambda a, x: x.data(), id="data"),
        pytest.param(lambda a, x: x.copy(), id="copy"),
        pytest.param(lambda a, x: x.export("never_written.csv"), id="export"),
        pytest.param(lambda a, x: (x + 1).data(), id="scalar-operand"),
        pytest.param(lambda a, x: (a * x).data(), id="broadcast-operand"),
        pytest.param(lambda a, x: x.sum().data(), id="aggregation"),
        pytest.param(lambda a, x: a.isin(x).data(), id="isin"),
        pytest.param(lambda a, x: a.concat(x), id="concat-source"),
        pytest.param(lambda a, x: a.insert(x), id="insert-source"),
        pytest.param(lambda a, x: x.group_by("value").count(), id="group-by"),
        pytest.param(lambda a, x: a.join(x, on="value"), id="join"),
    ],
)
async def test_scalar_with_two_rows_raises(two_row_scalar, use):
    a = await create_object_from_value([1, 2, 3])
    with pytest.raises(ValueError, match="p_scalar_twice has more than one row"):
        await use(a, two_row_scalar)
    assert await a.data() == [1, 2, 3]


async def test_dict_scalar_with_two_rows_raises(ctx):
    for _ in range(2):
        d = await create_object_from_value({"a": 1}, name="dict_scalar_twice", scope="global")
    try:
        with pytest.raises(ValueError, match="more than one row"):
            await d.data()
        assert await (await open_object("dict_scalar_twice", scope="global")).data() == {"a": [1, 1]}
    finally:
        await delete_persistent_object("dict_scalar_twice", scope="global")
