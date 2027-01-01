"""
Tests for Object.rename() and tolerant insert with extra source columns.
"""

import pytest

from aaiclick import create_object_from_value
from aaiclick.data.models import ColumnInfo, Computed, Schema
from aaiclick.data.object_context import create_object


# req: object, view, rename, names
async def test_rename_basic(ctx):
    """Renamed columns appear under new names in data()."""
    schema = Schema(
        columns={
            "old_name": ColumnInfo("String"),
            "keep_me": ColumnInfo("Int32"),
        },
    )
    obj = await create_object(schema)
    ch = obj.ch_client
    await ch.command(f"INSERT INTO {obj.table} (old_name, keep_me) VALUES ('hello', 42)")

    view = obj.rename({"old_name": "new_name"})
    data = await view.data()
    assert "new_name" in data
    assert "old_name" not in data
    assert "keep_me" in data
    assert data["new_name"] == ["hello"]
    assert data["keep_me"] == [42]


# req: object, view, rename, insert
async def test_rename_insert_into_target(ctx):
    """Renamed view can be inserted into target with matching column names."""
    # Source has "src_col", target expects "dst_col"
    src_schema = Schema(
        columns={
            "src_col": ColumnInfo("String"),
            "shared": ColumnInfo("Int32"),
        },
    )
    src = await create_object(src_schema)
    ch = src.ch_client
    await ch.command(f"INSERT INTO {src.table} (src_col, shared) VALUES ('alpha', 10)")

    tgt_schema = Schema(
        columns={
            "dst_col": ColumnInfo("String"),
            "shared": ColumnInfo("Int32"),
        },
    )
    tgt = await create_object(tgt_schema)

    renamed = src.rename({"src_col": "dst_col"})
    await tgt.insert(renamed)

    data = await tgt.data()
    assert data["dst_col"] == ["alpha"]
    assert data["shared"] == [10]


# req: object, view, rename, computed
async def test_rename_with_computed_columns(ctx):
    """rename() + with_columns() can be chained."""
    schema = Schema(
        columns={
            "old_col": ColumnInfo("Int32"),
        },
    )
    obj = await create_object(schema)
    ch = obj.ch_client
    await ch.command(f"INSERT INTO {obj.table} (old_col) VALUES (5)")

    view = obj.rename({"old_col": "val"}).with_columns(
        {
            "doubled": Computed("Int32", "old_col * 2"),
        }
    )
    data = await view.data()
    assert data["val"] == [5]
    assert data["doubled"] == [10]


# req: object, view, rename, collision
async def test_rename_collision_raises(ctx):
    """Renaming to an existing non-renamed column name raises."""
    schema = Schema(
        columns={
            "col_a": ColumnInfo("String"),
            "col_b": ColumnInfo("String"),
        },
    )
    obj = await create_object(schema)
    with pytest.raises(ValueError, match="collides with existing"):
        obj.rename({"col_a": "col_b"})


# req: object, view, rename, invalid
@pytest.mark.parametrize(
    "mapping, match",
    [
        pytest.param({"nonexistent": "new_name"}, "does not exist", id="nonexistent-column"),
        pytest.param({}, "non-empty", id="empty-mapping"),
    ],
)
async def test_rename_invalid_mapping_raises(ctx, mapping, match):
    obj = await create_object_from_value([1, 2, 3], aai_id=True)
    with pytest.raises(ValueError, match=match):
        obj.rename(mapping)


# req: object, view, rename, collision
async def test_rename_duplicate_new_names_raises(ctx):
    """Duplicate new names in rename mapping raises."""
    schema = Schema(
        columns={
            "col_a": ColumnInfo("String"),
            "col_b": ColumnInfo("String"),
        },
    )
    obj = await create_object(schema)
    with pytest.raises(ValueError, match="Duplicate"):
        obj.rename({"col_a": "same", "col_b": "same"})


# req: object, view, rename, collision
async def test_rename_swap_raises(ctx):
    """Regression: a rename whose target reuses an existing column name
    being renamed away (e.g. ``{"genres": "genres_str", "genres_array":
    "genres"}``) must raise rather than silently produce wrong values.

    Without this check, ClickHouse's alias resolution makes ``SELECT
    genres AS genres_str, genres_array AS genres FROM t`` ambiguous —
    the alias ``genres`` shadows the original column, so both items
    resolve to the same expression. Users who genuinely want to swap
    names should rename in two steps via an intermediate name."""
    schema = Schema(
        columns={
            "title": ColumnInfo("String"),
            "genres": ColumnInfo("String"),
            "genres_array": ColumnInfo("String", array=1),
        },
    )
    obj = await create_object(schema)
    with pytest.raises(ValueError, match="reuses a name being renamed away"):
        obj.rename({"genres": "genres_str", "genres_array": "genres"})


# req: object, view, rename, copy
async def test_copy_after_rename_uses_new_names(ctx):
    """Regression: copy() on a renamed View must use post-rename names in
    both the destination schema and the INSERT/SELECT.

    Before the fix, ``_get_copy_info`` built ``columns`` from the original
    schema while the inner SELECT already aliased ``old AS new`` — so
    ``copy_db`` produced ``INSERT INTO new (orig) SELECT orig FROM (...
    orig AS new ...)``, which fails with ClickHouse Code 47 because the
    inner subquery no longer exposes ``orig``."""
    schema = Schema(
        columns={
            "title": ColumnInfo("String"),
            "genres_array": ColumnInfo("String", array=1),
        },
    )
    obj = await create_object(schema)
    ch = obj.ch_client
    await ch.command(f"INSERT INTO {obj.table} (title, genres_array) VALUES ('Movie', ['Action', 'Drama'])")

    renamed = obj.rename({"genres_array": "genres"})
    copied = await renamed.copy()

    assert set(copied.schema.columns.keys()) == {"title", "genres"}
    data = await copied.data()
    assert data["title"] == ["Movie"]
    assert data["genres"] == [["Action", "Drama"]]


# req: object, view, rename, select
async def test_select_columns_after_rename(ctx):
    """Regression: ``View.__getitem__`` on a renamed View must accept the
    post-rename names.

    Before the fix, ``_effective_columns`` looked up selected_fields in
    the original ``_schema.columns`` (KeyError on the new name) and
    ``_build_select`` emitted the new name as a bare column ref against
    the underlying table (ClickHouse Code 47). The fix inverts the rename
    mapping at lookup/emission so post-rename names project from their
    source columns via aliases."""
    schema = Schema(
        columns={
            "title": ColumnInfo("String"),
            "genres_array": ColumnInfo("String", array=1),
        },
    )
    obj = await create_object(schema)
    ch = obj.ch_client
    await ch.command(f"INSERT INTO {obj.table} (title, genres_array) VALUES ('Movie', ['Action', 'Drama'])")

    renamed = obj.rename({"genres_array": "genres"})
    sub = renamed[["title", "genres"]]
    data = await sub.data()

    assert set(data.keys()) == {"title", "genres"}
    assert data["title"] == ["Movie"]
    assert data["genres"] == [["Action", "Drama"]]


# req: object, view, rename, select
async def test_rename_after_column_selection(ctx):
    """Regression: rename() chained after a field selection must apply.

    ``selected_fields`` hold post-rename names, but a rename applied *after*
    a selection left them at their pre-rename spelling — so the rename was
    silently ignored and ``data()`` still returned the old column name."""
    obj = await create_object_from_value({"a": [1, 2, 3], "b": [10, 20, 30]})

    data = await obj[["a", "b"]].rename({"b": "c"}).data()

    assert sorted(data) == ["a", "c"]
    assert data["c"] == [10, 20, 30]


# req: object, view, rename, copy
async def test_copy_after_rename_following_selection(ctx):
    """Regression: the same pre-rename ``selected_fields`` made ``copy()``
    raise ``KeyError`` on the old name — ``_get_copy_info`` keys its columns
    by the post-rename name while the selection still asked for the old one."""
    obj = await create_object_from_value({"a": [1, 2, 3], "b": [10, 20, 30]})

    copied = await obj[["a", "b"]].rename({"b": "c"}).copy()

    assert sorted(copied.schema.columns) == ["a", "c"]
    data = await copied.data()
    assert data["c"] == [10, 20, 30]


# req: object, view, rename, select
async def test_rename_after_selection_keeps_earlier_rename(ctx):
    """A rename chained after a selection must compose with the View's
    existing renames rather than replacing them."""
    obj = await create_object_from_value({"a": [1, 2], "b": [10, 20], "c": [100, 200]})

    view = obj.rename({"a": "x"})[["x", "b"]].rename({"b": "y"})
    data = await view.data()

    assert sorted(data) == ["x", "y"]
    assert data["x"] == [1, 2]
    assert data["y"] == [10, 20]


# req: object, view, rename, collision
async def test_rename_rejects_alias_already_used_by_an_earlier_rename(ctx):
    """Composed renames must not alias two columns to the same name — that
    emits ``a AS x, c AS x``, which ClickHouse rejects as an ambiguous alias."""
    obj = await create_object_from_value({"a": [1, 2], "b": [10, 20], "c": [100, 200]})

    with pytest.raises(ValueError, match="collides with a rename already applied"):
        obj.rename({"a": "x"}).rename({"c": "x"})


# req: object, view, rename, copy
async def test_copy_orders_by_pre_rename_column_name(ctx):
    """``data()`` accepts the pre-rename spelling in ``order_by`` because the
    source column is still in scope. ``copy()`` applies the order in a wrapper
    query that only sees post-rename columns, so the same View raised
    ClickHouse Code 47 — the order is now rewritten so both paths agree."""
    obj = await create_object_from_value({"a": [3, 1, 2], "b": [30, 10, 20]})

    view = obj.rename({"a": "x"}).view(order_by="a DESC", limit=2)
    assert await view.data() == {"x": [3, 2], "b": [30, 20]}

    copied = await view.copy()
    assert sorted((await copied.data())["x"], reverse=True) == [3, 2]


# req: object, view, rename, copy
async def test_copy_keeps_post_rename_order_by_working(ctx):
    """The post-rename spelling already worked and must keep working."""
    obj = await create_object_from_value({"a": [3, 1, 2], "b": [30, 10, 20]})

    copied = await obj.rename({"a": "x"}).view(order_by="x DESC", limit=2).copy()

    assert sorted((await copied.data())["x"], reverse=True) == [3, 2]


async def test_copy_passes_expression_order_by_through_unchanged(ctx):
    """Only plain ``col [ASC|DESC]`` terms are rewritten — an expression is
    left alone rather than risk substituting inside it."""
    obj = await create_object_from_value({"a": [3, 1, 2], "b": [30, 10, 20]})

    view = obj.rename({"a": "x"}).view(order_by="b * -1", limit=2)

    copied = await view.copy()
    assert sorted((await copied.data())["b"]) == [20, 30]


# req: object, view, rename, copy
async def test_copy_remaps_multi_key_order_by(ctx):
    """Every term of a comma-separated order is rewritten."""
    obj = await create_object_from_value({"a": [1, 1, 2], "b": [30, 10, 20]})

    view = obj.rename({"a": "x", "b": "y"}).view(order_by="a ASC, b DESC", limit=3)
    assert (await (await view.copy()).data())["y"] == [30, 10, 20]


# req: object, view, rename, operator
async def test_renamed_field_operator_keeps_source_type(ctx):
    """Selecting a renamed field keeps the source column's type and nullability
    — not the Float64 fallback — so NULLs survive arithmetic."""
    schema = Schema(
        columns={"a": ColumnInfo("Int64", nullable=True)},
    )
    obj = await create_object(schema)
    await obj.ch_client.command(f"INSERT INTO {obj.table} (a) VALUES (1), (NULL)")

    result = await (obj.rename({"a": "x"})["x"] + 1)

    assert result.schema.columns["value"] == ColumnInfo("Int64", nullable=True)
    assert sorted(await result.array(), key=lambda v: v is None) == [2, None]


async def test_renamed_fields_combine_on_same_view(ctx):
    """Two fields of one renamed View combine through their post-rename names."""
    obj = await create_object_from_value({"x": [1, 2], "y": [10, 20]})
    v = obj.rename({"y": "z"})

    assert await (v["z"] + v["x"]).array() == [11, 22]


# req: object, view, rename, filter and sort
@pytest.mark.parametrize(
    "pick, expected",
    [
        pytest.param(lambda v: v.view(order_by="date")["x"], [2, 3, 1], id="sort"),
        pytest.param(lambda v: v.view(order_by="date")["date"], [1, 2, 3], id="sort-and-pick-it"),
        pytest.param(lambda v: v.view(where="date > 1", order_by="x")["x"], [1, 3], id="filter"),
        pytest.param(lambda v: v["x"].view(where="date > 1", order_by="x"), [1, 3], id="filter-after-pick"),
        pytest.param(lambda v: v.view(limit=(1, "date % 2"), order_by="date")["x"], [2, 3], id="per-group-limit"),
    ],
)
async def test_renamed_column_filters_and_sorts_a_selection(ctx, pick, expected):
    obj = await create_object_from_value({"x": [1, 2, 3], "day": [3, 1, 2]})
    picked = pick(obj.rename({"day": "date"}))
    assert await picked.array() == expected
    assert await picked.sum().scalar() == sum(expected)
    assert sorted(await (await picked.copy()).array()) == sorted(expected)
