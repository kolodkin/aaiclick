"""Tests for Object.join() — key resolution, schema builder, end-to-end SQL."""

import pytest

from aaiclick import create_object_from_value, delete_persistent_object
from aaiclick.data.models import FIELDTYPE_DICT, ColumnInfo, Schema
from aaiclick.data.object.join import (
    JoinKeys,
    build_join_schema,
    resolve_join_keys,
)

# =============================================================================
# Phase 1: resolve_join_keys
# =============================================================================


@pytest.mark.parametrize(
    "kwargs,expected",
    [
        pytest.param(
            {"on": "k", "left_on": None, "right_on": None, "how": "inner"},
            JoinKeys(left=["k"], right=["k"]),
            id="on-string-normalizes-to-list",
        ),
        pytest.param(
            {"on": ["a", "b"], "left_on": None, "right_on": None, "how": "inner"},
            JoinKeys(left=["a", "b"], right=["a", "b"]),
            id="on-list-passes-through",
        ),
        pytest.param(
            {"on": None, "left_on": "id", "right_on": "tconst", "how": "inner"},
            JoinKeys(left=["id"], right=["tconst"]),
            id="left-right-on-independent-names",
        ),
        pytest.param(
            {"on": None, "left_on": None, "right_on": None, "how": "cross"},
            JoinKeys(left=[], right=[]),
            id="cross-no-keys",
        ),
    ],
)
def test_resolve_join_keys(kwargs, expected):
    """Pure function: the normalized JoinKeys are the contract."""
    assert resolve_join_keys(**kwargs) == expected


# req: user_guide/object/join/join-key-arguments
@pytest.mark.parametrize(
    "kwargs,match",
    [
        pytest.param(
            {"on": None, "left_on": None, "right_on": None, "how": "inner"},
            "must pass on=",
            id="missing-keys",
        ),
        pytest.param(
            {"on": "k", "left_on": "k", "right_on": None, "how": "inner"},
            "not both",
            id="on-with-left-on",
        ),
        pytest.param(
            {"on": None, "left_on": "id", "right_on": None, "how": "inner"},
            "left_on and right_on must both be set",
            id="left-on-without-right-on",
        ),
        pytest.param(
            {"on": None, "left_on": ["a", "b"], "right_on": ["x"], "how": "inner"},
            "same length",
            id="length-mismatch",
        ),
        pytest.param(
            {"on": "k", "left_on": None, "right_on": None, "how": "cross"},
            "cross",
            id="cross-with-keys",
        ),
        pytest.param(
            {"on": "k", "left_on": None, "right_on": None, "how": "semi"},
            "unknown how",
            id="unknown-how",
        ),
        pytest.param(
            {"on": "", "left_on": None, "right_on": None, "how": "inner"},
            "non-empty string",
            id="empty-string-key",
        ),
        pytest.param(
            {"on": [], "left_on": None, "right_on": None, "how": "inner"},
            "must not be empty",
            id="empty-key-list",
        ),
    ],
)
def test_resolve_join_keys_errors(kwargs, match):
    with pytest.raises(ValueError, match=match):
        resolve_join_keys(**kwargs)


# =============================================================================
# Phase 2: build_join_schema
# Pure function: the returned Schema and projection lists are the contract.
# =============================================================================


def _cols(**kwargs: ColumnInfo) -> dict[str, ColumnInfo]:
    return dict(kwargs)


# req: user_guide/object/join/join-key-dedup
def test_schema_using_form_dedupes_key():
    left = _cols(k=ColumnInfo("Int64"), a=ColumnInfo("String"))
    right = _cols(k=ColumnInfo("Int64"), b=ColumnInfo("Float64"))

    schema, lproj, rproj, _ = build_join_schema(
        left, right, JoinKeys(left=["k"], right=["k"]), how="inner", suffixes=None
    )

    assert isinstance(schema, Schema)
    assert schema.fieldtype == FIELDTYPE_DICT
    assert list(schema.columns) == ["k", "a", "b"]
    assert lproj == [("k", "k"), ("a", "a")]
    assert rproj == [("b", "b")]


# req: user_guide/object/join/join-key-dedup
def test_schema_on_form_keeps_both_keys():
    left = _cols(id=ColumnInfo("Int64"), name=ColumnInfo("String"))
    right = _cols(tconst=ColumnInfo("Int64"), total=ColumnInfo("Float64"))

    schema, lproj, rproj, _ = build_join_schema(
        left, right, JoinKeys(left=["id"], right=["tconst"]), how="inner", suffixes=None
    )

    assert list(schema.columns) == ["id", "tconst", "name", "total"]
    assert lproj == [("id", "id"), ("name", "name")]
    assert rproj == [("tconst", "tconst"), ("total", "total")]


@pytest.mark.parametrize(
    "left_cols,right_cols,keys,match",
    [
        pytest.param(
            _cols(a=ColumnInfo("Int64")),
            _cols(missing=ColumnInfo("Int64")),
            JoinKeys(left=["missing"], right=["missing"]),
            "left key 'missing'",
            id="missing-left-key",
        ),
        pytest.param(
            _cols(lk=ColumnInfo("Int64")),
            _cols(other=ColumnInfo("Int64")),
            JoinKeys(left=["lk"], right=["rk"]),
            "right key 'rk'",
            id="missing-right-key",
        ),
    ],
)
def test_schema_missing_key_raises(left_cols, right_cols, keys, match):
    with pytest.raises(ValueError, match=match):
        build_join_schema(left_cols, right_cols, keys, how="inner", suffixes=None)


# req: user_guide/object/join/join-key-types
@pytest.mark.parametrize(
    "left_type,right_type,expected_result_type",
    [
        pytest.param("Int64", "Int64", "Int64", id="same-type"),
        # Left side's ColumnInfo wins for the result key type.
        pytest.param("Int32", "Int64", "Int32", id="compatible-int-widths"),
    ],
)
def test_schema_key_type_compatibility(left_type, right_type, expected_result_type):
    schema, _, _, _ = build_join_schema(
        _cols(k=ColumnInfo(left_type)),
        _cols(k=ColumnInfo(right_type)),
        JoinKeys(left=["k"], right=["k"]),
        how="inner",
        suffixes=None,
    )
    assert schema.columns["k"].type == expected_result_type


# req: user_guide/object/join/join-key-types
def test_schema_key_type_incompatible_raises():
    with pytest.raises(ValueError, match="key types incompatible"):
        build_join_schema(
            _cols(k=ColumnInfo("String")),
            _cols(k=ColumnInfo("Int64")),
            JoinKeys(left=["k"], right=["k"]),
            how="inner",
            suffixes=None,
        )


# req: user_guide/object/join/join-collisions
@pytest.mark.parametrize(
    "suffixes",
    [
        pytest.param(None, id="none"),
        pytest.param(False, id="false-treated-as-none"),
    ],
)
def test_schema_collision_without_suffixes_raises(suffixes):
    with pytest.raises(ValueError, match="column collision on \\['score'\\]"):
        build_join_schema(
            _cols(k=ColumnInfo("Int64"), score=ColumnInfo("Float64")),
            _cols(k=ColumnInfo("Int64"), score=ColumnInfo("Float64")),
            JoinKeys(left=["k"], right=["k"]),
            how="inner",
            suffixes=suffixes,
        )


# req: user_guide/object/join/join-collisions
@pytest.mark.parametrize(
    "suffixes,expected_l,expected_r",
    [
        pytest.param(True, "score_l", "score_r", id="true-default"),
        pytest.param(("_l", "_r"), "score_l", "score_r", id="tuple-matches-default"),
        pytest.param(("_a", "_b"), "score_a", "score_b", id="tuple-custom"),
    ],
)
def test_schema_collision_renamed_by_suffixes(suffixes, expected_l, expected_r):
    schema, lproj, rproj, _ = build_join_schema(
        _cols(k=ColumnInfo("Int64"), score=ColumnInfo("Float64")),
        _cols(k=ColumnInfo("Int64"), score=ColumnInfo("Float64")),
        JoinKeys(left=["k"], right=["k"]),
        how="inner",
        suffixes=suffixes,
    )
    assert list(schema.columns) == ["k", expected_l, expected_r]
    assert lproj == [("k", "k"), ("score", expected_l)]
    assert rproj == [("score", expected_r)]


# req: user_guide/object/join/join-collisions
def test_schema_empty_suffix_raises():
    with pytest.raises(ValueError, match="non-empty"):
        build_join_schema(
            _cols(k=ColumnInfo("Int64"), s=ColumnInfo("Float64")),
            _cols(k=ColumnInfo("Int64"), s=ColumnInfo("Float64")),
            JoinKeys(left=["k"], right=["k"]),
            how="inner",
            suffixes=("", "_r"),
        )


# req: user_guide/object/join/join-types
@pytest.mark.parametrize(
    "how,left_nullable,right_nullable",
    [
        ("inner", False, False),
        ("left", False, True),
        ("right", True, False),
        ("full", True, True),
    ],
)
def test_schema_nullable_promotion_per_how(how, left_nullable, right_nullable):
    left = _cols(k=ColumnInfo("Int64"), a=ColumnInfo("String"))
    right = _cols(k=ColumnInfo("Int64"), b=ColumnInfo("Float64"))
    schema, _, _, _ = build_join_schema(left, right, JoinKeys(left=["k"], right=["k"]), how=how, suffixes=None)

    assert schema.columns["a"].nullable is left_nullable
    assert schema.columns["b"].nullable is right_nullable
    # Key column under USING form becomes nullable only on FULL
    assert schema.columns["k"].nullable is (left_nullable and right_nullable)


# req: user_guide/object/join/join-low-cardinality
def test_schema_low_cardinality_preserved_and_promoted():
    left = _cols(k=ColumnInfo("Int64"), tag=ColumnInfo("String", low_cardinality=True))
    right = _cols(k=ColumnInfo("Int64"))
    schema, _, _, _ = build_join_schema(left, right, JoinKeys(left=["k"], right=["k"]), how="right", suffixes=None)

    tag = schema.columns["tag"]
    assert tag.low_cardinality is True
    assert tag.nullable is True


def test_schema_cross_join_has_no_keys():
    left = _cols(a=ColumnInfo("String"))
    right = _cols(b=ColumnInfo("Float64"))
    schema, lproj, rproj, _ = build_join_schema(left, right, JoinKeys(left=[], right=[]), how="cross", suffixes=None)

    assert list(schema.columns) == ["a", "b"]
    assert lproj == [("a", "a")]
    assert rproj == [("b", "b")]


# =============================================================================
# Phase 3: end-to-end join via Object.join()
#
# Error paths are covered by the cheaper Phase 1/2 pure-Python tests above;
# these tests exercise only the SQL-emission half of the pipeline.
# =============================================================================


# req: user_guide/object/join/join-types, user_guide/object/join/join-key-dedup
async def test_join_inner_records(ctx):
    users = await create_object_from_value({"id": [1, 2, 3], "name": ["Alice", "Bob", "Carol"]})
    orders = await create_object_from_value({"id": [1, 1, 4], "total": [9.5, 14.0, 2.0]})

    joined = await users.join(orders, on="id")
    rows = await joined.data(orient="records")

    by_total = sorted((r["id"], r["name"], r["total"]) for r in rows)
    assert by_total == [(1, "Alice", 9.5), (1, "Alice", 14.0)]
    assert set(rows[0].keys()) == {"id", "name", "total"}


@pytest.mark.parametrize("how", ["inner", "full"])
async def test_join_quotes_identifiers(ctx, how):
    """Keyword and space-bearing column names survive the generated SQL."""
    a = await create_object_from_value({"from": [1, 2], "a b": ["x", "y"]})
    b = await create_object_from_value({"from": [2], "c d": [7]})

    rows = await (await a.join(b, on="from", how=how)).data(orient="records")

    assert {"from": 2, "a b": "y", "c d": 7} in rows


# req: user_guide/object/join/join-types
async def test_join_left_fills_null(ctx):
    users = await create_object_from_value({"id": [1, 2], "name": ["Alice", "Bob"]})
    orders = await create_object_from_value({"id": [1], "total": [9.5]})

    joined = await users.join(orders, on="id", how="left")
    rows = await joined.data(orient="records")
    by_id = {r["id"]: r["total"] for r in rows}

    assert by_id == {1: 9.5, 2: None}
    assert joined.schema.columns["total"].nullable is True


# req: user_guide/object/join/join-types
async def test_join_right_promotes_left(ctx):
    users = await create_object_from_value({"id": [1], "name": ["Alice"]})
    orders = await create_object_from_value({"id": [1, 2], "total": [9.5, 2.0]})

    joined = await users.join(orders, on="id", how="right")
    rows = await joined.data(orient="records")
    by_id = {r["id"]: r["name"] for r in rows}

    assert by_id == {1: "Alice", 2: None}


# req: user_guide/object/join/join-types, user_guide/object/join/join-key-dedup
async def test_join_full_outer(ctx):
    a = await create_object_from_value({"k": [1, 2], "x": [10, 20]})
    b = await create_object_from_value({"k": [2, 3], "y": [200, 300]})

    joined = await a.join(b, on="k", how="full")
    rows = await joined.data(orient="records")
    by_k = {r["k"]: (r["x"], r["y"]) for r in rows}

    assert by_k == {1: (10, None), 2: (20, 200), 3: (None, 300)}


# req: user_guide/object/join/join-key-dedup
async def test_join_left_on_right_on_keeps_both_keys(ctx):
    users = await create_object_from_value({"id": [1, 2], "name": ["A", "B"]})
    orders = await create_object_from_value({"user_id": [1, 1], "total": [9.5, 14.0]})

    joined = await users.join(orders, left_on="id", right_on="user_id")
    rows = await joined.data(orient="records")

    assert all(r["id"] == r["user_id"] for r in rows)
    assert set(rows[0].keys()) == {"id", "user_id", "name", "total"}


# req: user_guide/object/join/join-collisions
async def test_join_suffixes_on_collision(ctx):
    a = await create_object_from_value({"id": [1, 2], "score": [10, 20]})
    b = await create_object_from_value({"id": [1, 2], "score": [99, 88]})

    merged = await a.join(b, on="id", suffixes=("_l", "_r"))
    rows = await merged.data(orient="records")
    by_id = {r["id"]: (r["score_l"], r["score_r"]) for r in rows}

    assert by_id == {1: (10, 99), 2: (20, 88)}


# req: user_guide/object/join/join-types
async def test_join_cross(ctx):
    colors = await create_object_from_value({"c": ["red", "blue"]})
    sizes = await create_object_from_value({"s": ["S", "M", "L"]})

    skus = await colors.join(sizes, how="cross")
    rows = await skus.data(orient="records")

    pairs = {(r["c"], r["s"]) for r in rows}
    assert len(pairs) == 6
    assert ("red", "M") in pairs


async def test_join_self_join_aliases(ctx):
    a = await create_object_from_value({"id": [1, 2, 3], "val": [10, 20, 30]})

    joined = await a.join(a, on="id", suffixes=("_l", "_r"))
    rows = await joined.data(orient="records")
    by_id = {r["id"]: (r["val_l"], r["val_r"]) for r in rows}

    assert by_id == {1: (10, 10), 2: (20, 20), 3: (30, 30)}


# =============================================================================
# Named join results
# =============================================================================


# req: user_guide/object/lazy_results/materializing-ops-name-scope
async def test_join_with_name_global_scope(ctx):
    """join(name=..., scope='global') routes through the named-table path."""
    left = await create_object_from_value({"id": [1, 2], "v": [10, 20]})
    right = await create_object_from_value({"id": [1, 2], "w": [100, 200]})

    joined = await left.join(right, on="id", name="join_named_global", scope="global")
    try:
        assert joined.table == "p_join_named_global"
        rows = await joined.data(orient="records")
        by_id = {r["id"]: (r["v"], r["w"]) for r in rows}
        assert by_id == {1: (10, 100), 2: (20, 200)}
    finally:
        await delete_persistent_object("join_named_global", scope="global")


# req: user_guide/object/lazy_results/materializing-ops-name-scope
async def test_join_with_name_temp_scope(ctx):
    """join(name=...) defaults to temp_named scope (t_<name>_<id>)."""
    left = await create_object_from_value({"id": [1], "v": [10]})
    right = await create_object_from_value({"id": [1], "w": [100]})

    joined = await left.join(right, on="id", name="join_named_temp")

    assert joined.table.startswith("t_join_named_temp_")
    rows = await joined.data(orient="records")
    assert rows == [{"id": 1, "v": 10, "w": 100}]


# req: user_guide/object/join/join-order
async def test_join_result_orders_on_request(ctx):
    """A join result has no row order of its own; ``data(order_by=...)`` and ``.view(order_by=...)`` give one."""
    users = await create_object_from_value({"id": [3, 1, 2], "name": ["C", "A", "B"]})
    orders = await create_object_from_value({"id": [2, 3, 1], "total": [20, 30, 10]})
    joined = await users.join(orders, on="id")

    expected = {"id": [1, 2, 3], "name": ["A", "B", "C"], "total": [10, 20, 30]}
    assert await joined.data(order_by="id") == expected
    assert await joined.view(order_by="total").data() == expected
