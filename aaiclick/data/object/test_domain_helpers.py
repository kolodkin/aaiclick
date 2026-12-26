"""
Tests for Object domain helper methods (with_year, with_lower, with_bucket, with_cast, ...).

Each helper is a shortcut for a common with_columns() pattern.
Full with_columns() tests are in test_with_columns.py.
"""

import math
from datetime import UTC, datetime

import pytest

from aaiclick import Object, create_object_from_value

# =============================================================================
# Date / time helpers: with_year, with_month, with_day_of_week
# =============================================================================


DATES = [
    datetime(2023, 1, 2, tzinfo=UTC),  # Monday
    datetime(2024, 6, 15, tzinfo=UTC),  # Saturday
    datetime(2025, 12, 31, tzinfo=UTC),  # Wednesday
]


# req: object, view, helpers, year
# req: object, view, helpers, month
# req: object, view, helpers, day of week
# req: object, view, helpers, default name
@pytest.mark.parametrize(
    "helper,expected_col,expected",
    [
        pytest.param(Object.with_year, "ts_year", [2023, 2024, 2025], id="year"),
        pytest.param(Object.with_month, "ts_month", [1, 6, 12], id="month"),
        pytest.param(Object.with_day_of_week, "ts_dow", [1, 6, 3], id="day_of_week"),
    ],
)
async def test_date_helpers(ctx, helper, expected_col, expected):
    """with_year, with_month, with_day_of_week extract correct values."""
    obj = await create_object_from_value({"ts": DATES})
    view = helper(obj, "ts")
    result = await view.data()
    assert result[expected_col] == expected


# req: object, view, helpers, date diff
async def test_with_date_diff(ctx):
    """with_date_diff computes difference between two date columns in given unit."""
    obj = await create_object_from_value(
        {
            "start": [
                datetime(2024, 1, 1, tzinfo=UTC),
                datetime(2024, 3, 1, tzinfo=UTC),
            ],
            "end": [
                datetime(2024, 1, 31, tzinfo=UTC),
                datetime(2024, 6, 1, tzinfo=UTC),
            ],
        }
    )
    view = obj.with_date_diff("day", "start", "end")
    result = await view.data()
    assert result["start_end_diff"] == [30, 92]


# req: object, view, helpers, alias
async def test_with_date_diff_custom_alias(ctx):
    """with_date_diff accepts alias override."""
    obj = await create_object_from_value(
        {
            "a": [datetime(2024, 1, 1, tzinfo=UTC)],
            "b": [datetime(2024, 4, 1, tzinfo=UTC)],
        }
    )
    view = obj.with_date_diff("month", "a", "b", alias="months_apart")
    result = await view.data()
    assert result["months_apart"] == [3]


# =============================================================================
# String helpers: with_lower, with_upper, with_length, with_trim
# =============================================================================


# req: object, view, helpers, lower
# req: object, view, helpers, upper
# req: object, view, helpers, length
# req: object, view, helpers, trim
@pytest.mark.parametrize(
    "helper,input_vals,col,expected_col,expected",
    [
        pytest.param(Object.with_lower, ["Hello", "WORLD"], "name", "name_lower", ["hello", "world"], id="lower"),
        pytest.param(Object.with_upper, ["hello", "world"], "name", "name_upper", ["HELLO", "WORLD"], id="upper"),
        pytest.param(Object.with_length, ["", "hi", "hey"], "name", "name_length", [0, 2, 3], id="length"),
        pytest.param(Object.with_trim, [" a ", " b"], "name", "name_trimmed", ["a", "b"], id="trim"),
    ],
)
async def test_string_helpers(ctx, helper, input_vals, col, expected_col, expected):
    """String domain helpers produce correctly named and typed columns."""
    obj = await create_object_from_value({col: input_vals})
    view = helper(obj, col)
    result = await view.data()
    assert result[expected_col] == expected


# req: object, view, helpers, alias
async def test_string_helpers_custom_alias(ctx):
    """String helpers accept alias= override."""
    obj = await create_object_from_value({"city": ["New York", "London"]})
    view = obj.with_lower("city", alias="city_lc")
    result = await view.data()
    assert result["city_lc"] == ["new york", "london"]


# =============================================================================
# Math helpers: with_abs, with_log2, with_sqrt
# =============================================================================


# req: object, view, helpers, abs
# req: object, view, helpers, log2
# req: object, view, helpers, sqrt
@pytest.mark.parametrize(
    "helper,input_vals,expected_col,expected",
    [
        pytest.param(Object.with_abs, [-3, 0, 5], "x_abs", [3.0, 0.0, 5.0], id="abs"),
        pytest.param(Object.with_log2, [1, 2, 4, 8], "x_log2", [0.0, 1.0, 2.0, 3.0], id="log2"),
        pytest.param(Object.with_sqrt, [0, 1, 4, 9, 16], "x_sqrt", [0.0, 1.0, 2.0, 3.0, 4.0], id="sqrt"),
        # sqrt of a negative number is NaN, not an error.
        pytest.param(Object.with_sqrt, [4, 9, -16], "x_sqrt", [2.0, 3.0, math.nan], id="sqrt-negative-nan"),
    ],
)
async def test_math_helpers(ctx, helper, input_vals, expected_col, expected):
    """Math domain helpers produce correctly typed columns."""
    obj = await create_object_from_value({"x": input_vals})
    view = helper(obj, "x")
    result = await view.data()
    assert result[expected_col] == pytest.approx(expected, nan_ok=True)


# =============================================================================
# Bucketing helpers: with_bucket, with_hash_bucket
# =============================================================================


# req: object, view, helpers, bucket
@pytest.mark.parametrize(
    "scores,bucket_size,expected_buckets",
    [
        pytest.param([0, 5, 10, 15, 24], 10, [0, 0, 1, 1, 2], id="size-10"),
        pytest.param([0, 99, 100, 199], 100, [0, 0, 1, 1], id="size-100"),
        # with_bucket() does integer division bucketing: one value per bucket.
        pytest.param([5, 15, 25, 35], 10, [0, 1, 2, 3], id="one-per-bucket"),
    ],
)
async def test_with_bucket(ctx, scores, bucket_size, expected_buckets):
    """with_bucket() divides values into equal-width integer buckets."""
    obj = await create_object_from_value({"score": scores})
    view = obj.with_bucket("score", bucket_size)
    result = await view.data()
    assert result["score_bucket"] == expected_buckets


# req: object, view, helpers, hash bucket
async def test_with_hash_bucket(ctx):
    """with_hash_bucket() assigns values to n buckets deterministically."""
    obj = await create_object_from_value({"key": ["a", "b", "c", "d", "e", "f"]})
    view = obj.with_hash_bucket("key", 3)
    result = await view.data()
    # All values must be in range [0, n)
    assert all(0 <= v < 3 for v in result["key_hash"])
    # Same input always maps to same bucket (deterministic)
    view2 = obj.with_hash_bucket("key", 3)
    result2 = await view2.data()
    assert result["key_hash"] == result2["key_hash"]


# =============================================================================
# with_if: conditional column
# =============================================================================


# req: object, view, helpers, if
async def test_with_if(ctx):
    """with_if() creates a conditional String column."""
    obj = await create_object_from_value({"score": [30, 60, 90]})
    view = obj.with_if("score >= 50", "'pass'", "'fail'", alias="result")
    data = await view.data()
    assert data["result"] == ["fail", "pass", "pass"]


async def test_with_if_chained_with_group_by(ctx):
    """with_if() result can be used as a group_by key."""
    obj = await create_object_from_value({"score": [10, 40, 60, 80, 95]})
    view = obj.with_if("score >= 50", "'high'", "'low'", alias="tier")
    result = await view.group_by("tier").count()
    data = await result.data()
    pairs = dict(zip(data["tier"], data["_count"], strict=False))
    assert pairs["low"] == 2
    assert pairs["high"] == 3


# =============================================================================
# with_multi_if: n-way conditional column
# =============================================================================


# req: object, view, helpers, multi if, first match
async def test_with_multi_if_first_match_wins(ctx):
    """with_multi_if() takes the earliest matching branch, not the last."""
    obj = await create_object_from_value({"score": [95, 72, 45, 88, 60]})
    view = obj.with_multi_if(
        [("score >= 90", "'A'"), ("score >= 80", "'B'"), ("score >= 60", "'C'")],
        default="'F'",
        alias="grade",
    )
    data = await view.data()
    # 95 satisfies all three conditions and 88 satisfies two; both take the earliest.
    assert data["grade"] == ["A", "C", "F", "B", "C"]


# req: object, view, helpers, multi if, raw sql
async def test_with_multi_if_sql_conditions_and_results(ctx):
    """Branches are raw SQL: boolean operators in conditions, expressions in results."""
    obj = await create_object_from_value(
        {
            "price": [100.0, 200.0, 50.0, 80.0],
            "status": ["void", "ok", "ok", "ok"],
            "region": ["EU", "US", "EU", "APAC"],
            "is_member": [0, 1, 0, 1],
        }
    )
    view = obj.with_multi_if(
        [
            ("status = 'void' OR price = 0", "0.0"),
            ("is_member = 1 AND region IN ('EU', 'US')", "price * 0.8"),
            ("NOT (region = 'APAC') AND price >= 100", "price * 0.95"),
        ],
        default="price",
        alias="final_price",
        type="Float64",
    )
    data = await view.data()
    assert data["final_price"] == [0.0, 160.0, 50.0, 80.0]


# req: object, view, helpers, multi if, uint8
async def test_with_multi_if_bare_numeric_condition_rejected(ctx):
    """ClickHouse rejects a bare Int64 condition; ``col = 1`` is the UInt8 form that works."""
    obj = await create_object_from_value({"is_member": [0, 1]})
    with pytest.raises(Exception, match="Illegal type Int64 of argument"):  # noqa: B017 - chdb and HTTP raise different classes
        await obj.with_multi_if([("is_member", "'y'")], default="'n'", alias="m").data()

    view = obj.with_multi_if([("is_member = 1", "'y'")], default="'n'", alias="m")
    assert (await view.data())["m"] == ["n", "y"]


# req: object, view, helpers, multi if, empty
async def test_with_multi_if_empty_branches(ctx):
    """with_multi_if() requires at least one branch."""
    obj = await create_object_from_value({"score": [1, 2]})
    with pytest.raises(ValueError, match="branches must be non-empty"):
        obj.with_multi_if([], default="'F'", alias="grade")


# =============================================================================
# with_split_by_char: split string column into Array
# =============================================================================


# req: object, view, helpers, split
async def test_with_split_by_char(ctx):
    """with_split_by_char() splits a String column into Array(String)."""
    obj = await create_object_from_value({"tags": ["a,b,c", "d,e"]})
    view = obj.with_split_by_char("tags", ",")
    result = await view.data()
    assert result["tags_parts"] == [["a", "b", "c"], ["d", "e"]]


# req: object, view, helpers, alias
async def test_with_split_by_char_custom_alias(ctx):
    """with_split_by_char() accepts alias= override."""
    obj = await create_object_from_value({"csv": ["x:y", "z"]})
    view = obj.with_split_by_char("csv", ":", alias="parts")
    result = await view.data()
    assert result["parts"] == [["x", "y"], ["z"]]


# =============================================================================
# with_cast
# =============================================================================


# req: object, view, helpers, cast
# req: object, view, helpers, alias
@pytest.mark.parametrize(
    "records, to_type, nullable, alias, out_column, expected",
    [
        pytest.param(
            [{"n": "42"}, {"n": "bad"}, {"n": "7"}],
            "UInt32",
            True,
            None,
            "n_uint32",
            [42, None, 7],
            id="nullable",
        ),
        pytest.param([{"n": "42"}, {"n": "7"}], "UInt32", False, None, "n_uint32", [42, 7], id="not-nullable"),
        pytest.param([{"n": 42}, {"n": 7}], "String", False, None, "n_string", ["42", "7"], id="to-string"),
        pytest.param([{"n": "10"}, {"n": "20"}], "UInt32", False, "n_int", "n_int", [10, 20], id="alias"),
    ],
)
async def test_with_cast_method(ctx, records, to_type, nullable, alias, out_column, expected):
    obj = await create_object_from_value(records)
    result = await obj.with_cast("n", to_type, nullable=nullable, alias=alias).data()
    assert result[out_column] == expected


# =============================================================================
# Helper chaining and composition with where / group_by
# =============================================================================


async def test_string_helpers_chained(ctx):
    """String helpers chain: each adds its column from the original input."""
    obj = await create_object_from_value({"name": ["  Alice ", "BOB", " x"]})
    view = obj.with_lower("name").with_upper("name").with_length("name").with_trim("name")
    result = await view.data()
    assert result["name_lower"] == ["  alice ", "bob", " x"]
    assert result["name_upper"] == ["  ALICE ", "BOB", " X"]
    assert result["name_length"] == [8, 3, 2]
    assert result["name_trimmed"] == ["Alice", "BOB", "x"]


async def test_helper_chaining_after_where(ctx):
    """Helpers chained after where() compute only over the filtered rows."""
    obj = await create_object_from_value(
        {
            "name": ["Alice", "Bob", "Charlie"],
            "score": [90, 40, 70],
        }
    )
    view = obj.where("score > 50").with_lower("name").with_bucket("score", 50)
    result = await view.data()
    assert result["name_lower"] == ["alice", "charlie"]
    assert result["score_bucket"] == [1, 1]


async def test_with_bucket_group_by(ctx):
    """with_bucket() + group_by() for binned aggregation."""
    obj = await create_object_from_value(
        {
            "score": [5, 15, 25, 12, 22, 8],
            "amount": [100, 200, 300, 150, 250, 50],
        }
    )
    view = obj.with_bucket("score", 10)
    result = await view.group_by("score_bucket").sum("amount")
    data = await result.data()
    pairs = dict(zip(data["score_bucket"], data["amount"], strict=False))
    assert pairs[0] == 150  # scores 5, 8
    assert pairs[1] == 350  # scores 15, 12
    assert pairs[2] == 550  # scores 25, 22


# =============================================================================
# Vector distances: with_cosine_distance, with_l2_distance
# =============================================================================


# req: object, view, helpers, cosine
# req: object, view, helpers, l2
# req: object, view, helpers, distance, column
# req: object, view, helpers, distance, constant
@pytest.mark.parametrize(
    "helper, col_b, expected_col, expected",
    [
        pytest.param(Object.with_cosine_distance, "b", "a_b_cosine", [0.0, 1.0], id="cosine-columns"),
        pytest.param(Object.with_l2_distance, "b", "a_b_l2", [5.0, math.sqrt(2)], id="l2-columns"),
        pytest.param(Object.with_cosine_distance, [0.0, 1.0], "a_cosine", [0.2, 1.0], id="cosine-constant"),
        pytest.param(Object.with_l2_distance, [0.0, 0.0], "a_l2", [5.0, 1.0], id="l2-constant"),
    ],
)
async def test_distance_helpers(ctx, helper, col_b, expected_col, expected):
    obj = await create_object_from_value({"a": [[3.0, 4.0], [1.0, 0.0]], "b": [[6.0, 8.0], [0.0, 1.0]]})
    result = await helper(obj, "a", col_b).data()
    assert result[expected_col] == pytest.approx(expected)


# req: object, view, helpers, distance, empty
async def test_distance_helper_empty_constant_raises(ctx):
    obj = await create_object_from_value({"a": [[3.0, 4.0]]})
    with pytest.raises(ValueError, match="must not be empty"):
        obj.with_l2_distance("a", [])
