"""Tests for aaiclick.data.scope helpers."""

from __future__ import annotations

import pytest

from aaiclick.data.scope import (
    JOB_SCOPED_RE,
    TEMP_NAMED_RE,
    is_persistent_table,
    make_scoped_table_name,
    name_from_table,
    scope_of,
)
from aaiclick.testing import tid


# req: object, scope, from name
# req: object, scope, table name, temp
@pytest.mark.parametrize(
    "table, expected",
    [
        pytest.param("t_123", "temp", id="temp-before-uuids"),
        pytest.param("t_0000000000007000800000000000002a", "temp", id="temp"),
        pytest.param("t_orders_0000000000007000800000000000002a", "temp_named", id="temp-named"),
        pytest.param("t_orders_123", "temp_named", id="temp-named-before-uuids"),
        pytest.param("t_my_table_999999999999", "temp_named", id="temp-named-multi-part"),
        pytest.param("t_CamelCase_42", "temp_named", id="temp-named-camel-case"),
        pytest.param("p_foo", "global", id="global"),
        pytest.param("p_7_sales", "global", id="global-digit-leading-name"),
        pytest.param("p_user_catalog", "global", id="global-multi-part"),
        pytest.param("j_0000000000007000800000000000002a_bar", "job", id="job"),
        pytest.param("j_000000000000700080000000499602d2_my_table", "job", id="job-multi-part"),
        # The regex requires digits + underscore after 'j_' to qualify as job-scoped.
        pytest.param("j_nodigit_foo", "temp", id="job-prefix-without-digits"),
        pytest.param("j_42nopost", "temp", id="job-prefix-without-suffix"),
        pytest.param("other_table", "temp", id="unrecognised-prefix"),
    ],
)
def test_scope_of(table, expected):
    assert scope_of(table) == expected


def test_is_persistent_table():
    assert is_persistent_table("p_foo") is True
    assert is_persistent_table("j_00000000000070008000000000000001_bar") is True
    assert is_persistent_table("t_100") is False
    assert is_persistent_table("t_named_100") is False
    assert is_persistent_table("anything_else") is False


def test_job_scoped_regex():
    assert JOB_SCOPED_RE.match("j_00000000000070008000000000000001_a")
    assert JOB_SCOPED_RE.match("j_0000000000007000800000003ade68b1_table_name")
    assert not JOB_SCOPED_RE.match("j_bar")
    assert not JOB_SCOPED_RE.match("p_1_x")


def test_temp_named_regex():
    assert TEMP_NAMED_RE.match("t_foo_0000000000007000800000000000002a")
    assert TEMP_NAMED_RE.match("t_foo_42")
    assert TEMP_NAMED_RE.match("t_my_table_987654321")
    # Trailing must be an id
    assert not TEMP_NAMED_RE.match("t_foo_bar")
    # A bare id is plain temp, not temp_named
    assert not TEMP_NAMED_RE.match("t_42")
    assert not TEMP_NAMED_RE.match("t_0000000000007000800000000000002a")
    # Name must start with letter/underscore
    assert not TEMP_NAMED_RE.match("t_1foo_42")


# req: object, scope, table name, global
# req: object, scope, table name, job
# req: object, scope, table name, temp named
@pytest.mark.parametrize(
    "scope, ids, expected",
    [
        pytest.param("global", {}, "p_foo", id="global"),
        pytest.param("job", {"job_id": tid(42)}, "j_0000000000007000800000000000002a_foo", id="job"),
        pytest.param("temp_named", {"temp_id": tid(42)}, "t_foo_0000000000007000800000000000002a", id="temp-named"),
    ],
)
def test_make_scoped_table_name(scope, ids, expected):
    assert make_scoped_table_name(scope, "foo", **ids) == expected


@pytest.mark.parametrize(
    "scope, match",
    [
        pytest.param("job", "scope='job' requires a job_id", id="job-without-job-id"),
        pytest.param("temp_named", "scope='temp_named' requires a temp_id", id="temp-named-without-temp-id"),
    ],
)
def test_make_scoped_table_name_missing_required_id_raises(scope, match):
    with pytest.raises(ValueError, match=match):
        make_scoped_table_name(scope, "foo")


@pytest.mark.parametrize(
    "table, expected",
    [
        pytest.param("p_orders", "orders", id="global"),
        pytest.param("p_user_catalog", "user_catalog", id="global-multi-part"),
        pytest.param("p__5_x", "_5_x", id="global-leading-underscore-name"),
        pytest.param("j_00000000000070008000000000003039_staging", "staging", id="job"),
        pytest.param("j_00000000000070008000000000003039_multi_part_name", "multi_part_name", id="job-multi-part"),
        pytest.param("t_orders_0000000000007000800000000000002a", "orders", id="temp-named"),
        pytest.param("t_orders_42", "orders", id="temp-named-before-uuids"),
        pytest.param("t_my_table_999999999999", "my_table", id="temp-named-multi-part"),
        # A plain temp table carries no name, so the table itself is returned.
        pytest.param("t_9999999999", "t_9999999999", id="temp-falls-back-to-table"),
    ],
)
def test_name_from_table(table, expected):
    assert name_from_table(table) == expected


def test_make_scoped_table_name_ignores_ids_it_does_not_need():
    """Only the scope that needs an id reads it — a stray one is not encoded."""
    assert make_scoped_table_name("global", "x", job_id=tid(42), temp_id=tid(99)) == "p_x"
    assert make_scoped_table_name("job", "x", job_id=tid(42), temp_id=tid(99)) == "j_0000000000007000800000000000002a_x"
