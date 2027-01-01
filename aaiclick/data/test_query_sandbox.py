"""Tests for aaiclick.data.query_sandbox — the scope check on a parsed query."""

from __future__ import annotations

import pytest

from aaiclick.data.query_sandbox import SandboxError, validate_scope
from aaiclick.data.scope import (
    SCOPE_GLOBAL,
    SCOPE_JOB,
    SCOPE_TEMP_NAMED,
    make_scoped_table_name,
)
from aaiclick.testing import tid

INTERMEDIATE_TABLE = "t_11111111111111111111"
TARGET_TABLE = "t_22222222222222222222"
PERSISTENT_INPUT = "p_raw_sales"
SCOPE = {PERSISTENT_INPUT, INTERMEDIATE_TABLE, TARGET_TABLE}


# The four scope shapes, built through their real producers. The guard reads
# table position from the parse tree rather than matching names, so these are
# regression cases for the shape-blind hole rather than the mechanism itself.
OUT_OF_SCOPE_ID = tid(8)
OUT_OF_SCOPE_TABLES: dict[str, str] = {
    # The unnamed-temp form has no factory; aaiclick/data/object/object.py builds it.
    "temp": f"t_{OUT_OF_SCOPE_ID.hex}",
    "temp-named": make_scoped_table_name(SCOPE_TEMP_NAMED, "orders", temp_id=OUT_OF_SCOPE_ID),
    "job": make_scoped_table_name(SCOPE_JOB, "payroll", job_id=tid(7)),
    "global": make_scoped_table_name(SCOPE_GLOBAL, "sales"),
}


@pytest.mark.parametrize("table", OUT_OF_SCOPE_TABLES.values(), ids=list(OUT_OF_SCOPE_TABLES))
async def test_validate_scope_rejects_out_of_scope_table(orch_ctx, table):
    """Every scoped-table shape aaiclick creates is rejected when out of scope.

    ClickHouse keeps every persistent table in one database, so reaching one
    of these is a read outside the scope.
    """
    with pytest.raises(SandboxError) as exc_info:
        await validate_scope(f"SELECT * FROM {table}", SCOPE)
    assert exc_info.value.kind == "out_of_scope"
    assert table in str(exc_info.value)


@pytest.mark.parametrize(
    "sql, function",
    [
        # Reads every persistent table in one call.
        pytest.param("SELECT * FROM merge(currentDatabase(), '^p_')", "merge", id="merge"),
        pytest.param("SELECT * FROM remote('h:9000', 'default', 'p_sales')", "remote", id="remote"),
        pytest.param("SELECT * FROM url('http://x/y', CSV, 'a String')", "url", id="url"),
        pytest.param("SELECT * FROM file('/etc/passwd', 'LineAsString')", "file", id="file"),
        pytest.param("SELECT * FROM cluster('c', currentDatabase(), 'p_sales')", "cluster", id="cluster"),
        # On the right of IN a table function sits outside table position.
        pytest.param(
            f"SELECT id FROM {TARGET_TABLE} WHERE id IN url('http://x/y', CSV, 'a String')", "url", id="in-url"
        ),
        pytest.param(
            f"SELECT id FROM {TARGET_TABLE} WHERE id NOT IN file('/etc/passwd', 'LineAsString')",
            "file",
            id="not-in-file",
        ),
    ],
)
async def test_validate_scope_rejects_table_functions(orch_ctx, sql, function):
    """A table function names its target in a string literal, not as an identifier.

    Nothing in table position is an identifier at all, so a guard that looks
    for table names sees an empty query. ``merge`` and ``cluster`` reach every
    table in the database; ``url`` and ``file`` reach outside it entirely.
    """
    with pytest.raises(SandboxError) as exc_info:
        await validate_scope(sql, SCOPE)
    assert exc_info.value.kind == "out_of_scope"
    assert function in str(exc_info.value)


@pytest.mark.parametrize(
    "sql, expected",
    [
        # Right table, but a database qualifier we cannot prove refers to ours.
        pytest.param(f"SELECT * FROM default.{PERSISTENT_INPUT}", f"default.{PERSISTENT_INPUT}", id="qualified"),
        # A CTE name is a table identifier that no scope contains.
        pytest.param(f"WITH c AS (SELECT 1) SELECT * FROM c JOIN {TARGET_TABLE} USING (x)", "c", id="cte"),
    ],
)
async def test_validate_scope_rejects_unknown_table_identifiers(orch_ctx, sql, expected):
    """Anything in table position must be a table of the scope, whatever it is."""
    with pytest.raises(SandboxError) as exc_info:
        await validate_scope(sql, SCOPE)
    assert exc_info.value.kind == "out_of_scope"
    assert expected in str(exc_info.value)


async def test_validate_scope_never_evaluates_sql_while_validating_scope(orch_ctx):
    """Scope validation parses the SQL; nothing in it runs first.

    The payload escapes a ``SELECT * FROM (EXPLAIN AST …)`` wrapper: close the
    parenthesis, append a statement, reopen one so the text parses. ``throwIf``
    builds its message at run time, so it reaches the error text only if that
    statement executed — a parse error just echoes the source.
    """
    with pytest.raises(SandboxError) as exc_info:
        await validate_scope("SELECT 1) UNION ALL SELECT throwIf(1, concat('exec', 'uted')) FROM (SELECT 1", SCOPE)
    assert exc_info.value.kind == "invalid_argument"
    assert "executed" not in str(exc_info.value)


async def test_validate_scope_reports_unparseable_sql(orch_ctx):
    """SQL ClickHouse cannot parse is rejected, not passed along unchecked."""
    with pytest.raises(SandboxError) as exc_info:
        await validate_scope(f"SELECT * FROM {TARGET_TABLE} WHERE (", SCOPE)
    assert exc_info.value.kind == "invalid_argument"


@pytest.mark.parametrize(
    "sql",
    [
        pytest.param(f"SELECT id FROM {TARGET_TABLE} WHERE id IN {OUT_OF_SCOPE_TABLES['global']}", id="in"),
        pytest.param(
            f"SELECT id FROM {TARGET_TABLE} WHERE id GLOBAL NOT IN {OUT_OF_SCOPE_TABLES['global']}", id="global-not-in"
        ),
        pytest.param(
            f"SELECT id FROM {TARGET_TABLE} WHERE in(id, {OUT_OF_SCOPE_TABLES['global']})", id="function-form"
        ),
        pytest.param(f"SELECT id FROM {TARGET_TABLE} WHERE id IN default.{PERSISTENT_INPUT}", id="qualified"),
    ],
)
async def test_validate_scope_rejects_in_with_out_of_scope_table(orch_ctx, sql):
    """``expr IN table`` reads the table without a table position.

    The bare-identifier form is an ``Identifier`` under the ``in`` function,
    never a ``TableExpression``, so a guard that only walks table positions
    lets it read any table in the database. Every IN-family function —
    ``nullIn``, ``globalNotNullIn``, the ``IgnoreSet`` variants — does the same.
    """
    with pytest.raises(SandboxError) as exc_info:
        await validate_scope(sql, SCOPE)
    assert exc_info.value.kind == "out_of_scope"


@pytest.mark.parametrize(
    "sql",
    [
        pytest.param(f"SELECT id FROM {TARGET_TABLE} SETTINGS max_execution_time = 0", id="top-level"),
        pytest.param(f"SELECT id FROM (SELECT id FROM {TARGET_TABLE} SETTINGS max_result_rows = 0)", id="subquery"),
    ],
)
async def test_validate_scope_rejects_settings_clause(orch_ctx, sql):
    """A query-level SETTINGS clause outranks the caps sent beside the query.

    ``readonly=2`` permits settings changes, and ClickHouse applies a clause in
    the text over settings sent beside the query, so the caller could lift its
    own execution-time and result-row limits.
    """
    with pytest.raises(SandboxError) as exc_info:
        await validate_scope(sql, SCOPE)
    assert exc_info.value.kind == "invalid_argument"
    assert "SETTINGS" in str(exc_info.value)


@pytest.mark.parametrize(
    "sql",
    [
        # A SELECT against a p_* persistent input must pass the scope check.
        pytest.param(f"SELECT id FROM {PERSISTENT_INPUT}", id="persistent-input"),
        # A keyword inside a single-quoted literal (e.g. 'INSERT') must not be rejected.
        pytest.param(
            f"SELECT id FROM {TARGET_TABLE} WHERE event_type = 'INSERT'",
            id="keyword-in-string-literal",
        ),
        pytest.param(
            f"SELECT id FROM {TARGET_TABLE} WHERE name = 'a;b'",
            id="semicolon-in-string-literal",
        ),
        # A table-id-shaped token inside a literal must not trigger out_of_scope.
        pytest.param(
            f"SELECT id FROM {TARGET_TABLE} WHERE ref = 't_99999999999999999999'",
            id="table-id-in-string-literal",
        ),
        # Columns are not table positions, so a scope-prefixed column name is
        # simply a column — p_value included, which no name pattern could allow.
        pytest.param(
            f"SELECT t_start, j_id, p_value FROM {TARGET_TABLE}",
            id="columns-named-like-scoped-tables",
        ),
        # A derived table parses to a Subquery in table position, so it is the
        # rewrite the out-of-scope message points a rejected CTE at.
        pytest.param(
            f"SELECT * FROM (SELECT id FROM {TARGET_TABLE}) AS s",
            id="derived-table-subquery",
        ),
        # The IN-with-table form against a table of the scope is an ordinary in-scope read.
        pytest.param(
            f"SELECT id FROM {TARGET_TABLE} WHERE id IN {INTERMEDIATE_TABLE}",
            id="in-with-scope-table",
        ),
        # A value list of columns parses to Function tuple, not a table function.
        pytest.param(
            f"SELECT id FROM {TARGET_TABLE} WHERE id IN (id, id + 1)",
            id="in-with-value-tuple",
        ),
    ],
)
async def test_validate_scope_accepts_valid_select(orch_ctx, sql):
    await validate_scope(sql, SCOPE)
