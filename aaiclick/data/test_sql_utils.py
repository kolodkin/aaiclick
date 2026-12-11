"""SQL text guards in ``aaiclick.data.sql_utils``."""

from __future__ import annotations

import pytest

from aaiclick.data.sql_utils import quote_identifier, quote_sql_literal, settings_clause, validate_where_expression


@pytest.mark.parametrize(
    "value, expected",
    [
        pytest.param("plain", "'plain'", id="plain"),
        pytest.param("it's", "'it\\'s'", id="quote"),
        # A trailing backslash must not swallow the closing quote.
        pytest.param("x\\", "'x\\\\'", id="trailing-backslash"),
        pytest.param("a\\'b", "'a\\\\\\'b'", id="backslash-then-quote"),
    ],
)
def test_quote_sql_literal(value, expected):
    assert quote_sql_literal(value) == expected


@pytest.mark.parametrize(
    "expr",
    [
        pytest.param("amount > 100 AND name = 'x'", id="plain"),
        pytest.param("event = 'DROP TABLE'", id="keyword-inside-literal"),
        pytest.param("p_value > 1 AND t_stamp < now()", id="prefixed-column-names"),
        pytest.param("replaceAll(name, 'a', 'b') = 'x'", id="function-call"),
        pytest.param("note = '-- ) # /*' AND `odd)col#` = 1", id="markers-inside-literal-and-identifier"),
        pytest.param("(a = 1 OR b = 2) AND (c = 3)", id="balanced-parentheses"),
    ],
)
def test_validate_where_expression_accepts(expr):
    assert validate_where_expression(expr) is None


@pytest.mark.parametrize(
    "expr",
    [
        pytest.param("1 = 1; DROP TABLE x", id="statement-separator"),
        pytest.param("id IN (SELECT id FROM p_secret)", id="subquery"),
        pytest.param("EXISTS (SELECT 1)", id="exists-subquery"),
        pytest.param("a = 1 UNION ALL SELECT 1", id="union"),
        pytest.param("DELETE FROM x", id="dml"),
        pytest.param("1) --", id="close-paren-and-comment"),
        pytest.param("1) OR (1", id="close-and-reopen-paren"),
        pytest.param("(1", id="unclosed-paren"),
        pytest.param("1 /* x */", id="block-comment"),
        pytest.param("1 # x", id="hash-comment"),
        pytest.param("`a'` = 1) -- '", id="quote-inside-identifier"),
        pytest.param("x = 'open", id="unterminated-literal"),
    ],
)
def test_validate_where_expression_rejects(expr):
    assert validate_where_expression(expr) is not None


@pytest.mark.parametrize(
    "settings, expected",
    [
        pytest.param(None, "", id="none"),
        pytest.param({"max_http_get_redirects": 10}, "SETTINGS max_http_get_redirects=10", id="int"),
        pytest.param({"a": True, "b": "x'y"}, "SETTINGS a=1, b='x\\'y'", id="bool-and-string"),
    ],
)
def test_settings_clause(settings, expected):
    assert settings_clause(settings) == expected


@pytest.mark.parametrize("name", ["x; DROP", pytest.param("é", id="non-ascii"), ""])
def test_settings_clause_rejects_bad_name(name):
    """The name is inlined unquoted, so it must not be able to carry SQL."""
    with pytest.raises(ValueError, match="Invalid ClickHouse setting name"):
        settings_clause({name: 1})


@pytest.mark.parametrize(
    "name, expected",
    [
        pytest.param("plain", "`plain`", id="plain"),
        pytest.param("b`c", "`b``c`", id="backtick"),
        # ClickHouse reads a backslash inside backticks as an escape.
        pytest.param("a\\b", "`a\\\\b`", id="backslash"),
    ],
)
def test_quote_identifier(name, expected):
    assert quote_identifier(name) == expected
