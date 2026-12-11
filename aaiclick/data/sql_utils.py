"""
aaiclick.data.sql_utils - SQL utility functions for safe identifier and literal handling.
"""

import re
from datetime import UTC, datetime

# --- SQL text guards (shared by the lineage query sandbox and the viewer) ---

COMMENT_RE = re.compile(r"--[^\n]*|/\*.*?\*/", re.DOTALL)
# Single-quoted SQL string literal with '' or \' escape handling.
STRING_LITERAL_RE = re.compile(r"'(?:\\.|''|[^'\\])*'", re.DOTALL)
FORBIDDEN_KEYWORDS_RE = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|TRUNCATE|ALTER|CREATE|RENAME|ATTACH|"
    r"DETACH|OPTIMIZE|GRANT|REVOKE|USE|SET|SYSTEM|KILL|REPLACE|EXCHANGE)\b",
    re.IGNORECASE,
)
# A WHERE expression has no table position unless it opens a subquery; refusing
# these keywords is what keeps an object-scoped query inside its object.
SUBQUERY_KEYWORDS_RE = re.compile(r"\b(SELECT|FROM|JOIN|UNION|WITH)\b", re.IGNORECASE)
# Any quoted token — string literal or backtick/double-quoted identifier —
# matched in one left-to-right pass so a quote inside one cannot open another.
QUOTED_TOKEN_RE = re.compile(STRING_LITERAL_RE.pattern + r"|`(?:\\.|``|[^`\\])*`|\"(?:\\.|\"\"|[^\"\\])*\"", re.DOTALL)
# ClickHouse comment openers: ``--``, ``/*`` and ``#``.
COMMENT_OPENER_RE = re.compile(r"--|/\*|#")


def normalize_sql_for_scan(sql: str) -> str:
    """Strip comments and string literals so keyword / scope regex passes don't
    trip on them — ``WHERE event = 'INSERT'`` must not look like DML."""
    return STRING_LITERAL_RE.sub("''", COMMENT_RE.sub(" ", sql))


def validate_where_expression(expr: str) -> str | None:
    """The reason ``expr`` is not a single boolean expression, or ``None``.

    The expression is spliced in as ``WHERE (<expr>)``, so it must not close
    that parenthesis or comment out what follows it. Rejects comments,
    unbalanced parentheses, statement separators, DDL/DML keywords, and any
    subquery keyword.
    """
    bare = QUOTED_TOKEN_RE.sub(" 0 ", expr)
    if any(quote in bare for quote in "'`\""):
        return "Unterminated quote in a where expression."
    if COMMENT_OPENER_RE.search(bare):
        return "Comments are not allowed in a where expression."
    depth = 0
    for char in bare:
        depth += {"(": 1, ")": -1}.get(char, 0)
        if depth < 0:
            break
    if depth != 0:
        return "Unbalanced parentheses in a where expression."
    if ";" in bare:
        return "Only a single expression is allowed."
    if FORBIDDEN_KEYWORDS_RE.search(bare):
        return "DDL/DML keywords are rejected in a where expression."
    if SUBQUERY_KEYWORDS_RE.search(bare):
        return "Subqueries are not allowed in a where expression."
    return None


def quote_identifier(name: str) -> str:
    """Backtick-quote a ClickHouse identifier, escaping internal backticks and
    backslashes (ClickHouse reads a backslash inside backticks as an escape)."""
    return "`" + name.replace("\\", "\\\\").replace("`", "``") + "`"


def quote_sql_literal(value: str) -> str:
    """Escape a Python string and wrap it as a single-quoted SQL literal.

    Handles both backslashes and single quotes, so it is safe for arbitrary
    user input inlined into SQL text. The only string-literal helper: a
    quote-only escape leaves a trailing backslash to neutralise the closing
    quote.
    """
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def settings_clause(settings: dict[str, str | int] | None) -> str:
    """A ``SETTINGS k=v, ...`` clause, or ``""`` without settings.

    Integer/float values are unquoted; strings are single-quoted.
    """
    if not settings:
        return ""
    parts = []
    for key, val in settings.items():
        # The name is inlined unquoted, so it must not be able to carry SQL.
        if not (key.isascii() and key.isidentifier()):
            raise ValueError(f"Invalid ClickHouse setting name {key!r}")
        if isinstance(val, bool):
            parts.append(f"{key}={1 if val else 0}")
        elif isinstance(val, (int, float)):
            parts.append(f"{key}={val}")
        else:
            parts.append(f"{key}={quote_sql_literal(str(val))}")
    return f"SETTINGS {', '.join(parts)}"


def naive_utc(dt: datetime) -> datetime:
    """Coerce a datetime to the storage convention — naive UTC."""
    return dt.astimezone(UTC).replace(tzinfo=None) if dt.tzinfo else dt


def sql_literal(value: bool | int | float | str | datetime) -> str:
    """Render a Python scalar as an untyped ClickHouse literal.

    Datetimes become a naive-UTC ``'YYYY-MM-DD HH:MM:SS.ffffff'`` string;
    wrap the result in a CAST when the column type matters.
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return quote_sql_literal(naive_utc(value).strftime("%Y-%m-%d %H:%M:%S.%f"))
    if isinstance(value, str):
        return quote_sql_literal(value)
    if isinstance(value, (int, float)):
        return str(value)
    raise TypeError(f"Unsupported literal type: {type(value).__name__}")
