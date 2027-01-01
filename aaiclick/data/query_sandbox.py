"""
aaiclick.data.query_sandbox - Scope check for SQL built around a caller's text.

The viewer puts a caller's ``where`` into a ``SELECT`` over one object.
``validate_scope`` accepts the statement only when every table it reads is in
the caller's scope — ClickHouse parses the SQL and the check reads table
references off the parse tree. A refused query raises ``SandboxError``.

See ``docs/architecture/viewer.md`` — "Query".
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Literal, NamedTuple

from .object_context.ch_client import query_text

logger = logging.getLogger(__name__)

SandboxErrorKind = Literal["out_of_scope", "invalid_argument"]


class SandboxError(Exception):
    """A query the sandbox refuses; ``kind`` names the rule it broke."""

    def __init__(self, kind: SandboxErrorKind, message: str) -> None:
        super().__init__(message)
        self.kind = kind


READONLY_SETTINGS = {"readonly": 2, "allow_ddl": 0}
"""Read-only enforced in the engine, so the text guards are a first line rather
than the only one. Level 2 rather than 1 because 1 also forbids the settings
sent alongside the query."""

_AST_TABLE_EXPRESSION = "TableExpression"
_AST_TABLE_IDENTIFIER = "TableIdentifier "
_AST_IDENTIFIER = "Identifier "
_AST_FUNCTION = "Function "
_AST_SUBQUERY = "Subquery"
# A SETTINGS clause, at any depth, parses to this node.
_AST_SETTINGS = "Set"
# Every IN-family function ClickHouse exposes — in, notIn, globalIn,
# nullIn, globalNotNullIn, inIgnoreSet, … — reads a table named on its right.
_IN_FUNCTION_RE = re.compile(r"^(global)?(not)?(null)?in(ignoreset)?$", re.IGNORECASE)
# Value-list constructors on the right of IN: ``x IN (a, b)`` parses to ``tuple``.
_IN_VALUE_FUNCTIONS = frozenset({"tuple", "array"})


async def _explain_ast(sql: str) -> list[str]:
    """Lines of ``sql``'s ``EXPLAIN AST`` dump — a parse, never an evaluation.

    Fetched with no format so the driver appends none: a ``FORMAT`` after an
    ``EXPLAIN`` binds to the explained query and shows up in its AST. A
    ``SELECT * FROM (EXPLAIN AST …)`` wrapper would keep it outside, but lets
    ``sql`` close the parenthesis and run its own statement.
    """
    return (await query_text(f"EXPLAIN AST {sql}")).splitlines()


class _AstRow(NamedTuple):
    indent: int
    text: str


def _ast_rows(ast_lines: Iterable[str]) -> list[_AstRow]:
    """``EXPLAIN AST`` is an indented tree, one node per row, one space per level."""
    return [_AstRow(len(line) - len(line.lstrip(" ")), line.strip()) for line in ast_lines]


def _node_name(text: str) -> str:
    """Drop the printer's trailing ``(alias a)`` / ``(children N)`` annotations."""
    return text.split(" (")[0]


def _direct_children(rows: list[_AstRow], index: int) -> list[int]:
    """Indexes of the rows one level below ``rows[index]``."""
    indent = rows[index].indent
    children = []
    for child_index in range(index + 1, len(rows)):
        child_indent = rows[child_index].indent
        if child_indent <= indent:
            break
        if child_indent == indent + 1:
            children.append(child_index)
    return children


@dataclass
class _TableReads:
    """Everything in a parse tree that reads a table, plus the one clause that lifts the caps."""

    tables: set[str] = field(default_factory=set)
    """``TableIdentifier`` names in table position."""
    functions: set[str] = field(default_factory=set)
    """Table functions in table position or on the right of IN — ``merge``, ``remote``, ``url``, …"""
    opaque: set[str] = field(default_factory=set)
    """Table expressions of a kind this walk does not recognize."""
    in_tables: set[str] = field(default_factory=set)
    """Bare identifiers on the right of an IN-family function.

    ``expr IN name`` reads a table without a table position: the name is an
    ``Identifier`` operand, never a ``TableExpression``. ClickHouse reads it
    as a table when one exists by that name and as an array column otherwise;
    the parse tree cannot tell the two apart, so each is treated as a table.
    """
    has_settings: bool = False


def _table_reads(rows: list[_AstRow]) -> _TableReads:
    """One pass over an ``EXPLAIN AST`` dump.

    A ``TableExpression`` is what sits in table position, and its single child
    (the next row) says which kind it is: ``TableIdentifier <name>``,
    ``Subquery``, or ``Function <name>`` for a table function.
    """
    reads = _TableReads()
    for index, row in enumerate(rows):
        name = _node_name(row.text)
        if name == _AST_SETTINGS:
            reads.has_settings = True
        elif name == _AST_TABLE_EXPRESSION:
            if index + 1 == len(rows) or rows[index + 1].indent != row.indent + 1:
                continue
            child = _node_name(rows[index + 1].text)
            if child.startswith(_AST_TABLE_IDENTIFIER):
                reads.tables.add(child.removeprefix(_AST_TABLE_IDENTIFIER))
            elif child.startswith(_AST_FUNCTION):
                reads.functions.add(child.removeprefix(_AST_FUNCTION))
            elif not child.startswith(_AST_SUBQUERY):
                reads.opaque.add(child)
        elif name.startswith(_AST_FUNCTION) and _IN_FUNCTION_RE.match(name.removeprefix(_AST_FUNCTION)):
            for operands in _direct_children(rows, index):
                args = _direct_children(rows, operands)
                if len(args) != 2:
                    continue
                right = _node_name(rows[args[1]].text)
                if right.startswith(_AST_IDENTIFIER):
                    reads.in_tables.add(right.removeprefix(_AST_IDENTIFIER))
                elif right.startswith(_AST_FUNCTION):
                    # ``x IN url(...)`` runs a table function outside table position.
                    function = right.removeprefix(_AST_FUNCTION)
                    if function not in _IN_VALUE_FUNCTIONS:
                        reads.functions.add(function)
    return reads


async def validate_scope(sql: str, scope_tables: set[str]) -> None:
    """Raise unless every table ``sql`` reads is in ``scope_tables``.

    ClickHouse parses the SQL (``EXPLAIN AST``) and this reads the table
    positions off the tree, so the check is positive: anything in table
    position that is not a known in-scope table is rejected, including table
    functions such as ``merge`` / ``remote`` / ``url`` / ``file``, which name
    their targets in string literals rather than as identifiers.

    Parsing with the engine that will run the query is deliberate — a
    second-guessing parser that disagreed with ClickHouse would be a bypass.

    The right-hand side of ``IN`` is held to the same check — see
    ``_TableReads.in_tables`` for why an array column is rejected there too.
    A function there is a table function unless it builds a value list
    (``tuple`` / ``array``), so ``x IN url(...)`` is rejected like ``FROM url(...)``.

    A CTE name is a table identifier no scope contains, so ``WITH`` queries are
    rejected; a subquery in ``FROM`` parses to a ``Subquery`` and is allowed.

    A ``SETTINGS`` clause is rejected at any depth: ``readonly=2`` permits
    settings changes, and a clause in the text outranks the caps the caller
    sends beside the query.
    """
    try:
        reads = _table_reads(_ast_rows(await _explain_ast(sql)))
    except Exception as exc:
        logger.debug("EXPLAIN AST failed for sandboxed SQL", exc_info=True)
        raise SandboxError("invalid_argument", f"Could not parse SQL: {exc}") from exc

    if reads.has_settings:
        raise SandboxError(
            "invalid_argument", "A SETTINGS clause is not permitted; the caller sets the execution caps."
        )
    if reads.functions:
        listed = ", ".join(sorted(reads.functions))
        raise SandboxError("out_of_scope", f"Table functions are not permitted: {listed}.")

    # Fail closed: an opaque table expression is not provably in scope.
    in_unknown = reads.in_tables - scope_tables
    unknown = (reads.tables - scope_tables) | reads.opaque | in_unknown
    if unknown:
        listed = ", ".join(sorted(unknown)[:3])
        hint = " IN <identifier> reads a table; for an array column use has(column, value)." if in_unknown else ""
        raise SandboxError("out_of_scope", f"Tables not in scope: {listed}.{hint}")
