"""
aaiclick.data.models - Data models and type definitions for the aaiclick framework.

This module provides dataclasses, type literals, and constants used throughout the framework.
"""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal, NamedTuple, Optional

from pydantic import ConfigDict

from ..api_model import ApiModel
from .url_utils import StorageType

# ClickHouse column type literals
ColumnType = Literal[
    "UInt8",
    "UInt16",
    "UInt32",
    "UInt64",
    "Int8",
    "Int16",
    "Int32",
    "Int64",
    "Float32",
    "Float64",
    "String",
    "FixedString",
    "Date",
    "DateTime",
    "DateTime64",
    "Bool",
    "UUID",
    "Array",
    "Tuple",
    "Map",
    "Nested",
]

# Bit width of every integer type ClickHouse promotes between; Bool promotes
# as an 8-bit unsigned integer.
INT_BITS: dict[str, int] = {
    "Bool": 8,
    "UInt8": 8,
    "Int8": 8,
    "UInt16": 16,
    "Int16": 16,
    "UInt32": 32,
    "Int32": 32,
    "UInt64": 64,
    "Int64": 64,
}

# Type category sets for runtime type checking
INT_TYPES = frozenset(INT_BITS)
FLOAT_TYPES = frozenset({"Float32", "Float64"})
DATE_TYPES = frozenset({"DateTime64(3, 'UTC')"})
NUMERIC_TYPES = INT_TYPES | FLOAT_TYPES

# Fieldtype constants
FIELDTYPE_SCALAR = "s"
FIELDTYPE_ARRAY = "a"
FIELDTYPE_DICT = "d"
ColumnFieldtype = Literal["s", "a"]
Fieldtype = Literal["s", "a", "d"]

# Reserved column name for the optional row-id added by ``aai_id=True``.
# Operators check the source schema for this name to decide whether to
# propagate it to the result, and ``order_by`` falls back to it when present.
AAI_ID_COLUMN = "aai_id"


class ColumnInfo(ApiModel):
    """Column definition including base type, nullability, array wrapping, and cardinality.

    Attributes:
        type: Base ClickHouse element type (e.g., 'Int64', 'String')
        nullable: Whether the column allows NULL values
        array: Nesting depth of Array wrapping. ``0`` means plain column,
               ``1`` means ``Array(T)``, ``2`` means ``Array(Array(T))``, etc.
               Bool ``True``/``False`` are accepted as ``1``/``0`` for convenience.
        low_cardinality: Whether to use LowCardinality encoding
        fieldtype: Per-column fieldtype — scalar or array. Replaces the YAML-comment
                   fieldtype stored in ClickHouse today; populated from the registry's
                   schema_doc once Phase 3 writes it.
    """

    model_config = ConfigDict(frozen=True)

    type: str
    nullable: bool = False
    array: int = 0
    low_cardinality: bool = False
    description: str = ""
    fieldtype: ColumnFieldtype = FIELDTYPE_SCALAR
    default: str | None = None  # ClickHouse DEFAULT expression, e.g. "now64(3)"

    def __init__(self, type: str | None = None, /, **kwargs):
        # Accept positional ``type`` so dataclass-era call sites like
        # ``ColumnInfo("Int64", nullable=True)`` keep working.
        if type is not None:
            kwargs["type"] = type
        super().__init__(**kwargs)

    def with_fieldtype(self, fieldtype: ColumnFieldtype) -> "ColumnInfo":
        """Return a copy with ``fieldtype`` replaced."""
        return self.model_copy(update={"fieldtype": fieldtype})

    def ch_type(self) -> str:
        """Return the ClickHouse DDL type string.

        Examples:
            ColumnInfo('Int64').ch_type()                          -> 'Int64'
            ColumnInfo('Int64', nullable=True).ch_type()           -> 'Nullable(Int64)'
            ColumnInfo('Int64', array=True).ch_type()              -> 'Array(Int64)'
            ColumnInfo('Int64', array=2).ch_type()                 -> 'Array(Array(Int64))'
            ColumnInfo('Int64', nullable=True, array=True).ch_type() -> 'Array(Nullable(Int64))'
            ColumnInfo('String', low_cardinality=True).ch_type()   -> 'LowCardinality(String)'
            ColumnInfo('String', nullable=True, low_cardinality=True).ch_type()
                -> 'Array(LowCardinality(Nullable(String)))' if array else 'LowCardinality(Nullable(String))'
        """
        base = self.type
        if self.nullable:
            base = f"Nullable({base})"
        if self.low_cardinality:
            base = f"LowCardinality({base})"
        depth = int(self.array)
        for _ in range(depth):
            base = f"Array({base})"
        return base


# Source-of-truth ColumnInfo for the optional aai_id row-id column.
# ``object_context.create_object_from_value(aai_id=True)`` injects this
# directly; binary operators propagate it onto result tables via
# ``info.model_copy(update={"default": None})`` (no DEFAULT — values come
# from INSERT, not generated per-row).
AAI_ID_INFO = ColumnInfo(
    type="UInt64",
    fieldtype=FIELDTYPE_ARRAY,
    default="generateSnowflakeID()",
)


class FieldSpec(NamedTuple):
    """Field specification for overriding inferred column properties.

    Used with ``create_object_from_value(fields=...)`` to control nullable
    and low_cardinality flags without manually specifying the full schema.

    Attributes:
        nullable: Whether the column allows NULL values.
        low_cardinality: Whether to use LowCardinality encoding.
        type: Override the inferred ClickHouse base type (e.g., 'Float32' instead of 'Float64').
    """

    nullable: bool = False
    low_cardinality: bool = False
    type: str | None = None


class Computed(NamedTuple):
    """A computed column definition: ClickHouse type + SQL expression."""

    type: str
    expression: str


class LimitBy(NamedTuple):
    """A per-group row cap: ClickHouse ``LIMIT limit BY by``."""

    limit: int
    by: str


# What ``limit=`` accepts: a row count, or a per-group cap (a plain ``(n, expr)`` tuple converts to ``LimitBy``).
LimitArg = int | LimitBy | tuple[int, str]


class Branch(NamedTuple):
    """One condition/result pair in a ``multiIf`` chain.

    Attributes:
        condition: SQL boolean expression, e.g. ``"score >= 90"``.
        result: SQL value when the condition holds — a literal (``"'A'"``),
            a column, or an expression (``"price * 0.9"``).
    """

    condition: str
    result: str


def parse_ch_type(type_str: str) -> "ColumnInfo":
    """Parse a ClickHouse type string into a ColumnInfo.

    Handles plain types ('Int64'), nullable ('Nullable(Int64)'),
    array ('Array(Int64)'), nested arrays ('Array(Array(Int64))'),
    low cardinality ('LowCardinality(String)'),
    and combinations ('Array(LowCardinality(Nullable(String)))').

    Args:
        type_str: ClickHouse type string from system.columns

    Returns:
        ColumnInfo with extracted base type, nullable, array depth, and low_cardinality flags
    """
    array = 0
    while type_str.startswith("Array(") and type_str.endswith(")"):
        array += 1
        type_str = type_str[6:-1]

    low_cardinality = False
    if type_str.startswith("LowCardinality(") and type_str.endswith(")"):
        low_cardinality = True
        type_str = type_str[15:-1]

    nullable = False
    if type_str.startswith("Nullable(") and type_str.endswith(")"):
        nullable = True
        type_str = type_str[9:-1]

    return ColumnInfo(type=type_str, nullable=nullable, array=array, low_cardinality=low_cardinality)


# ClickHouse engine constants
ENGINE_MERGE_TREE = "MergeTree"
ENGINE_AGGREGATING_MERGE_TREE = "AggregatingMergeTree"
ENGINE_MEMORY = "Memory"
ENGINES = [ENGINE_MERGE_TREE, ENGINE_AGGREGATING_MERGE_TREE, ENGINE_MEMORY]
EngineType = Literal["MergeTree", "AggregatingMergeTree", "Memory"]
ENGINE_DEFAULT = ENGINE_MERGE_TREE

# Orient constants for data() method
ORIENT_DICT = "dict"
ORIENT_RECORDS = "records"

# GroupBy aggregation operator constants
GB_SUM = "sum"
GB_MEAN = "mean"
GB_MIN = "min"
GB_MAX = "max"
GB_COUNT = "count"
GB_STD = "std"
GB_VAR = "var"
GB_ANY = "any"
GB_GROUP_ARRAY_DISTINCT = "group_array_distinct"
GroupByOpType = Literal["sum", "mean", "min", "max", "count", "std", "var", "any", "group_array_distinct"]


# Named tuple for (operator, alias) aggregation entries
class Agg(NamedTuple):
    op: GroupByOpType
    alias: str


# Aggregation spec: plain op, single Agg, or list of Agg
AggSpec = GroupByOpType | Agg | list[Agg]

# Value type aliases for factory functions
ValueScalarType = int | float | bool | str | datetime
ValueListType = list[int] | list[float] | list[bool] | list[str] | list[datetime]
# Recursive: a dict value may itself be a scalar, a homogeneous list, a nested
# dict, or a list of nested dicts (flattened to dot-notation columns upstream).
# Forward reference, not a PEP 695 `type` statement: that needs 3.12 and the
# minimum is 3.11.
ValueDictType = dict[str, "ValueScalarType | ValueListType | ValueDictType | list[ValueDictType]"]
ValueRecordType = list[ValueDictType]
ValueType = ValueScalarType | ValueListType | ValueDictType | ValueRecordType


@dataclass
class QueryInfo:
    """
    Query information for database operations.

    Couples the data source (which may be a subquery) with the base table name
    and schema metadata. This makes it easier to pass all required values together
    in operator operations without querying system tables.

    Attributes:
        source: Data source - either a table name or a wrapped subquery like "(SELECT ...)"
        base_table: Base table name (always a simple table name)
        value_column: Column name containing the value ("value" or a dict field name)
        fieldtype: Fieldtype of the value column ('s' for scalar, 'a' for array)
        value_type: ClickHouse type of the value column (e.g., 'Int64', 'Float64')
    """

    source: str
    base_table: str
    value_column: str
    fieldtype: str
    value_type: str
    nullable: bool = False
    row_source: str = ""  # Table or "(SELECT ...)" of the rows with every column projected (no field selection)
    order_by: str | None = None  # Populated from View._order_by — cross-table row_number() uses it
    aai_id_info: Optional["ColumnInfo"] = None  # Source's aai_id ColumnInfo when present — operators propagate it

    def same_rows_as(self, other: "QueryInfo") -> bool:
        """True when both operands read the same rows through the same projection.

        Such operands pair row-for-row in a single SELECT over ``row_source``.
        A literal has no ``row_source`` and never matches — not even another literal.
        """
        return bool(self.row_source) and self.row_source == other.row_source


@dataclass
class IngestQueryInfo(QueryInfo):
    """
    Extended QueryInfo carrying full column schema for concat/insert operations.

    Adds column metadata so concat_objects_db and insert_objects_db can validate
    schemas without querying system.columns.
    """

    columns: dict[str, "ColumnInfo"] = field(default_factory=dict)


@dataclass
class CopyInfo:
    """
    Info for copy operations at database level.

    Attributes:
        source_query: Data source - table name or subquery "(SELECT ...)"
        fieldtype: Overall fieldtype - 's' for scalar, 'a' for array, 'd' for dict
        columns: Column name to ClickHouse type mapping (from cached schema)
        selected_fields: Fields to select from dict (None for base copy)
        is_single_field: True if single field selection
    """

    source_query: str
    fieldtype: str
    columns: dict[str, "ColumnInfo"]
    selected_fields: list[str] | None = None
    is_single_field: bool = False
    order_by: str | None = None

    def target_schema(self) -> "Schema":
        """Schema of the table a copy fills: a single field becomes an array
        object's ``value`` column, a multi-field selection a dict of those fields."""
        return Schema(
            fieldtype=select_fieldtype(self.fieldtype, self.selected_fields),
            columns=select_fields(self.columns, self.selected_fields),
        )


def select_fieldtype(fieldtype: str, selected_fields: list[str] | None) -> str:
    """Fieldtype after a field selection: one field reads as an array, several as a dict."""
    if not selected_fields:
        return fieldtype
    return FIELDTYPE_ARRAY if len(selected_fields) == 1 else FIELDTYPE_DICT


def select_fields(columns: dict[str, "ColumnInfo"], selected_fields: list[str] | None) -> dict[str, "ColumnInfo"]:
    """Narrow ``columns`` to a field selection; a single field surfaces as ``value``."""
    if not selected_fields:
        return columns
    if len(selected_fields) == 1:
        return {"value": columns[selected_fields[0]]}
    return {f: columns[f] for f in selected_fields}


@dataclass(frozen=True)
class QueryStats:
    """Statistics for a single ClickHouse statement run.

    Every field is best-effort: a backend fills what it can surface and leaves
    the rest ``None`` (see the per-backend availability matrix in
    ``docs/user_guide/object/data_retrieval.md``). Produced by :meth:`Object.execute` and surfaced by
    :meth:`Object.stats` for objects born from a server-side query.
    """

    read_rows: int | None  # rows ClickHouse scanned
    read_bytes: int | None  # uncompressed bytes scanned
    elapsed_s: float | None  # server-side wall time, seconds
    result_rows: int | None  # rows the SELECT produced (FORMAT Null discards transport, not this count)
    written_rows: int | None  # rows written by an INSERT (None for read-only)
    written_bytes: int | None  # bytes written by an INSERT

    @classmethod
    def from_clickhouse_summary(cls, summary: object) -> "QueryStats":
        """Build from a clickhouse-connect ``QuerySummary`` (or its summary dict).

        The summary maps ClickHouse's ``X-ClickHouse-Summary`` header keys to
        string values; missing keys become ``None``. ``elapsed_ns`` is converted
        to ``elapsed_s`` (seconds).
        """
        raw = getattr(summary, "summary", summary)
        d: dict = raw if isinstance(raw, dict) else {}

        def _int(key: str) -> int | None:
            v = d.get(key)
            if v is None or v == "":
                return None
            return int(v)

        elapsed_ns = _int("elapsed_ns")
        return cls(
            read_rows=_int("read_rows"),
            read_bytes=_int("read_bytes"),
            elapsed_s=elapsed_ns / 1e9 if elapsed_ns is not None else None,
            result_rows=_int("result_rows"),
            written_rows=_int("written_rows"),
            written_bytes=_int("written_bytes"),
        )


class Schema(ApiModel):
    """
    Schema definition for Object tables. Also serves as Object metadata
    when table is set.

    Attributes:
        fieldtype: Overall fieldtype - 's' for scalar, 'a' for array, 'd' for dict
        columns: Dict mapping column names to ColumnInfo. Each ColumnInfo carries
                 its own per-column fieldtype, replacing the legacy
                 ``col_fieldtype`` / YAML-COMMENT mechanism.
        table: ClickHouse table name (empty for blueprints, set for realized objects)
        engine: ClickHouse table engine. If None, uses context's engine setting.
        order_by: ORDER BY key for MergeTree-family engines. If None, defaults to tuple().
        location: URL, or on chdb an absolute local path, of a located
                  (read-only, file backed) Object. When set, the table is a
                  pointer over the file and ``engine`` / ``order_by`` do not
                  apply.
        format: ClickHouse format of the file(s) at ``location``.
        connection: ClickHouse named collection an ``az://`` ``location`` reads
                    through — a name, never a secret.
        storage: What ``location`` is read as: ``"URL"`` (a public web
                 file), ``"S3"``, ``"AZURE"`` or ``"FILE"``. ``create_object``
                 infers ``None`` from ``location``.
        ch_settings: ClickHouse settings applied to every read of a
                     ``"URL"`` location.
    """

    fieldtype: str
    columns: dict[str, ColumnInfo]
    table: str | None = None
    engine: Optional["EngineType"] = None
    order_by: str | None = None
    location: str | None = None
    format: str | None = None
    connection: str | None = None
    storage: StorageType | None = None
    ch_settings: dict[str, str | int] | None = None


def build_order_by_clause(columns: list[str]) -> str:
    """Build an ORDER BY clause string from column names.

    Empty input yields ``tuple()`` — the ClickHouse "no ordering key" form.
    Otherwise columns are joined into a parenthesised list as given.
    """
    if not columns:
        return "tuple()"
    return f"({', '.join(columns)})"


class ViewSchema(Schema):
    """
    Metadata for a View. Inherits fieldtype, columns, and table from Schema.

    Attributes:
        where: WHERE clause constraint (or None)
        limit: LIMIT constraint (or None)
        offset: OFFSET constraint (or None)
        limit_by: per-group ``LIMIT n BY expr``, applied before limit/offset (or None)
        selected_fields: List of selected column names (single-field=[name], multi-field=[...])
        computed_columns: Computed-column expressions added by ``with_columns(...)``.
        renamed_columns: Column renames added by ``rename(...)``, old name -> new name.
        exploded_columns: Array columns flattened by ``explode(...)``.
        left_explode: Whether ``explode(..., left=True)`` keeps rows with empty arrays.
    """

    where: str | None = None
    limit: int | None = None
    offset: int | None = None
    limit_by: LimitBy | None = None
    selected_fields: list[str] | None = None
    computed_columns: dict[str, "Computed"] | None = None
    renamed_columns: dict[str, str] | None = None
    exploded_columns: list[str] | None = None
    left_explode: bool = False


@dataclass
class GroupByInfo:
    """
    Info for group_by operations at database level.

    Attributes:
        source: Data source - table name or subquery "(SELECT ...)"
        base_table: Base table name (always a simple table name)
        group_keys: Column names to group by
        columns: All source columns {name: ClickHouse type}
        fieldtype: Source fieldtype ('a' for array, 'd' for dict)
    """

    source: str
    base_table: str
    group_keys: list[str]
    columns: dict[str, str]
    fieldtype: str
    having: str | None = None
