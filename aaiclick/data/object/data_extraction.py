"""
aaiclick.data.data_extraction - Functions for extracting data from Object tables.

This module provides specialized extraction functions for different table types.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from ..models import ORIENT_RECORDS
from . import object as object_module


def _convert_value(value):
    """Convert ClickHouse result values to Python types.

    - Tuples (from Array columns) are recursively converted to lists.
    - Naive datetimes (from DateTime64 UTC columns) get UTC timezone attached.
    - Lists containing naive datetimes (from Array(DateTime64) columns)
      get UTC timezone attached to each element.
    """
    if isinstance(value, tuple):
        return [_convert_value(v) for v in value]
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    if isinstance(value, list) and value and isinstance(value[0], datetime):
        return [v.replace(tzinfo=UTC) if v.tzinfo is None else v for v in value]
    return value


def _has_nested_columns(column_names: list[str]) -> bool:
    """Check if any column names use dot notation for nested structures."""
    return any("." in name for name in column_names)


def _check_prefix_collisions(column_names: list[str]) -> None:
    """A plain column that is also a dotted prefix of another cannot be reconstructed."""
    names = set(column_names)
    for name in column_names:
        parts = name.split(".")
        for i in range(1, len(parts)):
            prefix = ".".join(parts[:i])
            if prefix in names:
                raise ValueError(f"Column {prefix!r} collides with nested column {name!r}")


def _undot_record(flat: dict) -> dict:
    """Group plain-dot keys by first segment and recurse.

    Converts ``{"a": 2, "x.y.z": 1}`` to ``{"a": 2, "x": {"y": {"z": 1}}}``.
    """
    result: dict = {}
    groups: dict[str, dict] = {}
    for key, val in flat.items():
        dot_pos = key.find(".")
        if dot_pos == -1:
            result[key] = val
        else:
            groups.setdefault(key[:dot_pos], {})[key[dot_pos + 1 :]] = val
    for prefix, sub in groups.items():
        result[prefix] = _undot_record(sub)
    return result


def _unflatten_record(flat_record: dict) -> dict:
    """Reconstruct nested dict structure from flat dot-star notation columns.

    Converts parallel arrays back into list-of-dicts (reverse of flattening).
    After the dot-star pass, plain-dot keys (``x.y.z`` and star-group prefixes
    like ``x.y`` from ``x.y.*.z``) are regrouped into nested dicts by
    ``_undot_record``.

    Example:
        ``{"a": 2, "b.*.c": [[1,2,3], [4,5,6]], "b.*.d": [5, 10]}``
        becomes
        ``{"a": 2, "b": [{"c": [1,2,3], "d": 5}, {"c": [4,5,6], "d": 10}]}``
    """
    plain: dict = {}
    nested_groups: dict[str, dict[str, Any]] = {}

    for col, val in flat_record.items():
        # Split on first ".*." occurrence
        star_pos = col.find(".*.")
        if star_pos == -1:
            plain[col] = val
        else:
            prefix = col[:star_pos]
            suffix = col[star_pos + 3 :]
            if prefix not in nested_groups:
                nested_groups[prefix] = {}
            nested_groups[prefix][suffix] = val

    result = dict(plain)

    for prefix, sub_fields in nested_groups.items():
        result[prefix] = _unflatten_star_group(sub_fields)

    return _undot_record(result)


def _unflatten_star_group(sub_fields: dict[str, Any]) -> list:
    """Build the list value for one star level from parallel suffix arrays.

    Suffixes starting with ``*.`` come from stacked stars (``x.*.*.y``
    columns): the items at this level are lists, not dicts, so strip the
    star and recurse per item. Otherwise each item is a dict assembled
    from the parallel arrays and unflattened for deeper nesting.
    """
    if all(suffix.startswith("*.") for suffix in sub_fields):
        stripped = {suffix[2:]: values for suffix, values in sub_fields.items()}
        first_val = next(iter(stripped.values()))
        return [
            _unflatten_star_group({suffix: values[i] for suffix, values in stripped.items()})
            for i in range(len(first_val))
        ]

    first_val = next(iter(sub_fields.values()))
    length = len(first_val) if isinstance(first_val, (list, tuple)) else 1

    items = []
    for i in range(length):
        item = {}
        for suffix, values in sub_fields.items():
            item[suffix] = values[i] if isinstance(values, (list, tuple)) else values
        items.append(item)

    return [_unflatten_record(item) for item in items]


def require_single_row(table: str, rows: int) -> None:
    """Raise when a scalar's table turned out to hold several rows."""
    if rows > 1:
        raise ValueError(
            f"ObjectScalar table {table} has more than one row; open it with open_object() to read them all"
        )


async def extract_scalar_data(obj: object_module.Object) -> Any:
    """
    Extract data from a scalar table (single 'value' row).

    Args:
        obj: Object instance with scalar data

    Returns:
        Single scalar value or None if empty

    Raises:
        ValueError: If the table has more than one row
    """
    query = obj._build_select(columns="value", default_order_by=None, limit=2)
    data_result = await obj.ch_client.query(query)
    rows = data_result.result_rows
    require_single_row(obj.table, len(rows))
    return _convert_value(rows[0][0]) if rows else None


async def extract_array_data(obj: object_module.Object, **build_select_kwargs: Any) -> list[Any]:
    """
    Extract data from an array table (multiple 'value' rows).

    Extra kwargs (``order_by``, ``limit``, ``offset``) are forwarded to
    ``Object._build_select`` to override View-stored attrs per-call.
    """
    query = obj._build_select(columns="value", default_order_by=None, **build_select_kwargs)
    data_result = await obj.ch_client.query(query)
    rows = data_result.result_rows
    return [_convert_value(row[0]) for row in rows]


async def extract_dict_data(
    obj: object_module.Object,
    column_names: list[str],
    orient: str,
    *,
    scalar: bool = False,
    **build_select_kwargs: Any,
):
    """
    Extract data from a dict table.

    Handles nested structures by detecting dot-star notation in column names
    and unflattening them back to nested dicts.

    Args:
        obj: Object instance with dict data
        column_names: List of column names in order
        orient: Output format (``"dict"`` or ``"records"``)
        scalar: Read the table's one row as single values, not as lists

    Returns:
        Dict or list of dicts based on orient parameter

    Raises:
        ValueError: If ``scalar`` and the table has more than one row
    """
    if scalar:
        build_select_kwargs = {"limit": 2}
    query = obj._build_select(columns="*", default_order_by=None, **build_select_kwargs)
    data_result = await obj.ch_client.query(query)
    rows = data_result.result_rows
    if scalar:
        require_single_row(obj.table, len(rows))

    output_columns = list(column_names)
    col_indices = {name: column_names.index(name) for name in output_columns}

    nested = _has_nested_columns(output_columns)
    if nested:
        _check_prefix_collisions(output_columns)

    if nested:
        return _extract_nested_dict_data(rows, output_columns, col_indices, scalar, orient)

    if orient == ORIENT_RECORDS:
        # Return list of dicts (one per row)
        return [{name: _convert_value(row[col_indices[name]]) for name in output_columns} for row in rows]
    else:
        # ORIENT_DICT
        if not scalar:
            # Dict of arrays: return dict with arrays as values
            return {name: [_convert_value(row[col_indices[name]]) for row in rows] for name in output_columns}
        elif rows:
            # Dict of scalars: return single dict (first row)
            return {name: _convert_value(rows[0][col_indices[name]]) for name in output_columns}
        return {}


def _extract_nested_dict_data(
    rows: list,
    output_columns: list[str],
    col_indices: dict[str, int],
    scalar: bool,
    orient: str,
):
    """Extract data from a table with nested dot-star columns.

    Builds flat dicts from each row, then unflattens them to restore
    the nested structure.
    """
    if orient == ORIENT_RECORDS:
        result = []
        for row in rows:
            flat = {name: _convert_value(row[col_indices[name]]) for name in output_columns}
            result.append(_unflatten_record(flat))
        return result
    else:
        # ORIENT_DICT
        if not scalar:
            records = []
            for row in rows:
                flat = {name: _convert_value(row[col_indices[name]]) for name in output_columns}
                records.append(_unflatten_record(flat))
            # Transpose list of records to dict of arrays
            if records:
                keys = list(records[0].keys())
                return {key: [r[key] for r in records] for key in keys}
            return {}
        elif rows:
            flat = {name: _convert_value(rows[0][col_indices[name]]) for name in output_columns}
            return _unflatten_record(flat)
        return {}
