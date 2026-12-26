"""
aaiclick.data.url - Load data from external URLs into ClickHouse Objects.

See docs/architecture/blob_storage.md — "Located Objects".

Uses ClickHouse's native url() table function for zero Python memory footprint.
Supports both tabular formats (Parquet, CSV, JSONEachRow) and nested JSON APIs
via RawBLOB/JSONAsString with JSONExtract-based column extraction.
"""

from __future__ import annotations

from pathlib import Path
from urllib.parse import urlparse

from ..blob_sql import blob_function, url_function
from ..formats import FORMAT_AUTO, JSON_BLOB_FORMATS, format_for_extension, validate_format_name
from ..models import FIELDTYPE_ARRAY, FIELDTYPE_DICT, FLOAT_TYPES, INT_TYPES, ColumnInfo, Schema, parse_ch_type
from ..object_context import create_object, get_ch_client
from ..object_context.ch_client import ensure_azure_connection
from ..sql_utils import quote_identifier, quote_sql_literal, validate_where_expression
from ..url_utils import STORAGE_URL, StorageType, azure_location, is_az_url, is_url, resolve_storage, validate_location
from . import object as object_module
from ._url_retry import DEFAULT_BACKOFF_FACTOR, DEFAULT_RETRIES, with_url_retry

_FORMAT_SOURCE_COLUMN = {
    "RawBLOB": "raw_blob",
    "JSONAsString": "json",
}


def _validate_url(url: str) -> None:
    """Validate URL is a proper HTTP(S) URL."""
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https"):
        raise ValueError(f"URL must use http or https scheme, got '{parsed.scheme}'")
    if not parsed.netloc:
        raise ValueError("URL must have a valid host")


def _validate_url_columns(columns: list[str]) -> None:
    """Validate column list is non-empty and has no reserved names."""
    if not columns:
        raise ValueError("columns must be a non-empty list")


def _validate_json_path(path: str, param: str) -> None:
    """Reject empty segments in a dotted JSON path (dots separate nesting levels).

    Keys whose names literally contain ``.`` are not addressable.
    """
    if any(not k for k in path.split(".")):
        raise ValueError(f"{param} contains an empty path segment: {path!r}")


def _json_keys_sql(path: str) -> str:
    """Render a dotted JSON path as variadic JSONExtract key arguments."""
    return ", ".join(quote_sql_literal(k) for k in path.split("."))


def _json_extract_expr(field_name: str, col_info: ColumnInfo) -> str:
    """Build a JSONExtract expression for a single JSON field.

    Selects the most specific JSONExtract variant based on the ColumnInfo type:
    - Array or Nullable types use generic JSONExtract with explicit CH type
    - String/Int/Float/Bool use specialized JSONExtractString/Int/Float/Bool

    Args:
        field_name: JSON field name to extract
        col_info: ColumnInfo describing the target ClickHouse type

    Returns:
        SQL expression like "JSONExtractString(elem, 'cve', 'id')"
    """
    keys_sql = _json_keys_sql(field_name)

    if col_info.array or col_info.nullable:
        return f"JSONExtract(elem, {keys_sql}, '{col_info.ch_type()}')"

    base = col_info.type
    if base == "String":
        return f"JSONExtractString(elem, {keys_sql})"
    if base == "Bool":
        return f"JSONExtractBool(elem, {keys_sql})"
    if base in INT_TYPES:
        return f"JSONExtractInt(elem, {keys_sql})"
    if base in FLOAT_TYPES:
        return f"JSONExtractFloat(elem, {keys_sql})"

    return f"JSONExtract(elem, {keys_sql}, '{col_info.ch_type()}')"


def _build_json_select(
    json_columns: dict[str, ColumnInfo],
    json_path: str,
    format: str,
    safe_url: str,
    single_col_alias: str | None = None,
) -> tuple[str, str]:
    """Build SELECT expressions and FROM subquery for JSON extraction.

    Args:
        json_columns: Mapping of JSON field name to target ColumnInfo
        json_path: Dot-path to the JSON array (e.g., "vulnerabilities")
        format: RawBLOB or JSONAsString
        safe_url: The URL as a quoted SQL literal (``quote_sql_literal``)
        single_col_alias: When set (single-column ARRAY case), alias the
            extracted value to this name so INSERT matches the schema's
            ``"value"`` column.

    Returns:
        (select_exprs, from_subquery) tuple for use in INSERT...SELECT
    """
    source_col = _FORMAT_SOURCE_COLUMN[format]
    path_keys_sql = _json_keys_sql(json_path)

    select_parts = []
    for field_name, col_info in json_columns.items():
        expr = _json_extract_expr(field_name, col_info)
        alias = single_col_alias if single_col_alias is not None else field_name
        select_parts.append(f"{expr} AS {quote_identifier(alias)}")

    select_exprs = ", ".join(select_parts)
    from_subquery = (
        f"(SELECT arrayJoin(JSONExtractArrayRaw("
        f"{quote_identifier(source_col)}, {path_keys_sql})) AS elem "
        f"FROM url({safe_url}, '{format}')) AS _json_src"
    )

    return select_exprs, from_subquery


async def create_object_from_url(
    url: str,
    columns: list[str] | None = None,
    format: str = "Parquet",
    where: str | None = None,
    limit: int | None = None,
    json_path: str | None = None,
    json_columns: dict[str, ColumnInfo] | None = None,
    ch_settings: dict[str, str | int] | None = None,
    column_types: dict[str, ColumnInfo] | None = None,
    retries: int = DEFAULT_RETRIES,
    backoff_factor: float = DEFAULT_BACKOFF_FACTOR,
) -> object_module.Object:
    """
    Create a new Object by loading data from an external URL using ClickHouse's url() table function.

    All data flows directly from the URL into ClickHouse - zero Python memory footprint.
    ClickHouse handles the HTTP request, parsing, and type inference natively.

    Supports two modes:

    **Tabular mode** (default): For formats where each row maps to an Object row.
        Requires `columns` parameter. Types are inferred via DESCRIBE unless
        ``column_types`` is provided.

    **JSON mode**: For nested JSON APIs that return an array inside an envelope.
        Requires `json_path` + `json_columns`. Uses JSONExtract to parse fields.
        Format must be RawBLOB or JSONAsString.

    Args:
        url: HTTP(S) URL to load data from
        columns: Column names to select (tabular mode). Mutually exclusive with json_columns.
        format: ClickHouse format name. Default "Parquet".
        where: Optional SQL WHERE clause for filtering rows at load time
        limit: Optional row limit applied at load time
        json_path: Dotted path to the JSON array (e.g. ``"result.vulnerabilities"``).
            Requires json_columns.
        json_columns: Mapping of dotted field paths relative to each array element
            (e.g. ``"cve.id"``) to ColumnInfo types. Requires json_path. Keys whose
            names literally contain ``.`` are not addressable.
        ch_settings: Optional ClickHouse query settings passed to the read operation.
            Useful for format-specific options, e.g.
            ``{"input_format_csv_skip_first_lines": 1}`` to skip a comment header line.
        column_types: Optional explicit column types for tabular mode. When provided,
            skips the DESCRIBE query and uses these types directly. Useful for formats
            like CSV where ClickHouse may fail to infer numeric types (e.g. for large
            remote files with LIMIT 0 type sampling). Keys must match entries in ``columns``.
        retries: Total attempts on transient upstream failures (5xx, connection
            resets, timeouts, DNS hiccups). Defaults to 4. Pass ``1`` to disable.
        backoff_factor: Base for the exponential backoff between retries.
            Sleep before retry ``n`` is ``backoff_factor ** n`` seconds. With
            the default ``2.0`` this gives sleeps of 2, 4, 8 s before retries
            2, 3, 4.

    Returns:
        Object: New Object with loaded data.

    Raises:
        ValueError: If parameters are invalid or incompatible
        RuntimeError: If no active ObjectContext
    """
    _validate_url(url)
    validate_format_name(format)
    if limit is not None and (not isinstance(limit, int) or limit <= 0):
        raise ValueError(f"limit must be a positive integer, got {limit}")
    if where is not None and (err := validate_where_expression(where)):
        raise ValueError(err)

    json_mode = json_path is not None or json_columns is not None
    tabular_mode = columns is not None

    if json_mode and tabular_mode:
        raise ValueError("columns and json_columns/json_path are mutually exclusive")

    if json_mode:
        if json_path is None or json_columns is None:
            raise ValueError("json_path and json_columns must both be provided")
        if not json_columns:
            raise ValueError("json_columns must be a non-empty dict")
        if format not in JSON_BLOB_FORMATS:
            raise ValueError(f"JSON mode requires format to be one of {sorted(JSON_BLOB_FORMATS)}, got '{format}'")
        _validate_json_path(json_path, "json_path")
        for key in json_columns:
            _validate_json_path(key, "json_columns key")
        return await _create_from_json(
            url, format, json_path, json_columns, where, limit, ch_settings, retries, backoff_factor
        )

    if columns is None:
        raise ValueError("Either columns or json_path/json_columns must be provided")
    _validate_url_columns(columns)
    return await _create_from_tabular(
        url, format, columns, where, limit, ch_settings, column_types, retries, backoff_factor
    )


async def _create_from_tabular(
    url: str,
    format: str,
    columns: list[str],
    where: str | None,
    limit: int | None,
    ch_settings: dict[str, str | int] | None,
    column_types: dict[str, ColumnInfo] | None = None,
    retries: int = DEFAULT_RETRIES,
    backoff_factor: float = DEFAULT_BACKOFF_FACTOR,
) -> object_module.Object:
    """Load data from a tabular URL source (Parquet, CSV, JSONEachRow, etc.)."""
    ch = get_ch_client()
    settings = ch_settings or {}
    safe_source = f"url({quote_sql_literal(url)}, '{format}')"

    quoted_columns = [quote_identifier(c) for c in columns]
    columns_str = ", ".join(quoted_columns)

    if column_types is not None:
        ch_types: dict[str, ColumnInfo] = column_types
    else:
        describe_query = f"DESCRIBE (SELECT {columns_str} FROM {safe_source} LIMIT 0)"
        describe_result = await with_url_retry(
            lambda: ch.query(describe_query, settings=settings),
            retries=retries,
            backoff_factor=backoff_factor,
        )
        ch_types = {row[0]: parse_ch_type(row[1]) for row in describe_result.result_rows}

    if len(columns) == 1:
        schema = Schema(
            fieldtype=FIELDTYPE_ARRAY,
            columns={"value": ch_types[columns[0]].with_fieldtype(FIELDTYPE_ARRAY)},
        )
        select_cols = f"{quoted_columns[0]} AS value"
    else:
        schema = Schema(
            fieldtype=FIELDTYPE_DICT,
            columns={name: ch_types[name].with_fieldtype(FIELDTYPE_ARRAY) for name in columns},
        )
        select_cols = columns_str

    obj = await create_object(schema)

    where_clause = f" WHERE ({where})" if where else ""
    limit_clause = f" LIMIT {limit}" if limit is not None else ""

    insert_cols_str = ", ".join(schema.columns)

    insert_query = (
        f"INSERT INTO {obj.table} ({insert_cols_str}) "
        f"SELECT {select_cols} "
        f"FROM {safe_source}"
        f"{where_clause}"
        f"{limit_clause}"
    )
    await with_url_retry(
        lambda: ch.command(insert_query, settings=settings),
        retries=retries,
        backoff_factor=backoff_factor,
    )

    return obj


async def _create_from_json(
    url: str,
    format: str,
    json_path: str,
    json_columns: dict[str, ColumnInfo],
    where: str | None,
    limit: int | None,
    ch_settings: dict[str, str | int] | None,
    retries: int = DEFAULT_RETRIES,
    backoff_factor: float = DEFAULT_BACKOFF_FACTOR,
) -> object_module.Object:
    """Load data from a nested JSON API via RawBLOB/JSONAsString + JSONExtract."""
    ch = get_ch_client()
    settings = ch_settings or {}
    safe_url = quote_sql_literal(url)

    if len(json_columns) == 1:
        only_col_info = next(iter(json_columns.values()))
        schema_columns = {"value": only_col_info.with_fieldtype(FIELDTYPE_ARRAY)}
        schema = Schema(fieldtype=FIELDTYPE_ARRAY, columns=schema_columns)
    else:
        schema_columns = {name: ci.with_fieldtype(FIELDTYPE_ARRAY) for name, ci in json_columns.items()}
        schema = Schema(fieldtype=FIELDTYPE_DICT, columns=schema_columns)
    obj = await create_object(schema)

    select_exprs, from_subquery = _build_json_select(
        json_columns,
        json_path,
        format,
        safe_url,
        single_col_alias="value" if len(json_columns) == 1 else None,
    )

    insert_cols_str = ", ".join(quote_identifier(c) for c in schema_columns)

    where_clause = f" WHERE ({where})" if where else ""
    limit_clause = f" LIMIT {limit}" if limit is not None else ""

    insert_query = (
        f"INSERT INTO {obj.table} ({insert_cols_str}) "
        f"SELECT {select_exprs} "
        f"FROM {from_subquery}"
        f"{where_clause}"
        f"{limit_clause}"
    )
    await with_url_retry(
        lambda: ch.command(insert_query, settings=settings),
        retries=retries,
        backoff_factor=backoff_factor,
    )

    return obj


async def open_object_from_url(
    url: str,
    columns: list[str] | None = None,
    format: str | None = None,
    column_types: dict[str, ColumnInfo] | None = None,
    connection: str | None = None,
    storage: StorageType | None = None,
    ch_settings: dict[str, str | int] | None = None,
) -> object_module.Object:
    """
    Open a file on the web, in object storage or on local disk as a read-only
    Object, queried in place.

    Nothing is copied: the Object's table is a ClickHouse pointer over ``url``,
    so operators, views and aggregations read the file directly. The located
    counterpart of ``create_object_from_url``, which ingests.

    A plain ``http(s)://`` URL is a public web file. It is S3 instead when
    ``storage="S3"`` is passed or ``AAICLICK_S3_ENDPOINTS`` (comma-separated URL
    prefixes) lists its endpoint, and Azure when ``storage="AZURE"`` is. A public URL does not expand ``*`` globs,
    and no URL may carry query parameters, so signed links are rejected.

    The Object is temporary (the pointer is dropped at context exit; the file
    is never touched) and read-only: ``insert`` and ``insert_from_url`` raise.
    ``url`` carries no credentials — ClickHouse resolves them itself.

    Args:
        url: ``http(s)://``, ``s3://`` or ``az://`` URL of the file, or a local path
            (chdb backend only). Globs are passed through to object storage.
        columns: Columns to expose. Defaults to every column in the file. A
            format read by position, such as a headerless CSV, cannot be
            narrowed: the open raises ClickHouse's error.
        format: Any ClickHouse input format, e.g. ``"Parquet"``. Defaults to
            the format the URL's extension names; for an extension aaiclick
            does not map, ClickHouse detects the format itself.
        column_types: Column types, skipping schema inference. Keys are the
            columns to expose when ``columns`` is omitted.
        connection: ClickHouse named collection holding the credentials,
            e.g. ``"lake"``: required for ``az://`` on a server, optional for
            S3. On chdb, S3 uses the process env and Azure
            ``AZURE_STORAGE_CONNECTION_STRING``. Not for a public URL.
        storage: ``"URL"`` (a public web file), ``"S3"`` or ``"AZURE"`` for
            an ``http(s)://`` URL. Inferred from the URL by default: S3 for an
            endpoint listed in ``AAICLICK_S3_ENDPOINTS``, else a public URL.
            ``"AZURE"`` reads ``https://<account>/<container>/<path>`` as
            ``az://<container>/<path>``; ``connection`` supplies the account.
        ch_settings: ClickHouse settings for every read of a public URL, e.g.
            ``{"max_http_get_redirects": 10}`` for a host that redirects.

    Returns:
        Object: array-shaped when the only column is ``value`` (the shape an
        exported array has), dict-shaped otherwise.

    Raises:
        ValueError: If the URL, columns, format, storage or settings are invalid.

    Examples:
        >>> url = await daily.export("s3://lake/reports/daily.parquet")
        >>> daily = await open_object_from_url(url)
        >>> await daily.view(where="country = 'US'")["revenue"].sum().data()
    """
    if not is_url(url):
        url = str(Path(url).resolve())
    storage = resolve_storage(url, storage)
    url = azure_location(url, storage)
    validate_location(url, connection, storage)
    if ch_settings and storage != STORAGE_URL:
        raise ValueError("ch_settings applies only to a public http(s):// URL")
    if columns is not None:
        _validate_url_columns(columns)
    if format is None:
        try:
            format = format_for_extension(url)
        except ValueError:
            format = FORMAT_AUTO
    validate_format_name(format)

    narrowed = columns is not None and column_types is None
    if column_types is None:
        select = ", ".join(quote_identifier(c) for c in columns) if columns else "*"
        if is_az_url(url):
            connection = await ensure_azure_connection(connection)
        if storage == STORAGE_URL:
            source = url_function(url, format)
        elif is_url(url):
            source = blob_function(url, format, connection)
        else:
            source = f"file({quote_sql_literal(url)}, '{format}')"
        described = await get_ch_client().query(
            f"DESCRIBE (SELECT {select} FROM {source} LIMIT 0)", settings=ch_settings or {}
        )
        column_types = {row[0]: parse_ch_type(row[1]) for row in described.result_rows}
    names = columns or list(column_types)
    if missing := [name for name in names if name not in column_types]:
        raise ValueError(f"column_types has no entry for columns {missing}")

    # The pointer table must keep the file's column names, so only a file whose
    # single column is already ``value`` reads back as an array.
    fieldtype = FIELDTYPE_ARRAY if names == ["value"] else FIELDTYPE_DICT
    schema = Schema(
        fieldtype=fieldtype,
        columns={name: column_types[name].with_fieldtype(FIELDTYPE_ARRAY) for name in names},
        location=url,
        format=format,
        connection=connection,
        storage=storage,
        ch_settings=ch_settings or None,
    )
    obj = await create_object(schema)
    if narrowed:
        # A format read by position (a headerless CSV) cannot be narrowed, and
        # ClickHouse only says so on a read: make that read part of the open.
        await get_ch_client().command(f"SELECT * FROM {obj.table} LIMIT 1 FORMAT Null")
    return obj
