Ingest
---

Loading data into Objects and combining them. Operators, joins, views and
aggregations are in [Object API](object/index.md).

# concat()

Unions any number of sources (`obj.concat(a, b, c)`, or standalone `concat(a, b, ...)`) into a new Object with one `UNION ALL` INSERT. <!-- req: object, concat: concat() joins the rows of any number of sources into a new Object -->

- A source can be an Object. <!-- req: object, concat, source, object -->
- A source can be a scalar. <!-- req: object, concat, source, scalar -->
- A source can be a list. <!-- req: object, concat, source, list -->
- A source can be a View; only the rows it shows are added. <!-- req: object, concat, source, view -->
- One call takes several sources, of mixed kinds. <!-- req: object, concat, source, many -->
- A scalar `self` raises `ValueError`. <!-- req: object, concat, scalar self -->

- **Union**: every row is kept, in no promised order (see [Row Order](object/operators.md#row-order)). <!-- req: object, concat, all rows: concat() keeps every row, in no promised order -->
- `concat(obj, obj)` keeps both copies of each row, and duplicates ids. <!-- req: object, concat, same source -->
- Source `aai_id` values are copied, so reads of an `aai_id` result follow creation order, not argument order. <!-- req: object, concat, aai id -->
- **Nullable promotion**: if any source has nullable columns, the result column is promoted to `Nullable` <!-- req: object, concat, nullable: a nullable source column makes the result column nullable -->
- **Matching columns**: sources with different column names raise `ValueError`. <!-- req: object, concat, columns: sources with different column names raise ValueError -->
- **Compatible types**: sources with incompatible ClickHouse types raise `ValueError`, integers and floats included. <!-- req: object, concat, types: sources with incompatible types raise ValueError -->

# insert()

<!-- req: insert-sources -->
Inserts any number of sources (`obj.insert(a, b, c)`) into an existing Object, one `INSERT INTO ... SELECT CAST(...)` per source. Target must be array; sources can be Objects, scalars, or lists.

<!-- req: insert-union -->
- **Union**: same row-order and `aai_id` rules as `concat()`
<!-- req: insert-subset-columns -->
- **Subset columns**: sources don't need all target columns; missing ones get ClickHouse defaults
<!-- req: insert-view-sources -->
- **View support**: sources can be Views with `where()`, `with_columns()`, field selection, etc.
<!-- req: insert-type-casting -->
- **Type casting**: source column types are `CAST` to target column types

# insert_from_url()

<!-- req: insert-from-url -->
Insert data from a URL into an existing Object. `create_object_from_url()` loads
a URL into a new Object instead, and is the one that takes `json_path`,
`json_columns` and `column_types`.

## Supported URL input formats

<!-- req: url-formats -->
Both functions accept any format ClickHouse's `url()` table function reads.
Pass it explicitly with `format=...`; the file extension is not consulted.
Headerless formats expose columns as `c1`, `c2`, …. The common ones:

| Format                      | Notes                                                      |
|-----------------------------|------------------------------------------------------------|
| `Parquet`                   | columnar, type-rich (default)                              |
| `ORC`                       | Apache ORC columnar                                        |
| `Arrow`                     | Apache Arrow IPC file                                      |
| `Avro`                      | container file with embedded schema                        |
| `CSV`                       | no header — columns must be `c1`, `c2`, …                  |
| `CSVWithNames`              | header row provides column names                           |
| `CSVWithNamesAndTypes`      | header + types row — DESCRIBE returns full types           |
| `TSV`                       | no header — `c1`, `c2`, …                                  |
| `TSVWithNames`              | header row                                                 |
| `TSVWithNamesAndTypes`      | header + types row                                         |
| `JSON`                      | full ClickHouse JSON envelope (`{meta, data, rows}`)       |
| `JSONEachRow`               | newline-delimited JSON objects                             |
| `JSONCompactEachRow`        | newline-delimited JSON arrays — `c1`, `c2`, …              |
| `RawBLOB` / `JSONAsString`  | JSON-blob mode for nested API responses (see below)        |

```python
# Tabular formats
await create_object_from_url(
    "https://example.com/data.parquet",
    columns=["id", "price", "name"],
    format="Parquet",
)

# Headerless CSV — bind to positional column names
await create_object_from_url(
    "https://example.com/raw.csv",
    columns=["c1", "c2", "c3"],
    format="CSV",
)

# Avro container with embedded schema
await create_object_from_url(
    "https://example.com/events.avro",
    columns=["id", "ts", "payload"],
    format="Avro",
)
```

## JSON-blob mode

<!-- req: json-blob-mode -->
For JSON APIs that wrap rows in an envelope (e.g.
`{"vulnerabilities": [...]}`), pass `RawBLOB` or `JSONAsString` plus
`json_path` and `json_columns`. ClickHouse loads the document as one string
and applies `JSONExtract` per field. Dots walk nesting in both parameters — `json_path="result.vulnerabilities"` reaches an array
inside an envelope, `"cve.id"` a nested field of each element (keys
literally containing `.` are not addressable). Dotted keys become
dot-notation columns that `data()` re-nests — see
[Nested Data Flattening](#nested-data-flattening):

```python
await create_object_from_url(
    "https://services.nvd.nist.gov/rest/json/cves/2.0",
    format="JSONAsString",
    json_path="vulnerabilities",
    json_columns={
        "cve.id":               ColumnInfo("String"),
        "cve.published":        ColumnInfo("DateTime64(3)"),
        "cve.descriptions":     ColumnInfo("String", array=True),
    },
)
```

## Type inference

<!-- req: column-types-skip-inference -->
The loader discovers column types with `DESCRIBE (SELECT … FROM url(…) LIMIT 0)`.
Pass `column_types=` to skip that round-trip — useful for headerless CSV/TSV,
where ClickHouse may fail to infer numeric types from zero rows.

# Nested Data Flattening

<!-- req: nested-flattening -->
Nested dicts and lists-of-dicts flatten to standalone columns — better
compression, skipping indexes, and `LowCardinality` than ClickHouse
`Map`/`Tuple`/`JSON`. pyarrow infers the schema from all records in C++
(no sampling, no per-item Python work); `data()` reconstructs the nesting
by name-parsing the column names.

| Notation | Input shape                | Cardinality | Type effect                |
|----------|----------------------------|-------------|----------------------------|
| `.`      | dict value (nested object) | 1:1         | none — extends name only   |
| `.*.`    | list-of-dicts value        | 1:N         | adds one `Array()` wrapper |

<!-- req: star-stacking -->
Stars stack: each extra list level around a dict adds another `*` segment
and another `Array()` wrapper.

```python
obj = await create_object_from_value({"x": {"y": {"z": 1}}})
# → column x.y.z (Int64)
await obj.data()            # {"x": {"y": {"z": 1}}}

obj = await create_object_from_value({"b": [{"c": [1, 2], "d": 5}]})
# → columns b.*.c (Array(Array(Int64))), b.*.d (Array(Int64))

obj = await create_object_from_value({"a": [[{"x": 1}], [{"x": 2}]]})
# → column a.*.*.x (Array(Array(Int64)))
```

<!-- req: nested-ingest-strictness -->
Ingest raises `ValueError` for anything that cannot round-trip: mismatched
keys across records or items, non-dict items in a list of dicts, type
conflicts, dotted keys, and empty dicts. Columns marked `FieldSpec(nullable=True)` are
exempt at the leaf level — missing or `None` values ingest as NULL and
read back as `None`; a `None` dict or list item still raises. All-`None`
values infer as `Nullable(String)` and round-trip as `None`. Name-parsing applies to any
dict-shaped read — explicit `Schema` columns, imports, and Views with
dotted column names reconstruct the same way; a plain column colliding
with a dotted prefix (`x` next to `x.y`) raises rather than dropping data.
