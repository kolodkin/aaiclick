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

- **Union**: every row is kept, in no promised order (see [Row Order](object/operators.md#row-order)). <!-- req: object, concat, all rows: concat() keeps every row, in no promised order -->
- `concat(obj, obj)` keeps both copies of each row, and duplicates ids. <!-- req: object, concat, same source -->
- Source `aai_id` values are copied, so reads of an `aai_id` result follow creation order, not argument order. <!-- req: object, concat, aai id -->
- **Nullable promotion**: if any source has nullable columns, the result column is promoted to `Nullable` <!-- req: object, concat, nullable: a nullable source column makes the result column nullable -->
- **One column each**: a source with one column is added to an Object with one column, whatever their names; the first name is kept. <!-- req: object, concat, one column -->
- **Matching columns**: other sources with different column names raise `ValueError`. <!-- req: object, concat, columns: sources with different column names raise ValueError -->
- **Compatible types**: sources with incompatible ClickHouse types raise `ValueError`, integers and floats included. <!-- req: object, concat, types: sources with incompatible types raise ValueError -->

# insert()

Inserts any number of sources (`obj.insert(a, b, c)`) into an existing Object, one `INSERT INTO ... SELECT CAST(...)` per source. <!-- req: object, insert: insert() adds the rows of any number of sources to an existing Object -->

- It changes the Object in place; the table stays the same. <!-- req: object, insert, in place -->
- A source can be an Object. <!-- req: object, insert, source, object -->
- A source can be a scalar. <!-- req: object, insert, source, scalar -->
- A source can be a list. <!-- req: object, insert, source, list -->
- One call takes several sources, of mixed kinds. <!-- req: object, insert, source, many -->

- **Union**: same row-order and `aai_id` rules as `concat()`; inserting a source twice adds its rows twice. <!-- req: object, insert, same source: inserting a source twice adds its rows twice -->
- **One column each**: a source with one column goes into a target with one column, whatever their names. <!-- req: object, insert, one column -->
- **Subset columns**: a target column the source lacks gets NULL if it is nullable. <!-- req: object, insert, columns, missing nullable -->
- A missing column that is not nullable gets the ClickHouse default. <!-- req: object, insert, columns, missing default -->
- Otherwise, a source column the target lacks is skipped. <!-- req: object, insert, columns, extra -->
- **View support**: a source View inserts only the rows its `where`, `limit`, `offset` and `order_by` pick. <!-- req: object, insert, view, rows -->
- A field selection inserts that field. <!-- req: object, insert, view, selection -->
- Computed columns are inserted like any column. <!-- req: object, insert, view, computed -->
- **Type casting**: numbers are `CAST` to the target column type, so a float going into an int column is truncated. <!-- req: object, insert, cast: numbers are cast to the target column type -->

# insert_from_url()

Insert data from a URL into an existing Object. <!-- req: object, insert, url, append: insert_from_url() adds the rows of a URL to an existing Object -->
`create_object_from_url()` loads a URL into a new Object instead, and is the one
that takes `json_path`, `json_columns` and `column_types`.

- Without `columns` it reads the Object's own columns. <!-- req: object, insert, url, own columns -->
- `where=` filters the rows it inserts. <!-- req: object, insert, url, where -->

## Supported URL input formats

Both functions accept any format ClickHouse's `url()` table function reads. <!-- req: object, create, url, format: a URL loads in any format that ClickHouse reads, named by format= -->
Pass it explicitly with `format=...`; the file extension is not consulted.
A compressed file (`.csv.gz`) is decompressed by its suffix. <!-- req: object, create, url, compressed -->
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

For JSON APIs that wrap rows in an envelope (e.g.
`{"vulnerabilities": [...]}`), pass `RawBLOB` or `JSONAsString` plus
`json_path` and `json_columns`. ClickHouse loads the document as one string
and applies `JSONExtract` per field.

- `RawBLOB` loads the named fields of each element, with the types given. <!-- req: object, create, url, json, raw blob -->
- `JSONAsString` does the same. <!-- req: object, create, url, json, as string -->
- Dots in `json_path` walk nesting: `"result.vulnerabilities"` reaches an array inside an envelope. <!-- req: object, create, url, json, nested path -->
- Dots in a `json_columns` key reach a nested field of each element (`"cve.id"`), and `data()` re-nests it — see [Nested Data Flattening](#nested-data-flattening). <!-- req: object, create, url, json, nested column -->
- An empty segment in either (`"result..x"`) raises `ValueError`. <!-- req: object, create, url, json, empty segment -->

Keys that literally contain `.` are not addressable.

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

The loader discovers column types with `DESCRIBE (SELECT … FROM url(…) LIMIT 0)`.
Pass `column_types=` to skip that round-trip <!-- req: object, create, url, column types: column_types= sets the types and skips the DESCRIBE --> — useful for headerless CSV/TSV,
where ClickHouse may fail to infer numeric types from zero rows.

# Nested Data Flattening

Nested dicts and lists-of-dicts flatten to standalone columns — better
compression, skipping indexes, and `LowCardinality` than ClickHouse
`Map`/`Tuple`/`JSON`. pyarrow infers the schema from all records in C++
(no sampling, no per-item Python work). `data()` returns the nesting it was given. <!-- req: object, nested, round trip: nested dicts and lists read back as they were given -->

| Notation | Input shape                | Cardinality | Type effect                |
|----------|----------------------------|-------------|----------------------------|
| `.`      | dict value (nested object) | 1:1         | none — extends name only <!-- req: object, nested, dict column: a nested dict becomes dot-named columns with no extra Array --> |
| `.*.`    | list-of-dicts value        | 1:N         | adds one `Array()` wrapper <!-- req: object, nested, list column: a list of dicts becomes .*. columns with one Array wrapper --> |

Stars stack: each extra list level around a dict adds another `*` segment
and another `Array()` wrapper. <!-- req: object, nested, stars, schema: each extra list level around a dict adds one * and one Array wrapper -->
Every depth reads back as it was given. <!-- req: object, nested, stars, round trip -->

```python
obj = await create_object_from_value({"x": {"y": {"z": 1}}})
# → column x.y.z (Int64)
await obj.data()            # {"x": [{"y": {"z": 1}}]} — one row

obj = await create_object_from_value({"b": [{"c": [1, 2], "d": 5}]})
# → columns b.*.c (Array(Array(Int64))), b.*.d (Array(Int64))

obj = await create_object_from_value({"a": [[{"x": 1}], [{"x": 2}]]})
# → column a.*.*.x (Array(Array(Int64)))
```

Ingest raises `ValueError` for anything that cannot round-trip:

- keys that differ between records or items <!-- req: object, nested, strict, keys: records or items with different keys raise ValueError -->
- a non-dict item in a list of dicts <!-- req: object, nested, strict, items: a non-dict item in a list of dicts raises ValueError -->
- values of conflicting types across records <!-- req: object, nested, strict, types: conflicting types across records raise ValueError -->
- a key that contains a dot <!-- req: object, nested, strict, dotted key: a key that contains a dot raises ValueError -->
- an empty dict <!-- req: object, nested, strict, empty dict: an empty dict raises ValueError -->

`None` values have their own rules:

- In a column marked `FieldSpec(nullable=True)` a missing or `None` leaf reads back as `None`. <!-- req: object, nested, none, nullable leaf -->
- A `None` in an unmarked column, or in place of a dict or list item, raises. <!-- req: object, nested, none, rejected -->
- A value that is always `None` infers as `Nullable(String)` and reads back as `None`. <!-- req: object, nested, none, all none -->

Name-parsing applies to any dict-shaped read:

- An explicit `Schema` column with a dotted name re-nests. <!-- req: object, nested, by name, schema -->
- A dotted column of a View re-nests. <!-- req: object, nested, by name, view -->
- A plain column colliding with a dotted prefix (`x` next to `x.y`) raises rather than dropping data. <!-- req: object, nested, by name, collision -->
