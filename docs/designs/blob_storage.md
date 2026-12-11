Blob Storage
---

Credentials (secrets never in SQL): `docs/architecture/security.md`.

An `Object` can point at a file in S3-compatible object storage, Azure Blob
Storage or on the web instead of owning a ClickHouse table, and any Object or View can be exported to a bucket.
Files are the contract: a job exports its result, the URL travels to the next
job as a plain string, and that job opens it read-only on any cluster. User
guide: `docs/user_guide/object/blob_storage.md` — "Blob Storage". Deferred pieces:
`docs/designs/future.md` — "Blob Storage Support".

# Located Objects

**Implementation**: `aaiclick/data/object/url.py`

<!-- req: located-object-pointer -->
A *located* Object's table is a pointer over the file. `Schema` carries
`location` and `format`; operators, views, joins and aggregations run SQL
against the table name as for any Object, and computed results land in temp
tables.

| `Schema.storage` | Location                              | Pointer                                        |
|------------------|---------------------------------------|------------------------------------------------|
| `"S3"`           | `s3://`, or `http(s)://` marked S3    | `ENGINE = S3(url, format)`                     |
| `"AZURE"`        | `az://`, or `http(s)://` marked Azure | `ENGINE = AzureBlobStorage`, [Azure](#azure)   |
| `"URL"`          | Any other `http(s)://`                | View over `url()`, [Public URLs](#public-urls) |
| `"FILE"`         | Local path (chdb only)                | `ENGINE = File(format, path)`                  |

<!-- req: located-object-rules -->
- **Schema**: `DESCRIBE` of the matching table function; the pointer keeps
  the file's column names, so the Object is dict-shaped unless the only
  column is `value`. With `columns=` the open ends with a one-row read, so a
  format that cannot be narrowed fails there and not on the first query.
- **Format**: the extension's mapped format, else `auto` so ClickHouse
  detects it. A `format=` name is only checked to be a bare identifier —
  it is inlined into SQL — and ClickHouse rejects one it cannot read.
- **Read-only**: `insert` and `insert_from_url` raise on `Schema.location`.
- **Temp only**: a `t_` pointer dropped at context exit; `name` raises. The
  bucket is never touched.
- **No `aai_id`** and no guaranteed row order.
- **Local files (chdb only)**: a path instead of a URL makes the pointer
  `ENGINE = File(format, path)` and the schema `DESCRIBE file(...)`. The path
  is resolved to absolute on open. A remote server would read its own disk,
  so a path raises there.

## Public URLs

<!-- req: public-url-pointer -->
`resolve_storage` in `aaiclick/data/url_utils.py` infers every location's
storage from its URL (user guide: "Public URLs") and `Schema.storage` records
it; `create_object` fills a schema that names none by the same rule. An
`http(s)://` location read as `"AZURE"` is stored as `az://container/path`
(`azure_location`), so every Azure pointer renders one way. A
`"URL"` pointer is a view that declares the file's structure and carries
`Schema.ch_settings`:

```sql
CREATE VIEW t_123 AS
SELECT `label`, `filename`
FROM url('https://...', 'Parquet', '`label` Nullable(Int64), `filename` Nullable(String)')
SETTINGS max_http_get_redirects = 10
```

`DROP TABLE` drops it like any pointer, and ClickHouse refuses writes to it.

# Export to a Bucket

**Implementation**: `aaiclick/data/object_context/ch_client.py`

<!-- req: export-to-bucket -->
A URL target runs `INSERT INTO FUNCTION s3(url, format) SELECT ...` on both
backends (an `http(s)://` target is always S3), so bytes never pass through Python. A local path is chdb-only
(`INSERT INTO FUNCTION file()`): a remote server cannot reach the client's
disk, so it raises. `s3_truncate_on_insert` follows
`overwrite`; an existing key is otherwise ClickHouse's error.

<!-- req: export-format -->
The format comes from the extension, mapped as ClickHouse maps it (`.csv` is
headerless `CSV`), or from `format=`, which takes any output format.

# Azure

<!-- req: azure-rendering -->
`az://container/path` renders as `azureBlobStorage(<collection>, container =
'...', blob_path = '...', format = '...')` for open, the pointer engine and
export. The endpoint and key live in a ClickHouse named collection, so no
secret reaches aaiclick's SQL, the operation log or `schema_doc`;
`Schema.connection` stores only the name.

<!-- req: azure-collection-per-backend -->
| Backend           | Collection                                                                       |
|-------------------|----------------------------------------------------------------------------------|
| ClickHouse server | Operator-defined in `config.d`; `connection=` required; needs `NAMED COLLECTION` |
| chdb              | Defined from `AZURE_STORAGE_CONNECTION_STRING` once per client and key, any name |

<!-- req: azure-collection-handling -->
- **chdb**: `CREATE ... IF NOT EXISTS` then `ALTER ... SET`, so a collection
  persisted by an earlier session follows the current env. These two
  statements alone carry the key and are never oplog-recorded, but chdb saves
  the collection, key included, as plain text under its data directory.
- **Collection contract**: endpoint and credentials only. aaiclick always adds
  `container`, `blob_path` and `format`; overriding a stored key needs
  `SHOW NAMED COLLECTIONS SECRETS`.
- **Export**: `overwrite` maps to `azure_truncate_on_insert`; it and
  `azure_create_new_file_on_insert` are reserved, as for S3.
- **Not supported**: the server's own managed / workload identity —
  `docs/designs/future.md` — "Blob Storage Support".

# Why

- **A view, not `ENGINE = URL`**: the engine accepts a `SETTINGS` clause but
  ignores it on read, so `max_http_get_redirects` would have to be threaded
  through every query that touches the Object. A view applies its settings
  to every read.
- **Declared structure**: without it `url()` re-infers the schema on every
  read, about 1 s per query against a remote file. Declared, the view reads as
  fast as a URL-engine table, except a bare `count()`, which reads a column
  instead of the Parquet metadata.
- **Public URL by default**: nothing in an `http(s)://` URL tells a web file
  from an S3-compatible endpoint, and the S3 engine cannot read a web file
  (it follows no redirects). Endpoints are few and known, so they are the ones
  marked.
