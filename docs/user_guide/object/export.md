Export
---

# Export

Export data to a local file, in the format its extension names. The embedded
chdb engine writes straight to disk with no Python round-trip, so
multi-million-row exports stay memory-bounded. <!-- req: object, export: export() writes an Object to a file in the format its extension names -->

- View constraints (`where`, `limit`, `order_by`) are honored. <!-- req: object, export, view -->
- An existing file is replaced. <!-- req: object, export, replace -->
- A failed export leaves an existing file as it was. <!-- req: object, export, failed -->
- It returns the absolute path written. <!-- req: object, export, path -->

```python
await obj.export("/tmp/data.csv")
await obj.export("/tmp/data.parquet")
await obj.view(where="score > 10", limit=1000).export("/tmp/top.jsonl")
```

## Supported extensions

The extension picks the format. <!-- req: object, export, format, extension --> An extension
outside this table, or none, raises `ValueError`. <!-- req: object, export, format, unsupported: an unknown or missing extension raises ValueError -->

| Extension                       | ClickHouse format | Notes                                  |
|---------------------------------|-------------------|----------------------------------------|
| `.csv`                          | `CSV`             | no header row                          |
| `.tsv`                          | `TSV`             | no header row                          |
| `.json`                         | `JSON`            | one document: `meta`, `data`, `rows`   |
| `.jsonl` / `.ndjson`            | `JSONEachRow`     | newline-delimited JSON                 |
| `.parquet`                      | `Parquet`         | columnar, best for large datasets      |
| `.arrow`                        | `Arrow`           | Apache Arrow IPC stream                |
| `.orc`                          | `ORC`             | Apache ORC columnar                    |
| `.avro`                         | `Avro`            | Avro container with embedded schema    |
| `.md`                           | `Markdown`        | pipe-delimited markdown table          |
| `.xml`                          | `XML`             | one `<row>` element per record         |
| `.sql`                          | `SQLInsert`       | `INSERT INTO table VALUES (...)`       |

These are the formats ClickHouse itself picks for each extension. `format=`
overrides the extension with any ClickHouse output format: <!-- req: object, export, format, override: format= overrides the extension -->

```python
await obj.export("/tmp/data.csv", format="CSVWithNames")  # with a header row
await obj.export("/tmp/data.bin", format="Native")
```

`ch_settings=` sends ClickHouse settings with the export statement, for a local
file <!-- req: object, export, settings, file: ch_settings= applies to a local file export --> and for a bucket: <!-- req: object, export, settings, bucket: ch_settings= applies to a bucket export -->

```python
await obj.export("/tmp/data.csv", ch_settings={"format_csv_delimiter": ";"})
await obj.export(url, ch_settings={"output_format_parquet_compression_method": "snappy"})
```

On a bucket export, `s3_truncate_on_insert`, `s3_create_new_file_on_insert` and
`s3_allow_server_credentials_in_user_queries` raise: `overwrite` owns the
first, the second would write to a different key, and the third stays a
[profile setting](blob_storage.md#credentials). <!-- req: object, export, settings, reserved: a setting that aaiclick owns on a bucket export raises ValueError -->

## Compression

Append a compression suffix and ClickHouse compresses the file: `.gz`, `.xz`,
`.zst`, `.br`, `.lz4`, `.snappy`. <!-- req: object, export, compression, suffix: a compression suffix compresses the file -->
`.bz2` works on a ClickHouse server only; chdb cannot write it and raises `ValueError`. <!-- req: object, export, compression, bz2: chdb rejects a .bz2 export -->

```python
await obj.export("/tmp/data.csv.gz")
await obj.export("/tmp/data.parquet.gz")
await obj.export("/tmp/data.json.xz")
```

!!! warning "Local files need the chdb backend"
    A remote ClickHouse cannot reach the client's disk, so a local path raises
    `ValueError` there. <!-- req: object, export, local needs chdb: a local path raises ValueError on a remote ClickHouse --> Export to a [bucket](#bucket-targets) instead.

## Bucket targets

An `http(s)://` or `s3://` path is written to object storage by ClickHouse
itself, on both backends, and `export` returns the URL: <!-- req: object, export, bucket, written: export() to a bucket URL writes the file there and returns the URL -->

```python
url = await daily.export("s3://lake/reports/daily_2026_10.parquet")
await daily.export(url, overwrite=True)  # an existing key raises without it
```

- An existing key raises, and stays as it was, unless `overwrite=True`. <!-- req: object, export, bucket, overwrite -->
- View constraints apply to a bucket export. <!-- req: object, export, bucket, view -->
- A URL with another scheme (`ftp://`) raises `ValueError`. <!-- req: object, export, bucket, scheme -->

Compression suffixes work as for local files. Credentials:
[Blob Storage](blob_storage.md#blob-storage).
