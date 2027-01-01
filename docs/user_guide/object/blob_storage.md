Blob Storage
---

# Blob Storage

`open_object_from_url` opens a file in object storage or on the web as an
Object and queries it in place — nothing is ingested. <!-- req: object, blob, open: open_object_from_url() opens a remote file as an Object and queries it in place --> With `export` it lets one job hand
a result to the next as a plain URL:

```python
url = await daily.export("s3://lake/reports/daily.parquet")

# next job, any cluster
daily = await open_object_from_url(url)
await daily.view(where="country = 'US'")["revenue"].sum().scalar()
```

- A file that `export` wrote opens with the same rows. <!-- req: object, blob, open, round trip -->
- `where`, a column selection and an aggregation run against the file. <!-- req: object, blob, open, in place -->
- **Schema** is inferred from the file; `columns=` narrows it. <!-- req: object, blob, schema, columns -->
- `column_types=` skips inference. <!-- req: object, blob, schema, column types -->
- **Format** follows the extension as in [Export](export.md#supported-extensions).
  `format=` takes any ClickHouse input format. <!-- req: object, blob, format, override: format= takes any ClickHouse input format -->
- With an unmapped or missing extension ClickHouse detects the format from the content. <!-- req: object, blob, format, detected -->
- **CSV / TSV headers**: ClickHouse detects a header row. <!-- req: object, blob, csv, header -->
- A headerless file exposes columns as `c1`, `c2`, …. <!-- req: object, blob, csv, headerless --> Detection cannot
  tell a header from data when every column is a string — pass `format="CSVWithNames"` there.
- A headerless file is read by position, so `columns=` cannot narrow it: the open raises. <!-- req: object, blob, csv, headerless, columns -->
- **Read-only**: `insert` raises. <!-- req: object, blob, read only, insert -->
- `insert_from_url` raises too. <!-- req: object, blob, read only, insert from url -->
- **Temporary**: the Object is a pointer dropped at context exit; the file is
  never touched. <!-- req: object, blob, temporary: the pointer is dropped at context exit -->
- **Shape**: a dict Object, or an array when the file's only column is
  `value` (what an exported array has). <!-- req: object, blob, shape: a file whose only column is value opens as an array Object -->
- **URLs**: `s3://bucket/key` for AWS, `az://container/path` for
  [Azure](#azure), `http(s)://...` for a [public URL](#public-urls) or an
  S3-compatible server such as MinIO. Another scheme raises `ValueError`. <!-- req: object, blob, url, scheme: a URL with another scheme raises ValueError -->
- Globs pass through to object storage and read every matching file. <!-- req: object, blob, url, glob -->
- A URL with userinfo or query parameters (a signed URL) is rejected. <!-- req: object, blob, url, no credentials -->

## Public URLs

A plain `http(s)://` URL is a public web file, read in place like any other
located Object: <!-- req: object, blob, public url, in place: a plain http(s) URL opens as a public web file -->

```python
movies = await open_object_from_url("https://example.com/data/movies.parquet")
await movies.view(where="year >= 2000").group_by("genre").count().data()
```

A public URL does not expand `*` globs. It takes no `connection`: passing one raises `ValueError`. <!-- req: object, blob, public url, connection: a public URL with connection= raises ValueError -->

`ch_settings` are ClickHouse settings applied to every read of the Object. <!-- req: object, blob, public url, settings -->
S3 storage takes none and raises. <!-- req: object, blob, public url, settings, s3: ch_settings on S3 storage raises ValueError -->

ClickHouse follows no redirects by default, so opening a URL that redirects raises. <!-- req: object, blob, public url, redirect -->
A host that redirects to a CDN, as Hugging Face does, needs:

```python
images = await open_object_from_url(
    "https://huggingface.co/api/datasets/blanchon/EuroSAT_RGB/parquet/default/test/0.parquet",
    ch_settings={"max_http_get_redirects": 10},
)
```

An explicit `storage=` decides how the URL is read; without one the storage is
inferred from the URL. The first match decides: <!-- req: object, blob, storage -->

| Order | Condition                                         | `storage` |
|-------|---------------------------------------------------|-----------|
| 1     | `storage=` is passed                              | As passed <!-- req: object, blob, storage, passed: a passed storage= wins over the URL --> |
| 2     | URL starts with an `AAICLICK_S3_ENDPOINTS` prefix | `"S3"` <!-- req: object, blob, storage, s3 endpoint: a URL under an AAICLICK_S3_ENDPOINTS prefix is S3 --> |
| 3     | URL starts with `s3://`                           | `"S3"` <!-- req: object, blob, storage, s3 scheme: an s3:// URL is S3 --> |
| 4     | URL starts with `az://`                           | `"AZURE"` <!-- req: object, blob, storage, az scheme: an az:// URL is Azure --> |
| 5     | URL starts with `http://` or `https://`           | `"URL"` <!-- req: object, blob, storage, http: an http(s):// URL is a public URL --> |
| 6     | Everything else                                   | `"FILE"` <!-- req: object, blob, storage, file: everything else is a local file --> |

An `http(s)://` URL takes `storage="URL"`, `"S3"` or `"AZURE"`; an unknown `storage` raises `ValueError`. <!-- req: object, blob, storage, unknown: an unknown storage= raises ValueError -->

```bash
export AAICLICK_S3_ENDPOINTS="http://localhost:9100,https://minio.internal"
```

`storage="AZURE"` reads `https://<account>/<container>/<path>` as
`az://<container>/<path>`: the host is dropped and `connection` supplies the
account. <!-- req: object, blob, storage, azure https: storage="AZURE" reads an https URL as az://container/path -->

`AAICLICK_S3_ENDPOINTS` is a comma-separated list of URL prefixes, read by the
aaiclick process on both backends. An entry without a scheme
(`minio.internal`) matches any scheme.

A `storage` the URL cannot be (`storage="URL"` on `s3://`) raises `ValueError`. <!-- req: object, blob, storage, misfit -->

## Local files

On the embedded chdb backend the same call opens a file on local disk, so an
exported path feeds straight back in. <!-- req: object, blob, local, open: on chdb a local path opens like a URL -->

- A glob opens every matching file. <!-- req: object, blob, local, glob -->
- A relative path is resolved against the working directory. <!-- req: object, blob, local, relative -->
- A remote ClickHouse raises `ValueError`, as local export does. <!-- req: object, blob, local, needs chdb -->

```python
path = await daily.export("/data/reports/daily.parquet")
daily = await open_object_from_url(path)
```

## Credentials

URLs never carry credentials; ClickHouse resolves them from its own
environment (`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`, or an IAM role).

| Backend           | Where the credentials go         | Extra setup                |
|-------------------|----------------------------------|----------------------------|
| chdb (embedded)   | the aaiclick process environment | none                       |
| ClickHouse server | the server process environment   | a `users.xml` profile line |

A ClickHouse server refuses to use its own S3 identity for user queries unless
the user's profile opts in. Mount this as
`/etc/clickhouse-server/users.d/s3.xml` (the repo ships it at
`docker/clickhouse/users.d/s3.xml`):

```xml
<clickhouse>
  <profiles>
    <default>
      <s3_allow_server_credentials_in_user_queries>1</s3_allow_server_credentials_in_user_queries>
    </default>
  </profiles>
</clickhouse>
```

The compose stack and Helm chart mount the same file with the profile commented
out, next to commented `AWS_*` entries for the ClickHouse container: uncomment
both once you have bucket credentials.

!!! warning "Without the profile line a private bucket fails with `ACCESS_DENIED`"
    Only public buckets work on a server that has not opted in. aaiclick has
    no setting of its own for this: lending the server's identity is the
    ClickHouse operator's decision.

To use different keys per bucket instead, name a ClickHouse named collection
with `connection=` — no profile line needed. <!-- req: object, blob, s3 connection: connection= names the ClickHouse named collection that holds the S3 keys --> Define it in `config.d` with only
the keys, and grant it as for [Azure](#azure):

```xml
<clickhouse>
  <named_collections>
    <lake>
      <access_key_id>...</access_key_id>
      <secret_access_key>...</secret_access_key>
    </lake>
  </named_collections>
</clickhouse>
```

```python
url = await daily.export("s3://lake/reports/daily.parquet", connection="lake")
```

On chdb `connection` is ignored for S3 — the process env is used — so the same
code runs locally.

## Azure

`az://container/path` reads and writes Azure Blob Storage through a ClickHouse
named collection. <!-- req: object, blob, azure, read write: an az:// URL exports to and opens from Azure Blob Storage --> The account endpoint and key never appear in a URL or in the
SQL aaiclick sends. Pass the collection's name as `connection=`:

```python
url = await daily.export("az://reports/2026/daily.parquet", connection="lake")
daily = await open_object_from_url(url, connection="lake")
```

| Backend           | Where the credentials go                                        |
|-------------------|-----------------------------------------------------------------|
| chdb (embedded)   | `AZURE_STORAGE_CONNECTION_STRING` in the aaiclick environment <!-- req: object, blob, azure, chdb: on chdb Azure needs AZURE_STORAGE_CONNECTION_STRING --> |
| ClickHouse server | a named collection the operator defines; `connection=` required <!-- req: object, blob, azure, server: on a server Azure needs connection= --> |

On chdb every `connection` name reads the one environment variable, so job code
written for a server runs unchanged; `connection` may be omitted there. chdb
saves the collection, key included, in plain text under its data directory. On a
server, define the collection in `config.d` with only the endpoint and
credentials — aaiclick sends `container`, `blob_path` and `format` itself — and
grant it to the aaiclick user:

```xml
<clickhouse>
  <named_collections>
    <lake>
      <connection_string>DefaultEndpointsProtocol=https;AccountName=...;AccountKey=...;EndpointSuffix=core.windows.net</connection_string>
    </lake>
  </named_collections>
</clickhouse>
```

```sql
GRANT NAMED COLLECTION ON lake TO aaiclick
```

!!! warning "Without the grant every `az://` call fails with `ACCESS_DENIED`"
    ClickHouse checks `NAMED COLLECTION ON <name>` on each query. A collection
    that stores `container` or `blob_path` needs `SHOW NAMED COLLECTIONS SECRETS`
    as well, since aaiclick overrides them.
