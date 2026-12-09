Open a Public URL in Place
---

`open_object_from_url` sends every `http(s)://` URL to the ClickHouse `S3`
engine, so an ordinary web file cannot be opened. This spec makes a plain
`http(s)://` URL a public URL read through `url()`, and adds explicit ways to
mark an `http(s)://` host as S3.

Current design: `docs/designs/blob_storage.md` — "Located Objects".

# Problem

Measured on chdb 26.9.2.1 and ClickHouse server 26.10.25.13 against a Hugging
Face Parquet file (5,400 rows, ~35 MB):

| Call                                              | Result                                              |
|---------------------------------------------------|-----------------------------------------------------|
| `open_object_from_url(hf_url)`                    | `S3_ERROR`, HTTP 302: the S3 client follows no 302  |
| `s3(hf_url)` with `max_http_get_redirects = 10`   | Same 302: the setting does not apply to S3          |
| `url(hf_url)` without the setting                 | `TOO_MANY_REDIRECTS`                                |
| `url(hf_url)` with `max_http_get_redirects = 10`  | Works                                               |
| `create_object_from_url(..., ch_settings=...)`    | Works, ~1.7 s                                       |

`open_object_from_url` has no `ch_settings`, and the S3 engine is the wrong
reader for a web file whatever the settings.

# Behavior

## Which engine opens a URL

The scheme decides, except for `http(s)://`, where the first match wins:

| Order | Condition                                         | Opens as   |
|-------|---------------------------------------------------|------------|
| 1     | `type` given                                      | That type  |
| 2     | URL starts with an `AAICLICK_S3_ENDPOINTS` prefix | S3         |
| 3     | None of the above                                 | Public URL |

`connection` does not decide the engine: it only names the credentials of a
URL already resolved to S3.

`s3://` (S3), `az://` (Azure) and local paths (File, chdb only) are unchanged.

```python
# Public URL: the new default
hf = await open_object_from_url(
    "https://huggingface.co/api/datasets/blanchon/EuroSAT_RGB/parquet/default/test/0.parquet",
    ch_settings={"max_http_get_redirects": 10},
)

# S3-compatible endpoint, marked per call
daily = await open_object_from_url("http://localhost:9100/aaiclick-test/daily.parquet", type="S3")

# With AAICLICK_S3_ENDPOINTS listing the endpoint, no type is needed
daily = await open_object_from_url("http://localhost:9100/aaiclick-test/daily.parquet", connection="s3_test")
```

```bash
# S3-compatible endpoint, marked once per deployment (both backends)
export AAICLICK_S3_ENDPOINTS="http://localhost:9100,https://minio.internal"
```

## New arguments

| Argument      | Type                                 | Meaning                                                    |
|---------------|--------------------------------------|------------------------------------------------------------|
| `type`        | `Literal["URL", "S3"] \| None`       | Engine for an `http(s)://` URL; `None` infers it           |
| `ch_settings` | `dict[str, str \| int] \| None`      | ClickHouse settings for every read of a public-URL Object  |

Rejected with `ValueError`:

- `type` on a URL that is not `http(s)://`.
- `connection` on a URL that resolves to a public URL: mark it with
  `type="S3"` or `AAICLICK_S3_ENDPOINTS`.
- `ch_settings` on anything but a public URL.
- A `ch_settings` key that is not a bare identifier (it is inlined into SQL).

## Environment variable

`AAICLICK_S3_ENDPOINTS` is a comma-separated list of URL prefixes, read on both
backends. A URL matches when it equals a prefix or continues it after a `/`, so
`http://localhost:9100` does not match `http://localhost:91000/x`. It is read
at call time, never at import.

## Limits

Stated in the docstring and the design doc, not planned work:

- A public URL does not expand `*` globs (`url()` supports `{a,b}` and `{1..9}` only).
- A URL still may not carry query parameters, so signed links are rejected.
- Export is unchanged: an `http(s)://` export target is always S3.

# Design

## The pointer is a view

The settings must reach every read. `ENGINE = URL(...) SETTINGS ...` is
accepted but ignored on read; a view over `url()` carries them (verified on
both backends for `count`, `GROUP BY` with `WHERE`, and a self-join):

```sql
CREATE VIEW t_123 AS
SELECT `label`, `filename`
FROM url('https://...', 'Parquet', '`label` Nullable(Int64), `filename` Nullable(String)')
SETTINGS max_http_get_redirects = 10
```

The view always declares the column types in the `url()` call. Without them
ClickHouse re-infers the schema on every read, which cost about 1 s per query;
declared, the view reads as fast as a URL-engine table (median seconds, same on
both backends):

| Query                      | View, inferred | View, declared | URL-engine table |
|----------------------------|----------------|----------------|------------------|
| `count()`                  | 1.6            | 0.7            | 0.2              |
| `GROUP BY label`           | 1.6            | 0.7            | 0.7              |
| `WHERE label = 3` count    | 1.2            | 0.3            | 0.3              |
| `filename LIMIT 3`         | 1.5            | 0.5            | 0.4              |
| `sum(length(image.bytes))` | 1.6            | 0.75           | 0.7              |

A bare `count()` stays about 0.5 s slower through the view: the table answers
it from the Parquet metadata, the view reads a column.

- No read path changes: operators, views and aggregations keep querying the
  table name.
- `INSERT` into a view is refused by ClickHouse; `_check_writable` still raises
  first, on `Schema.location`.
- `DROP TABLE IF EXISTS` drops a view, so lifecycle cleanup is unchanged.
- The view lists the Object's columns, so `columns=` narrows it; the declared
  types are the inferred ones or the caller's `column_types`.

S3, Azure and File pointers stay engine tables.

## Schema

`Schema` gains two fields, so the pointer can be rebuilt across a task
boundary without re-reading the env:

| Field           | Type                             | Meaning                                       |
|-----------------|----------------------------------|-----------------------------------------------|
| `location_type` | `Literal["URL", "S3"] \| None`   | Resolved engine of an `http(s)://` `location` |
| `ch_settings`   | `dict[str, str \| int] \| None`  | Settings baked into a public-URL view         |

`open_object_from_url` resolves the type once and stores the result;
`create_object` trusts `location_type` and never consults the env. A schema
with an `http(s)://` location and no `location_type` (written before this
change) is S3.

Constants per the `Literal` convention: `LOCATION_URL = "URL"`,
`LOCATION_S3 = "S3"`, `LocationType = Literal["URL", "S3"]`.

## Files

| File                                             | Change                                                        |
|--------------------------------------------------|---------------------------------------------------------------|
| `aaiclick/data/url_utils.py`                     | `LocationType`, resolver, env prefix match, argument checks   |
| `aaiclick/data/blob_sql.py`                      | `url(...)` source and the view's `SETTINGS` clause            |
| `aaiclick/data/object/url.py`                    | `type`, `ch_settings`; DESCRIBE through the resolved source   |
| `aaiclick/data/object_context/object_context.py` | `CREATE VIEW` branch for a public-URL location                |
| `aaiclick/data/models.py`                        | `Schema.location_type`, `Schema.ch_settings`                  |
| `claudeai/env.sh`                                | `AAICLICK_S3_ENDPOINTS` for MinIO                             |
| `.github/workflows/_test-reusable.yaml`          | `AAICLICK_S3_ENDPOINTS` for MinIO                             |
| `docs/designs/blob_storage.md`                   | Engine table, view pointer, limits                            |
| `docs/user_guide/object/blob_storage.md`         | Public URLs, `type`, the env var, redirects                   |

## Breaking change

Every caller that opens an S3-compatible `http(s)://` URL must add `type="S3"`
or list the endpoint in `AAICLICK_S3_ENDPOINTS`, with or without a
`connection`. Without either, a `connection` raises `ValueError`, and a
private bucket opened without one is read anonymously and refused.

# Tests

Each pairs with a `<!-- req: -->` statement per the `vmodel` skill.

- Public URL: a local HTTP server serves a Parquet file; open, `count`,
  `group_by`, `view(where=...)`, `columns=`.
- Redirect: the existing `redirect_server` fixture in
  `aaiclick/data/object/test_insert_from_url.py`; opens with
  `ch_settings={"max_http_get_redirects": 10}`, fails without.
- Resolution order: parametrized over `type`, env prefix, none; `connection`
  alone does not make a URL S3.
- Prefix match boundary (`:9100` vs `:91000`).
- Rejected arguments: the `ValueError` cases above.
- Read-only: `insert` raises on a public-URL Object.
- Task boundary: a public-URL Object survives it, settings included.
- Existing MinIO tests pass unchanged with the env var set.

# Open Points

- The view pointer was run through Object operations on both backends by
  rewriting the SQL at the client: `count`, `sum`, arithmetic, `group_by`,
  `view(where=...)`, `columns=` and `copy()` all work. Not yet checked: drop at
  context exit and the task boundary.
- `.data()` on a binary `String` column fails on chdb with `UnicodeDecodeError`
  (also on ingested Objects). Separate bug, out of scope.
