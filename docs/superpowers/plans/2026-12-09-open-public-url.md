# Open a Public URL in Place Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `open_object_from_url` opens a plain `http(s)://` URL as a public URL through `url()`, with `type=` and `AAICLICK_S3_ENDPOINTS` marking S3-compatible endpoints and `ch_settings` applied to every read.

**Architecture:** A resolver in `url_utils.py` decides `"URL"` or `"S3"` for an `http(s)://` location once, at open; the result is stored on `Schema`. A public-URL pointer is a ClickHouse view over `url(url, format, structure)` whose `SETTINGS` clause carries `ch_settings`, so no read path changes. S3, Azure and File pointers stay engine tables.

**Tech Stack:** Python, ClickHouse / chdb, pytest.

**Spec:** `docs/superpowers/specs/2026-12-08-open-public-url-design.md`

## Global Constraints

- Resolution order for `http(s)://`: `type` given, then `AAICLICK_S3_ENDPOINTS` prefix, then public URL. `connection` never decides the engine.
- `LocationType = Literal["URL", "S3"]`, constants `LOCATION_URL = "URL"`, `LOCATION_S3 = "S3"`.
- `AAICLICK_S3_ENDPOINTS`: comma-separated URL prefixes, both backends, read at call time. A URL matches when it equals a prefix or continues it after `/`.
- An `http(s)://` location with `location_type=None` (older `schema_doc`) is S3.
- Export is unchanged: an `http(s)://` export target is always S3.
- Query parameters and userinfo in a URL stay rejected for every type.
- The view always declares column types in the `url()` call.
- Imports at file top; no `global`; no `Any`; no `__all__` (repo `CLAUDE.md`).
- Docs follow the `markdown-style` skill; tests follow `python-testing-style`; statements and tests are paired per `vmodel`.

## Review Focus

- A column name holding a quote or backtick: the declared structure is a SQL string literal built from quoted identifiers; it must survive both quotings. Test in Task 2.
- A public URL with no extension (`format` resolves to `auto`): `url(url, 'auto', structure)` must still read. Test in Task 2.
- `AAICLICK_S3_ENDPOINTS` with a trailing slash, spaces around commas, or empty entries: each entry is stripped, a trailing `/` is ignored, empties are skipped. Test in Task 1.
- A `ch_settings` key that is not an identifier, and string or bool values: key rejected with `ValueError`, values rendered as `_with_settings` renders them today. Test in Task 1.
- An `http(s)://` `Schema` with no `location_type` passed to `create_object`: it must build an S3 pointer, not a view. Test in Task 2.

---

### Task 1: Resolver and settings clause

**Files:**
- Modify: `aaiclick/data/url_utils.py`
- Modify: `aaiclick/data/sql_utils.py`
- Modify: `aaiclick/data/object_context/chdb_client.py:37-56` (use the shared clause)
- Test: `aaiclick/data/test_url_utils.py` (new), `aaiclick/data/test_sql_utils.py`

**Interfaces:**
- Produces, in `url_utils.py`:
  - `LOCATION_URL`, `LOCATION_S3`, `LocationType`, `S3_ENDPOINTS_ENV = "AAICLICK_S3_ENDPOINTS"`
  - `resolve_location_type(url: str, type: LocationType | None = None) -> LocationType | None` — `None` for `s3://`, `az://` and local paths; raises `ValueError` when `type` is given for one of those or is not a `LocationType`.
  - `validate_location(location: str, connection: str | None = None, location_type: LocationType | None = None) -> None` — additionally raises when `connection` is given and `location_type == LOCATION_URL`, with a message naming `type="S3"` and `AAICLICK_S3_ENDPOINTS`.
- Produces, in `sql_utils.py`: `settings_clause(settings: dict[str, str | int] | None) -> str` — `""` for none, else `"SETTINGS k=v, ..."`; raises `ValueError("Invalid ClickHouse setting name ...")` on a non-identifier key.

- [ ] **Step 1: Write the failing tests**

`aaiclick/data/test_url_utils.py` — pure functions: the returned type is the contract.

```python
@pytest.mark.parametrize(
    "url, type, endpoints, expected",
    [
        pytest.param("https://hf.co/a.parquet", None, None, LOCATION_URL, id="default-public"),
        pytest.param("http://localhost:9100/b/k", None, "http://localhost:9100", LOCATION_S3, id="env-prefix"),
        pytest.param("http://localhost:9100", None, "http://localhost:9100", LOCATION_S3, id="env-exact"),
        pytest.param("http://localhost:91000/b/k", None, "http://localhost:9100", LOCATION_URL, id="prefix-boundary"),
        pytest.param("http://m/b/k", None, " http://x , ,http://m/ ", LOCATION_S3, id="env-messy"),
        pytest.param("http://localhost:9100/b/k", LOCATION_URL, "http://localhost:9100", LOCATION_URL, id="type-beats-env"),
        pytest.param("https://hf.co/a.parquet", LOCATION_S3, None, LOCATION_S3, id="type-s3"),
        pytest.param("s3://bucket/k", None, None, None, id="s3-scheme"),
        pytest.param("az://c/k", None, None, None, id="az-scheme"),
        pytest.param("/data/k.parquet", None, None, None, id="local-path"),
    ],
)
def test_resolve_location_type(monkeypatch, url, type, endpoints, expected): ...

@pytest.mark.parametrize("url", ["s3://bucket/k", "az://c/k", "/data/k.parquet"])
def test_type_applies_only_to_http(url):  # match="http"
def test_type_must_be_known():            # resolve_location_type("https://x/a", "GCS") raises
def test_connection_rejected_on_public_url():  # validate_location(..., "lake", LOCATION_URL), match="AAICLICK_S3_ENDPOINTS"
```

`aaiclick/data/test_sql_utils.py`:

```python
@pytest.mark.parametrize(
    "settings, expected",
    [
        pytest.param(None, "", id="none"),
        pytest.param({"max_http_get_redirects": 10}, "SETTINGS max_http_get_redirects=10", id="int"),
        pytest.param({"a": True, "b": "x'y"}, "SETTINGS a=1, b='x\\'y'", id="bool-and-string"),
    ],
)
def test_settings_clause(settings, expected): ...
def test_settings_clause_rejects_bad_name():  # {"x; DROP": 1}, match="Invalid ClickHouse setting name"
```

- [ ] **Step 2: Run** `uv run pytest aaiclick/data/test_url_utils.py aaiclick/data/test_sql_utils.py -q` — expect ImportError / failures.
- [ ] **Step 3: Implement** the names above. `_with_settings` in `chdb_client.py` becomes `f"{query}\n{clause}"` when the clause is non-empty; its rendering moves to `settings_clause` unchanged.
- [ ] **Step 4: Run** the same command plus `uv run pytest aaiclick/data/object_context -q` — expect PASS.
- [ ] **Step 5: Commit** `Add location type resolver and shared settings clause`.

### Task 2: View pointer and `open_object_from_url` arguments

**Files:**
- Modify: `aaiclick/data/models.py` (`Schema`)
- Modify: `aaiclick/data/blob_sql.py`
- Modify: `aaiclick/data/object_context/object_context.py:341-376`
- Modify: `aaiclick/data/object/url.py` (`open_object_from_url`)
- Modify: `aaiclick/data/object/test_blob.py` (`bucket` fixture only)
- Modify: `claudeai/env.sh`
- Test: `aaiclick/data/object/test_open_url.py` (new)

**Interfaces:**
- Consumes: Task 1's `resolve_location_type`, `validate_location`, `settings_clause`, constants.
- Produces:
  - `Schema.location_type: LocationType | None = None`, `Schema.ch_settings: dict[str, str | int] | None = None`.
  - `blob_sql.url_function(url: str, fmt: str, columns: dict[str, ColumnInfo] | None = None) -> str` — `url('<url>', '<fmt>')`, plus a third argument `` '`name` Type, ...' `` when `columns` is given.
  - `open_object_from_url(url, columns=None, format=None, column_types=None, connection=None, type: LocationType | None = None, ch_settings: dict[str, str | int] | None = None)`.

Behavior the tests below pin:
- `open_object_from_url` resolves the type once, validates, and for `LOCATION_URL` runs `DESCRIBE` over `url_function(url, format)` with `settings=ch_settings`. `ch_settings` with any other resolved type raises `ValueError` matching `"ch_settings"`.
- `create_object`: `schema.location_type == LOCATION_URL` builds `CREATE VIEW <table> AS SELECT <cols> FROM <url_function(url, fmt, columns)> <settings_clause>`; every other located schema is unchanged. `schema.ch_settings` without `LOCATION_URL` raises.
- The `bucket` fixture also sets `AAICLICK_S3_ENDPOINTS` to `http://{_HOST}:{port}`, so existing S3 tests pass untouched. `claudeai/env.sh` exports it as `http://localhost:9100`.

- [ ] **Step 1: Write the failing tests** in `aaiclick/data/object/test_open_url.py`.

Fixture: a module-scoped `web` HTTP server (stdlib `HTTPServer`, same host handling as `fileserver` in `test_insert_from_url.py`) serving `aaiclick/url_samples/sample.parquet` at `/sample.parquet` and `/sample` (no extension), and answering `/redirect.parquet` with a 302 to `/sample.parquet` (absolute `Location` echoing the request `Host`). HEAD answers 200 with `Content-Length` and no `Accept-Ranges`. The sample has 200 rows (`_NUM_ROWS = 200`), columns `id` (1..200), `price`, `name` (`item_<id>`).

```python
# req: user_guide/object/blob_storage/open-public-url
async def test_public_url_is_queried_in_place(ctx, web):
    opened = await open_object_from_url(f"{web}/sample.parquet")
    assert await (await opened.count()).data() == _NUM_ROWS
    assert await (await opened.view(where="id <= 3").count()).data() == 3
    grouped = await (await opened.view(where="id <= 4").group_by("name").count()).data()
    assert sorted(grouped["name"]) == ["item_1", "item_2", "item_3", "item_4"]

async def test_public_url_selected_columns(ctx, web):       # columns=["id", "price"] -> exactly those keys
async def test_public_url_without_extension(ctx, web):      # f"{web}/sample" opens and counts
async def test_public_url_column_types_skip_inference(ctx, web):  # column_types={"id": ColumnInfo("Int64")} -> data matches

# req: user_guide/object/blob_storage/open-public-url-redirects
async def test_public_url_follows_redirect_with_ch_settings(ctx, web):
    opened = await open_object_from_url(f"{web}/redirect.parquet", ch_settings={"max_http_get_redirects": 10})
    assert await (await opened.count()).data() == _NUM_ROWS
    assert await (await opened["id"].sum()).data() == 20100   # a second read: the setting travels with the Object

async def test_public_url_redirect_without_setting_raises(ctx, web):   # match="[Rr]edirect"

# req: designs/blob_storage/public-url-pointer
async def test_public_url_object_is_read_only(ctx, web):    # insert raises match="read-only"
async def test_public_url_pointer_dropped_at_context_exit(web):
    # open inside object_context(), keep the table name, exit, then EXISTS TABLE == 0 in a fresh context
async def test_public_url_survives_a_task_boundary(ctx, web):
    # as test_located_object_survives_a_task_boundary; opened via /redirect.parquet with ch_settings, rehydrated.data() matches
async def test_public_url_column_name_with_quote(ctx, web):
    # `web` also serves /quoted.csv, a CSVWithNames body "it's,b`c\n1,2\n"; open it and read both columns

# req: user_guide/object/blob_storage/open-url-type
async def test_type_s3_marks_an_unlisted_endpoint(ctx, bucket, monkeypatch):
    # delenv AAICLICK_S3_ENDPOINTS; open sample_url with type="S3" reads SAMPLE_TABLE  (lives in test_blob.py, needs its fixtures)

@pytest.mark.parametrize(
    "url, kwargs, match",
    [
        pytest.param("https://x.test/a.parquet", {"connection": "lake"}, "AAICLICK_S3_ENDPOINTS", id="connection-on-public"),
        pytest.param("s3://bucket/a.parquet", {"type": "S3"}, "http", id="type-on-s3-scheme"),
        pytest.param("s3://bucket/a.parquet", {"ch_settings": {"a": 1}}, "ch_settings", id="settings-on-s3"),
        pytest.param("https://x.test/a.parquet", {"type": "S3", "ch_settings": {"a": 1}}, "ch_settings", id="settings-on-marked-s3"),
        pytest.param("https://x.test/a.parquet", {"column_types": {"a": ColumnInfo("Int64")}, "ch_settings": {"x y": 1}},
                     "setting name", id="bad-setting-name"),
    ],
)
async def test_open_rejects_bad_public_url_arguments(ctx, url, kwargs, match): ...

async def test_http_schema_without_location_type_is_s3(ctx, bucket, sample_url):
    # create_object(Schema(..., location=sample_url, format="Parquet")) with env unset still reads SAMPLE_TABLE (test_blob.py)
```

- [ ] **Step 2: Run** `uv run pytest aaiclick/data/object/test_open_url.py -q` — expect failures (`TypeError: unexpected keyword 'type'`, S3 errors).
- [ ] **Step 3: Implement** `Schema` fields, `url_function`, the `create_object` view branch, and the `open_object_from_url` arguments and docstring (literal values `"URL"` / `"S3"`; the two limits: no `*` globs on a public URL, no query parameters).
- [ ] **Step 4: Run** `uv run pytest aaiclick/data -q` on chdb, then `source claudeai/env.sh && uv run pytest aaiclick/data/object/test_open_url.py aaiclick/data/object/test_blob.py aaiclick/data/object/test_local_file.py -q` on the server — expect PASS on both.
- [ ] **Step 5: Commit** `Open plain http(s) URLs through url() in open_object_from_url`.

### Task 3: Docs of record, cleanup, full verification

**Files:**
- Modify: `docs/user_guide/object/blob_storage.md`, `docs/user_guide/object/index.md` (quick-reference row)
- Modify: `docs/designs/blob_storage.md`
- Modify: module docstrings of `aaiclick/data/object/url.py`, `aaiclick/data/blob_sql.py`
- Delete: `docs/superpowers/specs/2026-12-08-open-public-url-design.md`, this plan

- [ ] **Step 1: User guide.** Add markers `open-public-url` (a plain `http(s)://` URL is a public web file, read in place), `open-public-url-redirects` (`ch_settings`, with the `max_http_get_redirects` example), `open-url-type` (the resolution table, `type="S3"`, `AAICLICK_S3_ENDPOINTS`). Rewrite the **URLs** bullet under `open-object-from-url-rules`; state the two limits. Update the quick-reference signature to `open_object_from_url(url, type, ch_settings)`.
- [ ] **Step 2: Design doc.** Under "Located Objects": marker `public-url-pointer` — the view over `url()` with declared structure and baked `SETTINGS`, why not `ENGINE = URL` (settings ignored on read; inference costs ~1 s per read), `Schema.location_type` / `ch_settings`. Update `located-object-pointer` to name the four pointer kinds. Decisions go in a `# Why` section.
- [ ] **Step 3: Tags.** Every new marker has a `# req:` tag on a Task 2 test; run `uv run pytest aaiclick/test_vmodel.py -q` — expect PASS.
- [ ] **Step 4: Remove** the spec and this plan; `grep -rn "superpowers/specs/2026-12-08\|superpowers/plans/2026-12-09" .` returns nothing.
- [ ] **Step 5: Verify.** `uv run ruff check . && uv run ruff format --check .`; `uv run pytest -n auto -q` on chdb; the Task 2 server command again. Manual check on both backends: open the Hugging Face URL from the spec with `ch_settings={"max_http_get_redirects": 10}`, expect `count == 5400`.
- [ ] **Step 6: Commit** `Document public URL pointers`, push, then the `check-pr` skill for CI.
