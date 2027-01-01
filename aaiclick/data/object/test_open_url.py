"""Tests for ``open_object_from_url()`` over a plain ``http(s)://`` URL: a
public web file read in place through ClickHouse's ``url()``.

The ``web`` fixture serves ``aaiclick/url_samples/sample.parquet`` (200 rows:
``id`` 1..200, ``price``, ``name`` ``item_<id>``) from a local HTTP server. Set
AAICLICK_TEST_FILESERVER_HOST=host.docker.internal where ClickHouse runs in
Docker. S3-typed ``http(s)://`` URLs are covered in ``test_blob.py``.
"""

from __future__ import annotations

import os
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from aaiclick import ColumnInfo, open_object_from_url
from aaiclick.data.object_context import get_ch_client, object_context
from aaiclick.data.url_utils import S3_ENDPOINTS_ENV
from aaiclick.orchestration.execution.runner import deserialize_task_params
from aaiclick.testing import tid

_NUM_ROWS = 200
_ID_SUM = _NUM_ROWS * (_NUM_ROWS + 1) // 2
_HOST = os.getenv("AAICLICK_TEST_FILESERVER_HOST", "localhost")
_SAMPLE = Path(__file__).resolve().parent.parent.parent / "url_samples" / "sample.parquet"
_REDIRECTS = {"max_http_get_redirects": 10}


class _WebHandler(BaseHTTPRequestHandler):
    """Serves the sample under two names, a CSV with awkward column names, and
    a 302 to the sample. The redirect echoes the client's ``Host`` so it
    resolves from a ClickHouse container too. HEAD advertises no
    ``Accept-Ranges``, so the engine reads with one plain GET."""

    bodies: dict[str, bytes] = {}
    requests = 0

    def _headers_200(self, length: int):
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(length))
        self.end_headers()

    def do_HEAD(self):
        type(self).requests += 1
        self._headers_200(len(type(self).bodies.get(self.path, type(self).bodies["/sample.parquet"])))

    def do_GET(self):
        type(self).requests += 1
        if self.path == "/redirect.parquet":
            self.send_response(302)
            self.send_header("Location", f"http://{self.headers['Host']}/sample.parquet")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        body = type(self).bodies.get(self.path)
        if body is None:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self._headers_200(len(body))
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


@pytest.fixture(scope="module")
def web() -> Iterator[str]:
    """A throwaway web server on a free port, with no S3 endpoint listed."""
    sample = _SAMPLE.read_bytes()
    _WebHandler.bodies = {
        "/sample.parquet": sample,
        "/sample": sample,
        "/quoted.csv": b"it's,c`\\b\n1,2\n",
        "/headerless.csv": b"1,2,3\n4,5,6\n",
    }
    server = HTTPServer(("0.0.0.0", 0), _WebHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with pytest.MonkeyPatch.context() as env:
            env.delenv(S3_ENDPOINTS_ENV, raising=False)
            yield f"http://{_HOST}:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()


# req: object, blob, public url, in place
async def test_public_url_is_queried_in_place(ctx, web):
    opened = await open_object_from_url(f"{web}/sample.parquet")
    assert await (await opened.count()).array() == [_NUM_ROWS]
    assert await (await opened.view(where="id <= 3").count()).array() == [3]
    grouped = await (await opened.view(where="id <= 4").group_by("name").count()).data()
    assert sorted(grouped["name"]) == ["item_1", "item_2", "item_3", "item_4"]


# req: object, blob, schema, columns
async def test_public_url_selected_columns(ctx, web):
    opened = await open_object_from_url(f"{web}/sample.parquet", columns=["id", "price"])
    assert await opened.view(limit=2).data() == {"id": [1, 2], "price": [1.5, 3.0]}


# req: object, blob, format, detected
async def test_public_url_without_extension(ctx, web):
    """No extension: ClickHouse detects the format from the content."""
    opened = await open_object_from_url(f"{web}/sample")
    assert await (await opened.count()).array() == [_NUM_ROWS]


# req: object, blob, schema, column types
async def test_public_url_column_types_skip_inference(ctx, web):
    """With ``column_types`` the open sends the server nothing: no DESCRIBE."""
    before = _WebHandler.requests
    opened = await open_object_from_url(f"{web}/sample.parquet", column_types={"id": ColumnInfo("Int64")})
    assert _WebHandler.requests == before
    assert await (await opened["id"].sum()).array() == [_ID_SUM]


async def test_public_url_inference_reads_the_file(ctx, web):
    """The counterpart: without ``column_types`` the open does reach the server."""
    before = _WebHandler.requests
    await open_object_from_url(f"{web}/sample.parquet")
    assert _WebHandler.requests > before


# req: object, blob, csv, headerless
# req: object, blob, csv, headerless, columns
async def test_columns_a_positional_format_cannot_narrow_fail_at_open(ctx, web):
    """A headerless CSV is read by position, so a narrower column list cannot
    be read; the open says so instead of the first query."""
    assert await (await open_object_from_url(f"{web}/headerless.csv")).data() == {
        "c1": [1, 4],
        "c2": [2, 5],
        "c3": [3, 6],
    }
    with pytest.raises(Exception, match="c2"):
        await open_object_from_url(f"{web}/headerless.csv", columns=["c2"])


async def test_public_url_column_name_with_quote(ctx, web):
    """Column names are quoted twice in the pointer: as identifiers, then
    inside a string literal. ``\\b`` is an escape ClickHouse would read as a backspace."""
    opened = await open_object_from_url(f"{web}/quoted.csv", format="CSVWithNames")
    assert await opened.data() == {"it's": [1], "c`\\b": [2]}


# req: object, blob, public url, settings
async def test_public_url_follows_redirect_with_ch_settings(ctx, web):
    opened = await open_object_from_url(f"{web}/redirect.parquet", ch_settings=_REDIRECTS)
    assert await (await opened.count()).array() == [_NUM_ROWS]
    # A second read: the setting travels with the Object, not with the call.
    assert await (await opened["id"].sum()).array() == [_ID_SUM]


# req: object, blob, public url, redirect
async def test_public_url_redirect_without_setting_raises(ctx, web):
    with pytest.raises(Exception, match="[Rr]edirect"):
        await open_object_from_url(f"{web}/redirect.parquet")


# req: object, blob, read only, insert
async def test_public_url_object_is_read_only(ctx, web):
    opened = await open_object_from_url(f"{web}/sample.parquet")
    with pytest.raises(ValueError, match="read-only"):
        await opened.insert({"id": [1], "price": [1.0], "name": ["x"]})


# req: object, blob, temporary
async def test_public_url_pointer_dropped_at_context_exit(web):
    async with object_context():
        opened = await open_object_from_url(f"{web}/sample.parquet")
        table = opened.table
        assert await get_ch_client().command(f"EXISTS TABLE {table}") == 1
    async with object_context():
        assert await get_ch_client().command(f"EXISTS TABLE {table}") == 0


# req: object, blob, public url, settings, across tasks
async def test_public_url_survives_a_task_boundary(ctx, web):
    opened = await open_object_from_url(f"{web}/redirect.parquet", columns=["id"], ch_settings=_REDIRECTS)
    params = await deserialize_task_params({"data": opened._serialize_ref()}, job_id=tid(0))
    rehydrated = params["data"]
    assert rehydrated.schema.ch_settings == _REDIRECTS
    assert await (await rehydrated["id"].sum()).array() == [_ID_SUM]
    with pytest.raises(ValueError, match="read-only"):
        await rehydrated.insert({"id": [1]})


# req: object, blob, public url, connection
# req: object, blob, storage, misfit
# req: object, blob, public url, settings, s3
@pytest.mark.parametrize(
    "url, kwargs, match",
    [
        pytest.param("https://x.test/a.parquet", {"connection": "lake"}, S3_ENDPOINTS_ENV, id="connection-on-public"),
        pytest.param("s3://bucket/a.parquet", {"storage": "URL"}, "does not fit", id="url-storage-on-s3-scheme"),
        pytest.param("s3://bucket/a.parquet", {"ch_settings": {"a": 1}}, "ch_settings", id="settings-on-s3"),
        pytest.param(
            "https://x.test/a.parquet",
            {"storage": "S3", "ch_settings": {"a": 1}},
            "ch_settings",
            id="settings-on-marked-s3",
        ),
        pytest.param(
            "https://x.test/a.parquet",
            {"column_types": {"a": ColumnInfo("Int64")}, "ch_settings": {"x y": 1}},
            "setting name",
            id="bad-setting-name",
        ),
    ],
)
async def test_open_rejects_bad_public_url_arguments(ctx, monkeypatch, url, kwargs, match):
    monkeypatch.delenv(S3_ENDPOINTS_ENV, raising=False)
    with pytest.raises(ValueError, match=match):
        await open_object_from_url(url, **kwargs)
