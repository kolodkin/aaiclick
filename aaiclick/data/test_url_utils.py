"""Tests for how a located URL resolves to an engine.

Pure functions: the resolved type, or the ``ValueError``, is the contract.
"""

from __future__ import annotations

import pytest

from aaiclick.data.url_utils import (
    LOCATION_S3,
    LOCATION_URL,
    S3_ENDPOINTS_ENV,
    resolve_location_type,
    validate_location,
)


@pytest.mark.parametrize(
    "url, type, endpoints, expected",
    [
        pytest.param("https://hf.co/a.parquet", None, None, LOCATION_URL, id="default-public"),
        pytest.param("http://localhost:9100/b/k", None, "http://localhost:9100", LOCATION_S3, id="env-prefix"),
        pytest.param("http://localhost:9100", None, "http://localhost:9100", LOCATION_S3, id="env-exact"),
        pytest.param("http://localhost:91000/b/k", None, "http://localhost:9100", LOCATION_URL, id="prefix-boundary"),
        pytest.param("http://m/b/k", None, " http://x , ,http://m/ ", LOCATION_S3, id="env-messy"),
        pytest.param("HTTP://LocalHost:9100/b/K", None, "http://localhost:9100", LOCATION_S3, id="env-case"),
        pytest.param("https://minio.internal/b/k", None, "minio.internal", LOCATION_S3, id="env-no-scheme"),
        pytest.param(
            "https://localhost:9100/b/k", None, "http://localhost:9100", LOCATION_URL, id="env-scheme-differs"
        ),
        pytest.param("http://m/Lake/k", None, "http://m/lake", LOCATION_URL, id="env-path-case-kept"),
        pytest.param(
            "http://localhost:9100/b/k", LOCATION_URL, "http://localhost:9100", LOCATION_URL, id="type-beats-env"
        ),
        pytest.param("https://hf.co/a.parquet", LOCATION_S3, None, LOCATION_S3, id="type-s3"),
        pytest.param("s3://bucket/k", None, None, None, id="s3-scheme"),
        pytest.param("az://c/k", None, None, None, id="az-scheme"),
        pytest.param("/data/k.parquet", None, None, None, id="local-path"),
    ],
)
def test_resolve_location_type(monkeypatch, url, type, endpoints, expected):
    if endpoints is None:
        monkeypatch.delenv(S3_ENDPOINTS_ENV, raising=False)
    else:
        monkeypatch.setenv(S3_ENDPOINTS_ENV, endpoints)
    assert resolve_location_type(url, type) == expected


@pytest.mark.parametrize("url", ["s3://bucket/k", "az://c/k", "/data/k.parquet"])
def test_type_applies_only_to_http(url):
    with pytest.raises(ValueError, match="http"):
        resolve_location_type(url, LOCATION_S3)


def test_type_must_be_known():
    with pytest.raises(ValueError, match="type must be"):
        resolve_location_type("https://x.test/a.parquet", "GCS")  # type: ignore[arg-type]


def test_connection_rejected_on_public_url():
    with pytest.raises(ValueError, match=S3_ENDPOINTS_ENV):
        validate_location("https://x.test/a.parquet", "lake", LOCATION_URL)


@pytest.mark.parametrize(
    "location, match",
    [
        # On ``url()`` a bare ``?`` is a query string, not a glob, so it could carry a keyless token.
        pytest.param("https://x.test/a.parquet?download", "query", id="valueless-query"),
        pytest.param("s3://bucket/a.parquet", "http", id="s3-scheme-typed-url"),
        pytest.param("/data/a.parquet", "http", id="local-path-typed-url"),
    ],
)
def test_public_url_location_rejected(location, match):
    with pytest.raises(ValueError, match=match):
        validate_location(location, None, LOCATION_URL)
