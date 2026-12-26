"""Tests for how a location resolves to its storage.

Pure functions: the resolved storage, or the ``ValueError``, is the contract.
"""

from __future__ import annotations

import pytest

from aaiclick.data.url_utils import (
    S3_ENDPOINTS_ENV,
    STORAGE_AZURE,
    STORAGE_FILE,
    STORAGE_S3,
    STORAGE_URL,
    azure_location,
    resolve_storage,
    validate_location,
)


# req: object, blob, storage, passed
# req: object, blob, storage, s3 endpoint
# req: object, blob, storage, s3 scheme
# req: object, blob, storage, az scheme
# req: object, blob, storage, http
# req: object, blob, storage, file
@pytest.mark.parametrize(
    "url, storage, endpoints, expected",
    [
        pytest.param("https://hf.co/a.parquet", None, None, STORAGE_URL, id="default-public"),
        pytest.param("http://localhost:9100/b/k", None, "http://localhost:9100", STORAGE_S3, id="env-prefix"),
        pytest.param("http://localhost:9100", None, "http://localhost:9100", STORAGE_S3, id="env-exact"),
        pytest.param("http://localhost:91000/b/k", None, "http://localhost:9100", STORAGE_URL, id="prefix-boundary"),
        pytest.param("http://m/b/k", None, " http://x , ,http://m/ ", STORAGE_S3, id="env-messy"),
        pytest.param("HTTP://LocalHost:9100/b/K", None, "http://localhost:9100", STORAGE_S3, id="env-case"),
        pytest.param("https://minio.internal/b/k", None, "minio.internal", STORAGE_S3, id="env-no-scheme"),
        pytest.param("https://localhost:9100/b/k", None, "http://localhost:9100", STORAGE_URL, id="env-scheme-differs"),
        pytest.param("http://m/Lake/k", None, "http://m/lake", STORAGE_URL, id="env-path-case-kept"),
        pytest.param(
            "http://localhost:9100/b/k", STORAGE_URL, "http://localhost:9100", STORAGE_URL, id="storage-beats-env"
        ),
        pytest.param("https://hf.co/a.parquet", STORAGE_S3, None, STORAGE_S3, id="storage-s3"),
        pytest.param("https://acct.blob.core.windows.net/c/k", STORAGE_AZURE, None, STORAGE_AZURE, id="storage-azure"),
        pytest.param("az://minio.internal/k", None, "minio.internal", STORAGE_S3, id="env-before-scheme"),
        pytest.param("minio.internal/k", None, "minio.internal", STORAGE_FILE, id="env-skips-local-path"),
        pytest.param("s3://bucket/k", None, None, STORAGE_S3, id="s3-scheme"),
        pytest.param("az://c/k", None, None, STORAGE_AZURE, id="az-scheme"),
        pytest.param("/data/k.parquet", None, None, STORAGE_FILE, id="local-path"),
        pytest.param("s3://bucket/k", STORAGE_S3, None, STORAGE_S3, id="storage-agrees-with-scheme"),
    ],
)
def test_resolve_storage(monkeypatch, url, storage, endpoints, expected):
    if endpoints is None:
        monkeypatch.delenv(S3_ENDPOINTS_ENV, raising=False)
    else:
        monkeypatch.setenv(S3_ENDPOINTS_ENV, endpoints)
    assert resolve_storage(url, storage) == expected


# req: object, blob, storage, misfit
@pytest.mark.parametrize(
    "url, storage",
    [
        pytest.param("s3://bucket/k", STORAGE_URL, id="url-on-s3-scheme"),
        pytest.param("az://c/k", STORAGE_S3, id="s3-on-az-scheme"),
        pytest.param("/data/k.parquet", STORAGE_S3, id="s3-on-local-path"),
        pytest.param("https://x.test/a.parquet", STORAGE_FILE, id="file-on-http"),
    ],
)
def test_storage_must_fit_the_url(url, storage):
    with pytest.raises(ValueError, match="does not fit"):
        resolve_storage(url, storage)


# req: object, blob, storage, azure https
@pytest.mark.parametrize(
    "url, storage, expected",
    [
        pytest.param(
            "https://acct.blob.core.windows.net/c/dir/k.parquet", STORAGE_AZURE, "az://c/dir/k.parquet", id="https"
        ),
        pytest.param("az://c/k", STORAGE_AZURE, "az://c/k", id="az-kept"),
        pytest.param("https://x.test/c/k", STORAGE_S3, "https://x.test/c/k", id="other-storage-kept"),
    ],
)
def test_azure_location(url, storage, expected):
    assert azure_location(url, storage) == expected


# req: object, blob, storage, unknown
def test_storage_must_be_known():
    with pytest.raises(ValueError, match="storage must be"):
        resolve_storage("https://x.test/a.parquet", "GCS")  # type: ignore[arg-type]


# req: object, blob, public url, connection
def test_connection_rejected_on_public_url():
    with pytest.raises(ValueError, match=S3_ENDPOINTS_ENV):
        validate_location("https://x.test/a.parquet", "lake", STORAGE_URL)


@pytest.mark.parametrize(
    "location, match",
    [
        # On ``url()`` a bare ``?`` is a query string, not a glob, so it could carry a keyless token.
        pytest.param("https://x.test/a.parquet?download", "query", id="valueless-query"),
        pytest.param("s3://bucket/a.parquet", "http", id="url-storage-on-s3-scheme"),
        pytest.param("/data/a.parquet", "http", id="url-storage-on-local-path"),
    ],
)
def test_public_url_location_rejected(location, match):
    with pytest.raises(ValueError, match=match):
        validate_location(location, None, STORAGE_URL)
