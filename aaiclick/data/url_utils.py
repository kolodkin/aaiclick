"""
aaiclick.data.url_utils - Checks on the URLs aaiclick hands to ClickHouse.

See docs/architecture/security.md — "Credentials".
"""

import os
from pathlib import Path
from typing import Literal, NamedTuple, get_args
from urllib.parse import urlparse

from aaiclick.backend import is_chdb
from aaiclick.names import name_error

AZ_SCHEME = "az"
_HTTP_SCHEMES = ("http", "https")

STORAGE_URL = "URL"
STORAGE_S3 = "S3"
STORAGE_AZURE = "AZURE"
STORAGE_FILE = "FILE"
StorageType = Literal["URL", "S3", "AZURE", "FILE"]

S3_ENDPOINTS_ENV = "AAICLICK_S3_ENDPOINTS"


class SchemeRule(NamedTuple):
    """What a blob URL scheme requires: what its netloc names, and whether a
    path must follow it (Azure has no default blob)."""

    netloc: str
    needs_path: bool


_SCHEME_RULES = {
    "http": SchemeRule("host", needs_path=False),
    "https": SchemeRule("host", needs_path=False),
    "s3": SchemeRule("bucket", needs_path=False),
    AZ_SCHEME: SchemeRule("container", needs_path=True),
}


class AzUrl(NamedTuple):
    """An ``az://container/blob_path`` URL, split as ClickHouse's Azure engine takes it."""

    container: str
    blob_path: str


def is_url(path: str) -> bool:
    """True when *path* names a URL rather than a local file."""
    return "://" in path


def validate_blob_url(url: str) -> None:
    """Reject a URL the ClickHouse ``s3`` / ``azureBlobStorage`` sources cannot address."""
    parsed = urlparse(url)
    rule = _SCHEME_RULES.get(parsed.scheme)
    if rule is None:
        raise ValueError(f"Blob URL must use http, https, s3 or az scheme, got '{parsed.scheme}'")
    if not parsed.netloc:
        raise ValueError(f"Blob URL must have a valid {rule.netloc}")
    # Split the raw string: urlparse cuts the path at a ``?`` glob or ``#``.
    if rule.needs_path and not url.split("://", 1)[1].partition("/")[2]:
        raise ValueError(f"{parsed.scheme}:// URL must name a blob path after the {rule.netloc}")
    # The URL is rendered into SQL and stored in the registry, so it must not
    # be able to carry a secret: no userinfo, no query parameters.
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("Blob URL must not carry credentials; ClickHouse resolves them itself")
    # A bare ``?`` is a ClickHouse glob; ``key=value`` is a (possibly signed) query.
    if "=" in parsed.query:
        raise ValueError("Blob URL must not carry query parameters")


def is_az_url(url: str) -> bool:
    """True when *url* addresses Azure Blob Storage."""
    return urlparse(url).scheme == AZ_SCHEME


def parse_az_url(url: str) -> AzUrl:
    """Split ``az://container/path`` into container and blob path.

    Split on the raw string: ``urlparse`` would cut the path at a ``?`` glob
    or a ``#``, both legal in blob names.
    """
    container, _, blob_path = url.split("://", 1)[1].partition("/")
    return AzUrl(container, blob_path)


def validate_connection(url: str, connection: str | None) -> None:
    """Reject a ``connection`` that is not a named-collection name, or is given
    for a local path. The name is inlined into SQL."""
    if connection is None:
        return
    if not is_url(url):
        raise ValueError("connection applies only to bucket URLs")
    # ASCII only: ClickHouse rejects other bare identifiers, and its syntax
    # error would echo the secret-bearing CREATE NAMED COLLECTION.
    if err := name_error("connection", connection):
        raise ValueError(err)


def require_local_backend() -> None:
    """Reject a local path on a remote ClickHouse, which cannot reach our disk."""
    if not is_chdb():
        raise ValueError("Local file paths need the chdb backend; use an http, https, s3 or az URL")


def _split_origin(url: str) -> tuple[str, str]:
    """``(scheme, rest)`` with the scheme and host lower-cased, as both are
    case-insensitive; the path keeps its case. No scheme gives ``""``."""
    scheme, _, rest = url.rpartition("://")
    host, slash, path = rest.partition("/")
    return scheme.lower(), host.lower() + slash + path


def _is_s3_endpoint(url: str) -> bool:
    """True when *url* equals, or continues after a ``/``, a prefix listed in
    ``AAICLICK_S3_ENDPOINTS`` (comma-separated). An entry without a scheme
    matches its host on both ``http`` and ``https``."""
    scheme, rest = _split_origin(url)
    for entry in os.getenv(S3_ENDPOINTS_ENV, "").split(","):
        entry_scheme, prefix = _split_origin(entry.strip().rstrip("/"))
        if prefix and entry_scheme in ("", scheme) and (rest == prefix or rest.startswith(prefix + "/")):
            return True
    return False


def resolve_storage(url: str, storage: StorageType | None = None) -> StorageType:
    """What a location is read as: *storage* when given, else inferred from
    the URL in the order the user guide lists (blob_storage.md, "Public
    URLs"). A *storage* the scheme rules out raises; ``http(s)://`` takes
    ``"URL"``, ``"S3"`` or ``"AZURE"``."""
    if storage is not None and storage not in get_args(StorageType):
        raise ValueError(f"storage must be one of {list(get_args(StorageType))}, got {storage!r}")
    scheme = urlparse(url).scheme if is_url(url) else ""
    by_scheme: StorageType
    if scheme == "s3":
        by_scheme = STORAGE_S3
    elif scheme == AZ_SCHEME:
        by_scheme = STORAGE_AZURE
    elif scheme in _HTTP_SCHEMES:
        by_scheme = STORAGE_URL
    else:
        by_scheme = STORAGE_FILE
    inferred = STORAGE_S3 if is_url(url) and _is_s3_endpoint(url) else by_scheme
    if storage is None:
        return inferred
    if storage in (inferred, by_scheme) or (scheme in _HTTP_SCHEMES and storage != STORAGE_FILE):
        return storage
    raise ValueError(f"storage={storage!r} does not fit {url!r}, which is {inferred!r}")


def azure_location(url: str, storage: StorageType) -> str:
    """*url* as ``az://container/path`` when an ``http(s)://`` URL is read as
    Azure: the host names the account, which the connection supplies."""
    if storage != STORAGE_AZURE or is_az_url(url):
        return url
    return f"{AZ_SCHEME}://{url.split('://', 1)[1].partition('/')[2]}"


def validate_location(location: str, connection: str | None = None, storage: StorageType | None = None) -> None:
    """Reject a location a located Object cannot point at: a bad blob URL, a
    local path that is relative or used without the embedded chdb backend, or
    a ``connection`` the location cannot take."""
    validate_connection(location, connection)
    if connection is not None and storage == STORAGE_URL:
        raise ValueError(
            f"connection needs an S3 URL, but {location!r} is a public URL: "
            f'pass storage="S3" or list its endpoint in {S3_ENDPOINTS_ENV}'
        )
    if is_url(location):
        validate_blob_url(location)
    if storage == STORAGE_URL:
        if not is_url(location) or urlparse(location).scheme not in _HTTP_SCHEMES:
            raise ValueError(f"Only an http(s):// URL can be a public URL, got {location!r}")
        # ``url()`` has no ``?`` glob: any query string is sent as-is and
        # stored, so even a valueless one could carry a token.
        if "?" in location:
            raise ValueError("A public URL must not carry query parameters")
    if is_url(location):
        return
    require_local_backend()
    if not Path(location).is_absolute():
        raise ValueError(f"Local file location must be an absolute path, got {location!r}")
