"""
aaiclick.backend - Backend detection from connection URLs.

See docs/architecture/topology.md — "Deployment Modes".

Two independent connection strings control what aaiclick connects to:

- AAICLICK_SQL_URL: SQLAlchemy async URL for orchestration state
    Default: sqlite+aiosqlite:///<root>/local.db
    Example: postgresql+asyncpg://user:pass@host:5432/aaiclick

- AAICLICK_CH_URL: ClickHouse connection URL for data operations
    Default: unset — no ClickHouse, orchestration runs on SQL alone
    Embedded: chdb:// (data under <root>/chdb_data) or chdb:///some/path
    Server: clickhouse://user:pass@host:8123/default

All local-mode paths derive from a single root directory:

- AAICLICK_LOCAL_ROOT: Base directory for local state (default: ~/.aaiclick)

Helper functions detect the backend type from the URL scheme.
"""

import os
from pathlib import Path
from urllib.parse import unquote, urlsplit, urlunsplit

from aaiclick.data.sql_utils import quote_identifier

CH_NOT_SET_UP = "ClickHouse is not set up: set AAICLICK_CH_URL to chdb:// or a ClickHouse server to use Objects."
CH_DRIVER_MISSING = 'The ClickHouse server driver is not installed. Install with: pip install "aaiclick[clickhouse]"'


class ClickHouseNotSetUp(RuntimeError):
    """An Object was touched while ``AAICLICK_CH_URL`` is unset."""

    def __init__(self) -> None:
        super().__init__(CH_NOT_SET_UP)


LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1", "[::1]"})
"""Loopback names, as a bind address (``::1``) or a ``Host`` header (``[::1]``)."""


def get_root() -> Path:
    """Return the base directory for all local-mode state.

    Reads AAICLICK_LOCAL_ROOT env var, defaulting to ``~/.aaiclick``.
    All local paths (SQLite DB, chdb data, logs) derive from this.
    """
    return Path(os.getenv("AAICLICK_LOCAL_ROOT", Path.home() / ".aaiclick"))


def get_sql_url() -> str:
    """Return the async SQL URL for orchestration state."""
    url = os.getenv("AAICLICK_SQL_URL")
    if url:
        return url
    db_path = str(get_root() / "local.db")
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    return f"sqlite+aiosqlite:///{db_path}"


def get_ch_url() -> str | None:
    """Return the ClickHouse connection URL, or ``None`` when ClickHouse is off.

    A bare ``chdb://`` names the embedded database under the local root.
    """
    url = os.getenv("AAICLICK_CH_URL")
    if not url:
        return None
    if url == "chdb://":
        return f"chdb://{get_root() / 'chdb_data'}"
    return url


def _require_ch_url() -> str:
    url = get_ch_url()
    if url is None:
        raise ClickHouseNotSetUp()
    return url


def has_clickhouse() -> bool:
    """True when ``AAICLICK_CH_URL`` names a ClickHouse backend, embedded or server."""
    return get_ch_url() is not None


def get_chdb_data_path() -> str:
    """Return the chdb data directory: the path of the ``chdb://path`` URL."""
    return _require_ch_url().removeprefix("chdb://")


def is_sqlite() -> bool:
    """True when orchestration uses SQLite."""
    return get_sql_url().startswith("sqlite")


def is_chdb() -> bool:
    """True when data operations use embedded chdb."""
    return (get_ch_url() or "").startswith("chdb://")


def is_postgres() -> bool:
    """True when orchestration uses PostgreSQL."""
    return get_sql_url().startswith("postgresql")


def is_local() -> bool:
    """True when running in local mode: SQLite, with chdb or no ClickHouse.

    `local start` runs the server and both workers in one process, which
    chdb's file lock requires.
    """
    return is_sqlite() and (is_chdb() or not has_clickhouse())


LOCAL_EXECUTION_WORKERS_ENV = "AAICLICK_LOCAL_EXECUTION_WORKERS"


def get_local_execution_workers() -> int:
    """How many tasks ``local start`` runs at once (default 1).

    With 1 a task runs in the server process; with more, each in a child of it.
    """
    raw = os.environ.get(LOCAL_EXECUTION_WORKERS_ENV, "1")
    try:
        workers = int(raw)
    except ValueError:
        workers = 0
    if workers < 1:
        raise ValueError(f"{LOCAL_EXECUTION_WORKERS_ENV} must be a whole number of 1 or more, got {raw!r}")
    return workers


def is_distributed() -> bool:
    """True when orchestration uses PostgreSQL (multi-process backend).

    Used to gate features that require cross-process coordination — e.g.
    advisory locks for serializing concurrent inserts into shared CH tables.
    Local mode (SQLite) is single-process and needs no such gating.
    """
    return is_postgres()


def parse_ch_url() -> dict:
    """Parse AAICLICK_CH_URL into clickhouse-connect connection parameters.

    Returns dict with keys: host, port, username, password, database.
    Only meaningful for non-chdb URLs (clickhouse://user:pass@host:port/db).
    """
    parsed = urlsplit(_require_ch_url())
    # Userinfo is percent-encoded like the SQL URL's, so a password holding
    # ``@`` / ``:`` / ``/`` can be written at all.
    return {
        "host": parsed.hostname or "localhost",
        "port": parsed.port or 8123,
        "username": unquote(parsed.username or "") or "default",
        "password": unquote(parsed.password or ""),
        "database": parsed.path.lstrip("/") or "default",
    }


def internal_db_for(data_db: str) -> str:
    """Internal database paired with ``data_db``: ``<data_db>_internal``.

    A ``data_db`` already ending in ``_internal`` is refused: it would be
    another deployment's internal database.
    """
    if data_db.endswith("_internal"):
        raise ValueError(f"AAICLICK_CH_URL database {data_db!r} must not end in '_internal'")
    return f"{data_db}_internal"


def internal_db() -> str:
    """Database holding aaiclick's internal CH tables, beside the data database.

    ``<data_db>_internal`` keeps ``operation_log`` /
    ``schema_migrations`` out of the user-object database. chdb's data
    database is always ``default``.
    """
    return internal_db_for("default" if is_chdb() else parse_ch_url()["database"])


def internal_table(name: str) -> str:
    """``name`` qualified with :func:`internal_db`, backtick-quoted for SQL."""
    return f"{quote_identifier(internal_db())}.{quote_identifier(name)}"


def redact_url(url: str) -> str:
    """``url`` with its password, if any, replaced by ``***`` — safe to print or return."""
    parsed = urlsplit(url)
    if parsed.password is None:
        return url
    userinfo, host = parsed.netloc.rsplit("@", 1)
    username = userinfo.split(":", 1)[0]
    return urlunsplit(parsed._replace(netloc=f"{username}:***@{host}"))
