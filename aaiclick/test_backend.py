import pytest

from aaiclick.backend import (
    CH_NOT_SET_UP,
    LOCAL_EXECUTION_WORKERS_ENV,
    get_ch_url,
    get_chdb_data_path,
    get_local_execution_workers,
    get_sql_url,
    has_clickhouse,
    internal_db,
    internal_table,
    is_chdb,
    is_local,
    parse_ch_url,
    redact_url,
)


def test_parse_ch_url_percent_decodes_userinfo(monkeypatch):
    """A password holding ``@`` or ``:`` can only be written percent-encoded,
    exactly as in the SQL URL — so it must reach ClickHouse decoded."""
    monkeypatch.setenv("AAICLICK_CH_URL", "clickhouse://ana%40corp:p%40ss%3Aw0rd@ch.local:9000/metrics")
    assert parse_ch_url() == {
        "host": "ch.local",
        "port": 9000,
        "username": "ana@corp",
        "password": "p@ss:w0rd",
        "database": "metrics",
    }


def test_parse_ch_url_defaults(monkeypatch):
    monkeypatch.setenv("AAICLICK_CH_URL", "clickhouse://ch.local")
    assert parse_ch_url() == {
        "host": "ch.local",
        "port": 8123,
        "username": "default",
        "password": "",
        "database": "default",
    }


@pytest.mark.parametrize(
    "url, expected",
    [
        pytest.param("postgresql+asyncpg://u:pw@h:5432/db", "postgresql+asyncpg://u:***@h:5432/db", id="password"),
        pytest.param("clickhouse://u:p%40ss@h/db", "clickhouse://u:***@h/db", id="encoded_password"),
        pytest.param("clickhouse://u@h/db", "clickhouse://u@h/db", id="user_only"),
        pytest.param("sqlite+aiosqlite:////tmp/local.db", "sqlite+aiosqlite:////tmp/local.db", id="no_userinfo"),
    ],
)
def test_redact_url(url, expected):
    assert redact_url(url) == expected


# req: deploy, modes, local, files
def test_local_urls_derive_from_local_root(monkeypatch, tmp_path):
    monkeypatch.setenv("AAICLICK_LOCAL_ROOT", str(tmp_path))
    monkeypatch.delenv("AAICLICK_SQL_URL", raising=False)
    monkeypatch.setenv("AAICLICK_CH_URL", "chdb://")
    assert get_sql_url() == f"sqlite+aiosqlite:///{tmp_path}/local.db"
    assert get_ch_url() == f"chdb://{tmp_path}/chdb_data"
    assert get_chdb_data_path() == f"{tmp_path}/chdb_data"


SQLITE = "sqlite+aiosqlite:////tmp/x/local.db"
POSTGRES = "postgresql+asyncpg://u:p@h:5432/db"


# req: deploy, modes, no clickhouse, local
@pytest.mark.parametrize(
    ("ch_url", "sql_url", "has_ch", "chdb", "local"),
    [
        pytest.param(None, SQLITE, False, False, True, id="unset_sqlite"),
        pytest.param("", SQLITE, False, False, True, id="empty_sqlite"),
        pytest.param(None, POSTGRES, False, False, False, id="unset_postgres"),
        pytest.param("chdb://", SQLITE, True, True, True, id="chdb_sqlite"),
        pytest.param("chdb:///tmp/x", POSTGRES, True, True, False, id="chdb_postgres"),
        pytest.param("clickhouse://h/db", SQLITE, True, False, False, id="server_sqlite"),
        pytest.param("clickhouse://h/db", POSTGRES, True, False, False, id="server_postgres"),
    ],
)
def test_mode_follows_the_two_urls(monkeypatch, ch_url, sql_url, has_ch, chdb, local):
    monkeypatch.setenv("AAICLICK_SQL_URL", sql_url)
    if ch_url is None:
        monkeypatch.delenv("AAICLICK_CH_URL", raising=False)
    else:
        monkeypatch.setenv("AAICLICK_CH_URL", ch_url)
    assert (has_clickhouse(), is_chdb(), is_local()) == (has_ch, chdb, local)


@pytest.mark.parametrize("helper", [get_chdb_data_path, parse_ch_url, internal_db])
def test_url_helpers_raise_without_clickhouse(monkeypatch, helper):
    monkeypatch.delenv("AAICLICK_CH_URL", raising=False)
    with pytest.raises(RuntimeError, match="ClickHouse is not set up"):
        helper()
    assert "AAICLICK_CH_URL" in CH_NOT_SET_UP


# req: deploy, modes, internal database
@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("chdb:///tmp/x/chdb_data", "default_internal"),
        ("clickhouse://u:p@h:8123/warehouse", "warehouse_internal"),
        ("clickhouse://h:8123", "default_internal"),
    ],
)
def test_internal_db(monkeypatch, url, expected):
    monkeypatch.setenv("AAICLICK_CH_URL", url)
    assert internal_db() == expected
    assert internal_table("schema_migrations") == f"`{expected}`.`schema_migrations`"


def test_internal_table_escapes_backticks(monkeypatch):
    monkeypatch.setenv("AAICLICK_CH_URL", "clickhouse://h:8123/we`ird")
    assert internal_table("schema_migrations") == "`we``ird_internal`.`schema_migrations`"


# req: deploy, modes, internal database, name
def test_internal_db_rejects_internal_suffix(monkeypatch):
    """A data database named ``X_internal`` would be deployment ``X``'s internal one."""
    monkeypatch.setenv("AAICLICK_CH_URL", "clickhouse://h:8123/warehouse_internal")
    with pytest.raises(ValueError, match="_internal"):
        internal_db()


def test_local_execution_workers_defaults_to_one(monkeypatch):
    monkeypatch.delenv(LOCAL_EXECUTION_WORKERS_ENV, raising=False)
    assert get_local_execution_workers() == 1


@pytest.mark.parametrize("raw", ["0", "-1", "abc", "1.5", ""])
def test_local_execution_workers_rejects(monkeypatch, raw):
    monkeypatch.setenv(LOCAL_EXECUTION_WORKERS_ENV, raw)
    with pytest.raises(ValueError, match=LOCAL_EXECUTION_WORKERS_ENV):
        get_local_execution_workers()
