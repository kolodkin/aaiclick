"""Tests for the ClickHouse migration runner's pure file/SQL handling."""

from __future__ import annotations

from pathlib import Path

import pytest

from aaiclick.backend import internal_table
from aaiclick.data.object_context.ch_client import get_ch_client
from aaiclick.testing import list_ch_tables

from . import ch_migrate
from .ch_migrate import (
    MigrationFile,
    ch_applied_versions,
    ch_ensure_schema,
    ch_pending,
    ch_upgrade,
    list_migration_files,
    split_statements,
)


def _write(tmp_path: Path, name: str, content: str = "SELECT 1;") -> Path:
    path = tmp_path / name
    path.write_text(content)
    return path


def test_list_migration_files_sorted_by_version(tmp_path):
    _write(tmp_path, "0002_add_column.sql")
    _write(tmp_path, "0001_baseline.sql")

    files = list_migration_files(tmp_path)

    assert [f.version for f in files] == ["0001", "0002"]
    assert files[0] == MigrationFile(version="0001", path=tmp_path / "0001_baseline.sql")


def test_list_migration_files_empty_dir(tmp_path):
    assert list_migration_files(tmp_path) == []


def test_list_migration_files_rejects_duplicate_versions(tmp_path):
    _write(tmp_path, "0001_a.sql")
    _write(tmp_path, "0001_b.sql")

    with pytest.raises(ValueError, match="duplicate"):
        list_migration_files(tmp_path)


def test_list_migration_files_rejects_bad_names(tmp_path):
    _write(tmp_path, "baseline.sql")

    with pytest.raises(ValueError, match="baseline.sql"):
        list_migration_files(tmp_path)


@pytest.mark.parametrize(
    "sql, expected",
    [
        pytest.param(
            "CREATE TABLE a (x UInt64) ENGINE = MergeTree ORDER BY x;\nCREATE TABLE b (y String) ENGINE = Memory;\n",
            [
                "CREATE TABLE a (x UInt64) ENGINE = MergeTree ORDER BY x",
                "CREATE TABLE b (y String) ENGINE = Memory",
            ],
            id="trailing-semicolon",
        ),
        pytest.param(
            "-- create the table\nCREATE TABLE a (\n    x UInt64  -- the key\n) ENGINE = Memory;\n\n",
            ["CREATE TABLE a (\n    x UInt64\n) ENGINE = Memory"],
            id="strips-comments-and-blanks",
        ),
        pytest.param("SELECT 1", ["SELECT 1"], id="last-statement-without-semicolon"),
    ],
)
def test_split_statements(sql, expected):
    assert split_statements(sql) == expected


async def _fresh_tracking(ch) -> None:
    """Drop schema_migrations so tmp-dir runner tests start from a clean slate.

    The orch_ctx fixture applies the real baseline on entry, which records
    version 0001 — colliding with the tmp migration dirs used here.
    """
    await ch.command(f"DROP TABLE IF EXISTS {internal_table('schema_migrations')}")


async def test_ch_upgrade_applies_pending_in_order(orch_ctx, tmp_path):
    _write(tmp_path, "0001_a.sql", "CREATE TABLE IF NOT EXISTS mig_a (x UInt64) ENGINE = Memory;")
    _write(
        tmp_path,
        "0002_b.sql",
        "CREATE TABLE IF NOT EXISTS mig_b (y UInt64) ENGINE = Memory;\nINSERT INTO mig_b VALUES (1);",
    )
    ch = get_ch_client()
    await _fresh_tracking(ch)

    applied = await ch_upgrade(ch, migrations_dir=tmp_path)

    assert applied == ["0001", "0002"]
    assert await ch_pending(ch, migrations_dir=tmp_path) == []
    assert await ch_applied_versions(ch) == ["0001", "0002"]
    rows = (await ch.query("SELECT y FROM mig_b")).result_rows
    assert rows == [(1,)]


async def test_ch_upgrade_second_run_is_noop(orch_ctx, tmp_path):
    _write(tmp_path, "0001_a.sql", "CREATE TABLE IF NOT EXISTS mig_a (x UInt64) ENGINE = Memory;")
    ch = get_ch_client()
    await _fresh_tracking(ch)
    await ch_upgrade(ch, migrations_dir=tmp_path)

    assert await ch_upgrade(ch, migrations_dir=tmp_path) == []


async def test_ch_upgrade_applies_only_new_versions(orch_ctx, tmp_path):
    _write(tmp_path, "0001_a.sql", "CREATE TABLE IF NOT EXISTS mig_a (x UInt64) ENGINE = Memory;")
    ch = get_ch_client()
    await _fresh_tracking(ch)
    await ch_upgrade(ch, migrations_dir=tmp_path)
    _write(tmp_path, "0002_b.sql", "CREATE TABLE IF NOT EXISTS mig_b (y UInt64) ENGINE = Memory;")

    assert await ch_upgrade(ch, migrations_dir=tmp_path) == ["0002"]


async def test_ch_pending_rejects_gap(orch_ctx, tmp_path):
    """An unapplied version older than an applied one means history was rewritten."""
    _write(tmp_path, "0002_b.sql", "CREATE TABLE IF NOT EXISTS mig_b (y UInt64) ENGINE = Memory;")
    ch = get_ch_client()
    await _fresh_tracking(ch)
    await ch_upgrade(ch, migrations_dir=tmp_path)
    _write(tmp_path, "0001_a.sql", "CREATE TABLE IF NOT EXISTS mig_a (x UInt64) ENGINE = Memory;")

    with pytest.raises(RuntimeError, match="0001"):
        await ch_pending(ch, migrations_dir=tmp_path)


async def test_ch_pending_rejects_unknown_applied_version(orch_ctx, tmp_path):
    _write(tmp_path, "0001_a.sql", "CREATE TABLE IF NOT EXISTS mig_a (x UInt64) ENGINE = Memory;")
    ch = get_ch_client()
    await _fresh_tracking(ch)
    await ch_upgrade(ch, migrations_dir=tmp_path)
    (tmp_path / "0001_a.sql").unlink()

    with pytest.raises(RuntimeError, match="0001"):
        await ch_pending(ch, migrations_dir=tmp_path)


async def test_ch_upgrade_mid_script_failure_leaves_version_unrecorded(orch_ctx, tmp_path):
    _write(
        tmp_path,
        "0001_a.sql",
        "CREATE TABLE IF NOT EXISTS mig_a (x UInt64) ENGINE = Memory;\nSELECT broken syntax here;",
    )
    ch = get_ch_client()
    await _fresh_tracking(ch)

    with pytest.raises(Exception, match="DB::Exception"):
        await ch_upgrade(ch, migrations_dir=tmp_path)

    assert await ch_applied_versions(ch) == []
    # Fix the script; the idempotent first statement re-runs harmlessly.
    _write(tmp_path, "0001_a.sql", "CREATE TABLE IF NOT EXISTS mig_a (x UInt64) ENGINE = Memory;")
    assert await ch_upgrade(ch, migrations_dir=tmp_path) == ["0001"]


async def test_ch_upgrade_dry_run_executes_nothing(orch_ctx, tmp_path):
    _write(tmp_path, "0001_a.sql", "CREATE TABLE IF NOT EXISTS mig_dry (x UInt64) ENGINE = Memory;")
    ch = get_ch_client()
    await _fresh_tracking(ch)

    pending = await ch_upgrade(ch, migrations_dir=tmp_path, dry_run=True)

    assert pending == ["0001"]
    assert await ch_applied_versions(ch) == []
    exists = (await ch.query("EXISTS TABLE mig_dry")).result_rows
    assert exists[0][0] == 0


# req: deploy, modes, internal database, tables
async def test_upgrade_leaves_data_database_empty(orch_ctx):
    """The migrations keep their bookkeeping in the internal database, and leave no operation log."""
    ch = get_ch_client()
    await ch_upgrade(ch)
    assert await list_ch_tables(ch) == set()
    assert (await ch.query(f"EXISTS TABLE {internal_table('schema_migrations')}")).result_rows[0][0] == 1
    assert (await ch.query(f"EXISTS TABLE {internal_table('operation_log')}")).result_rows[0][0] == 0


async def test_ch_ensure_schema_local_auto_migrates(orch_ctx, monkeypatch):
    """Local mode: the check applies pending migrations (zero-ops)."""
    ch = get_ch_client()
    await ch.command(f"DROP TABLE IF EXISTS {internal_table('schema_migrations')}")
    monkeypatch.setattr(ch_migrate, "is_local", lambda: True)

    await ch_ensure_schema(ch)

    assert await ch_pending(ch) == []


async def test_ch_ensure_schema_distributed_raises_when_behind(orch_ctx, monkeypatch):
    """Distributed mode: init never applies; it names the pending versions."""
    ch = get_ch_client()
    await ch.command(f"DROP TABLE IF EXISTS {internal_table('schema_migrations')}")
    monkeypatch.setattr(ch_migrate, "is_local", lambda: False)

    with pytest.raises(RuntimeError, match=r"aaiclick migrate upgrade"):
        await ch_ensure_schema(ch)


async def test_ch_ensure_schema_distributed_ok_when_current(orch_ctx, monkeypatch):
    ch = get_ch_client()
    await ch_upgrade(ch)
    monkeypatch.setattr(ch_migrate, "is_local", lambda: False)

    await ch_ensure_schema(ch)  # must not raise
