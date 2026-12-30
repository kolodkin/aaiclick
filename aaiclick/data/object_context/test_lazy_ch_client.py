"""``LazyChClient``: lazy connect, no reconnect after close, refusal."""

from __future__ import annotations

import sys

import pytest

from aaiclick.data.object_context.ch_client import LazyChClient, ch_refused, create_ch_client, get_ch_client


async def test_close_before_first_use_blocks_reconnect():
    client = LazyChClient()
    await client.close()
    with pytest.raises(RuntimeError, match="closed"):
        await client.query("SELECT 1")


async def test_ch_refused_raises_on_any_call():
    with ch_refused("no clickhouse here"):
        with pytest.raises(RuntimeError, match="no clickhouse here"):
            await get_ch_client().query("SELECT 1")


# req: deploy, modes, no clickhouse, object
async def test_first_call_without_clickhouse_names_the_variable(monkeypatch):
    """Creating the client is free; the first ClickHouse call says what to set."""
    monkeypatch.delenv("AAICLICK_CH_URL")
    client = LazyChClient()
    with pytest.raises(RuntimeError, match="ClickHouse is not set up: set AAICLICK_CH_URL"):
        await client.query("SELECT 1")


async def test_server_url_without_the_driver_names_the_extra(monkeypatch):
    monkeypatch.setenv("AAICLICK_CH_URL", "clickhouse://h:8123/db")
    monkeypatch.delitem(sys.modules, "aaiclick.data.object_context.clickhouse_client", raising=False)
    monkeypatch.setitem(sys.modules, "clickhouse_connect", None)
    with pytest.raises(ImportError, match=r"aaiclick\[clickhouse\]"):
        await create_ch_client()
