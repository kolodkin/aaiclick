"""Tests for handing a task child the owner's ClickHouse client."""

import asyncio

import pytest

from aaiclick import create_object_from_value
from aaiclick.backend import is_chdb

from . import ch_pipe
from .ch_client import ch_refused, create_ch_client
from .ch_pipe import PipeChClient, adopt_ch_handoff, ch_handoff

chdb_only = pytest.mark.skipif(not is_chdb(), reason="only an in-process chdb session is handed over a pipe")


def test_handoff_is_empty_without_chdb(monkeypatch):
    """A child of a server-backed or ClickHouse-less parent builds its own client."""
    monkeypatch.setattr(ch_pipe, "is_chdb", lambda: False)
    handoff = ch_handoff()
    assert handoff.value is None
    handoff.release()


def test_handoff_is_empty_when_refused():
    """A parent that must not query ClickHouse hands nothing over."""
    with ch_refused("no"):
        assert ch_handoff().value is None


@chdb_only
async def test_adopted_handoff_serves_create_ch_client(ctx):
    obj = await create_object_from_value({"a": [1, 2, 3]})
    handoff = ch_handoff()

    async def child_view() -> object:
        adopt_ch_handoff(handoff.value)
        client = await create_ch_client()
        assert isinstance(client, PipeChClient)
        assert await create_ch_client() is client
        return await client.command(f"SELECT count() FROM {obj.table}")

    assert await asyncio.create_task(child_view()) == 3
    assert not isinstance(await create_ch_client(), PipeChClient)
    assert handoff.value is not None
    handoff.value.close()
    await asyncio.wait_for(asyncio.to_thread(handoff.release), timeout=5)
