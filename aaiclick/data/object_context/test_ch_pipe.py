"""Tests for the pipe-backed ChClient and its serve loop (chdb only)."""

import asyncio
import threading
from collections.abc import Iterator
from multiprocessing import Pipe
from multiprocessing.connection import Connection
from typing import NamedTuple

import pyarrow as pa
import pytest

from aaiclick import create_object_from_value
from aaiclick.backend import is_chdb
from aaiclick.data.object_context import get_ch_client

from .ch_client import ChClient
from .ch_pipe import PipeChClient, serve_ch_pipe

pytestmark = pytest.mark.skipif(not is_chdb(), reason="the pipe client fronts an in-process chdb session")


class _Piped(NamedTuple):
    client: PipeChClient
    thread: threading.Thread
    child_end: Connection
    factory_calls: list[int]


class _Unpicklable(Exception):
    def __init__(self) -> None:
        super().__init__("boom")
        self.lock = threading.Lock()


class _RaisingClient:
    async def query(self, **_kwargs: object) -> None:
        raise _Unpicklable


def _serve(factory) -> Iterator[_Piped]:
    owner_end, child_end = Pipe()
    calls: list[int] = []

    def counted() -> ChClient:
        calls.append(1)
        return factory()

    thread = threading.Thread(target=serve_ch_pipe, args=(owner_end, counted), daemon=True)
    thread.start()
    try:
        yield _Piped(PipeChClient(child_end), thread, child_end, calls)
    finally:
        child_end.close()
        thread.join(timeout=5)
        owner_end.close()


@pytest.fixture
def piped(ctx) -> Iterator[_Piped]:
    direct = get_ch_client()
    yield from _serve(lambda: direct)


@pytest.fixture
def piped_raising() -> Iterator[_Piped]:
    yield from _serve(_RaisingClient)


async def test_round_trip_matches_direct_client(piped):
    direct = get_ch_client()
    obj = await create_object_from_value({"a": [1, 2], "s": ["x", "y"]})
    select = f"SELECT a, s FROM {obj.table} ORDER BY a"

    await piped.client.insert(obj.table, [[3, "z"]], column_names=["a", "s"])
    await piped.client.insert_arrow(obj.table, pa.table({"a": pa.array([4], type=pa.int64()), "s": pa.array(["w"])}))

    assert await piped.client.command(f"SELECT count() FROM {obj.table}") == 4
    assert (await piped.client.query(select)).result_rows == (await direct.query(select)).result_rows
    assert (await piped.client.query(select)).column_names == ["a", "s"]
    assert await piped.client.raw_query(select, fmt="CSV") == await direct.raw_query(select, fmt="CSV")
    summary = await piped.client.command(f"SELECT a FROM {obj.table} FORMAT Null")
    assert set(summary.summary) == {"read_rows", "read_bytes", "elapsed_ns"}


async def test_error_crosses_and_pipe_survives(piped):
    with pytest.raises(Exception, match="no_such_table_xyz"):
        await piped.client.query("SELECT * FROM no_such_table_xyz")
    assert (await piped.client.query("SELECT 1")).result_rows == [(1,)]


async def test_unpicklable_error_becomes_runtime_error(piped_raising):
    with pytest.raises(RuntimeError, match="boom"):
        await piped_raising.client.query("SELECT 1")


async def test_large_arrow_round_trip(piped):
    """A payload far larger than the pipe buffer crosses in both directions."""
    obj = await create_object_from_value({"a": [0]})
    rows = 200_000
    await piped.client.insert_arrow(obj.table, pa.table({"a": pa.array(range(1, rows + 1), type=pa.int64())}))
    result = await piped.client.query(f"SELECT a FROM {obj.table}")
    assert len(result.result_rows) == rows + 1


async def test_concurrent_calls_pair_replies(piped):
    results = await asyncio.gather(*(piped.client.query(f"SELECT {i}") for i in range(20)))
    assert [r.result_rows[0][0] for r in results] == list(range(20))


async def test_factory_is_lazy(piped):
    """The owner's client is resolved on the first request, not when serving starts."""
    assert piped.factory_calls == []
    await piped.client.query("SELECT 1")
    await piped.client.query("SELECT 1")
    assert piped.factory_calls == [1]


def test_serve_ends_when_peer_closes(piped):
    piped.child_end.close()
    piped.thread.join(timeout=5)
    assert not piped.thread.is_alive()
