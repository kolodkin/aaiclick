"""Tests for the pipe-backed ChClient and its serve loop (chdb only)."""

import asyncio
import subprocess
import sys
import threading
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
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


# Eight threads ask for the session of one fresh directory at the same moment.
_SESSION_RACE = """
import sys, threading
from aaiclick.data.object_context.chdb_client import get_shared_session

barrier = threading.Barrier(8)
seen = []

def grab():
    barrier.wait()
    seen.append(id(get_shared_session(sys.argv[1])))

threads = [threading.Thread(target=grab) for _ in range(8)]
[t.start() for t in threads]
[t.join() for t in threads]
print(f"sessions={len(set(seen))}")
"""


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


async def test_concurrent_arrow_inserts_stay_in_their_own_table(ctx):
    """Four children insert at once, each its own rows into its own table."""
    direct = get_ch_client()
    objs = [await create_object_from_value({"a": [0]}) for _ in range(4)]
    with ExitStack() as stack:
        clients = [stack.enter_context(contextmanager(_serve)(lambda: direct)).client for _ in objs]

        async def fill(n: int) -> None:
            for i in range(30):
                rows = pa.array([n * 1_000_000 + i] * 1000, type=pa.int64())
                await clients[n].insert_arrow(objs[n].table, pa.table({"a": rows}))

        await asyncio.gather(*(fill(n) for n in range(len(objs))))

    for n, obj in enumerate(objs):
        foreign = await direct.command(f"SELECT count() FROM {obj.table} WHERE a != 0 AND intDiv(a, 1000000) != {n}")
        assert (await direct.command(f"SELECT count() FROM {obj.table}"), foreign) == (30_001, 0)


async def test_cancelled_call_leaves_the_pipe_in_step(piped):
    """A task that gives up on a query (a timeout around an aaiclick call)
    must not make the next call read that query's reply."""
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(piped.client.query("SELECT sleep(1), 111"), timeout=0.1)

    assert (await piped.client.query("SELECT 222")).result_rows == [(222,)]


def test_threads_share_one_session_for_a_fresh_directory(tmp_path):
    """Runs in its own process: this one's session already exists."""
    result = subprocess.run(
        [sys.executable, "-c", _SESSION_RACE, str(tmp_path / "chdb")], capture_output=True, text=True, timeout=120
    )
    assert "sessions=1" in result.stdout, result.stdout + result.stderr[-2000:]


def test_undecodable_request_gets_an_error_reply(piped):
    """A request the owner cannot unpickle (a class only the child can import)
    must fail that call, not leave the child waiting forever."""
    piped.child_end.send_bytes(b"not a pickle")
    assert piped.child_end.poll(5)
    ok, error = piped.child_end.recv()
    assert (ok, type(error).__name__) == (False, "UnpicklingError")
    assert piped.thread.is_alive()
