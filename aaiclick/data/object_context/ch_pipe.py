"""ChClient over a pipe: a task child queries the chdb session of its parent.

See docs/architecture/topology.md — "Deployment Modes".

chdb locks its data directory per process, so only the process that owns the
session runs queries. ``PipeChClient`` sends each call down a
``multiprocessing`` connection; ``serve_ch_pipe`` answers them in the owner.
``ch_handoff`` / ``adopt_ch_handoff`` carry the pipe across a spawn as an opaque
value, so the task runner never names ClickHouse. This module imports no chdb
at load, so the child never loads the engine.
"""

from __future__ import annotations

import asyncio
import pickle
import threading
from collections.abc import Callable, Sequence
from multiprocessing import Pipe
from multiprocessing.connection import Connection
from typing import NamedTuple, cast

import pyarrow as pa

from aaiclick.backend import is_chdb

from .ch_client import ChClient, QueryResult, ch_is_refused, set_ch_pipe_client

# Seconds ``release`` waits, by default, for a serve thread whose child has gone.
SERVE_JOIN_TIMEOUT = 5.0


class PipeChClient:
    """ChClient whose calls run in the process at the other end of ``conn``."""

    def __init__(self, conn: Connection) -> None:
        self._conn = conn
        # shortcut: one request at a time per pipe, so a child's concurrent queries queue;
        # give each caller its own pipe if a task needs parallel queries.
        self._lock = threading.Lock()

    def _round_trip(self, request: tuple[str, dict[str, object]]) -> tuple[bool, object]:
        # One thread sends and receives: a caller cancelled while waiting leaves
        # this running to the reply, so the next call never reads a stale one.
        with self._lock:
            self._conn.send(request)
            return self._conn.recv()

    async def _call(self, method: str, **kwargs: object) -> object:
        ok, value = await asyncio.to_thread(self._round_trip, (method, kwargs))
        if not ok:
            raise cast(BaseException, value)
        return value

    async def command(self, query: str, settings: dict | None = None, parameters: dict | None = None) -> object:
        return await self._call("command", query=query, settings=settings, parameters=parameters)

    async def query(self, query: str, settings: dict | None = None, parameters: dict | None = None) -> QueryResult:
        return cast(QueryResult, await self._call("query", query=query, settings=settings, parameters=parameters))

    async def insert(
        self,
        table: str,
        data: Sequence[Sequence],
        column_names: Sequence[str] | None = None,
        column_oriented: bool = False,
        column_type_names: Sequence[str] | None = None,
    ) -> None:
        await self._call(
            "insert",
            table=table,
            data=data,
            column_names=column_names,
            column_oriented=column_oriented,
            column_type_names=column_type_names,
        )

    async def raw_query(
        self,
        query: str,
        parameters: dict | None = None,
        settings: dict | None = None,
        fmt: str | None = None,
    ) -> bytes:
        return cast(
            bytes, await self._call("raw_query", query=query, parameters=parameters, settings=settings, fmt=fmt)
        )

    async def insert_arrow(self, table: str, arrow_table: pa.Table) -> None:
        await self._call("insert_arrow", table=table, arrow_table=arrow_table)

    async def close(self) -> None:
        """No-op: the pipe belongs to the process, not to one context."""


def _reply(ok: bool, value: object) -> bytes:
    """Pickle a reply; a value that cannot cross becomes a ``RuntimeError`` naming it."""
    try:
        return pickle.dumps((ok, value))
    except Exception:
        return pickle.dumps((False, RuntimeError(str(value))))


def serve_ch_pipe(conn: Connection, client_factory: Callable[[], ChClient]) -> None:
    """Answer a ``PipeChClient``'s calls until its end of ``conn`` closes.

    Blocks the calling thread. ``client_factory`` runs on the first request,
    so a peer that never queries never opens ClickHouse here.
    """

    async def serve() -> None:
        client: ChClient | None = None
        while True:
            try:
                request = conn.recv_bytes()
            except (EOFError, OSError):
                return
            try:
                # Unpickled here, not by recv: a request this process cannot
                # decode still gets its reply, so the pipe stays in step.
                method, kwargs = pickle.loads(request)
                if client is None:
                    client = client_factory()
                payload = _reply(True, await getattr(client, method)(**kwargs))
            except Exception as e:
                payload = _reply(False, e)
            try:
                conn.send_bytes(payload)
            except OSError:
                return

    asyncio.run(serve())


class ChHandoff(NamedTuple):
    """What a parent gives a task child so it can reach ClickHouse.

    ``value`` goes to the child as a spawn argument and into
    ``adopt_ch_handoff``. The parent calls ``release(timeout)`` once the child
    has exited: False means the child's last query is still running here, and
    the call may be repeated.
    """

    value: Connection | None
    release: Callable[[float], bool]


def _create_owner_client() -> ChClient:
    # Load chdb only in the process that owns the session.
    from .chdb_client import create_chdb_client  # noqa: PLC0415

    return create_chdb_client()


def ch_handoff() -> ChHandoff:
    """Prepare a child's access to this process's ClickHouse.

    With chdb the child cannot open the data directory, so it gets one end of
    a pipe that a thread here serves from the shared session. On any other
    backend, or where this process itself must not query (``ch_refused``), the
    hand-off is empty and the child builds its own client.
    """
    if not is_chdb() or ch_is_refused():
        return ChHandoff(None, lambda timeout: True)
    owner_end, child_end = Pipe()
    thread = threading.Thread(target=serve_ch_pipe, args=(owner_end, _create_owner_client), daemon=True)
    thread.start()

    def release(timeout: float) -> bool:
        # The serve thread leaves recv on EOF, which needs every copy of the child end closed.
        child_end.close()
        thread.join(timeout)
        if thread.is_alive():
            return False
        owner_end.close()
        return True

    return ChHandoff(child_end, release)


def adopt_ch_handoff(value: Connection | None) -> None:
    """Child side: route this process's ClickHouse calls through ``value``."""
    if value is not None:
        set_ch_pipe_client(PipeChClient(value))
