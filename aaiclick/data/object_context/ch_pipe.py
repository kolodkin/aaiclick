"""ChClient over a pipe: a task child queries the chdb session of its parent.

See docs/architecture/topology.md — "Deployment Modes".

chdb locks its data directory per process, so only the process that owns the
session runs queries. ``PipeChClient`` sends each call down a
``multiprocessing`` connection; ``serve_ch_pipe`` answers them in the owner.
This module imports no chdb, so the child never loads the engine.
"""

from __future__ import annotations

import asyncio
import pickle
from collections.abc import Callable, Sequence
from multiprocessing.connection import Connection
from typing import cast

import pyarrow as pa

from .ch_client import ChClient, QueryResult


class PipeChClient:
    """ChClient whose calls run in the process at the other end of ``conn``."""

    def __init__(self, conn: Connection) -> None:
        self._conn = conn
        # shortcut: one request at a time per pipe, so a child's concurrent queries queue;
        # give each caller its own pipe if a task needs parallel queries.
        self._lock = asyncio.Lock()

    async def _call(self, method: str, **kwargs: object) -> object:
        async with self._lock:
            await asyncio.to_thread(self._conn.send, (method, kwargs))
            ok, value = await asyncio.to_thread(self._conn.recv)
        if not ok:
            raise value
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
                method, kwargs = conn.recv()
            except (EOFError, OSError):
                return
            try:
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
