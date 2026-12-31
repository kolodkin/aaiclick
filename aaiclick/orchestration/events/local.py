"""Local mode (SQLite): publish straight onto the in-process bus.

Local mode runs the API server, execution worker and background worker in
one process, so the committing session can hand the signal to the bus
directly — no network hop, nothing to listen on. Writers outside this
process are not observed: the task processes of ``--execution-workers N``
(see docs/future.md — "Gaps of Local Task Processes").
"""

from __future__ import annotations

import asyncio

from sqlalchemy.orm import Session

from .bus import EventBus, get_event_bus
from .state import STATE_LISTENING, TransportState


class LocalTransport:
    @property
    def state(self) -> TransportState:
        # A direct call can neither connect nor drop: always listening.
        return STATE_LISTENING

    @property
    def cross_process(self) -> bool:
        # The server process claims and finishes every task, so those commits are its own.
        return False

    def before_commit(self, session: Session) -> None:
        return None

    def after_commit(self, session: Session) -> None:
        get_event_bus().publish()

    async def feed(self, bus: EventBus, *, stop: asyncio.Event) -> None:
        await stop.wait()
