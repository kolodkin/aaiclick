"""UUIDv7 ids for every SQL record: minted in the process, unique without a
coordinator, and sorted by creation time.

See docs/architecture/data_model.md — "DB Models".

RFC 9562 layout: 48 bits of Unix milliseconds, the version, a 12-bit counter,
the variant, 62 random bits. The counter makes ids strictly increase within a
process, so rows created in one loop keep their order when sorted by id.
"""

from __future__ import annotations

import re
import secrets
import threading
import time
import uuid

NIL_ID = uuid.UUID(int=0)
"""Stands in for "no id yet" where a column is not nullable."""

UUID_PATTERN = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
_UUID_RE = re.compile(UUID_PATTERN)
"""The canonical spelling, for regexes that embed an id."""

_COUNTER_BITS = 12
_COUNTER_MAX = (1 << _COUNTER_BITS) - 1
_VERSION_7 = 0x7 << 76
_VARIANT_RFC = 0b10 << 62
_RANDOM_BITS = 62

# Module globals, not ContextVars: one process-wide (millisecond, counter)
# pair, or two contexts would mint the same id.
_lock = threading.Lock()
_last_ms = 0
_counter = 0


def new_id() -> uuid.UUID:
    """Mint a UUIDv7 greater than every id this process minted before."""
    global _last_ms, _counter  # noqa: PLW0603
    with _lock:
        now_ms = time.time_ns() // 1_000_000
        if now_ms > _last_ms:
            _last_ms = now_ms
            # Half the range: unpredictable start, room to count upwards.
            _counter = secrets.randbits(_COUNTER_BITS - 1)
        else:
            # Same millisecond, or a clock that stepped back: keep counting.
            _counter += 1
            if _counter > _COUNTER_MAX:
                _last_ms += 1
                _counter = secrets.randbits(_COUNTER_BITS - 1)
        stamp, counter = _last_ms, _counter
    value = (stamp << 80) | _VERSION_7 | (counter << 64) | _VARIANT_RFC | secrets.randbits(_RANDOM_BITS)
    return uuid.UUID(int=value)


def parse_id(text: str) -> uuid.UUID | None:
    """``text`` as an id when it is spelled the way ids are written, lowercase
    with dashes; None for anything else, so a name that is a hex digest stays a name."""
    return uuid.UUID(text) if _UUID_RE.fullmatch(text) else None
