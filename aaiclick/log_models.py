"""Shared leaf primitives used on both sides of the view_models/orchestration boundary.

The log vocabulary (streams, ``LogLine``) and the paging bounds are
needed by ``aaiclick.view_models`` (the CLI/REST/MCP contract) and by
``aaiclick.orchestration`` internals alike. They live here — a leaf module
with no aaiclick imports beyond ``datetime_utils`` — so imports stay
one-directional and either package can initialize first.
``aaiclick.view_models`` re-exports them for the contract surface.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import AfterValidator, Field

from .api_model import ApiModel
from .datetime_utils import to_naive_utc, utc_now

# Request-side datetimes arrive as ISO strings, often with a ``Z`` or offset
# (the SPA sends ``toISOString()``). Storage and every comparison run on
# naive UTC, so the value is normalized on validation.
UtcDateTime = Annotated[datetime, AfterValidator(to_naive_utc)]

# Paging bounds shared by every ``*Filter`` model: a page is at most
# ``MAX_PAGE_LIMIT`` rows, and a negative OFFSET (a Postgres error) or a
# ``limit`` of zero are refused at the boundary rather than sent to SQL.
MAX_PAGE_LIMIT = 1000
PageLimit = Annotated[int, Field(ge=1, le=MAX_PAGE_LIMIT)]
PageOffset = Annotated[int, Field(ge=0)]

# Cap on task log lines per read (the run's last lines).
MAX_TASK_LOG_LINES = 10_000

# Captured task output streams.
STDOUT_STREAM = "stdout"
STDERR_STREAM = "stderr"
LogStream = Literal["stdout", "stderr"]


class LogLine(ApiModel):
    """One captured output line tagged with its stream and emit time."""

    stream: LogStream
    text: str
    created_at: UtcDateTime = Field(default_factory=utc_now)
