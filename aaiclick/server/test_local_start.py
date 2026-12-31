"""Tests for ``local start``'s worker count, beside the server it starts.

They need uvicorn, which only the server extra installs.
"""

from unittest.mock import AsyncMock

import pytest
import uvicorn

from aaiclick.backend import LOCAL_EXECUTION_WORKERS_ENV, get_local_execution_workers
from aaiclick.orchestration import cli


@pytest.fixture(autouse=True)
def local_mode(monkeypatch):
    """``local start`` refuses the distributed backend these tests also run on."""
    monkeypatch.setattr(cli, "is_local", lambda: True)


async def test_local_start_exports_the_worker_count(monkeypatch):
    """The server's lifespan reads the count from the environment: under
    ``--reload`` it runs in a child process that an argument cannot reach."""
    monkeypatch.setenv(LOCAL_EXECUTION_WORKERS_ENV, "1")
    monkeypatch.setattr(uvicorn.Server, "serve", AsyncMock())

    await cli.start_local(execution_workers=3)

    assert get_local_execution_workers() == 3


async def test_local_start_without_the_flag_keeps_the_environment(monkeypatch):
    monkeypatch.setenv(LOCAL_EXECUTION_WORKERS_ENV, "4")
    monkeypatch.setattr(uvicorn.Server, "serve", AsyncMock())

    await cli.start_local()

    assert get_local_execution_workers() == 4


async def test_local_start_rejects_a_bad_worker_count(monkeypatch):
    monkeypatch.setenv(LOCAL_EXECUTION_WORKERS_ENV, "1")
    serve = AsyncMock()
    monkeypatch.setattr(uvicorn.Server, "serve", serve)

    with pytest.raises(ValueError, match=LOCAL_EXECUTION_WORKERS_ENV):
        await cli.start_local(execution_workers=0)
    serve.assert_not_awaited()
