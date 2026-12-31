"""Tests for the orchestration CLI entry points."""

from __future__ import annotations

import logging
import logging.config
from unittest.mock import AsyncMock, MagicMock

import pytest
import uvicorn

from aaiclick.backend import LOCAL_EXECUTION_WORKERS_ENV, get_local_execution_workers, is_sqlite
from aaiclick.orchestration import cli
from aaiclick.orchestration.cli import configure_logging, local_log_config

WORKER_LOGGER = "aaiclick.orchestration.execution.execution_worker"


@pytest.fixture
def restore_aaiclick_logger():
    """``dictConfig`` binds a handler to ``capsys``'s stream and turns propagation
    off; put the logger back for later ``caplog`` tests."""
    logger = logging.getLogger("aaiclick")
    saved = (logger.level, list(logger.handlers), logger.propagate)
    yield
    logger.setLevel(saved[0])
    logger.handlers = saved[1]
    logger.propagate = saved[2]


def _assert_worker_line_on_stderr(capsys) -> None:
    logging.getLogger(WORKER_LOGGER).info("ExecutionWorker 1 executing task 7")
    stamp, sep, rest = capsys.readouterr().err.strip().partition(" INFO ")
    assert sep and rest == f"{WORKER_LOGGER}: ExecutionWorker 1 executing task 7"
    assert stamp[:4].isdigit(), stamp


# req: worker, execution, log lines
def test_configure_logging_prints_worker_info_lines(capsys, restore_aaiclick_logger):
    """Python's WARNING default drops the worker's INFO lines; the standalone
    loops write them to stderr, timestamped."""
    configure_logging()
    _assert_worker_line_on_stderr(capsys)


# req: worker, execution, log lines
def test_local_log_config_prints_worker_info_lines(capsys, restore_aaiclick_logger):
    """The same lines reach stderr when layered onto uvicorn's config, whose
    own loggers are kept."""
    base = {
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {"default": {"format": "%(message)s"}},
        "handlers": {"default": {"class": "logging.StreamHandler", "formatter": "default"}},
        "loggers": {"uvicorn": {"handlers": ["default"], "level": "INFO", "propagate": False}},
    }
    config = local_log_config(base)
    assert config["loggers"]["uvicorn"] == base["loggers"]["uvicorn"]

    logging.config.dictConfig(config)
    _assert_worker_line_on_stderr(capsys)


# req: worker, start, sqlite
@pytest.mark.skipif(not is_sqlite(), reason="SQLite backend only")
async def test_standalone_workers_start_on_sqlite(orch_ctx, monkeypatch):
    monkeypatch.delenv("AAICLICK_RUNNER", raising=False)
    monkeypatch.setattr(cli, "configure_logging", lambda: None)
    loop = AsyncMock()
    monkeypatch.setattr(cli, "mp_worker_main_loop", loop)
    await cli.start_execution_worker(max_tasks=1)
    loop.assert_awaited_once_with(max_tasks=1)

    monkeypatch.setattr(cli, "BackgroundWorker", MagicMock(side_effect=RuntimeError("worker created")))
    with pytest.raises(RuntimeError, match="worker created"):
        await cli.start_background()


async def test_local_start_rejects_other_backends(monkeypatch):
    monkeypatch.setattr(cli, "is_local", lambda: False)
    with pytest.raises(RuntimeError, match="requires SQLite"):
        await cli.start_local()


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
