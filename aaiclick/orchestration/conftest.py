"""Pytest fixtures for aaiclick.orchestration tests.

Shared fixtures (per-worker databases, the ``orch_ctx`` family) are
registered in ``aaiclick/conftest.py`` from ``aaiclick.testing``. This conftest holds orchestration-local
helpers: the polling-speed monkeypatches.
"""

from pathlib import Path

import pytest

from aaiclick.orchestration.cache import (
    ENV_CACHE_DIR,
    ENV_CACHE_GLOBAL_DIR,
    ENV_CACHE_JOB_DIR,
    ENV_DOCKER_CACHE_DIR,
    ENV_K8S_CACHE_PVC,
)


@pytest.fixture
def fast_poll(monkeypatch):
    """Reduce polling and retry delays for worker-loop tests."""
    monkeypatch.setattr(
        "aaiclick.orchestration.execution.execution_worker.POLL_INTERVAL",
        0.5,
    )
    monkeypatch.setattr(
        "aaiclick.orchestration.background.background_worker.RETRY_BASE_DELAY",
        0.01,
    )
    monkeypatch.setattr(
        "aaiclick.orchestration.execution.mp_worker.CHILD_POLL_INTERVAL",
        0.1,
    )


@pytest.fixture
def cache_root(monkeypatch, tmp_path) -> Path:
    """The worker's cache root pinned to a temp dir, outside any container."""
    monkeypatch.setenv(ENV_CACHE_DIR, str(tmp_path))
    for var in (ENV_CACHE_GLOBAL_DIR, ENV_CACHE_JOB_DIR, ENV_DOCKER_CACHE_DIR, ENV_K8S_CACHE_PVC):
        monkeypatch.delenv(var, raising=False)
    return tmp_path
