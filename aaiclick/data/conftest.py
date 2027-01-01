"""Pytest fixtures for aaiclick.data tests.

Shared fixtures (per-worker databases, the ``orch_ctx`` family) are
registered in ``aaiclick/conftest.py`` from ``aaiclick.testing``. This conftest adds the data-specific ``ctx``
fixture — an ``orch_context`` + ``task_scope`` wrapper that gives data
tests a SQL session and an ``OrchLifecycleHandler``, so persistent objects
and the operation log work.
"""

import pytest

from aaiclick.data.models import ENGINE_MEMORY
from aaiclick.data.object_context.object_context import _engine_var
from aaiclick.orchestration.orch_context import orch_context, task_scope
from aaiclick.testing import reset_test_state
from aaiclick.uuid7 import new_id


@pytest.fixture
async def ctx():
    """Function-scoped orch + task context with per-test CH reset.

    Wraps ``orch_context() + task_scope()`` so data tests get:
    - SQL engine (insert locks of persistent objects)
    - ``OrchLifecycleHandler`` (table refs, operation log)

    The orch context defaults the table engine to MergeTree; data tests
    expect the historical Memory default, so we override it here. Synthetic
    task_id/job_id/run_id are minted per test so multiple tests don't share
    lifecycle state. Refcount-driven cleanup still runs on Object garbage
    collection; the explicit DROP sweep catches any leaked tables so state
    never crosses test boundaries.
    """
    async with reset_test_state(orch_context()):
        synthetic_id = new_id()
        async with task_scope(task_id=synthetic_id, job_id=synthetic_id, run_id=synthetic_id):
            engine_token = _engine_var.set(ENGINE_MEMORY)
            try:
                yield
            finally:
                _engine_var.reset(engine_token)
