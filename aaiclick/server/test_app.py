from __future__ import annotations

import asyncio
import contextvars
from pathlib import Path
from unittest.mock import Mock

import httpx
import pytest
from fastapi.routing import APIRoute
from starlette.routing import Route

from aaiclick.backend import is_local
from aaiclick.orchestration import sql_context
from aaiclick.orchestration.execution import list_execution_workers
from aaiclick.orchestration.models import EXECUTION_WORKER_ACTIVE
from aaiclick.orchestration.orch_context import orch_context
from aaiclick.testing import reset_test_state, until
from aaiclick.view_models import Problem

from .app import API_PREFIX, _lifespan, _seed_admin, app
from .auth import SAFE_METHODS, require_admin, require_session, require_write
from .conftest import login
from .credential_guard import PLACEHOLDER_MARKER

# Mint or redeem the credential itself, so no principal exists yet.
_PUBLIC_MUTATIONS = {
    f"{API_PREFIX}/auth/login",
    f"{API_PREFIX}/auth/refresh",
    f"{API_PREFIX}/auth/logout",
    f"{API_PREFIX}/auth/password-reset",
}
# Belong to no subject: documented in docs/architecture/contracts.md.
_SHARED_ROUTES = {"/health", f"{API_PREFIX}/events"}
# POST bodies that only read — a read token may call them.
_POST_READS = {
    f"{API_PREFIX}/viewer/query",
    f"{API_PREFIX}/viewer/runqueries",
    f"{API_PREFIX}/viewer/dashboards/{{name}}:run",
}


def _dependency_calls(dependant):
    for sub in dependant.dependencies:
        yield sub.call
        yield from _dependency_calls(sub)


# req: architecture/contracts/rest-surface
def test_all_resource_routes_are_prefixed():
    excluded = {"/health", "/docs/oauth2-redirect"}
    for r in app.routes:
        if not isinstance(r, Route) or r.path in excluded:
            continue
        assert r.path.startswith(API_PREFIX), f"route {r.path!r} is not under {API_PREFIX}"


# req: architecture/contracts/rest-surface, designs/api_server/route-guards
def test_every_mutating_route_names_its_scope_guard():
    """``require_principal`` only authenticates; the guard a route declares is
    the one scope gate. So every non-safe route must carry one, or be a listed
    public or read-only exception — a new mutation without a guard fails here."""
    for r in app.routes:
        if not isinstance(r, APIRoute) or r.methods <= SAFE_METHODS:
            continue
        if r.path in _PUBLIC_MUTATIONS | _POST_READS:
            continue
        guards = set(_dependency_calls(r.dependant)) & {require_write, require_admin, require_session}
        assert guards, f"{sorted(r.methods)} {r.path} declares no scope guard"


# req: architecture/api/auth/verbs, architecture/api/jobs/verbs, architecture/api/objects/verbs, architecture/api/sandbox/verbs, architecture/api/tasks/verbs, architecture/api/workers/verbs
def test_every_resource_route_is_on_a_subject_page():
    pages = "".join(p.read_text() for p in (Path(__file__).resolve().parents[2] / "docs/architecture/api").glob("*.md"))
    rows = {
        f"{method} {r.path.removeprefix(API_PREFIX)}"
        for r in app.routes
        if isinstance(r, APIRoute) and r.path not in _SHARED_ROUTES
        for method in r.methods
    }
    assert {row for row in rows if f"`{row}`" not in pages} == set()


# req: architecture/topology/server-layers
def test_expected_routes_are_registered():
    paths = {r.path for r in app.routes if isinstance(r, Route)}
    for expected in [
        f"{API_PREFIX}/jobs",
        f"{API_PREFIX}/jobs/{{ref}}",
        f"{API_PREFIX}/jobs/{{ref}}/stats",
        f"{API_PREFIX}/jobs/{{ref}}/cancel",
        f"{API_PREFIX}/jobs:run",
        f"{API_PREFIX}/registered-jobs",
        f"{API_PREFIX}/registered-jobs/{{name}}/enable",
        f"{API_PREFIX}/registered-jobs/{{name}}/disable",
        f"{API_PREFIX}/tasks/{{task_id}}",
        f"{API_PREFIX}/execution-workers",
        f"{API_PREFIX}/objects",
        f"{API_PREFIX}/objects/{{name}}",
        f"{API_PREFIX}/objects:purge",
        "/health",
    ]:
        assert expected in paths, f"missing route {expected}"


async def test_health(app_client):
    response = await app_client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


# req: architecture/contracts/rest-surface
async def test_openapi_schema_served_under_prefix(app_client):
    response = await app_client.get(f"{API_PREFIX}/openapi.json")
    assert response.status_code == 200
    schemas = response.json()["components"]["schemas"]
    for model_name in [
        "JobView",
        "JobDetail",
        "JobStatsView",
        "TaskDetail",
        "ExecutionWorkerView",
        "RegisteredJobView",
        "ObjectView",
        "ObjectDetail",
        "Problem",
    ]:
        assert model_name in schemas, f"{model_name} not in OpenAPI components.schemas"


# req: architecture/contracts/rest-surface
async def test_openapi_advertises_problem_responses_for_declared_routes(app_client):
    """Any route that declares a ``Problem`` response via ``problem_responses()`` must
    appear in the OpenAPI spec with the matching ``Problem`` ``$ref`` — guards against
    FastAPI silently dropping the annotation (e.g. handler signature collision).
    """
    paths = (await app_client.get(f"{API_PREFIX}/openapi.json")).json()["paths"]

    saw_any_declared = False
    for route in app.routes:
        if not isinstance(route, APIRoute):
            continue
        problem_codes = {
            code for code, spec in route.responses.items() if isinstance(spec, dict) and spec.get("model") is Problem
        }
        if not problem_codes:
            continue
        saw_any_declared = True
        method = next(iter(route.methods - {"HEAD"})).lower()
        route_responses = paths[route.path][method]["responses"]
        for code in problem_codes:
            key = str(code)
            assert key in route_responses, f"{method.upper()} {route.path} missing {code} in OpenAPI"
            ref = route_responses[key].get("content", {}).get("application/json", {}).get("schema", {}).get("$ref", "")
            assert ref.endswith("/Problem"), f"{method.upper()} {route.path} {code} is not Problem (got {ref!r})"
    assert saw_any_declared, "no routes declared Problem responses — check problem_responses() usage"


@pytest.fixture
async def no_leftover_work():
    """An empty database: the lifespan's worker would claim and run whatever an
    earlier test on this xdist worker left pending, then be cancelled mid-task."""
    async with reset_test_state(orch_context(), reset_sql=True):
        pass


# req: user_guide/deployment/local-start, architecture/topology/process-topology, designs/api_server/local-lifespan-workers
async def test_lifespan_starts_worker_in_local_mode(no_leftover_work):
    """In local mode, the lifespan registers an execution ExecutionWorker row.

    httpx 0.28's ASGITransport does not drive lifespans, so we enter
    ``_lifespan`` directly.
    """
    if not is_local():
        pytest.skip("lifespan starts workers only in local mode")

    async with _lifespan(app):
        await until(lambda: list_execution_workers(status=EXECUTION_WORKER_ACTIVE), what="ACTIVE worker")


# req: architecture/topology/server-layers, designs/api_server/local-lifespan-workers
async def test_local_requests_reuse_the_lifespan_sql_engine(no_leftover_work, monkeypatch):
    """A request nests into the lifespan's ``orch_context`` instead of opening
    its own engine on local.db, whose fresh connections raced the shared pool."""
    if not is_local():
        pytest.skip("the lifespan shares its orch resources only in local mode")
    spy = Mock(wraps=sql_context.create_async_engine)
    monkeypatch.setattr(sql_context, "create_async_engine", spy)

    async with _lifespan(app) as state:

        async def as_uvicorn(scope, receive, send):
            # uvicorn copies the lifespan state into every request scope; ASGITransport does not.
            scope["state"] = dict(state or {})
            await app(scope, receive, send)

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=as_uvicorn), base_url="http://127.0.0.1"
        ) as client:
            # An empty context, as uvicorn's request tasks have: none of the lifespan's ContextVars.
            response = await asyncio.create_task(client.get(f"{API_PREFIX}/jobs"), context=contextvars.Context())

    assert response.status_code == 200
    assert spy.call_count == 1


# req: architecture/topology/process-topology, designs/api_server/local-lifespan-workers
async def test_lifespan_distributed_mode_is_a_no_op(no_leftover_work):
    """In distributed mode, the lifespan must enter and exit cleanly without
    starting workers — workers run as separate processes there.

    Verifying the no-op side-effect-free is enough; the local-mode test
    above verifies the active path. We don't query worker rows here
    because the distributed test DB is shared across the test session
    and may carry rows from other tests.
    """
    if is_local():
        pytest.skip("verifies the distributed-mode no-op path")

    async with _lifespan(app):
        pass


# req: designs/auth/mode-derived-gating
async def test_lifespan_refuses_to_start_without_jwt_secret(monkeypatch):
    """Distributed mode without a signing secret is a startup error, not a
    healthy server whose every login is a 500."""
    monkeypatch.setattr("aaiclick.auth.config.is_local", lambda: False)
    monkeypatch.delenv("AAICLICK_JWT_SECRET", raising=False)

    with pytest.raises(RuntimeError, match="AAICLICK_JWT_SECRET"):
        async with _lifespan(app):
            pass


# req: user_guide/deployment/generated-credentials, designs/deployment/startup-guard
async def test_lifespan_refuses_unreplaced_template_credentials(monkeypatch):
    """A template credential is public: starting with one is an error, not a warning."""
    monkeypatch.setenv("AAICLICK_ADMIN_PASSWORD", f"{PLACEHOLDER_MARKER}-admin-password")

    with pytest.raises(RuntimeError, match=r"AAICLICK_ADMIN_PASSWORD.*env\.init\.sh"):
        async with _lifespan(app):
            pass


# req: user_guide/access/admin-bootstrap
async def test_seed_admin_inserted_only_while_users_table_is_empty(orch_ctx, enabled, anon_client, monkeypatch):
    """A later startup with a changed ``AAICLICK_ADMIN_PASSWORD`` keeps the first password."""
    monkeypatch.delenv("AAICLICK_ADMIN_USERNAME", raising=False)
    monkeypatch.setenv("AAICLICK_ADMIN_PASSWORD", "first-pw")
    await _seed_admin()
    monkeypatch.setenv("AAICLICK_ADMIN_PASSWORD", "second-pw")
    await _seed_admin()

    await login(anon_client, "admin", "first-pw")
    res = await anon_client.post(f"{API_PREFIX}/auth/login", json={"username": "admin", "password": "second-pw"})
    assert res.status_code == 401
