from __future__ import annotations

from aaiclick.auth.view_models import CreateUserRequest
from aaiclick.data.object_context import create_object_from_value
from aaiclick.internal_api import users
from aaiclick.view_models import Problem, ProblemCode
from aaiclick.viewer.view_models import Dashboard, DashboardResults

from ..app import API_PREFIX
from ..conftest import login

V = f"{API_PREFIX}/viewer"


# design: designs/viewer/kernel-contract, designs/viewer/raw-clickhouse-output, designs/viewer/surfaces
async def test_query_object_route(orch_ctx, app_client):
    await create_object_from_value({"id": [1, 2], "name": ["a", "b"]}, name="http_orders", scope="global")
    response = await app_client.post(f"{V}/query", json={"object": "http_orders", "order_by": [["id", "ASC"]]})
    assert response.status_code == 200 and response.headers["content-type"].startswith("application/json")
    body = response.json()  # ClickHouse's JSONCompact, verbatim
    assert [c["name"] for c in body["meta"]] == ["id", "name"] and body["data"] == [["1", "a"], ["2", "b"]]
    assert body["rows"] == 2 and "statistics" in body

    csv = await app_client.post(f"{V}/query", json={"object": "http_orders", "fields": ["id"], "fmt": "csv"})
    assert csv.headers["content-type"].startswith("text/csv") and csv.text.splitlines() == ['"id"', "1", "2"]


async def test_query_object_route_errors(orch_ctx, app_client):
    missing = await app_client.post(f"{V}/query", json={"object": "nope"})
    assert missing.status_code == 404 and Problem.model_validate(missing.json()).code is ProblemCode.NOT_FOUND
    bad = await app_client.post(f"{V}/query", json={"object": "nope", "where": "1; DROP TABLE x"})
    assert bad.status_code == 422


# design: designs/viewer/surfaces
async def test_dashboard_routes(orch_ctx, app_client):
    await create_object_from_value({"id": [1]}, name="http_o", scope="global")
    put_d = await app_client.put(f"{V}/dashboards/d1", json={"html": "<p/>", "queries": {"p": {"object": "http_o"}}})
    assert put_d.status_code == 200 and Dashboard.model_validate(put_d.json()).name == "d1"
    run = await app_client.post(f"{V}/dashboards/d1:run")
    assert DashboardResults.model_validate(run.json()).results == {"p": {"id": ["1"]}}
    ran = await app_client.post(f"{V}/runqueries", json={"queries": {"p": {"object": "http_o", "where": "id > 1"}}})
    assert DashboardResults.model_validate(ran.json()).results == {"p": {"id": []}}

    assert (await app_client.delete(f"{V}/dashboards/d1")).status_code == 200
    assert (await app_client.get(f"{V}/dashboards/d1")).status_code == 404


# design: designs/viewer/surfaces
async def test_viewer_requires_auth(orch_ctx, anon_client, monkeypatch):
    # Distributed mode (auth on), independent of the local/dist test matrix.
    monkeypatch.setattr("aaiclick.auth.config.is_local", lambda: False)
    monkeypatch.setenv("AAICLICK_JWT_SECRET", "viewer-router-test-secret-key-32-plus-bytes")
    response = await anon_client.post(f"{V}/query", json={"object": "x"})
    assert response.status_code == 401


# design: designs/viewer/surfaces
async def test_read_token_runs_post_reads_but_cannot_write(orch_ctx, app_client, enabled):
    """``POST /viewer/query`` and a dashboard run are reads: the route's guard
    decides the scope, not the HTTP method."""
    await users.create_user(CreateUserRequest(username="alice", password="pw", role="admin"))
    session = await login(app_client, "alice")
    created = await app_client.post(f"{API_PREFIX}/auth/tokens", json={"name": "ro"}, headers=session)
    token = {"Authorization": f"Bearer {created.json()['token']}"}
    await create_object_from_value({"id": [1]}, name="http_ro", scope="global")
    put_d = await app_client.put(
        f"{V}/dashboards/d_ro", json={"html": "<p/>", "queries": {"p": {"object": "http_ro"}}}, headers=session
    )
    assert put_d.status_code == 200

    assert (await app_client.post(f"{V}/query", json={"object": "http_ro"}, headers=token)).status_code == 200
    assert (await app_client.post(f"{V}/dashboards/d_ro:run", headers=token)).status_code == 200
    denied = await app_client.put(
        f"{V}/dashboards/d_ro", json={"html": "<p/>", "queries": {"p": {"object": "http_ro"}}}, headers=token
    )
    assert denied.status_code == 403 and denied.json()["code"] == "forbidden"


# req: user_guide/access/roles, user_guide/dashboards/members-save
# arch: designs/auth/role-ceiling
# design: designs/viewer/surfaces
async def test_viewer_role_reads_and_runs_but_only_members_save(orch_ctx, enabled, app_client):
    await users.create_user(CreateUserRequest(username="vic", password="pw", role="viewer"))
    await users.create_user(CreateUserRequest(username="mia", password="pw", role="member"))
    viewer_h, member_h = await login(app_client, "vic"), await login(app_client, "mia")
    await create_object_from_value({"id": [1]}, name="http_roles", scope="global")
    body = {"html": "<p/>", "queries": {"p": {"object": "http_roles"}}}

    assert (await app_client.put(f"{V}/dashboards/d_roles", json=body, headers=viewer_h)).status_code == 403
    assert (await app_client.put(f"{V}/dashboards/d_roles", json=body, headers=member_h)).status_code == 200
    assert (await app_client.post(f"{V}/query", json={"object": "http_roles"}, headers=viewer_h)).status_code == 200
    assert (await app_client.post(f"{V}/dashboards/d_roles:run", headers=viewer_h)).status_code == 200
