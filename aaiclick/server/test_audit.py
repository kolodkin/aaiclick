"""Audit middleware: policy selection and the rows it writes for REST and MCP."""

from __future__ import annotations

import pytest

from aaiclick.audit import config
from aaiclick.audit.view_models import AuditListFilter
from aaiclick.auth.view_models import CreateUserRequest
from aaiclick.data.object_context.ch_client import _ch_client_var
from aaiclick.internal_api import audit as audit_api
from aaiclick.internal_api import users

from . import audit as audit_mw
from .app import API_PREFIX
from .audit import AuditMiddleware, should_audit


# design: designs/auth/audit-scope, designs/auth/audit-policy
@pytest.mark.parametrize(
    "policy, method, path, action, expected",
    [
        pytest.param("writes", "GET", "/api/v0/jobs", None, False, id="writes-skips-reads"),
        pytest.param("writes", "POST", "/api/v0/auth/login", None, True, id="writes-logs-post"),
        pytest.param("writes", "DELETE", "/api/v0/auth/tokens/1", None, True, id="writes-logs-delete"),
        pytest.param("writes", "POST", "/mcp/", None, False, id="writes-skips-mcp-non-tool"),
        pytest.param("writes", "POST", "/mcp/", "run_job", True, id="writes-logs-mcp-tool"),
        pytest.param("all", "GET", "/api/v0/jobs", None, True, id="all-logs-reads"),
        pytest.param("all", "POST", "/mcp/", None, True, id="all-logs-mcp"),
        pytest.param("all", "GET", "/health", None, False, id="never-health"),
        pytest.param("all", "GET", "/api/v0/docs", None, False, id="never-docs"),
        pytest.param("all", "GET", "/api/v0/events", None, False, id="never-sse-stream"),
        pytest.param("all", "GET", "/assets/x.js", None, False, id="never-static"),
        pytest.param("off", "POST", "/api/v0/auth/login", None, False, id="off"),
    ],
)
def test_should_audit(policy, method, path, action, expected):
    assert should_audit(policy, method, path, action) is expected


# design: designs/auth/audit-filter-before-sql
def test_auditable_path_excludes_streams_and_docs():
    """Gating happens before the SQL context opens, so a long-lived SSE stream
    never pins an engine for the life of the connection."""
    assert audit_mw.auditable_path("/api/v0/jobs") is True
    assert audit_mw.auditable_path("/mcp/") is True
    assert audit_mw.auditable_path("/api/v0/events") is False
    assert audit_mw.auditable_path("/api/v0/openapi.json") is False
    assert audit_mw.auditable_path("/health") is False


# design: designs/auth/audit-policy
def test_audit_policy_env(monkeypatch):
    monkeypatch.delenv("AAICLICK_AUDIT_LOG", raising=False)
    assert config.audit_policy() == "writes"
    monkeypatch.setenv("AAICLICK_AUDIT_LOG", "ALL")
    assert config.audit_policy() == "all"
    monkeypatch.setenv("AAICLICK_AUDIT_LOG", "bogus")
    assert config.audit_policy() == "writes"


async def _rows(**filters):
    return (await audit_api.list_audit(AuditListFilter(**filters))).items


# design: designs/auth/audit-row, designs/auth/audit-attribution
async def test_login_attempts_are_attributed(orch_ctx, enabled, anon_client, monkeypatch):
    monkeypatch.setenv("AAICLICK_AUDIT_LOG", "writes")
    await users.create_user(CreateUserRequest(username="alice", password="pw", role="admin"))
    await anon_client.post(f"{API_PREFIX}/auth/login", json={"username": "alice", "password": "wrong"})
    await anon_client.post(f"{API_PREFIX}/auth/login", json={"username": "alice", "password": "pw"})

    rows = await _rows(path="/api/v0/auth/login")
    assert [r.status for r in rows] == [200, 401]  # newest first
    assert all(r.username == "alice" and r.auth_kind == "none" and r.method == "POST" for r in rows)
    assert rows[0].duration_ms >= 0


# design: designs/auth/audit-row, designs/auth/audit-attribution
async def test_authenticated_write_carries_the_principal(orch_ctx, enabled, anon_client, monkeypatch):
    monkeypatch.setenv("AAICLICK_AUDIT_LOG", "writes")
    admin = await users.create_user(CreateUserRequest(username="root", password="pw", role="admin"))
    login = await anon_client.post(f"{API_PREFIX}/auth/login", json={"username": "root", "password": "pw"})
    headers = {"Authorization": f"Bearer {login.json()['access_token']}"}

    await anon_client.get(f"{API_PREFIX}/jobs", headers=headers)  # read: not logged under "writes"
    res = await anon_client.post(f"{API_PREFIX}/jobs/999999/cancel", headers=headers)
    assert res.status_code == 404

    rows = await _rows(path="/api/v0/jobs")
    assert len(rows) == 1
    row = rows[0]
    assert row.user_id == admin.id and row.auth_kind == "session"
    assert row.status == 404 and row.method == "POST"


# design: designs/auth/audit-policy
async def test_policy_all_logs_reads_and_off_logs_nothing(orch_ctx, enabled, anon_client, monkeypatch):
    monkeypatch.setenv("AAICLICK_AUDIT_LOG", "all")
    await anon_client.get(f"{API_PREFIX}/jobs")
    assert len(await _rows(path="/api/v0/jobs")) == 1
    monkeypatch.setenv("AAICLICK_AUDIT_LOG", "off")
    await anon_client.get(f"{API_PREFIX}/jobs")
    assert len(await _rows(path="/api/v0/jobs")) == 1


# design: designs/auth/audit-policy
async def test_a_failed_audit_insert_does_not_fail_the_request(orch_ctx, app_client, monkeypatch):
    monkeypatch.setenv("AAICLICK_AUDIT_LOG", "all")

    async def broken_insert(row):
        raise RuntimeError("audit store down")

    monkeypatch.setattr(audit_mw.store, "insert", broken_insert)

    assert (await app_client.get(f"{API_PREFIX}/jobs")).status_code == 200


async def test_audit_middleware_does_not_leak_a_ch_client_into_downstream():
    """The middleware must not hold an ``orch_context`` around the wrapped app:
    the ``/mcp`` session captures that context and reuses its ChClient — closed
    once the request ends — for every later tool call ("LazyChClient is closed").
    """
    seen: list[object] = []

    async def inner(scope, receive, send):
        seen.append(_ch_client_var.get())
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b""})

    scope = {"type": "http", "method": "GET", "path": f"{API_PREFIX}/jobs", "client": ("1.2.3.4", 0)}

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(_message):
        pass

    # A live request arrives with no ChClient in context (unlike the module-scoped
    # test harness), which is exactly when the old middleware created and closed
    # one of its own. Reproduce that condition so the leak is observable.
    token = _ch_client_var.set(None)
    try:
        await AuditMiddleware(inner)(scope, receive, send)
    finally:
        _ch_client_var.reset(token)
    assert seen == [None], "middleware leaked a ChClient into the wrapped app"


# design: designs/auth/audit-attribution
async def test_audit_route_is_admin_only(orch_ctx, enabled, anon_client, app_client):
    await users.create_user(CreateUserRequest(username="viewer", password="pw"))
    login = await anon_client.post(f"{API_PREFIX}/auth/login", json={"username": "viewer", "password": "pw"})
    viewer = {"Authorization": f"Bearer {login.json()['access_token']}"}
    assert (await anon_client.get(f"{API_PREFIX}/audit", headers=viewer)).status_code == 403

    res = await app_client.get(f"{API_PREFIX}/audit", params={"method": "post", "path": "/api/v0/auth"})
    assert res.status_code == 200
    assert all(r["method"] == "POST" for r in res.json()["items"]) and res.json()["total"] >= 1
