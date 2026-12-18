"""Per-tool RBAC on the MCP surface.

``authorize_tool`` carries the role matrix; the HTTP tests drive a stateless
FastMCP app through the ``/mcp`` mount middleware to prove the principal on
the ASGI scope reaches the FastMCP middleware and filters / gates tools.
"""

from __future__ import annotations

import pytest

from aaiclick.auth.models import ROLE_ADMIN, ROLE_MEMBER, SCOPE_ADMIN, SCOPE_READ, SCOPE_WRITE, Role, ScopeLevel
from aaiclick.internal_api.errors import Forbidden
from aaiclick.orchestration.factories import create_job
from aaiclick.orchestration.fixtures.sample_tasks import simple_task

from .auth import Principal
from .conftest import api_token_headers, mcp_http, mcp_rpc, mcp_tool_names
from .mcp import mcp
from .mcp_rbac import TAG_ADMIN, TAG_READ, TAG_WRITE, authorize_tool


def _principal(*, role: Role = ROLE_ADMIN, scope: ScopeLevel = SCOPE_ADMIN):
    return Principal(user_id=5, role=role, scope=scope, kind="token")


# --- authorize_tool ------------------------------------------------------


# req: designs/auth/mcp-tool-tags
@pytest.mark.parametrize(
    ("principal", "tags"),
    [
        pytest.param(_principal(role="viewer", scope="read"), {TAG_READ}, id="read-token-reads"),
        pytest.param(_principal(role="member", scope="write"), {TAG_WRITE}, id="member-writes"),
        pytest.param(_principal(role="admin", scope="admin"), {TAG_ADMIN}, id="admin-token-admins"),
        pytest.param(_principal(role="admin", scope="admin"), {TAG_READ}, id="admin-reads-too"),
    ],
)
def test_authorize_tool_allows(enabled, principal, tags):
    authorize_tool(principal, tags)


# req: designs/auth/mcp-tool-tags
@pytest.mark.parametrize(
    ("principal", "tags"),
    [
        pytest.param(_principal(role="viewer", scope="read"), {TAG_WRITE}, id="read-token-no-write"),
        pytest.param(_principal(role="member", scope="write"), {TAG_ADMIN}, id="member-no-admin"),
    ],
)
def test_authorize_tool_forbids(enabled, principal, tags):
    with pytest.raises(Forbidden):
        authorize_tool(principal, tags)


# req: designs/auth/mcp-fail-closed
def test_a_tool_needs_its_highest_tag(enabled):
    """A tool tagged both ``read`` and ``admin`` is an admin tool: a mistag fails closed."""
    with pytest.raises(Forbidden):
        authorize_tool(_principal(role="viewer", scope="read"), {TAG_READ, TAG_ADMIN})


# req: user_guide/interfaces/mcp/local-mode-no-credential, architecture/security/auth-scope, architecture/backends/backend-capabilities, designs/auth/mcp-local-open
def test_authorize_tool_local_mode_is_admin():
    """Local mode's synthetic principal (kind "none") acts as admin."""
    synthetic = Principal(user_id=None, role=ROLE_ADMIN, kind="none")
    authorize_tool(synthetic, {TAG_ADMIN})


# req: architecture/contracts/mcp-surface, designs/auth/mcp-tool-tags
async def test_every_tool_has_exactly_one_rbac_tag():
    tools = await mcp.list_tools(run_middleware=False)
    assert tools and all(len(t.tags & {TAG_READ, TAG_WRITE, TAG_ADMIN}) == 1 for t in tools)


# --- through the HTTP mount ---------------------------------------------


# req: user_guide/sandbox/non-admin-sandbox-only, user_guide/interfaces/mcp/tools, architecture/contracts/mcp-surface, designs/auth/mcp-tokens-only
async def test_tools_list_is_filtered_by_role(orch_ctx, enabled):
    member = await api_token_headers(SCOPE_WRITE, role=ROLE_MEMBER)
    admin = await api_token_headers(SCOPE_ADMIN)
    async with mcp_http() as client:
        names = await mcp_tool_names(client, member)
        assert "list_jobs" in names and "run_job" not in names and "setup" not in names

        names = await mcp_tool_names(client, admin)
        assert {"list_jobs", "run_job", "setup"} <= names
        assert len(names) == len(await mcp.list_tools(run_middleware=False))


# req: designs/auth/mcp-tool-tags, designs/auth/mcp-mount-middleware
async def test_member_can_read_but_not_admin(orch_ctx, enabled):
    """A member reads and makes their own writes; job mutations need admin."""
    member = await api_token_headers(SCOPE_WRITE, role=ROLE_MEMBER)
    job = await create_job("mcp_rbac_job", simple_task)
    async with mcp_http() as client:
        ok = await mcp_rpc(client, "tools/call", {"name": "get_job", "arguments": {"ref": job.id}}, member)
        assert ok.status_code == 200, ok.text
        assert ok.json()["result"]["structuredContent"]["name"] == "mcp_rbac_job"

        denied = await mcp_rpc(client, "tools/call", {"name": "cancel_job", "arguments": {"ref": job.id}}, member)
        assert denied.status_code == 200, denied.text
        result = denied.json()["result"]
        assert result["isError"] is True
        assert "'admin' scope required" in result["content"][0]["text"]


# req: user_guide/interfaces/mcp/distributed-bearer-token, designs/auth/mcp-mount-middleware, designs/api_server/auth-problem-errors
async def test_anonymous_gets_401_problem(orch_ctx, enabled):
    async with mcp_http() as client:
        res = await mcp_rpc(client, "tools/list")
    assert res.status_code == 401 and res.json()["code"] == "unauthorized"
    assert res.headers["www-authenticate"] == "Bearer"


# req: user_guide/lineage/dropped-tables, designs/auth/mcp-tool-tags
async def test_read_token_cannot_run_job(orch_ctx, enabled):
    """``run_job`` is an admin tool: a read-scoped token is refused even when its owner is an admin."""
    reader = await api_token_headers(SCOPE_READ)
    request = {"name": "mcp_rbac_rerun", "preservation_mode": "FULL"}
    async with mcp_http() as client:
        res = await mcp_rpc(client, "tools/call", {"name": "run_job", "arguments": {"request": request}}, reader)
    assert res.status_code == 200, res.text
    result = res.json()["result"]
    assert result["isError"] is True
    assert "'admin' scope required" in result["content"][0]["text"]


# req: user_guide/interfaces/mcp/local-mode-no-credential, architecture/security/auth-scope, architecture/backends/backend-capabilities, designs/auth/mcp-local-open
async def test_local_mode_needs_no_credential(orch_ctx, monkeypatch):
    monkeypatch.setattr("aaiclick.auth.config.is_local", lambda: True)
    async with mcp_http() as client:
        names = await mcp_tool_names(client)
    assert "run_job" in names
