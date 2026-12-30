"""Map ``internal_api.errors.*`` to RFC 7807 ``Problem`` + HTTP status."""

from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from aaiclick.backend import ClickHouseNotSetUp
from aaiclick.internal_api.errors import (
    Conflict,
    Forbidden,
    InternalApiError,
    Invalid,
    MfaRequired,
    NotFound,
    SandboxUnavailable,
    Unauthorized,
)
from aaiclick.view_models import Problem, ProblemCode

_PROBLEM_MAP: dict[type[InternalApiError], tuple[str, int, ProblemCode]] = {
    NotFound: ("Not Found", 404, ProblemCode.NOT_FOUND),
    Conflict: ("Conflict", 409, ProblemCode.CONFLICT),
    Invalid: ("Invalid Request", 422, ProblemCode.INVALID),
    Unauthorized: ("Unauthorized", 401, ProblemCode.UNAUTHORIZED),
    MfaRequired: ("MFA Required", 401, ProblemCode.MFA_REQUIRED),
    Forbidden: ("Forbidden", 403, ProblemCode.FORBIDDEN),
    SandboxUnavailable: ("Sandbox Unavailable", 502, ProblemCode.SANDBOX_UNAVAILABLE),
}

BEARER_CHALLENGE = {"WWW-Authenticate": "Bearer"}
# Extra response headers by status: every 401 must advertise the scheme so
# clients know to retry with a bearer token (RFC 7235).
_HEADERS_BY_STATUS: dict[int, dict[str, str]] = {401: BEARER_CHALLENGE}


def register_exception_handlers(app: FastAPI) -> None:
    # Takes `app` as a parameter — `app.py` imports this module, so `from .app import app` would cycle.
    for exc_type, (title, status, code) in _PROBLEM_MAP.items():
        _register(app, exc_type, title, status, code, _HEADERS_BY_STATUS.get(status))
    # Not an InternalApiError: the data layer raises it, below the internal API.
    _register(app, ClickHouseNotSetUp, "ClickHouse Not Set Up", 409, ProblemCode.CONFLICT)


def problem_response(
    title: str,
    status: int,
    detail: str | None,
    code: ProblemCode,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    """Build an RFC 7807 ``Problem`` JSON response.

    Shared by the registered exception handlers and the ``/mcp`` auth
    middleware — the middleware can't reach the app's handlers across the
    mount boundary, so it calls this directly to emit an identical envelope.
    """
    return JSONResponse(
        status_code=status,
        content=Problem(title=title, status=status, detail=detail, code=code).model_dump(mode="json"),
        headers=headers,
    )


def problem_responses(*codes: int) -> dict[int | str, dict[str, Any]]:
    """OpenAPI ``responses=`` mapping for the ``Problem`` codes a route can emit.

    Codes must appear in ``_PROBLEM_MAP`` — single source of truth with the
    runtime exception handlers.
    """
    titles = {status: title for title, status, _ in _PROBLEM_MAP.values()}
    return {code: {"model": Problem, "description": titles[code]} for code in codes}


def _register(
    app: FastAPI,
    exc_type: type[InternalApiError] | type[ClickHouseNotSetUp],
    title: str,
    status: int,
    code: ProblemCode,
    headers: dict[str, str] | None = None,
) -> None:
    @app.exception_handler(exc_type)
    async def _handler(request: Request, exc: Exception) -> JSONResponse:
        return problem_response(title, status, str(exc), code, headers)
