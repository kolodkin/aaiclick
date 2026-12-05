import asyncio

import pytest

from aaiclick.auth import security
from aaiclick.auth.models import ROLE_ADMIN
from aaiclick.auth.view_models import (
    ChangePasswordRequest,
    CreateUserRequest,
    LoginRequest,
    LogoutRequest,
    RefreshRequest,
    TokenPair,
)
from aaiclick.internal_api import auth, users
from aaiclick.internal_api.errors import Unauthorized

SECRET = "internal-api-test-secret-key-32-plus-bytes"


async def _make_user(username="alice", password="pw"):
    await users.create_user(CreateUserRequest(username=username, password=password))


# design: designs/auth/login-token-pair
async def test_login_success(orch_ctx):
    await _make_user()
    pair = await auth.login(LoginRequest(username="alice", password="pw"), secret=SECRET)
    assert isinstance(pair, TokenPair)
    assert pair.access_token and pair.refresh_token


# design: designs/auth/token-claims
async def test_login_token_carries_the_role(orch_ctx):
    await users.create_user(CreateUserRequest(username="boss", password="pw", role=ROLE_ADMIN))

    pair = await auth.login(LoginRequest(username="boss", password="pw"), secret=SECRET)
    claims = security.decode_access_token(pair.access_token, SECRET)
    assert claims.role == ROLE_ADMIN


# design: designs/auth/login-rejections
async def test_login_bad_password_raises(orch_ctx):
    await _make_user()
    with pytest.raises(Unauthorized):
        await auth.login(LoginRequest(username="alice", password="nope"), secret=SECRET)


# design: designs/auth/login-lockout
async def test_repeated_bad_passwords_lock_login(orch_ctx):
    """Without a limit a password is a brute-force target."""
    await _make_user()
    for _ in range(auth.MAX_FAILED_LOGINS):
        with pytest.raises(Unauthorized, match="invalid username or password"):
            await auth.login(LoginRequest(username="alice", password="nope"), secret=SECRET)

    with pytest.raises(Unauthorized, match="invalid username or password"):
        await auth.login(LoginRequest(username="alice", password="pw"), secret=SECRET)


# design: designs/auth/login-lockout
async def test_a_successful_login_resets_the_failure_count(orch_ctx):
    await _make_user()
    for _ in range(2):
        for _ in range(auth.MAX_FAILED_LOGINS - 1):
            with pytest.raises(Unauthorized):
                await auth.login(LoginRequest(username="alice", password="nope"), secret=SECRET)
        await auth.login(LoginRequest(username="alice", password="pw"), secret=SECRET)


# design: designs/auth/login-lockout
async def test_password_change_guesses_count_toward_the_lock(orch_ctx):
    """A stolen session must not be a way to guess the current password without limit."""
    view = await users.create_user(CreateUserRequest(username="alice", password="pw"))
    for _ in range(auth.MAX_FAILED_LOGINS):
        with pytest.raises(Unauthorized):
            await auth.change_password(view.id, ChangePasswordRequest(current_password="nope", new_password="x"))

    with pytest.raises(Unauthorized, match="invalid username or password"):
        await auth.login(LoginRequest(username="alice", password="pw"), secret=SECRET)


# design: designs/auth/login-rejections
async def test_login_unknown_user_raises(orch_ctx):
    with pytest.raises(Unauthorized):
        await auth.login(LoginRequest(username="ghost", password="pw"), secret=SECRET)


# design: designs/auth/login-rejections
@pytest.mark.parametrize(
    "username",
    [
        pytest.param("ghost", id="unknown"),
        pytest.param("dis", id="disabled"),
        pytest.param("alice", id="wrong_password"),
    ],
)
async def test_every_failed_login_pays_for_bcrypt(orch_ctx, monkeypatch, username):
    """Timing oracle: a rejection that skips bcrypt answers in microseconds
    instead of ~100 ms, which tells a caller the username does not exist.
    Counted rather than timed so the test cannot flake on a slow runner."""
    await _make_user()
    disabled = await users.create_user(CreateUserRequest(username="dis", password="pw"))
    await users.disable_user(disabled.id, True)
    calls = []
    real_verify = security.verify_password
    monkeypatch.setattr(security, "verify_password", lambda *a: calls.append(a) or real_verify(*a))

    with pytest.raises(Unauthorized):
        await auth.login(LoginRequest(username=username, password="nope"), secret=SECRET)
    assert len(calls) == 1


# design: designs/auth/login-rejections
async def test_disabled_user_cannot_login(orch_ctx):
    view = await users.create_user(CreateUserRequest(username="dis", password="pw"))
    await users.disable_user(view.id, True)
    with pytest.raises(Unauthorized):
        await auth.login(LoginRequest(username="dis", password="pw"), secret=SECRET)


# design: designs/auth/refresh-rotation
async def test_refresh_rotates_and_rejects_reuse(orch_ctx):
    await _make_user()
    pair = await auth.login(LoginRequest(username="alice", password="pw"), secret=SECRET)
    rotated = await auth.refresh(RefreshRequest(refresh_token=pair.refresh_token), secret=SECRET)
    assert rotated.refresh_token != pair.refresh_token
    with pytest.raises(Unauthorized):  # reuse of the old token
        await auth.refresh(RefreshRequest(refresh_token=pair.refresh_token), secret=SECRET)


# design: designs/auth/refresh-rotation
async def test_concurrent_refreshes_of_one_token_mint_one_pair(orch_ctx):
    """Two refreshes racing on the same token: one wins, the other is a 401.

    Both pass the active-row lookup before either rotates, so only the
    conditional rotation itself can decide the race.
    """
    await _make_user()
    pair = await auth.login(LoginRequest(username="alice", password="pw"), secret=SECRET)
    request = RefreshRequest(refresh_token=pair.refresh_token)

    outcomes = await asyncio.gather(
        auth.refresh(request, secret=SECRET), auth.refresh(request, secret=SECRET), return_exceptions=True
    )

    assert sum(isinstance(o, TokenPair) for o in outcomes) == 1
    assert sum(isinstance(o, Unauthorized) for o in outcomes) == 1


# design: designs/auth/change-own-password
async def test_change_password_swaps_the_credential(orch_ctx):
    view = await users.create_user(CreateUserRequest(username="pw_user", password="old"))
    await auth.change_password(view.id, ChangePasswordRequest(current_password="old", new_password="new"))

    with pytest.raises(Unauthorized):
        await auth.login(LoginRequest(username="pw_user", password="old"), secret=SECRET)
    assert await auth.login(LoginRequest(username="pw_user", password="new"), secret=SECRET)


# design: designs/auth/change-own-password
async def test_change_password_wrong_current_raises(orch_ctx):
    view = await users.create_user(CreateUserRequest(username="pw_bad", password="old"))
    with pytest.raises(Unauthorized):
        await auth.change_password(view.id, ChangePasswordRequest(current_password="guess", new_password="new"))


# design: designs/auth/session-revocation
async def test_change_password_revokes_existing_sessions(orch_ctx):
    """The reason the endpoint exists: a leaked refresh token must not survive
    the password change that was meant to shut it out."""
    view = await users.create_user(CreateUserRequest(username="pw_sessions", password="old"))
    pair = await auth.login(LoginRequest(username="pw_sessions", password="old"), secret=SECRET)

    await auth.change_password(view.id, ChangePasswordRequest(current_password="old", new_password="new"))

    with pytest.raises(Unauthorized):
        await auth.refresh(RefreshRequest(refresh_token=pair.refresh_token), secret=SECRET)


# design: designs/auth/logout-and-me
async def test_logout_revokes_refresh(orch_ctx):
    await _make_user()
    pair = await auth.login(LoginRequest(username="alice", password="pw"), secret=SECRET)
    await auth.logout(LogoutRequest(refresh_token=pair.refresh_token))
    with pytest.raises(Unauthorized):
        await auth.refresh(RefreshRequest(refresh_token=pair.refresh_token), secret=SECRET)
