"""Internal API for user administration (admin-only at the HTTP layer)."""

from __future__ import annotations

import asyncio
from uuid import UUID

from sqlmodel import col

from aaiclick.auth import security, store
from aaiclick.auth.models import Role, User
from aaiclick.auth.view_models import CreateUserRequest, UserListFilter, UserView
from aaiclick.view_models import Page

from .errors import Conflict, NotFound
from .pagination import paginate


async def _hash(password: str) -> str:
    """bcrypt on a worker thread — it costs ~100 ms and must not stall the loop."""
    return await asyncio.to_thread(security.hash_password, password)


def _to_view(user: User) -> UserView:
    return UserView(
        id=user.id,
        username=user.username,
        role=user.role,
        disabled=user.disabled,
        email=user.email,
        mfa_enabled=user.mfa_enabled,
        has_password=user.password_hash is not None,
        created_at=user.created_at,
    )


async def create_user(request: CreateUserRequest) -> UserView:
    try:
        user = await store.create_user(
            username=request.username,
            password_hash=await _hash(request.password) if request.password is not None else None,
            role=request.role,
            email=request.email,
        )
    except store.UsernameTaken as exc:
        raise Conflict(str(exc)) from exc
    return _to_view(user)


async def list_users(filter: UserListFilter | None = None) -> Page[UserView]:
    filter = filter or UserListFilter()
    page = await paginate(User, order_by=col(User.username).asc(), limit=filter.limit, offset=filter.offset)
    return Page[UserView](items=[_to_view(u) for u in page.rows], total=page.total)


async def get_user(user_id: UUID) -> UserView:
    user = await store.get_user_by_id(user_id)
    if user is None:
        raise NotFound(f"user {user_id} not found")
    return _to_view(user)


async def set_role(user_id: UUID, role: Role) -> UserView:
    """Change a user's role and end their sessions, so a demotion cannot be
    outlived by a refresh token still minting the old claim."""
    try:
        user = await store.set_role(user_id, role)
    except store.UserNotFound as exc:
        raise NotFound(str(exc)) from exc
    await store.revoke_all_for_user(user_id)
    return _to_view(user)


async def disable_user(user_id: UUID, disabled: bool = True) -> UserView:
    try:
        user = await store.set_disabled(user_id, disabled)
    except store.UserNotFound as exc:
        raise NotFound(str(exc)) from exc
    if disabled:
        await store.revoke_all_for_user(user_id)
    return _to_view(user)


async def set_password(user_id: UUID, password: str) -> UserView:
    """Admin password reset — also ends the user's sessions and voids their
    outstanding reset links, so resetting a suspected-compromised account
    actually locks the other party out."""
    try:
        user = await store.set_password_hash(user_id, await _hash(password))
    except store.UserNotFound as exc:
        raise NotFound(str(exc)) from exc
    await store.revoke_all_for_user(user_id)
    await store.void_password_resets(user_id)
    return _to_view(user)


async def set_email(user_id: UUID, email: str | None) -> UserView:
    try:
        user = await store.set_email(user_id, email)
    except store.UserNotFound as exc:
        raise NotFound(str(exc)) from exc
    return _to_view(user)


async def reset_mfa(user_id: UUID) -> UserView:
    """Admin recovery for a lost authenticator: clear the secret and flag,
    and end the user's sessions so the account is re-verified on next login."""
    try:
        user = await store.set_totp(user_id, totp_secret=None, mfa_enabled=False)
    except store.UserNotFound as exc:
        raise NotFound(str(exc)) from exc
    await store.revoke_all_for_user(user_id)
    return _to_view(user)
