Auth
---

Wire contract for sessions, API tokens, users, invites, password reset and setup: `auth.py`, `api_tokens.py`, `users.py`, `invites.py`, `password_reset.py` and `setup.py` under `aaiclick/internal_api/`.

Roles, scopes and principal resolution: [Security Model](../security.md). No MCP tool manages users or tokens.

# Verbs

## Session

| CLI | Internal API                        | REST (under `/api/v0`)      | MCP tool | UI view         |
|-----|-------------------------------------|-----------------------------|----------|-----------------|
| —   | `login(request)`                    | `POST /auth/login`          | —        | Login           |
| —   | `refresh(request)`                  | `POST /auth/refresh`        | —        | session renewal |
| —   | `logout(request)`                   | `POST /auth/logout`         | —        | header sign-out |
| —   | `users.get_user(user_id)`           | `GET /auth/me`              | —        | app start       |
| —   | `change_password(user_id, request)` | `PUT /auth/me/password`     | —        | `@account`      |
| —   | `mfa_setup(user_id)`                | `POST /auth/me/mfa/setup`   | —        | `@account`      |
| —   | `mfa_enable(user_id, request)`      | `POST /auth/me/mfa/enable`  | —        | `@account`      |
| —   | `mfa_disable(user_id, request)`     | `POST /auth/me/mfa/disable` | —        | `@account`      |

## API tokens

| CLI                                  | Internal API                      | REST (under `/api/v0`)           | MCP tool | UI view   |
|--------------------------------------|-----------------------------------|----------------------------------|----------|-----------|
| `token list <username>`              | `list_tokens(user_id)`            | `GET /auth/tokens`               | —        | `@tokens` |
| `token create <username>`            | `create_token(user_id, request)`  | `POST /auth/tokens`              | —        | `@tokens` |
| `token revoke <username> <token_id>` | `revoke_token(user_id, token_id)` | `DELETE /auth/tokens/{token_id}` | —        | `@tokens` |

- REST acts on the caller's own tokens and needs a session: an API token cannot mint or revoke tokens (403), and local mode has no user (422). The CLI names the owner by `<username>`.

## Users

| CLI                                | Internal API                      | REST (under `/api/v0`)            | MCP tool | UI view  |
|------------------------------------|-----------------------------------|-----------------------------------|----------|----------|
| `user list`                        | `list_users(filter)`              | `GET /users`                      | —        | `@users` |
| `user create <username>`           | `create_user(request)`            | `POST /users`                     | —        | `@users` |
| —                                  | `get_user(user_id)`               | `GET /users/{user_id}`            | —        | —        |
| `user set-email <user_id> <email>` | `set_email(user_id, email)`       | `PUT /users/{user_id}/email`      | —        | `@users` |
| `user set-role <user_id> <role>`   | `set_role(user_id, role)`         | `PUT /users/{user_id}/role`       | —        | `@users` |
| `user passwd <user_id>`            | `set_password(user_id, password)` | `PUT /users/{user_id}/password`   | —        | `@users` |
| `user disable <user_id>`           | `disable_user(user_id, True)`     | `POST /users/{user_id}/disable`   | —        | `@users` |
| `user enable <user_id>`            | `disable_user(user_id, False)`    | `POST /users/{user_id}/enable`    | —        | `@users` |
| `user reset-mfa <user_id>`         | `reset_mfa(user_id)`              | `POST /users/{user_id}/mfa/reset` | —        | `@users` |

## Invites and password reset

| CLI                         | Internal API                          | REST (under `/api/v0`)                 | MCP tool | UI view         |
|-----------------------------|---------------------------------------|----------------------------------------|----------|-----------------|
| `user invite <username>`    | `invites.invite(inviter_id, request)` | `POST /invites`                        | —        | `@invite`       |
| `user reset-link <user_id>` | `password_reset.create(user_id)`      | `POST /users/{user_id}/password-reset` | —        | `@users`        |
| —                           | `password_reset.redeem(request)`      | `POST /auth/password-reset`            | —        | `reset <token>` |

## Setup

| CLI       | Internal API                | REST (under `/api/v0`) | MCP tool  | UI view |
|-----------|-----------------------------|------------------------|-----------|---------|
| `setup`   | `setup(force)`              | —                      | `setup`   | —       |
| `migrate` | `migrate(action, revision)` | —                      | `migrate` | —       |

- Setup and migrate have no REST route; a running server exposes them as admin MCP tools.

# View Models

| Models                                                                                                       | Defined in                     |
|--------------------------------------------------------------------------------------------------------------|--------------------------------|
| `LoginRequest`, `RefreshRequest`, `LogoutRequest`, `TokenPair`, `MeView`, `ChangePasswordRequest`            | `aaiclick/auth/view_models.py` |
| `MfaSetupView`, `MfaEnableRequest`, `MfaDisableRequest`                                                      | `aaiclick/auth/view_models.py` |
| `ApiTokenView`, `ApiTokenCreated`, `CreateApiTokenRequest`                                                   | `aaiclick/auth/view_models.py` |
| `UserView`, `UserListFilter`, `CreateUserRequest`, `SetEmailRequest`, `SetRoleRequest`, `SetPasswordRequest` | `aaiclick/auth/view_models.py` |
| `InviteUserRequest`, `InviteView`, `PasswordResetLinkView`, `PasswordResetRedeem`                            | `aaiclick/auth/view_models.py` |
| `SetupResult`, `MigrationResult`, `Page`                                                                     | `aaiclick/view_models.py`      |

# Errors

| Error          | Raised by                                          |
|----------------|----------------------------------------------------|
| `Unauthorized` | `auth`, `password_reset`                           |
| `MfaRequired`  | `auth`                                             |
| `Forbidden`    | `invites`                                          |
| `NotFound`     | `users`, `api_tokens`, `invites`, `password_reset` |
| `Conflict`     | `auth`, `users`, `invites`                         |
| `Invalid`      | `auth`, `api_tokens`, `setup`                      |

Shapes, pagination and the error-to-status mapping: [Contracts](../contracts.md).

# See Also

- User guide: [Access](../../user_guide/access.md)
- Architecture: [Security Model](../security.md)
- Design: [Auth](../../designs/auth.md)
