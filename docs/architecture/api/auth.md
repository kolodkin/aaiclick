Auth
---

Wire contract for sessions, API tokens, users, invites, password reset and setup: `auth.py`, `api_tokens.py`, `users.py`, `invites.py`, `password_reset.py` and `setup.py` under `aaiclick/internal_api/`.

Roles, scopes and principal resolution: [Security Model](../security.md). No MCP tool manages users or tokens.

# Verbs

## Session

| CLI | Internal API                        | REST (under `/api/v0`)      | MCP tool | UI view |
|-----|-------------------------------------|-----------------------------|----------|---------|
| —   | `login(request)`                    | `POST /auth/login`          | —        | Login   |
| —   | `refresh(request)`                  | `POST /auth/refresh`        | —        | —       |
| —   | `logout(request)`                   | `POST /auth/logout`         | —        | Account |
| —   | `users.get_user(user_id)`           | `GET /auth/me`              | —        | Account |
| —   | `change_password(user_id, request)` | `PUT /auth/me/password`     | —        | Account |
| —   | `mfa_setup(user_id)`                | `POST /auth/me/mfa/setup`   | —        | Account |
| —   | `mfa_enable(user_id, request)`      | `POST /auth/me/mfa/enable`  | —        | Account |
| —   | `mfa_disable(user_id, request)`     | `POST /auth/me/mfa/disable` | —        | Account |

## API tokens

| CLI                                  | Internal API                      | REST (under `/api/v0`)           | MCP tool | UI view |
|--------------------------------------|-----------------------------------|----------------------------------|----------|---------|
| `token list <username>`              | `list_tokens(user_id)`            | `GET /auth/tokens`               | —        | Account |
| `token create <username>`            | `create_token(user_id, request)`  | `POST /auth/tokens`              | —        | Account |
| `token revoke <username> <token_id>` | `revoke_token(user_id, token_id)` | `DELETE /auth/tokens/{token_id}` | —        | Account |

- REST acts on the caller's own tokens; the CLI names the owner by `<username>`.

## Users

| CLI                                | Internal API                      | REST (under `/api/v0`)            | MCP tool | UI view |
|------------------------------------|-----------------------------------|-----------------------------------|----------|---------|
| `user list`                        | `list_users(filter)`              | `GET /users`                      | —        | Admin   |
| `user create <username>`           | `create_user(request)`            | `POST /users`                     | —        | Admin   |
| —                                  | `get_user(user_id)`               | `GET /users/{user_id}`            | —        | —       |
| `user set-email <user_id> <email>` | `set_email(user_id, email)`       | `PUT /users/{user_id}/email`      | —        | Admin   |
| `user set-role <user_id> <role>`   | `set_role(user_id, role)`         | `PUT /users/{user_id}/role`       | —        | Admin   |
| `user passwd <user_id>`            | `set_password(user_id, password)` | `PUT /users/{user_id}/password`   | —        | Admin   |
| `user disable <user_id>`           | `disable_user(user_id, True)`     | `POST /users/{user_id}/disable`   | —        | Admin   |
| `user enable <user_id>`            | `disable_user(user_id, False)`    | `POST /users/{user_id}/enable`    | —        | Admin   |
| `user reset-mfa <user_id>`         | `reset_mfa(user_id)`              | `POST /users/{user_id}/mfa/reset` | —        | Admin   |

## Invites and password reset

| CLI                         | Internal API                          | REST (under `/api/v0`)                 | MCP tool | UI view    |
|-----------------------------|---------------------------------------|----------------------------------------|----------|------------|
| `user invite <username>`    | `invites.invite(inviter_id, request)` | `POST /invites`                        | —        | Admin      |
| `user reset-link <user_id>` | `password_reset.create(user_id)`      | `POST /users/{user_id}/password-reset` | —        | Admin      |
| —                           | `password_reset.redeem(request)`      | `POST /auth/password-reset`            | —        | Reset page |

## Setup

| CLI       | Internal API                | REST (under `/api/v0`) | MCP tool  | UI view |
|-----------|-----------------------------|------------------------|-----------|---------|
| `setup`   | `setup(force)`              | —                      | `setup`   | —       |
| `migrate` | `migrate(action, revision)` | —                      | `migrate` | —       |

- Setup has no REST route: the server cannot serve before its databases exist.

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

| Error          | Raised by                        |
|----------------|----------------------------------|
| `Unauthorized` | `auth`, `password_reset`         |
| `MfaRequired`  | `auth`                           |
| `Forbidden`    | `invites`                        |
| `NotFound`     | `users`, `api_tokens`, `invites` |
| `Conflict`     | `auth`, `users`                  |
| `Invalid`      | `auth`, `api_tokens`, `setup`    |

Shapes, pagination and the error-to-status mapping: [Contracts](../contracts.md).

# See Also

- User guide: [Access](../../user_guide/access.md)
- Architecture: [Security Model](../security.md)
- Design: [Auth](../../designs/auth.md)
