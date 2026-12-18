Auth
---

Wire contract for sessions, API tokens, users, invites, password reset, setup and the audit log: `auth.py`, `api_tokens.py`, `users.py`, `invites.py`, `password_reset.py`, `setup.py` and `audit.py` under `aaiclick/internal_api/`.

Roles, scopes and principal resolution: [Security Model](../security.md). No MCP tool manages users or tokens.

# Verbs

<!-- req: verbs -->
Every REST route, MCP tool and CLI command of the subject has one row.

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

- REST acts on the caller's own tokens; the CLI names the owner by `<username>`. Token, user and invite routes are session-only: [Auth — Invites](../../designs/auth.md#invites).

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

## Audit log

| CLI          | Internal API         | REST (under `/api/v0`) | MCP tool | UI view  |
|--------------|----------------------|------------------------|----------|----------|
| `audit list` | `list_audit(filter)` | `GET /audit`           | —        | `@audit` |

- No verb writes entries: [Auth — Audit Log](../../designs/auth.md#audit-log).

# See Also

- User guide: [Access](../../user_guide/access.md)
- Architecture: [Security Model](../security.md)
- Design: [Auth](../../designs/auth.md)
- Shared rules: [Contracts](../contracts.md)
