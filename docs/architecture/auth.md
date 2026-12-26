Auth and Security
---

Who may do what, and where secrets live. aaiclick authenticates its HTTP
surfaces (REST + MCP) with username/password users and role-based access
control. The browser SPA and programmatic HTTP / MCP clients share one login
flow; the CLI runs `internal_api` in-process and never crosses the HTTP auth
layer.

# Scope

- **Users**: username + password in the orchestration SQL database, one role
  each.
- **Roles**: `viewer`, `member` or `admin`, held on `users.role`. No
  per-resource ACLs or custom roles. Every gate compares **scopes**, never
  roles — `ROLE_SCOPES` is the bridge.
- **Sessions**: password login → short-lived access JWT + rotating refresh
  token. One credential header everywhere: `Authorization: Bearer <access-jwt>`.
- **API tokens**: user-minted, named, optionally expiring bearer tokens on an
  ordered `read` < `write` < `admin` ladder, for unattended CLI / SDK / MCP
  clients — see [API Tokens](#api-tokens).
- **Mode-derived enforcement**: a hardcoded convention, not a flag —
  **disabled in local mode** (single-process chdb + SQLite; open, zero-config)
  and **enforced in distributed mode**. <!-- req: auth, config, mode: a login is needed in distributed mode and not in local mode -->
- **Optional hardening**, each configuration-driven: TOTP multi-factor auth, a
  password-reset flow, a per-request audit log.

# Configuration

The variables that tune distributed mode, and what a user sees:
[Access — Configuration](../user_guide/access.md#configuration).

The lifespan applies the mode at startup: distributed mode calls
`require_jwt_secret()` and `require_no_placeholder_credentials()` and refuses to
start without a real secret; local mode allows every request and
`warn_if_open()` logs one `WARNING`. <!-- req: auth, config, mode, warning: a local server warns once that it is open to everyone -->

# Module Layout

| Package                  | Holds                                                                                                                                   |
|--------------------------|-----------------------------------------------------------------------------------------------------------------------------------------|
| `aaiclick/auth/`         | Tables + literals, env getters, raw DB store, view models; bcrypt / JWT / token format / TOTP as pure functions (no DB, no contextvars) |
| `aaiclick/audit/`        | `audit_log` table, insert + paged query                                                                                                 |
| `aaiclick/internal_api/` | Login, refresh, MFA, password reset, API tokens, users, invites, audit listing                                                          |
| `aaiclick/server/`       | Principal resolution (JWT + API token), RBAC dependencies, `/mcp` principal and per-tool RBAC middleware, audit middleware, routers     |
| `aaiclick/__main__.py`   | `aaiclick user\|token\|audit` commands                                                                                                  |

Business logic is transport-agnostic in `internal_api` / `auth`, running inside
`orch_context` and reading the SQL session via the contextvar getter. `server/`
owns JWT and transport.

# Data Model

**Implementation**: `aaiclick/auth/models.py`

IDs are snowflake `BigInteger` PKs. `role` (the one `Role` literal) and `scope`
are plain `String` columns typed with `Literal`s and validated in code (no DB
CHECK — see CLAUDE.md, "Prefer Literal"), so widening a set is a one-line code
change, not a constraint migration. `audit_log` lives in `aaiclick/audit/` — see
[Audit Log](#audit-log).

## `users`

| Column           | Type                        | Notes                                                       |
|------------------|-----------------------------|-------------------------------------------------------------|
| `id`             | `BigInteger` PK (snowflake) |                                                             |
| `username`       | `String`, unique, indexed   | Login identifier                                            |
| `password_hash`  | `String \| None`            | bcrypt; `None` → password login impossible until a reset    |
| `role`           | `String`, default `viewer`  | `Role` literal; `admin` runs the installation               |
| `disabled`       | `Boolean`, default `false`  | Disabled → cannot log in                                    |
| `email`          | `String \| None`            | Contact address                                             |
| `totp_secret`    | `String \| None`            | Base32 TOTP seed; set by MFA setup, live once `mfa_enabled` |
| `mfa_enabled`    | `Boolean`, default `false`  | Login demands a TOTP code                                   |
| `totp_last_step` | `BigInteger \| None`        | Time step of the last accepted code; refuses replays        |
| `failed_logins`  | `Integer`, default `0`      | Consecutive failed passwords or codes; reset on success     |
| `locked_until`   | `datetime \| None`          | Login refused until then                                    |
| `created_at`     | `datetime` (`utc_now`)      |                                                             |

## `refresh_tokens`

| Column       | Type                                  | Notes                                |
|--------------|---------------------------------------|--------------------------------------|
| `id`         | `BigInteger` PK (snowflake)           |                                      |
| `user_id`    | `BigInteger` FK → `users.id`, indexed |                                      |
| `token_hash` | `String`, unique, indexed             | `sha256(secret)`                     |
| `expires_at` | `datetime`                            |                                      |
| `rotated_at` | `datetime \| None`                    | Set when consumed by `/auth/refresh` |
| `revoked_at` | `datetime \| None`                    | Set on logout                        |

## `api_tokens`

| Column         | Type                                  | Notes                                                            |
|----------------|---------------------------------------|------------------------------------------------------------------|
| `id`           | `BigInteger` PK (snowflake)           |                                                                  |
| `user_id`      | `BigInteger` FK → `users.id`, indexed |                                                                  |
| `name`         | `String`                              | Free-text label (`"ci-deploy"`)                                  |
| `prefix`       | `String`                              | First 12 chars of the secret, for display                        |
| `token_hash`   | `String`, unique, indexed             | `sha256(secret)`                                                 |
| `scope`        | `String`                              | `ScopeLevel` literal — see [Roles](#roles)            |
| `expires_at`   | `datetime \| None`                    | `None` → never expires                                           |
| `last_used_at` | `datetime \| None`                    | Refreshed at most once a minute                                  |
| `revoked_at`   | `datetime \| None`                    |                                                                  |
| `created_at`   | `datetime` (`utc_now`)                |                                                                  |

## `password_reset_tokens`

| Column        | Type                                  | Notes                                      |
|---------------|---------------------------------------|--------------------------------------------|
| `id`          | `BigInteger` PK (snowflake)           |                                            |
| `user_id`     | `BigInteger` FK → `users.id`, indexed |                                            |
| `token_hash`  | `String`, unique, indexed             | `sha256(secret)`                           |
| `expires_at`  | `datetime`                            | `AAICLICK_PASSWORD_RESET_TTL`, default 1 h |
| `consumed_at` | `datetime \| None`                    | Single use                                 |

# Principal Resolution & RBAC

**Implementation**: `aaiclick/server/auth.py`

`require_principal` reads the credential with `HTTPBearer(auto_error=False)` —
registering the `/docs` **Authorize** box, while a missing credential still
yields the `Problem` envelope rather than FastAPI's bare `HTTPException` — and
resolves a `Principal {user_id, role, scope, kind}`:

- **Auth disabled** → the synthetic admin; all routes open.
- **API token** (bearer starting `aaic_`) → looked up by hash; must be
  unrevoked, unexpired, and owned by an enabled user. The owner's *current*
  `role` is read on every request, so revocation and demotion bind instantly
  for tokens. `kind == "token"`, `scope` is the token's.
- **Valid access JWT** (`type="access"`, valid signature + `exp`) → `sub` and
  `role` are trusted for the token's lifetime, so disable / demote takes full
  effect only within one access-TTL (see
  [Session revocation](#session-revocation)). `kind == "session"`, `scope is
  None` — a session is unscoped, so its ceiling is its role.
- **Otherwise** → `401` with `WWW-Authenticate: Bearer`.

The resolved principal is stored on `request.state` so the audit middleware can
attribute the request afterwards. `require_principal` only authenticates: the
HTTP method says nothing about scope — `POST /viewer/query` and a dashboard run
are reads, open to a `read` token.

The guard a route declares is the one scope gate: `require_write` for a
member's mutations (dashboards), `require_admin` for everything else that mutates or
administers — jobs, objects, tasks, users, workers, audit. A test in
`aaiclick/server/test_app.py` fails any non-safe route without a guard.

# Roles

**Implementation**: `aaiclick/auth/models.py`

What each role may do: [Access — Roles](../user_guide/access.md#roles).

Authority is a property of the user: one `users.role` column, bridged to a
scope level by `ROLE_SCOPES` (`viewer` → `read`, `member` → `write`, `admin` →
`admin`). <!-- req: auth, role, scope: each role stands for one scope --> Every principal — session or token — is checked against that level;
a token's level is the lower of its own scope and its owner's current role.

The levels are ordered; each admits itself and everything below, <!-- req: auth, role, scope, ladder: a scope admits itself and the scopes below it --> and each
mirrors one REST guard:

| Level   | Admits, plus everything below                                                                                      | REST guard                |
|---------|--------------------------------------------------------------------------------------------------------------------|---------------------------|
| `read`  | every read, including `POST /viewer/query` and dashboard runs                                                      | `require_principal` alone |
| `write` | dashboard saves and deletes                                                                                        | `require_write`           |
| `admin` | everything else — run / cancel jobs, register, clear tasks, delete / purge objects, users, workers, setup, migrate | `require_admin`           |

Local mode has no credential, so a synthetic admin stands in: `role="admin"`
with `user_id=None`. That is why account routes needing a real user row answer
`422` there.

# Auth Mechanics

Passwords are hashed with `bcrypt`; access JWTs are signed HS256 with
`AAICLICK_JWT_SECRET`.

## Login → token pair

`POST /api/v0/auth/login` `{username, password}` → `200 TokenPair`:

```json
{ "access_token": "<jwt>", "refresh_token": "<opaque>", "token_type": "bearer",
  "expires_in": 1800 }
```

- The user must exist, be enabled, have a password, and the password must
  match. Otherwise `401` (`code="unauthorized"`) <!-- req: auth, session, sign in, refused: a sign-in needs an existing, enabled user and the right password --> — no user-enumeration
  distinction in body or timing: every rejection runs bcrypt, against a dummy
  hash when there is no real one. <!-- req: auth, session, sign in, refused, same time: a refused sign-in takes as long for an unknown user as for a wrong password -->
- With MFA enabled, the request must also carry a valid `totp_code`; a correct
  password without one answers `401` `code="mfa_required"` so the client can
  prompt and retry — see [Multi-Factor Auth](#multi-factor-auth).
- Five failed passwords or codes in a row — at login, password change or MFA
  changes — lock the account for 15 minutes, so neither can be brute-forced. <!-- req: auth, session, lock: five wrong passwords or codes in a row lock the account --> A
  locked login gets the same `401` "invalid username or password" as a wrong
  one, so a lock does not confirm the account exists. Success resets the count. <!-- req: auth, session, lock, count reset: a successful sign-in resets the count of wrong ones -->
- Access JWT claims: `sub=<user_id>`, `role`, `exp`, `type="access"`. <!-- req: auth, session, sign in, role: an access token carries the role of its user -->
- Refresh token: a random opaque secret; only its `sha256` is stored.

## Refresh (rotation)

`POST /api/v0/auth/refresh` `{refresh_token}` → new `TokenPair`. The row is
looked up by hash and rejected if missing / expired / rotated / revoked. On
success the old row is stamped `rotated_at` and a fresh token is issued,
re-reading the owner's current `role` and `disabled`. Reusing a rotated token is
`401`. The stamp is a conditional `UPDATE` (`rotated_at IS NULL AND revoked_at
IS NULL`), so two refreshes racing on one token mint one pair; the loser gets
`401`. <!-- req: auth, session, renew, once: a refresh token works once, also when two requests use it at the same time -->

## Logout

`POST /api/v0/auth/logout` `{refresh_token}` revokes that refresh row. <!-- req: auth, session, sign out: signing out ends the session --> Access
JWTs are stateless and expire on their own (≤ 30 min). `GET /api/v0/auth/me`
returns `MeView {id, username, role, mfa_enabled}` for the current principal.

## Change own password

`PUT /api/v0/auth/me/password` `{current_password, new_password}` → `204`. Open
to **any** role — `/users` is admin-only, so otherwise a viewer could never
rotate their own credential. `current_password` is required so a stolen access
token alone cannot seize the account; a mismatch is `401`. Local mode has no
real user (see [Roles](#roles)), so the route answers `422` there.

## Session revocation

Every still-active refresh row of a user is stamped `revoked_at` on role change,
disable, admin password reset and self-service password change <!-- req: auth, session, ended: a new role, a new password or disabling a user ends all their sessions --> — a demotion
must not be outlived by a refresh token still minting the old claims, and
someone changing their password after a suspected leak needs the other party's
token dead.

!!! note "Revocation binds at the refresh boundary, not instantly"
    Access JWTs are verified by signature alone — no DB read — so a revoked
    user keeps their existing access token until it expires (≤ 30 min by
    default). <!-- req: auth, session, ended, access token: an access token of an ended session works until it expires --> Revocation closes the renewal chain; it does not claw back the
    token in flight. Immediate cutoff would mean a per-request DB lookup or a
    denylist, trading away that statelessness on every read. Tighten
    `AAICLICK_JWT_ACCESS_TTL` if the window matters more than refresh chatter.

# API Tokens

**Implementation**: `aaiclick/internal_api/api_tokens.py`

What a user does with tokens, and the rules they follow:
[Access — API tokens](../user_guide/access.md#api-tokens). The scope ladder:
[Roles](#roles).

- **Storage**: only `sha256(secret)` is stored. <!-- req: auth, token, stored hash: only the hash of a token is stored --> The `aaic_` prefix (then 43
  URL-safe random characters) lets the resolver route the credential without a
  JWT parse attempt, and lets secret scanners recognise it.
- **Expiry**: an aware `expires_at` is normalized to naive UTC; <!-- req: auth, token, expiry, time zone: an expiry time may have any time zone --> `None` never expires.
- **MFA**: not applied to tokens — that is the point of them. Minting one
  requires a session, which MFA already protected.

A mint above `ROLE_SCOPES[caller's role]` answers `422` naming the caller's own level.

| Route                      | Guard   | Purpose                                                                  |
|----------------------------|---------|--------------------------------------------------------------------------|
| `GET /auth/tokens`         | session | The caller's tokens (`ApiTokenView`, no secret)                          |
| `POST /auth/tokens`        | session | `{name, scope, expires_at}` → `ApiTokenCreated` (includes `token`, once) |
| `DELETE /auth/tokens/{id}` | session | Revoke (`204`; another user's token is `404`) <!-- req: auth, token, others: you cannot revoke a token of another user --> |

# MCP Surface

**Implementation**: `aaiclick/server/mcp_rbac.py`

With auth enabled, `/mcp` takes **API tokens only** <!-- req: mcp, connect, token, api token: an agent connects with an API token --> — a session JWT there is
`401`. <!-- req: mcp, connect, token, no session: a web session does not work on /mcp --> The surface is for unattended clients, an API token is their credential,
and the restriction gives every MCP principal a real level to gate on. Each
tool's tag *is* the level it needs on [the scope ladder](#roles), and
`tools/list` only shows what the caller may call.

| Tag     | Needs                    | Tools                                                                                                                                                                                                                                                                                                                   |
|---------|--------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `read`  | `read`; any user         | `list_jobs`, `get_job`, `job_stats`, `list_registered_jobs`, `list_tasks`, `get_task`, `get_task_logs`, `list_execution_workers`, `list_objects`, `get_object`, `lineage_graph`, `lineage_nodes`, `lineage_query`, `lineage_schema`, `query_object`, `list_dashboards`, `get_dashboard`, `run_dashboard`, `run_queries` <!-- req: mcp, tools, scope, one tag: every tool has exactly one of the three scope tags --> |
| `write` | `write`; member or admin | `save_dashboard`, `delete_dashboard`                                                                                                                                                                                                                                                                                    |
| `admin` | `admin`; admin           | `cancel_job`, `run_job`, `register_job`, `enable_job`, `disable_job`, `unregister_job`, `clear_task`, `delete_object`, `purge_objects`, `setup`, `migrate`                                                                                                                                                              |

A tool's required level is its highest tag, so a mistagged tool fails closed
rather than open. <!-- req: mcp, tools, scope, highest tag: a tool with two scope tags needs the higher one -->

FastAPI's `Depends` does not reach mounted sub-apps, so the mount is wrapped in
an ASGI middleware that checks the credential is an API token, resolves the
principal, rejects anonymous calls with a `401` `Problem`, and stores the
principal on the ASGI scope. A FastMCP middleware then runs on every
`tools/call` and `tools/list`, reads the principal from the current HTTP
request and applies the table above. Denials surface as tool errors.

In local mode and for in-process clients (`fastmcp.Client(mcp)`, no HTTP
request) the synthetic admin applies and every tool is open.

# CLI & Admin Bootstrap

The `user` / `token` / `audit` CLI verbs are thin in-process renderers over `internal_api.users`, `internal_api.api_tokens` and `aaiclick.audit`, admin-equivalent. Commands and the startup seed: [Access — Admin bootstrap](../user_guide/access.md#admin-bootstrap).

# SPA

- The API client attaches `Authorization: Bearer <access>`; on `401` it tries
  `/auth/refresh` once and retries, else clears the session and drops back to
  **Login**. Single chokepoint.
- The access token is held in memory; the refresh token in `localStorage`.
- The auth provider bootstraps from `/auth/me` and gates rendering on the
  session. With auth disabled `/auth/me` returns the synthetic admin, so no
  login wall appears.
- Login asks for a TOTP code after a `mfa_required` answer and links to the
  forgot-password form.
- Admin-only actions (run / cancel / register / enable-toggle, and the
  navigation buttons into those flows) render **disabled with a tooltip** for
  viewers rather than hidden — a greyed-out control shows the action exists and
  why it is unavailable, where hiding it reads as a missing feature.
  Presentation only; `require_admin` is still the enforcement.
- Account and admin views are listed in [Access — Account pages](../user_guide/access.md#account-pages).

# Multi-Factor Auth

**Implementation**: `aaiclick/auth/security.py`

TOTP (RFC 6238: SHA-1, 30 s step, 6 digits, ±1 step drift) on the standard
library — no new dependency. <!-- req: auth, mfa, codes: codes follow RFC 6238 and may be one step early or late --> Any authenticator app works from the `otpauth://`
URI or the base32 secret.

| Route                        | Guard   | Purpose                                                          |
|------------------------------|---------|------------------------------------------------------------------|
| `POST /auth/me/mfa/setup`    | session | Generate a pending secret → `MfaSetupView {secret, otpauth_uri}` <!-- req: auth, mfa, setup: MFA is off until the first code is confirmed --> |
| `POST /auth/me/mfa/enable`   | session | `{code}` — verify against the pending secret, set `mfa_enabled` <!-- req: auth, mfa, setup, order: MFA cannot be set up twice, or confirmed before it is set up --> |
| `POST /auth/me/mfa/disable`  | session | `{password, code}` — both factors required to turn it off        |
| `POST /users/{id}/mfa/reset` | admin   | Clear the secret and flag (lost-device recovery)                 |

Login with `mfa_enabled`: `{username, password}` alone → `401`
`code="mfa_required"`; a wrong password or `totp_code` → plain `401`. <!-- req: auth, mfa, sign in, wrong password: a sign-in with a wrong password does not say that MFA is on --> Each code admits once:
an accepted code's time step is claimed in `totp_last_step` (conditional update,
so racing logins cannot both win), and a code at or before it is refused —
including the code that just confirmed enrollment. Enabling MFA revokes the
user's other refresh tokens so every open session re-authenticates with the
second factor. <!-- req: auth, mfa, sessions: turning MFA on ends the user's open sessions --> There are no recovery codes: the admin reset is the recovery
path, matching the CLI-first admin model.

# Password Reset

**Implementation**: `aaiclick/internal_api/password_reset.py`

A reset token is a one-time secret bound to a user with a short TTL
(`AAICLICK_PASSWORD_RESET_TTL`). Consuming it sets the password and revokes the
user's sessions, like an admin reset. Any other password change voids the
links that are still open. <!-- req: auth, reset, link, void: a password change makes older reset links useless -->

- **Mint**: `POST /users/{id}/password-reset` (admin) →
  `PasswordResetLinkView {token, expires_at, url}`; the operator hands the link
  over out of band. CLI: `aaiclick user reset-link <user_id>`.
- **Redeem**: `POST /auth/password-reset {token, new_password}` (public) →
  `204`, or `401` for an unknown / expired / consumed token. <!-- req: auth, reset, public: a user redeems a reset link without signing in, and an unknown token gets 401 -->

The link is `AAICLICK_PUBLIC_URL/?p=reset%20<token>`, which the SPA routes to
the new-password form; without that variable only the raw `token` is returned. <!-- req: auth, reset, link, public url: the link is a full address only when AAICLICK_PUBLIC_URL is set -->

There is no self-service "email me a link" flow — mail delivery is not
implemented (`docs/future.md`). The SPA's **Forgot password?** link
tells the user to ask an administrator.

## Invites

**Implementation**: `aaiclick/internal_api/invites.py`

Onboarding is a reset link by another name: `POST /invites` → `InviteView {user,
link}` creates the user with no password, grants their role and mints their
link in one call. The account grants nothing until the link is redeemed, since
login refuses any user whose `password_hash` is `None` — an unredeemed invite is
inert, not an open door.

Only an admin may invite, <!-- req: auth, invite, admin only: only an admin may invite --> and may grant any role; <!-- req: auth, invite, any role: an admin may invite a user with any role --> anyone else is `403`.
Inviting needs a **session** (`require_session`), so an API token cannot mint
one. An account is exactly the permanent foothold a leaked token must not be
able to create for itself — the same reason token management and every `/users`
route are session-only.

The in-process `user invite` CLI is admin-equivalent and caps against nothing. <!-- req: auth, invite, cli: the CLI may invite a user with any role -->

!!! note "Its own module and its own router"
    `password_reset` already imports `users`, so composing the two there would
    close an import cycle — `invites` imports both instead. The router is
    separate because `/users` takes `orch_scope` and the admin guard at the
    router level, while an invite only needs a session.

# Audit Log

**Implementation**: `aaiclick/audit/`

Who called what, when — one row per HTTP request under `/api/v0/` or `/mcp`,
written by an ASGI middleware after the response is produced. `/health`, docs
and static assets are never logged. <!-- req: auth, audit, paths: only API and MCP requests are recorded -->

The path filter runs *before* the middleware opens the request's SQL context,
which also excludes the SSE stream (`GET /api/v0/events`,
`docs/architecture/frontend.md`): a row written when a client disconnects would say
nothing, and wrapping the stream would pin one SQL engine open for the life of
every open browser tab.

| Column        | Type                        | Notes                                                                               |
|---------------|-----------------------------|-------------------------------------------------------------------------------------|
| `id`          | `BigInteger` PK (snowflake) |                                                                                     |
| `at`          | `datetime`                  | Request start                                                                       |
| `user_id`     | `BigInteger \| None`        | `None` for anonymous / local-mode calls                                             |
| `username`    | `String \| None`            | Denormalised so rows outlive user deletion; the attempted username on `/auth/login` <!-- req: auth, audit, who: each record names the user, also for a failed sign-in --> |
| `auth_kind`   | `String`                    | `AuthKind` literal: `none` / `session` / `token`                                    |
| `method`      | `String`                    |                                                                                     |
| `path`        | `String`                    |                                                                                     |
| `action`      | `String \| None`            | MCP tool name for `/mcp` calls                                                      |
| `status`      | `Integer`                   | HTTP status                                                                         |
| `duration_ms` | `Integer`                   |                                                                                     |
| `client_ip`   | `String \| None`            |                                                                                     |

`AAICLICK_AUDIT_LOG` selects the policy: `writes` (default) records every
non-safe method plus every `/mcp` tool call; `all` also records reads (the SPA
polls every 2 s, so expect volume); `off` disables the middleware. <!-- req: auth, audit, policy: AAICLICK_AUDIT_LOG decides whether changes, everything or nothing is recorded -->
Insert failures are logged and never fail the request. <!-- req: auth, audit, insert fails: a request succeeds also when its audit record cannot be written -->

The principal comes from `request.state` (set by `require_principal` and the
`/mcp` mount middleware); the login route stamps the attempted username so
failed logins are attributable. `GET /audit` (admin) <!-- req: auth, audit, admin only: only an admin can read the audit log --> pages the table
newest-first with `user_id`, `path` prefix, `method` and `since` filters; <!-- req: auth, audit, list: the audit log is listed newest first, with filters -->
`aaiclick audit list` and the SPA's `@audit` mirror it.

# Migration

The auth tables and `audit_log` are created by the Alembic chain (both model
modules are imported in `migrations/env.py` so autogenerate sees them).
`aaiclick setup` builds them from `SQLModel.metadata` locally, so the revision
is only required for Postgres-backed deployments.

# Credentials

aaiclick never handles object-store secrets: no SQL it renders carries them
(a URL with userinfo or query parameters is rejected), so the operation log
and the table registry hold no storage key. <!-- req: object, blob, secrets: the operation log and the table registry never hold a storage key --> ClickHouse uses
its own identity — `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` in its
process environment, or an IAM role.

| Backend           | Behavior                                                                  |
|-------------------|---------------------------------------------------------------------------|
| chdb              | Reads the aaiclick process environment; no setting needed                 |
| ClickHouse server | Refuses its ambient identity for user queries unless the profile opts in  |

The server check runs on every statement that touches an S3 table (`CREATE`,
`DESCRIBE`, `SELECT`), so the opt-in is a profile setting, not SQL:
`s3_allow_server_credentials_in_user_queries=1` in the user's profile,
shipped as `docker/clickhouse/users.d/s3.xml`. aaiclick has no setting of its
own — lending the server's identity is the operator's decision, and a client
that could switch it on per connection would make the guard moot.

The compose stack and Helm chart ship the file too, mounted but with the profile
commented out: they have no bucket credentials, so there is nothing to
lend until the operator supplies them.

`s3://bucket/key` resolves to AWS; S3-compatible servers (MinIO) take
bucket-style `http(s)://host/bucket/key`.

**Implementation**: `aaiclick/data/blob_sql.py`

`connection="lake"` names a ClickHouse named collection holding the keys
instead: `s3(lake, url = '...', format = '...')`, and `S3(...)` likewise for
the pointer engine. Each bucket can use its own keys, and the opt-in above does
not apply. The collection holds only `access_key_id` / `secret_access_key` —
aaiclick sends `url` and `format`. On chdb `connection` is ignored for S3: no
server config can hold a collection, and the process env already serves. The
name is still stored in `Schema.connection`, so job code runs unchanged on both
backends.

# Why distributed mode needs no guard

Distributed mode requires an `Authorization: Bearer` token on every request, and answers any `Host`. <!-- req: auth, config, mode, any host: a distributed server answers a request for any host name -->
The frontend sets that header itself; a script on `evil.com` cannot read your
aaiclick tab's memory, and the browser does not add the header on its own.

```mermaid
flowchart TD
    A[Script sends request<br>no Authorization header] --> B{Server: token present?}
    B -- no --> C[Server answers 401.<br>Nothing happens.]
```
