Access
---

Local mode has no login: every request is allowed and the server binds
`127.0.0.1`. Distributed mode requires a signed-in user or an API token for
everything but sign-in itself.

# Configuration

| Variable                      | Purpose                                                             | Default          |
|-------------------------------|---------------------------------------------------------------------|------------------|
| `AAICLICK_JWT_SECRET`         | Session signing secret. **Required** in distributed mode.           | unset <!-- req: auth, config, secret: a distributed server does not start without AAICLICK_JWT_SECRET --> |
| `AAICLICK_JWT_ACCESS_TTL`     | Session access lifetime, seconds.                                   | `1800` (30 min) <!-- req: auth, config, lifetimes: an access token lives 30 minutes and a sign-in 14 days by default --> |
| `AAICLICK_JWT_REFRESH_TTL`    | How long a sign-in lasts without re-entering the password, seconds. | `1209600` (14 d) |
| `AAICLICK_ADMIN_USERNAME`     | First admin's username, created on startup when no users exist.     | `admin` <!-- req: auth, config, admin name: the first admin is called admin unless AAICLICK_ADMIN_USERNAME is set --> |
| `AAICLICK_ADMIN_PASSWORD`     | First admin's password; no seed admin without it.                   | unset            |
| `AAICLICK_PUBLIC_URL`         | Browser-facing origin, used in password-reset links.                | unset            |
| `AAICLICK_PASSWORD_RESET_TTL` | Reset-link lifetime, seconds.                                       | `3600` (1 h)     |
| `AAICLICK_AUDIT_LOG`          | What the audit log records: `writes`, `all` or `off`.               | `writes`         |

!!! warning "Distributed without a secret is a hard error"
    With `AAICLICK_JWT_SECRET` unset, or still the template's `change-me-...`
    placeholder, the server refuses to start.

# Signing in

- You sign in with username and password. <!-- req: auth, session, sign in -->
- A session renews itself until the refresh lifetime runs out or the user signs out. <!-- req: auth, session, renew: a session renews itself -->
- With multi-factor auth on, sign-in asks for the 6-digit code from an authenticator app.
- Anyone may change their own password from `@account`. <!-- req: auth, session, own password: anyone may change their own password -->
- Changing it needs the current one. <!-- req: auth, session, own password, current: changing your password needs the current one -->

# Roles

| Role     | May                                                                       |
|----------|---------------------------------------------------------------------------|
| `viewer` | Every read: jobs, tasks, logs, objects, dashboards <!-- req: auth, role, viewer: a viewer can read everything and change nothing --> |
| `member` | Reads, plus saving and deleting dashboards <!-- req: auth, role, member: a member can also save and delete dashboards --> |
| `admin`  | Everything: run, cancel and register jobs, objects, users, workers, audit <!-- req: auth, role, admin: an admin can do everything --> |

A user created without a role is a `viewer`. <!-- req: auth, role, default: a user created without a role is a viewer --> Every role may submit to the
[sandbox](sandbox.md) from a signed-in session.

# API tokens

API tokens are for unattended clients (CI, SDK scripts, [MCP](mcp.md) agents). Create,
list and revoke your own from `@tokens`, or with the CLI: <!-- req: auth, token, lifecycle: a token you create works until you revoke it -->

```bash
python -m aaiclick token create <username> --name ci [--scope read|write|admin] [--expires-days N]
python -m aaiclick token list <username>
python -m aaiclick token revoke <id>
```

- A token looks like `aaic_…` <!-- req: auth, token, look: an API token starts with aaic --> and is shown **once**, when created. <!-- req: auth, token, shown once: a token is shown only when it is created -->
- It expires when you choose (the UI defaults to 90 days) or never. <!-- req: auth, token, expiry -->
- Its scope is `read` (default), `write` or `admin`; each admits the ones
  below it. <!-- req: auth, token, scope: a token does only what its scope allows -->
- You can mint up to your own role's level. <!-- req: auth, token, scope, limit: you cannot create a token with more rights than your role has -->
- A token cannot create tokens, invite users or manage users: those need a
  signed-in session. <!-- req: auth, token, no accounts -->

!!! important "A token never outranks its owner"
    A token holds the lower of its own scope and its owner's current role.
    Demote the owner and an `admin` token drops at once; <!-- req: auth, token, owner: a token never has more rights than its owner has now --> disable the owner and
    every token stops working.

# Multi-factor auth

Turn on multi-factor auth from `@account`: scan the QR code (or enter the
secret) in any authenticator app, then confirm with a code.

- Once it is on, sign-in needs the password and a code. <!-- req: auth, mfa, sign in -->
- Turning it off needs both the password and a code. <!-- req: auth, mfa, turn off: turning MFA off needs the password and a code -->
- Each code works once. <!-- req: auth, mfa, code once: an authenticator code works once -->
- There are no recovery codes: an admin resets a lost device from `@users`. <!-- req: auth, mfa, reset: an admin can turn MFA off for a user who lost the device -->

# Password reset and invites

An admin mints a one-time reset link from `@users` or with
`aaiclick user reset-link <user_id>` and hands it over. <!-- req: auth, reset, link: an admin creates a link that sets a new password once -->
It expires after `AAICLICK_PASSWORD_RESET_TTL`. <!-- req: auth, reset, link, expiry: a reset link expires --> Opening it shows the new-password form, and
setting a password signs the user out everywhere. <!-- req: auth, reset, signs out: a password reset signs the user out everywhere --> There is no "email me a
link": **Forgot password?** tells the user to ask an admin.

An admin invites a user from `@invite` or with
`aaiclick user invite <username> [--role viewer|member|admin] [--email]`. The
invite creates the account and returns its link; <!-- req: auth, invite, link: an invite creates a user without a password and returns a link --> the account grants nothing
until the link is used. <!-- req: auth, invite, unused: an invited user cannot sign in before the link is used -->

!!! warning "Admin lockout has no in-app recovery"
    If the only admin loses their password, recover on a host with database
    access: `aaiclick user passwd <user_id>`. Keep a second admin.

# Admin bootstrap

The first admin comes from `AAICLICK_ADMIN_PASSWORD` (created on startup while
there are no users) <!-- req: auth, admin, first: the first admin is created at startup only while there are no users --> or from the CLI, <!-- req: auth, admin, cli: users can be managed from the CLI --> which runs with admin rights on a host
with database access:

```bash
python -m aaiclick user create <username> [--password] [--email] [--role]
python -m aaiclick user list | set-role | disable | enable | passwd | set-email | reset-mfa
```

Later startups leave the seeded admin alone: change its password in the UI,
not the env var.

# Account pages

| Prompt          | View                                                                                          | Who      |
|-----------------|-----------------------------------------------------------------------------------------------|----------|
| `@account`      | Change password, set up or turn off multi-factor auth                                         | any user |
| `@tokens`       | List, create, revoke your API tokens                                                          | any user |
| `@users`        | Create users, set role, disable / enable, set password or email, reset MFA, mint a reset link | admin    |
| `@invite`       | Invite a user                                                                                 | admin    |
| `@audit`        | Audit log with user and path filters                                                          | admin    |
| `reset <token>` | Set a new password from a reset link                                                          | anyone   |
