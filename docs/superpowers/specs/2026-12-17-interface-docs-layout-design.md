Interface Docs Layout
---

Docs reorganisation only: no code behaviour changes.

# Intent

The code is layered: four interfaces (CLI, MCP, REST, UI) over one internal
API. The docs are not. REST has no user page, and the verbs of four subjects
share one table in `docs/architecture/contracts.md`, which is incomplete: some
routes and MCP tools have no row, and auth, audit, sandbox and lineage have
none.

The docs should mirror the code so a review stays small: a verb change touches
one subject page, an interface change touches one interface page.

# Goals

- One user-guide page per interface, grouped together.
- One architecture page per internal API subject, holding that subject's wire contract.
- `contracts.md` holds only rules shared by all subjects.
- `aaiclick/test_vmodel.py` and `mkdocs build --strict` pass.

# Non-Goals

- Rewriting `docs/designs/`: every design doc stays as is, `api_server.md` included.
- Changing the `vmodel` layer mapping.
- Generating the verb tables from code.
- URL redirects for the moved pages: `mkdocs.yml` has no redirects plugin and none is added.

# Anti-Goals

- A verb documented in two places. Each verb row lives on exactly one subject page.
- Business rules on interface pages.

# Approaches

| Approach                                              | Trade-off                                                                       | Picked |
|-------------------------------------------------------|---------------------------------------------------------------------------------|--------|
| Subject pages under `docs/architecture/api/`          | Matches `vmodel`: wire contracts are architecture, proved by `internal_api/`    | yes    |
| Surfaces tables inside existing `docs/designs/*.md`   | Fewer files, but wire contracts leave the architecture layer; mapping must move | no     |
| `docs/designs/internal_api/`, one page per module     | 16 pages; modules like `invites` and `password_reset` are too small to stand    | no     |

# Layout

```
docs/user_guide/interfaces/
  cli.md   moved from user_guide/cli.md
  mcp.md   moved from user_guide/mcp.md
  ui.md    moved from user_guide/ui.md
  api.md   new

docs/architecture/
  topology.md  backends.md  data_model.md  security.md   unchanged
  contracts.md                                           shared rules only
  api/
    jobs.md  tasks.md  objects.md  lineage.md
    workers.md  auth.md  audit.md  sandbox.md
```

# Interface Pages

Each page says how a user drives that surface and lists its verbs, each linked
to its subject page. New content adds no rules about what a verb does.

Statements already on `cli.md`, `mcp.md` and `ui.md` stay where they are with
their `req` markers: they are user-layer statements with tests tagged to them.

`mkdocs.yml` excludes `architecture/` from the published site, so these links
are GitHub URLs (`https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/<subject>.md`),
as `user_guide/task_interface.md` already does for its design doc.

`api.md` is new and covers: base URL and `/api/v0` prefix, authentication
header, contract version, the `Problem` error shape, where the OpenAPI schema
is served, and a table of resources linking to the subject pages. It links to
`contracts.md` for the rules rather than restating them.

# Subject Pages

| Page         | `aaiclick/internal_api/` modules                                              |
|--------------|-------------------------------------------------------------------------------|
| `jobs.md`    | `jobs`, `registered_jobs`                                                     |
| `tasks.md`   | `tasks`, `task_values`                                                        |
| `objects.md` | `objects`, `viewer`                                                           |
| `lineage.md` | `lineage`                                                                     |
| `workers.md` | `execution_workers`                                                           |
| `auth.md`    | `auth`, `api_tokens`, `users`, `invites`, `password_reset`, `setup`           |
| `audit.md`   | `audit`                                                                       |
| `sandbox.md` | `sandbox`                                                                     |

Every subject page has the same sections:

```markdown
Jobs
---

One line: what the subject covers.

# Verbs

| CLI | Internal API | REST (under `/api/v0`) | MCP tool | UI view |

Notes on rows with a missing surface (for example `job wait` is CLI-only).

# View Models

The subject's request and response models and the module that defines them.

# Errors

Which `internal_api.errors` types the verbs raise.

# See Also

The user-guide page and the design doc.
```

- Every subject page is complete: one row per CLI verb, REST route and MCP tool of its modules. Audit `aaiclick/__main__.py`, `aaiclick/server/routers/` and `aaiclick/server/mcp.py` for each subject.
- Rows for `jobs`, `tasks`, `objects` and `workers` start from the table in `contracts.md` and the notes under it; that table misses rows (two job routes, `clear_task`, all of `task_values`).
- Rows for `auth`, `audit`, `sandbox` and `lineage` are all new.
- The UI view column comes from the modes in `docs/designs/ui.md`; `—` where the UI has none.

# `contracts.md`

Keeps: View Model Catalogue, Internal API Contract (function shape, errors),
REST Surface, MCP Surface, Vocabulary, and all five existing `req` markers.

The `CLI verb → internal_api → REST → MCP` table is replaced by a short index
of the eight subject pages. "Worker lifecycle — CLI only" moves to
`api/workers.md`.

# What Else Changes

- **`req` ids are path-based** (`user_guide/cli/<slug>`), so moving the three interface pages renames their 20 markers' ids to `user_guide/interfaces/<page>/<slug>`. Update every `req:` tag in tests to match.
- **References** to the three moved pages: `README.md`, `docs/index.md`, `docs/getting_started.md`, `docs/designs/ui.md`, `docs/designs/export.md`, and about 11 sibling links in other `user_guide/` pages. Relative links inside the moved pages gain one `../`.
- **Tests that open the pages by path**: `aaiclick/test_cli.py` and `aaiclick/server/test_mcp.py`.
- **Docstring**: `aaiclick/internal_api/execution_workers.py` cites `contracts.md — "Worker lifecycle — CLI only"`; retarget it to `api/workers.md`.
- **`mkdocs.yml`**: an "Interfaces" group under User Guide with the four pages, replacing "Reference: CLI", "Agents: MCP Server" and "Web UI: UI". Architecture pages stay out of the nav and the site.
- **`.claude/skills/vmodel/SKILL.md`**: mention `docs/architecture/api/` where it lists the architecture layer's content.

# Left to the Builder

- Whether a subject page carries a `req` marker. Follow the `vmodel` skill: add one only where an existing `internal_api/` or `server/` test proves the statement, and tag that test. No new tests are written for this change.
- Wording of `api.md` and of the one-line subject summaries.
- Order of work; moving the three pages first keeps the tag renames in one commit.

# My Calls

These were not discussed and are open to correction:

- No redirects for the three moved pages.
- Subject pages stay off the published site, like the rest of `architecture/`; interface pages reach them by GitHub URL.
- `api_server.md` stays in `docs/designs/` untouched.
- `setup` is grouped under `auth.md`.
- Subject pages are complete, not just the moved rows. This is most of the work.
- Existing statements on the interface pages stay put; nothing moves from the user layer to architecture.
