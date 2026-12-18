# Interface Docs Layout Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make the docs mirror the code's layering: one user-guide page per interface, one architecture page per internal API subject.

**Architecture:** Move the three interface pages under `docs/user_guide/interfaces/` and add `api.md`. Split the verb table of `docs/architecture/contracts.md` into eight complete subject pages under `docs/architecture/api/`. No code behaviour changes; only doc paths, `req` tags and two test file paths move.

**Tech Stack:** Markdown, MkDocs Material, pytest (`aaiclick/test_vmodel.py`).

**Spec:** `docs/superpowers/specs/2026-12-17-interface-docs-layout-design.md`

## Global Constraints

- Every new or edited page follows the `markdown-style` skill: setext title, ATX sections, aligned tables, no `**Implementation**:` lines in user guides.
- Each verb row lives on exactly one subject page.
- Interface pages gain no rules about what a verb does; existing statements and their `req` markers stay.
- Links from `user_guide/` to `architecture/` are GitHub URLs: `https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/<subject>.md`.
- `docs/designs/` content is not rewritten; only links into moved pages are retargeted.
- No redirects plugin, no new tests, no new dependencies.
- A subject page carries a `req` marker only where an existing `internal_api/` or `server/` test proves it; tag that test (see the `vmodel` skill).

## Review Focus

- **Fragment links after the move** (`ui.md#the-prompt`, `cli.md#export-an-object`, `mcp.md#tools`): must still resolve; `mkdocs build --strict` reports broken anchors only as warnings, so read its output. Covered in Task 1 Step 6.
- **`req` tags in `test_e2e/web/*.spec.ts`**: 42 tags outside the Python tree; a missed one fails `test_vmodel.py` as "unknown id". Covered in Task 1 Step 3.
- **`README.md` links**: root file, not built by MkDocs, so no build catches a stale path. Covered in Task 1 Step 7.
- **A route or tool with no row**: the old table already missed some. Covered by the audit command in Tasks 2 and 3.
- **GitHub URLs to `architecture/api/`** return 404 until this branch merges to `main`. Expected; say so in the PR description.

---

### Task 1: Move the interface pages

**Files:**
- Move: `docs/user_guide/{cli,mcp,ui}.md` → `docs/user_guide/interfaces/`
- Modify: `mkdocs.yml`, `README.md`, `docs/index.md`, `docs/getting_started.md`, `docs/designs/ui.md`, `docs/designs/export.md`
- Modify: `docs/user_guide/{lineage,persistent_objects,environment,access,dashboards}.md`, `docs/user_guide/orchestration/running_jobs.md`
- Modify: `aaiclick/test_cli.py:120`, `aaiclick/server/test_mcp.py:105`
- Modify (tags): `aaiclick/test_cli.py`, `aaiclick/server/test_mcp.py`, `aaiclick/server/test_mcp_rbac.py`, `aaiclick/internal_api/test_viewer.py`, `test_e2e/web/*.spec.ts`

**Interfaces:**
- Produces: pages at `docs/user_guide/interfaces/{cli,mcp,ui}.md`; `req` ids `user_guide/interfaces/<page>/<slug>`.

- [ ] **Step 1: Move the files**

```bash
mkdir -p docs/user_guide/interfaces
git mv docs/user_guide/cli.md docs/user_guide/mcp.md docs/user_guide/ui.md docs/user_guide/interfaces/
```

- [ ] **Step 2: Run the vmodel check to see it fail**

Run: `pytest aaiclick/test_vmodel.py -q`
Expected: FAIL with "unknown id user_guide/cli/..." and "untagged user_guide/interfaces/..."

- [ ] **Step 3: Rename the `req` tags**

```bash
grep -rlE "req:.*user_guide/(cli|mcp|ui)/" aaiclick test_e2e --include=*.py --include=*.ts --include=*.tsx \
  | xargs sed -i -E '/req:/ s#user_guide/(cli|mcp|ui)/#user_guide/interfaces/\1/#g'
```

- [ ] **Step 4: Fix the two tests that open the pages by path**

`aaiclick/test_cli.py:120` → `docs/user_guide/interfaces/cli.md`; `aaiclick/server/test_mcp.py:105` → `docs/user_guide/interfaces/mcp.md`.

- [ ] **Step 5: Fix links**

- Inside the three moved pages: every relative link to a sibling user-guide page gains `../` (`access.md` → `../access.md`); links among the three stay bare.
- In other `user_guide/` pages: `mcp.md`, `cli.md`, `ui.md` → `interfaces/<page>.md` (`../interfaces/` from `orchestration/`).
- `docs/index.md`, `docs/getting_started.md`: `user_guide/<page>.md` → `user_guide/interfaces/<page>.md`.
- `docs/designs/ui.md`, `docs/designs/export.md`: `../user_guide/<page>.md` → `../user_guide/interfaces/<page>.md`.
- `mkdocs.yml`: replace the "MCP Server", "CLI" and "UI" nav entries with one group, placed first under User Guide; drop a parent group left empty.

```yaml
    - Interfaces:
      - CLI: user_guide/interfaces/cli.md
      - MCP Server: user_guide/interfaces/mcp.md
      - Web UI: user_guide/interfaces/ui.md
```

- [ ] **Step 6: Verify**

Run: `pytest aaiclick/test_vmodel.py aaiclick/test_cli.py aaiclick/server/test_mcp.py aaiclick/server/test_mcp_rbac.py -q`
Expected: PASS

Run: `mkdocs build --strict 2>&1 | grep -iE "warn|error"`
Expected: no output

- [ ] **Step 7: Check for leftovers**

Run: `grep -rnE "user_guide/(cli|mcp|ui)\.md" --include=*.md --include=*.py --include=*.yml . | grep -v superpowers/`
Expected: no output

- [ ] **Step 8: Commit**

```bash
git add -A docs aaiclick test_e2e mkdocs.yml README.md
git commit -m "Move interface pages under user_guide/interfaces"
```

### Task 2: Subject pages for jobs, tasks, objects, workers

**Files:**
- Create: `docs/architecture/api/{jobs,tasks,objects,workers}.md`
- Read: `docs/architecture/contracts.md` (table at "CLI verb → internal_api → REST → MCP", notes under it, "Worker lifecycle — CLI only"), `aaiclick/__main__.py`, `aaiclick/server/routers/`, `aaiclick/server/mcp.py`, `docs/designs/ui.md`

**Interfaces:**
- Produces: pages with sections `# Verbs`, `# View Models`, `# Errors`, `# See Also`, in that order. Task 4 links to them and removes the source table.

Module mapping: `jobs.md` ← `jobs`, `registered_jobs`; `tasks.md` ← `tasks`, `task_values`; `objects.md` ← `objects`, `viewer`; `workers.md` ← `execution_workers`.

- [ ] **Step 1: Write each page to the spec's template**

- `# Verbs`: columns `CLI | Internal API | REST (under /api/v0) | MCP tool | UI view`. Start from the rows in `contracts.md`, then add every missing route, tool and CLI verb of the page's modules. `—` for an absent surface. UI view is the `@mode` from `docs/designs/ui.md`.
- Notes under the table: copy the two bullets from `contracts.md` to the page they concern (`job wait` → `jobs.md`).
- `workers.md` also takes the full "Worker lifecycle — CLI only" section, heading unchanged.
- `# View Models`: the models each verb takes and returns, and the one module that defines them.
- `# Errors`: the `internal_api.errors` types the verbs raise, read from the module bodies.
- `# See Also`: the user-guide page and the design doc.

- [ ] **Step 2: Audit completeness**

For each page, list its routers' routes and confirm each path is in the page:

```bash
grep -hoE '@router\.(get|post|put|delete|patch)\("[^"]*"' aaiclick/server/routers/jobs.py aaiclick/server/routers/registered_jobs.py
```

Repeat with `tasks.py`; `objects.py`; `execution_workers.py`; and for viewer routes wherever `/viewer` is mounted. Do the same for MCP tool names in `aaiclick/server/mcp.py` and subcommands in `aaiclick/__main__.py`.
Expected: every route, tool and subcommand appears in exactly one page.

- [ ] **Step 3: Add `req` markers where a test already proves the table**

Per the `vmodel` skill. Run: `pytest aaiclick/test_vmodel.py -q`
Expected: PASS

- [ ] **Step 4: Commit**

```bash
git add docs/architecture/api aaiclick
git commit -m "Add internal API subject pages: jobs, tasks, objects, workers"
```

### Task 3: Subject pages for auth, audit, sandbox, lineage

**Files:**
- Create: `docs/architecture/api/{auth,audit,sandbox,lineage}.md`
- Read: `aaiclick/internal_api/{auth,api_tokens,users,invites,password_reset,setup,audit,sandbox,lineage}.py`, `aaiclick/server/routers/{auth,invites,audit,sandbox}.py`, `aaiclick/server/mcp.py`, `aaiclick/__main__.py`, `docs/architecture/security.md`, `docs/designs/auth.md`, `docs/designs/lineage.md`

**Interfaces:**
- Consumes: the page template from Task 2.
- Produces: the remaining four pages, same sections.

Module mapping: `auth.md` ← `auth`, `api_tokens`, `users`, `invites`, `password_reset`, `setup`; `audit.md` ← `audit`; `sandbox.md` ← `sandbox`; `lineage.md` ← `lineage`.

- [ ] **Step 1: Write each page**

All rows are new. `auth.md` groups its `# Verbs` table by `##` subsection per module (Login, API tokens, Users, Invites, Password reset, Setup). It links to `security.md` for roles and scopes and restates none of them. `lineage.md` notes its verbs are MCP-only.

- [ ] **Step 2: Audit completeness**

Same commands as Task 2 Step 2, over `routers/auth.py`, `routers/invites.py`, `routers/audit.py`, `routers/sandbox.py`, the lineage tools in `mcp.py`, and the `user`, `token`, `audit`, `setup` subcommands.
Expected: every route, tool and subcommand appears in exactly one page.

- [ ] **Step 3: `req` markers and check**

Run: `pytest aaiclick/test_vmodel.py -q`
Expected: PASS

- [ ] **Step 4: Commit**

```bash
git add docs/architecture/api aaiclick
git commit -m "Add internal API subject pages: auth, audit, sandbox, lineage"
```

### Task 4: Shrink `contracts.md`

**Files:**
- Modify: `docs/architecture/contracts.md`, `aaiclick/internal_api/execution_workers.py` (docstring line 3), `.claude/skills/vmodel/SKILL.md`

**Interfaces:**
- Consumes: the eight pages from Tasks 2 and 3.

- [ ] **Step 1: Replace the verb table**

Under "Internal API Contract", replace the `## CLI verb → internal_api → REST → MCP` section (table and both bullets) with `## Subjects`: a two-column table `Page | Covers` linking the eight pages (`api/jobs.md`, ...).

- [ ] **Step 2: Remove "Worker lifecycle — CLI only"** from `contracts.md` (it now lives in `api/workers.md`).

- [ ] **Step 3: Retarget the docstring**

`aaiclick/internal_api/execution_workers.py`: `See docs/architecture/api/workers.md — "Worker lifecycle — CLI only".`

- [ ] **Step 4: Update the `vmodel` skill**

In `.claude/skills/vmodel/SKILL.md`, where the architecture layer's content is listed ("a wire contract (REST, MCP, CLI to internal ..."), add that per-subject wire contracts live in `docs/architecture/api/`.

- [ ] **Step 5: Verify**

Run: `grep -c "req:" docs/architecture/contracts.md`
Expected: `5`

Run: `grep -rn 'contracts.md — "' aaiclick docs .claude | grep -E "CLI verb|Worker lifecycle"`
Expected: no output

Run: `pytest aaiclick/test_vmodel.py -q`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add docs/architecture/contracts.md aaiclick/internal_api/execution_workers.py .claude/skills/vmodel/SKILL.md
git commit -m "Reduce contracts.md to shared rules"
```

### Task 5: `api.md` and verb links

**Files:**
- Create: `docs/user_guide/interfaces/api.md`
- Modify: `docs/user_guide/interfaces/{cli,mcp,ui}.md`, `mkdocs.yml`
- Read: `docs/architecture/contracts.md` ("REST Surface"), `docs/designs/api_server.md`, `docs/user_guide/access.md`, `aaiclick/server/app.py`

- [ ] **Step 1: Write `api.md`**

Sections: `# Connect` (base URL, `/api/v0` prefix, a `curl` example with its output), `# Authentication` (bearer header; link to `../access.md#api-tokens`), `# Versioning` (contract version, one line, GitHub link to `contracts.md`), `# Errors` (the `Problem` shape, one example body), `# OpenAPI` (the schema path read from `aaiclick/server/app.py`), `# Resources` (table `Resource | Routes prefix | Reference`, eight rows, GitHub URLs to the subject pages).

- [ ] **Step 2: Link verbs on the other three pages**

- `cli.md`: add a `Reference` link per row of the Commands table to its subject page.
- `mcp.md`: same for each row of the Tools table.
- `ui.md`: add one `# Reference` section at the end with the eight links.

All as GitHub URLs. Add no prose about verb behaviour.

- [ ] **Step 3: Add `api.md` to the nav** as `REST API: user_guide/interfaces/api.md`, after MCP Server.

- [ ] **Step 4: Verify**

Run: `mkdocs build --strict 2>&1 | grep -iE "warn|error"`
Expected: no output

Run: `pytest aaiclick/test_vmodel.py aaiclick/test_cli.py aaiclick/server/test_mcp.py -q`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add docs/user_guide/interfaces mkdocs.yml
git commit -m "Add REST interface page and link verbs to subject pages"
```

### Task 6: Close out

- [ ] **Step 1: Run the `shortify` skill** over `docs/architecture/api/` and `docs/user_guide/interfaces/api.md`.

- [ ] **Step 2: Full check**

Run: `pytest aaiclick/test_vmodel.py aaiclick/test_cli.py aaiclick/server aaiclick/internal_api/test_viewer.py -q`
Expected: PASS

- [ ] **Step 3: Delete the spec and this plan** (`CLAUDE.md`: remove once implemented), commit, push, and run the `check-pr` skill.

```bash
git rm docs/superpowers/specs/2026-12-17-interface-docs-layout-design.md docs/superpowers/plans/2026-12-18-interface-docs-layout.md
git commit -m "Remove implemented spec and plan"
git push -u origin claude/peaceful-edison-36qs8i
```
