---
name: vmodel
description: Use when a change alters behavior in this repo, before writing its doc, test or code; when adding or changing a test (pytest, vitest or `test_e2e/`); and when adding or editing a page under `docs/user_guide/` or `docs/designs/`.
---

# V-model

Extends the `devpowers:vmodel` skill: load it first for the method (markers,
the steps down and up the V, where a decision goes). This skill holds only
what is particular to aaiclick. When a `docs/superpowers/` plan splits the
work into tasks, each task follows both.

| Layer          | Doc of record                                                   | Test layer  | Proved in                                                                                                                  |
|----------------|-----------------------------------------------------------------|-------------|----------------------------------------------------------------------------------------------------------------------------|
| User           | `docs/user_guide/` (published), `req:` markers                  | Acceptance  | `aaiclick/**/examples/` (checked output), `test_e2e/`, tests that use only `from aaiclick import ...`                       |
| Architecture   | `docs/designs/`, `arch:` markers                                | System      | `aaiclick/server/**`, `aaiclick/internal_api/**`, `aaiclick/test_cli.py`; `server/` and `internal_api/` run on both backends (`test-local`, `test-dist`), root tests on local only |
| Design         | `docs/designs/`, `design:` markers                              | Integration | `aaiclick/**/test_*.py`, `src/**/*.test.ts(x)`                                                                             |
| Implementation | the module's docstring (Python) or leading comment (TypeScript) | Unit        | the test file beside the module, no ID                                                                                     |

Outside the V, with no IDs: `docs/contributor/` (testing, debugging, technical
debt), `docs/drafts/`, `docs/superpowers/`, Tutorial and Examples pages.

User and Architecture share tests: a public-API test that already walks an
architecture statement (a result on both backends, a table name) names both
IDs. No other pair shares.

## Docs layout

The published guide stays in `docs/user_guide/` and holds only requirements.
`docs/designs/` holds architecture and design together, one page per topic:
a page states its rules (`arch:`) and its mechanics (`design:`) side by
side. `architecture.md` and `api.md` are the project scope. A page splits
only past the band of "Grow the docs; split late".

The docs root is `docs/`: `user_guide/object/views/chained-where` is defined in
`docs/user_guide/object/views.md` as `<!-- req: chained-where -->`, and named by a
test as `# req: user_guide/object/views/chained-where` (`//` in TypeScript),
directly above the test function. `designs/auth/auth-scope` is defined in
`docs/designs/auth.md` as `<!-- arch: auth-scope -->` and named as
`# arch: designs/auth/auth-scope`.

## Steps

- **Entry layer.**
  - User: a public signature, a CLI flag, an operator's result, a UI screen.
  - Architecture: table naming, a wire contract (REST, MCP, CLI to internal
    API), a role ceiling, what a backend supports.
  - Design: how tasks are claimed, how the oplog records, how the viewer
    queries an object.
- **Go up.**
  - the touched test files: `uv run pytest <path>` (chdb + SQLite, no
    infrastructure), `npm test` for `src/`;
  - `uv run pytest` for the whole backend suite;
  - `uv run pytest aaiclick/test_vmodel.py`, the checker;
  - `npm run e2e` for `test_e2e/web/` (local backend; set the dist env for
    Postgres + ClickHouse); the other `test_e2e/` suites run only in GitHub
    Actions: push, then the `check-pr` skill.

## Tagging

`aaiclick/test_vmodel.py` scans layer pages for markers and test files for
tags, and fails when:

- a tag names an ID with no marker;
- a marker has no tag;
- a page defines the same slug twice, a slug is not kebab-case, or a
  marker comment is malformed (inline, wrong case);
- a tag's keyword differs from its marker's, a `req:` marker sits outside
  `user_guide/`, or an `arch:` or `design:` marker sits outside `designs/`;
- a tag sits outside its layer's test roots: `aaiclick/` or `test_e2e/` for
  `req:` and `arch:`, `aaiclick/` or `src/` for `design:`. The roots are
  wider than "Proved in" (the user and architecture layers share tests);
  placing a test inside its "Proved in" location is the author's job.

A page with no markers is ignored. Tagging grows with changes: tag the
statement a change edits and the test that proves it; leave the rest
untagged.

## Writing a doc or a test

- Docs: the `markdown-style` skill. Unbuilt behavior goes in
  `docs/designs/future.md`, not on a layer page.
- A decision goes in a `# Why` section (top-level in this repo's heading
  style), not `# Decisions` or `# Trade-offs`.
- One fact, one layer: state it at the highest layer it belongs to (what a
  user can observe goes in `user_guide/`), and have lower layers link up and
  add only their own detail — the rule behind it as an `arch:` statement, the
  mechanism as a `design:` one, both in `designs/`. A repeated sentence across layers is a bug.
- Tests: the `python-testing-style` skill; fixtures and the chdb session
  constraint are in `docs/contributor/testing.md`.
