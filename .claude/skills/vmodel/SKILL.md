---
name: vmodel
description: Use when a change alters behavior in this repo, before writing its doc, test or code; when adding or changing a test (pytest, vitest or `test_e2e/`); and when adding or editing a page under `docs/user_guide/` or `docs/architecture/`.
---

# V-model

Extends the `devpowers:vmodel` skill: load it first for the method (tagged
statements, which of them get a test, the steps down and up the V, where a
decision goes). This skill holds only what is particular to aaiclick. When a
`docs/superpowers/` plan splits the work into tasks, each task follows both.

| Doc layer               | Doc of record                                                   | Test layer             | Proved in                                                                                                            |
|-------------------------|-----------------------------------------------------------------|------------------------|----------------------------------------------------------------------------------------------------------------------|
| User                    | `docs/user_guide/` (published)                                  | Acceptance             | `aaiclick/**/examples/` (checked output), `test_e2e/`, tests that use only `from aaiclick import ...`                 |
| Architecture and design | `docs/architecture/`                                            | System and integration | `aaiclick/**/test_*.py`, `src/**/*.test.ts(x)`; `server/` and `internal_api/` run on both backends (`test-local`, `test-dist`), root tests on local only |
| Implementation          | the module's docstring (Python) or leading comment (TypeScript) | Unit                   | the test file beside the module, naming no statement                                                                 |

Outside the V, with no statements: `docs/contributor/` (testing, debugging,
technical debt), `docs/drafts/`, `docs/superpowers/`, `docs/future.md`,
Tutorial and Examples pages.

Both doc layers share the tests in `aaiclick/`: a public-API test that also
walks an architecture statement (a result on both backends, a table name)
names both. A `test_e2e/` test proves only user statements, a `src/` test only
architecture ones.

The docs root is `docs/`. `docs/user_guide/mcp.md` marks a statement
`<!-- req: mcp, connect, token -->`, `docs/architecture/auth.md` marks one below
it with more tags, `<!-- req: mcp, connect, token, no session -->`, and a test
names the second as written, `# req: mcp, connect, token, no session` (`//` in
TypeScript), one statement a line, directly above the test function.

## Docs layout

- `docs/user_guide/` stays its own folder at any size: it is published, so
  architecture never joins a guide page.
- `docs/architecture/` holds architecture and design, one page per topic. A
  topic that outgrows its page gets a folder, its main page named after it:
  `docs/architecture/orchestration/orchestration.md`.
- The first tag names a feature (`object`, `task`, `job`, `image`, `auth`,
  `ui`, …) and the second its part. Reuse a pair that exists before adding one:
  `grep -rhoE 'req: [a-z0-9 -]+, [a-z0-9 -]+' docs | sort | uniq -c`.

## Steps

- **Entry layer.**
  - User: a public signature, a CLI flag, an operator's result, a UI screen.
  - Architecture and design: table naming, a wire contract (REST, MCP, CLI to
    internal API), a role ceiling, what a backend supports; how tasks are
    claimed, how the oplog records, how the viewer queries an object.
- **Go up.**
  - the touched test files: `uv run pytest <path>` (chdb + SQLite, no
    infrastructure), `npm test` for `src/`;
  - `uv run pytest` for the whole backend suite;
  - `uv run pytest aaiclick/test_vmodel.py`, the checker;
  - `npm run e2e` for `test_e2e/web/` (local backend; set the dist env for
    Postgres + ClickHouse); the other `test_e2e/` suites run only in GitHub
    Actions: push, then the `check-pr` skill.

## Checker

`aaiclick/test_vmodel.py` fails when:

- a test names tags that no statement has;
- a statement has no test and none below it;
- two statements have the same tags;
- a marker is malformed: fewer than two tags, a tag with an uppercase letter
  or an underscore, `<` or `>` in its text, or at the very start of a line of
  text;
- a test sits outside its layer's roots: `aaiclick/` or `test_e2e/` for a user
  statement, `aaiclick/` or `src/` for an architecture one. The roots are wider
  than "Proved in"; placing a test well is the author's job.

It does not see a page that states nothing, or a sentence that should have a
marker. Prose that no test proves stays without one.

## Writing a doc or a test

- Docs: the `markdown-style` skill. Unbuilt behavior goes in
  `docs/future.md`, not on a layer page.
- A decision goes in a `# Why` section (top-level in this repo's heading
  style), not `# Decisions` or `# Trade-offs`.
- One fact, one layer: state it at the highest layer it belongs to (what a
  user can observe goes in `user_guide/`), and have `architecture/` link up and
  add only its own detail, the rule or mechanism behind it. A repeated sentence
  across layers is a bug.
- Tests: the `python-testing-style` skill; fixtures and the chdb session
  constraint are in `docs/contributor/testing.md`.
