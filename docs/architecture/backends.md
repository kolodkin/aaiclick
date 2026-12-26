Backends
---

aaiclick runs on two backend pairs. The Object and task APIs are the same on
both; these are the differences.

| Concern                         | Local: chdb + SQLite                            | Distributed: ClickHouse + PostgreSQL         |
|---------------------------------|-------------------------------------------------|----------------------------------------------|
| Processes                       | one: `local start` runs server and both workers | server, execution workers, background worker |
| Auth                            | off: a synthetic admin, bound to `127.0.0.1`    | required: session or API token <!-- req: deploy, modes, login, admin: in local mode every caller is an admin, over REST and over MCP --> |
| Container runners               | none: tasks run in a child process              | `AAICLICK_RUNNER=docker` or `kubernetes`     |
| Local file paths                | read and export                                 | raise: a server would use its own disk <!-- req: deploy, modes, local files: local file paths can be read and written with chdb, and are refused with a server --> |
| `.bz2` export                   | raises `ValueError`                             | supported <!-- req: deploy, modes, bz2: export to .bz2 is refused with chdb --> |
| S3 `connection=` named sessions | ignored                                         | used <!-- req: deploy, modes, cloud round trip: a file exported to the cloud can be opened again on both backends --> |
| `QueryStats`                    | `read_rows`, `read_bytes`, `elapsed_s` only     | also result and written counts <!-- req: deploy, modes, query stats: chdb reports what a query read, and a server also what it wrote and returned --> |
| Change signal for live views    | in-process bus                                  | PostgreSQL `LISTEN` / `NOTIFY`               |

chdb holds one embedded engine per process. A nested context reuses the
outer client rather than opening a second session, <!-- req: object, context, one session: a nested orchestration context reuses the outer ClickHouse client --> and a session cannot be
reopened in the same process after cleanup — see
`docs/contributor/testing.md` — "chdb Session Constraint".
