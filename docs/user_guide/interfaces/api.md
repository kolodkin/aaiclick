REST API
---

The [server](../deployment.md) serves the same operations as the
[CLI](cli.md) and the [MCP server](mcp.md) as JSON over HTTP.

# Connect

Every route sits under `/api/v0` on the server's address:

```bash
curl http://127.0.0.1:5255/api/v0/jobs?limit=1
# → {"items":[],"total":0,"next_cursor":null}
```

List routes return a page of `items` with the `total`. Most take `limit` and
`offset`; the OpenAPI schema shows each route's parameters.

# Authentication

Local mode needs no credential. In distributed mode send an
[API token](../access.md#api-tokens) or a session access token:

```bash
curl -H "Authorization: Bearer $AAICLICK_TOKEN" https://aaiclick.example.com/api/v0/jobs
```

# Versioning

`v0` in the path is the contract version. A breaking change to a route bumps
it; the [contracts page][contracts] has the rule.

# Errors

A failed request returns a problem document with the matching HTTP status:

```bash
curl http://127.0.0.1:5255/api/v0/jobs/nope
# → {"title":"Not Found","status":404,"detail":"Job not found: nope","code":"not_found"}
```

`code` is stable and safe to branch on; `detail` is for people.

# OpenAPI

The schema is at `/api/v0/openapi.json`, with Swagger UI at `/api/v0/docs`.

# Resources

| Resource                           | Routes under `/api/v0`                  | Reference              |
|------------------------------------|-----------------------------------------|------------------------|
| Jobs                               | `/jobs`, `/registered-jobs`             | [Jobs][api-jobs]       |
| Tasks                              | `/tasks`                                | [Tasks][api-tasks]     |
| Objects and dashboards             | `/objects`, `/viewer`                   | [Objects][api-objects] |
| Workers                            | `/execution-workers`                    | [Workers][api-workers] |
| Sessions, tokens, users, audit log | `/auth`, `/users`, `/invites`, `/audit` | [Auth][api-auth]       |
| Sandbox                            | `/sandbox`                              | [Sandbox][api-sandbox] |

Lineage has no REST route: agents reach it through the
[MCP server](mcp.md) ([Lineage][api-lineage]).

[contracts]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/contracts.md
[api-jobs]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/jobs.md
[api-tasks]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/tasks.md
[api-objects]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/objects.md
[api-lineage]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/lineage.md
[api-workers]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/workers.md
[api-auth]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/auth.md
[api-sandbox]: https://github.com/kolodkin/aaiclick/blob/main/docs/architecture/api/sandbox.md
