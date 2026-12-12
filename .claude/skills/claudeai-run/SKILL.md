---
name: claudeai-run
description: Start the local ClickHouse, PostgreSQL, MinIO (S3) and Azurite (Azure Blob) services the distributed-backend and blob-storage tests need by running claudeai/run.sh. Use at the start of a new session, whenever the services are down (e.g. after a container suspend/resume), or when a test or spike needs an S3 or Azure endpoint or a Kubernetes cluster (opt-in `--k3s`).
disable-model-invocation: true
---

# claudeai-run Skill

Brings up the local distributed-backend services. `claudeai/run.sh` calls one
`claudeai/setup_<svc>.sh` per service; each installs its binary and on-disk state
under `.cache/` when missing, then starts it. That state survives a container
resume, but the processes don't — so each session must run it again.

Local mode (chdb + SQLite, the default URLs) needs none of this.

## Preflight: web environment only

These services are meant only for the Claude Code web (cloud) environment. Before
running anything, verify you're there — abort the skill if not:

```bash
[ "${CLAUDE_CODE_REMOTE:-}" = "true" ] || { echo "Not the Claude Code web environment — skipping claudeai-run."; exit 1; }
```

`CLAUDE_CODE_REMOTE=true` is set only in the remote/web container (`CLAUDECODE=1`
is set for any Claude Code session, local included, so don't gate on that). The
`claudeai/*.sh` scripts enforce the same guard via `claudeai/_guard.sh`; a
deliberate local run can override with `CLAUDEAI_ALLOW_LOCAL=1`.

## Start

```bash
claudeai/run.sh                              # all services, then migrations
claudeai/run.sh --clickhouse --postgres      # only the services the task needs
claudeai/run.sh --k3s                        # opt-in: a k3s cluster (never started by default)
```

Flags: `--clickhouse`, `--postgres`, `--minio`, `--azurite` — e.g. only
`--azurite` for a spike that needs an Azure endpoint. Migrations run only when
both databases are picked (or no flag is given). Idempotently starts (reusing
anything already up), with the same credentials as the CI services in
`.github/workflows/_test-reusable.yaml`:

1. **ClickHouse** — `:8123` (`default`/`click123`)
2. **PostgreSQL** — `:5432` (`aaiclick`/`secret`, db `aaiclick`)
3. **MinIO** — `:9100` (`minioadmin`/`minioadmin`, bucket `aaiclick-test`);
   built from source by `claudeai/setup_minio.sh` (~2 min once — MinIO no
   longer publishes binaries, images or `mc`)
4. **Azurite** — `:10000` (Azure Blob emulator, dev account `devstoreaccount1`);
   ClickHouse gets the `s3_test` / `azurite_test` named collections from
   `docker/clickhouse/test/`
5. **Migrations** — `aaiclick migrate upgrade head` against both
6. **k3s** (`--k3s` only) — single-node cluster flagged like
   `.github/actions/setup-k3s` (traefik off, NodePorts 5000–32767,
   `localhost:5000` mirror); `kubectl` and the pinned `helm` are in
   `.cache/k3s/`, `env.sh` exports `KUBECONFIG`. docker.io pulls go to
   `mirror.gcr.io` first (Docker Hub `429`s the shared egress IP). Opt-in
   because the e2e chart's NodePorts take `:5432` / `:8123`

Prints `[run] up: <services>` on success. A failure exits non-zero with a
`[<svc>] error:` line pointing at its log under `.cache/`.

## Use

`env.sh` is all or nothing: it points tests at every service, Azurite included,
so run `claudeai/run.sh` (no flags) first each session. With it sourced, a stopped service
fails its tests instead of falling back (e.g. `test_blob.py` no longer starts
its own Azurite).

```bash
source claudeai/env.sh   # AAICLICK_CH_URL, AAICLICK_SQL_URL, AAICLICK_JWT_SECRET, AWS_*, AAICLICK_TEST_AZURITE_ENDPOINT
uv run --frozen --extra test pytest aaiclick/
```

Blob tests on both backends (S3 via in-process moto, Azure via the shared Azurite):

```bash
uv run --frozen --extra test pytest aaiclick/data/object/test_blob.py
env -u AAICLICK_CH_URL -u AAICLICK_SQL_URL uv run --frozen --extra test pytest aaiclick/data/object/test_blob.py
```

Blob URLs carry no credentials: ClickHouse and chdb read `AWS_ACCESS_KEY_ID` /
`AWS_SECRET_ACCESS_KEY` from the environment by default. MinIO needs
bucket-style `http://localhost:9100/bucket/key` URLs; `s3://` resolves to AWS.
List a bucket without `mc`:

```bash
curl --aws-sigv4 aws:amz:us-east-1:s3 --user minioadmin:minioadmin http://localhost:9100/aaiclick-test/
```

## Kubernetes e2e suite

`claudeai/k8s_e2e.sh` runs `test_e2e/kubernetes/` like
`_kubernetes-e2e-reusable.yaml`: k3s, the e2e chart, dockerd, buildkitd, the
git daemon, wheel + base image, migrations, then pytest. Needs the local
ClickHouse / Postgres stopped (the chart's NodePorts take their ports).

```bash
claudeai/k8s_e2e.sh              # all but the JVM tests (~10 min)
claudeai/k8s_e2e.sh -k smoke     # pytest args replace the default -k "not jvm"
claudeai/k8s_e2e.sh stop
```

Build containers don't trust the session proxy's CA, so the script copies every
wheel the images install into the in-cluster pypiserver; the JVM tests need
Maven Central from inside `docker build` and stay skipped. Logs:
`.cache/k8s-e2e/*.log`.

## Stop

```bash
claudeai/run.sh stop [--<svc> ...]   # all, or only these
```

## If a service won't start

`run.sh` installs whatever binary or cluster is missing (fresh container). To
start over, stop the services, delete `.cache/clickhouse`,
`.cache/postgres`, `.cache/minio`, `.cache/azurite` or `.cache/k3s`, then re-run.

Per-service logs: `.cache/clickhouse.log`, `.cache/postgres/postgres.log`,
`.cache/minio.log`, `.cache/azurite.log`, `.cache/migrate.log`, `.cache/k3s.log`.
