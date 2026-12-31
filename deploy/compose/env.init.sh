#!/bin/sh
# Write .env from .env.template: every KEY=change-me-... line gets a random value.
# --postgres / --clickhouse bundle that database with the stack: its compose
# profile is turned on, a password generated and its URLs written.
set -eu
cd "$(dirname "$0")"
postgres= clickhouse=
for arg in "$@"; do
  case $arg in
    --postgres) postgres=1 ;;
    --clickhouse) clickhouse=1 ;;
    *) echo "usage: sh env.init.sh [--postgres] [--clickhouse]" >&2; exit 2 ;;
  esac
done
[ -e .env ] && { echo ".env already exists; delete it to regenerate" >&2; exit 1; }
# A bundled database's URL points at it, so a URL set by hand names a second one.
given() { grep -q "^$1=." .env.template; }
if [ -n "$postgres" ] && given AAICLICK_SQL_URL; then
  echo "--postgres bundles PostgreSQL and writes its URL: clear AAICLICK_SQL_URL in .env.template, or drop the flag" >&2; exit 1
fi
if [ -n "$clickhouse" ] && given AAICLICK_CH_URL; then
  echo "--clickhouse bundles ClickHouse and writes its URL: clear AAICLICK_CH_URL in .env.template, or drop the flag" >&2; exit 1
fi
umask 077
trap 'rm -f .env.tmp' EXIT
# A plain assignment, so set -e aborts if openssl fails instead of writing an empty secret.
pg_password=$(openssl rand -hex 24)
ch_password=$(openssl rand -hex 24)
while IFS= read -r line || [ -n "$line" ]; do
  case $line in
    [A-Z]*=change-me-*)
      value=$(openssl rand -hex 24)
      printf '%s=%s\n' "${line%%=*}" "$value" ;;
    COMPOSE_PROFILES=)
      printf 'COMPOSE_PROFILES=%s\n' "${postgres:+postgres}${postgres:+${clickhouse:+,}}${clickhouse:+clickhouse}" ;;
    AAICLICK_SQL_URL=)
      if [ -n "$postgres" ]; then
        printf 'AAICLICK_PG_PASSWORD=%s\n' "$pg_password"
        printf 'AAICLICK_SQL_URL=postgresql+asyncpg://aaiclick:%s@postgres:5432/aaiclick\n' "$pg_password"
        printf 'AAICLICK_WORKER_SQL_URL=postgresql+asyncpg://aaiclick:%s@host.docker.internal:5432/aaiclick\n' "$pg_password"
      else printf '%s\n' "$line"; fi ;;
    AAICLICK_CH_URL=)
      if [ -n "$clickhouse" ]; then
        printf 'AAICLICK_CH_PASSWORD=%s\n' "$ch_password"
        printf 'AAICLICK_CH_URL=clickhouse://default:%s@clickhouse:8123/default\n' "$ch_password"
        printf 'AAICLICK_WORKER_CH_URL=clickhouse://default:%s@host.docker.internal:8123/default\n' "$ch_password"
      else printf '%s\n' "$line"; fi ;;
    *) printf '%s\n' "$line" ;;
  esac
done < .env.template > .env.tmp
# A flag acts on the template's empty COMPOSE_PROFILES= and URL lines: an
# edited or missing one would leave the database half set up.
wrote() { grep -q "^$1" .env.tmp; }
if [ -n "$postgres" ] && ! { wrote 'COMPOSE_PROFILES=.*postgres' && wrote AAICLICK_PG_PASSWORD=; }; then
  echo "--postgres needs empty COMPOSE_PROFILES= and AAICLICK_SQL_URL= lines in .env.template" >&2; exit 1
fi
if [ -n "$clickhouse" ] && ! { wrote 'COMPOSE_PROFILES=.*clickhouse' && wrote AAICLICK_CH_PASSWORD=; }; then
  echo "--clickhouse needs empty COMPOSE_PROFILES= and AAICLICK_CH_URL= lines in .env.template" >&2; exit 1
fi
mv .env.tmp .env
echo "Wrote .env (keep it out of git)"
grep '^AAICLICK_ADMIN_PASSWORD=' .env | sed 's/^AAICLICK_ADMIN_PASSWORD=/Admin login: admin \/ /'
