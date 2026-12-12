#!/usr/bin/env bash
# Start (or `stop`) the local distributed-backend services the CI test jobs
# use: ClickHouse on :8123, PostgreSQL on :5432, MinIO (S3) on :9100 and
# Azurite (Azure Blob) on :10000, then apply migrations. Each
# claudeai/setup_<svc>.sh reuses a running server, installs under .cache/ when
# missing, then starts it. Processes do not survive a container resume, so run
# this each session.
#
# Usage:
#   claudeai/run.sh                    # start all, then migrate
#   claudeai/run.sh --<svc> ...        # start only these, e.g. --minio --azurite;
#                                      # migrates when clickhouse and postgres are both picked
#   claudeai/run.sh stop [--<svc> ...] # stop all, or only these
#   claudeai/run.sh --k3s              # opt-in only: a k3s cluster
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$here/_guard.sh"
. "$here/env.sh"

# One entry per claudeai/setup_<svc>.sh; stopped in reverse order.
services=(clickhouse postgres minio azurite)
# Opt-in by flag: the e2e chart's NodePorts take :5432 and :8123.
optional=(k3s)

usage() { echo "usage: $0 [start|stop] [--<svc> ...]; svc: ${services[*]} ${optional[*]}" >&2; exit 2; }

action=start picked=()
for arg in "$@"; do
  case "$arg" in
    start|stop) action="$arg" ;;
    --?*) [[ " ${services[*]} ${optional[*]} " == *" ${arg#--} "* ]] || usage; picked+=("${arg#--}") ;;
    *) usage ;;
  esac
done
# Filter rather than copy, so a repeated flag does not start a service twice.
if ((${#picked[@]})); then
  all=("${services[@]}" "${optional[@]}") services=()
  for svc in "${all[@]}"; do [[ " ${picked[*]} " == *" $svc "* ]] && services+=("$svc"); done
fi

if [ "$action" = stop ]; then
  ((${#picked[@]})) || services+=("${optional[@]}")
  for ((i = ${#services[@]} - 1; i >= 0; i--)); do "$here/setup_${services[i]}.sh" stop || true; done
  echo "[run] stopped: ${services[*]}"
  exit 0
fi

# Independent, so start them together; each logs with its own [svc] prefix.
pids=()
for svc in "${services[@]}"; do "$here/setup_$svc.sh" & pids+=($!); done
failed=0
for pid in "${pids[@]}"; do wait "$pid" || failed=1; done
[ "$failed" = 0 ] || { echo "[run] error: a service failed to start; see its [svc] error above" >&2; exit 1; }

echo "[run] up: ${services[*]}"
# Migrations need both databases.
[[ " ${services[*]} " == *" clickhouse "* && " ${services[*]} " == *" postgres "* ]] || exit 0

cache="$here/../.cache"
mkdir -p "$cache"

(cd "$here/.." && uv run --frozen python -m aaiclick migrate upgrade head >"$cache/migrate.log" 2>&1) \
  || { echo "[migrate] error: see $cache/migrate.log" >&2; exit 1; }
echo "[migrate] schema at head — source claudeai/env.sh to point tests at them"
