#!/usr/bin/env bash
# Start (or `stop`) the local services the CI test jobs use. Each is opt-in:
# pass a flag per service the task needs (no flags prints the list). Each
# claudeai/setup_<svc>.sh reuses a running server, installs under .cache/ when
# missing, then starts it. Processes do not survive a container resume, so run
# this each session.
#
# Usage:
#   claudeai/run.sh --<svc> ...        # e.g. --clickhouse --postgres
#   claudeai/run.sh stop [--<svc> ...] # stop all, or only these
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$here/_guard.sh"

# One entry per claudeai/setup_<svc>.sh; stopped in reverse order.
services=(clickhouse postgres minio azurite k3s)

usage() {
  cat >&2 <<EOF
usage: $0 [start|stop] --<svc> ...   (stop without flags stops all)
  --clickhouse --postgres  :8123 / :5432, distributed-backend tests; both picked -> migrations
  --minio                  :9100, S3 for manual blob checks (tests use in-process moto)
  --azurite                :10000, Azure Blob emulator shared by test_blob.py
  --k3s                    k3s cluster + Helm (claudeai/k8s_e2e.sh); its e2e chart takes :5432 / :8123
EOF
  exit 2
}

action=start picked=()
for arg in "$@"; do
  case "$arg" in
    start|stop) action="$arg" ;;
    --?*) [[ " ${services[*]} " == *" ${arg#--} "* ]] || usage; picked+=("${arg#--}") ;;
    *) usage ;;
  esac
done
# Filter rather than copy, so a repeated flag does not start a service twice.
if ((${#picked[@]})); then
  all=("${services[@]}") services=()
  for svc in "${all[@]}"; do [[ " ${picked[*]} " == *" $svc "* ]] && services+=("$svc"); done
fi

if [ "$action" = stop ]; then
  for ((i = ${#services[@]} - 1; i >= 0; i--)); do "$here/setup_${services[i]}.sh" stop || true; done
  echo "[run] stopped: ${services[*]}"
  exit 0
fi
((${#picked[@]})) || usage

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
# After the start: env.sh exports only the endpoints that answer.
. "$here/env.sh"
(cd "$here/.." && uv run --frozen python -m aaiclick migrate upgrade head >"$cache/migrate.log" 2>&1) \
  || { echo "[migrate] error: see $cache/migrate.log" >&2; exit 1; }
echo "[migrate] schema at head — source claudeai/env.sh to point tests at them"
