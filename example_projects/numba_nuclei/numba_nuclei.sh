#!/usr/bin/env bash
# Numba Nuclei — distributed mode: ClickHouse + PostgreSQL servers at
# AAICLICK_CH_URL / AAICLICK_SQL_URL, with WORKERS execution workers (default 4)
# on this machine processing photo batches in parallel.
#
# The first run downloads ~80 MB of photos (kept in the global bbbc039 cache).
#
# Usage: ./numba_nuclei.sh [--set KEY=VALUE ...]
#   e.g. WORKERS=8 ./numba_nuclei.sh --set batch_size=10
set -euo pipefail
cd "$(dirname "$0")"
PYTHON="${PYTHON:-uv run python}"

: "${AAICLICK_CH_URL:?set to a ClickHouse server, e.g. clickhouse://default:pass@localhost:8123/default}"
: "${AAICLICK_SQL_URL:?set to PostgreSQL, e.g. postgresql+asyncpg://aaiclick:secret@localhost:5432/aaiclick}"
$PYTHON -m aaiclick migrate upgrade head

WORKERS="${WORKERS:-4}"
[[ $WORKERS =~ ^[1-9][0-9]*$ ]] || { echo "WORKERS must be a whole number >= 1, got '$WORKERS'" >&2; exit 2; }

$PYTHON -m aaiclick background start & PIDS=($!)
# A worker runs one task at a time, so WORKERS batches run together.
for _ in $(seq "$WORKERS"); do
  $PYTHON -m aaiclick execution-worker start & PIDS+=($!)
done
trap 'kill "${PIDS[@]}" 2>/dev/null || true; wait 2>/dev/null || true' EXIT

$PYTHON -m aaiclick run-job numba_nuclei.numba_nuclei --progress "$@"
