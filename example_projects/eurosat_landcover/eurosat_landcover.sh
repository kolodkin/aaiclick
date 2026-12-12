#!/usr/bin/env bash
# EuroSAT Land-Cover — distributed mode: ClickHouse + PostgreSQL servers at
# AAICLICK_CH_URL / AAICLICK_SQL_URL, with WORKERS execution workers (default 4)
# running the embed chunks in parallel.
#
# The first run downloads ~600 MB of CLIP weights (kept in the global clip
# cache) and ~175 MB of Parquet.
#
# Usage: ./eurosat_landcover.sh [--set KEY=VALUE ...]
#   e.g. WORKERS=8 ./eurosat_landcover.sh --set embed_chunks=8 --set infer_tiles=all
set -euo pipefail
cd "$(dirname "$0")"
PYTHON="${PYTHON:-uv run python}"

: "${AAICLICK_CH_URL:?set to a ClickHouse server, e.g. clickhouse://default:pass@localhost:8123/default}"
: "${AAICLICK_SQL_URL:?set to PostgreSQL, e.g. postgresql+asyncpg://aaiclick:secret@localhost:5432/aaiclick}"
$PYTHON -m aaiclick migrate upgrade head

WORKERS="${WORKERS:-4}"
[[ $WORKERS =~ ^[1-9][0-9]*$ ]] || { echo "WORKERS must be a whole number >= 1, got '$WORKERS'" >&2; exit 2; }
CORES="$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN)"
# The workers share this machine's cores: without a cap each CLIP task starts one
# torch thread per core, and the oversubscribed threads run several times slower.
export OMP_NUM_THREADS="${OMP_NUM_THREADS:-$(( CORES / WORKERS > 0 ? CORES / WORKERS : 1 ))}"

$PYTHON -m aaiclick background start & PIDS=($!)
# A worker runs one task at a time, so one worker per embed chunk runs them together.
for _ in $(seq "$WORKERS"); do
  $PYTHON -m aaiclick execution-worker start & PIDS+=($!)
done
trap 'kill "${PIDS[@]}" 2>/dev/null || true; wait 2>/dev/null || true' EXIT

$PYTHON -m aaiclick run-job eurosat_landcover.eurosat_landcover_pipeline --progress "$@"
