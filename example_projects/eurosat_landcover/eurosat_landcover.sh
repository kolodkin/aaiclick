#!/usr/bin/env bash
# EuroSAT Land-Cover — local mode: runs the whole job in this process on
# embedded chdb + SQLite under ~/.aaiclick. No servers, no workers.
#
# The first run downloads ~600 MB of CLIP weights (kept in
# ~/.aaiclick/cache/global/clip) and ~175 MB of Parquet.
#
# Usage: ./eurosat_landcover.sh [--params '{"train_per_class": 400, "infer_tiles": "all"}']
set -euo pipefail
cd "$(dirname "$0")"
PYTHON="${PYTHON:-uv run python}"

unset AAICLICK_CH_URL AAICLICK_SQL_URL
$PYTHON -m aaiclick setup >/dev/null
$PYTHON -m eurosat_landcover "$@"
