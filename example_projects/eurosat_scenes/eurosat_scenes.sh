#!/usr/bin/env bash
# EuroSAT Scenes — Kubernetes mode: the official aaiclick Helm chart with
# in-cluster ClickHouse + PostgreSQL on a local k3d cluster, every task a Pod
# running the image built from ./Dockerfile. Needs docker, k3d, kubectl and helm.
# Creates the k3d cluster and its registry when missing, as k3d's registry guide
# does (https://k3d.io/stable/usage/registries/), and pushes the image there.
# Runs the released aaiclick chart and images, not this checkout.
#
# Writes out/report.html, rendered by the job's last task: training metrics, scene
# class share, the WorldCover check, a land-cover map and example tiles.
#
# Usage: [AAICLICK_VERSION=X.Y.Z] ./eurosat_scenes.sh [--set KEY=VALUE ...]   (default: the latest release)
#   e.g. ./eurosat_scenes.sh --set infer_tiles=all --set scenes=2
set -euo pipefail
cd "$(dirname "$0")"

CHART=oci://ghcr.io/kolodkin/charts/aaiclick
# The latest aaiclick release unless AAICLICK_VERSION pins one:
# chart, server, worker and task image base all use this version.
VERSION=$(helm show chart "$CHART" ${AAICLICK_VERSION:+--version "$AAICLICK_VERSION"} | awk '/^version:/{print $2}')
echo "aaiclick $VERSION"
CLUSTER=aaiclick
REGISTRY=aaiclick-registry.localhost
PORT=5050

k3d registry get "k3d-$REGISTRY" >/dev/null 2>&1 || k3d registry create "$REGISTRY" --port "$PORT"
k3d cluster get "$CLUSTER" >/dev/null 2>&1 \
  || k3d cluster create "$CLUSTER" --registry-use "k3d-$REGISTRY:$PORT" --k3s-arg "--disable=traefik@server:0" --wait
kubectl config use-context "k3d-$CLUSTER"

# Push by localhost, pull by the name the nodes know the registry by; the digest
# makes Pods pull each rebuild.
docker build ${SSL_CERT_FILE:+--secret "id=ca,src=$SSL_CERT_FILE"} --build-arg "AAICLICK_VERSION=$VERSION" -t "localhost:$PORT/eurosat-scenes" .
docker push -q "localhost:$PORT/eurosat-scenes"
DIGEST=$(docker inspect --format '{{index .RepoDigests 0}}' "localhost:$PORT/eurosat-scenes")
IMAGE="k3d-$REGISTRY:$PORT/eurosat-scenes@${DIGEST#*@}"

# k3d's local-path storage is single-node, hence ReadWriteOnce for the cache volume.
helm upgrade --install aaiclick "$CHART" --version "$VERSION" \
  --set bundled.postgres.enabled=true \
  --set bundled.clickhouse.enabled=true \
  --set cache.enabled=true \
  --set "cache.accessModes={ReadWriteOnce}" \
  --wait --timeout 15m
# Task Pods request 1 CPU each, so chunks beyond the node's cores wait Pending
# for a whole round; the default 900s Pending timeout would fail them.
kubectl set env deploy/aaiclick-worker AAICLICK_K8S_PENDING_TIMEOUT=7200
kubectl rollout status deploy/aaiclick-worker --timeout=5m

aaiclick() { kubectl exec deploy/aaiclick-server -- python -m aaiclick "$@"; }
aaiclick register-job eurosat_scenes.eurosat_scenes_pipeline --name eurosat_scenes --image "$IMAGE" --replace
aaiclick run-job eurosat_scenes --progress --timeout 7200 "$@"

mkdir -p out
aaiclick data export report_html --scope job:eurosat_scenes > out/report.html
echo "$PWD/out/report.html"
