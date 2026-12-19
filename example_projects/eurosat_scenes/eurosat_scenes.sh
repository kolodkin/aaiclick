#!/usr/bin/env bash
# EuroSAT Scenes — Kubernetes mode: the official aaiclick Helm chart with
# in-cluster ClickHouse + PostgreSQL on a running single-node k3s, every task a
# Pod running the image built from ./Dockerfile and pushed to the chart's dev
# registry. Needs kubectl, helm and docker, and k3s started with the registry
# mirror (see MIRROR below), e.g. with .github/actions/setup-k3s.
# Runs the released aaiclick chart and images, not this checkout.
#
# Writes out/report.html, rendered by the job's last task: training metrics, scene
# class share, the WorldCover check, a land-cover map and example tiles.
#
# Usage: [AAICLICK_VERSION=0.0.35] ./eurosat_scenes.sh [--set KEY=VALUE ...]
#   e.g. ./eurosat_scenes.sh --set infer_tiles=all --set scenes=2
set -euo pipefail
cd "$(dirname "$0")"

CHART=oci://ghcr.io/kolodkin/charts/aaiclick
# The latest aaiclick release unless AAICLICK_VERSION pins one (0.0.35 or later):
# chart, server, worker and task image base all use this version.
VERSION=$(helm show chart "$CHART" ${AAICLICK_VERSION:+--version "$AAICLICK_VERSION"} | awk '/^version:/{print $2}')
echo "aaiclick $VERSION"
export KUBECONFIG="${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}"

kubectl get nodes >/dev/null 2>&1 || { echo "No k3s cluster readable at $KUBECONFIG: start k3s first (see the header)" >&2; exit 1; }

# The node's containerd pulls from the dev registry by its Service name, which
# only this mirror resolves; k3s reads it at start.
MIRROR=/etc/rancher/k3s/registries.yaml
grep -qs '"aaiclick-registry:5000"' "$MIRROR" || {
  cat >&2 <<EOF
Write $MIRROR, then restart k3s:
mirrors:
  "aaiclick-registry:5000":
    endpoint:
      - "http://127.0.0.1:30500"
EOF
  exit 1
}

# local-path storage is single-node, hence ReadWriteOnce for the cache volume.
helm upgrade --install aaiclick "$CHART" --version "$VERSION" \
  --set devDependencies.enabled=true \
  --set devDependencies.registry.enabled=true \
  --set cache.enabled=true \
  --set "cache.accessModes={ReadWriteOnce}" \
  --wait --timeout 15m
kubectl get deploy/aaiclick-registry >/dev/null 2>&1 \
  || { echo "aaiclick $VERSION has no dev registry: use 0.0.35 or later" >&2; exit 1; }

# Push through the registry's NodePort; Pods pull by its Service name. The tag
# is the image ID: a node that already holds a tag does not pull it again.
docker build ${SSL_CERT_FILE:+--secret "id=ca,src=$SSL_CERT_FILE"} --build-arg "AAICLICK_VERSION=$VERSION" -t eurosat-scenes .
TAG=$(docker image inspect -f '{{.Id}}' eurosat-scenes | cut -d: -f2 | cut -c1-12)
docker tag eurosat-scenes "localhost:30500/eurosat-scenes:$TAG"
docker push "localhost:30500/eurosat-scenes:$TAG"
IMAGE="aaiclick-registry:5000/eurosat-scenes:$TAG"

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
