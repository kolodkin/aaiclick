#!/usr/bin/env bash
# Ensure a local k3s cluster is running, flagged like .github/actions/setup-k3s
# plus the e2e workflow's NodePort range and localhost:5000 mirror. Reuses one
# already up; otherwise downloads k3s and the pinned Helm into .cache/k3s/
# (once) and starts it. `stop` stops it with its pods. kubectl and helm are
# in .cache/k3s/, with the KUBECONFIG env.sh exports.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$here/_guard.sh"
. "$here/_stop.sh"
. "$here/env.sh"

cache="$(cd "$here/.." && pwd)/.cache"
dir="$cache/k3s"
pidfile="$dir/k3s.pid"
up() { "$dir/kubectl" get --raw=/readyz >/dev/null 2>&1; }
killtree() { for p in "$@"; do killtree $(pgrep -P "$p"); kill -9 "$p" 2>/dev/null || true; done; }

if [ "${1:-}" = "stop" ]; then
  stop_pidfile k3s "$pidfile"
  # Pods outlive the server in their containerd shims.
  killtree $(pgrep -f "containerd-shim.* -address /run/k3s/containerd/" || true)
  exit 0
fi

if up; then
  echo "[k3s] already up"
  exit 0
fi

mkdir -p "$dir/data/agent/etc/containerd/config-v3.toml.d"
if [ ! -x "$dir/k3s" ]; then
  # The stable channel, like the get.k3s.io install CI runs.
  version="${K3S_VERSION:-$(curl -fs -o /dev/null -w '%{redirect_url}' https://update.k3s.io/v1-release/channels/stable | sed 's#.*/##')}"
  curl -fL --progress-bar -o "$dir/k3s.tmp" "https://github.com/k3s-io/k3s/releases/download/${version/+/%2B}/k3s"
  chmod +x "$dir/k3s.tmp"
  mv "$dir/k3s.tmp" "$dir/k3s"
  ln -sf k3s "$dir/kubectl"
  echo "[k3s] installed $("$dir/k3s" --version | head -1)"
fi
if [ ! -x "$dir/helm" ]; then
  # The version .github/actions/setup-helm pins; bump the two together.
  curl -fsSL "https://get.helm.sh/helm-${HELM_VERSION:-v3.16.2}-linux-amd64.tar.gz" \
    | tar -xzO linux-amd64/helm >"$dir/helm.tmp"
  chmod +x "$dir/helm.tmp"
  mv "$dir/helm.tmp" "$dir/helm"
  echo "[k3s] installed helm $("$dir/helm" version --short)"
fi

# The sandbox refuses a negative oom_score_adj, which runc sets on every pod;
# this caps it at the server's own (0).
printf "version = 3\n[plugins.'io.containerd.cri.v1.runtime']\n  restrict_oom_score_adj = true\n" \
  >"$dir/data/agent/etc/containerd/config-v3.toml.d/oom.toml"
# Docker Hub rate-limits the session's shared egress IP (429); Google's
# mirror goes first, with Docker Hub as containerd's fallback.
cat >"$dir/registries.yaml" <<'YAML'
mirrors:
  "localhost:5000":
    endpoint:
      - "http://localhost:5000"
  # The helm e2e's registry (test_e2e/fixtures/helm/registry.yaml), by NodePort.
  "aaiclick-registry:5000":
    endpoint:
      - "http://127.0.0.1:30500"
  docker.io:
    endpoint:
      - "https://mirror.gcr.io"
YAML

# Images pull through the session proxy; the apiserver must reach the kubelet
# on the node IP directly. fail-cgroupv1=false: this container has cgroup v1.
np="$NO_PROXY,$(hostname -I | xargs | tr ' ' ',')"
NO_PROXY="$np" no_proxy="$np" nohup "$dir/k3s" server --disable=traefik --service-node-port-range=5000-32767 \
  --data-dir="$dir/data" --private-registry="$dir/registries.yaml" \
  --write-kubeconfig="$KUBECONFIG" --write-kubeconfig-mode=600 \
  --kubelet-arg=fail-cgroupv1=false >"$cache/k3s.log" 2>&1 &
echo $! >"$pidfile"
disown
for _ in $(seq 1 120); do up && "$dir/kubectl" -n kube-system get deploy/coredns >/dev/null 2>&1 && break; sleep 1; done
"$dir/kubectl" wait --for=condition=Ready node --all --timeout=120s >/dev/null \
  && "$dir/kubectl" -n kube-system rollout status deploy/coredns --timeout=180s >/dev/null \
  || { echo "[k3s] error: not ready; see $cache/k3s.log" >&2; exit 1; }
echo "[k3s] up (KUBECONFIG=$KUBECONFIG)"
