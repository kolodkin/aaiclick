#!/usr/bin/env bash
# Run the kubernetes e2e suite (test_e2e/kubernetes/) the way
# .github/workflows/_kubernetes-e2e-reusable.yaml does, in one command. Each
# step reuses what is already up: k3s + Helm (setup_k3s.sh), the e2e chart,
# dockerd, buildkitd, the git daemon. `stop` tears them down.
#
# Session differences from CI:
#   - Build containers do not trust the session proxy's CA, so pip inside them
#     cannot reach PyPI. Every wheel the images install is downloaded on the
#     host and copied into the in-cluster pypiserver, so pip never leaves it.
#   - docker.io pulls (dockerd, buildkitd) go to mirror.gcr.io first: Docker
#     Hub rate-limits the session's shared egress IP.
#   - The JVM tests are skipped by default: their image runs Maven in
#     `docker build`, which cannot reach Maven Central for the same reason.
#
# Usage:
#   claudeai/k8s_e2e.sh                  # pytest -k "not jvm"
#   claudeai/k8s_e2e.sh -k smoke         # pytest args replace the default -k
#   claudeai/k8s_e2e.sh stop
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$here/_guard.sh"
. "$here/_stop.sh"

root="$(cd "$here/.." && pwd)"
cache="$root/.cache"
dir="$cache/k8s-e2e"
gitsrv="$dir/gitsrv"
KUBECONFIG="$(. "$here/env.sh" && echo "$KUBECONFIG")"
export KUBECONFIG PATH="$cache/k3s:$PATH"
log() { echo "[k8s-e2e] $*"; }
die() { echo "[k8s-e2e] error: $*" >&2; exit 1; }

if [ "${1:-}" = "stop" ]; then
  docker rm -f buildkitd >/dev/null 2>&1 || true
  pkill -f "git.daemon .*--base-path=$gitsrv" || true
  "$here/run.sh" stop --k3s
  stop_pidfile dockerd /var/run/docker.pid
  exit 0
fi

# The chart's NodePorts (5432, 8123) would shadow run.sh's local databases.
for pf in "$cache/clickhouse/clickhouse.pid" "$cache/postgres/data/postmaster.pid"; do
  if [ -s "$pf" ] && kill -0 "$(head -1 "$pf")" 2>/dev/null; then
    die "a local database from run.sh holds a chart port; run: claudeai/run.sh stop --clickhouse --postgres"
  fi
done

mkdir -p "$dir"
"$here/run.sh" --k3s

start_dockerd() {
  nohup dockerd --registry-mirror=https://mirror.gcr.io >"$cache/dockerd.log" 2>&1 &
  disown
  for _ in $(seq 1 60); do docker info >/dev/null 2>&1 && return 0; sleep 1; done
  return 1
}
# The first start after a container restart can time out on its containerd
# while it reaps the old containers; the second one comes up.
docker info >/dev/null 2>&1 || start_dockerd || start_dockerd || die "dockerd not ready; see $cache/dockerd.log"

# --- cluster: cache volume + dependency services ---------------------------
install -d -m 777 /tmp/aaiclick-cache
kubectl apply -f - >/dev/null <<'EOF'
apiVersion: v1
kind: PersistentVolume
metadata: { name: aaiclick-cache }
spec:
  capacity: { storage: 1Gi }
  accessModes: [ReadWriteMany]
  storageClassName: ""
  persistentVolumeReclaimPolicy: Retain
  hostPath: { path: /tmp/aaiclick-cache }
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: { name: aaiclick-cache }
spec:
  accessModes: [ReadWriteMany]
  storageClassName: ""
  volumeName: aaiclick-cache
  resources: { requests: { storage: 1Gi } }
EOF
helm upgrade --install aaiclick-e2e "$root/test_e2e/kubernetes/chart" --wait --timeout 5m >/dev/null
grep -q aaiclick-postgres /etc/hosts || echo "127.0.0.1 aaiclick-postgres aaiclick-clickhouse" >>/etc/hosts
log "chart up"

# --- builders: buildkitd + git daemon --------------------------------------
if ! docker exec buildkitd buildctl --addr tcp://127.0.0.1:1234 debug workers >/dev/null 2>&1; then
  docker rm -f buildkitd >/dev/null 2>&1 || true
  mkdir -p "$dir/buildkit"
  printf '[registry."localhost:5000"]\n  http = true\n  insecure = true\n[registry."docker.io"]\n  mirrors = ["mirror.gcr.io"]\n' \
    >"$dir/buildkit/buildkitd.toml"
  docker run -d --name buildkitd --privileged --network host -v "$dir/buildkit:/etc/buildkit" \
    -v /root/.ccr/ca-bundle.crt:/etc/ssl/certs/ca-certificates.crt:ro \
    moby/buildkit:v0.33.1 --addr tcp://127.0.0.1:1234 >/dev/null
  for _ in $(seq 1 30); do
    docker exec buildkitd buildctl --addr tcp://127.0.0.1:1234 debug workers >/dev/null 2>&1 && break
    sleep 1
  done
fi
# Fresh repos each run: the fixtures `git clone --bare` into it.
rm -rf "$gitsrv" && mkdir -p "$gitsrv"
pgrep -f "git.daemon .*--base-path=$gitsrv" >/dev/null \
  || git daemon --reuseaddr --listen=127.0.0.1 --port=9418 --base-path="$gitsrv" \
    --export-all --enable=receive-pack --detach
log "buildkitd + git daemon up"

# --- wheel under test + every wheel the images install ----------------------
cd "$root"
rm -rf dist
uv sync --frozen --extra test --python 3.11 >"$dir/build.log" 2>&1 && uv build >>"$dir/build.log" 2>&1 \
  || die "wheel build failed; see $dir/build.log"
version="$(uv run --no-project python -c "import importlib.metadata as m; print(m.version('aaiclick-client'))")"
wheels="$dir/wheels"
mkdir -p "$wheels"
cp dist/*.whl "$wheels/"
python_of() { sed -n 's/^FROM python:\([0-9.]*\)-slim.*/\1/p' "$1"; }
download() {  # download <python> <requirement>...
  local py="$1"; shift
  uvx pip download -q "$@" --find-links dist -d "$wheels" \
    --python-version "$py" --implementation cp --abi "cp${py/./}" --only-binary=:all: \
    --platform manylinux_2_28_x86_64 --platform manylinux_2_17_x86_64 --platform manylinux2014_x86_64 \
    >>"$dir/build.log" 2>&1 || die "wheel download for Python $py failed; see $dir/build.log"
}
# The base image installs [all]; job images (fixture Dockerfile, same Python
# as the docker_scaffold template) install the client, then build the user
# repo with setuptools.
download "$(python_of docker/Dockerfile)" "aaiclick-client[all]==$version"
download "$(python_of test_e2e/fixtures/sample_job/Dockerfile)" "aaiclick-client[clickhouse]==$version" "setuptools>=68"
# kubectl cp, not HTTP upload: pypiserver rejects some multipart uploads.
pod="$(kubectl get pod -l app=aaiclick-pypiserver -o name | head -1)"
kubectl cp "$wheels/." "${pod#pod/}:/data/packages"
# Its workers cache listings and digests; restart them to see the new files.
kubectl exec "$pod" -- sh -c "kill \$(ps -o pid= -o args= | awk '\$1 != 1 && /[p]ypi-server/ {print \$1}')"
listed() { curl -fs --noproxy '*' "localhost:8080/simple/aaiclick-client/" | grep -qF "$version"; }
for _ in $(seq 1 30); do listed && break; sleep 1; done
listed || die "test pypi does not list aaiclick-client $version"
log "test pypi has aaiclick-client $version and $(ls "$wheels" | wc -l) wheels"

# --- base image + migrations -------------------------------------------------
docker build --network=host -f docker/Dockerfile --build-arg AAICLICK_VERSION="$version" \
  --build-arg PIP_INDEX_URL="http://localhost:8080/simple/" -t localhost:5000/aaiclick-e2e-base:local docker/ \
  >"$dir/base-image.log" 2>&1 || die "base image build failed; see $dir/base-image.log"
docker push -q localhost:5000/aaiclick-e2e-base:local >/dev/null
export AAICLICK_SQL_URL="postgresql+asyncpg://aaiclick:secret@aaiclick-postgres:5432/aaiclick"
export AAICLICK_CH_URL="clickhouse://default:click123@aaiclick-clickhouse:8123/default"
uv run --no-project python -m aaiclick migrate upgrade head >"$dir/migrate.log" 2>&1 \
  || die "migrations failed; see $dir/migrate.log"
log "base image pushed, schema at head; running pytest"

# --- the suite: the workflow's env and pytest flags --------------------------
export AAICLICK_JOB_WAIT_TIMEOUT=600 VIRTUAL_ENV="$root/.venv"
export AAICLICK_E2E_GIT_DAEMON_BASE="$gitsrv" AAICLICK_E2E_GIT_DAEMON_PORT=9418
export AAICLICK_RUNNER=kubernetes AAICLICK_REGISTRY=localhost:5000
export AAICLICK_BASE_IMAGE=localhost:5000/aaiclick-e2e-base:local AAICLICK_BUILDKIT_ADDR=tcp://127.0.0.1:1234
export AAICLICK_PIP_INDEX_URL=http://host.docker.internal:8080/simple/ AAICLICK_PIP_TRUSTED_HOST=host.docker.internal
export AAICLICK_DOCKER_BUILD_ADD_HOST=host.docker.internal:host-gateway
export AAICLICK_CACHE_DIR=/tmp/aaiclick-cache AAICLICK_K8S_CACHE_PVC=aaiclick-cache
args=("$@")
((${#args[@]})) || args=(-k "not jvm")
exec uv run --no-project pytest test_e2e/kubernetes/ -m kubernetes_e2e -n 0 -v -s \
  -o asyncio_mode=auto -o asyncio_default_fixture_loop_scope=module \
  -o asyncio_default_test_loop_scope=module -o log_cli=true -o log_cli_level=INFO "${args[@]}"
