# Connection settings for the local services started by claudeai/run.sh.
# Same credentials as the CI services in .github/workflows/_test-reusable.yaml.
# Source it after run.sh, before running tests or examples. Each endpoint is
# exported only while its service answers and unset otherwise, so tests fall
# back to local mode (chdb + SQLite, their own Azurite) for the rest; source it
# again after starting or stopping a service.
_claudeai_up() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
if _claudeai_up 8123; then
  export AAICLICK_CH_URL="clickhouse://default:click123@localhost:8123/default"
else
  unset AAICLICK_CH_URL
fi
if _claudeai_up 5432; then
  export AAICLICK_SQL_URL="postgresql+asyncpg://aaiclick:secret@localhost:5432/aaiclick"
else
  unset AAICLICK_SQL_URL
fi
# Marks MinIO's http:// URLs as S3: a plain http(s):// URL opens as a public web file.
if _claudeai_up 9100; then export AAICLICK_S3_ENDPOINTS=http://localhost:9100; else unset AAICLICK_S3_ENDPOINTS; fi
# test_blob.py shares this Azurite instead of starting its own via npx.
if _claudeai_up 10000; then
  export AAICLICK_TEST_AZURITE_ENDPOINT=http://127.0.0.1:10000
else
  unset AAICLICK_TEST_AZURITE_ENDPOINT
fi
unset -f _claudeai_up

# Always set: the setup_<svc>.sh scripts read these before their service is up.
export AAICLICK_JWT_SECRET="local-dev-jwt-secret-key-at-least-32-bytes-long"
# MinIO's root pair (bucket aaiclick-test); ClickHouse lends it to S3 queries
# and chdb reads it from this environment.
export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin
# k3s from `claudeai/run.sh --k3s`; kubectl and helm are in .cache/k3s/.
export KUBECONFIG="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/.cache/k3s/kubeconfig.yaml"
