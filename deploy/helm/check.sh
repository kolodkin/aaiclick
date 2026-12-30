#!/usr/bin/env bash
# Render the chart several ways and assert on the output: lint, generated
# credentials, existingSecret, external database URLs, image tags.
set -euo pipefail
CHART="$(cd "$(dirname "$0")" && pwd)/aaiclick"

BUNDLED="--set bundled.postgres.enabled=true --set bundled.clickhouse.enabled=true"
# shellcheck disable=SC2086  # $BUNDLED is two flags, split on purpose
render() { helm template t "$CHART" "$@"; }
has() { grep -qF -- "$2" <<<"$1" || { echo "FAIL [$3]: missing: $2" >&2; exit 1; }; }
lacks() { if grep -qF -- "$2" <<<"$1"; then echo "FAIL [$3]: unexpected: $2" >&2; exit 1; fi; }

helm lint "$CHART" $BUNDLED

out=$(render $BUNDLED)
for s in "name: t-credentials" "jwt-secret:" "admin-password:" "pg-password:" "ch-password:" "sql-url:" "ch-url:" \
         "helm.sh/resource-policy: keep" "secretKeyRef:" "checksum/credentials:" "image: \"ghcr.io/kolodkin/aaiclick:0.0.0\""; do
  has "$out" "$s" generated
done
lacks "$out" "change-me" generated
grep -A1 -- "- name: AAICLICK_JWT_SECRET" <<<"$out" | grep -q "value:" && { echo "FAIL [generated]: inline JWT value" >&2; exit 1; }

out=$(render $BUNDLED --set auth.existingSecret=mine)
lacks "$out" "name: t-credentials" existingSecret
has "$out" "name: mine" existingSecret

out=$(render --set env.sqlUrl=postgresql+asyncpg://u:p@db/x --set env.chUrl=clickhouse://u:p@ch/x)
lacks "$out" "pg-password:" externalDb
lacks "$out" "ch-password:" externalDb
has "$out" "sql-url: $(printf %s 'postgresql+asyncpg://u:p@db/x' | base64 | tr -d '\n')" externalDb

out=$(render $BUNDLED --set images.server.tag=rc1)
has "$out" "image: \"ghcr.io/kolodkin/aaiclick:rc1\"" imageTag

# No database configured at all: fail the render, don't ship an empty URL.
if err=$(render 2>&1); then echo "FAIL [noDatabase]: rendered without any database" >&2; exit 1; fi
has "$err" "env.sqlUrl" noDatabase

# The checksum hashes inputs, not random output: two fresh renders agree.
sum() { render $BUNDLED -s templates/server.yaml | grep "checksum/credentials"; }
[ "$(sum)" = "$(sum)" ] || { echo "FAIL [checksum]: differs between identical renders" >&2; exit 1; }

# Cache volume: off by default. Enabled, the chart creates the claim, mounts it
# into the worker and names it for task Pods; an existing claim replaces it.
out=$(render $BUNDLED)
lacks "$out" "AAICLICK_K8S_CACHE_PVC" cacheOff
lacks "$out" "kind: PersistentVolumeClaim" cacheOff

out=$(render $BUNDLED --set cache.enabled=true)
for s in "kind: PersistentVolumeClaim" "claimName: \"aaiclick-cache\"" "name: AAICLICK_K8S_CACHE_PVC" \
         "value: \"aaiclick-cache\"" "name: AAICLICK_CACHE_DIR" "mountPath: \"/var/cache/aaiclick\"" \
         "fsGroup: 1000" "ReadWriteMany" "storage: \"20Gi\""; do
  has "$out" "$s" cacheOn
done

out=$(render $BUNDLED --set cache.enabled=true --set cache.existingClaim=mine)
has "$out" "claimName: \"mine\"" cacheExistingClaim
has "$out" "value: \"mine\"" cacheExistingClaim
lacks "$out" "kind: PersistentVolumeClaim" cacheExistingClaim

out=$(render $BUNDLED --set cache.enabled=true \
      --set githubApp.appId=1 --set githubApp.secretName=k -s templates/worker.yaml)
has "$out" "claimName: \"aaiclick-cache\"" cacheWithGithubApp
has "$out" "secretName: \"k\"" cacheWithGithubApp
[ "$(grep -c "fsGroup: 1000" <<<"$out")" = 1 ] || { echo "FAIL [cacheWithGithubApp]: fsGroup not rendered once" >&2; exit 1; }

# A registry the chart does not deploy: the worker pushes to env.registry, and a
# plain-HTTP one is listed for buildkitd, whose pod rolls when the list changes.
out=$(render $BUNDLED)
lacks "$out" "AAICLICK_REGISTRY" registryOff
lacks "$out" "AAICLICK_REGISTRY_INSECURE" registryOff
out=$(render $BUNDLED --set env.registry=my-registry:5000 --set env.registryInsecure=true \
      --set "buildkit.insecureRegistries={my-registry:5000}")
has "$out" "value: \"my-registry:5000\"" registryExternal
has "$out" "- name: AAICLICK_REGISTRY_INSECURE" registryExternal
has "$out" "[registry.\"my-registry:5000\"]" registryExternal
sum() { render $BUNDLED "$@" -s templates/buildkitd.yaml | grep "checksum/config"; }
[ "$(sum)" != "$(sum --set "buildkit.insecureRegistries={my-registry:5000}")" ] \
  || { echo "FAIL [buildkitdChecksum]: same with and without an insecure registry" >&2; exit 1; }

out=$(render $BUNDLED --set buildkit.insecureRegistries=null)
has "$out" "name: aaiclick-buildkitd" insecureRegistriesNull

# Registry login: one dockerconfigjson Secret for the worker's push and the task Pods' pull.
out=$(render $BUNDLED -s templates/worker.yaml)
lacks "$out" "DOCKER_CONFIG" registryAuthOff
lacks "$out" "registry-auth" registryAuthOff
out=$(render $BUNDLED --set registryAuth.enabled=true -s templates/worker.yaml)
for s in "value: /run/secrets/registry-auth" "name: BUILDX_CONFIG" "fsGroup: 1000" \
         "- name: AAICLICK_K8S_IMAGE_PULL_SECRET" "value: \"aaiclick-registry-auth\"" \
         "secretName: \"aaiclick-registry-auth\"" "key: .dockerconfigjson" "path: config.json"; do
  has "$out" "$s" registryAuthOn
done
out=$(render $BUNDLED --set registryAuth.enabled=true --set registryAuth.secretName=mine -s templates/worker.yaml)
has "$out" "secretName: \"mine\"" registryAuthName
has "$out" "value: \"mine\"" registryAuthName
# `--reuse-values` from a release without the key, then with only the flag set.
out=$(render $BUNDLED --set registryAuth=null -s templates/worker.yaml)
lacks "$out" "registry-auth" registryAuthNoKey
out=$(render $BUNDLED --set registryAuth.enabled=true --set registryAuth.secretName=null -s templates/worker.yaml)
has "$out" "secretName: \"aaiclick-registry-auth\"" registryAuthReuseValues

# Bundled databases: one flag each, ClickHouse optional, never a flag and a URL.
fails() { # fails LABEL MESSAGE render-args...
  local label=$1 want=$2 err; shift 2
  if err=$(render "$@" 2>&1 >/dev/null); then echo "FAIL [$label]: rendered" >&2; exit 1; fi
  has "$err" "$want" "$label"
}
out=$(render --set bundled.postgres.enabled=true)
has "$out" "name: aaiclick-postgres" postgresOnly
lacks "$out" "aaiclick-clickhouse" postgresOnly
lacks "$out" "AAICLICK_CH_URL" postgresOnly
lacks "$out" "ch-url:" postgresOnly
lacks "$out" "ch-password:" postgresOnly
out=$(render --set env.sqlUrl=postgresql+asyncpg://u:p@db/x)
lacks "$out" "AAICLICK_CH_URL" externalSqlOnly
lacks "$out" "name: aaiclick-postgres" externalSqlOnly
out=$(render --set env.sqlUrl=postgresql+asyncpg://u:p@db/x --set bundled.clickhouse.enabled=true)
has "$out" "name: aaiclick-clickhouse" bundledClickhouseOnly
has "$out" "AAICLICK_CH_URL" bundledClickhouseOnly
lacks "$out" "pg-password:" bundledClickhouseOnly
out=$(render --set auth.existingSecret=mine -s templates/server.yaml)
has "$out" "optional: true" existingSecretChUrl
out=$(render --set auth.existingSecret=mine --set bundled.clickhouse.enabled=true -s templates/server.yaml)
lacks "$out" "optional: true" existingSecretBundledClickhouse
has "$out" "key: ch-url" existingSecretBundledClickhouse
fails noDatabase "no PostgreSQL: set env.sqlUrl, bundled.postgres.enabled=true"
fails postgresTwice "PostgreSQL is set twice" --set bundled.postgres.enabled=true --set env.sqlUrl=postgresql+asyncpg://u:p@db/x
fails clickhouseTwice "ClickHouse is set twice" --set bundled.postgres.enabled=true \
  --set bundled.clickhouse.enabled=true --set env.chUrl=clickhouse://u:p@ch/x

echo "chart checks passed"
