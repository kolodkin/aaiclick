#!/usr/bin/env bash
# Render the chart several ways and assert on the output: lint, generated
# credentials, existingSecret, external database URLs, image tags.
set -euo pipefail
CHART="$(cd "$(dirname "$0")" && pwd)/aaiclick"

render() { helm template t "$CHART" "$@"; }
has() { grep -qF -- "$2" <<<"$1" || { echo "FAIL [$3]: missing: $2" >&2; exit 1; }; }
lacks() { if grep -qF -- "$2" <<<"$1"; then echo "FAIL [$3]: unexpected: $2" >&2; exit 1; fi; }

helm lint "$CHART" --set devDependencies.enabled=true

out=$(render --set devDependencies.enabled=true)
for s in "name: t-credentials" "jwt-secret:" "admin-password:" "pg-password:" "ch-password:" "sql-url:" "ch-url:" \
         "helm.sh/resource-policy: keep" "secretKeyRef:" "checksum/credentials:" "image: \"ghcr.io/kolodkin/aaiclick:0.0.0\""; do
  has "$out" "$s" generated
done
lacks "$out" "change-me" generated
grep -A1 -- "- name: AAICLICK_JWT_SECRET" <<<"$out" | grep -q "value:" && { echo "FAIL [generated]: inline JWT value" >&2; exit 1; }

out=$(render --set devDependencies.enabled=true --set auth.existingSecret=mine)
lacks "$out" "name: t-credentials" existingSecret
has "$out" "name: mine" existingSecret

out=$(render --set env.sqlUrl=postgresql+asyncpg://u:p@db/x --set env.chUrl=clickhouse://u:p@ch/x)
lacks "$out" "pg-password:" externalDb
lacks "$out" "ch-password:" externalDb
has "$out" "sql-url: $(printf %s 'postgresql+asyncpg://u:p@db/x' | base64 | tr -d '\n')" externalDb

out=$(render --set devDependencies.enabled=true --set images.server.tag=rc1)
has "$out" "image: \"ghcr.io/kolodkin/aaiclick:rc1\"" imageTag

# No database configured at all: fail the render, don't ship an empty URL.
if err=$(render 2>&1); then echo "FAIL [noDatabase]: rendered without any database" >&2; exit 1; fi
has "$err" "env.sqlUrl" noDatabase

# The checksum hashes inputs, not random output: two fresh renders agree.
sum() { render --set devDependencies.enabled=true -s templates/server.yaml | grep "checksum/credentials"; }
[ "$(sum)" = "$(sum)" ] || { echo "FAIL [checksum]: differs between identical renders" >&2; exit 1; }

# Cache volume: off by default. Enabled, the chart creates the claim, mounts it
# into the worker and names it for task Pods; an existing claim replaces it.
out=$(render --set devDependencies.enabled=true)
lacks "$out" "AAICLICK_K8S_CACHE_PVC" cacheOff
lacks "$out" "kind: PersistentVolumeClaim" cacheOff

out=$(render --set devDependencies.enabled=true --set cache.enabled=true)
for s in "kind: PersistentVolumeClaim" "claimName: \"aaiclick-cache\"" "name: AAICLICK_K8S_CACHE_PVC" \
         "value: \"aaiclick-cache\"" "name: AAICLICK_CACHE_DIR" "mountPath: \"/var/cache/aaiclick\"" \
         "fsGroup: 1000" "ReadWriteMany" "storage: \"20Gi\""; do
  has "$out" "$s" cacheOn
done

out=$(render --set devDependencies.enabled=true --set cache.enabled=true --set cache.existingClaim=mine)
has "$out" "claimName: \"mine\"" cacheExistingClaim
has "$out" "value: \"mine\"" cacheExistingClaim
lacks "$out" "kind: PersistentVolumeClaim" cacheExistingClaim

out=$(render --set devDependencies.enabled=true --set cache.enabled=true \
      --set githubApp.appId=1 --set githubApp.secretName=k -s templates/worker.yaml)
has "$out" "claimName: \"aaiclick-cache\"" cacheWithGithubApp
has "$out" "secretName: \"k\"" cacheWithGithubApp
[ "$(grep -c "fsGroup: 1000" <<<"$out")" = 1 ] || { echo "FAIL [cacheWithGithubApp]: fsGroup not rendered once" >&2; exit 1; }

# Dev registry: off by default. Enabled, the chart deploys it and points the
# worker, buildkitd's plain-HTTP registries and its egress at it; values the
# user set are kept beside it.
out=$(render --set devDependencies.enabled=true)
lacks "$out" "aaiclick-registry" registryOff
lacks "$out" "AAICLICK_REGISTRY" registryOff

out=$(render --set devDependencies.enabled=true --set devDependencies.registry.enabled=true)
for s in "name: aaiclick-registry" "type: NodePort" "nodePort: 30500" "value: \"aaiclick-registry:5000\"" \
         "[registry.\"aaiclick-registry:5000\"]"; do
  has "$out" "$s" registryOn
done
out=$(render --set devDependencies.enabled=true --set devDependencies.registry.enabled=true -s templates/buildkitd.yaml)
has "$out" "app: aaiclick-registry" registryOnEgress

out=$(render --set devDependencies.enabled=true --set devDependencies.registry.enabled=true \
      --set env.registry=my.registry/team --set "buildkit.insecureRegistries={other:5000}" \
      --set "buildkit.networkPolicy.extraEgress[0].ports[0].port=8080")
has "$out" "value: \"my.registry/team\"" registryUserVals
lacks "$out" "value: \"aaiclick-registry:5000\"" registryUserVals
has "$out" "[registry.\"other:5000\"]" registryUserVals
has "$out" "[registry.\"aaiclick-registry:5000\"]" registryUserVals
has "$out" "port: 8080" registryUserVals
has "$out" "app: aaiclick-registry" registryUserVals

# `helm upgrade --reuse-values` from a release that predates the registry key.
out=$(render --set devDependencies.enabled=true --set devDependencies.registry=null)
lacks "$out" "aaiclick-registry" registryNoKey
# ... and then turns the flag on: the chart's new defaults are not in its values.
out=$(render --set devDependencies.enabled=true --set devDependencies.registry.enabled=true \
      --set devDependencies.registry.image=null --set devDependencies.registry.nodePort=null)
has "$out" "image: \"registry:2\"" registryReuseValues
has "$out" "nodePort: 30500" registryReuseValues

# buildkitd reads its config at start: a changed registry list rolls the pod.
sum() { render --set devDependencies.enabled=true "$@" -s templates/buildkitd.yaml | grep "checksum/config"; }
[ "$(sum)" != "$(sum --set devDependencies.registry.enabled=true)" ] \
  || { echo "FAIL [buildkitdChecksum]: same with and without the dev registry" >&2; exit 1; }

out=$(render --set devDependencies.enabled=true --set buildkit.insecureRegistries=null)
has "$out" "name: aaiclick-buildkitd" insecureRegistriesNull

# Registry login: one dockerconfigjson Secret for the worker's push and the task Pods' pull.
out=$(render --set devDependencies.enabled=true -s templates/worker.yaml)
lacks "$out" "DOCKER_CONFIG" registryAuthOff
lacks "$out" "registry-auth" registryAuthOff
out=$(render --set devDependencies.enabled=true --set registryAuth.enabled=true -s templates/worker.yaml)
for s in "value: /run/secrets/registry-auth" "name: BUILDX_CONFIG" "fsGroup: 1000" \
         "- name: AAICLICK_K8S_IMAGE_PULL_SECRET" "value: \"aaiclick-registry-auth\"" \
         "secretName: \"aaiclick-registry-auth\"" "key: .dockerconfigjson" "path: config.json"; do
  has "$out" "$s" registryAuthOn
done
out=$(render --set devDependencies.enabled=true --set registryAuth.enabled=true --set registryAuth.secretName=mine -s templates/worker.yaml)
has "$out" "secretName: \"mine\"" registryAuthName
has "$out" "value: \"mine\"" registryAuthName
# `--reuse-values` from a release without the key, then with only the flag set.
out=$(render --set devDependencies.enabled=true --set registryAuth=null -s templates/worker.yaml)
lacks "$out" "registry-auth" registryAuthNoKey
out=$(render --set devDependencies.enabled=true --set registryAuth.enabled=true --set registryAuth.secretName=null -s templates/worker.yaml)
has "$out" "secretName: \"aaiclick-registry-auth\"" registryAuthReuseValues

echo "chart checks passed"
