{{/*
Connection URLs: env.sqlUrl / env.chUrl when set, else built from the
bundled database's credentials. Called from credentials.yaml with the resolved
password: dict "root" $ "password" $pw.
shortcut: urlquery encodes a space as "+", which a URL password reads as a
literal "+"; avoid spaces or set env.* yourself.
*/}}
{{- define "aaiclick.sqlUrl" -}}
{{- if .root.Values.env.sqlUrl -}}
{{- .root.Values.env.sqlUrl -}}
{{- else -}}
{{- with .root.Values.bundled.postgres -}}
postgresql+asyncpg://{{ .user | urlquery }}:{{ $.password | urlquery }}@aaiclick-postgres:5432/{{ .db }}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "aaiclick.chUrl" -}}
{{- if .root.Values.env.chUrl -}}
{{- .root.Values.env.chUrl -}}
{{- else -}}
{{- with .root.Values.bundled.clickhouse -}}
clickhouse://{{ .user | urlquery }}:{{ $.password | urlquery }}@aaiclick-clickhouse:8123/default
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Name of the Secret every credential is read from: auth.existingSecret, or
the one credentials.yaml generates.
*/}}
{{- define "aaiclick.credentialsSecret" -}}
{{- .Values.auth.existingSecret | default (printf "%s-credentials" .Release.Name) -}}
{{- end -}}

{{/*
An env entry read from the credentials Secret: dict "root" $ "name" ENV "key" KEY
("optional" true lets the pod start without the key).
*/}}
{{- define "aaiclick.secretEnv" -}}
- name: {{ .name }}
  valueFrom:
    secretKeyRef:
      name: {{ include "aaiclick.credentialsSecret" .root }}
      key: {{ .key }}
      {{- if .optional }}
      optional: true
      {{- end }}
{{- end -}}

{{/*
"true" when the release uses ClickHouse: bundled, or an external env.chUrl.
*/}}
{{- define "aaiclick.hasClickhouse" -}}
{{- if or .Values.bundled.clickhouse.enabled .Values.env.chUrl -}}true{{- end -}}
{{- end -}}

{{/*
Fails the render on a database named twice, or on no PostgreSQL at all.
*/}}
{{- define "aaiclick.validateDatabases" -}}
{{- if and .Values.bundled.postgres.enabled .Values.env.sqlUrl -}}
{{- fail "PostgreSQL is set twice: bundled.postgres.enabled deploys one and builds its URL, so leave env.sqlUrl empty (or turn the flag off)" -}}
{{- end -}}
{{- if and .Values.bundled.clickhouse.enabled .Values.env.chUrl -}}
{{- fail "ClickHouse is set twice: bundled.clickhouse.enabled deploys one and builds its URL, so leave env.chUrl empty (or turn the flag off)" -}}
{{- end -}}
{{- if not (or .Values.bundled.postgres.enabled .Values.env.sqlUrl .Values.auth.existingSecret) -}}
{{- fail "no PostgreSQL: set env.sqlUrl, bundled.postgres.enabled=true, or auth.existingSecret" -}}
{{- end -}}
{{- end -}}

{{/*
The database URL env every aaiclick container reads. AAICLICK_CH_URL is set
only when the release uses ClickHouse. With auth.existingSecret and neither
a bundled ClickHouse nor env.chUrl the chart cannot tell, so the Secret's
ch-url key is read if it is there.
*/}}
{{- define "aaiclick.dbEnv" -}}
{{ include "aaiclick.secretEnv" (dict "root" . "name" "AAICLICK_SQL_URL" "key" "sql-url") }}
{{- if include "aaiclick.hasClickhouse" . }}
{{ include "aaiclick.secretEnv" (dict "root" . "name" "AAICLICK_CH_URL" "key" "ch-url") }}
{{- else if .Values.auth.existingSecret }}
{{ include "aaiclick.secretEnv" (dict "root" . "name" "AAICLICK_CH_URL" "key" "ch-url" "optional" true) }}
{{- end }}
{{- end -}}

{{/*
Image reference; an empty tag means the chart's appVersion:
dict "root" $ "image" .Values.images.server.
*/}}
{{- define "aaiclick.image" -}}
{{ .image.repository }}:{{ .image.tag | default .root.Chart.AppVersion }}
{{- end -}}

{{/*
Rolls a Deployment when a credential input changes. Hashes the values, not the
rendered Secret: a fresh install renders random values per include, which
would roll every pod on the first no-op upgrade.
*/}}
{{- define "aaiclick.credentialsChecksum" -}}
{{- $b := .Values.bundled -}}
{{- $inputs := list .Values.auth .Values.env.sqlUrl .Values.env.chUrl $b.postgres.enabled $b.clickhouse.enabled $b.postgres.password $b.clickhouse.password -}}
checksum/credentials: {{ $inputs | toJson | sha256sum }}
{{- end -}}

{{/*
The GitHub App ID for private-repo builds, or empty while githubApp is off.
- appId and secretName go together: one without the other fails the render.
- `default dict`: `helm upgrade --reuse-values` from a release that predates
  the githubApp block has no such key.
*/}}
{{- define "aaiclick.githubAppId" -}}
{{- $app := .Values.githubApp | default dict -}}
{{- if ne (empty $app.appId) (empty $app.secretName) -}}
{{- fail "githubApp: set both appId and secretName, or neither" -}}
{{- end -}}
{{- $app.appId | default "" -}}
{{- end -}}

{{/*
Name of the cache claim: cache.existingClaim, or the one cache.yaml creates.
*/}}
{{- define "aaiclick.cacheClaim" -}}
{{- .Values.cache.existingClaim | default "aaiclick-cache" -}}
{{- end -}}
