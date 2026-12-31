#!/usr/bin/env bash
# Build the `aaiclick` meta wheel + sdist pinned to aaiclick-client==VERSION.
# Usage: meta/build.sh VERSION OUT_DIR
set -euo pipefail
version="$1"
out="$(realpath -m "$2")"
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

cp "$here/pyproject.toml" "$work/"
cp -L "$here/README.md" "$work/"
sed -i -e "s/^version = \"0\.0\.0\"/version = \"${version}\"/" \
  -e "s/\"aaiclick-client\[\([a-z]*\)\]\"/\"aaiclick-client[\1]==${version}\"/" "$work/pyproject.toml"
uv build "$work" --out-dir "$out"

wheel="$(ls "$out"/aaiclick-"${version}"-*.whl)"
metadata="$(unzip -p "$wheel" "aaiclick-${version}.dist-info/METADATA")"
for extra in server chdb clickhouse; do
  printf '%s\n' "$metadata" | grep -qF "Requires-Dist: aaiclick-client[${extra}]==${version}" \
    || { echo "meta wheel $wheel does not pin aaiclick-client[${extra}]==${version}" >&2; exit 1; }
done
