#!/usr/bin/env bash

# Updates the pinned ACP schemas and reports what changed. The argument is
# a schema release tag, or "main" or a commit of the upstream repository:
# the project tracks the unreleased spec, so a commit pin is the usual case.
#
# It pins the stable schema (schema.json, meta.json) and the unstable schema
# (schema.unstable.json, meta.unstable.json) of the same release or commit.
# The protocol types are generated from the unstable schema; the stable
# schema decides which items are marked "Unstable:".
#
# Usage: scripts/update-schema.sh schema-v2.0.0-beta.5
#        scripts/update-schema.sh main
#        scripts/update-schema.sh c2e6d27765cd1636d6ded46bf51197271621a915
#
# Requires: gh, git, jq, go.

set -euo pipefail

DIR="$(CDPATH= cd "$(dirname "${0}")/.." && pwd)"
cd "${DIR}"

: "${ACP_REPOSITORY:=agentclientprotocol/agent-client-protocol}"
: "${APIDIFF_VERSION:=v0.0.0-20261124000051-d6646c509b6d}"

NEW_REF="${1:?usage: scripts/update-schema.sh <schema tag | main | commit>}"
OLD_REF="$(sed -nE 's/^(tag|ref): //p' schema/VERSION)"
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "${WORK_DIR}"' EXIT

APIDIFF="golang.org/x/exp/cmd/apidiff@${APIDIFF_VERSION}"
SCHEMA_FILES=(schema.json meta.json schema.unstable.json meta.unstable.json)

log() {
  echo "==> ${*}" >&2
}

# defs_summary prints one line per $def, method, required member and union
# or enum value, so that two schemas can be compared with diff.
defs_summary() {
  local schema_path="${1}"
  jq -r '
    ."$defs" | to_entries[] | .key as $name | .value as $def |
    ("def " + $name),
    (($def.required // [])[] | "required " + $name + "." + .),
    (($def.properties // {}) | keys[] | "property " + $name + "." + .),
    (($def.anyOf // [])[] | (.const // (.properties // {} | to_entries[] | select(.value.const) | .value.const)) // empty
      | "value " + $name + "=" + tostring)
  ' "${schema_path}" | sort
  jq -r '."x-methods" | to_entries[] | .key as $side | .value | keys[] | "method " + $side + " " + .' "${schema_path}" | sort
}

log "updating ${OLD_REF} -> ${NEW_REF}"

log "recording the current Go API"
go run "${APIDIFF}" -w "${WORK_DIR}/old.export" github.com/go-acp/acp

COMMIT="$(gh api "repos/${ACP_REPOSITORY}/commits/${NEW_REF}" --jq .sha)"
mkdir -p "${WORK_DIR}/release"
if [[ "${NEW_REF}" == schema-* ]]; then
  log "downloading release assets"
  gh release download "${NEW_REF}" --repo "${ACP_REPOSITORY}" --dir "${WORK_DIR}/release" \
    --pattern schema.json --pattern meta.json \
    --pattern schema.unstable.json --pattern meta.unstable.json
  VERSION_LINES="tag: ${NEW_REF}
commit: ${COMMIT}
source: https://github.com/${ACP_REPOSITORY}/releases/tag/${NEW_REF}"
else
  # Not a release: the schema files of the repository at that commit.
  log "downloading the schema at ${COMMIT}"
  for name in "${SCHEMA_FILES[@]}"; do
    gh api "repos/${ACP_REPOSITORY}/contents/schema/v2/${name}?ref=${COMMIT}" \
      -H "Accept: application/vnd.github.raw" > "${WORK_DIR}/release/${name}"
  done
  VERSION_LINES="ref: ${COMMIT}
commit: ${COMMIT}
source: https://github.com/${ACP_REPOSITORY}/tree/${COMMIT}/schema/v2"
fi

for name in "${SCHEMA_FILES[@]}"; do
  if [[ ! -s "${WORK_DIR}/release/${name}" ]]; then
    echo "missing or empty ${name} at ${NEW_REF}" >&2
    exit 1
  fi
  jq empty "${WORK_DIR}/release/${name}"
done

log "schema changes"
diff <(defs_summary schema/schema.json) <(defs_summary "${WORK_DIR}/release/schema.json") || true

log "unstable schema changes"
diff <(defs_summary schema/schema.unstable.json) <(defs_summary "${WORK_DIR}/release/schema.unstable.json") || true

for name in "${SCHEMA_FILES[@]}"; do
  cp "${WORK_DIR}/release/${name}" schema/
done
echo "${VERSION_LINES}" > schema/VERSION
(cd schema && shasum -a 256 "${SCHEMA_FILES[@]}" > SHA256SUMS)
(cd schema && shasum -a 256 -c SHA256SUMS)

log "extracting the spec examples"
git init --quiet "${WORK_DIR}/spec"
git -C "${WORK_DIR}/spec" remote add origin "https://github.com/${ACP_REPOSITORY}.git"
git -C "${WORK_DIR}/spec" sparse-checkout set docs/protocol/v2
git -C "${WORK_DIR}/spec" fetch --quiet --depth 1 --filter=blob:none origin "${COMMIT}"
git -C "${WORK_DIR}/spec" -c advice.detachedHead=false checkout --quiet FETCH_HEAD
go run ./internal/cmd/specexamples -docs "${WORK_DIR}/spec/docs/protocol/v2"

log "regenerating"
go generate ./...
go build ./...

log "Go API changes (incompatible changes are breaking for users)"
go run "${APIDIFF}" "${WORK_DIR}/old.export" github.com/go-acp/acp || true

log "running tests"
go test ./...
