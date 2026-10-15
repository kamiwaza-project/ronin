#!/bin/sh
# Extracts docs/protocol/schema/nomad-1.6.5.toml from the MPL-2.0 Nomad v1.6.5
# sources (docs/spec/02-clean-room.md: only tags whose LICENSE is MPL-2.0; the
# last one is v1.6.5). Runs in the dev container:
#   ./dev devenv/schema-extract/extract.sh
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
TAG=v1.6.5
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

curl -fsSL "https://codeload.github.com/hashicorp/nomad/tar.gz/refs/tags/$TAG" |
    tar -xz -C "$WORK" --strip-components=1 "nomad-${TAG#v}/LICENSE" "nomad-${TAG#v}/nomad/structs"
grep -q 'Mozilla Public License, version 2.0' "$WORK/LICENSE" || {
    echo "extract: $TAG is not MPL-2.0; refusing to read it" >&2
    exit 1
}
roots=$(grep -v '^#' "$ROOT/docs/protocol/schema/roots.txt" | paste -sd, -)
cd "$ROOT/devenv/schema-extract"
go run . -src "$WORK/nomad/structs" -roots "$roots" \
    -source-name "hashicorp/nomad $TAG nomad/structs" >"$ROOT/docs/protocol/schema/nomad-1.6.5.toml"
echo "extract: wrote docs/protocol/schema/nomad-1.6.5.toml"
