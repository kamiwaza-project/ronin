#!/bin/sh
# Records API scenarios against a fresh Nomad 2.0.7 reference agent each, so
# that no state from an earlier scenario leaks into a recording.
#   fixtures/api/record.sh [OUTDIR] [SCENARIO.toml ...]
# OUTDIR defaults to fixtures/api/recorded; scenarios default to all.
# A scenario's top-level `profile = "…"` picks the compose profile: the dev
# agent `reference` (the default), or `reference-server` (no -dev, no client).
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:-fixtures/api/recorded}
[ $# -gt 0 ] && shift
[ $# -gt 0 ] || set -- "$ROOT"/fixtures/api/scenarios/*.toml
# egress_start: no agent starts before the egress probe has passed
# (fixtures/README.md, "Network isolation").
RAW="$ROOT/target/api-record"
mkdir -p "$RAW"
# shellcheck source=fixtures/cli/egress-probe-step.sh
. "$ROOT/fixtures/cli/egress-probe-step.sh"
for scenario in "$@"; do
    file="fixtures/api/scenarios/$(basename "$scenario")"
    profile=$(sed -n 's/^profile *= *"\(.*\)"$/\1/p' "$ROOT/$file")
    profile=${profile:-reference}
    for p in reference reference-server reference-cluster; do
        "$ROOT/dev" compose --profile "$p" down >/dev/null 2>&1 || true
    done
    rm -f "$RAW/egress-probe.txt"
    egress_start "$profile"
    tries=0
    if [ "$profile" = reference ]; then
        until curl -fsS http://localhost:4646/v1/nodes 2>/dev/null | grep -q '"Status":"ready"'; do
            tries=$((tries + 1))
            [ "$tries" -lt 60 ] || { echo "reference agent did not become ready" >&2; exit 1; }
            sleep 1
        done
    else
        until curl -fsS http://localhost:4646/v1/status/leader 2>/dev/null | grep -q ':4647'; do
            tries=$((tries + 1))
            [ "$tries" -lt 60 ] || { echo "reference server did not elect itself" >&2; exit 1; }
            sleep 1
        done
    fi
    "$ROOT/dev" cargo xtask fixtures record --target http://host.containers.internal:4646 \
        --out "$OUT" "$file"
    "$ROOT/dev" compose --profile "$profile" down >/dev/null 2>&1 || true
done
