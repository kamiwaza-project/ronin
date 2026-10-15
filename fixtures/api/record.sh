#!/bin/sh
# Records API scenarios against a fresh Nomad 2.0.7 reference agent each, so
# that no state from an earlier scenario leaks into a recording.
#   fixtures/api/record.sh [OUTDIR] [SCENARIO.toml ...]
# OUTDIR defaults to fixtures/api/recorded; scenarios default to all.
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:-fixtures/api/recorded}
[ $# -gt 0 ] && shift
[ $# -gt 0 ] || set -- "$ROOT"/fixtures/api/scenarios/*.toml
for scenario in "$@"; do
    "$ROOT/dev" compose --profile reference down >/dev/null 2>&1 || true
    "$ROOT/dev" compose --profile reference up -d >/dev/null
    tries=0
    until curl -fsS http://localhost:4646/v1/nodes 2>/dev/null | grep -q '"Status":"ready"'; do
        tries=$((tries + 1))
        [ "$tries" -lt 60 ] || { echo "reference agent did not become ready" >&2; exit 1; }
        sleep 1
    done
    "$ROOT/dev" cargo xtask fixtures record --target http://host.containers.internal:4646 \
        --out "$OUT" "fixtures/api/scenarios/$(basename "$scenario")"
done
"$ROOT/dev" compose --profile reference down >/dev/null 2>&1 || true
