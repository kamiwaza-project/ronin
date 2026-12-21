#!/bin/sh
# Records API scenarios against a fresh Nomad 2.0.7 reference agent each, so
# that no state from an earlier scenario leaks into a recording.
#   fixtures/api/record.sh [OUTDIR] [SCENARIO.toml ...]
# OUTDIR defaults to fixtures/api/recorded; scenarios default to all.
# A scenario's top-level `profile = "…"` picks the compose profile: the dev
# agent `reference` (the default), `reference-server` (no -dev, no client),
# `reference-cluster` (three servers, two clients) or `reference-sched` (one
# server, three clients; see fixtures/sched/record.sh).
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
    down_all
    rm -f "$RAW/egress-probe.txt"
    egress_start "$profile"
    reference_wait "$profile"
    "$ROOT/dev" cargo xtask fixtures record --target http://host.containers.internal:4646 \
        --out "$OUT" "$file"
    "$ROOT/dev" compose --profile "$profile" down >/dev/null 2>&1 || true
done
