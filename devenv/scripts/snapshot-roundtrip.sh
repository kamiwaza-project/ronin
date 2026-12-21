#!/bin/sh
# SNAP-002 and SNAP-004 by hand (jobs HTTP API plan H16, Task 80): restores
# the 2.0.7 capture snapshot into a ronin dev agent and saves it, restores
# that save into a Nomad 2.0.7 server (compose profile `reference-server`),
# and compares the reads of devenv/scripts/snapshot-roundtrip.toml between
# the two. Runs on the host: it starts containers.
#   devenv/scripts/snapshot-roundtrip.sh
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
OUT=target/snapshot-roundtrip
SCENARIO=devenv/scripts/snapshot-roundtrip.toml
mkdir -p "$OUT"

# ronin: restore the capture, save it, record the reads.
# shellcheck disable=SC2016 # the container's shell expands these
./dev sh -c '
    set -eu
    out=target/snapshot-roundtrip
    cargo build --quiet --locked --package ronin
    "${CARGO_TARGET_DIR:-target}/debug/ronin" agent -dev 2>"$out/ronin.log" &
    agent=$!
    trap "kill -TERM $agent 2>/dev/null || true" EXIT
    tries=0
    until curl -fsS http://127.0.0.1:4646/v1/status/leader >/dev/null 2>&1; do
        tries=$((tries + 1)); [ "$tries" -lt 30 ] || { cat "$out/ronin.log"; exit 1; }
        sleep 1
    done
    curl -fsS -X PUT --data-binary @fixtures/wire/rpc/nomad-2.0.7/snapshot.snap \
        http://127.0.0.1:4646/v1/operator/snapshot
    curl -fsS -o "$out/ronin.snap" http://127.0.0.1:4646/v1/operator/snapshot
    mkdir -p "$out/ronin"
    cargo xtask fixtures record --target http://127.0.0.1:4646 --out "$out/ronin" '"$SCENARIO"'
'

# Nomad: restore ronin's save, record the same reads; the server starts
# only after the egress probe (fixtures/README.md, "Network isolation").
# Every reference profile down (they share 10.89.5.2 and :4646), before
# the start and on any exit, an abort in egress_start included.
down() {
    for p in reference reference-server reference-cluster; do
        ./dev compose --profile "$p" down >/dev/null 2>&1 || true
    done
}
down
trap down EXIT
RAW="$ROOT/$OUT"
rm -f "$RAW/egress-probe.txt"
# shellcheck source=fixtures/cli/egress-probe-step.sh
. "$ROOT/fixtures/cli/egress-probe-step.sh"
egress_start reference-server
tries=0
until curl -fsS http://localhost:4646/v1/status/leader 2>/dev/null | grep -q ':4647'; do
    tries=$((tries + 1))
    [ "$tries" -lt 60 ] || { echo "the reference server did not elect itself" >&2; exit 1; }
    sleep 1
done
curl -fsS -X PUT --data-binary @"$OUT/ronin.snap" http://localhost:4646/v1/operator/snapshot
mkdir -p "$OUT/nomad"
./dev cargo xtask fixtures record --target http://host.containers.internal:4646 \
    --out "$OUT/nomad" "$SCENARIO"
./dev cargo xtask fixtures diff "$OUT/nomad/snapshot-roundtrip.json" "$OUT/ronin/snapshot-roundtrip.json"
