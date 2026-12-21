#!/bin/sh
# Records scheduler scenarios (fixtures/sched/README.md) against a fresh
# reference-sched cluster each (one 2.0.7 server, three clients), so that no
# state from an earlier scenario leaks into a recording.
#   fixtures/sched/record.sh [SCENARIO.toml ...]
# Scenarios default to all of fixtures/sched/scenarios. Each recording goes
# to target/sched-record first; one that names a local egress target
# (fixtures/cli/egress-targets.local) aborts before anything is copied to
# fixtures/sched/recorded.
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
[ $# -gt 0 ] || set -- "$ROOT"/fixtures/sched/scenarios/*.toml
RAW="$ROOT/target/sched-record"
mkdir -p "$RAW" "$ROOT/fixtures/sched/recorded"
# egress_start: no agent starts before the egress probe has passed
# (fixtures/README.md, "Network isolation").
# shellcheck source=fixtures/cli/egress-probe-step.sh
. "$ROOT/fixtures/cli/egress-probe-step.sh"
targets=$(egress_targets) || { echo "cannot read fixtures/cli/egress-targets.local" >&2; exit 1; }
trap down_all EXIT
trap 'down_all; exit 1' INT TERM
for scenario in "$@"; do
    file="fixtures/sched/scenarios/$(basename "$scenario")"
    name=$(sed -n '/^\[/q; s/^name *= *"\(.*\)"$/\1/p' "$ROOT/$file")
    [ -n "$name" ] || { echo "$file: no name" >&2; exit 1; }
    down_all
    rm -f "$RAW/egress-probe.txt" "$RAW/$name.json"
    egress_start reference-sched
    reference_wait reference-sched
    "$ROOT/dev" cargo xtask fixtures sched-record --target http://host.containers.internal:4646 \
        --out target/sched-record "$file"
    for target in $targets; do
        if grep -qiF -- "${target%%:*}" "$RAW/$name.json"; then
            echo "ABORT: $name.json names a local egress target; not copied" >&2
            exit 1
        fi
    done
    cp "$RAW/$name.json" "$ROOT/fixtures/sched/recorded/"
    echo "recorded fixtures/sched/recorded/$name.json"
done
