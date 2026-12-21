#!/bin/sh
# Tests fixtures/cli/egress-probe.sh and record.sh's probe step without
# starting any Nomad agent: the probe must abort on a normal network (with
# and without the host's search domains) and without its tools, and pass
# with each agent's own `reference-cluster` settings; the step must abort
# for a profile without agents. Only the relay container runs (busybox
# tcpsvd, no agent). Runs on the host; needs podman.
#   fixtures/cli/egress-probe-test.sh
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
PROBE=$(cat "$ROOT/fixtures/cli/egress-probe.sh")
RAW=$(mktemp -d)
export ROOT RAW
# shellcheck source=fixtures/cli/egress-probe-step.sh
. "$ROOT/fixtures/cli/egress-probe-step.sh"
TARGETS=$(egress_targets)
OUT="$RAW/out"
trap 'rm -f "$OUT" "$RAW/egress-probe.txt"; rmdir "$RAW"; "$ROOT/dev" compose --profile reference-cluster down >/dev/null 2>&1 || true' EXIT
"$ROOT/dev" compose --profile reference-cluster up -d nomad-cluster-cli >/dev/null 2>&1
image=$(podman container inspect --format '{{.Image}}' ronin_nomad-cluster-cli_1)
failed=0

# expect pass|abort <label> <command...>: runs the command, shows its output.
expect() {
    want=$1 label=$2
    shift 2
    echo "=== $label (want: $want)"
    if "$@" >"$OUT" 2>&1; then got=pass; else got=abort; fi
    grep -v 'Executing external compose provider\|not a TTY\|^.\[0m$' "$OUT" || true
    echo "--- $got"
    [ "$got" = "$want" ] || { echo "FAIL: $label"; failed=1; }
}

expect abort "normal network" \
    podman run --rm --network ronin_default -e EGRESS_TARGETS="$TARGETS" --entrypoint /bin/sh "$image" -c "$PROBE"
expect abort "normal network, no search domains" \
    podman run --rm --network ronin_default --dns-search . -e EGRESS_TARGETS="$TARGETS" \
    --entrypoint /bin/sh "$image" -c "$PROBE"
# Through the compose path record.sh takes.
expect abort "cluster network, nomad-server1's settings, no tools" \
    "$ROOT/dev" compose --profile reference-cluster run --rm --no-deps \
    -e EGRESS_TARGETS="$TARGETS" --entrypoint /bin/sh nomad-server1 -c "PATH=/nonexistent; $PROBE"
# record.sh's step: a profile without agents probes nothing, so it aborts;
# the cluster profile probes every agent `up -d` starts.
# shellcheck disable=SC2016 # expanded by the inner shell
expect abort "probe step, a profile without agents" \
    sh -c '. "$ROOT/fixtures/cli/egress-probe-step.sh"; egress_probe no-such-profile'
# shellcheck disable=SC2016 # expanded by the inner shell
expect pass "probe step, reference-cluster" \
    sh -c '. "$ROOT/fixtures/cli/egress-probe-step.sh"; egress_probe reference-cluster &&
        grep -c "egress probe: no way out" "$RAW/egress-probe.txt"'
for service in nomad-server1 nomad-client1; do
    expect pass "cluster network, $service's settings" \
        "$ROOT/dev" compose --profile reference-cluster run --rm --no-deps \
        -e EGRESS_TARGETS="$TARGETS" --entrypoint /bin/sh "$service" -c "$PROBE"
done
[ "$failed" = 0 ] && echo "egress-probe-test: ok"
exit "$failed"
