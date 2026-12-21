#!/bin/sh
# Tests fixtures/cli/egress-probe.sh without starting any Nomad agent: it
# must abort on a normal network (with and without the host's search
# domains) and without its tools, and pass with each agent's own
# `reference-cluster` settings. Only the relay container runs (busybox
# tcpsvd, no agent). Runs on the host; needs podman.
#   fixtures/cli/egress-probe-test.sh
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
PROBE=$(cat "$ROOT/fixtures/cli/egress-probe.sh")
# The local targets, as record.sh reads them.
TARGETS=$([ -f "$ROOT/fixtures/cli/egress-targets.local" ] &&
    sed -e 's/#.*//' -e 's/[[:space:]]//g' "$ROOT/fixtures/cli/egress-targets.local" | grep . || true)
OUT=$(mktemp)
trap 'rm -f "$OUT"; "$ROOT/dev" compose --profile reference-cluster down >/dev/null 2>&1 || true' EXIT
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
expect abort "cluster network, no tools" \
    podman run --rm --network ronin_cluster --dns-search . -e EGRESS_TARGETS="$TARGETS" \
    --entrypoint /bin/sh "$image" -c "PATH=/nonexistent; $PROBE"
for service in nomad-server1 nomad-client1; do
    expect pass "cluster network, $service's settings" \
        "$ROOT/dev" compose --profile reference-cluster run --rm --no-deps \
        -e EGRESS_TARGETS="$TARGETS" --entrypoint /bin/sh "$service" -c "$PROBE"
done
[ "$failed" = 0 ] && echo "egress-probe-test: ok"
exit "$failed"
