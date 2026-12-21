#!/bin/sh
# Tests fixtures/cli/egress-probe.sh and record.sh's probe step without
# starting any Nomad agent: the probe must abort on a normal network (with
# and without the host's search domains) and without its tools, and pass
# with each agent's own `reference-cluster` settings; the step must abort
# for a profile without agents, for a probe that exits 0 without its
# exact success line, and for a targets file it cannot read (these
# against a stub `dev` in a scratch root). Only the relay container runs
# (busybox tcpsvd, no agent). Runs on the host; needs podman.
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
FAKE=$(mktemp -d)
trap 'chmod -R u+rwx "$FAKE"; rm -rf "$FAKE"; rm -f "$OUT" "$RAW/egress-probe.txt"; rmdir "$RAW"; "$ROOT/dev" compose --profile reference-cluster down >/dev/null 2>&1 || true' EXIT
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

# The step against a scratch root whose stub `dev` lists one agent and
# runs the probe as `sh -c`, here and not in a container: the probe file
# decides what the "container" prints.
mkdir -p "$FAKE/fixtures/cli" "$FAKE/raw"
cat >"$FAKE/dev" <<'STUB'
#!/bin/sh
case "$*" in
    *'config --services'*) printf 'nomad-a\nnomad-cluster-cli\n' ;;
    *) for last; do :; done; sh -c "$last" ;;
esac
STUB
chmod +x "$FAKE/dev"
STEP="$ROOT/fixtures/cli/egress-probe-step.sh"
# shellcheck disable=SC2016,SC2329 # expanded by the inner shell; run by expect
fake_step() {
    rm -f "$FAKE/raw/egress-probe.txt"
    ROOT="$FAKE" RAW="$FAKE/raw" sh -c '. "$1"; egress_probe p' sh "$STEP"
}
echo 'echo "egress probe: no way out"' >"$FAKE/fixtures/cli/egress-probe.sh"
expect pass "probe step, stub probe with its success line" fake_step
: >"$FAKE/fixtures/cli/egress-probe.sh"
expect abort "probe step, empty probe that exits 0" fake_step
echo 'echo "egress probe: no way"; exit 0' >"$FAKE/fixtures/cli/egress-probe.sh"
expect abort "probe step, broken probe that exits 0" fake_step
echo 'echo "egress probe: no way out, or is there"' >"$FAKE/fixtures/cli/egress-probe.sh"
expect abort "probe step, a success line with more after it" fake_step
printf '%s\n' 'printf "egress probe: no way out\r\n"' >"$FAKE/fixtures/cli/egress-probe.sh"
expect pass "probe step, the success line from a tty (CRLF)" fake_step
echo 'echo "egress probe: no way out"' >"$FAKE/fixtures/cli/egress-probe.sh"
mkdir "$FAKE/fixtures/cli/egress-targets.local"
expect abort "probe step, a targets path that is a directory" fake_step
rmdir "$FAKE/fixtures/cli/egress-targets.local"
echo 'host.invalid' >"$FAKE/fixtures/cli/egress-targets.local"
expect pass "probe step, a readable targets file" fake_step
if [ "$(id -u)" != 0 ]; then
    chmod 000 "$FAKE/fixtures/cli/egress-targets.local"
    expect abort "probe step, an unreadable targets file" fake_step
fi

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
