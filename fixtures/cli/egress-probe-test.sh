#!/bin/sh
# Tests fixtures/cli/egress-probe.sh and the record scripts' probe step
# without starting any Nomad agent: the probe must abort on a normal
# network (with and without the host's search domains) and without its
# tools, and pass with each agent's own settings in every reference
# profile, once per agent service, whose agents, created but not started, must pass the check of
# their settings; the step must abort for a profile without agents, for a
# probe that exits 0 without its exact success line, for a targets file it
# cannot read, and for an agent created with a way out (these against a
# stub `dev` and `podman` in a scratch root). The spike scripts' probe must
# pass on an internal network of their own and abort with search domains,
# an unnamed subnet or a normal network. Only the relay and control
# containers run (busybox tcpsvd, no agent). Runs on the host; needs podman.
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
trap 'chmod -R u+rwx "$FAKE"; rm -rf "$FAKE"; rm -f "$OUT" "$RAW/egress-probe.txt"; rmdir "$RAW"; down_all; spike_down' EXIT
spike_down() {
    podman rm -f ronin-probe-control >/dev/null 2>&1 || true
    podman network rm -f ronin-probe-spike >/dev/null 2>&1 || true
}
down_all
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

# The check of created agents, against a stub `podman` that prints
# $INSPECT for `container inspect` (or fails without it).
mkdir "$FAKE/bin"
cat >"$FAKE/bin/podman" <<'STUB'
#!/bin/sh
[ -n "${INSPECT:-}" ] && printf '%s\n' "$INSPECT"
STUB
chmod +x "$FAKE/bin/podman"
# shellcheck disable=SC2016,SC2329 # expanded by the inner shell; run by expect
fake_check() {
    INSPECT=$1 PATH="$FAKE/bin:$PATH" ROOT="$FAKE" RAW="$FAKE/raw" \
        sh -c '. "$1"; egress_check_created p' sh "$STEP"
}
expect pass "created check, the cluster network alone" fake_check 'ronin_cluster |[.]|map[]'
expect pass "created check, the reference network alone" fake_check 'ronin_reference |[.]|map[]'
expect abort "created check, no container" fake_check ''
expect abort "created check, the default network" fake_check 'ronin_default |[.]|map[]'
expect abort "created check, a second network" fake_check 'ronin_cluster ronin_default |[.]|map[]'
expect abort "created check, the host's search domains" fake_check 'ronin_cluster |[]|map[]'
expect abort "created check, a published port" fake_check 'ronin_cluster |[.]|map[4646/tcp:[{ 4646}]]'

# An injected regex aborts on the validation, before any check.
# shellcheck disable=SC2016 # expanded by the inner shell
expect pass "EGRESS_SUBNETS, an injected regex aborts with its message" \
    sh -c '! out=$(podman run --rm --network none -e EGRESS_SUBNETS=".*" --entrypoint /bin/sh "$1" -c "$2" 2>&1) && echo "$out" | grep -q "EGRESS_SUBNETS must be"' sh "$image" "$PROBE"
expect abort "normal network" \
    podman run --rm --network ronin_default -e EGRESS_TARGETS="$TARGETS" --entrypoint /bin/sh "$image" -c "$PROBE"
expect abort "normal network, no search domains" \
    podman run --rm --network ronin_default --dns-search . -e EGRESS_TARGETS="$TARGETS" \
    --entrypoint /bin/sh "$image" -c "$PROBE"
# Through the compose path record.sh takes.
expect abort "cluster network, nomad-server1's settings, no tools" \
    "$ROOT/dev" compose --profile reference-cluster run --rm --no-deps \
    -e EGRESS_TARGETS="$TARGETS" --entrypoint /bin/sh nomad-server1 -c "PATH=/nonexistent; $PROBE"
# The step: a profile without agents probes nothing, so it aborts.
# shellcheck disable=SC2016 # expanded by the inner shell
expect abort "probe step, a profile without agents" \
    sh -c '. "$ROOT/fixtures/cli/egress-probe-step.sh"; egress_probe no-such-profile'
for service in reference-cluster:nomad-server1 reference-cluster:nomad-client1 reference-sched:nomad-sched-client3; do
    expect pass "cluster network, ${service#*:}'s settings" \
        "$ROOT/dev" compose --profile "${service%%:*}" run --rm --no-deps \
        -e EGRESS_TARGETS="$TARGETS" --entrypoint /bin/sh "${service#*:}" -c "$PROBE"
done

# The spike scripts' path (egress_probe_podman): their own internal
# network, a control container, the probe with their flags.
spike_down
podman network create --internal --subnet 10.89.76.0/24 ronin-probe-spike >/dev/null
podman run -d --name ronin-probe-control --network ronin-probe-spike --dns-search . \
    --entrypoint tcpsvd "$image" 0.0.0.0 4646 true >/dev/null
# shellcheck disable=SC2016,SC2329 # expanded by the inner shell; run by expect
spike_probe() {
    sh -c '. "$ROOT/fixtures/cli/egress-probe-step.sh"; egress_probe_podman spike \
        -e EGRESS_RELAY=ronin-probe-control "$@"' sh "$@"
}
expect pass "spike probe, internal network, no search domains" \
    spike_probe -e EGRESS_SUBNETS=76 --network ronin-probe-spike --dns-search . "$image"
expect abort "spike probe, the host's search domains" \
    spike_probe -e EGRESS_SUBNETS=76 --network ronin-probe-spike "$image"
expect abort "spike probe, its subnet not named" \
    spike_probe --network ronin-probe-spike --dns-search . "$image"
expect abort "spike probe, a normal network named in EGRESS_SUBNETS" \
    spike_probe -e EGRESS_SUBNETS=6 --network ronin_default --dns-search . "$image"
spike_down
rm -f "$RAW/egress-probe.txt"

# Each profile as egress_start takes it, short of starting the agents:
# the relay alone, the probe, the agents created and checked, not started.
# The probe must print its success line once per agent service, none
# skipped.
for profile in reference-cluster reference reference-server reference-sched; do
    down_all
    "$ROOT/dev" compose --profile "$profile" up -d "$(egress_relay "$profile")" >/dev/null 2>&1
    # shellcheck disable=SC2016 # expanded by the inner shell
    expect pass "probe step, $profile" sh -c '. "$ROOT/fixtures/cli/egress-probe-step.sh"; egress_probe "$1" &&
        n=$(tr -d "\r" <"$RAW/egress-probe.txt" | grep -cx "egress probe: no way out") && want=$(agent_services "$1" | wc -l) &&
        echo "$n success lines for $want agent services" && [ "$n" -eq "$want" ] && [ "$want" -gt 0 ]' sh "$profile"
    rm -f "$RAW/egress-probe.txt"
    "$ROOT/dev" compose --profile "$profile" up --no-start >/dev/null 2>&1
    # shellcheck disable=SC2016 # expanded by the inner shell
    expect pass "created check, $profile" \
        sh -c '. "$ROOT/fixtures/cli/egress-probe-step.sh"; egress_check_created "$1"' sh "$profile"
    running=$(podman ps --filter name=ronin_nomad- --format '{{.Names}}' | grep -vx -e ronin_nomad-cluster-cli_1 -e ronin_nomad-reference-cli_1 || true)
    [ -z "$running" ] || { echo "FAIL: an agent runs: $running"; failed=1; }
done
[ "$failed" = 0 ] && echo "egress-probe-test: ok"
exit "$failed"
