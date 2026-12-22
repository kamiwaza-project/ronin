#!/bin/sh
# Tests fixtures/cli/egress-probe.sh and the record scripts' probe step
# without starting any Nomad agent: the probe must abort on a normal
# network (with and without the host's search domains) and without its
# tools, and pass with each agent's own settings in every reference
# profile (once per Nomad service, counted without agent_services), whose
# agents, created but not started, must pass the check of their settings;
# the step must abort for a profile without agents, for a probe that exits
# 0 without its exact success line, for a targets file it cannot read, and
# for an agent created with a way out, the count for an agent that
# agent_services misses, and sched/record.sh for a recording that names a
# local target (these against a stub `dev` and `podman` in a scratch
# root). The spike scripts' probe must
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

# The Nomad agents of profile $1 found without agent_services: every
# service in the rendered compose file whose image is a Nomad image, the
# relays (*-cli) excepted.
# shellcheck disable=SC2329 # run by probe_counted
nomad_services() {
    "$ROOT/dev" compose --profile "$1" config 2>/dev/null | awk '
        /^services:/ { s = 1; next }
        /^[^ ]/ { s = 0 }
        s && /^  [^ ]/ { name = $1; sub(/:$/, "", name) }
        s && /^    image: .*\/hashicorp\/nomad:/ && name !~ /-cli$/ { print name }' | sort
}

# Probes profile $1, then counts the probe's success lines against
# nomad_services, which must list what agent_services lists.
# shellcheck disable=SC2329 # run by expect
probe_counted() (
    egress_probe "$1"
    agents=$(nomad_services "$1")
    [ "$(agent_services "$1")" = "$agents" ] || { echo "agent_services misses a Nomad service of: $agents"; exit 1; }
    n=$(tr -d '\r' <"$RAW/egress-probe.txt" | grep -cx 'egress probe: no way out')
    want=$(printf '%s\n' "$agents" | grep -c .)
    echo "$n success lines for $want Nomad services"
    [ "$n" -eq "$want" ] && [ "$want" -gt 0 ]
)

# The step against a scratch root whose stub `dev` lists one agent and
# runs the probe as `sh -c`, here and not in a container: the probe file
# decides what the "container" prints.
mkdir -p "$FAKE/fixtures/cli" "$FAKE/raw"
cat >"$FAKE/dev" <<'STUB'
#!/bin/sh
case "$*" in
    *'config --services'*) printf 'nomad-a\nnomad-cluster-cli\n' ;;
    *' config') cat "$(dirname "$0")/config.yaml" ;;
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
# The count, against the stub's rendered compose file.
# shellcheck disable=SC2329 # run by expect
fake_counted() (
    rm -f "$FAKE/raw/egress-probe.txt"
    ROOT=$FAKE RAW=$FAKE/raw probe_counted p
)
nomad=docker.io/hashicorp/nomad:2.0.7
printf 'services:\n  nomad-a:\n    image: %s\n  nomad-cluster-cli:\n    image: %s\nnetworks:\n  cluster:\n' \
    "$nomad" "$nomad" >"$FAKE/config.yaml"
expect pass "probe count, every Nomad service probed" fake_counted
printf 'services:\n  nomad-a:\n    image: %s\n  nomad-b:\n    image: %s\n' "$nomad" "$nomad" >"$FAKE/config.yaml"
expect abort "probe count, a Nomad service agent_services misses" fake_counted
if [ "$(id -u)" != 0 ]; then
    chmod 000 "$FAKE/fixtures/cli/egress-targets.local"
    expect abort "probe step, an unreadable targets file" fake_step
    chmod 644 "$FAKE/fixtures/cli/egress-targets.local"
fi

# sched/record.sh against stub helpers and a stub `dev` whose recorder
# writes $RECORDING: it copies a clean recording and no other.
mkdir -p "$FAKE/sched/fixtures/sched/scenarios" "$FAKE/sched/fixtures/cli"
cp "$ROOT/fixtures/sched/record.sh" "$FAKE/sched/fixtures/sched/record.sh"
printf 'name = "s"\n' >"$FAKE/sched/fixtures/sched/scenarios/s.toml"
cat >"$FAKE/sched/fixtures/cli/egress-probe-step.sh" <<'STUB'
egress_targets() { printf 'host.invalid\n10.0.0.9:22\n'; }
down_all() { :; }
egress_start() { :; }
reference_wait() { :; }
STUB
cat >"$FAKE/sched/dev" <<'STUB'
#!/bin/sh
printf '%s\n' "$RECORDING" >"$(dirname "$0")/target/sched-record/s.json"
STUB
chmod +x "$FAKE/sched/dev"
# shellcheck disable=SC2329 # run by expect
fake_record() {
    rm -rf "$FAKE/sched/fixtures/sched/recorded"
    RECORDING=$1 sh "$FAKE/sched/fixtures/sched/record.sh" "s.toml" &&
        [ -f "$FAKE/sched/fixtures/sched/recorded/s.json" ]
}
expect pass "sched record, a clean recording is copied" fake_record '{"Name": "sched-client1"}'
expect abort "sched record, a recording naming a local host" fake_record '{"Name": "HOST.invalid"}'
expect abort "sched record, a recording naming a local address" fake_record '{"Address": "10.0.0.9"}'
[ ! -f "$FAKE/sched/fixtures/sched/recorded/s.json" ] || { echo "FAIL: a recording with a target was copied"; failed=1; }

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
# The probe must print its success line once per Nomad service, none
# skipped (probe_counted).
for profile in reference-cluster reference reference-server reference-gossip reference-sched; do
    down_all
    "$ROOT/dev" compose --profile "$profile" up -d "$(egress_relay "$profile")" >/dev/null 2>&1
    expect pass "probe step, $profile" probe_counted "$profile"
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
