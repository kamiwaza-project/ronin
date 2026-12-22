#!/bin/sh
# WIRE-003 by hand (server gossip plan G1): a ronin server and a Nomad 2.0.7
# server share one encrypted server gossip pool. Nomad (region `global`,
# profile `reference-gossip`) and ronin (region `ronin-interop`, so Nomad
# never takes it into its Raft, ADR-0017) gossip with a key generated for
# this run; ronin joins Nomad's serf address by IP; each lists the other
# `alive`, Nomad lists ronin with its marker tags `ronin=1` and
# `ronin_raft=1` (WIRE-005), and Nomad lists ronin `left` once ronin stops.
# ronin runs as a server (`-bootstrap-expect=1`, so its Raft is initialized
# at start): a dev agent gossips neither marker. Runs on the host:
# it starts containers. Prints `gossip interop: PASS` or `FAIL <reason>`;
# output in target/gossip-interop/.
#   devenv/scripts/gossip-interop.sh
#
# Network isolation (fixtures/README.md): Nomad starts only through
# egress_start; ronin runs in the dev image through ./dev on the same
# internal network (NETWORK=, IP=), with no search domain (./dev adds
# `--dns-search .` on NETWORK=), after the egress probe passed with
# its exact network settings and its created container passed the check.
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
OUT=target/gossip-interop
RAW="$ROOT/$OUT"
NET=ronin_reference
NOMAD=ronin_nomad-gossip-server_1
NOMAD_SERF=10.89.5.2:4648
RONIN=gossip-interop-ronin
RONIN_IP=10.89.5.3
mkdir -p "$OUT"
rm -f "$OUT"/*.txt "$OUT"/*.log "$OUT/go"

failed=''
fail() {
    failed=1
    echo "gossip interop: FAIL $*"
    exit 1
}

# shellcheck source=fixtures/cli/egress-probe-step.sh
. "$ROOT/fixtures/cli/egress-probe-step.sh"
cleanup() {
    rc=$?
    # A second INT or TERM must not cut the teardown short.
    trap '' INT TERM
    ! podman container exists "$RONIN" || podman logs "$RONIN" >"$OUT/ronin.log" 2>&1 || true
    podman rm -f "$RONIN" >/dev/null 2>&1 || true
    down_all
    [ "$rc" -eq 0 ] || [ -n "$failed" ] || echo "gossip interop: FAIL exit $rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
podman rm -f "$RONIN" >/dev/null 2>&1 || true
down_all

./dev cargo build --quiet --locked --package ronin || fail "cannot build ronin"

GOSSIP_KEY=$(head -c 32 /dev/urandom | base64)
[ "${#GOSSIP_KEY}" -eq 44 ] || fail "no gossip key"
export GOSSIP_KEY

egress_start reference-gossip
reference_wait reference-gossip

# The probe in place of ronin, with its network settings, in the Nomad
# image (the dev image has no `ip`, `nslookup` or `nc`).
image=$(podman container inspect --format '{{.Image}}' ronin_nomad-reference-cli_1) || fail "no relay"
egress_probe_podman ronin --network "$NET" --ip "$RONIN_IP" --dns-search . \
    -e EGRESS_RELAY=nomad-reference-cli -e EGRESS_SUBNETS=5 "$image"

# ./dev's podman: the agent's container named and detached, so ./dev
# returns once the container exists and the cleanup always finds it (a
# background client could still create it after the cleanup's removal).
# ./dev has no option for either.
cat >"$RAW/podman" <<EOF
#!/bin/sh
[ "\$1" = run ] || exec podman "\$@"
shift
exec podman run --detach --name $RONIN "\$@"
EOF
chmod +x "$RAW/podman"

# The agent waits for `go`, written once its container passed the check.
# shellcheck disable=SC2016 # the container's shell expands these
PODMAN="$RAW/podman" NETWORK=$NET IP=$RONIN_IP ./dev sh -c '
    until [ -f target/gossip-interop/go ]; do sleep 0.2; done
    exec "$CARGO_TARGET_DIR/debug/ronin" agent -server -data-dir="$(mktemp -d)" -bootstrap-expect=1 \
        -bind="$1" -region=ronin-interop -node=ronin -encrypt="$2"
' sh "$RONIN_IP" "$GOSSIP_KEY" >/dev/null || fail "cannot start the ronin container"

# wait_for <seconds> <reason> <command...>: until the command succeeds.
wait_for() {
    n=$1 why=$2
    shift 2
    until "$@"; do
        n=$((n - 1))
        [ "$n" -gt 0 ] || fail "$why"
        sleep 1
    done
}
# quiet <command...>: the command without its output. Not on wait_for
# itself: that would silence fail's FAIL line and cleanup's too.
quiet() {
    "$@" >/dev/null 2>&1
}
wait_for 60 "the ronin container never came up" quiet podman container inspect "$RONIN"
[ "$(podman network inspect --format '{{.Internal}}' "$NET")" = true ] || fail "$NET is not internal"
got=$(podman container inspect --format \
    '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}={{$v.IPAddress}} {{end}}|{{.HostConfig.DnsSearch}}|{{.HostConfig.PortBindings}}' \
    "$RONIN")
[ "$got" = "$NET=$RONIN_IP |[.]|map[]" ] || fail "the ronin container has a way out: $got"
resolv=$(podman exec "$RONIN" cat /etc/resolv.conf) || fail "no resolv.conf in the ronin container"
case $resolv in *search* | *domain*) fail "the ronin container has search domains" ;; esac
touch "$OUT/go"

ronin() {
    podman exec -e NOMAD_ADDR="http://$RONIN_IP:4646" "$RONIN" \
        sh -c 'exec "$CARGO_TARGET_DIR/debug/ronin" "$@"' sh "$@"
}
nomad() {
    podman exec "$NOMAD" nomad "$@"
}
# lists <file> <member> <status>: `server members` in <file> shows it so.
lists() {
    awk -v n="$2" -v s="$3" '$1 == n && $4 == s { f = 1 } END { exit !f }' "$1"
}
# shows <cli> <member> <status>: that CLI's `server members` shows it so.
# Nomad's exit status is not checked: it exits 1 when it cannot ask the
# leader of ronin's region over RPC (ronin's RPC listener refuses Nomad's
# preamble bytes, ADR-0017).
shows() {
    "$1" server members >"$OUT/$1-members.txt" 2>&1 || [ "$1" = nomad ] || return 1
    lists "$OUT/$1-members.txt" "$2" "$3"
}

wait_for 30 "the ronin agent never answered" quiet ronin server members
ronin server join "$NOMAD_SERF" >"$OUT/join.txt" 2>&1 || fail "ronin server join: $(cat "$OUT/join.txt")"
wait_for 30 "nomad server members never listed ronin alive" shows nomad ronin.ronin-interop alive
wait_for 30 "ronin server members never listed Nomad alive" shows ronin nomad-gossip-server.global alive
# marked: Nomad's `server members -detailed` lists ronin alive with both
# marker tags in its last column, `k=v,k=v`.
marked() {
    nomad server members -detailed >"$OUT/nomad-members-detailed.txt" 2>&1 || true
    awk -v n=ronin.ronin-interop '$1 == n && $4 == "alive" &&
        ("," $NF ",") ~ /,ronin=1,/ && ("," $NF ",") ~ /,ronin_raft=1,/ { f = 1 }
        END { exit !f }' "$OUT/nomad-members-detailed.txt"
}
wait_for 30 "nomad server members -detailed never listed ronin with ronin=1 and ronin_raft=1" marked
ronin server members -detailed >"$OUT/ronin-members-detailed.txt" 2>&1 || true

podman logs "$RONIN" >"$OUT/ronin.log" 2>&1 || true
podman stop -t 10 "$RONIN" >/dev/null || fail "cannot stop ronin"
wait_for 30 "nomad server members never listed ronin left" shows nomad ronin.ronin-interop left
cat "$OUT/nomad-members.txt"
echo "gossip interop: PASS"
