#!/bin/sh
# Egress probe of the reference profiles (fixtures/README.md, "Network
# isolation"). The record scripts run it with each agent's own compose
# settings (network, DNS) in place of the agent, before any agent starts.
# It exits 0 only when every check has proved there is no way out: a
# missing tool, an unreadable file or a failing control aborts too.
# EGRESS_TARGETS adds targets, one `host` (must not resolve) or
# `host:port` (must not connect) per line: the callers read them from the
# untracked fixtures/cli/egress-targets.local (LAN hosts stay out of git).
# EGRESS_RELAY names the profile's relay, the control target (it answers
# on 4646).
fail() {
    echo "EGRESS PROBE FAILED: $*"
    exit 1
}
for tool in cat grep ip nslookup nc sed; do
    command -v "$tool" >/dev/null || fail "no $tool"
done
subnets=${EGRESS_SUBNETS:-5,240}
# Numbers 0-255 only, comma or space separated, before any check runs.
printf '%s\n' "$subnets" | grep -Eqx '(25[0-5]|2[0-4][0-9]|1?[0-9]?[0-9])([, ]+(25[0-5]|2[0-4][0-9]|1?[0-9]?[0-9]))*' ||
    fail "EGRESS_SUBNETS must be third octets 0-255, comma or space separated: $subnets"
subnets=$(printf '%s' "$subnets" | sed 's/[, ][, ]*/\\|/g')

resolv=$(cat /etc/resolv.conf) || fail "no /etc/resolv.conf"
echo "$resolv"
case $resolv in
    *search* | *domain*) fail "resolv.conf names search domains" ;;
esac

# Only an internal network's own subnet (`reference` or `cluster`; the
# spike scripts name theirs in EGRESS_SUBNETS, third octets, comma or space
# separated); IPv6 may hold link-local routes alone.
routes=$(ip -4 route) || fail "ip -4 route failed"
echo "$routes"
[ -n "$routes" ] || fail "no IPv4 route at all"
# grep: 1 is no match, 2 or more an error.
other=$(echo "$routes" | grep -v "^10\.89\.\($subnets\)\.0/24 dev [^ ]* .*scope link")
[ $? -le 1 ] || fail "grep failed on the IPv4 routes"
[ -z "$other" ] || fail "a route out: $other"
routes6=$(ip -6 route) || fail "ip -6 route failed"
echo "$routes6"
other6=$(echo "$routes6" | grep -v '^fe80::/64 \|^multicast \|^$')
[ $? -le 1 ] || fail "grep failed on the IPv6 routes"
[ -z "$other6" ] || fail "an IPv6 route out: $other6"

# Controls: both tools work here (the relay container is on the network).
relay=${EGRESS_RELAY:-nomad-cluster-cli}
nslookup "$relay" >/dev/null 2>&1 || fail "nslookup cannot resolve the relay"
nc -w 3 "$relay" 4646 </dev/null >/dev/null 2>&1 || fail "nc cannot reach the relay"

for target in example.com 1.1.1.1:53 ${EGRESS_TARGETS:-}; do
    case $target in
        *:*)
            # shellcheck disable=SC2086 # host and port as two words
            if nc -w 3 ${target%:*} ${target#*:} </dev/null >/dev/null 2>&1; then
                fail "connected to $target"
            fi
            echo "no connection to $target"
            ;;
        *)
            if nslookup "$target" >/dev/null 2>&1; then
                fail "$target resolves"
            fi
            echo "no answer for $target"
            ;;
    esac
done
echo "egress probe: no way out"
