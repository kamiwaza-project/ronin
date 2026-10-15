#!/usr/bin/env bash
# Joins the Nomad 2.0.7 reference agent's Serf LAN pool with the in-house
# prototype and checks that Nomad lists the member as alive (ADR-0004).
# Runs on the host (it starts containers):
#   spikes/gossip-memberlist/reference.sh
# Build first: ./dev sh -c 'cd spikes/gossip-memberlist && CARGO_TARGET_DIR=/cache/target/spike-gossip cargo build'
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
NOMAD_IMAGE=$(sed -n 's/^ *image: \(docker.io\/hashicorp\/nomad:.*\)$/\1/p' "$ROOT/devenv/compose.yaml")
DEV_IMAGE="$(sed -n 's/^image = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")@$(sed -n 's/^digest = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")"
NET=rsmad-gossip-spike

podman network create "$NET" >/dev/null 2>&1 || true
podman rm -f gossip-nomad gossip-rust >/dev/null 2>&1 || true
trap 'podman logs gossip-nomad 2>&1 | tail -5; podman rm -f gossip-nomad gossip-rust >/dev/null 2>&1 || true' EXIT

podman run -d --name gossip-nomad --network "$NET" --entrypoint nomad "$NOMAD_IMAGE" \
  agent -server -bootstrap-expect=1 -data-dir=/tmp/nomad -bind=0.0.0.0 -log-level=DEBUG >/dev/null
for _ in $(seq 1 30); do
  podman exec gossip-nomad nomad server members >/dev/null 2>&1 && break
  sleep 1
done
NOMAD_IP=$(podman inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' gossip-nomad)

podman run -d --name gossip-rust --network "$NET" -v rsmad-target:/cache/target --entrypoint sh "$DEV_IMAGE" -c \
  'ip=$(hostname -i | cut -d" " -f1); exec /cache/target/spike-gossip/debug/rsmad_node --name rust1.global \
     --bind 0.0.0.0:4648 --advertise "$ip:4648" --join '"$NOMAD_IP"':4648 --serf --secs 20 \
     --tag role=nomad --tag region=global --tag dc=dc1 --tag build=2.0.7 \
     --tag id=00000000-0000-4000-8000-000000000001 --tag rpc_addr="$ip" --tag port=4647 \
     --tag vsn=1 --tag raft_vsn=3 --tag expect=1' >/dev/null

sleep 12
echo "--- nomad server members (Nomad 2.0.7 view)"
podman exec gossip-nomad nomad server members -verbose
echo "--- rust1 view of Nomad's member record"
podman logs gossip-rust 2>&1 | grep -E '"member"|"joined"|join-error' | head -5
echo "--- Nomad log lines about rust1"
podman logs gossip-nomad 2>&1 | grep -i 'rust1' | head -10
podman exec gossip-nomad nomad server members | grep -q 'rust1.global .* alive'
echo "PASS: Nomad 2.0.7 lists rust1 as an alive Serf member"
