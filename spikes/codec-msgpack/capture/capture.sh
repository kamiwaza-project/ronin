#!/usr/bin/env bash
# Records Nomad 2.0.7 client<->server RPC traffic and a snapshot (black-box,
# CR-2). Runs on the host because it starts containers:
#   spikes/codec-msgpack/capture/capture.sh
# Output: fixtures/wire/rpc/nomad-2.0.7/{conns/NNN.c2s,NNN.s2c,snapshot.snap,workload.log}
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
HERE="$ROOT/spikes/codec-msgpack/capture"
OUT="$ROOT/fixtures/wire/rpc/nomad-2.0.7"
NOMAD_IMAGE=$(sed -n 's/^ *image: \(docker\.io\/hashicorp\/nomad:2\.0\.7@sha256:[0-9a-f]*\)$/\1/p' "$ROOT/devenv/compose.yaml" | sort -u)
[[ $NOMAD_IMAGE =~ ^docker\.io/hashicorp/nomad:2\.0\.7@sha256:[0-9a-f]{64}$ ]] || { echo "no single pinned Nomad 2.0.7 image" >&2; exit 1; }
DEV_IMAGE="$(sed -n 's/^image = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")@$(sed -n 's/^digest = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")"
NET=ronin-codec-capture
# RULE (fixtures/README.md, "Network isolation"): every container here sits
# on an internal network alone, with no search domain, joins by IP, and no
# agent starts before the egress probe has passed.
ISOLATED=(--network "$NET" --dns-search .)

cleanup() {
  podman rm -f codec-server codec-proxy codec-client codec-control >/dev/null 2>&1 || true
  podman network rm -f "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

"$ROOT/dev" sh -c 'cd spikes/codec-msgpack && CARGO_TARGET_DIR=/cache/target/spike-codec cargo build -q --bin proxy'
rm -rf "$OUT/conns" "$OUT/snapshot.snap"
mkdir -p "$OUT/conns"

podman network create --internal --subnet 10.89.77.0/24 "$NET" >/dev/null
podman run -d --name codec-control "${ISOLATED[@]}" --ip 10.89.77.5 --entrypoint tcpsvd "$NOMAD_IMAGE" \
  0.0.0.0 4646 true >/dev/null
RAW=$(mktemp -d)
# shellcheck source=fixtures/cli/egress-probe-step.sh
. "$ROOT/fixtures/cli/egress-probe-step.sh"
egress_probe_podman codec-capture -e EGRESS_RELAY=codec-control -e EGRESS_SUBNETS=77 "${ISOLATED[@]}" "$NOMAD_IMAGE"

podman run -d --name codec-server "${ISOLATED[@]}" --ip 10.89.77.10 \
  -v "$HERE:/capture:ro,Z" -v "$OUT:/out:Z" --entrypoint nomad "$NOMAD_IMAGE" \
  agent -config /capture/server.hcl >/dev/null
podman run -d --name codec-proxy "${ISOLATED[@]}" --ip 10.89.77.20 \
  -v rsmad-target:/cache/target -v "$OUT:/out:Z" --entrypoint /cache/target/spike-codec/debug/proxy "$DEV_IMAGE" \
  0.0.0.0:4647 10.89.77.10:4647 /out/conns >/dev/null
podman run -d --name codec-client "${ISOLATED[@]}" --ip 10.89.77.30 --privileged \
  -v "$HERE:/capture:ro,Z" -v "$ROOT/devenv/reference/entrypoint.sh:/entrypoint.sh:ro,Z" \
  --entrypoint /entrypoint.sh "$NOMAD_IMAGE" agent -config /capture/client.hcl >/dev/null

nomad() { podman exec codec-server nomad "$@"; }
wait_for() { # description, command...
  local what=$1; shift
  for _ in $(seq 1 60); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "timed out waiting for $what" >&2
  podman logs codec-client 2>&1 | tail -20 >&2
  return 1
}

{
  wait_for "leader" nomad operator raft list-peers
  wait_for "client node ready" sh -c "podman exec codec-server nomad node status | grep -q ready"
  nomad node status
  nomad var put -force nomad/jobs/capture key=hello
  nomad job run -detach /capture/job.nomad.hcl
  wait_for "allocation running" sh -c "podman exec codec-server nomad job status capture | grep -q 'running'"
  sleep 5
  alloc=$(podman exec codec-server nomad job allocs -t '{{range .}}{{.ID}}{{end}}' capture)
  nomad alloc status "$alloc"
  nomad alloc logs "$alloc" | head -3
  nomad alloc fs "$alloc" t/local/out.txt
  nomad service list
  # 2.0 job fields, version tags, drain and variable locks.
  nomad job run -detach /capture/features.nomad.hcl
  wait_for "features running" sh -c "podman exec codec-server nomad job status features | grep -q 'running'"
  nomad job tag apply -name v1 -description "first tag" features || echo "job tag: failed"
  nomad job run -detach /capture/features2.nomad.hcl || echo "features2: failed"
  nomad action -job features -group g -task t hello || echo "action: failed"
  node=$(podman exec codec-server nomad node status -t '{{range .}}{{.ID}}{{end}}')
  nomad node drain -enable -deadline 1m -detach -yes "$node" || echo "drain: failed"
  sleep 3
  nomad node drain -disable -yes "$node" || echo "drain disable: failed"
  nomad node eligibility -enable "$node" || true
  podman exec codec-server timeout 5 nomad var lock -ttl 15s nomad/jobs/features/lock sleep 2 || echo "var lock: failed"
  nomad job stop -detach features
  nomad service list
  nomad job stop -detach capture
  sleep 5
  nomad operator snapshot save /out/snapshot.snap
  podman stop -t 10 codec-client >/dev/null
  sleep 2
} 2>&1 | tee "$OUT/workload.log"

podman logs codec-proxy 2>&1 | tail -5
ls -la "$OUT" "$OUT/conns"
