# ADR-0007: Consul and Vault clients

- Status: Spike
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

The client integrates with Consul (services, Connect, KV, tokens) and Vault (JWT auth, leases).

## Decision

Spike `rs-consul` 0.15 and `vaultrs` 0.8 for coverage of the needed endpoints; otherwise write thin reqwest-based clients.

## Consequences

- Decision recorded after the spike.
