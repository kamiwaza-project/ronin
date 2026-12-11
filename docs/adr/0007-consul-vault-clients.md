# ADR-0007: Consul and Vault clients

- Status: Accepted
- Date: 2026-10-15
- Spec: [06-client.md](../spec/06-client.md) §6–§7 (TPL-002), [09-dependencies.md](../spec/09-dependencies.md) (DEP-5)

## Context

The client agent integrates with Consul (service registration and checks, workload-identity login, Connect certificates, gateway config entries) and Vault (workload-identity login, token and lease renewal). Templates read Consul KV, services and Connect data, and arbitrary Vault secrets. The candidates were `rs-consul` 0.15.0 and `vaultrs` 0.8.0, against thin in-house clients.

## Decision

Write thin in-house clients in `ronin-consul` and `ronin-vault` on the workspace HTTP stack (`reqwest` 0.13 with rustls/aws-lc-rs). Each is a generic JSON call layer with typed wrappers for the endpoints below. The call layer handles the token header, blocking-query index/wait, errors, TLS and namespaces. Vault secrets are read and written by path, keeping the full response (`lease_id`, `renewable`, metadata). Do not depend on `rs-consul` or `vaultrs`.

## Evidence

`spikes/consul-vault-clients/run.sh` runs Consul 2.0.4 (ACLs on) and Vault 2.1.2. It configures JWT auth methods with a locally generated ES256 key, as Nomad workload identity does. Then it calls every needed endpoint through the crate (where one exists) and through a ~40-line `reqwest` prototype:

| Endpoint | `rs-consul` / `vaultrs` | Thin client |
|---|---|---|
| Consul `agent/self` (fingerprint) | missing | ok |
| Consul `acl/login`, `acl/logout` (workload identity) | missing | ok |
| Consul `agent/service/register` / `deregister` (checks, Connect sidecar) | missing (catalog API only) | ok |
| Consul `agent/check/update` (TTL) | missing | ok |
| Consul `health/service` + blocking query | ok | ok |
| Consul `catalog/services` | drops tags | ok |
| Consul `kv` get / `?recurse` / `?keys` | ok / ok / missing | ok |
| Consul `agent/connect/ca/roots`, `ca/leaf`, `health/connect` | missing | ok |
| Consul `config` (gateway entries) | missing | ok |
| Vault `sys/health` | ok | ok |
| Vault `auth/<mount>/login` (JWT) | ok | ok |
| Vault read by path: KV v2 | data only (no metadata) | ok |
| Vault read by path: dynamic secret (`consul/creds`) | missing (per-engine modules only) | ok, renewable lease |
| Vault write by path: `pki/issue` | drops `lease_id` | ok |
| Vault LIST by path | KV only | ok |
| Vault `sys/leases/renew` | missing | ok |
| Vault `auth/token/renew-self`, `revoke-self` | ok | ok |

`rs-consul` covers 5 of 16 Consul checks. `vaultrs` covers 7 of 9 Vault checks, but three of those lose the data templates need for renewal and change detection.

Further findings:

- **Second HTTP stack:** `rs-consul` brings hyper plus `ureq` and `slog`, and disables connection pooling (`pool_max_idle_per_host(0)`), which is a poor fit for long-running blocking queries.
- **Crypto provider conflict:** together the crates enable rustls with both ring and aws-lc-rs, and rustls panics at startup unless the process installs a provider explicitly.
- **Panics:** `vaultrs` calls `unwrap()` on request builders, contrary to the workspace's no-panic rule for input paths.

## Consequences

- `ronin-consul` and `ronin-vault` own their endpoint wrappers. Their tests run against the `consul` and `vault` compose profiles, and the spike's endpoint list becomes their first suite.
- No new dependencies beyond the workspace's `reqwest`, `serde_json` and `rustls`.
- The Vault client is path-based, so consul-template's `secret`/`secrets` work against any engine.

## Alternatives considered

- **`vaultrs` for Vault, in-house for Consul:** saves the login and token wrappers, but the generic path calls and leases would still be in-house, beside a second request abstraction (`rustify`).
- **Contribute the missing endpoints upstream:** `rs-consul` lacks the whole agent, Connect and ACL-login surface, and its HTTP stack choices would remain.
