//! Exercises every Consul and Vault endpoint the ronin client needs
//! (spec 06 §6, TPL-002) through the candidate crates and through a thin
//! reqwest client, against live Consul 2.0.4 and Vault 2.1.2.
//!
//! Usage: spike CONSUL_ADDR VAULT_ADDR (both with root token "root").
//! Prints one row per endpoint: `crate` and `thin` results.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use jsonwebtoken::{Algorithm, EncodingKey, Header};
use reqwest::Method;
use serde_json::{Value, json};

const ROOT: &str = "root";

/// Thin client: one HTTP call with a token header, JSON in and out, and the
/// blocking-query index header.
#[derive(Clone)]
struct Thin {
    http: reqwest::Client,
    base: String,
    token_header: &'static str,
}

#[derive(Debug)]
struct Reply {
    status: u16,
    index: Option<u64>,
    body: Value,
}

impl Thin {
    fn new(base: &str, token_header: &'static str) -> Self {
        Thin {
            http: reqwest::Client::new(),
            base: base.trim_end_matches('/').to_string(),
            token_header,
        }
    }

    async fn call(
        &self,
        method: &str,
        path: &str,
        token: &str,
        body: Option<Value>,
    ) -> Result<Reply, String> {
        let method = Method::from_bytes(method.as_bytes()).map_err(|e| e.to_string())?;
        let mut req = self
            .http
            .request(method, format!("{}{path}", self.base))
            .header(self.token_header, token);
        if let Some(b) = body {
            req = req.json(&b);
        }
        let resp = req.send().await.map_err(|e| e.to_string())?;
        let status = resp.status().as_u16();
        let index = resp
            .headers()
            .get("X-Consul-Index")
            .and_then(|v| v.to_str().ok()?.parse().ok());
        let text = resp.text().await.map_err(|e| e.to_string())?;
        let body = if text.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&text).unwrap_or(Value::String(text))
        };
        if status >= 400 {
            return Err(format!("HTTP {status}: {body}"));
        }
        Ok(Reply {
            status,
            index,
            body,
        })
    }
}

struct Table(Vec<(String, String, String)>);

impl Table {
    fn row(&mut self, endpoint: &str, krate: impl Into<String>, thin: Result<String, String>) {
        let thin = match thin {
            Ok(s) => format!("ok: {s}"),
            Err(e) => format!("FAIL: {e}"),
        };
        println!("{endpoint:<44} | {:<40} | {thin}", krate.into());
        self.0.push((endpoint.into(), String::new(), thin));
    }
}

fn ok<T>(r: Result<T, impl std::fmt::Debug>, describe: impl Fn(&T) -> String) -> String {
    match r {
        Ok(v) => format!("ok: {}", describe(&v)),
        Err(e) => format!(
            "FAIL: {}",
            format!("{e:?}").chars().take(60).collect::<String>()
        ),
    }
}

/// A workload-identity-style JWT, signed with the spike's EC key.
fn jwt(key_pem: &[u8], audience: &str) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let claims = json!({
        "iss": "ronin-spike", "sub": "global:default:web:web:web", "aud": [audience],
        "iat": now, "nbf": now, "exp": now + 600,
        "nomad_namespace": "default", "nomad_job_id": "web", "nomad_service": "web",
    });
    let mut header = Header::new(Algorithm::ES256);
    header.kid = Some("spike".into());
    jsonwebtoken::encode(
        &header,
        &claims,
        &EncodingKey::from_ec_pem(key_pem).unwrap(),
    )
    .unwrap()
}

#[tokio::main]
async fn main() {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("install aws-lc-rs provider");
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (consul_addr, vault_addr) = (args[0].clone(), args[1].clone());
    let key_pem = std::fs::read(&args[2]).expect("EC private key PEM");
    let pub_pem = std::fs::read_to_string(&args[3]).expect("EC public key PEM");
    let mut t = Table(Vec::new());

    // ---------------- Consul ----------------
    let consul = Thin::new(&consul_addr, "X-Consul-Token");
    let rs = rs_consul::Consul::new(rs_consul::Config {
        address: consul_addr.clone(),
        token: Some(ROOT.into()),
        ..Default::default()
    });
    println!(
        "{:<44} | {:<40} | thin reqwest client",
        "Consul endpoint", "rs-consul 0.15.0"
    );

    t.row(
        "GET agent/self (fingerprint)",
        "missing",
        consul
            .call("GET", "/v1/agent/self", ROOT, None)
            .await
            .map(|r| {
                format!(
                    "dc={} version={}",
                    r.body["Config"]["Datacenter"], r.body["Config"]["Version"]
                )
            }),
    );

    // Setup (root): JWT auth method with a service-identity binding rule.
    consul
        .call(
            "PUT",
            "/v1/acl/auth-method",
            ROOT,
            Some(json!({
                "Name": "nomad-workloads", "Type": "jwt",
                "Config": {"JWTValidationPubKeys": [pub_pem], "BoundAudiences": ["consul.io"],
                           "ClaimMappings": {"nomad_service": "nomad_service"}}
            })),
        )
        .await
        .expect("auth method");
    consul
        .call("PUT", "/v1/acl/binding-rule", ROOT, Some(json!({
            "AuthMethod": "nomad-workloads", "BindType": "service", "BindName": "${value.nomad_service}"
        })))
        .await
        .expect("binding rule");

    let login = consul
        .call(
            "POST",
            "/v1/acl/login",
            ROOT,
            Some(json!({
                "AuthMethod": "nomad-workloads", "BearerToken": jwt(&key_pem, "consul.io")
            })),
        )
        .await;
    let wi_token = login
        .as_ref()
        .map(|r| r.body["SecretID"].as_str().unwrap_or_default().to_string())
        .unwrap_or_default();
    t.row(
        "POST acl/login (workload identity JWT)",
        "missing",
        login.map(|r| format!("token for {}", r.body["ServiceIdentities"])),
    );

    let reg = consul.call("PUT", "/v1/agent/service/register", &wi_token, Some(json!({
        "ID": "web-1", "Name": "web", "Port": 8080, "Tags": ["v1"],
        "Checks": [{"CheckID": "web-1-ttl", "Name": "ttl", "TTL": "30s", "Status": "critical"}],
        "Connect": {"SidecarService": {}}
    }))).await;
    t.row(
        "PUT agent/service/register (+checks, Connect)",
        "missing (catalog register only)",
        reg.map(|r| format!("HTTP {} with workload token", r.status)),
    );

    t.row(
        "PUT agent/check/update/:id (TTL)",
        "missing",
        consul
            .call(
                "PUT",
                "/v1/agent/check/update/web-1-ttl",
                &wi_token,
                Some(json!({"Status": "passing", "Output": "ok"})),
            )
            .await
            .map(|r| format!("HTTP {}", r.status)),
    );

    tokio::time::sleep(Duration::from_millis(500)).await;
    let health = consul
        .call("GET", "/v1/health/service/web?passing=true", ROOT, None)
        .await;
    let index = health.as_ref().ok().and_then(|r| r.index).unwrap_or(0);
    let krate = rs
        .get_service_nodes(
            rs_consul::GetServiceNodesRequest {
                service: "web",
                passing: true,
                ..Default::default()
            },
            None,
        )
        .await;
    t.row(
        "GET health/service/:name",
        ok(krate, |v| {
            format!("{} nodes, index {:?}", v.response.len(), v.index)
        }),
        health.map(|r| {
            format!(
                "{} nodes, index {:?}",
                r.body.as_array().map_or(0, Vec::len),
                r.index
            )
        }),
    );

    let start = std::time::Instant::now();
    let blocked = consul
        .call(
            "GET",
            &format!("/v1/health/service/web?passing=true&index={index}&wait=2s"),
            ROOT,
            None,
        )
        .await;
    t.row(
        "  blocking query (index, wait=2s)",
        "QueryOptions{index,wait}",
        blocked.map(|r| {
            format!(
                "returned after {:.1}s, index {:?}",
                start.elapsed().as_secs_f32(),
                r.index
            )
        }),
    );

    let krate = rs.get_all_registered_service_names(None).await;
    t.row(
        "GET catalog/services",
        ok(krate, |v| {
            format!("{} names (tags dropped)", v.response.len())
        }),
        consul
            .call("GET", "/v1/catalog/services", ROOT, None)
            .await
            .map(|r| format!("{} with tags", r.body)),
    );

    consul
        .call(
            "PUT",
            "/v1/kv/app/config/db",
            ROOT,
            Some(json!("postgres://db")),
        )
        .await
        .expect("kv put");
    consul
        .call("PUT", "/v1/kv/app/config/port", ROOT, Some(json!("5432")))
        .await
        .expect("kv put");
    let krate = rs
        .read_key(rs_consul::ReadKeyRequest {
            key: "app/config/db",
            ..Default::default()
        })
        .await;
    t.row(
        "GET kv/:key",
        ok(krate, |v| format!("{} entries", v.response.len())),
        consul
            .call("GET", "/v1/kv/app/config/db?raw", ROOT, None)
            .await
            .map(|r| format!("{}", r.body)),
    );
    let krate = rs
        .read_key(rs_consul::ReadKeyRequest {
            key: "app/config",
            recurse: true,
            ..Default::default()
        })
        .await;
    t.row(
        "GET kv/:prefix?recurse (tree)",
        ok(krate, |v| format!("{} entries", v.response.len())),
        consul
            .call("GET", "/v1/kv/app/config?recurse", ROOT, None)
            .await
            .map(|r| format!("{} entries", r.body.as_array().map_or(0, Vec::len))),
    );
    t.row(
        "GET kv/:prefix?keys (ls)",
        "missing (no keys option)",
        consul
            .call("GET", "/v1/kv/app/config/?keys&separator=/", ROOT, None)
            .await
            .map(|r| format!("{}", r.body)),
    );

    t.row(
        "GET agent/connect/ca/roots (caRoots)",
        "missing",
        consul
            .call("GET", "/v1/agent/connect/ca/roots", ROOT, None)
            .await
            .map(|r| format!("{} roots", r.body["Roots"].as_array().map_or(0, Vec::len))),
    );
    t.row(
        "GET agent/connect/ca/leaf/:svc (caLeaf)",
        "missing",
        consul
            .call("GET", "/v1/agent/connect/ca/leaf/web", &wi_token, None)
            .await
            .map(|r| format!("cert for {}", r.body["Service"])),
    );
    t.row(
        "GET health/connect/:svc (connect)",
        "missing",
        consul
            .call("GET", "/v1/health/connect/web", ROOT, None)
            .await
            .map(|r| format!("{} proxies", r.body.as_array().map_or(0, Vec::len))),
    );
    t.row(
        "PUT config (gateway config entry)",
        "missing",
        consul
            .call(
                "PUT",
                "/v1/config",
                ROOT,
                Some(json!({"Kind": "ingress-gateway", "Name": "ig", "Listeners": []})),
            )
            .await
            .map(|r| format!("{}", r.body)),
    );
    t.row(
        "PUT agent/service/deregister/:id",
        "missing (catalog deregister only)",
        consul
            .call("PUT", "/v1/agent/service/deregister/web-1", &wi_token, None)
            .await
            .map(|r| format!("HTTP {}", r.status)),
    );
    t.row(
        "POST acl/logout",
        "missing",
        consul
            .call("POST", "/v1/acl/logout", &wi_token, None)
            .await
            .map(|r| format!("HTTP {}", r.status)),
    );

    // ---------------- Vault ----------------
    println!();
    println!(
        "{:<44} | {:<40} | thin reqwest client",
        "Vault endpoint", "vaultrs 0.8.0"
    );
    let vault = Thin::new(&vault_addr, "X-Vault-Token");
    let vc = |token: &str| {
        vaultrs::client::VaultClient::new(
            vaultrs::client::VaultClientSettingsBuilder::default()
                .address(vault_addr.clone())
                .token(token)
                .build()
                .unwrap(),
        )
        .unwrap()
    };
    let root = vc(ROOT);

    let krate = vaultrs::sys::health(&root).await;
    t.row(
        "GET sys/health (fingerprint)",
        ok(krate, |h| format!("version {}", h.version)),
        vault
            .call("GET", "/v1/sys/health", "", None)
            .await
            .map(|r| format!("version {}", r.body["version"])),
    );

    // Setup (root): JWT auth, policy, KV v2 secret, PKI with leases.
    for (m, p, b) in [
        ("POST", "/v1/sys/auth/jwt-nomad", json!({"type": "jwt"})),
        (
            "POST",
            "/v1/auth/jwt-nomad/config",
            json!({"jwt_validation_pubkeys": [pub_pem], "default_role": "nomad-workloads"}),
        ),
        (
            "POST",
            "/v1/sys/policies/acl/web",
            json!({"policy": "path \"secret/*\" { capabilities = [\"read\",\"list\"] }\npath \"pki/issue/web\" { capabilities = [\"update\"] }\npath \"sys/leases/renew\" { capabilities = [\"update\"] }\npath \"consul/creds/web\" { capabilities = [\"read\"] }"}),
        ),
        (
            "POST",
            "/v1/auth/jwt-nomad/role/nomad-workloads",
            json!({"role_type": "jwt", "bound_audiences": ["vault.io"], "user_claim": "sub", "token_policies": ["web"], "token_period": "30m"}),
        ),
        (
            "POST",
            "/v1/secret/data/app",
            json!({"data": {"password": "s3cr3t"}}),
        ),
        (
            "POST",
            "/v1/sys/mounts/pki",
            json!({"type": "pki", "config": {"max_lease_ttl": "24h"}}),
        ),
        (
            "POST",
            "/v1/pki/root/generate/internal",
            json!({"common_name": "spike.test", "ttl": "24h"}),
        ),
        (
            "POST",
            "/v1/pki/roles/web",
            json!({"allow_any_name": true, "generate_lease": true, "max_ttl": "1h"}),
        ),
        // A renewable dynamic secret: Consul ACL tokens from the Consul engine.
        ("POST", "/v1/sys/mounts/consul", json!({"type": "consul"})),
        (
            "POST",
            "/v1/consul/config/access",
            json!({"address": consul_addr.trim_start_matches("http://"), "token": ROOT}),
        ),
        (
            "POST",
            "/v1/consul/roles/web",
            json!({"service_identities": ["web"], "ttl": "10m", "max_ttl": "1h"}),
        ),
    ] {
        vault
            .call(m, p, ROOT, Some(b))
            .await
            .unwrap_or_else(|e| panic!("setup {p}: {e}"));
    }

    let token_jwt = jwt(&key_pem, "vault.io");
    let krate = vaultrs::auth::oidc::login(
        &root,
        "jwt-nomad",
        &token_jwt,
        Some("nomad-workloads".into()),
    )
    .await;
    let login = vault
        .call(
            "POST",
            "/v1/auth/jwt-nomad/login",
            "",
            Some(json!({"role": "nomad-workloads", "jwt": token_jwt})),
        )
        .await;
    let wi = login
        .as_ref()
        .map(|r| {
            r.body["auth"]["client_token"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .unwrap_or_default();
    t.row(
        "POST auth/:mount/login (workload identity JWT)",
        ok(krate, |a| format!("policies {:?}", a.token_policies)),
        login.map(|r| format!("policies {}", r.body["auth"]["token_policies"])),
    );
    let web = vc(&wi);

    let krate = vaultrs::kv2::read::<Value>(&web, "secret", "app").await;
    t.row(
        "GET :path (secret, KV v2)",
        ok(krate, |v| format!("data only: {v} (no metadata/lease)")),
        vault
            .call("GET", "/v1/secret/data/app", &wi, None)
            .await
            .map(|r| format!("data {} + metadata", r.body["data"]["data"])),
    );
    let krate = vaultrs::kv2::list(&web, "secret", "").await;
    t.row(
        "LIST :path (secrets)",
        ok(krate, |v| format!("{v:?} (KV only)")),
        vault
            .call("LIST", "/v1/secret/metadata/", &wi, None)
            .await
            .map(|r| format!("{}", r.body["data"]["keys"])),
    );

    let krate = vaultrs::pki::cert::generate(
        &web,
        "pki",
        "web",
        Some(
            vaultrs::api::pki::requests::GenerateCertificateRequest::builder()
                .common_name("web.service"),
        ),
    )
    .await;
    let issued = vault
        .call(
            "PUT",
            "/v1/pki/issue/web",
            &wi,
            Some(json!({"common_name": "web.service"})),
        )
        .await;
    t.row(
        "PUT :path (secret write; pkiCert)",
        ok(krate, |c| {
            format!("serial {} (lease_id dropped)", c.serial_number)
        }),
        issued.map(|r| {
            format!(
                "serial {} lease_id {}",
                r.body["data"]["serial_number"], r.body["lease_id"]
            )
        }),
    );
    let creds = vault.call("GET", "/v1/consul/creds/web", &wi, None).await;
    let lease = creds
        .as_ref()
        .map(|r| r.body["lease_id"].as_str().unwrap_or_default().to_string())
        .unwrap_or_default();
    t.row(
        "GET :path (dynamic secret: consul/creds)",
        "missing (no consul engine module)",
        creds.map(|r| {
            format!(
                "lease {} renewable={}",
                r.body["lease_id"], r.body["renewable"]
            )
        }),
    );
    t.row(
        "PUT sys/leases/renew",
        "missing",
        vault
            .call(
                "PUT",
                "/v1/sys/leases/renew",
                &wi,
                Some(json!({"lease_id": lease, "increment": 600})),
            )
            .await
            .map(|r| format!("lease_duration {}", r.body["lease_duration"])),
    );

    let krate = vaultrs::token::renew_self(&web, Some("30m")).await;
    t.row(
        "POST auth/token/renew-self",
        ok(krate, |a| format!("lease_duration {}", a.lease_duration)),
        vault
            .call(
                "POST",
                "/v1/auth/token/renew-self",
                &wi,
                Some(json!({"increment": "30m"})),
            )
            .await
            .map(|r| format!("lease_duration {}", r.body["auth"]["lease_duration"])),
    );
    let krate = vaultrs::token::revoke_self(&web).await;
    t.row(
        "POST auth/token/revoke-self",
        ok(krate, |_| "revoked".into()),
        // vaultrs already revoked the token; the thin client checks the token is gone.
        match vault
            .call("GET", "/v1/auth/token/lookup-self", &wi, None)
            .await
        {
            Err(e) if e.contains("403") => Ok("token rejected after revoke (403)".into()),
            other => Err(format!("{other:?}")),
        },
    );
}
