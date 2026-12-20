//! Namespaces (spec 01: namespaces, OSS level; public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/namespaces>; recorded
//! scenario `namespaces.toml`; jobs HTTP API plan H13, Q79–Q84).
//!
//! Every cluster has the namespace `default`. A dev agent writes it with
//! the built-in node pools, at index 1, as the reference does (Q79).

use ronin_jobspec::validate::multierror_texts;
use ronin_structs::Namespace;
use ronin_structs::go::Bytes;
use sha2::{Digest, Sha256};

/// The namespace of jobs that name none.
pub const DEFAULT: &str = "default";
/// `default`'s description (recorded).
pub const DESC_DEFAULT: &str = "Default shared namespace";

/// The pattern a namespace name must match (recorded text).
pub const NAME_PATTERN: &str = "^[a-zA-Z0-9-]{1,128}$";
/// 500: deleting `default` (recorded).
pub const ERR_DELETE_DEFAULT: &str = "can not delete default namespace";
/// 500: deleting a namespace that does not exist (recorded).
pub const ERR_NOT_FOUND: &str = "namespace not found";

/// Why `ns` cannot be written (recorded 500 texts): its name, then a quota
/// (quotas are Enterprise, so every one is unknown).
///
/// # Errors
/// The text to answer.
pub fn validate(ns: &Namespace) -> Result<(), String> {
    let name = &ns.name;
    let valid = (1..=128).contains(&name.chars().count())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
    if !valid {
        return Err(format!(
            "Invalid namespace {name:?}: {}",
            multierror_texts(&[format!(
                "invalid name {name:?}. Must match regex {NAME_PATTERN}"
            )])
        ));
    }
    if !ns.quota.is_empty() {
        return Err(format!(
            "namespace {name:?} using non-existent quota {:?}",
            ns.quota
        ));
    }
    Ok(())
}

/// Refuses a job whose namespace does not exist (recorded text, plan
/// Q83). An empty namespace and `default` always count as existing.
///
/// # Errors
/// The text to answer (without its multierror frame).
pub fn check_job_namespace(
    state: &ronin_state::State,
    job: &ronin_structs::Job,
) -> Result<(), String> {
    let ns = job.namespace.as_str();
    if ns.is_empty() || ns == DEFAULT || state.namespace(ns).is_some() {
        Ok(())
    } else {
        Err(format!(
            "job {:?} is in nonexistent namespace {ns:?}",
            job.id
        ))
    }
}

/// A namespace's hash (provisional, plan Q79: the reference's derivation
/// is not observable): SHA-256 over its name, description, meta in key
/// order and quota, each length-prefixed.
#[must_use]
pub fn namespace_hash(ns: &Namespace) -> Vec<u8> {
    let mut h = Sha256::new();
    let mut field = |bytes: &[u8]| {
        h.update((bytes.len() as u64).to_be_bytes());
        h.update(bytes);
    };
    field(ns.name.as_bytes());
    field(ns.description.as_bytes());
    let mut meta: Vec<(&String, &String)> = ns.meta.iter().flatten().collect();
    meta.sort();
    for (k, v) in meta {
        field(k.as_bytes());
        field(v.as_bytes());
    }
    field(ns.quota.as_bytes());
    h.finalize().to_vec()
}

/// The `default` namespace, as a fresh agent has it (recorded, without
/// indexes), hashed.
#[must_use]
pub fn default_namespace() -> Namespace {
    let mut ns = Namespace {
        name: DEFAULT.to_owned(),
        description: DESC_DEFAULT.to_owned(),
        ..Namespace::default()
    };
    ns.hash = Some(Bytes(namespace_hash(&ns)));
    ns
}
