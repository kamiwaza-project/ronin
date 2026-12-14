//! Variables (jobs HTTP API plan H14, Q85–Q91; recorded scenario
//! `variables.toml`): the path rules, and the writes' checks.

use std::collections::BTreeMap;
use std::sync::Arc;

use ronin_state::Txn;
use ronin_structs::variable::Variable;

use crate::commit::CommitError;

/// The top-level directory only Nomad's own paths may use.
const NOMAD_DIR: &str = "nomad";

/// The directories allowed under [`NOMAD_DIR`].
const NOMAD_ALLOWED: [&str; 2] = ["nomad/jobs", "nomad/job-templates"];

/// 400 text for a path under `nomad/` outside the allowed ones (recorded
/// `path-nomad-other`).
pub const ERR_NOMAD_PATH: &str = "only paths at \"nomad/jobs\" or \"nomad/job-templates\" and below are valid paths under the top-level \"nomad\" directory";

/// Checks a variable path (plan Q87): ASCII letters and digits, `~`, `_`,
/// `-` and `/` only, and under `nomad/` only `nomad/jobs` and
/// `nomad/job-templates` and below.
///
/// # Errors
/// The recorded text, without the `RPC Error:: 400,` lead the route adds.
pub fn check_path(path: &str) -> Result<(), String> {
    let valid = !path.is_empty()
        && path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'~' | b'_' | b'-' | b'/'));
    if !valid {
        return Err(format!("invalid path {path:?}"));
    }
    let top = path.split('/').next().unwrap_or_default();
    let allowed = NOMAD_ALLOWED
        .iter()
        .any(|dir| path == *dir || path.strip_prefix(dir).is_some_and(|r| r.starts_with('/')));
    if top == NOMAD_DIR && !allowed {
        return Err(ERR_NOMAD_PATH.to_owned());
    }
    Ok(())
}

/// 400 text: the items are over the limit (observed, plan Q88).
pub const ERR_TOO_BIG: &str = "variables are limited to 64KiB in total size";

/// The most bytes of keys and values a variable holds (observed).
pub const MAX_SIZE: usize = 64 * 1024;

/// Checks a variable's size (plan Q88).
///
/// # Errors
/// [`ERR_TOO_BIG`] when its keys and values are over [`MAX_SIZE`] bytes.
pub fn check_size(v: &Variable) -> Result<(), &'static str> {
    if v.size() > MAX_SIZE {
        Err(ERR_TOO_BIG)
    } else {
        Ok(())
    }
}

/// What a variable write does (plan Q88, Q90).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VarOp {
    /// Writes the items.
    Set,
}

/// Why a variable write was refused (plan Q89, Q90): the route answers 409
/// with the variable each names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VarConflict {
    /// The check-and-set index is not the variable's: the current one,
    /// answered at its index.
    Changed(Arc<Variable>),
    /// The check-and-set names a variable that does not exist: the zero
    /// body at index 0.
    Missing {
        /// Its namespace.
        namespace: String,
        /// Its path.
        path: String,
    },
}

/// A variable write (the fields of `Write::SetVariable`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Set {
    /// Its namespace.
    pub namespace: String,
    /// Its path.
    pub path: String,
    /// The items to write.
    pub items: BTreeMap<String, String>,
    /// The `ModifyIndex` the writer saw (0: none), if it checks.
    pub cas: Option<u64>,
    /// What the write does.
    pub op: VarOp,
}

fn conflict(c: VarConflict) -> CommitError {
    CommitError::Variable(Box::new(c))
}

/// Refuses a write whose `cas` is not the current variable's
/// `ModifyIndex` (0 for none, plan Q89).
fn check_cas(
    current: Option<&Arc<Variable>>,
    namespace: &str,
    path: &str,
    cas: Option<u64>,
) -> Result<(), CommitError> {
    match (cas, current) {
        (Some(c), Some(v)) if v.modify_index != c => Err(conflict(VarConflict::Changed(v.clone()))),
        (Some(c), None) if c != 0 => Err(conflict(VarConflict::Missing {
            namespace: namespace.to_owned(),
            path: path.to_owned(),
        })),
        _ => Ok(()),
    }
}

/// Applies a variable write at the transaction's index, at `now` (Unix
/// nanoseconds); returns the written variable.
///
/// # Errors
/// [`CommitError::Variable`] when its check-and-set fails.
pub fn set(txn: &mut Txn<'_>, write: Set, now: i64) -> Result<Arc<Variable>, CommitError> {
    let index = txn.index();
    let current = txn.state().variable(&write.namespace, &write.path).cloned();
    check_cas(current.as_ref(), &write.namespace, &write.path, write.cas)?;
    let VarOp::Set = write.op;
    let v = Arc::new(Variable {
        lock: current.as_ref().and_then(|c| c.lock.clone()),
        create_index: current.as_ref().map_or(index, |c| c.create_index),
        create_time: current.as_ref().map_or(now, |c| c.create_time),
        modify_index: index,
        modify_time: now,
        namespace: write.namespace,
        path: write.path,
        items: write.items,
    });
    txn.upsert_variable(Arc::clone(&v));
    Ok(v)
}

/// Deletes a variable; a missing one deletes nothing but is still a write.
///
/// # Errors
/// [`CommitError::Variable`] when its check-and-set fails.
pub fn delete(
    txn: &mut Txn<'_>,
    namespace: &str,
    path: &str,
    cas: Option<u64>,
) -> Result<(), CommitError> {
    let current = txn.state().variable(namespace, path).cloned();
    check_cas(current.as_ref(), namespace, path, cas)?;
    txn.delete_variable(namespace, path);
    Ok(())
}
