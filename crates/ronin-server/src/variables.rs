//! Variables (jobs HTTP API plan H14, Q85–Q91; recorded scenario
//! `variables.toml`): the path rules, and the writes' checks.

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
