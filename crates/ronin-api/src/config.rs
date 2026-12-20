//! The global options and their environment variables
//! (`docs/protocol/cli.md`, "Global options and environment").

use std::time::Duration;

/// The address used when neither `-address` nor `NOMAD_ADDR` is given, as the
/// reference's usage text names it.
pub const DEFAULT_ADDRESS: &str = "http://127.0.0.1:4646";

/// How long a request may take before it fails.
///
/// Provisional: no recording shows the reference's limit. 30 s keeps an
/// unreachable agent from hanging the CLI.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// How long the agent holds a blocking read that names no `wait`: the
/// public API docs' default of 5 minutes (spec 04, BQ-1). The CLI sends no
/// `wait=` (`docs/protocol/cli.md`, "The monitor").
pub const BLOCKING_WAIT: Duration = Duration::from_secs(300);

/// Time a blocking read may take past the agent's longest hold, for the
/// answer to arrive (Q16 of the CLI plan).
///
/// Provisional: no recording shows the reference's limit.
pub const BLOCKING_MARGIN: Duration = Duration::from_secs(10);

/// The timeout of a blocking read the agent holds for `wait`: `wait`, plus
/// the agent's jitter of up to `wait / 16` (BQ-1), plus [`BLOCKING_MARGIN`].
/// It replaces [`Config::timeout`] for that request, which would otherwise
/// cut the read off (Q16 of the CLI plan).
#[must_use]
pub fn blocking_timeout(wait: Duration) -> Duration {
    wait + wait / 16 + BLOCKING_MARGIN
}

/// The TLS options (`-ca-cert`, `-ca-path`, `-client-cert`, `-client-key`,
/// `-tls-server-name`, `-tls-skip-verify`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TlsConfig {
    /// PEM file with CA certificates to trust (`NOMAD_CACERT`).
    pub ca_cert: Option<String>,
    /// Directory of PEM files with CA certificates to trust (`NOMAD_CAPATH`).
    pub ca_path: Option<String>,
    /// PEM client certificate (`NOMAD_CLIENT_CERT`); needs `client_key`.
    pub client_cert: Option<String>,
    /// PEM client key (`NOMAD_CLIENT_KEY`); needs `client_cert`.
    pub client_key: Option<String>,
    /// Name to verify the server certificate against
    /// (`NOMAD_TLS_SERVER_NAME`). Carried, but not applied yet: the HTTP
    /// client has no override for it, so the URL's host is verified.
    pub server_name: Option<String>,
    /// Accept any server certificate (`NOMAD_SKIP_VERIFY`).
    pub skip_verify: bool,
}

/// What a [`Client`](crate::Client) talks to and how.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Base URL of the agent, e.g. `http://127.0.0.1:4646`.
    pub address: String,
    /// Region, sent as the `region` query parameter when set.
    pub region: Option<String>,
    /// Namespace, sent as the `namespace` query parameter when set.
    pub namespace: Option<String>,
    /// ACL token, sent as the `X-Nomad-Token` header when set.
    pub token: Option<String>,
    /// TLS options.
    pub tls: TlsConfig,
    /// Limit for a whole request; [`REQUEST_TIMEOUT`] by default.
    pub timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Config::from_env(&|_| None)
    }
}

impl Config {
    /// Builds the configuration from environment variables, read through
    /// `env` so callers and tests choose the source. An empty variable counts
    /// as unset.
    #[must_use]
    pub fn from_env(env: &dyn Fn(&str) -> Option<String>) -> Config {
        let var = |name: &str| env(name).filter(|v| !v.is_empty());
        Config {
            address: var("NOMAD_ADDR").unwrap_or_else(|| DEFAULT_ADDRESS.to_owned()),
            region: var("NOMAD_REGION"),
            namespace: var("NOMAD_NAMESPACE"),
            token: var("NOMAD_TOKEN"),
            tls: TlsConfig {
                ca_cert: var("NOMAD_CACERT"),
                ca_path: var("NOMAD_CAPATH"),
                client_cert: var("NOMAD_CLIENT_CERT"),
                client_key: var("NOMAD_CLIENT_KEY"),
                server_name: var("NOMAD_TLS_SERVER_NAME"),
                skip_verify: var("NOMAD_SKIP_VERIFY").is_some_and(|v| parse_go_bool(&v)),
            },
            timeout: REQUEST_TIMEOUT,
        }
    }
}

/// Go's boolean spellings for `true`; anything else, including an
/// unparsable value, is `false` (provisional: no recording sets the
/// variable).
fn parse_go_bool(v: &str) -> bool {
    matches!(v, "1" | "t" | "T" | "TRUE" | "true" | "True")
}
