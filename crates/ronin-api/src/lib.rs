//! The HTTP client of the `ronin` CLI (layer 2).
//!
//! It speaks to a Nomad-compatible agent over `/v1/...` with the CLI's global
//! options (address, region, namespace, token, TLS) and reports transport
//! failures in the reference CLI's words (`docs/protocol/cli.md`: global
//! options, transport errors, requests).

mod client;
mod config;
mod error;

pub use client::{
    CERT_KEY_PAIR_TEXT, CONNECTION_REFUSED_TEXT, Client, NO_CERTIFICATE_TEXT, Response,
    SERVER_NAME_TEXT, TIMEOUT_TEXT, UNSUPPORTED_SCHEME_TEXT,
};
pub use config::{
    BLOCKING_MARGIN, BLOCKING_WAIT, Config, DEFAULT_ADDRESS, REQUEST_TIMEOUT, TlsConfig,
    blocking_timeout,
};
pub use error::{ApiError, STATUS_TEXT};
