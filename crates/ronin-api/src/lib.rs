//! The HTTP client of the `ronin` CLI (layer 2).
//!
//! It speaks to a Nomad-compatible agent over `/v1/...` with the CLI's global
//! options (address, region, namespace, token, TLS) and reports transport
//! failures in the reference CLI's words (`docs/protocol/cli.md`: global
//! options, transport errors, requests).

mod client;
mod config;
mod error;

pub use client::{Client, Response, TIMEOUT_TEXT};
pub use config::{Config, DEFAULT_ADDRESS, REQUEST_TIMEOUT, TlsConfig};
pub use error::ApiError;
