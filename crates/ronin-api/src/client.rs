//! The HTTP client (`docs/protocol/cli.md`, "Requests" and "Transport
//! errors"; region, namespace and token as the public API docs describe
//! them: `?region=`, `?namespace=`, `X-Nomad-Token`).

use std::error::Error as _;
use std::fmt::Write as _;
use std::path::Path;

use std::time::Duration;

use reqwest::{Certificate, Identity, Method, Url};
use serde_json::Value;

use crate::{ApiError, BLOCKING_WAIT, Config, TlsConfig, blocking_timeout};

/// Transport text for a request that ran past [`Config::timeout`].
///
/// Provisional: no recording shows the reference's wording.
pub const TIMEOUT_TEXT: &str = "request timed out";

/// Recorded Go text for a scheme other than `http`/`https`, followed by the
/// quoted scheme (`cli-basics/unsupported-scheme`).
pub const UNSUPPORTED_SCHEME_TEXT: &str = "unsupported protocol scheme";

/// Recorded Go text after `dial tcp <host>:<port>: ` for a refused
/// connection (`cli-basics/refused-address`).
pub const CONNECTION_REFUSED_TEXT: &str = "connect: connection refused";

/// Configuration text for a CA file or directory without any certificate.
///
/// Provisional: no recording uses TLS.
pub const NO_CERTIFICATE_TEXT: &str = "no certificate found";

/// Configuration text for an `https` address with a `-tls-server-name`
/// that is no host name (an IP literal or an invalid name), after the name.
///
/// Provisional: no recording uses TLS.
pub const SERVER_NAME_TEXT: &str = "the TLS server name must be a host name";

/// Configuration text for a client certificate without a key, or the
/// reverse.
///
/// Provisional: no recording uses TLS.
pub const CERT_KEY_PAIR_TEXT: &str = "a client certificate and a client key must be given together";

/// The User-Agent ronin sends. Not compared: a replay matches method, path,
/// query and body only. Provisional: the recorded one is `Go-http-client/1.1`.
const USER_AGENT: &str = concat!("ronin/", env!("CARGO_PKG_VERSION"));

/// An answer with a 2xx status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    /// The status code.
    pub status: u16,
    /// The `X-Nomad-Index` header, when present and a number.
    pub index: Option<u64>,
    /// The `X-Nomad-NextToken` header (pagination), when present.
    pub next_token: Option<String>,
    /// The body, decompressed.
    pub body: Vec<u8>,
}

/// An HTTP client for one agent address.
#[derive(Debug)]
pub struct Client {
    http: reqwest::Client,
    cfg: Config,
}

impl Client {
    /// Builds the client: one connection pool, gzip on (so
    /// `Accept-Encoding: gzip` is sent, as recorded), no proxy, the
    /// configured timeout and TLS files.
    ///
    /// # Errors
    ///
    /// [`ApiError::Config`] when a TLS file cannot be read or holds no
    /// usable certificate or key.
    pub fn new(cfg: Config) -> Result<Client, ApiError> {
        let builder = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .gzip(true)
            // Provisional: proxy variables are ignored; no recording sets one.
            .no_proxy()
            .timeout(cfg.timeout);
        let mut builder = apply_tls(builder, &cfg.tls)?;
        // R4: the server name's connections go to the address's sockets.
        if let Ok(url) = Url::parse(&cfg.address)
            && url.scheme() == "https"
            && let Some(name) = cfg.tls.server_name.as_deref()
        {
            // A name that cannot be pinned is refused, never ignored.
            let named = server_name_url(&url, Some(name))
                .ok_or_else(|| config_error(name, &SERVER_NAME_TEXT))?;
            // shortcut: a blocking system lookup, bounded by the resolver's timeouts and not by `timeout` (Q3); move it into the request if that matters.
            let addrs = url
                .socket_addrs(|| None)
                .map_err(|e| config_error(&cfg.address, &e))?;
            // The host as the URL normalised it (lower case), so it matches.
            builder = builder.resolve_to_addrs(named.host_str().unwrap_or_default(), &addrs);
        }
        let http = builder
            .build()
            .map_err(|e| ApiError::Config(error_chain(&e)))?;
        Ok(Client { http, cfg })
    }

    /// The configured address, as given.
    #[must_use]
    pub fn address(&self) -> &str {
        &self.cfg.address
    }

    /// Sends `GET <address><path>?<query>`. The configured region and
    /// namespace join the query (a `namespace` in `query` wins); the token goes in `X-Nomad-Token`.
    ///
    /// # Errors
    ///
    /// [`ApiError::Transport`] when no answer arrives, [`ApiError::Status`]
    /// for a status outside 2xx.
    pub async fn get(&self, path: &str, query: &[(&str, String)]) -> Result<Response, ApiError> {
        self.send(Method::GET, path, query, None, None).await
    }

    /// A blocking read: [`Client::get`] with `index=<index>` added and no
    /// `wait=`, as the monitor sends it (`docs/protocol/cli.md`, "The
    /// monitor"), so the agent holds it for [`crate::BLOCKING_WAIT`]; the
    /// request's timeout is
    /// [`blocking_timeout`](crate::blocking_timeout)`(BLOCKING_WAIT)` in
    /// place of the client's (Q16).
    ///
    /// # Errors
    ///
    /// As [`Client::get`].
    pub async fn get_blocking(
        &self,
        path: &str,
        query: &[(&str, String)],
        index: u64,
    ) -> Result<Response, ApiError> {
        let mut query = query.to_vec();
        query.push(("index", index.to_string()));
        let timeout = blocking_timeout(BLOCKING_WAIT);
        self.send(Method::GET, path, &query, None, Some(timeout))
            .await
    }

    /// Sends `PUT`, with `body` as JSON when given (see [`Client::send`]).
    ///
    /// # Errors
    ///
    /// As [`Client::get`].
    pub async fn put(
        &self,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<Response, ApiError> {
        self.send(Method::PUT, path, query, body, None).await
    }

    /// Sends `DELETE` without a body.
    ///
    /// # Errors
    ///
    /// As [`Client::get`].
    pub async fn delete(&self, path: &str, query: &[(&str, String)]) -> Result<Response, ApiError> {
        self.send(Method::DELETE, path, query, None, None).await
    }

    /// Sends one request. A body is compact JSON with a trailing newline
    /// and no `Content-Type` header, as the reference sends it
    /// (`docs/protocol/cli.md`, "Job writes"); `timeout` replaces the
    /// client's.
    async fn send(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
        timeout: Option<Duration>,
    ) -> Result<Response, ApiError> {
        let raw = self.url(path, query);
        let name = go_method(&method);
        let fail = |text: String| ApiError::Transport {
            method: name,
            url: raw.clone(),
            text,
        };
        let url = Url::parse(&raw).map_err(|e| fail(url_parse_text(&e)))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(fail(format!(
                "{UNSUPPORTED_SCHEME_TEXT} {:?}",
                url.scheme()
            )));
        }
        let mut req = match server_name_url(&url, self.cfg.tls.server_name.as_deref()) {
            // The Host header keeps the address, as without the name.
            Some(named) => self
                .http
                .request(method, named)
                .header("Host", authority(&url)),
            None => self.http.request(method, url.clone()),
        };
        if let Some(body) = body {
            let mut bytes = body.to_string().into_bytes();
            bytes.push(b'\n');
            req = req.body(bytes);
        }
        if let Some(timeout) = timeout {
            req = req.timeout(timeout);
        }
        if let Some(token) = &self.cfg.token {
            req = req.header("X-Nomad-Token", token);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| fail(transport_text(&e, &url)))?;
        let status = resp.status().as_u16();
        let header = |name: &str| {
            resp.headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let index = header("X-Nomad-Index").and_then(|v| v.parse().ok());
        let next_token = header("X-Nomad-NextToken");
        let body = resp
            .bytes()
            .await
            .map_err(|e| fail(transport_text(&e, &url)))?
            .to_vec();
        if !(200..300).contains(&status) {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        Ok(Response {
            status,
            index,
            next_token,
            body,
        })
    }

    /// The request URL: the address without a trailing `/` (provisional: no
    /// recording uses such an address), the path with each `/`-separated
    /// segment escaped like a query value but `&` kept and a space as `%20`
    /// (`&` kept and `<` escaped as recorded, `cli-job-reads/job-status-escaped`;
    /// the rest provisional; `/` stays, as the recorded `pj/dispatch-…`
    /// requests send it), and
    /// the query with the region and namespace added, sorted by key and
    /// escaped as Go does (the recordings show `per_page=20&prefix=web` and
    /// `namespace=%2A`).
    fn url(&self, path: &str, query: &[(&str, String)]) -> String {
        let mut pairs: Vec<(&str, &str)> = query.iter().map(|(k, v)| (*k, v.as_str())).collect();
        // A namespace in the query wins: reads after a lookup send the
        // namespace it found (`cli-job-reads/job-status`).
        if let Some(ns) = &self.cfg.namespace
            && !pairs.iter().any(|&(k, _)| k == "namespace")
        {
            pairs.push(("namespace", ns));
        }
        if let Some(region) = &self.cfg.region {
            pairs.push(("region", region));
        }
        pairs.sort_by_key(|&(k, _)| k);
        // `+` only comes from a space: a literal `+` is `%2B` already.
        let path: Vec<String> = path
            .split('/')
            .map(|seg| query_escape(seg).replace('+', "%20").replace("%26", "&"))
            .collect();
        // shortcut: an ID of `.` or `..` is resolved away by the URL parser; escape dots if such IDs turn up.
        let mut url = format!(
            "{}{}",
            self.cfg.address.trim_end_matches('/'),
            path.join("/")
        );
        for (i, (k, v)) in pairs.iter().enumerate() {
            url.push(if i == 0 { '?' } else { '&' });
            url.push_str(&query_escape(k));
            url.push('=');
            url.push_str(&query_escape(v));
        }
        url
    }
}

/// `url` with its host replaced by `-tls-server-name`, so the certificate
/// is verified against that name; [`Client::new`] pins the name to the
/// address's sockets (R4, `docs/protocol/cli.md`, "Rulings (C6)"). Only
/// for `https` and a name that is a domain; [`Client::new`] refuses any
/// other name, as `resolve` pins domains only.
fn server_name_url(url: &Url, name: Option<&str>) -> Option<Url> {
    let mut named = url.clone();
    (url.scheme() == "https" && named.set_host(name).is_ok() && named.domain().is_some())
        .then_some(named)
}

/// The URL's `host[:port]`, as Go's Host header carries it.
fn authority(url: &Url) -> String {
    let host = url.host_str().unwrap_or_default();
    url.port()
        .map_or_else(|| host.to_owned(), |port| format!("{host}:{port}"))
}

/// The method as [`ApiError::Transport`] carries it; only the client's
/// own methods reach here.
fn go_method(method: &Method) -> &'static str {
    match *method {
        Method::PUT => "PUT",
        Method::DELETE => "DELETE",
        _ => "GET",
    }
}

/// Go's query escaping: letters, digits and `-_.~` stay, a space becomes
/// `+`, every other byte `%XX` in upper case.
fn query_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(char::from(b));
            }
            b' ' => out.push('+'),
            _ => {
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    out
}

/// The transport text for a failed request. A refused connection reads as
/// recorded (`dial tcp <host>:<port>: connect: connection refused`, with the
/// URL's host and port; provisional for a host name or a defaulted port, as
/// only an IP literal with a port is recorded); a timeout is [`TIMEOUT_TEXT`]; anything else is
/// [`other_transport_text`].
fn transport_text(err: &reqwest::Error, url: &Url) -> String {
    if err.is_timeout() {
        return TIMEOUT_TEXT.to_owned();
    }
    let mut source: Option<&(dyn std::error::Error + 'static)> = err.source();
    let mut innermost = None;
    while let Some(cause) = source {
        // One condition, not an `if let` chain: whether a test meets an
        // `io::Error` of another kind depends on timing (coverage flapped).
        if cause
            .downcast_ref::<std::io::Error>()
            .map(std::io::Error::kind)
            == Some(std::io::ErrorKind::ConnectionRefused)
        {
            let host = url.host_str().unwrap_or_default();
            let port = url.port_or_known_default().unwrap_or_default();
            return format!("dial tcp {host}:{port}: {CONNECTION_REFUSED_TEXT}");
        }
        innermost = Some(cause);
        source = cause.source();
    }
    other_transport_text(err, innermost)
}

/// The transport text for any failure without a recorded Go text: the
/// innermost cause's text, or the error's own when it has no cause.
///
/// Provisional (Q3 of the CLI plan): no recording shows these failures.
fn other_transport_text(
    err: &reqwest::Error,
    innermost: Option<&(dyn std::error::Error + 'static)>,
) -> String {
    innermost.map_or_else(|| err.to_string(), ToString::to_string)
}

/// The transport text for an address that does not parse as a URL: the URL
/// parser's own text.
///
/// Provisional: no recording uses such an address.
fn url_parse_text(err: &dyn std::fmt::Display) -> String {
    err.to_string()
}

/// A configuration error about `what` (a path or paths): `<what>: <cause>`.
///
/// Provisional: no recording uses TLS.
fn config_error(what: &str, cause: &dyn std::fmt::Display) -> ApiError {
    ApiError::Config(format!("{what}: {cause}"))
}

/// `err` and its causes, joined by `: `.
fn error_chain(err: &dyn std::error::Error) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        let _ = write!(text, ": {cause}");
        source = cause.source();
    }
    text
}

/// Applies the TLS options. The error texts are provisional.
fn apply_tls(
    mut builder: reqwest::ClientBuilder,
    tls: &TlsConfig,
) -> Result<reqwest::ClientBuilder, ApiError> {
    if let Some(file) = &tls.ca_cert {
        let certs = read_certs(Path::new(file))?;
        if certs.is_empty() {
            return Err(config_error(file, &NO_CERTIFICATE_TEXT));
        }
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    // Provisional CA directory rules (no recording uses TLS): every regular
    // file's PEM certificates are trusted, files without any are skipped,
    // and the directory must yield at least one.
    if let Some(dir) = &tls.ca_path {
        let entries = std::fs::read_dir(dir).map_err(|e| config_error(dir, &e))?;
        let mut found = 0_usize;
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            for cert in read_certs(&path)? {
                builder = builder.add_root_certificate(cert);
                found += 1;
            }
        }
        if found == 0 {
            return Err(config_error(dir, &NO_CERTIFICATE_TEXT));
        }
    }
    match (&tls.client_cert, &tls.client_key) {
        (Some(cert), Some(key)) => {
            let mut pem = read(Path::new(cert))?;
            pem.push(b'\n');
            pem.extend(read(Path::new(key))?);
            let identity = Identity::from_pem(&pem)
                .map_err(|e| config_error(&format!("{cert}, {key}"), &error_chain(&e)))?;
            builder = builder.identity(identity);
        }
        (Some(_), None) | (None, Some(_)) => {
            return Err(ApiError::Config(CERT_KEY_PAIR_TEXT.to_owned()));
        }
        (None, None) => {}
    }
    Ok(builder.tls_danger_accept_invalid_certs(tls.skip_verify))
}

/// Reads a file, with its path in the error.
fn read(path: &Path) -> Result<Vec<u8>, ApiError> {
    std::fs::read(path).map_err(|e| config_error(&path.display().to_string(), &e))
}

/// The certificates of a PEM file; a file without any yields none.
fn read_certs(path: &Path) -> Result<Vec<Certificate>, ApiError> {
    let pem = read(path)?;
    Certificate::from_pem_bundle(&pem)
        .map_err(|e| config_error(&path.display().to_string(), &error_chain(&e)))
}
