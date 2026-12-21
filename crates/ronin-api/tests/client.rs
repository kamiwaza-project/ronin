//! The HTTP client against a local socket server (`docs/protocol/cli.md`:
//! global options, transport errors, requests).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use ronin_api::{
    ApiError, BLOCKING_MARGIN, BLOCKING_WAIT, CERT_KEY_PAIR_TEXT, Client, Config,
    NO_CERTIFICATE_TEXT, REQUEST_TIMEOUT, SERVER_NAME_TEXT, STATUS_TEXT, TIMEOUT_TEXT, TlsConfig,
    blocking_timeout,
};
use serde_json::Value;

/// A request as the server saw it.
struct Seen {
    request_line: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

/// Reads one request (head and `Content-Length` body) from `stream`.
fn read_head(stream: &mut impl Read) -> Seen {
    let mut buf = Vec::new();
    let mut byte = [0_u8; 1];
    while !buf.ends_with(b"\r\n\r\n") {
        if stream.read(&mut byte).unwrap() == 0 {
            break;
        }
        buf.push(byte[0]);
    }
    let text = String::from_utf8(buf).unwrap();
    let mut lines = text.split("\r\n");
    let request_line = lines.next().unwrap().to_owned();
    let headers = lines
        .filter(|l| !l.is_empty())
        .map(|l| {
            let (k, v) = l.split_once(':').unwrap();
            (k.trim().to_ascii_lowercase(), v.trim().to_owned())
        })
        .collect::<HashMap<String, String>>();
    let length = headers
        .get("content-length")
        .map_or(0, |l| l.parse().unwrap());
    let mut body = vec![0; length];
    stream.read_exact(&mut body).unwrap();
    Seen {
        request_line,
        headers,
        body,
    }
}

/// Serves one request with `response` (raw HTTP/1.1) and hands back what it saw.
fn serve_once(response: Vec<u8>) -> (String, mpsc::Receiver<Seen>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let seen = read_head(&mut stream);
        stream.write_all(&response).unwrap();
        stream.flush().unwrap();
        tx.send(seen).unwrap();
    });
    (addr, rx)
}

fn ok_response(extra_headers: &str, body: &[u8]) -> Vec<u8> {
    let mut out = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra_headers}Connection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    out.extend_from_slice(body);
    out
}

fn config(address: &str) -> Config {
    Config {
        address: address.to_owned(),
        ..Config::from_env(&|_| None)
    }
}

fn tls_file(name: &str) -> String {
    let mut p = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    p.push("tests/tls");
    p.push(name);
    p.to_string_lossy().into_owned()
}

/// Serves one request over TLS with `server-cert.pem`, whose only name is
/// `server.test`; a failed handshake serves nothing.
fn serve_tls_once(response: Vec<u8>) -> (String, mpsc::Receiver<Seen>) {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    let certs = CertificateDer::pem_file_iter(tls_file("server-cert.pem"))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_file(tls_file("server-key.pem")).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let tls = Arc::new(
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("https://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let (tcp, _) = listener.accept().unwrap();
        let mut stream = rustls::StreamOwned::new(rustls::ServerConnection::new(tls).unwrap(), tcp);
        if stream.conn.complete_io(&mut stream.sock).is_err() {
            return;
        }
        let seen = read_head(&mut stream);
        stream.write_all(&response).unwrap();
        stream.flush().unwrap();
        tx.send(seen).unwrap();
    });
    (addr, rx)
}

/// A client trusting `server-ca.pem` and verifying against `server_name`.
fn tls_client(address: &str, server_name: Option<&str>) -> Client {
    let tls = TlsConfig {
        ca_cert: Some(tls_file("server-ca.pem")),
        server_name: server_name.map(str::to_owned),
        ..TlsConfig::default()
    };
    Client::new(Config {
        tls,
        ..config(address)
    })
    .unwrap()
}

// req: CLI-002 (the reference's request headers; no region, namespace or token unless set)
#[tokio::test]
async fn get_sends_the_recorded_headers() {
    let (addr, rx) = serve_once(ok_response("", b"[]"));
    let client = Client::new(config(&addr)).unwrap();
    let resp = client.get("/v1/jobs", &[]).await.unwrap();
    assert_eq!(resp.status, 200);
    let seen = rx.recv().unwrap();
    assert_eq!(seen.request_line, "GET /v1/jobs HTTP/1.1");
    assert_eq!(seen.headers["accept-encoding"], "gzip");
    assert!(
        seen.headers["user-agent"].starts_with("ronin/"),
        "{:?}",
        seen.headers["user-agent"]
    );
    assert!(!seen.headers.contains_key("x-nomad-token"));
}

// req: CLI-002 (region and namespace as query parameters, token as X-Nomad-Token)
#[tokio::test]
async fn region_namespace_and_token_go_on_the_request() {
    let (addr, rx) = serve_once(ok_response("", b"[]"));
    let cfg = Config {
        region: Some("eu west".to_owned()),
        namespace: Some("*".to_owned()),
        token: Some("s3cret".to_owned()),
        ..config(&addr)
    };
    let client = Client::new(cfg).unwrap();
    client
        .get(
            "/v1/evaluations",
            &[("per_page", "20".to_owned()), ("job", "a&b<c".to_owned())],
        )
        .await
        .unwrap();
    let seen = rx.recv().unwrap();
    // Keys sorted, values escaped like the recorded `namespace=%2A`.
    assert_eq!(
        seen.request_line,
        "GET /v1/evaluations?job=a%26b%3Cc&namespace=%2A&per_page=20&region=eu+west HTTP/1.1"
    );
    assert_eq!(seen.headers["x-nomad-token"], "s3cret");
}

// req: CLI-002 (a read after a lookup sends the namespace the lookup
// found, in place of the configured one; cli-job-reads/job-status)
#[tokio::test]
async fn a_namespace_in_the_query_wins() {
    let (addr, rx) = serve_once(ok_response("", b"{}"));
    let cfg = Config {
        namespace: Some("*".to_owned()),
        ..config(&addr)
    };
    let client = Client::new(cfg).unwrap();
    client
        .get("/v1/job/web", &[("namespace", "default".to_owned())])
        .await
        .unwrap();
    let seen = rx.recv().unwrap();
    assert_eq!(
        seen.request_line,
        "GET /v1/job/web?namespace=default HTTP/1.1"
    );
}

// req: CLI-002 (a query of the caller's only, sorted by key)
#[tokio::test]
async fn query_is_sorted_and_go_escaped() {
    let (addr, rx) = serve_once(ok_response("", b"[]"));
    let client = Client::new(config(&format!("{addr}/"))).unwrap();
    client
        .get(
            "/v1/jobs",
            &[
                ("prefix", "web-1_.~x/é".to_owned()),
                ("per_page", "20".to_owned()),
            ],
        )
        .await
        .unwrap();
    let seen = rx.recv().unwrap();
    assert_eq!(
        seen.request_line,
        "GET /v1/jobs?per_page=20&prefix=web-1_.~x%2F%C3%A9 HTTP/1.1"
    );
}

// req: CLI-002 (IDs in paths are escaped per segment: `&` kept and `<`
// escaped as recorded, cli-job-reads/job-status-escaped; the rest
// provisional, CLI plan Q3)
#[tokio::test]
async fn path_segments_are_escaped() {
    let (addr, rx) = serve_once(ok_response("", b"{}"));
    let client = Client::new(config(&addr)).unwrap();
    client
        .get("/v1/job/a&b<c d?#é+/x.y~_-", &[("q", "1".to_owned())])
        .await
        .unwrap();
    let seen = rx.recv().unwrap();
    // `/` stays, as the recorded `pj/dispatch-…` requests send it.
    assert_eq!(
        seen.request_line,
        "GET /v1/job/a&b%3Cc%20d%3F%23%C3%A9%2B/x.y~_-?q=1 HTTP/1.1"
    );
}

// req: CLI-003 (X-Nomad-Index and X-Nomad-NextToken feed pagination)
#[tokio::test]
async fn index_and_next_token_are_read() {
    let (addr, _rx) = serve_once(ok_response(
        "X-Nomad-Index: 17\r\nX-Nomad-Nexttoken: 15.abc\r\n",
        b"[1]",
    ));
    let client = Client::new(config(&addr)).unwrap();
    let resp = client
        .get("/v1/evaluations", &[("per_page", "1".to_owned())])
        .await
        .unwrap();
    assert_eq!(resp.status, 200);
    assert_eq!(resp.index, Some(17));
    assert_eq!(resp.next_token.as_deref(), Some("15.abc"));
    assert_eq!(resp.body, b"[1]");
}

// req: CLI-003 (no index or token headers: none)
#[tokio::test]
async fn missing_or_bad_index_is_none() {
    let (addr, _rx) = serve_once(ok_response("X-Nomad-Index: nope\r\n", b"{}"));
    let client = Client::new(config(&addr)).unwrap();
    let resp = client.get("/v1/agent/self", &[]).await.unwrap();
    assert_eq!(resp.index, None);
    assert_eq!(resp.next_token, None);
    assert_eq!(resp.body, b"{}");
}

// req: CLI-002 (gzip is asked for, so a gzip body must come back decoded)
#[tokio::test]
async fn gzip_bodies_are_decoded() {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    let mut enc = GzEncoder::new(Vec::new(), Compression::default());
    enc.write_all(b"[\"zipped\"]").unwrap();
    let gz = enc.finish().unwrap();
    let (addr, _rx) = serve_once(ok_response("Content-Encoding: gzip\r\n", &gz));
    let client = Client::new(config(&addr)).unwrap();
    let resp = client.get("/v1/jobs", &[]).await.unwrap();
    assert_eq!(resp.body, b"[\"zipped\"]");
}

// req: CLI-002 (a non-2xx answer is an error carrying code and body)
#[tokio::test]
async fn error_status_carries_code_and_body() {
    let body = b"job not found";
    let mut raw = format!(
        "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    raw.extend_from_slice(body);
    let (addr, _rx) = serve_once(raw);
    let client = Client::new(config(&addr)).unwrap();
    let err = client.get("/v1/job/nope", &[]).await.unwrap_err();
    assert_eq!(
        err,
        ApiError::Status {
            code: 404,
            body: "job not found".to_owned()
        }
    );
    assert_eq!(
        err.to_string(),
        format!("{STATUS_TEXT} 404 (job not found)")
    );
}

// req: CLI-002 (recorded `cli-basics/refused-address`)
#[tokio::test]
async fn refused_connection_reads_like_go() {
    let client = Client::new(config("http://127.0.0.1:1")).unwrap();
    let err = client.get("/v1/jobs", &[]).await.unwrap_err();
    assert_eq!(
        err,
        ApiError::Transport {
            method: "GET",
            url: "http://127.0.0.1:1/v1/jobs".to_owned(),
            text: "dial tcp 127.0.0.1:1: connect: connection refused".to_owned(),
        }
    );
    assert_eq!(
        err.to_string(),
        r#"Get "http://127.0.0.1:1/v1/jobs": dial tcp 127.0.0.1:1: connect: connection refused"#
    );
}

// req: CLI-002 (an omitted port is the scheme's default, as in the dial text)
#[tokio::test]
async fn refused_connection_names_the_default_port() {
    // Nothing listens on port 80 inside the test environment's loopback.
    let client = Client::new(config("http://127.0.0.1")).unwrap();
    let err = client.get("/v1/jobs", &[]).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        r#"Get "http://127.0.0.1/v1/jobs": dial tcp 127.0.0.1:80: connect: connection refused"#
    );
}

// req: CLI-002 (recorded `cli-basics/unsupported-scheme`)
#[tokio::test]
async fn unsupported_scheme_reads_like_go() {
    let client = Client::new(config("nope://x")).unwrap();
    let err = client.get("/v1/jobs", &[]).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        r#"Get "nope://x/v1/jobs": unsupported protocol scheme "nope""#
    );
}

// req: CLI-002 (an address that is no URL at all is a transport error, provisional text)
#[tokio::test]
async fn unparsable_address_is_a_transport_error() {
    let client = Client::new(config("127.0.0.1:4646")).unwrap();
    let err = client.get("/v1/jobs", &[]).await.unwrap_err();
    let ApiError::Transport { method, url, text } = err else {
        panic!("not a transport error: {err:?}");
    };
    assert_eq!(method, "GET");
    assert_eq!(url, "127.0.0.1:4646/v1/jobs");
    assert_eq!(text, "relative URL without a base");
}

// req: CLI-002 (env var names from cli.md; default address)
#[test]
fn env_defaults_and_overrides() {
    let d = Config::from_env(&|_| None);
    assert_eq!(d.address, "http://127.0.0.1:4646");
    assert_eq!(d.region, None);
    assert_eq!(d.namespace, None);
    assert_eq!(d.token, None);
    assert_eq!(d.tls, TlsConfig::default());
    assert_eq!(d.timeout, REQUEST_TIMEOUT);
    assert_eq!(REQUEST_TIMEOUT, Duration::from_secs(30));
    assert_eq!(
        Client::new(d.clone()).unwrap().address(),
        "http://127.0.0.1:4646"
    );

    let vars: HashMap<&str, &str> = [
        ("NOMAD_ADDR", "https://nomad.example:4646"),
        ("NOMAD_REGION", "eu"),
        ("NOMAD_NAMESPACE", "prod"),
        ("NOMAD_TOKEN", "tok"),
        ("NOMAD_CACERT", "/ca.pem"),
        ("NOMAD_CAPATH", "/cas"),
        ("NOMAD_CLIENT_CERT", "/c.pem"),
        ("NOMAD_CLIENT_KEY", "/k.pem"),
        ("NOMAD_TLS_SERVER_NAME", "server.global.nomad"),
        ("NOMAD_SKIP_VERIFY", "true"),
    ]
    .into_iter()
    .collect();
    let c = Config::from_env(&|k| vars.get(k).map(|v| (*v).to_owned()));
    assert_eq!(c.address, "https://nomad.example:4646");
    assert_eq!(c.region.as_deref(), Some("eu"));
    assert_eq!(c.namespace.as_deref(), Some("prod"));
    assert_eq!(c.token.as_deref(), Some("tok"));
    assert_eq!(
        c.tls,
        TlsConfig {
            ca_cert: Some("/ca.pem".to_owned()),
            ca_path: Some("/cas".to_owned()),
            client_cert: Some("/c.pem".to_owned()),
            client_key: Some("/k.pem".to_owned()),
            server_name: Some("server.global.nomad".to_owned()),
            skip_verify: true,
        }
    );
}

// req: CLI-002 (empty variables count as unset; NOMAD_SKIP_VERIFY parses like a Go bool)
#[test]
fn empty_env_is_unset_and_skip_verify_parses_go_bools() {
    let c = Config::from_env(&|k| (k != "NOMAD_SKIP_VERIFY").then(String::new));
    assert_eq!(c.address, "http://127.0.0.1:4646");
    assert_eq!(c.region, None);
    assert_eq!(c.namespace, None);
    assert_eq!(c.token, None);
    assert_eq!(c.tls.ca_cert, None);
    for (v, want) in [
        ("1", true),
        ("t", true),
        ("T", true),
        ("TRUE", true),
        ("true", true),
        ("True", true),
        ("0", false),
        ("f", false),
        ("false", false),
        ("yes", false),
        ("tRUE", false),
        ("", false),
    ] {
        let c = Config::from_env(&|k| (k == "NOMAD_SKIP_VERIFY").then(|| v.to_owned()));
        assert_eq!(c.tls.skip_verify, want, "NOMAD_SKIP_VERIFY={v:?}");
    }
}

// req: CLI-002 (bounded wait: a silent server times out, provisional text)
#[tokio::test]
async fn requests_time_out() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = read_head(&mut stream);
        thread::sleep(Duration::from_secs(5));
        drop(stream);
    });
    let cfg = Config {
        timeout: Duration::from_millis(200),
        ..config(&addr)
    };
    let client = Client::new(cfg).unwrap();
    let started = std::time::Instant::now();
    let err = client.get("/v1/jobs", &[]).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(
        err,
        ApiError::Transport {
            method: "GET",
            url: format!("{addr}/v1/jobs"),
            text: TIMEOUT_TEXT.to_owned(),
        }
    );
}

// req: CLI-002 (a connection closed without an answer: provisional text from the cause)
#[tokio::test]
async fn closed_connection_is_a_transport_error() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = read_head(&mut stream);
        drop(stream);
    });
    let client = Client::new(config(&addr)).unwrap();
    let err = client.get("/v1/jobs", &[]).await.unwrap_err();
    let ApiError::Transport { text, .. } = &err else {
        panic!("not a transport error: {err:?}");
    };
    assert_eq!(text, "connection closed before message completed");
    assert_ne!(text, TIMEOUT_TEXT);
    assert!(!text.contains("connection refused"), "{text}");
}

// req: CLI-002 (TLS options: CA file, CA directory, client certificate)
#[test]
fn tls_files_are_loaded() {
    let tls = TlsConfig {
        ca_cert: Some(tls_file("ca.pem")),
        ca_path: Some(tls_file("")),
        client_cert: Some(tls_file("client-cert.pem")),
        client_key: Some(tls_file("client-key.pem")),
        server_name: None,
        skip_verify: true,
    };
    let cfg = Config {
        tls,
        ..config("https://127.0.0.1:4646")
    };
    assert!(Client::new(cfg).is_ok());
}

// req: CLI-002 (unreadable or broken TLS files are configuration errors)
#[test]
fn bad_tls_files_are_config_errors() {
    let cases = [
        TlsConfig {
            ca_cert: Some(tls_file("missing.pem")),
            ..TlsConfig::default()
        },
        TlsConfig {
            ca_cert: Some(tls_file("../client.rs")),
            ..TlsConfig::default()
        },
        TlsConfig {
            ca_path: Some(tls_file("missing-dir")),
            ..TlsConfig::default()
        },
        TlsConfig {
            ca_path: Some(tls_file("../")),
            ..TlsConfig::default()
        },
        TlsConfig {
            client_cert: Some(tls_file("client-cert.pem")),
            ..TlsConfig::default()
        },
        TlsConfig {
            client_key: Some(tls_file("client-key.pem")),
            ..TlsConfig::default()
        },
        TlsConfig {
            client_cert: Some(tls_file("missing.pem")),
            client_key: Some(tls_file("client-key.pem")),
            ..TlsConfig::default()
        },
        TlsConfig {
            client_cert: Some(tls_file("client-cert.pem")),
            client_key: Some(tls_file("missing.pem")),
            ..TlsConfig::default()
        },
        TlsConfig {
            client_cert: Some(tls_file("ca.pem")),
            client_key: Some(tls_file("ca.pem")),
            ..TlsConfig::default()
        },
    ];
    for tls in cases {
        let cfg = Config {
            tls: tls.clone(),
            ..config("https://127.0.0.1:4646")
        };
        match Client::new(cfg) {
            Err(ApiError::Config(msg)) => {
                assert_ne!(msg, "");
                assert_eq!(ApiError::Config(msg.clone()).to_string(), msg);
            }
            Err(e) => panic!("{tls:?}: not a config error: {e:?}"),
            Ok(_) => panic!("{tls:?}: accepted"),
        }
    }
}

// req: CLI-002 (Go's method spelling in transport errors)
#[test]
fn transport_display_uses_go_method_case() {
    let e = ApiError::Transport {
        method: "PUT",
        url: "http://x/v1/jobs".to_owned(),
        text: "boom".to_owned(),
    };
    assert_eq!(e.to_string(), r#"Put "http://x/v1/jobs": boom"#);
    let e = ApiError::Transport {
        method: "",
        url: "u".to_owned(),
        text: "t".to_owned(),
    };
    assert_eq!(e.to_string(), r#" "u": t"#);
}

// req: CLI-002 (a broken client identity names its files and the cause)
#[test]
fn broken_identity_names_files_and_cause() {
    let cert = tls_file("ca.pem");
    let cfg = Config {
        tls: TlsConfig {
            client_cert: Some(cert.clone()),
            client_key: Some(cert.clone()),
            ..TlsConfig::default()
        },
        ..config("https://127.0.0.1:4646")
    };
    let Err(ApiError::Config(msg)) = Client::new(cfg) else {
        panic!("accepted");
    };
    let cause = msg.strip_prefix(&format!("{cert}, {cert}: ")).unwrap();
    assert!(cause.contains("key"), "{msg}");
}

// req: CLI-002 (the provisional configuration texts come from their constants)
#[test]
fn config_texts_come_from_their_constants() {
    let new = |tls: TlsConfig| {
        let cfg = Config {
            tls,
            ..config("https://127.0.0.1:4646")
        };
        match Client::new(cfg) {
            Err(ApiError::Config(msg)) => msg,
            other => panic!("not a config error: {other:?}"),
        }
    };
    let bare = tls_file("../client.rs");
    assert_eq!(
        new(TlsConfig {
            ca_cert: Some(bare.clone()),
            ..TlsConfig::default()
        }),
        format!("{bare}: {NO_CERTIFICATE_TEXT}")
    );
    let dir = tls_file("../");
    assert_eq!(
        new(TlsConfig {
            ca_path: Some(dir.clone()),
            ..TlsConfig::default()
        }),
        format!("{dir}: {NO_CERTIFICATE_TEXT}")
    );
    assert_eq!(
        new(TlsConfig {
            client_key: Some(tls_file("client-key.pem")),
            ..TlsConfig::default()
        }),
        CERT_KEY_PAIR_TEXT
    );
    let missing = tls_file("missing.pem");
    assert!(
        new(TlsConfig {
            ca_cert: Some(missing.clone()),
            ..TlsConfig::default()
        })
        .starts_with(&format!("{missing}: ")),
    );
}

// req: CLI-002 (write bodies as recorded: JSON with Go's trailing newline
// and no Content-Type header; cli-job-writes/eval-detach)
#[tokio::test]
async fn put_sends_recorded_body() {
    let recorded = "{\"JobID\":\"web\",\"EvalOptions\":{\"ForceReschedule\":false},\"Region\":\"\",\"Namespace\":\"\",\"SecretID\":\"\"}\n";
    let body: Value = serde_json::from_str(recorded).unwrap();
    let (addr, rx) = serve_once(ok_response("X-Nomad-Index: 8\r\n", b"{}"));
    let client = Client::new(config(&addr)).unwrap();
    let resp = client
        .put(
            "/v1/job/web/evaluate",
            &[("namespace", "default".to_owned())],
            Some(&body),
        )
        .await
        .unwrap();
    assert_eq!(resp.index, Some(8));
    let seen = rx.recv().unwrap();
    assert_eq!(
        seen.request_line,
        "PUT /v1/job/web/evaluate?namespace=default HTTP/1.1"
    );
    assert!(
        !seen.headers.contains_key("content-type"),
        "{:?}",
        seen.headers
    );
    assert_eq!(seen.headers["accept-encoding"], "gzip");
    let sent = String::from_utf8(seen.body).unwrap();
    assert!(sent.ends_with("}\n"), "{sent:?}");
    assert_eq!(serde_json::from_str::<Value>(&sent).unwrap(), body);
}

// req: CLI-002 (a write without a body sends none; cli-job-writes/periodic-force)
#[tokio::test]
async fn put_without_body_sends_none() {
    let (addr, rx) = serve_once(ok_response("", b"{}"));
    let client = Client::new(config(&addr)).unwrap();
    client
        .put("/v1/job/cron/periodic/force", &[], None)
        .await
        .unwrap();
    let seen = rx.recv().unwrap();
    assert_eq!(
        seen.request_line,
        "PUT /v1/job/cron/periodic/force HTTP/1.1"
    );
    assert_eq!(seen.body, b"");
}

// req: CLI-002 (job stop's DELETE, query and escaped path as recorded,
// cli-job-writes/stop-detach)
#[tokio::test]
async fn delete_query_as_recorded() {
    let (addr, rx) = serve_once(ok_response("", b"{}"));
    let client = Client::new(config(&addr)).unwrap();
    client
        .delete(
            "/v1/job/a&b<c",
            &[
                ("purge", "false".to_owned()),
                ("global", "false".to_owned()),
                ("eval_priority", "0".to_owned()),
                ("no_shutdown_delay", "false".to_owned()),
                ("namespace", "default".to_owned()),
            ],
        )
        .await
        .unwrap();
    let seen = rx.recv().unwrap();
    assert_eq!(
        seen.request_line,
        "DELETE /v1/job/a&b%3Cc?eval_priority=0&global=false&namespace=default&no_shutdown_delay=false&purge=false HTTP/1.1"
    );
    assert_eq!(seen.body, b"");
}

// req: CLI-002 (transport errors name the write's method in Go's case)
#[tokio::test]
async fn write_transport_errors_name_the_method() {
    let client = Client::new(config("http://127.0.0.1:1")).unwrap();
    let err = client.delete("/v1/job/web", &[]).await.unwrap_err();
    assert!(
        err.to_string()
            .starts_with(r#"Delete "http://127.0.0.1:1/v1/job/web": dial tcp"#),
        "{err}"
    );
    let err = client.put("/v1/jobs", &[], None).await.unwrap_err();
    assert!(err.to_string().starts_with(r#"Put ""#), "{err}");
}

// req: CLI-004 (the monitor's blocking read, `index=<n>&stale=` without
// `wait=`, outlives the per-client timeout; Q16)
#[tokio::test]
async fn blocking_read_waits_past_client_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let seen = read_head(&mut stream);
        thread::sleep(Duration::from_millis(600));
        stream
            .write_all(&ok_response("X-Nomad-Index: 6\r\n", b"{}"))
            .unwrap();
        tx.send(seen).unwrap();
    });
    let cfg = Config {
        timeout: Duration::from_millis(200),
        ..config(&addr)
    };
    let client = Client::new(cfg).unwrap();
    let resp = client
        .get_blocking("/v1/deployment/d", &[("stale", String::new())], 3)
        .await
        .unwrap();
    assert_eq!(resp.index, Some(6));
    let seen = rx.recv().unwrap();
    assert_eq!(
        seen.request_line,
        "GET /v1/deployment/d?index=3&stale= HTTP/1.1"
    );
}

// req: CLI-004 (Q16: the server's wait, its jitter of wait/16, and a margin)
#[test]
fn blocking_timeout_covers_wait_and_jitter() {
    assert_eq!(BLOCKING_WAIT, Duration::from_secs(300));
    assert_eq!(BLOCKING_MARGIN, Duration::from_secs(10));
    assert_eq!(
        blocking_timeout(BLOCKING_WAIT),
        Duration::from_millis(300_000 + 18_750 + 10_000)
    );
    assert_eq!(blocking_timeout(Duration::ZERO), BLOCKING_MARGIN);
}

// req: CLI-002 (-tls-server-name: the certificate is verified against the name, the connection goes to the address, Host stays the address)
#[tokio::test]
async fn tls_server_name_verifies_the_name_at_the_address() {
    // Host names are case-insensitive; the pin must match the URL's lower case.
    for name in ["server.test", "Server.TEST"] {
        let (addr, rx) = serve_tls_once(ok_response("", b"[]"));
        let client = tls_client(&addr, Some(name));
        let resp = client.get("/v1/jobs", &[]).await.unwrap();
        assert_eq!(resp.body, b"[]");
        let seen = rx.recv().unwrap();
        assert_eq!(seen.request_line, "GET /v1/jobs HTTP/1.1");
        assert_eq!(seen.headers["host"], addr.trim_start_matches("https://"));
    }
}

// req: CLI-002 (-tls-server-name: a name the certificate does not hold fails; without the name the address's IP is verified; never unverified)
#[tokio::test]
async fn wrong_or_missing_tls_server_name_fails() {
    for name in [Some("wrong.test"), None] {
        let (addr, rx) = serve_tls_once(ok_response("", b"[]"));
        let client = tls_client(&addr, name);
        let err = client.get("/v1/jobs", &[]).await.unwrap_err();
        let ApiError::Transport { method, url, text } = err else {
            panic!("{name:?}: not a transport error: {err:?}");
        };
        assert_eq!(method, "GET");
        assert_eq!(url, format!("{addr}/v1/jobs"), "{name:?}");
        assert!(text.contains("certificate"), "{name:?}: {text}");
        assert!(
            rx.recv_timeout(Duration::from_secs(1)).is_err(),
            "{name:?}: served"
        );
    }
}

// req: CLI-002 (-tls-server-name only applies to https: a plain address is used as given)
#[tokio::test]
async fn tls_server_name_leaves_http_alone() {
    let (addr, rx) = serve_once(ok_response("", b"[]"));
    let client = tls_client(&addr, Some("server.test"));
    client.get("/v1/jobs", &[]).await.unwrap();
    let seen = rx.recv().unwrap();
    assert_eq!(seen.headers["host"], addr.trim_start_matches("http://"));
}

// req: CLI-002 (-tls-server-name: an address host that does not resolve is a configuration error, provisional)
#[test]
fn tls_server_name_needs_a_resolvable_address() {
    // The trailing dot keeps resolver search domains out.
    let address = "https://nowhere.invalid.:4646";
    let cfg = Config {
        tls: TlsConfig {
            server_name: Some("server.test".to_owned()),
            ..TlsConfig::default()
        },
        ..config(address)
    };
    match Client::new(cfg) {
        Err(ApiError::Config(text)) => assert!(text.starts_with(&format!("{address}: ")), "{text}"),
        other => panic!("{other:?}"),
    }
}

// req: CLI-002 (-tls-server-name: the connection and its errors name the address, its port defaulted by scheme)
#[tokio::test]
async fn tls_server_name_errors_name_the_address() {
    let client = tls_client("https://127.0.0.1", Some("server.test"));
    let err = client.get("/v1/jobs", &[]).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "Get \"https://127.0.0.1/v1/jobs\": dial tcp 127.0.0.1:443: connect: connection refused"
    );
}

// req: CLI-002 (-tls-server-name: a name that cannot be verified as a host name is refused before any connection, never ignored; provisional text)
#[test]
fn tls_server_name_must_be_a_host_name() {
    for name in ["127.0.0.1", "[::1]", "no name", ""] {
        let cfg = Config {
            tls: TlsConfig {
                server_name: Some(name.to_owned()),
                ..TlsConfig::default()
            },
            ..config("https://127.0.0.1:4646")
        };
        match Client::new(cfg) {
            Err(ApiError::Config(text)) => {
                assert_eq!(text, format!("{name}: {SERVER_NAME_TEXT}"));
            }
            other => panic!("{name:?}: {other:?}"),
        }
    }
}
