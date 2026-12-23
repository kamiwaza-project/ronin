//! A fake agent that answers with a recording's exchanges.
//!
//! Each request is answered by the first unused recorded exchange with the
//! same method, path and query; a request without one gets a 404 with
//! [`NO_EXCHANGE`]. Every request is kept, in order, with its body, for the
//! replay to compare with the recording.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

/// Body of the answer to a request no exchange matches.
pub const NO_EXCHANGE: &str = "fake server: no recorded exchange";

/// One answer to serve, with concrete values in its texts.
#[derive(Debug, Clone)]
pub struct Exchange {
    pub method: String,
    pub path: String,
    pub query: String,
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: String,
}

/// A request as received: method, path, query and body, raw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seen {
    pub method: String,
    pub path: String,
    pub query: String,
    pub body: String,
}

struct State {
    exchanges: Vec<(Exchange, bool)>,
    seen: Vec<Seen>,
}

/// The running server; it stops when dropped.
pub struct FakeServer {
    addr: SocketAddr,
    state: Arc<Mutex<State>>,
    stop: Arc<AtomicBool>,
    accept: Option<JoinHandle<()>>,
}

impl FakeServer {
    /// Listens on a free loopback port and serves `exchanges`.
    pub fn start(exchanges: Vec<Exchange>) -> FakeServer {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State {
            exchanges: exchanges.into_iter().map(|e| (e, false)).collect(),
            seen: Vec::new(),
        }));
        let stop = Arc::new(AtomicBool::new(false));
        let accept = {
            let (state, stop) = (Arc::clone(&state), Arc::clone(&stop));
            thread::spawn(move || {
                for stream in listener.incoming() {
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                    let Ok(stream) = stream else { continue };
                    let state = Arc::clone(&state);
                    thread::spawn(move || connection(stream, &state));
                }
            })
        };
        FakeServer {
            addr,
            state,
            stop,
            accept: Some(accept),
        }
    }

    /// The server's address as a URL, `http://127.0.0.1:<port>`.
    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// The requests received so far, in order.
    pub fn seen(&self) -> Vec<Seen> {
        self.state.lock().unwrap().seen.clone()
    }
}

impl Drop for FakeServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(accept) = self.accept.take() {
            let _ = accept.join();
        }
    }
}

/// Serves requests on one connection until the client closes it or asks
/// to (`connection: close`).
fn connection(stream: TcpStream, state: &Mutex<State>) {
    let mut writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let mut words = line.split_whitespace();
        let method = words.next().unwrap_or_default().to_owned();
        // A stray connection, such as a Raft peer of a cluster test dialing
        // a port the OS gave this server again, is no request.
        if !["GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS", "PATCH"].contains(&method.as_str())
        {
            return;
        }
        let target = words.next().unwrap_or_default();
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let (mut length, mut close) = (0, false);
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header).unwrap_or(0) == 0 {
                return;
            }
            let header = header.trim_end();
            if header.is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().unwrap_or(0);
                }
                close |= name.eq_ignore_ascii_case("connection")
                    && value.trim().eq_ignore_ascii_case("close");
            }
        }
        let mut body = vec![0; length];
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        let seen = Seen {
            method,
            path: path.to_owned(),
            query: query.to_owned(),
            body: String::from_utf8_lossy(&body).into_owned(),
        };
        let answer = answer(state, seen);
        if writer.write_all(&answer).is_err() || close {
            return;
        }
    }
}

/// Records the request and builds its answer.
fn answer(state: &Mutex<State>, seen: Seen) -> Vec<u8> {
    let mut state = state.lock().unwrap();
    let found = state.exchanges.iter_mut().find(|(e, used)| {
        !used && e.method == seen.method && e.path == seen.path && e.query == seen.query
    });
    let (status, headers, body) = match found {
        Some((e, used)) => {
            *used = true;
            (e.status, e.headers.clone(), e.body.clone())
        }
        None => (404, BTreeMap::new(), NO_EXCHANGE.to_owned()),
    };
    state.seen.push(seen);
    let mut out = format!("HTTP/1.1 {status} {}\r\n", reason(status));
    for (name, value) in &headers {
        let _ = write!(out, "{name}: {value}\r\n");
    }
    let _ = write!(out, "content-length: {}\r\n\r\n", body.len());
    let mut out = out.into_bytes();
    out.extend_from_slice(body.as_bytes());
    out
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        404 => "Not Found",
        _ => "Status",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn get(url: &str, target: &str) -> String {
        let mut stream = TcpStream::connect(url.trim_start_matches("http://")).unwrap();
        write!(
            stream,
            "GET {target} HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n"
        )
        .unwrap();
        let mut text = String::new();
        stream.read_to_string(&mut text).unwrap();
        text
    }

    #[test]
    fn serves_matching_exchanges_once_and_records_requests() {
        let server = FakeServer::start(vec![Exchange {
            method: "GET".into(),
            path: "/v1/jobs".into(),
            query: "prefix=web".into(),
            status: 200,
            headers: BTreeMap::from([("x-nomad-index".into(), "7".into())]),
            body: "[]".into(),
        }]);
        let first = get(&server.url(), "/v1/jobs?prefix=web");
        assert!(first.starts_with("HTTP/1.1 200 OK\r\n"), "{first}");
        assert!(first.contains("x-nomad-index: 7\r\n"), "{first}");
        assert!(first.ends_with("\r\n\r\n[]"), "{first}");
        let again = get(&server.url(), "/v1/jobs?prefix=web");
        assert!(again.starts_with("HTTP/1.1 404 Not Found"), "{again}");
        assert!(again.ends_with(NO_EXCHANGE), "{again}");
        assert_eq!(
            server.seen(),
            vec![
                Seen {
                    method: "GET".into(),
                    path: "/v1/jobs".into(),
                    query: "prefix=web".into(),
                    body: String::new(),
                };
                2
            ]
        );
        assert_eq!(reason(500), "Status");
    }
}
