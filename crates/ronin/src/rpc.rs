//! The RPC session's methods and the pool a server forwards and asks for
//! elections through (WIRE-004; raft operations plan Q2–Q4, Q7).

use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use kiyome_rpc::{ErrorReply, Pool, PoolConfig, Preamble, Reply, Router, TokioNet};
use ronin_http::Forwarder;
use ronin_http::forward::Local;
use ronin_http::job_routes::ERR_NO_LEADER;
use ronin_rpc::{
    ERR_TOO_LARGE, HttpRequest, HttpResponse, MAX_VALUE, METHOD_ELECT, METHOD_HTTP, SESSION_BYTE,
    decode, encode, forward_error, unknown_method,
};
use ronin_server::raft::RaftLog;
use ronin_server::worker::BoxFuture;

/// No forwarded request is answered before the routes are built.
const ERR_NOT_SERVING: &str = "the HTTP API is not serving yet";

/// The RPC session's methods (WIRE-004): [`METHOD_HTTP`], answered by this
/// server's routes once they are built, and [`METHOD_ELECT`], which starts
/// an election on this server's Raft `log`.
#[derive(Debug, Clone, Default)]
pub(crate) struct Methods {
    pub(crate) http: Arc<OnceLock<Local>>,
    pub(crate) log: Option<Arc<RaftLog>>,
}

impl Router for Methods {
    async fn call(&self, method: String, body: Vec<u8>, _: SocketAddr) -> Reply {
        match method.as_str() {
            METHOD_HTTP => {
                let req: HttpRequest = decode(&body).map_err(ErrorReply::from)?;
                let local = self.http.get().cloned().ok_or(ERR_NOT_SERVING)?;
                // The future is dropped when the caller goes away: a read may
                // stop with it, anything else runs to its end. A spawned
                // answer that panicked has status 0, which the forwarding
                // server answers as a 500.
                let answer = if req.method == "GET" {
                    local.answer(req).await
                } else {
                    tokio::spawn(local.answer(req)).await.unwrap_or_default()
                };
                encode(&answer).map_err(ErrorReply::from)
            }
            METHOD_ELECT => {
                let () = decode(&body).map_err(ErrorReply::from)?;
                let log = self.log.as_ref().ok_or(ERR_NOT_SERVING)?;
                // A leader or a learner ignores it (openraft's trigger).
                let elected = log.raft().trigger().elect().await;
                elected.map_err(|e| ErrorReply::from(e.to_string()))?;
                encode(&()).map_err(ErrorReply::from)
            }
            _ => Err(unknown_method(&method)),
        }
    }
}

/// The pool a server forwards through: one session to the leader, values
/// up to [`MAX_VALUE`], and calls that outlast the longest blocking query
/// (its wait and jitter) by 30 s.
pub(crate) fn forward_pool() -> Pool<TokioNet> {
    let longest = ronin_http::blocking::MAX_WAIT + ronin_http::blocking::MAX_WAIT / 16;
    Pool::new(
        TokioNet,
        PoolConfig {
            max_value: MAX_VALUE,
            call_timeout: longest + Duration::from_secs(30),
            ..PoolConfig::new(Preamble {
                tls: None,
                byte: SESSION_BYTE,
            })
        },
    )
}

/// Forwards requests to the leader of this server's Raft over the RPC
/// session (WIRE-004).
#[derive(Debug)]
pub(crate) struct PoolForwarder {
    pub(crate) log: Arc<RaftLog>,
    pub(crate) pool: Arc<Pool<TokioNet>>,
}

impl Forwarder for PoolForwarder {
    fn leader(&self) -> Option<String> {
        let metrics = self.log.raft().metrics();
        let m = metrics.borrow();
        m.current_leader
            .filter(|l| *l != m.id)
            .and_then(|l| m.membership_config.membership().get_node(&l))
            .map(|n| n.addr.clone())
    }

    fn forward(&self, req: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, String>> {
        Box::pin(async move {
            // Only a value too large has no msgpack form.
            let body = encode(&req).ok().filter(|b| b.len() <= MAX_VALUE);
            let body = body.ok_or(ERR_TOO_LARGE)?;
            let leader = self.leader().ok_or(ERR_NO_LEADER)?;
            let reply = self.pool.call(&leader, METHOD_HTTP, &body).await;
            decode(&reply.map_err(forward_error)?)
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use super::*;
    use crate::agent::lone_log;
    use kiyome_core::{RandomIdGen, SystemClock};
    use ronin_http::{AgentInfo, Api};
    use ronin_server::log::Log;

    // req: WIRE-004 (a forwarded request before the routes are built is
    // refused, not lost)
    #[tokio::test]
    async fn a_session_before_the_routes_refuses_requests() {
        let body = encode(&HttpRequest::default()).unwrap();
        let peer = SocketAddr::from(([127, 0, 0, 1], 1));
        let refused = Methods::default()
            .call(METHOD_HTTP.into(), body, peer)
            .await
            .unwrap_err();
        assert_eq!(refused.text, ERR_NOT_SERVING);
    }

    // req: RFT-004 (`Ronin.Elect` takes `()` and needs this server's Raft:
    // before it, with another body or once it stopped, it is refused)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_election_needs_a_running_raft() {
        let peer = SocketAddr::from(([127, 0, 0, 1], 1));
        let unit = encode(&()).unwrap();
        let elect = |methods: Methods, body: Vec<u8>| async move {
            methods.call(METHOD_ELECT.into(), body, peer).await
        };
        let refused = elect(Methods::default(), unit.clone()).await.unwrap_err();
        assert_eq!(refused.text, ERR_NOT_SERVING);
        let dir = tempfile::tempdir().unwrap();
        let methods = Methods {
            log: Some(lone_log(dir.path()).await),
            ..Methods::default()
        };
        // A leader ignores it.
        assert_eq!(elect(methods.clone(), unit.clone()).await.unwrap(), unit);
        assert!(elect(methods.clone(), encode(&1).unwrap()).await.is_err());
        methods.log.as_ref().unwrap().shutdown().await;
        assert!(elect(methods, unit).await.is_err());
    }

    // req: WIRE-004 (a forward outlasts the longest blocking query, its
    // jitter and 30 s; it reads answers up to 16 MiB on the session byte)
    #[test]
    fn the_forward_pool_outlasts_the_longest_blocking_query() {
        let cfg = format!("{:?}", forward_pool());
        // 10 min, 10 min / 16 of jitter, 30 s.
        assert!(cfg.contains("call_timeout: 667.5s"), "{cfg}");
        assert!(cfg.contains("max_value: 16777216"), "{cfg}");
        assert!(cfg.contains("byte: 6"), "{cfg}");
    }

    /// A log whose writes wait until `open`, then count themselves done.
    #[derive(Debug, Default)]
    struct Gated {
        started: tokio::sync::Notify,
        open: tokio::sync::Notify,
        done: std::sync::atomic::AtomicBool,
    }

    impl Log for Gated {
        fn write(
            &self,
            _: ronin_server::commit::Write,
        ) -> BoxFuture<'_, Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>>
        {
            Box::pin(async move {
                self.started.notify_one();
                self.open.notified().await;
                self.done.store(true, std::sync::atomic::Ordering::SeqCst);
                Err(ronin_server::log::LogError::Halted("gated".into()))
            })
        }

        fn reader(&self) -> ronin_state::StateReader {
            ronin_state::StateStore::new().reader()
        }
    }

    // req: WIRE-004 (cancel-safety: a forwarded write runs to its end when
    // the caller goes away mid-call)
    #[tokio::test]
    async fn a_forwarded_write_outlives_its_caller() {
        let log = Arc::new(Gated::default());
        let agent = AgentInfo::default();
        let api = Api {
            log: Arc::clone(&log) as Arc<dyn Log>,
            region: "global".into(),
            clock: Arc::new(SystemClock::new()),
            rng: Arc::new(kiyome_core::SystemRng::with_seed(1)),
            ids: Arc::new(RandomIdGen),
            cluster: Arc::new(ronin_http::StaticCluster::default()),
            leader: None,
            membership: Arc::new(ronin_http::SelfOnly::new(&agent, "global")),
            agent: Arc::new(agent),
            schedulers: Arc::new(ronin_http::NoSchedulers),
            forwarder: None,
            control: None,
        };
        let methods = Methods::default();
        methods.http.set(Local::new(api)).unwrap();
        let req = HttpRequest {
            method: "PUT".into(),
            path_and_query: "/v1/namespace".into(),
            body: br#"{"Name":"n"}"#.to_vec(),
            ..HttpRequest::default()
        };
        let body = encode(&req).unwrap();
        let peer = SocketAddr::from(([127, 0, 0, 1], 1));
        let call = tokio::spawn(async move { methods.call(METHOD_HTTP.into(), body, peer).await });
        tokio::time::timeout(Duration::from_secs(5), log.started.notified())
            .await
            .expect("the write started");
        call.abort();
        let _ = call.await;
        log.open.notify_one();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !log.done.load(std::sync::atomic::Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the write ran to its end");
        // The gated log refuses every write: nothing was committed.
        assert_eq!(log.reader().snapshot().index(), 0);
    }

    // req: WIRE-004 (a request too large is not sent; without a leader to
    // send it to, it is the 500 `No cluster leader`)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_forward_needs_a_small_request_and_a_leader() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let forwarder = PoolForwarder {
            log: Arc::clone(&log),
            pool: Arc::new(forward_pool()),
        };
        assert_eq!(forwarder.leader(), None, "it leads");
        let huge = HttpRequest {
            body: vec![0; MAX_VALUE],
            ..HttpRequest::default()
        };
        let refused = forwarder.forward(huge).await.unwrap_err();
        assert_eq!(refused, ERR_TOO_LARGE);
        let refused = forwarder.forward(HttpRequest::default()).await.unwrap_err();
        assert_eq!(refused, ERR_NO_LEADER);
        log.shutdown().await;
    }
}
