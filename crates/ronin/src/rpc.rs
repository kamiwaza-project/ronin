//! The RPC session's methods and the pools a server forwards and asks for
//! elections through (WIRE-004; raft operations plan Q2–Q4, Q7).

use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use kiyome_rpc::{
    Body, ChargedReply, ErrorReply, Pool, PoolConfig, Preamble, Reply, Router, TokioNet,
};
use ronin_http::Forwarder;
use ronin_http::blocking::has_index;
use ronin_http::forward::Local;
use ronin_http::job_routes::ERR_NO_LEADER;
use ronin_rpc::{
    ArchivePart, ArchiveRequest, ERR_TOO_LARGE, GROUP_LEN, HttpRequest, HttpResponse, MAX_VALUE,
    METHOD_ARCHIVE, METHOD_ELECT, METHOD_HTTP, METHOD_STAGE, SESSION_BYTE, StageRequest, decode,
    encode, forward_error, unknown_method,
};
use ronin_server::raft::RaftLog;
use ronin_server::worker::BoxFuture;
use tokio::sync::Semaphore;

/// No forwarded request is answered before the routes are built.
const ERR_NOT_SERVING: &str = "the HTTP API is not serving yet";
/// Unread answers left no room for this read's (provisional).
const ERR_NO_ROOM: &str = "the leader is short of room for answers; repeat the read";

/// The request names another server, or its sender is in another Raft group.
const ERR_NOT_OURS: &str = "the request is for another server or Raft group";

/// The bytes the answers of [`METHOD_HTTP`] and [`METHOD_ARCHIVE`] may hold
/// while they wait for their peers to read them (provisional). One answer is
/// at most
/// [`MAX_VALUE`] and its headers, so it fits when nothing else is held.
pub(crate) const RPC_REPLY_BUDGET: usize = 256 << 20;

/// How long a forwarded request that is no long-poll may take
/// (provisional): 30 s for its body, the commit, 30 s for its answer.
const FORWARD_TIMEOUT: Duration = Duration::from_secs(90);

/// The RPC session's methods (WIRE-004): [`METHOD_HTTP`], answered by this
/// server's routes once they are built, [`METHOD_ELECT`], which starts an
/// election on this server's Raft `log`, and [`METHOD_ARCHIVE`] and
/// [`METHOD_STAGE`], with which servers hand each other the archives of
/// restores (raft restore plan Q6).
#[derive(Debug, Clone)]
pub(crate) struct Methods {
    pub(crate) http: Arc<OnceLock<Local>>,
    pub(crate) log: Option<Arc<RaftLog>>,
    /// [`RPC_REPLY_BUDGET`], one permit per byte.
    pub(crate) replies: Arc<Semaphore>,
}

impl Default for Methods {
    fn default() -> Self {
        Self {
            http: Arc::default(),
            log: None,
            replies: Arc::new(Semaphore::new(RPC_REPLY_BUDGET)),
        }
    }
}

impl Methods {
    /// `reply`, holding its size of the reply budget until the session has
    /// written it. It never waits: without room, a `read` is refused and
    /// any other answer goes uncharged, since its write is committed and an
    /// error would invite a second one.
    fn charged(&self, reply: Vec<u8>, read: bool) -> ChargedReply {
        let bytes = u32::try_from(reply.len()).unwrap_or(u32::MAX);
        let room = Arc::clone(&self.replies).try_acquire_many_owned(bytes);
        let mut body = Body::new(reply);
        match room {
            Ok(room) => body.hold(room),
            Err(_) if read => return Err(ERR_NO_ROOM.into()),
            Err(_) => {}
        }
        Ok(body)
    }
}

impl Router for Methods {
    async fn call(&self, method: String, body: Vec<u8>, peer: SocketAddr) -> Reply {
        let reply = self.call_charged(method, Body::new(body), peer).await;
        reply.map(Body::into_vec)
    }

    async fn call_charged(&self, method: String, body: Body, _: SocketAddr) -> ChargedReply {
        match method.as_str() {
            METHOD_HTTP => {
                let req: HttpRequest = decode(&body).map_err(ErrorReply::from)?;
                let local = self.http.get().cloned().ok_or(ERR_NOT_SERVING)?;
                let log = self.log.as_ref().ok_or(ERR_NOT_SERVING)?;
                if !is_for(req.leader, req.group, log) {
                    return Err(ERR_NO_LEADER.into());
                }
                // The future is dropped when the caller goes away: a read may
                // stop with it, anything else runs to its end. A spawned
                // answer that panicked has status 0, which the forwarding
                // server answers as a 500.
                let read = req.method == "GET";
                let answer = async move {
                    let answer = encode(&local.answer(req).await);
                    // Its charge covers the decoded request too, also in a
                    // write whose caller has gone.
                    drop(body);
                    answer
                };
                let answer = if read {
                    answer.await
                } else {
                    let panicked = encode(&HttpResponse::default());
                    tokio::spawn(answer).await.unwrap_or(panicked)
                };
                self.charged(answer?, read)
            }
            METHOD_ELECT => {
                let () = decode(&body).map_err(ErrorReply::from)?;
                let log = self.log.as_ref().ok_or(ERR_NOT_SERVING)?;
                // A leader or a learner ignores it (openraft's trigger).
                let elected = log.raft().trigger().elect().await;
                elected.map_err(|e| ErrorReply::from(e.to_string()))?;
                Ok(Body::new(encode(&())?))
            }
            METHOD_ARCHIVE => {
                let req: ArchiveRequest = decode(&body).map_err(ErrorReply::from)?;
                let log = Arc::clone(self.log.as_ref().ok_or(ERR_NOT_SERVING)?);
                // Any member may be asked: the hash says what it answers.
                if !same_group(req.group, &log) {
                    return Err(ERR_NOT_OURS.into());
                }
                let panicked = Err("reading the archive panicked".into());
                let part = tokio::task::spawn_blocking(move || log.archive_part(&req)).await;
                self.charged(encode(&ArchivePart(part.unwrap_or(panicked)?))?, true)
            }
            METHOD_STAGE => {
                let req: StageRequest = decode(&body).map_err(ErrorReply::from)?;
                let log = self.log.as_ref().ok_or(ERR_NOT_SERVING)?;
                if !is_for(req.node, req.group, log) {
                    return Err(ERR_NOT_OURS.into());
                }
                log.pull(req.archive, &req.from).await?;
                Ok(Body::new(encode(&())?))
            }
            _ => Err(unknown_method(&method)),
        }
    }
}

/// The pool a server forwards and asks for elections through: one session
/// to the leader. Long-polls have their own, [`blocking_pool`].
pub(crate) fn forward_pool() -> Pool<TokioNet> {
    Pool::new(TokioNet, pool_config(FORWARD_TIMEOUT))
}

/// The pool a server forwards long-polls through, so that they never take
/// a stream from the requests of [`forward_pool`]. Its calls outlast the
/// longest blocking query (its wait and jitter) by 30 s.
pub(crate) fn blocking_pool() -> Pool<TokioNet> {
    let longest = ronin_http::blocking::MAX_WAIT + ronin_http::blocking::MAX_WAIT / 16;
    Pool::new(TokioNet, pool_config(longest + Duration::from_secs(30)))
}

/// Values up to [`MAX_VALUE`], and calls of at most `call_timeout`.
fn pool_config(call_timeout: Duration) -> PoolConfig {
    PoolConfig {
        max_value: MAX_VALUE,
        call_timeout,
        ..PoolConfig::new(Preamble {
            tls: None,
            byte: SESSION_BYTE,
        })
    }
}

/// Whether a request for server `node` of a sender in `group` is for the
/// server of `log`: another server may serve at the address of one that lost
/// its data (raft liveness plan Q7).
fn is_for(node: u64, group: Option<[u8; GROUP_LEN]>, log: &RaftLog) -> bool {
    node == log.node() && same_group(group, log)
}

/// Whether `group` is the Raft group of `log`. One that either side does not
/// know yet is no reason against it.
fn same_group(group: Option<[u8; GROUP_LEN]>, log: &RaftLog) -> bool {
    let groups = group.zip(log.group().get());
    groups.is_none_or(|(theirs, ours)| theirs == ours)
}

/// Whether `req` may wait for a change: a `GET` carrying `index`.
fn long_poll(req: &HttpRequest) -> bool {
    req.method == "GET" && has_index(&req.path_and_query)
}

/// Forwards requests to the leader of this server's Raft over the RPC
/// session (WIRE-004).
#[derive(Debug)]
pub(crate) struct PoolForwarder {
    pub(crate) log: Arc<RaftLog>,
    pub(crate) pool: Arc<Pool<TokioNet>>,
    /// For long-polls.
    pub(crate) blocking_pool: Pool<TokioNet>,
}

impl PoolForwarder {
    /// The leader's Raft node ID and RPC address, both from one reading of
    /// the metrics; `None` when this server leads or no leader is known.
    fn target(&self) -> Option<(u64, String)> {
        let metrics = self.log.raft().metrics();
        let m = metrics.borrow();
        let leader = m.current_leader.filter(|l| *l != m.id)?;
        let node = m.membership_config.membership().get_node(&leader)?;
        Some((leader, node.addr.clone()))
    }
}

impl Forwarder for PoolForwarder {
    fn leader(&self) -> Option<String> {
        self.target().map(|(_, addr)| addr)
    }

    fn forward(&self, mut req: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, String>> {
        Box::pin(async move {
            let (leader, addr) = self.target().ok_or(ERR_NO_LEADER)?;
            req.leader = leader;
            req.group = self.log.group().get();
            // Only a value too large has no msgpack form.
            let body = encode(&req).ok().filter(|b| b.len() <= MAX_VALUE);
            let body = body.ok_or(ERR_TOO_LARGE)?;
            let pool = if long_poll(&req) {
                &self.blocking_pool
            } else {
                &*self.pool
            };
            let reply = pool.call(&addr, METHOD_HTTP, &body).await;
            decode(&reply.map_err(forward_error)?)
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use super::*;
    use crate::agent::{NODE, lone_log, test_log};
    use kiyome_core::{RandomIdGen, SystemClock};
    use kiyome_raft::openraft::BasicNode;
    use ronin_http::{AgentInfo, Api};
    use ronin_rpc::ArchiveId;
    use ronin_server::log::Log;
    use ronin_server::raft::{RpcLimits, serve_rpc, serve_rpc_with};
    use tokio::io::AsyncWriteExt as _;
    use tokio::net::{TcpListener, TcpStream};
    use tokio_util::sync::CancellationToken;

    const PEER: SocketAddr =
        SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 1);

    /// How long a test waits for something to happen.
    const WAIT: Duration = Duration::from_secs(20);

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

    // req: WIRE-004 (a forwarded long-poll outlasts the longest blocking
    // query, its jitter and 30 s, every other forward ends after 90 s; both
    // read answers up to 16 MiB on the session byte)
    #[test]
    fn only_the_blocking_pool_outlasts_a_blocking_query() {
        // 10 min, 10 min / 16 of jitter, 30 s.
        for (pool, timeout) in [(forward_pool(), "90s"), (blocking_pool(), "667.5s")] {
            let cfg = format!("{pool:?}");
            assert!(cfg.contains(&format!("call_timeout: {timeout}")), "{cfg}");
            assert!(cfg.contains("max_value: 16777216"), "{cfg}");
            assert!(cfg.contains("byte: 6"), "{cfg}");
        }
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

    /// The API over `log`.
    fn api(log: Arc<dyn Log>) -> Api {
        let agent = AgentInfo::default();
        Api {
            log,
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
        }
    }

    /// The session's methods over `log`, with `replies` bytes of replies, on
    /// the server of the Raft log `me`.
    fn methods(log: Arc<dyn Log>, me: &Arc<RaftLog>, replies: usize) -> Methods {
        Methods {
            http: Arc::new(OnceLock::from(Local::new(api(log)))),
            log: Some(Arc::clone(me)),
            replies: Arc::new(Semaphore::new(replies)),
        }
    }

    fn get(path_and_query: &str) -> HttpRequest {
        HttpRequest {
            method: "GET".into(),
            path_and_query: path_and_query.into(),
            leader: NODE,
            ..HttpRequest::default()
        }
    }

    /// Creates a namespace.
    fn put() -> HttpRequest {
        HttpRequest {
            method: "PUT".into(),
            path_and_query: "/v1/namespace".into(),
            body: br#"{"Name":"n"}"#.to_vec(),
            leader: NODE,
            ..HttpRequest::default()
        }
    }

    // req: WIRE-004 (raft liveness Q7: a request that names another node or
    // another group is refused, a read too, and nothing is applied; a group
    // unknown on either side is no reason)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_for_another_leader_is_refused() {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let log = lone_log(dirs[0].path()).await;
        let ours = log.group().get();
        assert!(ours.is_some());
        // The same node before it knows its group.
        let unnamed = (NODE, "127.0.0.1:1".to_owned(), false);
        let unnamed = test_log(dirs[1].path(), unnamed).await;
        assert_eq!(unnamed.group().get(), None);
        let theirs = Some([9; ronin_rpc::GROUP_LEN]);
        for (me, leader, group, served) in [
            (&log, NODE + 1, ours, false),
            (&log, NODE + 1, None, false),
            (&log, NODE, theirs, false),
            (&log, NODE, None, true),
            (&unnamed, NODE + 1, ours, false),
            (&unnamed, NODE, ours, true),
            (&unnamed, NODE, None, true),
            (&log, NODE, ours, true),
        ] {
            let methods = methods(Arc::clone(&log) as Arc<dyn Log>, me, RPC_REPLY_BUDGET);
            let last = || log.raft().metrics().borrow().last_log_index;
            for (req, writes) in [(get("/v1/namespaces"), false), (put(), true)] {
                let case = format!("{} for {leader} of {group:?}", req.method);
                let req = HttpRequest {
                    leader,
                    group,
                    ..req
                };
                let before = last();
                let body = encode(&req).unwrap();
                let answer = methods.call(METHOD_HTTP.into(), body, PEER).await;
                if served {
                    let answer: HttpResponse = decode(&answer.unwrap()).unwrap();
                    assert_eq!(answer.status, 200, "{case}");
                } else {
                    assert_eq!(answer.unwrap_err().text, ERR_NO_LEADER, "{case}");
                }
                assert_eq!(last() > before, served && writes, "{case}");
            }
        }
        unnamed.shutdown().await;
        log.shutdown().await;
    }

    // req: WIRE-004, SNAP-001 (raft restore Q6: any server of the group hands
    // out an archive, which counts as an answer waiting to be read; only the
    // server that is named takes one; neither for another group)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn archives_stay_in_their_group() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let sha256 = [7; 32];
        let restores = dir.path().join("server/restores");
        std::fs::write(restores.join("07".repeat(32) + ".snap"), b"abc").unwrap();
        let methods = Methods {
            log: Some(Arc::clone(&log)),
            ..Methods::default()
        };
        let call = |methods: &Methods, method: &str, body: Vec<u8>| {
            let (methods, method) = (methods.clone(), method.to_owned());
            async move { methods.call_charged(method, Body::new(body), PEER).await }
        };
        let ours = log.group().get();
        let theirs = Some([9; GROUP_LEN]);
        for (node, group, archive, stage) in [
            (NODE, ours, true, true),
            (NODE, None, true, true),
            (NODE + 1, ours, true, false),
            (NODE, theirs, false, false),
        ] {
            let case = format!("{node} {group:?}");
            let req = ArchiveRequest {
                node,
                group,
                sha256,
                offset: 1,
            };
            let part = call(&methods, METHOD_ARCHIVE, encode(&req).unwrap()).await;
            if archive {
                let part = part.unwrap();
                assert_eq!(part.charged(), part.len(), "{case}");
                assert_eq!(decode(&part), Ok(ArchivePart(b"bc".to_vec())), "{case}");
            } else {
                assert_eq!(part.unwrap_err().text, ERR_NOT_OURS, "{case}");
            }
            let req = StageRequest {
                node,
                group,
                archive: ArchiveId { sha256, size: 3 },
                from: "127.0.0.1:1".into(),
            };
            let staged = call(&methods, METHOD_STAGE, encode(&req).unwrap()).await;
            if stage {
                assert_eq!(decode(&staged.unwrap()), Ok(()), "{case}");
            } else {
                assert_eq!(staged.unwrap_err().text, ERR_NOT_OURS, "{case}");
            }
        }
        // One it does not hold, which nobody serves there.
        let lacking = StageRequest {
            node: NODE,
            group: ours,
            archive: ArchiveId { sha256, size: 4 },
            from: "127.0.0.1:1".into(),
        };
        let lacking = encode(&lacking).unwrap();
        let failed = call(&methods, METHOD_STAGE, lacking.clone()).await;
        let failed = failed.unwrap_err().text;
        assert!(failed.contains("refused"), "{failed}");
        let early = call(&Methods::default(), METHOD_STAGE, lacking).await;
        assert_eq!(early.unwrap_err().text, ERR_NOT_SERVING);
        for method in [METHOD_ARCHIVE, METHOD_STAGE] {
            assert!(call(&methods, method, vec![0xc0]).await.is_err());
        }
        log.shutdown().await;
    }

    // req: WIRE-004 (cancel-safety: a forwarded write runs to its end when
    // the caller goes away mid-call, and holds the read budget until then)
    #[tokio::test]
    async fn a_forwarded_write_outlives_its_caller() {
        let dir = tempfile::tempdir().unwrap();
        let me = lone_log(dir.path()).await;
        let log = Arc::new(Gated::default());
        let methods = methods(Arc::clone(&log) as Arc<dyn Log>, &me, RPC_REPLY_BUDGET);
        let reads = Arc::new(Semaphore::new(1));
        let mut body = Body::new(encode(&put()).unwrap());
        body.hold(Arc::clone(&reads).try_acquire_owned().unwrap());
        let http = METHOD_HTTP.to_owned();
        let call = tokio::spawn(async move { methods.call_charged(http, body, PEER).await });
        tokio::time::timeout(Duration::from_secs(5), log.started.notified())
            .await
            .expect("the write started");
        call.abort();
        let _ = call.await;
        assert_eq!(reads.available_permits(), 0, "the write goes on");
        log.open.notify_one();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !log.done.load(std::sync::atomic::Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the write ran to its end");
        let back = tokio::time::timeout(Duration::from_secs(5), reads.acquire()).await;
        assert!(back.is_ok(), "the request's charge is back");
        // The gated log refuses every write: nothing was committed.
        assert_eq!(log.reader().snapshot().index(), 0);
        me.shutdown().await;
    }

    // req: WIRE-004 (raft safety Q9: a forwarded answer holds its size of
    // the reply budget while its peer does not read, until the write
    // deadline cuts it)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_forwarded_reply_holds_its_charge_until_written() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        // An answer far over a yamux stream window (256 KiB): a client that
        // does not read stalls it.
        let methods = methods(Arc::clone(&log) as Arc<dyn Log>, &log, RPC_REPLY_BUDGET);
        let job = serde_json::json!({"Job": {
            "ID": "large", "Name": "large", "Type": "service", "Datacenters": ["dc1"],
            "Meta": {"k": "v".repeat(700 << 10)},
            "TaskGroups": [{"Name": "g", "Tasks": [{"Name": "t", "Driver": "raw_exec"}]}],
        }});
        let register = HttpRequest {
            method: "PUT".into(),
            path_and_query: "/v1/jobs".into(),
            body: job.to_string().into_bytes(),
            ..HttpRequest::default()
        };
        let registered = methods.http.get().unwrap().clone().answer(register).await;
        assert_eq!(registered.status, 200, "{registered:?}");
        let request = encode(&get("/v1/job/large")).unwrap();
        let free = || methods.replies.available_permits();
        let reply = methods
            .call_charged(METHOD_HTTP.into(), Body::new(request.clone()), PEER)
            .await
            .unwrap();
        let size = reply.len();
        assert!(size > 700 << 10, "{size}");
        assert_eq!(free(), RPC_REPLY_BUDGET - size);
        drop(reply);
        assert_eq!(free(), RPC_REPLY_BUDGET);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let limits = RpcLimits {
            write: Duration::from_secs(1),
            ..RpcLimits::default()
        };
        let served = serve_rpc_with(
            listener,
            (&log, methods.clone()),
            stop.clone(),
            limits,
            Arc::new(|_| {}),
        );
        // The session byte, then a yamux data frame (SYN, stream 1).
        let head = kiyome_rpc::RequestHeader {
            seq: 1,
            service_method: METHOD_HTTP.into(),
        };
        let call = [encode(&head).unwrap(), request].concat();
        let mut frame = vec![SESSION_BYTE, 0, 0, 0, 1, 0, 0, 0, 1];
        frame.extend(u32::try_from(call.len()).unwrap().to_be_bytes());
        frame.extend(call);
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(&frame).await.unwrap();
        let until = |want| async move {
            tokio::time::timeout(WAIT, async {
                while free() != want {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
        };
        let waiting = until(RPC_REPLY_BUDGET - size).await;
        waiting.expect("the waiting reply holds its size");
        let cut = until(RPC_REPLY_BUDGET).await;
        cut.expect("the write deadline frees it");
        drop(client);
        stop.cancel();
        served.await.unwrap();
        log.shutdown().await;
    }

    // req: WIRE-004 (raft safety Q9: no answer waits for room in the reply
    // budget: without it a committed write is still answered, and a read is
    // refused, both at once; with room a read is answered again)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_answer_waits_for_the_reply_budget() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let methods = methods(Arc::clone(&log) as Arc<dyn Log>, &log, 1 << 10);
        let call = |req: HttpRequest| {
            let body = Body::new(encode(&req).unwrap());
            let call = methods.call_charged(METHOD_HTTP.into(), body, PEER);
            async { tokio::time::timeout(WAIT, call).await.expect("at once") }
        };
        let status = |reply: Body| decode::<HttpResponse>(&reply).unwrap().status;
        let full = Arc::clone(&methods.replies).try_acquire_many_owned(1 << 10);
        let full = full.unwrap();
        let written = call(put()).await.unwrap();
        assert_eq!(written.charged(), 0);
        assert_eq!(status(written), 200);
        let read = || call(get("/v1/namespace/n"));
        assert_eq!(read().await.unwrap_err().text, ERR_NO_ROOM);
        drop(full);
        let answer = read().await.unwrap();
        assert_eq!(answer.charged(), answer.len());
        assert_eq!(status(answer), 200);
        log.shutdown().await;
    }

    // req: WIRE-004 (raft safety Q9: only a GET carrying `index` is a
    // long-poll)
    #[test]
    fn a_long_poll_is_a_get_with_an_index() {
        for (req, is) in [
            (get("/v1/jobs?index=5"), true),
            (get("/v1/jobs?wait=5s&index=0"), true),
            (get("/v1/jobs?wait=5s&%69nde%78=5"), true),
            (get("/v1/jobs?prefix=index"), false),
            (get("/v1/jobs"), false),
            (
                HttpRequest {
                    path_and_query: "/v1/namespace?index=5".into(),
                    ..put()
                },
                false,
            ),
        ] {
            assert_eq!(long_poll(&req), is, "{req:?}");
        }
    }

    // req: WIRE-004 (raft safety Q9: forwarded long-polls that take every
    // stream they may do not hold up a forwarded write)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_long_poll_does_not_hold_up_a_write() {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let stop = CancellationToken::new();
        let mut servers = Vec::new();
        for (node, dir) in (1..).zip(&dirs) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let log = test_log(dir.path(), (node, addr.clone(), node == 1)).await;
            let methods = methods(Arc::clone(&log) as Arc<dyn Log>, &log, RPC_REPLY_BUDGET);
            let served = serve_rpc(listener, &log, methods, stop.clone());
            servers.push((log, addr, served));
        }
        let (leader, leads_at, _) = servers.first().unwrap();
        let (follower, follows_at, _) = servers.last().unwrap();
        let learner = BasicNode::new(follows_at);
        leader.raft().add_learner(2, learner, true).await.unwrap();
        let one = || {
            let cfg = PoolConfig {
                max_streams: 1,
                ..pool_config(FORWARD_TIMEOUT)
            };
            Pool::new(TokioNet, cfg)
        };
        let forwarder = Arc::new(PoolForwarder {
            log: Arc::clone(follower),
            pool: Arc::new(one()),
            blocking_pool: one(),
        });
        tokio::time::timeout(WAIT, async {
            while forwarder.leader().as_ref() != Some(leads_at) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the follower knows its leader");
        // One holds the only stream, the other waits for it.
        let polls = [(); 2].map(|()| {
            let forwarder = Arc::clone(&forwarder);
            let poll = get("/v1/node/pools?index=1000000&wait=5m");
            tokio::spawn(async move { forwarder.forward(poll).await })
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        let write = tokio::time::timeout(WAIT, forwarder.forward(put())).await;
        let answer = write.expect("the write is not held up").unwrap();
        assert_eq!(answer.status, 200, "{answer:?}");
        for poll in polls {
            assert!(!poll.is_finished(), "it still waits");
            poll.abort();
        }
        follower.shutdown().await;
        leader.shutdown().await;
        stop.cancel();
        for (_, _, served) in servers {
            served.await.unwrap();
        }
    }

    // req: WIRE-004 (raft liveness Q7: a follower names its group: the node
    // ID it follows, leading another group at that address, refuses it; one too
    // large is not sent)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_forwarded_request_names_its_group() {
        let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
        // Another group whose only server is node 1, too.
        let other = lone_log(dirs[2].path()).await;
        let stop = CancellationToken::new();
        let mut servers = Vec::new();
        for (node, dir) in (NODE..=2).zip(&dirs) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let log = test_log(dir.path(), (node, addr.clone(), node == NODE)).await;
            let methods = methods(Arc::clone(&other) as Arc<dyn Log>, &other, RPC_REPLY_BUDGET);
            let served = serve_rpc(listener, &log, methods, stop.clone());
            servers.push((log, addr, served));
        }
        let (leader, _, _) = servers.first().unwrap();
        let (follower, follows_at, _) = servers.last().unwrap();
        let learner = BasicNode::new(follows_at);
        leader.raft().add_learner(2, learner, true).await.unwrap();
        let forwarder = PoolForwarder {
            log: Arc::clone(follower),
            pool: Arc::new(forward_pool()),
            blocking_pool: blocking_pool(),
        };
        tokio::time::timeout(WAIT, async {
            while follower.group().get().is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the follower knows its group");
        assert!(forwarder.leader().is_some(), "it took it from its leader");
        let refused = forwarder.forward(put()).await.unwrap_err();
        assert_eq!(refused, ERR_NO_LEADER);
        let huge = HttpRequest {
            body: vec![0; MAX_VALUE],
            ..put()
        };
        let refused = forwarder.forward(huge).await.unwrap_err();
        assert_eq!(refused, ERR_TOO_LARGE);
        for log in [follower, leader, &other] {
            log.shutdown().await;
        }
        stop.cancel();
        for (_, _, served) in servers {
            served.await.unwrap();
        }
    }

    // req: WIRE-004 (without a leader to send it to, a request is the 500 `No
    // cluster leader`)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_forward_needs_a_leader() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let forwarder = PoolForwarder {
            log: Arc::clone(&log),
            pool: Arc::new(forward_pool()),
            blocking_pool: blocking_pool(),
        };
        assert_eq!(forwarder.leader(), None, "it leads");
        let refused = forwarder.forward(HttpRequest::default()).await.unwrap_err();
        assert_eq!(refused, ERR_NO_LEADER);
        log.shutdown().await;
    }
}
