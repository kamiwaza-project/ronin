//! The dev agent: `ronin agent -dev` (public `agent` command and
//! configuration docs; jobs HTTP API plan Q20–Q22).
//!
//! It serves the `/v1` routes on `<bind>:4646` (`bind` defaults to
//! `127.0.0.1` in dev mode), and stops cleanly on SIGINT or SIGTERM. It
//! runs a server: the leader, its scheduler workers and a single-server
//! Raft log the API writes through (RFT-003), kept in a temporary data
//! directory that goes when the agent stops. There is no RPC or Serf
//! listener and no client yet; the agent reports itself, Raft node 1, at
//! `<bind>:4647`, as Nomad's status sample shows a leader's RPC address
//! (plan Q21). Peers cannot join it. When the log or its state machine
//! halts (plan Q31, FSM-2), the agent stops and exits 1.

use std::future::Future;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::Context;
use ronin_cli::AgentArgs;
use std::time::Duration;

use kiyome_core::{Clock, Env, IdGen, RandomIdGen, Rng, Supervisor, SystemClock, SystemRng};
use ronin_http::raft::RaftCluster;
use ronin_http::{AgentInfo, Api, SchedulerSettings, SchedulerWorker, Schedulers, serve};
use ronin_server::events::{BUFFER_FRAMES, EventBroker};
use ronin_server::log::Log;
use ronin_server::raft::{LogDeps, RaftLog, RaftLogConfig};
use ronin_server::scheduler::SchedulerProcessor;
use ronin_server::worker::BoxFuture;
use ronin_server::{
    Leader, LeaderConfig, LeaderHandle, Leadership, WorkerConfig, WorkerDeps, WorkerPool,
};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

/// The HTTP port (configuration docs: `ports { http = 4646 }`).
pub const HTTP_PORT: u16 = 4646;
/// The RPC port the agent reports for itself (`ports { rpc = 4647 }`).
pub const RPC_PORT: u16 = 4647;
/// Where a dev agent binds by default ("Dev mode (-dev) defaults to
/// localhost").
pub const DEV_BIND: &str = "127.0.0.1";
/// The region when none is given (configuration docs).
pub const DEFAULT_REGION: &str = "global";
/// The datacenter when none is given (configuration docs).
pub const DEFAULT_DATACENTER: &str = "dc1";

/// The dev agent's Raft node ID (plan Q7).
const NODE: u64 = 1;

/// Opens the dev agent's log in `data_dir`: a single voter at `addr`
/// reporting to `handle`, which dials nobody, so it needs no Raft listener
/// (plan Q7). Returns once it leads, so the first request finds a leader.
async fn open_log(
    data_dir: &TempDir,
    addr: String,
    handle: &LeaderHandle,
    clock: &Arc<dyn Clock>,
    ids: &Arc<dyn IdGen>,
) -> anyhow::Result<(Arc<RaftLog>, watch::Receiver<Leadership>)> {
    let (log, leadership) = RaftLog::open(
        RaftLogConfig {
            data_dir: data_dir.path().to_path_buf(),
            node: NODE,
            addr,
            bootstrap: true,
            ..RaftLogConfig::default()
        },
        LogDeps {
            leader: handle.clone(),
            clock: Arc::clone(clock),
            ids: Arc::clone(ids),
            events: Arc::new(EventBroker::new(BUFFER_FRAMES)),
            limits: ronin_fsm::Limits::DEFAULT,
        },
    )
    .await
    .context("opening the Raft log")?;
    leadership
        .clone()
        .wait_for(Option::is_some)
        .await
        .context("the Raft log stopped before it led")?;
    Ok((log, leadership))
}

/// What the agent routes report about this agent (plan Q98).
fn agent_info(args: &AgentArgs, http_addr: SocketAddr, agent_id: String) -> AgentInfo {
    AgentInfo {
        node_name: node_name(args),
        datacenter: args
            .dc
            .clone()
            .unwrap_or_else(|| DEFAULT_DATACENTER.to_owned()),
        advertise_addr: http_addr.ip().to_string(),
        agent_id,
        revision: option_env!("RONIN_REVISION").unwrap_or_default().to_owned(),
        dev: true,
    }
}

/// The node name: `-node`, else the host name (`HOSTNAME`, the kernel's,
/// then the `hostname` command's, as on macOS), else `ronin` (plan Q98).
fn node_name(args: &AgentArgs) -> String {
    first_name([
        args.node.clone(),
        std::env::var("HOSTNAME").ok(),
        std::fs::read_to_string("/proc/sys/kernel/hostname").ok(),
        command_host_name(),
    ])
}

/// What the `hostname` command prints, trimmed; `None` when it cannot run
/// or prints nothing.
#[must_use]
pub fn command_host_name() -> Option<String> {
    let out = std::process::Command::new("hostname").output().ok()?;
    let name = String::from_utf8(out.stdout).ok()?;
    Some(name.trim().to_owned()).filter(|n| !n.is_empty())
}

/// The first of `candidates` that is not blank, trimmed; `ronin` when all
/// are.
#[must_use]
pub fn first_name(candidates: impl IntoIterator<Item = Option<String>>) -> String {
    candidates
        .into_iter()
        .flatten()
        .map(|n| n.trim().to_owned())
        .find(|n| !n.is_empty())
        .unwrap_or_else(|| "ronin".to_owned())
}
/// What the agent prints once it serves (provisional, plan Q22).
pub const MSG_LISTENING: &str = "ronin agent: HTTP API on http://";
/// A second stop signal while requests in flight were finishing
/// (provisional).
pub const ERR_FORCED: &str = "stopped before the requests in flight finished";
/// What the agent prints next: a dev agent is no server peers can join
/// (provisional, plan Q21, Q22).
pub const MSG_NO_RPC: &str =
    "ronin agent: dev mode without an RPC listener; the reported leader address cannot be joined";

/// How long the server's tasks get to stop.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// A running dev agent.
#[derive(Debug)]
pub struct DevAgent {
    /// Where the HTTP API listens.
    pub http_addr: SocketAddr,
    stop: oneshot::Sender<()>,
    server: JoinHandle<std::io::Result<()>>,
    log: Arc<RaftLog>,
    supervisor: Supervisor,
    clock: Arc<dyn Clock>,
    _workers: Arc<tokio::sync::Mutex<WorkerPool>>,
    /// Where the log lives; dropped last.
    data_dir: TempDir,
}

impl DevAgent {
    /// Starts a dev agent for `args`, its HTTP API on `http_port` (0 picks
    /// a free port), scheduling with `rng`.
    ///
    /// # Errors
    /// When the address cannot be bound, or the log does not open.
    pub async fn start(
        args: &AgentArgs,
        http_port: u16,
        rng: Arc<dyn Rng>,
    ) -> anyhow::Result<Self> {
        let bind = args.bind.as_deref().unwrap_or(DEV_BIND);
        let (listener, http_addr) = TcpListener::bind((bind, http_port))
            .await
            .and_then(|l| l.local_addr().map(|a| (l, a)))
            .with_context(|| format!("binding {bind}:{http_port}"))?;
        let leader = SocketAddr::new(http_addr.ip(), RPC_PORT).to_string();
        let region = args
            .region
            .clone()
            .unwrap_or_else(|| DEFAULT_REGION.to_owned());
        let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
        let ids: Arc<dyn IdGen> = Arc::new(RandomIdGen);
        // The server: the leader, its runtime, the Raft log driving it, and
        // the scheduler workers (plan Task 21).
        let env = Env::new(Arc::clone(&clock), Arc::clone(&rng), Arc::clone(&ids));
        let handle = LeaderHandle::new(
            Leader::new(LeaderConfig::default(), &env),
            Arc::clone(&clock),
        );
        let data_dir = tempfile::Builder::new()
            .prefix("ronin-dev-")
            .tempdir()
            .context("creating the data directory")?;
        let (log, leadership) = open_log(&data_dir, leader.clone(), &handle, &clock, &ids).await?;
        let supervisor = Supervisor::new("dev-agent");
        let runtime = supervisor.spawn({
            let (handle, reader, sup) = (handle.clone(), log.reader(), supervisor.child("leader"));
            move |_| ronin_server::run(handle, reader, leadership, sup)
        });
        let outbox = supervisor.spawn({
            let log = Arc::clone(&log);
            move |stop| log.run_outbox(stop)
        });
        // Either ending while the agent is not stopping halts the log.
        drop(supervisor.spawn({
            let log = Arc::clone(&log);
            move |stop| log.halt_when_done("the leader runtime", runtime, stop)
        }));
        drop(supervisor.spawn({
            let log = Arc::clone(&log);
            move |stop| log.halt_when_done("the outbox loop", outbox, stop)
        }));
        let processor = SchedulerProcessor::new(
            Arc::new(handle.clone()),
            log.reader(),
            Arc::clone(&ids),
            Arc::clone(&clock),
            Arc::clone(&rng),
            region.clone(),
        );
        let leader_handle = handle.clone();
        let workers = WorkerPool::start(
            // The dev agent always leads, so it pauses its share from the
            // start (plan Q123).
            &WorkerConfig {
                leading: true,
                ..WorkerConfig::default()
            },
            WorkerDeps {
                source: Arc::new(handle),
                processor: Arc::new(processor),
                reader: log.reader(),
                clock: Arc::clone(&clock),
                ids: Arc::clone(&ids),
            },
            supervisor.child("workers"),
        );
        let workers = Arc::new(tokio::sync::Mutex::new(workers));
        let agent = Arc::new(agent_info(args, http_addr, ids.generate().to_string()));
        let cluster = Arc::new(RaftCluster {
            log: Arc::clone(&log),
            id: agent.agent_id.clone(),
            name: format!("{}.{region}", agent.node_name),
            since: clock.now(),
        });
        let api = Api {
            log: Arc::clone(&log) as Arc<dyn Log>,
            region,
            clock: Arc::clone(&clock),
            rng,
            ids,
            cluster,
            leader: Some(leader_handle),
            agent,
            schedulers: Arc::new(PoolSchedulers(Arc::clone(&workers))),
        };
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(serve(listener, api, async {
            stopped.await.ok();
        }));
        Ok(Self {
            http_addr,
            stop,
            server,
            log,
            supervisor,
            clock,
            _workers: workers,
            data_dir,
        })
    }

    /// The log writes go through (the client RPC and tests write here).
    #[must_use]
    pub fn log(&self) -> Arc<dyn Log> {
        Arc::clone(&self.log) as Arc<dyn Log>
    }

    /// The Raft log itself (to halt it, and for the client RPC to come).
    #[must_use]
    pub fn raft_log(&self) -> Arc<RaftLog> {
        Arc::clone(&self.log)
    }

    /// The temporary directory the log lives in.
    #[must_use]
    pub fn data_dir(&self) -> &Path {
        self.data_dir.path()
    }

    /// Stops the agent once requests in flight have finished: the HTTP API,
    /// then the server's tasks, then the Raft log; then removes the data
    /// directory. Open event streams end first: their bodies never finish
    /// on their own, and the server waits for every answer in flight.
    ///
    /// # Errors
    /// When the server failed.
    pub async fn stop(self) -> anyhow::Result<()> {
        let _ = self.stop.send(());
        self.log.close_events();
        let served = self
            .server
            .await
            .map_err(anyhow::Error::from)
            .and_then(|served| served.map_err(anyhow::Error::from));
        let stopped = self
            .supervisor
            .shutdown(&*self.clock, SHUTDOWN_GRACE)
            .await
            .map_err(anyhow::Error::from);
        self.log.shutdown().await;
        drop(self.data_dir);
        served.and(stopped)
    }
}

/// The routes' view of the dev agent's worker pool (plan Q122). A
/// reconfiguration holds the lock while it waits for the replaced workers,
/// so reads after it see the new workers.
#[derive(Debug)]
struct PoolSchedulers(Arc<tokio::sync::Mutex<WorkerPool>>);

impl Schedulers for PoolSchedulers {
    fn workers(&self) -> BoxFuture<'_, Vec<SchedulerWorker>> {
        Box::pin(async move {
            let pool = self.0.lock().await;
            let enabled = pool.enabled_schedulers();
            pool.statuses()
                .into_iter()
                .filter_map(|w| SchedulerWorker::from_status(w, &enabled))
                .collect()
        })
    }

    fn config(&self) -> BoxFuture<'_, SchedulerSettings> {
        Box::pin(async move {
            let (num_schedulers, enabled_schedulers) = self.0.lock().await.config();
            SchedulerSettings {
                num_schedulers,
                enabled_schedulers,
            }
        })
    }

    fn configure(&self, s: SchedulerSettings) -> BoxFuture<'_, SchedulerSettings> {
        Box::pin(async move {
            self.0
                .lock()
                .await
                .reconfigure(s.num_schedulers, s.enabled_schedulers)
                .await;
            self.config().await
        })
    }
}

/// Runs a dev agent for `args` on `http_port` with `rng` until `shutdown`
/// completes; prints [`MSG_LISTENING`] with the address and [`MSG_NO_RPC`]
/// once it serves. While it then waits for requests in flight, `force`
/// ends it at once ([`ERR_FORCED`]).
/// Returns the exit code: 0, or 1 when it could not start or failed.
pub async fn run_until(
    args: &AgentArgs,
    http_port: u16,
    rng: Arc<dyn Rng>,
    shutdown: impl Future<Output = ()> + Send,
    force: impl Future<Output = ()> + Send,
) -> u8 {
    exit_code(
        async {
            let agent = DevAgent::start(args, http_port, rng).await?;
            {
                let mut err = std::io::stderr().lock();
                let _ = writeln!(err, "{MSG_LISTENING}{}", agent.http_addr);
                let _ = writeln!(err, "{MSG_NO_RPC}");
            }
            serve_until(agent, Box::pin(shutdown), Box::pin(force)).await
        }
        .await,
    )
}

/// Serves with `agent` until `shutdown` completes or its log or state
/// machine halts, then
/// stops it; while it waits for requests in flight, `force` ends it at
/// once ([`ERR_FORCED`]).
///
/// # Errors
/// The halt with its reason, a forced stop, or a failed one.
pub async fn serve_until(
    agent: DevAgent,
    shutdown: Pin<Box<dyn Future<Output = ()> + Send + '_>>,
    force: Pin<Box<dyn Future<Output = ()> + Send + '_>>,
) -> anyhow::Result<()> {
    let log = agent.raft_log();
    let halted = tokio::select! {
        () = shutdown => None,
        reason = log.halted() => Some(reason),
    };
    let stopped = tokio::select! {
        stopped = agent.stop() => stopped,
        () = force => Err(anyhow::anyhow!(ERR_FORCED)),
    };
    match halted {
        Some(reason) => Err(anyhow::anyhow!("the log halted: {reason}")),
        None => stopped,
    }
}

/// 0, or 1 after printing the error.
fn exit_code(result: anyhow::Result<()>) -> u8 {
    match result {
        Ok(()) => 0,
        Err(e) => {
            let _ = writeln!(std::io::stderr().lock(), "ronin agent: {e:#}");
            1
        }
    }
}

/// The binary's agent entry: a multi-threaded runtime (ARC-3) running a
/// dev agent on [`HTTP_PORT`] until SIGINT or SIGTERM; a second signal
/// ends it at once. The signal handlers are installed before the agent
/// starts, so a signal never finds the default handler.
// coverage-exempt: OS-specific glue (runtime and signals), tested only by
// the system test the_binary_prints_its_address_and_stops_on_sigterm
// (`./dev compat-api`).
#[cfg_attr(coverage_nightly, coverage(off))]
#[must_use]
pub fn run_agent(args: &AgentArgs) -> u8 {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("starting the runtime");
    let rng = SystemRng::from_entropy().context("seeding randomness");
    match (runtime, rng) {
        (Ok(runtime), Ok(rng)) => runtime.block_on(async {
            let (count, seen) = watch::channel(0_u32);
            if let Err(e) = count_signals(count) {
                return exit_code(Err(e));
            }
            run_until(
                args,
                HTTP_PORT,
                Arc::new(rng),
                nth_signal(seen.clone(), 1),
                nth_signal(seen, 2),
            )
            .await
        }),
        (Err(e), _) | (_, Err(e)) => exit_code(Err(e)),
    }
}

/// Installs the SIGINT and (on Unix) SIGTERM handlers now, and counts the
/// signals into `count`.
// coverage-exempt: OS-specific glue, see run_agent.
#[cfg_attr(coverage_nightly, coverage(off))]
fn count_signals(count: watch::Sender<u32>) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut interrupt = signal(SignalKind::interrupt()).context("SIGINT handler")?;
        let mut terminate = signal(SignalKind::terminate()).context("SIGTERM handler")?;
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = interrupt.recv() => {}
                    _ = terminate.recv() => {}
                }
                count.send_modify(|n| *n += 1);
            }
        });
    }
    #[cfg(not(unix))]
    tokio::spawn(async move {
        while tokio::signal::ctrl_c().await.is_ok() {
            count.send_modify(|n| *n += 1);
        }
    });
    Ok(())
}

/// Completes once `n` stop signals arrived.
// coverage-exempt: OS-specific glue, see run_agent.
#[cfg_attr(coverage_nightly, coverage(off))]
async fn nth_signal(mut seen: watch::Receiver<u32>, n: u32) {
    let _ = seen.wait_for(|count| *count >= n).await;
}
