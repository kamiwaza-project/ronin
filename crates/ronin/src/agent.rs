//! The dev agent: `ronin agent -dev` (public `agent` command and
//! configuration docs; jobs HTTP API plan Q20–Q22).
//!
//! It serves the `/v1` routes on `<bind>:4646` (`bind` defaults to
//! `127.0.0.1` in dev mode) over an in-memory state, and stops cleanly on
//! SIGINT or SIGTERM. There is no RPC or Serf listener, no Raft, no client
//! and no scheduler worker yet; the agent still reports itself as the
//! leader at `<bind>:4647`, as Nomad's status sample shows a leader's RPC
//! address, so that clients reading the status see one (plan Q21). Peers
//! cannot join it.

use std::future::Future;
use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context;
use ronin_cli::AgentArgs;
use ronin_core::{Rng, SystemClock, SystemRng};
use ronin_http::{Api, StaticCluster, serve};
use ronin_state::StateStore;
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
/// What the agent prints once it serves (provisional, plan Q22).
pub const MSG_LISTENING: &str = "ronin agent: HTTP API on http://";
/// A second stop signal while requests in flight were finishing
/// (provisional).
pub const ERR_FORCED: &str = "stopped before the requests in flight finished";
/// What the agent prints next: a dev agent is no server peers can join
/// (provisional, plan Q21, Q22).
pub const MSG_NO_RPC: &str =
    "ronin agent: dev mode without an RPC listener; the reported leader address cannot be joined";

/// A running dev agent.
#[derive(Debug)]
pub struct DevAgent {
    /// Where the HTTP API listens.
    pub http_addr: SocketAddr,
    stop: oneshot::Sender<()>,
    server: JoinHandle<std::io::Result<()>>,
}

impl DevAgent {
    /// Starts a dev agent for `args`, its HTTP API on `http_port` (0 picks
    /// a free port), scheduling with `rng`.
    ///
    /// # Errors
    /// When the address cannot be bound.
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
        let api = Api {
            reader: StateStore::new().reader(),
            region: args
                .region
                .clone()
                .unwrap_or_else(|| DEFAULT_REGION.to_owned()),
            clock: Arc::new(SystemClock::new()),
            rng,
            cluster: Arc::new(StaticCluster {
                leader: leader.clone(),
                peers: vec![leader],
            }),
        };
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(serve(listener, api, async {
            stopped.await.ok();
        }));
        Ok(Self {
            http_addr,
            stop,
            server,
        })
    }

    /// Stops the agent once requests in flight have finished.
    ///
    /// # Errors
    /// When the server failed.
    pub async fn stop(self) -> anyhow::Result<()> {
        let _ = self.stop.send(());
        self.server
            .await
            .map_err(anyhow::Error::from)
            .and_then(|served| served.map_err(anyhow::Error::from))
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
    shutdown: impl Future<Output = ()>,
    force: impl Future<Output = ()>,
) -> u8 {
    exit_code(
        async {
            let agent = DevAgent::start(args, http_port, rng).await?;
            {
                let mut err = std::io::stderr().lock();
                let _ = writeln!(err, "{MSG_LISTENING}{}", agent.http_addr);
                let _ = writeln!(err, "{MSG_NO_RPC}");
            }
            shutdown.await;
            tokio::select! {
                stopped = agent.stop() => stopped,
                () = force => Err(anyhow::anyhow!(ERR_FORCED)),
            }
        }
        .await,
    )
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
