//! The Nomad server Serf pool (`docs/protocol/gossip.md` §6) on kiyome-gossip (ADR-0016).
//!
//! [`ServerPool`] holds every Nomad value: the server tags, the protocol versions, the
//! timings and limits, and the merge check that refuses non-servers. The gossip protocol
//! itself is kiyome-gossip's; read its "Accepted risks" before running a pool without a key
//! on a port untrusted hosts can reach.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use kiyome_core::Env;
use kiyome_gossip::{
    ConfigError, EventStream, Framing, JoinError, KeyError, Keyring, KeyringHandle, Limits,
    MemberlistConfig, Pool, PoolConfig, PoolError, SecretKey, SerfConfig, SerfTimings, StartError,
    Timings, TokioTransport, Vsn,
};
use tokio::net::{TcpListener, UdpSocket};
use tokio_util::sync::CancellationToken;

/// The member types [`ServerPool::servers`] returns.
pub use kiyome_gossip::{MemberStatus, SerfMember};

/// The default serf port (`docs/spec/03-architecture.md`).
pub const SERF_PORT: u16 = 4648;

/// The version bytes of every recorded member (`fixtures/api/recorded/agent.json`).
const VSN: Vsn = Vsn([1, 5, 2, 2, 5, 4]);

/// Binds tried before the last TCP bind error is returned.
const BIND_TRIES: usize = 100;

const S: Duration = Duration::from_secs(1);

/// memberlist's LAN profile (gossip.md §1, from unsu `docs/protocol/gossip.md` §9.1).
const TIMINGS: Timings = Timings {
    gossip_interval: Duration::from_millis(200),
    gossip_nodes: 3,
    probe_interval: S,
    probe_timeout: Duration::from_millis(500),
    indirect_checks: 3,
    retransmit_mult: 4,
    suspicion_mult: 4,
    suspicion_max_mult: 6,
    awareness_max_mult: 8,
    tcp_timeout: Duration::from_secs(10),
    push_pull_interval: Duration::from_secs(30),
    gossip_to_the_dead: Duration::from_secs(30),
    dead_node_reclaim: Duration::from_secs(30),
    tcp_fallback_ping: true,
    handoff_queue_depth: 1024,
};

/// Serf's library timings (gossip.md §1, from unsu `docs/protocol/gossip.md` §9.2).
const SERF_TIMINGS: SerfTimings = SerfTimings {
    broadcast_timeout: Duration::from_secs(5),
    leave_propagate_delay: S,
    reap_interval: Duration::from_secs(15),
    reconnect_interval: Duration::from_secs(30),
    reconnect_timeout: Duration::from_hours(24),
    tombstone_timeout: Duration::from_hours(24),
    recent_intent_timeout: Duration::from_secs(300),
    queue_check_interval: Duration::from_secs(30),
    query_timeout_mult: 16,
};

/// The tags of a Nomad server (gossip.md §6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerTags {
    /// `region`.
    pub region: String,
    /// `dc`.
    pub dc: String,
    /// `build`, the reported version (OQ-03).
    pub build: String,
    /// `revision`, optional.
    pub revision: Option<String>,
    /// `id`, the agent ID.
    pub id: String,
    /// `rpc_addr`, the RPC advertise IP.
    pub rpc_addr: IpAddr,
    /// `port`, the RPC port.
    pub port: u16,
    /// `expect`, `bootstrap_expect`.
    pub expect: u32,
    /// `bootstrap=1`, set with `bootstrap_expect` 1 only.
    pub bootstrap: bool,
    /// `ronin`, the Raft log format version only ronin servers write (ADR-0017).
    pub ronin: Option<u32>,
    /// `ronin_raft=1`: this ronin server's Raft knows a membership, so its group has formed
    /// (`docs/protocol/gossip.md` §6).
    pub raft: bool,
    /// `ronin_group`, this ronin server's Raft group ID in hex, once known
    /// (raft safety plan Q3).
    pub group: Option<String>,
}

/// A server's Raft node ID: the first 8 bytes of its agent UUID, big-endian, so every peer
/// computes it from the gossiped `id` tag.
#[must_use]
pub fn raft_id(id: &uuid::Uuid) -> u64 {
    let (first, _) = id.as_u64_pair();
    first
}

impl ServerTags {
    /// The tag map, with `role=nomad`, `vsn=1` and `raft_vsn=3`.
    #[must_use]
    pub fn to_map(&self) -> BTreeMap<String, String> {
        let mut m: BTreeMap<String, String> = [
            ("role", "nomad".to_owned()),
            ("region", self.region.clone()),
            ("dc", self.dc.clone()),
            ("build", self.build.clone()),
            ("id", self.id.clone()),
            ("rpc_addr", self.rpc_addr.to_string()),
            ("port", self.port.to_string()),
            ("vsn", "1".to_owned()),
            ("raft_vsn", "3".to_owned()),
            ("expect", self.expect.to_string()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        if let Some(r) = &self.revision {
            m.insert("revision".into(), r.clone());
        }
        if self.bootstrap {
            m.insert("bootstrap".into(), "1".into());
        }
        if let Some(v) = self.ronin {
            m.insert("ronin".into(), v.to_string());
        }
        if self.raft {
            m.insert("ronin_raft".into(), "1".into());
        }
        if let Some(g) = &self.group {
            m.insert("ronin_group".into(), g.clone());
        }
        m
    }

    /// The server described by `tags`, or `None` when they do not describe one.
    #[must_use]
    pub fn parse(tags: &BTreeMap<String, String>) -> Option<Self> {
        let get = |k: &str| tags.get(k).cloned();
        if tags.get("role")? != "nomad" {
            return None;
        }
        tags.get("vsn")?;
        tags.get("raft_vsn")?;
        Some(Self {
            region: get("region")?,
            dc: get("dc")?,
            build: get("build")?,
            revision: get("revision"),
            id: get("id")?,
            rpc_addr: tags.get("rpc_addr")?.parse().ok()?,
            port: tags.get("port")?.parse().ok()?,
            expect: tags.get("expect")?.parse().ok()?,
            bootstrap: tags.get("bootstrap").is_some_and(|v| v == "1"),
            ronin: tags.get("ronin").and_then(|v| v.parse().ok()),
            raft: tags.get("ronin_raft").is_some_and(|v| v == "1"),
            group: get("ronin_group").filter(|g| is_group(g)),
        })
    }
}

/// Whether `hex` is a Raft group ID as ronin writes it: 32 lowercase hex
/// digits, not all zero. Any member can gossip anything, and servers adopt
/// and print it.
fn is_group(hex: &str) -> bool {
    hex.len() == 32
        && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        && hex.bytes().any(|b| b != b'0')
}

/// What a [`ServerPool`] runs with.
#[derive(Clone)]
pub struct GossipConfig {
    /// The member name, `<node>.<region>`.
    pub name: String,
    /// The address to bind UDP and TCP on; port 0 picks a free one.
    pub bind: SocketAddr,
    /// The address peers reach this member at; the bound address by default. Its port is
    /// always the bound port.
    pub advertise: Option<SocketAddr>,
    /// The server tags.
    pub tags: ServerTags,
    /// The gossip key, 16, 24 or 32 bytes; `None` gossips in plaintext.
    pub key: Option<Vec<u8>>,
}

/// Prints the key as `<redacted>`, as kiyome's `SecretKey` does.
impl std::fmt::Debug for GossipConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GossipConfig")
            .field("name", &self.name)
            .field("bind", &self.bind)
            .field("advertise", &self.advertise)
            .field("tags", &self.tags)
            .field("key", &self.key.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

/// Why a [`ServerPool`] call failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum GossipError {
    /// The UDP socket or TCP listener did not bind.
    #[error("binding {addr}: {source}")]
    Bind {
        /// The address.
        addr: SocketAddr,
        /// Why.
        source: io::Error,
    },
    /// The advertised IP is the unspecified address, which peers drop.
    #[error(
        "cannot advertise the unspecified address {0}; bind or advertise an address peers can reach"
    )]
    Advertise(IpAddr),
    /// The `-encrypt` key is not usable.
    #[error("invalid -encrypt key: {0}")]
    Key(String),
    /// The pool refused the call.
    #[error(transparent)]
    Pool(#[from] PoolError),
    /// No join address succeeded.
    #[error("{}", join_text(.0))]
    Join(#[from] JoinError),
}

/// A failed join as Nomad's `agent/join` reports it: each address's
/// `failed to join <addr>: <why>` in Go's multierror frame (recorded
/// `agent/join-nowhere`); kiyome's text for anything else.
fn join_text(e: &JoinError) -> String {
    let JoinError::NoneSucceeded(errs) = e else {
        return e.to_string();
    };
    let mut text = match errs.len() {
        1 => "1 error occurred:".to_owned(),
        n => format!("{n} errors occurred:"),
    };
    for (addr, why) in errs {
        let _ = write!(text, "\n\t* failed to join {addr}: {why}");
    }
    text.push_str("\n\n");
    text
}

impl From<KeyError> for GossipError {
    fn from(e: KeyError) -> Self {
        Self::Key(e.to_string())
    }
}

impl From<ConfigError> for GossipError {
    fn from(e: ConfigError) -> Self {
        Self::Pool(PoolError::Start(StartError::Config(e)))
    }
}

/// Decodes an `-encrypt` key: standard base64 of 16, 24 or 32 bytes.
///
/// # Errors
/// [`GossipError::Key`] for anything else.
pub fn parse_key(b64: &str) -> Result<Vec<u8>, GossipError> {
    let key = STANDARD.decode(b64).map_err(|_| KeyError::Base64)?;
    SecretKey::try_from(key.clone())?;
    Ok(key)
}

/// Serf's name for a member status (`hashicorp/serf` v0.11.0).
#[must_use]
pub fn status_name(s: &MemberStatus) -> &'static str {
    match s {
        MemberStatus::None => "none",
        MemberStatus::Alive => "alive",
        MemberStatus::Leaving => "leaving",
        MemberStatus::Left => "left",
        MemberStatus::Failed => "failed",
    }
}

/// The Nomad server Serf pool.
#[derive(Debug)]
pub struct ServerPool {
    pool: Pool<TokioTransport>,
    addr: SocketAddr,
}

impl ServerPool {
    /// Binds UDP and then TCP on `cfg.bind`, and starts the pool, which runs until
    /// [`ServerPool::shutdown`], `stop`, or a drop.
    ///
    /// # Errors
    /// [`GossipError::Advertise`] for an unspecified advertise IP (the bind's without one),
    /// [`GossipError::Bind`] naming the address, [`GossipError::Key`] for a key of the wrong
    /// length, [`GossipError::Pool`] when the pool does not start.
    pub async fn start(
        cfg: GossipConfig,
        env: Env,
        stop: CancellationToken,
    ) -> Result<(Self, EventStream), GossipError> {
        let ip = cfg.advertise.unwrap_or(cfg.bind).ip();
        if ip.is_unspecified() {
            return Err(GossipError::Advertise(ip));
        }
        let (udp, listener, addr) = bind(cfg.bind).await?;
        // kiyome-gossip binds on the advertised port, so only the IP is ours to choose.
        let advertise = SocketAddr::new(ip, addr.port());
        let mut limits = Limits::default();
        // Server pools hold servers only (kiyome-gossip's accepted risks: stream memory).
        limits.push_pull_nodes = 4096;
        limits.push_pulls = 16;
        let mut framing = Framing::new().with_limits(limits);
        if let Some(key) = cfg.key {
            let key = SecretKey::try_from(key)?;
            framing = framing.with_keyring(KeyringHandle::new(Keyring::new(Vec::new(), key)));
        }
        let memberlist =
            MemberlistConfig::new(cfg.name, advertise, TIMINGS, framing, VSN, Vec::new())?;
        let mut serf = SerfConfig::new(cfg.tags.to_map(), SERF_TIMINGS).map_err(PoolError::from)?;
        serf.name_conflict_resolution = true;
        serf.ignore_old_events_on_join = true;
        let mut pool_cfg = PoolConfig::new(memberlist, serf);
        pool_cfg.merge_check = Some(Arc::new(|members: &[SerfMember]| {
            match members
                .iter()
                .find(|m| ServerTags::parse(&m.tags).is_none())
            {
                Some(m) => Err(format!("member '{}' is not a server", m.name)),
                None => Ok(()),
            }
        }));
        let (pool, events) =
            Pool::start(TokioTransport, udp, listener, pool_cfg, env, stop).await?;
        Ok((Self { pool, addr }, events))
    }

    /// The bound address.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Joins through each address `host[:port]`; returns how many answered.
    ///
    /// # Errors
    /// [`GossipError::Join`] when none did, or a member is not a server.
    pub async fn join(&self, addrs: &[String]) -> Result<usize, GossipError> {
        Ok(self.pool.join(addrs).await?)
    }

    /// Leaves the pool gracefully; it keeps running until [`ServerPool::shutdown`].
    ///
    /// # Errors
    /// [`GossipError::Pool`] as kiyome's `Pool::leave`.
    pub async fn leave(&self) -> Result<(), GossipError> {
        Ok(self.pool.leave().await?)
    }

    /// Forces `node` out, erasing it with `prune`.
    ///
    /// # Errors
    /// [`GossipError::Pool`] as kiyome's `Pool::force_leave`.
    pub async fn force_leave(&self, node: &str, prune: bool) -> Result<(), GossipError> {
        Ok(self.pool.force_leave(node, prune).await?)
    }

    /// Every member, in name order. The pool's merge check refuses a non-server on a join and
    /// on a gossiped `alive`, so none is listed here; [`ServerPool::servers`] still filters.
    #[must_use]
    pub fn members(&self) -> Vec<SerfMember> {
        self.pool.members()
    }

    /// The members whose tags describe a server, with those tags.
    #[must_use]
    pub fn servers(&self) -> Vec<(SerfMember, ServerTags)> {
        self.members()
            .into_iter()
            .filter_map(|m| ServerTags::parse(&m.tags).map(|t| (m, t)))
            .collect()
    }

    /// Gossips `tags` as this member's new tags.
    ///
    /// # Errors
    /// [`GossipError::Pool`] as kiyome's `Pool::set_tags`.
    pub async fn set_tags(&self, tags: &ServerTags) -> Result<(), GossipError> {
        Ok(self.pool.set_tags(tags.to_map()).await?)
    }

    /// Stops the pool and waits for it; call [`ServerPool::leave`] first to leave.
    pub async fn shutdown(self) {
        self.pool.shutdown().await;
    }
}

/// A UDP socket and a TCP listener on one port of `addr`, retried while the TCP side does
/// not bind: with port 0, each try gets another port (kiyome-gossip's tests bind the same way).
async fn bind(addr: SocketAddr) -> Result<(UdpSocket, TcpListener, SocketAddr), GossipError> {
    let fail = |source| GossipError::Bind { addr, source };
    let mut last = io::ErrorKind::AddrInUse.into();
    for _ in 0..BIND_TRIES {
        let udp = UdpSocket::bind(addr).await.map_err(fail)?;
        let bound = udp.local_addr().map_err(fail)?;
        match TcpListener::bind(bound).await {
            Ok(l) => return Ok((udp, l, bound)),
            Err(e) => last = e,
        }
    }
    Err(fail(last))
}
