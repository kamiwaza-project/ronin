//! Server agent: leader subsystems and RPC endpoints (spec 05).
//!
//! - [`broker`]: the evaluation broker.
//! - [`blocked`]: blocked evaluations waiting for capacity.
//! - [`leader`]: the broker and tracker while this server leads.
//! - [`runtime`]: runs the leader on tokio.
//! - [`worker`]: the scheduler workers.

pub mod blocked;
pub mod broker;
pub mod leader;
pub mod runtime;
pub mod worker;

pub use blocked::{BlockedEvals, BlockedStats};
pub use broker::{AckError, Broker, BrokerConfig, BrokerStats, Delivery};
pub use leader::{Leader, Outbox};
pub use runtime::{LeaderHandle, Leadership, run};
pub use worker::{
    EvalSource, ProcessError, Processor, WorkerConfig, WorkerDeps, WorkerPool, WorkerState,
    WorkerStatus,
};
