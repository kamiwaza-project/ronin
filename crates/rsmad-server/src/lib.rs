//! Server agent: leader subsystems and RPC endpoints (spec 05).
//!
//! - [`broker`]: the evaluation broker.
//! - [`blocked`]: blocked evaluations waiting for capacity.

pub mod blocked;
pub mod broker;

pub use blocked::{BlockedEvals, BlockedStats};
pub use broker::{AckError, Broker, BrokerConfig, BrokerStats, Delivery};
