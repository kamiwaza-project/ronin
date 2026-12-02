//! Server agent: leader subsystems and RPC endpoints (spec 05).
//!
//! - [`broker`]: the evaluation broker.

pub mod broker;

pub use broker::{AckError, Broker, BrokerConfig, BrokerStats, Delivery};
