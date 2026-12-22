//! The replicated log of the servers (spec 05 §1, §2; ADR-0017).
//!
//! - [`entry`]: a [`Write`](crate::commit::Write) as a Raft log entry.
//! - [`machine`]: the state machine that applies committed entries.
//! - [`log`]: the [`Log`](crate::log::Log) on openraft.
//! - [`listener`]: the RPC listener's Raft route.

pub mod entry;
pub mod listener;
pub mod log;
pub mod machine;

pub use entry::{DecodeError, EncodeError, Entry, Proposal, decode, encode};
pub use listener::{REQUEST_DEADLINE, refusal, serve_raft, serve_raft_with};
pub use log::{LogDeps, OpenError, RaftLog, RaftLogConfig};
pub use machine::{ArchiveBuf, Machine, MachineError, Outcome, TypeConfig, Waiters};
