//! The replicated log of the servers (spec 05 §1, §2; ADR-0017).
//!
//! - [`entry`]: a [`Write`](crate::commit::Write) as a Raft log entry.
//! - [`machine`]: the state machine that applies committed entries.
//! - [`log`]: the [`Log`](crate::log::Log) on openraft.
//! - [`listener`]: the RPC listener: Raft and the msgpack-RPC session.

pub mod entry;
pub mod listener;
pub mod log;
pub mod machine;

pub use entry::{DecodeError, EncodeError, Entry, GROUP_KIND, Proposal, decode, encode};
pub use listener::{
    Heard, REPLY_WRITE_DEADLINE, REQUEST_DEADLINE, RPC_READ_BUDGET, RpcLimits, SESSION_IDLE,
    refusal, serve_raft, serve_raft_with, serve_rpc, serve_rpc_with,
};
pub use log::{LogDeps, OpenError, RaftLog, RaftLogConfig, way_out};
pub use machine::{ArchiveBuf, Machine, MachineError, Outcome, TypeConfig, Waiters, write_atomic};
