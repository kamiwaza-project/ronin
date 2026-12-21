//! The replicated log of the servers (spec 05 §1, §2; ADR-0017).
//!
//! - [`entry`]: a [`Write`](crate::commit::Write) as a Raft log entry.
//! - [`machine`]: the state machine that applies committed entries.

pub mod entry;
pub mod machine;

pub use entry::{DecodeError, EncodeError, Entry, Proposal, decode, encode};
pub use machine::{Machine, MachineError, Outcome, TypeConfig, Waiters};
