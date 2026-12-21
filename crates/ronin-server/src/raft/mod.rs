//! The replicated log of the servers (spec 05 §1, §2; ADR-0017).
//!
//! - [`entry`]: a [`Write`](crate::commit::Write) as a Raft log entry.

pub mod entry;

pub use entry::{DecodeError, EncodeError, Entry, Proposal, decode, encode};
