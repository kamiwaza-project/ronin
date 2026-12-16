//! MVCC in-memory state store with indexes and watch sets
//! (`docs/spec/03-architecture.md` §4).
//!
//! - [`StateStore`] holds the current [`State`]. Its single writer (the FSM)
//!   applies each Raft entry in a [`Txn`] and publishes the result atomically
//!   on commit (STS-1).
//! - Readers ([`StateReader`], or the store itself) take a [`Snapshot`]: a
//!   consistent view at one Raft index that never blocks and never changes.
//! - [`State`] reads tables by primary key, by id prefix, and through
//!   secondary indexes: jobs by namespace, allocations by node, job, eval and
//!   deployment, evaluations and deployments by job, nodes by pool (STS-2).
//! - Every [`Table`] tracks the Raft index of its last change, which blocking
//!   queries report and snapshots store.
//! - [`StateStore::restore`] loads a Nomad snapshot's `state.bin` and
//!   [`State::write_snapshot`] writes one (SNAP-001, SNAP-002).
//! - Blocking queries collect what they read in a [`WatchSet`] and wait for a
//!   change with [`StateReader::watch`] (STS-3).
//!
//! Stored objects are the wire types of `ronin-structs`, kept as-is: the store
//! does not set `CreateIndex`/`ModifyIndex` or apply any other Nomad rule.
//! That is the FSM's job.

mod snapshot;
mod state;
mod store;
mod table;
mod watch;

pub use snapshot::SnapshotError;
pub use state::State;
pub use store::{Change, Decoded, Error, Object, Snapshot, StateReader, StateStore, Txn};
pub use table::Table;
pub use watch::{KEY_BUCKETS, Watch, WatchKey, WatchSet};
