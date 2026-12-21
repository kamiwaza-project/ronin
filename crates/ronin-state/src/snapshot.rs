//! The FSM part of a Nomad snapshot, `state.bin` (docs/protocol/snapshot.md
//! §2; SNAP-001, SNAP-002).
//!
//! `state.bin` is one msgpack header value, then records until the end:
//! `[record type u8][msgpack value]`. Restoring decodes the record types the
//! store models into their tables. Every other record, and index records of
//! tables the store does not model, is kept as-is and written back on save,
//! so data ronin does not understand yet survives a restore/save round trip.
//!
//! Saving writes the record types in the order observed in Nomad 2.0.7
//! snapshots (index records first, by table name). Within a type, records
//! come in key order; Nomad's restore does not depend on that order.

use std::io::Write;
use std::sync::Arc;

use kiyome_codec::Value;
use ronin_structs::{
    Allocation, Deployment, Evaluation, Job, JobSubmission, JobSummary, Namespace, Node, NodePool,
    SchedulerConfiguration, SnapshotIndexEntry,
};
use serde::Serialize;

use crate::State;
use crate::state::Data;
use crate::table::Table;

/// Record type numbers (docs/protocol/snapshot.md §2).
mod kind {
    pub const NODE: u8 = 0;
    pub const JOB: u8 = 1;
    pub const INDEX: u8 = 2;
    pub const EVAL: u8 = 3;
    pub const ALLOC: u8 = 4;
    pub const JOB_SUMMARY: u8 = 7;
    pub const JOB_VERSION: u8 = 9;
    pub const DEPLOYMENT: u8 = 10;
    pub const NODE_POOL: u8 = 28;
    pub const JOB_SUBMISSION: u8 = 29;
    pub const SCHEDULER_CONFIG: u8 = 13;
    pub const NAMESPACE: u8 = 64;
}

/// The header Nomad 2.0.7 writes: an empty msgpack map.
const HEADER: u8 = 0x80;

/// The fewest bytes a record of `state.bin` takes, for the record budget
/// (restore hardening R2): a record is a type byte and a map with at least
/// an ID. Provisional; the smallest recorded Nomad 2.0.7 record takes 18.
pub(crate) const MIN_RECORD_BYTES: usize = 16;

/// Decode options for `input`: an element budget of two units per byte, as
/// kiyome-codec recommends. It rejects nothing well-formed and keeps every
/// decode, nested collections included, linear in its input.
fn budget(input: &[u8]) -> kiyome_codec::Options {
    let mut opts = kiyome_codec::Options::default();
    opts.max_elements = Some(2 * input.len() as u64);
    opts
}

/// A snapshot read or write failure.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    /// The header value is malformed or missing.
    #[error("snapshot header: {0}")]
    Header(#[source] kiyome_codec::Error),
    /// A record is malformed, truncated, over the decode budget, or does not
    /// decode as its type.
    #[error("snapshot record {record} (type {kind}) at byte {offset}: {source}")]
    Record {
        /// Position of the record, from 0.
        record: usize,
        /// The record type byte.
        kind: u8,
        /// Byte offset of the record type in `state.bin`.
        offset: usize,
        /// The decoding failure.
        #[source]
        source: kiyome_codec::Error,
    },
    /// `state.bin` holds more records than its length allows
    /// (`MIN_RECORD_BYTES` per record; restore hardening R2). The text is
    /// provisional.
    #[error("snapshot state.bin holds more records than the limit of {0}")]
    TooManyRecords(usize),
    /// A restore must be at a Raft index above 0.
    #[error("snapshot restore at index 0")]
    ZeroIndex,
    /// A stored object could not be encoded.
    #[error("encoding a snapshot record: {0}")]
    Encode(#[source] kiyome_codec::Error),
    /// Writing the output failed.
    #[error("writing the snapshot: {0}")]
    Io(#[from] std::io::Error),
}

/// One decoded record.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "each record is decoded once and moved straight into an Arc"
)]
pub(crate) enum Record {
    Node(Node),
    Job(Job),
    Index(SnapshotIndexEntry),
    Eval(Evaluation),
    Alloc(Allocation),
    JobSummary(JobSummary),
    JobVersion(Job),
    Deployment(Deployment),
    NodePool(NodePool),
    Namespace(Namespace),
    SchedulerConfig(SchedulerConfiguration),
    JobSubmission(JobSubmission),
    /// A record type the store does not model, kept as encoded.
    Opaque(u8, Arc<[u8]>),
}

/// The records of `state.bin`, in file order.
pub(crate) struct Records<'a> {
    input: &'a [u8],
    offset: usize,
    record: usize,
}

impl<'a> Records<'a> {
    /// Reads past the header.
    pub(crate) fn new(input: &'a [u8]) -> Result<Self, SnapshotError> {
        let (_, used) = kiyome_codec::from_slice_partial_with::<Value>(input, budget(input))
            .map_err(SnapshotError::Header)?;
        Ok(Self {
            input,
            offset: used,
            record: 0,
        })
    }

    fn decode(kind: u8, body: &[u8]) -> Result<(Record, usize), kiyome_codec::Error> {
        fn typed<'b, T: serde::Deserialize<'b>>(
            body: &'b [u8],
            wrap: fn(T) -> Record,
        ) -> Result<(Record, usize), kiyome_codec::Error> {
            kiyome_codec::from_slice_partial_with::<T>(body, budget(body))
                .map(|(v, used)| (wrap(v), used))
        }
        match kind {
            kind::NODE => typed(body, Record::Node),
            kind::JOB => typed(body, Record::Job),
            kind::INDEX => typed(body, Record::Index),
            kind::EVAL => typed(body, Record::Eval),
            kind::ALLOC => typed(body, Record::Alloc),
            kind::JOB_SUMMARY => typed(body, Record::JobSummary),
            kind::JOB_VERSION => typed(body, Record::JobVersion),
            kind::DEPLOYMENT => typed(body, Record::Deployment),
            kind::NODE_POOL => typed(body, Record::NodePool),
            kind::NAMESPACE => typed(body, Record::Namespace),
            kind::SCHEDULER_CONFIG => typed(body, Record::SchedulerConfig),
            kind::JOB_SUBMISSION => typed(body, Record::JobSubmission),
            _ => {
                let (_, used) = kiyome_codec::from_slice_partial_with::<Value>(body, budget(body))?;
                let raw = body.get(..used).unwrap_or_default();
                Ok((Record::Opaque(kind, raw.into()), used))
            }
        }
    }
}

impl Iterator for Records<'_> {
    type Item = Result<Record, SnapshotError>;

    fn next(&mut self) -> Option<Self::Item> {
        let rest = self.input.get(self.offset..).unwrap_or_default();
        let (&kind, body) = rest.split_first()?;
        let item = match Self::decode(kind, body) {
            Ok((rec, used)) => {
                self.offset += 1 + used;
                Ok(rec)
            }
            Err(source) => {
                let err = SnapshotError::Record {
                    record: self.record,
                    kind,
                    offset: self.offset,
                    source,
                };
                // Stop after the first error.
                self.offset = self.input.len();
                Err(err)
            }
        };
        self.record += 1;
        Some(item)
    }
}

fn record<W: Write, T: Serialize>(out: &mut W, kind: u8, value: &T) -> Result<(), SnapshotError> {
    let bytes = kiyome_codec::to_vec(value).map_err(SnapshotError::Encode)?;
    out.write_all(&[kind])?;
    out.write_all(&bytes)?;
    Ok(())
}

fn records<'a, W: Write, T: Serialize + 'a>(
    out: &mut W,
    kind: u8,
    values: impl Iterator<Item = &'a Arc<T>>,
) -> Result<(), SnapshotError> {
    values.into_iter().try_for_each(|v| record(out, kind, &**v))
}

/// Writes `state` as `state.bin` (SNAP-002), for
/// [`StateExt::write_snapshot`](crate::StateExt::write_snapshot).
pub(crate) fn write<W: Write>(state: &State, out: &mut W) -> Result<(), SnapshotError> {
    out.write_all(&[HEADER])?;

    let mut index: Vec<SnapshotIndexEntry> = Table::ALL
        .iter()
        .map(|&t| (t, state.table_index(t)))
        .filter(|&(_, i)| i > 0)
        .map(|(t, value)| SnapshotIndexEntry {
            key: t.name().to_owned(),
            value,
        })
        .chain(
            state
                .other_table_index
                .iter()
                .map(|(key, &value)| SnapshotIndexEntry {
                    key: key.clone(),
                    value,
                }),
        )
        .collect();
    index.sort_by(|a, b| a.key.cmp(&b.key));
    index.iter().try_for_each(|e| record(out, kind::INDEX, e))?;

    records(out, kind::NODE, state.nodes.values())?;
    records(out, kind::NODE_POOL, state.node_pools.values())?;
    records(out, kind::JOB, state.jobs.values())?;
    records(out, kind::EVAL, state.evals.values())?;
    records(out, kind::ALLOC, state.allocs.values())?;
    records(out, kind::JOB_SUMMARY, state.job_summaries.values())?;
    records(out, kind::JOB_VERSION, state.job_versions.values())?;
    records(out, kind::DEPLOYMENT, state.deployments.values())?;
    records(out, kind::NAMESPACE, state.namespaces.values())?;
    records(out, kind::SCHEDULER_CONFIG, state.scheduler_config.iter())?;
    for (kind, raw) in &state.opaque {
        out.write_all(&[*kind])?;
        out.write_all(raw)?;
    }
    // Last, as in the 2.0.7 capture (after record 30).
    records(out, kind::JOB_SUBMISSION, state.job_submissions.values())?;
    Ok(())
}

impl Data {
    /// Records kept as-is because the store does not model their type, in
    /// the order they were restored: `(record type, msgpack bytes)`.
    pub fn opaque_records(&self) -> impl Iterator<Item = (u8, &[u8])> {
        self.opaque.iter().map(|(k, raw)| (*k, &**raw))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: SNAP-001 (restore hardening: two budget units per input byte)
    #[test]
    fn the_budget_is_two_units_per_byte() {
        assert_eq!(budget(&[0; 7]).max_elements, Some(14));
        assert_eq!(budget(&[]).max_elements, Some(0));
    }
}
