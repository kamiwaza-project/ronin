//! Applying entries, halting, and snapshot save/restore (FSM-1, FSM-2,
//! FSM-3). The message types here are made up for the tests; Nomad's come
//! from docs/protocol/snapshot.md.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use kiyome_codec::Value;
use proptest::prelude::*;
use ronin_fsm::{
    Applied, ApplyError, ArchiveStateError, Configuration, Fsm, Message, Registry, Response,
    SnapshotMeta, decode,
};
use ronin_state::{Txn, WatchKey, WatchSet};
use ronin_structs::{Job, Node};

const UPSERT_NODE: u8 = 200;
const UPSERT_JOB: u8 = 201;
const REFUSE: u8 = 202;

fn upsert_node(txn: &mut Txn<'_>, payload: &[u8]) -> Result<Response, ApplyError> {
    let node: Node = decode(UPSERT_NODE, payload)?;
    txn.upsert_node(node);
    Ok(Value::Uint(txn.index()))
}

fn upsert_job(txn: &mut Txn<'_>, payload: &[u8]) -> Result<Response, ApplyError> {
    let job: Job = decode(UPSERT_JOB, payload)?;
    txn.upsert_job(job);
    Ok(Value::Nil)
}

fn refuse(txn: &mut Txn<'_>, _: &[u8]) -> Result<Response, ApplyError> {
    // Writes, then fails: the write must not be committed.
    txn.upsert_node(node("half", "default"));
    Err(ApplyError::Rejected {
        kind: REFUSE,
        reason: "no".into(),
    })
}

fn registry() -> Registry {
    Registry::new()
        .with(UPSERT_NODE, upsert_node)
        .with(UPSERT_JOB, upsert_job)
        .with(REFUSE, refuse)
}

fn node(id: &str, pool: &str) -> Node {
    Node {
        id: id.into(),
        node_pool: pool.into(),
        ..Default::default()
    }
}

fn job(id: &str) -> Job {
    Job {
        namespace: "default".into(),
        id: id.into(),
        ..Default::default()
    }
}

fn msg(kind: u8, payload: &[u8]) -> Message<'_> {
    Message {
        kind,
        ignore_unknown: false,
        payload,
    }
}

fn enc(v: &impl serde::Serialize) -> Vec<u8> {
    kiyome_codec::to_vec(v).unwrap()
}

fn meta(index: u64) -> SnapshotMeta {
    SnapshotMeta::new(1, index, 0, Configuration::default(), 1)
}

// req: FSM-1
#[test]
fn applies_and_commits_at_the_entry_index() {
    let mut fsm = Fsm::new(registry());
    assert!(registry().handles(UPSERT_NODE) && !registry().handles(7));

    let reader = fsm.reader();
    let mut ws = WatchSet::new();
    ws.key(&WatchKey::Node("n1".into()));
    let watch = reader.watch(&ws, 0);

    match fsm.apply(4, msg(UPSERT_NODE, &enc(&node("n1", "default")))) {
        Ok(Applied::Done { response, snapshot }) => {
            assert_eq!(response, Value::Uint(4));
            assert_eq!(snapshot.index(), 4);
            assert!(snapshot.node("n1").is_some());
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(fsm.snapshot().index(), 4);
    // The commit woke the blocking query.
    assert_ready(watch);
}

/// Polls a watch that must already be ready.
fn assert_ready(mut w: ronin_state::Watch) {
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Waker};
    let ready = Pin::new(&mut w)
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_ready();
    assert!(ready);
}

// req: FSM-2
#[test]
fn unknown_ignorable_types_are_skipped() {
    let mut fsm = Fsm::new(registry());
    let skipped = fsm.apply(
        3,
        Message {
            kind: 99,
            ignore_unknown: true,
            payload: b"\xc0",
        },
    );
    assert!(matches!(skipped, Ok(Applied::Skipped)));
    assert_eq!(fsm.snapshot().index(), 0);
    // Skipping does not halt.
    assert!(fsm.apply(4, msg(UPSERT_JOB, &enc(&job("web")))).is_ok());
}

// req: FSM-2
#[test]
fn unknown_types_halt_until_a_restore() {
    let mut fsm = Fsm::new(registry());
    fsm.apply(1, msg(UPSERT_NODE, &enc(&node("n1", "default"))))
        .unwrap();
    let archive = fsm.save(Vec::new(), &meta(1), 0).unwrap();

    let e = fsm.apply(2, msg(99, b"\xc0")).unwrap_err();
    assert_eq!(e.to_string(), "unknown message type 99");
    let e = fsm
        .apply(3, msg(UPSERT_JOB, &enc(&job("web"))))
        .unwrap_err();
    assert_eq!(
        e.to_string(),
        "halted after entry 2 failed: unknown message type 99"
    );
    assert!(fsm.snapshot().job("default", "web").is_none());

    let restored = fsm.restore(archive.as_slice()).unwrap();
    assert_eq!(restored.index, 1);
    assert!(fsm.apply(2, msg(UPSERT_JOB, &enc(&job("web")))).is_ok());
}

// req: FSM-1, FSM-2
#[test]
fn failures_commit_nothing_and_halt() {
    let cases: [(u64, Message<'_>, &str); 3] = [
        (
            1,
            msg(UPSERT_NODE, b"\xa3abc"),
            "message type 200: payload: ",
        ),
        (1, msg(REFUSE, b"\xc0"), "message type 202: no"),
        (
            0,
            msg(UPSERT_NODE, &[]),
            "transaction index 0 is not after the store index 0",
        ),
    ];
    for (index, m, want) in cases {
        let mut fsm = Fsm::new(registry());
        let e = fsm.apply(index, m).unwrap_err();
        assert!(e.to_string().starts_with(want), "{e}");
        assert_eq!(fsm.snapshot().index(), 0);
        assert!(fsm.snapshot().node("half").is_none());
        assert!(matches!(
            fsm.apply(9, msg(UPSERT_JOB, &enc(&job("x")))),
            Err(ApplyError::Halted { .. })
        ));
    }
    let e = Fsm::new(registry())
        .apply(1, msg(UPSERT_NODE, b"\xa3abc"))
        .unwrap_err();
    assert!(std::error::Error::source(&e).is_some());
}

// req: SNAP-001
#[test]
fn a_failed_restore_leaves_the_fsm_unchanged() {
    let mut fsm = Fsm::new(registry());
    fsm.apply(5, msg(UPSERT_NODE, &enc(&node("keep", "default"))))
        .unwrap();

    let e = fsm.restore(&b"not gzip"[..]).unwrap_err();
    assert!(matches!(e, ArchiveStateError::Archive(_)), "{e}");

    // A valid archive whose state.bin is not.
    let bad = ronin_fsm::write_archive(Vec::new(), &meta(9), &[0x80, 0, 0xa1, b'x'], 0).unwrap();
    let e = fsm.restore(bad.as_slice()).unwrap_err();
    assert!(matches!(e, ArchiveStateError::State(_)), "{e}");

    assert_eq!(fsm.snapshot().index(), 5);
    assert!(fsm.snapshot().node("keep").is_some());
}

#[derive(Debug)]
struct FailingWriter;

impl std::io::Write for FailingWriter {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other("disk full"))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// req: SNAP-002
#[test]
fn save_errors_are_reported() {
    let mut fsm = Fsm::new(registry());
    for i in 1..=300u64 {
        fsm.apply(i, msg(UPSERT_NODE, &enc(&node(&format!("node-{i}"), "p"))))
            .unwrap();
    }
    let e = fsm.save(FailingWriter, &meta(300), 0).unwrap_err();
    assert_eq!(e.to_string(), "snapshot archive: disk full");
}

#[derive(Debug, Clone)]
enum Op {
    Node(String, String),
    Job(String),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        ("[a-e]{1,2}", "[xy]").prop_map(|(id, pool)| Op::Node(id, pool)),
        "[a-e]{1,2}".prop_map(Op::Job),
    ]
}

proptest! {
    // req: FSM-3
    #[test]
    fn restore_of_save_is_the_same_state(ops in prop::collection::vec(op(), 0..40)) {
        let mut fsm = Fsm::new(registry());
        for (i, op) in ops.iter().enumerate() {
            let index = i as u64 + 1;
            let m = match op {
                Op::Node(id, pool) => (UPSERT_NODE, enc(&node(id, pool))),
                Op::Job(id) => (UPSERT_JOB, enc(&job(id))),
            };
            fsm.apply(index, msg(m.0, &m.1)).unwrap();
        }
        let index = ops.len() as u64 + 1;
        let archive = fsm.save(Vec::new(), &meta(index), 7).unwrap();

        let mut copy = Fsm::new(registry());
        prop_assert_eq!(copy.restore(archive.as_slice()).unwrap().index, index);
        let (a, b) = (fsm.snapshot(), copy.snapshot());
        prop_assert_eq!(
            a.nodes().map(|n| (&n.id, &n.node_pool)).collect::<Vec<_>>(),
            b.nodes().map(|n| (&n.id, &n.node_pool)).collect::<Vec<_>>()
        );
        prop_assert_eq!(a.jobs().count(), b.jobs().count());
        for n in a.nodes() {
            prop_assert!(b.nodes_by_pool(&n.node_pool).any(|m| m.id == n.id));
        }
        // Saving the copy writes the same archive.
        prop_assert_eq!(copy.save(Vec::new(), &meta(index), 7).unwrap(), archive);
    }
}
