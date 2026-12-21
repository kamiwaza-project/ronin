//! Watch sets: blocking queries wake on a change to what they read, never
//! miss one, and are not woken by unrelated writes (STS-3, BQ-1).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Wake, Waker};

use proptest::prelude::*;
use ronin_state::{Snapshot, StateStore, Table, Watch, WatchKey, WatchSet};
use ronin_structs::{Allocation, Evaluation, Job, Node};

/// Counts wakeups.
#[derive(Default)]
struct Counter(AtomicUsize);

impl Wake for Counter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn poll(w: &mut Watch, waker: &Waker) -> bool {
    Pin::new(w).poll(&mut Context::from_waker(waker)).is_ready()
}

fn ready(w: &mut Watch) -> bool {
    poll(w, Waker::noop())
}

fn job(id: &str) -> Job {
    Job {
        namespace: "default".into(),
        id: id.into(),
        ..Default::default()
    }
}

fn set(keys: &[WatchKey], tables: &[Table]) -> WatchSet {
    let mut ws = WatchSet::new();
    for k in keys {
        ws.key(k);
    }
    for &t in tables {
        ws.table(t);
    }
    ws
}

fn job_key(id: &str) -> WatchKey {
    WatchKey::Job("default".into(), id.into())
}

/// Finds a job id whose key does not share a bucket with `other`.
fn job_id_apart_from(other: &WatchKey) -> String {
    (0..100)
        .map(|i| format!("job-{i}"))
        .find(|id| job_key(id).bucket() != other.bucket())
        .unwrap()
}

// req: STS-3, BQ-1
#[test]
fn a_commit_wakes_watchers_of_what_changed() {
    let mut store = StateStore::new();
    let reader = store.reader();
    let snap = reader.snapshot();
    let ws = set(&[job_key("web")], &[]);
    let mut w = reader.watch(&ws, snap.index());

    let counter = Arc::new(Counter::default());
    let waker = Waker::from(Arc::clone(&counter));
    assert!(!poll(&mut w, &waker));
    // Polling again replaces the waker; the newest one is woken.
    assert!(!poll(&mut w, &waker));

    let mut txn = store.txn(1).unwrap();
    txn.upsert_job(job("web"));
    assert_eq!(counter.0.load(Ordering::SeqCst), 0, "woken before commit");
    let _ = txn.commit();

    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    assert!(poll(&mut w, &waker));
    // A woken query finds the change.
    assert!(ws.changed_after(&reader.snapshot(), snap.index()));
    assert!(set(&[job_key("web")], &[]).changed_after(&reader.snapshot(), 0));
}

// req: STS-3
#[test]
fn unrelated_writes_and_discarded_txns_do_not_wake() {
    let mut store = StateStore::new();
    let reader = store.reader();
    let web = job_key("web");
    let other = job_id_apart_from(&web);
    let mut w = reader.watch(&set(&[web], &[]), 0);

    {
        let mut txn = store.txn(1).unwrap();
        txn.upsert_job(job("web"));
        // Dropped: discarded, nobody is woken.
    }
    assert!(!ready(&mut w));

    let mut txn = store.txn(1).unwrap();
    txn.upsert_job(job(&other));
    txn.upsert_node(Node {
        id: "n1".into(),
        ..Default::default()
    });
    // Deleting something missing is no change.
    assert!(txn.delete_job("default", "web").is_none());
    let _ = txn.commit();
    assert!(!ready(&mut w));
}

// req: STS-3, BQ-1
#[test]
fn a_change_between_query_and_watch_is_not_missed() {
    let mut store = StateStore::new();
    let reader = store.reader();
    let snap = reader.snapshot();
    // The query ran on `snap`; then a write lands before it starts waiting.
    let mut txn = store.txn(1).unwrap();
    txn.upsert_alloc(Allocation {
        id: "a1".into(),
        node_id: "n1".into(),
        ..Default::default()
    });
    let _ = txn.commit();

    let mut w = reader.watch(
        &set(&[WatchKey::AllocsByNode("n1".into())], &[]),
        snap.index(),
    );
    assert!(ready(&mut w));
    // Watching from the new index waits again.
    let mut w = reader.watch(&set(&[WatchKey::AllocsByNode("n1".into())], &[]), 1);
    assert!(!ready(&mut w));
}

// req: STS-3
#[test]
fn table_watches_see_every_change_to_the_table() {
    let mut store = StateStore::new();
    let reader = store.reader();
    let mut evals = reader.watch(&set(&[], &[Table::Evals]), 0);
    let mut allocs = reader.watch(&set(&[], &[Table::Allocs]), 0);
    let mut restored = reader.watch(&set(&[], &[Table::Deployment]), 0);

    let mut txn = store.txn(5).unwrap();
    txn.upsert_eval(Evaluation {
        id: "e1".into(),
        ..Default::default()
    });
    txn.set_table_index(Table::Deployment, 3);
    let _ = txn.commit();

    assert!(ready(&mut evals));
    assert!(ready(&mut restored));
    assert!(!ready(&mut allocs));
}

// req: STS-4 (a write can move a table's index without writing an object
// in it, and wakes the table's watchers: a summary reconcile without
// jobs, plan Q127)
#[test]
fn touch_table_moves_its_index_alone() {
    let mut store = StateStore::new();
    let reader = store.reader();
    let mut summaries = reader.watch(&set(&[], &[Table::JobSummary]), 0);
    let mut jobs = reader.watch(&set(&[], &[Table::Jobs]), 0);
    let mut txn = store.txn(4).unwrap();
    txn.touch_table(Table::JobSummary);
    let snap = txn.commit();
    assert_eq!(snap.table_index(Table::JobSummary), 4);
    assert_eq!(snap.table_index(Table::Jobs), 0);
    assert!(ready(&mut summaries));
    assert!(!ready(&mut jobs));
}

// req: STS-3
#[test]
fn an_empty_set_waits_until_the_callers_timeout() {
    let mut store = StateStore::new();
    let reader = store.reader();
    let ws = WatchSet::new();
    assert!(ws.is_empty());
    let mut w = reader.watch(&ws, 0);
    let mut txn = store.txn(1).unwrap();
    txn.upsert_job(job("web"));
    let _ = txn.commit();
    assert!(!ready(&mut w));
}

// req: STS-3
#[test]
fn many_waiters_on_one_key_all_wake() {
    let mut store = StateStore::new();
    let reader = store.reader();
    let ws = set(&[WatchKey::Node("n1".into())], &[]);
    let mut watches: Vec<Watch> = (0..10).map(|_| reader.watch(&ws, 0)).collect();
    // Some waiters give up (timeout) before the change.
    watches.truncate(6);
    let mut txn = store.txn(1).unwrap();
    txn.upsert_node(Node {
        id: "n1".into(),
        ..Default::default()
    });
    let _ = txn.commit();
    assert!(watches.iter_mut().all(ready));
}

/// Runs a future to completion on this thread; a wait past 30 s fails the
/// test instead of hanging it.
fn block_on(mut f: Watch) {
    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !poll(&mut f, &waker) {
        assert!(std::time::Instant::now() < deadline, "watch never woke");
        std::thread::park_timeout(std::time::Duration::from_millis(100));
    }
}

// req: STS-3, BQ-1
#[test]
fn a_blocking_query_on_another_thread_wakes_on_commit() {
    let mut store = StateStore::new();
    let reader = store.reader();
    let query = std::thread::spawn(move || {
        // A blocking query for job "web" with ?index=0: loop until the result
        // index is above 0.
        loop {
            let snap = reader.snapshot();
            if let Some(job) = snap.job("default", "web") {
                return (snap.table_index(Table::Jobs), job.id.clone());
            }
            block_on(reader.watch(&set(&[job_key("web")], &[]), snap.index()));
        }
    });
    for i in 1..=20 {
        let mut txn = store.txn(i).unwrap();
        txn.upsert_node(Node {
            id: format!("n{i}"),
            ..Default::default()
        });
        let _ = txn.commit();
    }
    let mut txn = store.txn(21).unwrap();
    txn.upsert_job(job("web"));
    let _ = txn.commit();
    assert_eq!(query.join().unwrap(), (21, "web".to_owned()));
}

// req: STS-3, BQ-1
#[test]
fn a_commit_between_load_and_register_wakes_the_watch() {
    const COMMITS: u64 = 100_000;
    const READERS: usize = 4;
    let mut store = StateStore::new();
    let reader = store.reader();
    let jobs = set(&[], &[Table::Jobs]);
    // The last index whose commit has returned (published and fired).
    let done = AtomicU64::new(0);
    std::thread::scope(|scope| {
        for _ in 0..READERS {
            scope.spawn(|| {
                loop {
                    let s = reader.snapshot();
                    if s.index() == COMMITS {
                        break;
                    }
                    let mut w = reader.watch(&jobs, s.index());
                    while done.load(Ordering::SeqCst) <= s.index() {
                        std::hint::spin_loop();
                    }
                    // Either the watch read the next commit's state or that
                    // commit's fire found it registered.
                    assert!(ready(&mut w), "lost the wakeup after {}", s.index());
                }
            });
        }
        for i in 1..=COMMITS {
            let mut txn = store.txn(i).unwrap();
            txn.touch_table(Table::Jobs);
            let _ = txn.commit();
            done.store(i, Ordering::SeqCst);
        }
    });
}

// req: STS-3, SNAP-001 (a query that saw index 100 and waits after a
// restore to 50 must re-run: what it saw is gone)
#[test]
fn a_watch_from_before_a_backwards_restore_is_ready() {
    let mut store = StateStore::new();
    let reader = store.reader();
    for i in 1..=100 {
        let mut txn = store.txn(i).unwrap();
        txn.touch_table(Table::Jobs);
        let _ = txn.commit();
    }
    let _ = store.restore(50, &[0x80]).unwrap();
    let mut w = reader.watch(&set(&[], &[Table::Jobs]), 100);
    assert!(ready(&mut w));
}

// req: STS-3, BQ-1 (no waiter is woken without a change)
#[test]
fn a_woken_watch_sees_the_change() {
    const COMMITS: u64 = 20_000;
    const WAITERS: usize = 4;
    let mut store = StateStore::new();
    let reader = store.reader();
    let jobs = set(&[], &[Table::Jobs]);
    std::thread::scope(|scope| {
        for _ in 0..WAITERS {
            scope.spawn(|| {
                loop {
                    let seen = reader.snapshot().index();
                    if seen == COMMITS {
                        break;
                    }
                    block_on(reader.watch(&jobs, seen));
                    assert!(
                        jobs.changed_after(&reader.snapshot(), seen),
                        "woken at {seen} without a change"
                    );
                }
            });
        }
        for i in 1..=COMMITS {
            let mut txn = store.txn(i).unwrap();
            txn.touch_table(Table::Jobs);
            let _ = txn.commit();
        }
    });
}

// --- no lost wakeups, by property ---

const IDS: [&str; 3] = ["a", "b", "c"];

#[derive(Debug, Clone)]
enum Op {
    Alloc { id: usize, node: usize, job: usize },
    DeleteAlloc(usize),
    Node { id: usize, pool: usize },
    DeleteNode(usize),
    Eval { id: usize, job: usize },
    DeleteEval(usize),
}

fn op() -> impl Strategy<Value = Op> {
    let i = || 0..IDS.len();
    prop_oneof![
        (i(), i(), i()).prop_map(|(id, node, job)| Op::Alloc { id, node, job }),
        i().prop_map(Op::DeleteAlloc),
        (i(), i()).prop_map(|(id, pool)| Op::Node { id, pool }),
        i().prop_map(Op::DeleteNode),
        (i(), i()).prop_map(|(id, job)| Op::Eval { id, job }),
        i().prop_map(Op::DeleteEval),
    ]
}

/// Every key the ops can affect, with the query it stands for.
fn keys() -> Vec<WatchKey> {
    let mut out = Vec::new();
    for x in IDS {
        let x = x.to_owned();
        out.extend([
            WatchKey::Alloc(x.clone()),
            WatchKey::AllocsByNode(x.clone()),
            WatchKey::AllocsByJob("default".into(), x.clone()),
            WatchKey::Node(x.clone()),
            WatchKey::NodesByPool(x.clone()),
            WatchKey::Eval(x.clone()),
            WatchKey::EvalsByJob("default".into(), x),
        ]);
    }
    out
}

/// The query result for `key`, as object pointers (a replaced object is a
/// change even when equal).
fn query(s: &Snapshot, key: &WatchKey) -> Vec<usize> {
    fn ptrs<'a, T: 'a>(it: impl Iterator<Item = &'a Arc<T>>) -> Vec<usize> {
        it.map(|a| Arc::as_ptr(a) as usize).collect()
    }
    match key {
        WatchKey::Alloc(id) => ptrs(s.alloc(id).into_iter()),
        WatchKey::AllocsByNode(n) => ptrs(s.allocs_by_node(n)),
        WatchKey::AllocsByJob(ns, j) => ptrs(s.allocs_by_job(ns, j)),
        WatchKey::Node(id) => ptrs(s.node(id).into_iter()),
        WatchKey::NodesByPool(p) => ptrs(s.nodes_by_pool(p)),
        WatchKey::Eval(id) => ptrs(s.eval(id).into_iter()),
        WatchKey::EvalsByJob(ns, j) => ptrs(s.evals_by_job(ns, j)),
        _ => unreachable!(),
    }
}

proptest! {
    // req: STS-3
    #[test]
    fn every_change_wakes_its_watchers(
        txns in prop::collection::vec(prop::collection::vec(op(), 0..6), 1..12)
    ) {
        let mut store = StateStore::new();
        let reader = store.reader();
        let keys = keys();
        for (n, ops) in txns.into_iter().enumerate() {
            let before = reader.snapshot();
            let mut watches: Vec<Watch> = keys
                .iter()
                .map(|k| reader.watch(&set(std::slice::from_ref(k), &[]), before.index()))
                .collect();
            let mut txn = store.txn(n as u64 + 1).unwrap();
            for op in ops {
                let s = |i: usize| IDS[i].to_owned();
                match op {
                    Op::Alloc { id, node, job } => txn.upsert_alloc(Allocation {
                        id: s(id), namespace: "default".into(), node_id: s(node), job_id: s(job),
                        ..Default::default()
                    }),
                    Op::DeleteAlloc(id) => { let _ = txn.delete_alloc(IDS[id]); }
                    Op::Node { id, pool } => txn.upsert_node(Node {
                        id: s(id), node_pool: s(pool), ..Default::default()
                    }),
                    Op::DeleteNode(id) => { let _ = txn.delete_node(IDS[id]); }
                    Op::Eval { id, job } => txn.upsert_eval(Evaluation {
                        id: s(id), namespace: "default".into(), job_id: s(job),
                        ..Default::default()
                    }),
                    Op::DeleteEval(id) => { let _ = txn.delete_eval(IDS[id]); }
                }
            }
            let after = txn.commit();
            for (k, w) in keys.iter().zip(watches.iter_mut()) {
                if query(&before, k) != query(&after, k) {
                    prop_assert!(ready(w), "change to {:?} did not wake its watcher", k);
                    prop_assert!(set(std::slice::from_ref(k), &[]).changed_after(&after, before.index()));
                }
            }
        }
    }
}

// req: STS-3
#[test]
fn buckets_are_stable_and_in_range() {
    let k = job_key("web");
    assert_eq!(k.bucket(), k.clone().bucket());
    let buckets: std::collections::BTreeSet<u16> = (0..64)
        .map(|i| WatchKey::Alloc(format!("alloc-{i}")).bucket())
        .collect();
    assert!(buckets.iter().all(|&b| b < ronin_state::KEY_BUCKETS));
    // Keys spread over buckets.
    assert!(buckets.len() > 32, "{buckets:?}");
}

// req: STS-3
#[test]
fn watches_that_went_away_are_swept() {
    let mut store = StateStore::new();
    let reader = store.reader();
    let ws = set(&[], &[Table::Allocs]);
    for _ in 0..100 {
        // A query that timed out: its watch is dropped unfired.
        drop(reader.watch(&ws, 0));
    }
    let pending = reader.watch_registrations();
    assert!(pending < 100, "{pending} registrations kept");
    let mut live = reader.watch(&ws, 0);
    let mut txn = store.txn(1).unwrap();
    txn.upsert_alloc(Allocation {
        id: "a1".into(),
        ..Default::default()
    });
    let _ = txn.commit();
    assert!(ready(&mut live));
    assert_eq!(reader.watch_registrations(), 0);
}
