//! Blocked evaluations: unblocking by class, missed unblocks, one per job
//! (spec 05 §3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;
use std::sync::Arc;

use indexmap::IndexMap;
use proptest::prelude::*;
use ronin_server::{BlockedEvals, BlockedStats};
use ronin_structs::Evaluation;

fn tracker() -> BlockedEvals {
    let mut b = BlockedEvals::new();
    b.set_enabled(true);
    b
}

fn blocked(id: &str, job: &str, snapshot: u64, classes: &[(&str, bool)]) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: "default".into(),
        job_id: job.into(),
        status: "blocked".into(),
        snapshot_index: snapshot,
        class_eligibility: Some(
            classes
                .iter()
                .map(|(c, e)| ((*c).to_owned(), *e))
                .collect::<IndexMap<_, _>>(),
        ),
        ..Default::default()
    }
}

fn escaped(id: &str, job: &str, snapshot: u64) -> Evaluation {
    Evaluation {
        escaped_computed_class: true,
        ..blocked(id, job, snapshot, &[("a", false)])
    }
}

fn ids(evals: &[Arc<Evaluation>]) -> Vec<&str> {
    let mut v: Vec<&str> = evals.iter().map(|e| e.id.as_str()).collect();
    v.sort_unstable();
    v
}

// req: spec 05 §3 (blocked evals)
#[test]
fn a_disabled_tracker_ignores_everything() {
    let mut b = BlockedEvals::new();
    assert!(!b.enabled());
    assert!(b.block(blocked("e", "web", 1, &[])).is_none());
    assert_eq!(b.unblock("a", 5), []);
    assert_eq!(b.stats(), BlockedStats::default());
    // A change seen while disabled is not remembered.
    b.set_enabled(true);
    assert!(b.enabled());
    assert!(b.block(blocked("e", "web", 1, &[])).is_none());
}

// req: spec 05 §3 (unblock on node update / capacity change)
#[test]
fn a_class_change_releases_the_evaluations_that_can_use_it() {
    let mut b = tracker();
    b.block(blocked("eligible", "j1", 1, &[("a", true), ("b", false)]));
    b.block(blocked("ineligible", "j2", 1, &[("a", false)]));
    b.block(blocked("unseen", "j3", 1, &[("b", true)]));
    b.block(Evaluation {
        class_eligibility: None,
        ..blocked("no-classes", "j4", 1, &[])
    });
    b.block(escaped("escaped", "j5", 1));
    assert_eq!(
        b.stats(),
        BlockedStats {
            total_blocked: 5,
            total_escaped: 1,
            total_duplicates: 0,
        }
    );

    assert_eq!(
        ids(&b.unblock("a", 2)),
        ["eligible", "escaped", "no-classes", "unseen"]
    );
    assert_eq!(b.stats().total_blocked, 1);
    assert_eq!(b.unblock("a", 3), []);
    assert_eq!(ids(&b.unblock("c", 4)), ["ineligible"]);
}

// req: spec 05 §3 (no lost unblock)
#[test]
fn a_change_after_the_snapshot_releases_on_block() {
    let mut b = tracker();
    assert_eq!(b.unblock("a", 10), []);

    // Computed before the change: released right away.
    let e = b.block(blocked("old", "j1", 9, &[("a", true)])).unwrap();
    assert_eq!(e.id, "old");
    let e = b.block(escaped("esc", "j2", 9)).unwrap();
    assert_eq!(e.id, "esc");
    // Computed after it, or not interested: tracked.
    assert!(b.block(blocked("new", "j3", 10, &[("a", true)])).is_none());
    assert!(
        b.block(blocked("not-a", "j4", 3, &[("a", false)]))
            .is_none()
    );
    assert!(b.block(escaped("esc-new", "j5", 10)).is_none());
    assert_eq!(b.stats().total_blocked, 3);

    // A lower index later does not move the class back.
    b.unblock("a", 4);
    assert!(b.block(blocked("mid", "j6", 9, &[("b", false)])).is_some());
}

// req: spec 05 §3 (dedupe per job)
#[test]
fn one_blocked_evaluation_per_job() {
    let mut b = tracker();
    b.block(blocked("first", "web", 5, &[]));
    // Newer snapshot replaces.
    b.block(blocked("second", "web", 7, &[]));
    // Older snapshot is the duplicate itself.
    b.block(blocked("stale", "web", 6, &[]));
    // A tie goes to the later one.
    b.block(blocked("third", "web", 7, &[]));
    // Another namespace is another job.
    b.block(Evaluation {
        namespace: "other".into(),
        ..blocked("other", "web", 1, &[])
    });

    assert_eq!(b.get("default", "web").unwrap().id, "third");
    assert_eq!(ids(&b.take_duplicates()), ["first", "second", "stale"]);
    assert_eq!(b.take_duplicates(), []);
    assert_eq!(b.stats().total_blocked, 2);

    assert_eq!(b.untrack("default", "web").unwrap().id, "third");
    assert!(b.untrack("default", "web").is_none());
    assert!(b.get("default", "web").is_none());
    assert_eq!(b.get("other", "web").unwrap().id, "other");
}

// req: spec 05 §3 (dedupe per job); review: replayed block
#[test]
fn blocking_the_same_evaluation_again_is_not_a_duplicate() {
    let mut b = tracker();
    let e = blocked("e", "web", 5, &[("a", true)]);
    assert!(b.block(e.clone()).is_none());
    assert!(b.block(e.clone()).is_none());
    assert_eq!(b.take_duplicates(), []);
    assert_eq!(b.get("default", "web").unwrap().id, "e");

    // Released, then replayed: handed back again, nothing to cancel.
    assert_eq!(ids(&b.unblock("a", 9)), ["e"]);
    assert!(b.block(e).is_some());
    assert_eq!(b.take_duplicates(), []);
    assert_eq!(b.stats().total_blocked, 0);
}

// req: spec 05 §3 (dedupe per job)
#[test]
fn a_released_evaluation_supersedes_an_older_blocked_one() {
    let mut b = tracker();
    b.block(blocked("old", "web", 2, &[("a", false)]));
    b.unblock("a", 5);
    // `old` ignores class a; `new` wants it and missed the change.
    assert!(b.get("default", "web").is_some());
    let released = b.block(blocked("new", "web", 4, &[("a", true)])).unwrap();
    assert_eq!(released.id, "new");
    assert!(b.get("default", "web").is_none());
    assert_eq!(ids(&b.take_duplicates()), ["old"]);

    // A newer blocked one is kept.
    b.block(blocked("newest", "web", 9, &[("a", false)]));
    assert!(
        b.block(blocked("older", "web", 4, &[("a", true)]))
            .is_some()
    );
    assert_eq!(b.get("default", "web").unwrap().id, "newest");
    assert_eq!(b.take_duplicates(), []);
}

// req: spec 05 §3 (blocked evals); review: late unblock
#[test]
fn a_change_the_evaluation_already_saw_does_not_release_it() {
    let mut b = tracker();
    b.block(blocked("e", "web", 100, &[("a", true)]));
    b.block(escaped("x", "esc", 100));
    assert_eq!(b.unblock("a", 50), []);
    assert_eq!(b.unblock("a", 100), []);
    assert_eq!(ids(&b.unblock("a", 101)), ["e", "x"]);
}

// req: spec 05 §3 (blocked evals)
#[test]
fn disabling_drops_everything() {
    let mut b = tracker();
    b.unblock("a", 10);
    b.block(blocked("e", "web", 10, &[]));
    b.block(blocked("f", "web", 11, &[]));
    b.set_enabled(false);
    b.set_enabled(true);
    assert_eq!(b.stats(), BlockedStats::default());
    assert_eq!(b.take_duplicates(), []);
    // The class history is gone too: the new leader starts from its state.
    assert!(b.block(blocked("g", "web", 1, &[("a", true)])).is_none());
}

#[derive(Debug, Clone)]
enum Op {
    /// `(job, snapshot lag, eligibility per class a/b/c, escaped)`
    Block(u8, u64, [Option<bool>; 3], bool),
    Unblock(usize),
}

const CLASSES: [&str; 3] = ["a", "b", "c"];

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (
            0u8..4,
            0u64..4,
            [
                any::<Option<bool>>(),
                any::<Option<bool>>(),
                any::<Option<bool>>()
            ],
            prop::bool::weighted(0.2)
        )
            .prop_map(|(j, lag, elig, esc)| Op::Block(j, lag, elig, esc)),
        (0usize..3).prop_map(Op::Unblock),
    ]
}

fn wants(e: &Evaluation, class: &str) -> bool {
    e.escaped_computed_class
        || e.class_eligibility
            .as_ref()
            .and_then(|m| m.get(class))
            .is_none_or(|&x| x)
}

proptest! {
    // req: spec 05 §3 (property: no lost unblock)
    #[test]
    fn no_unblock_is_lost(ops in prop::collection::vec(op(), 0..60)) {
        let mut b = tracker();
        let mut index = 0u64;
        let mut changed: BTreeMap<&str, u64> = BTreeMap::new();
        let mut n = 0;
        for op in ops {
            match op {
                Op::Block(job, lag, elig, esc) => {
                    n += 1;
                    let classes: Vec<(&str, bool)> = CLASSES
                        .iter()
                        .zip(elig)
                        .filter_map(|(c, e)| e.map(|e| (*c, e)))
                        .collect();
                    let mut e = blocked(&format!("e{n}"), &format!("j{job}"), index.saturating_sub(lag), &classes);
                    e.escaped_computed_class = esc;
                    if let Some(released) = b.block(e.clone()) {
                        // Released only for a real change after its snapshot.
                        prop_assert!(changed.iter().any(|(c, &i)| i > e.snapshot_index && wants(&e, c)));
                        prop_assert_eq!(released.id.as_str(), e.id.as_str());
                    }
                }
                Op::Unblock(c) => {
                    index += 1;
                    changed.insert(CLASSES[c], index);
                    for e in b.unblock(CLASSES[c], index) {
                        prop_assert!(wants(&e, CLASSES[c]));
                    }
                }
            }
            // Every tracked evaluation has seen every change it wants.
            for j in 0..4 {
                if let Some(e) = b.get("default", &format!("j{j}")) {
                    for (c, &i) in &changed {
                        prop_assert!(
                            i <= e.snapshot_index || !wants(e, c),
                            "{} missed class {} at {}", e.id, c, i
                        );
                    }
                }
            }
        }
    }
}
