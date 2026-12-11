//! Which allocation of a reconnect pair stays (SCH-001, `disconnect.reconcile`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use ronin_scheduler::reconnect::{Keep, keep};
use ronin_structs::go::GoTime;
use ronin_structs::{AllocMetric, Allocation, NodeScoreMeta, TaskState};

fn alloc(node: &str, scores: &[(&str, f64)], started: &[(&str, i64)]) -> Allocation {
    let tasks: IndexMap<String, Option<TaskState>> = started
        .iter()
        .map(|(state, at)| {
            (
                format!("t{at}"),
                Some(TaskState {
                    state: (*state).into(),
                    started_at: GoTime::from_unix(*at, 0),
                    ..Default::default()
                }),
            )
        })
        .collect();
    Allocation {
        node_id: node.into(),
        task_states: Some(tasks),
        metrics: Some(Box::new(AllocMetric {
            score_meta_data: Some(
                scores
                    .iter()
                    .map(|(n, s)| NodeScoreMeta {
                        node_id: (*n).into(),
                        norm_score: *s,
                        ..Default::default()
                    })
                    .collect(),
            ),
            ..Default::default()
        })),
        ..Default::default()
    }
}

// req: SCH-001 (disconnect.reconcile strategies)
#[test]
fn each_strategy_keeps_its_choice() {
    // The original scored 0.5 on its node, the replacement 0.9 on its own.
    // Scores on other nodes come first and point the other way.
    let original = alloc("n1", &[("n2", 0.99), ("n1", 0.5)], &[("running", 100)]);
    let replacement = alloc("n2", &[("n1", 0.1), ("n2", 0.9)], &[("running", 200)]);
    assert_eq!(
        keep(&original, &replacement, "keep_original"),
        Keep::Original
    );
    assert_eq!(
        keep(&original, &replacement, "keep_replacement"),
        Keep::Replacement
    );
    assert_eq!(
        keep(&original, &replacement, "best_score"),
        Keep::Replacement
    );
    assert_eq!(keep(&original, &replacement, ""), Keep::Replacement);
    assert_eq!(keep(&replacement, &original, "best_score"), Keep::Original);
    assert_eq!(
        keep(&original, &replacement, "longest_running"),
        Keep::Original
    );
    assert_eq!(
        keep(&replacement, &original, "longest_running"),
        Keep::Replacement
    );
    // Only running tasks count; the earliest of them is the start.
    let restarted = alloc(
        "n1",
        &[],
        &[("dead", 10), ("running", 300), ("running", 150)],
    );
    assert_eq!(
        keep(&restarted, &replacement, "longest_running"),
        Keep::Original
    );
    let stopped = alloc("n1", &[], &[("dead", 10)]);
    assert_eq!(
        keep(&stopped, &replacement, "longest_running"),
        Keep::Replacement
    );
    assert_eq!(
        keep(&replacement, &stopped, "longest_running"),
        Keep::Original
    );
    // Equal start: the original stays.
    let same = alloc("n2", &[], &[("running", 100)]);
    assert_eq!(keep(&original, &same, "longest_running"), Keep::Original);
}

// req: SCH-001 (no score: the original stays)
#[test]
fn missing_scores_keep_the_original() {
    let scored = alloc("n1", &[("n1", 0.5)], &[]);
    let unscored = alloc("n2", &[("n1", 0.9)], &[]);
    assert_eq!(keep(&scored, &unscored, "best_score"), Keep::Original);
    assert_eq!(keep(&unscored, &scored, "best_score"), Keep::Original);
    let mut bare = Allocation::default();
    assert_eq!(keep(&bare, &scored, "best_score"), Keep::Original);
    bare.metrics = Some(Box::default());
    assert_eq!(keep(&scored, &bare, "best_score"), Keep::Original);
    // Equal scores: the original.
    let tie = alloc("n2", &[("n2", 0.5)], &[]);
    assert_eq!(keep(&scored, &tie, "best_score"), Keep::Original);
    assert_eq!(keep(&tie, &scored, "best_score"), Keep::Original);
    // Neither running: the original.
    assert_eq!(keep(&scored, &tie, "longest_running"), Keep::Original);
}
