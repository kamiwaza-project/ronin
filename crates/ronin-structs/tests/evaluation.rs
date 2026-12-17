//! An evaluation's JSON leaves out its unset `omitempty` fields (schema
//! overlay `docs/protocol/schema/nomad-2.0.7.toml`; recorded scenario
//! `events.toml`, step `from-register`; jobs HTTP API plan Q113, Task 89).

#![allow(clippy::unwrap_used)] // test-only

use indexmap::IndexMap;
use ronin_structs::{Evaluation, PlanAnnotations};

fn pending() -> Evaluation {
    Evaluation {
        id: "e1".into(),
        namespace: "default".into(),
        job_id: "cf".into(),
        status: "pending".into(),
        triggered_by: "job-register".into(),
        ..Evaluation::default()
    }
}

// req: API-007 (a pending evaluation, as the event stream and the reads
// carry it, has no `SnapshotIndex`, `PlanAnnotations` or
// `QueuedAllocations`, as recorded)
#[test]
fn a_pending_evaluation_leaves_out_its_unset_fields() {
    let json = serde_json::to_value(pending()).unwrap();
    for key in ["SnapshotIndex", "PlanAnnotations", "QueuedAllocations"] {
        assert!(json.get(key).is_none(), "{key} in {json}");
    }
    assert_eq!(json["Status"], "pending");
}

// req: API-007 (a completed evaluation carries them once set, as recorded)
#[test]
fn a_completed_evaluation_has_them() {
    let done = Evaluation {
        status: "complete".into(),
        snapshot_index: 3,
        plan_annotations: Some(Box::new(PlanAnnotations {
            desired_tg_updates: Some(IndexMap::new()),
            preempted_allocs: None,
        })),
        queued_allocations: Some(IndexMap::from([("g".to_owned(), 1)])),
        ..pending()
    };
    let json = serde_json::to_value(done).unwrap();
    assert_eq!(json["SnapshotIndex"], 3);
    assert_eq!(
        json["PlanAnnotations"]["DesiredTGUpdates"],
        serde_json::json!({})
    );
    assert_eq!(json["QueuedAllocations"]["g"], 1);
}
