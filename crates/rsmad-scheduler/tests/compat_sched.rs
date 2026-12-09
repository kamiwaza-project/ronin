//! `compat-sched`: recorded scheduler scenarios of the reference binary
//! replayed against rsmad's scheduler (SCH-004, spec 08 §5; scheduler plan
//! M8). The harness lives in `compat/`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod compat;

use std::path::PathBuf;

use compat::recording::load;
use rsmad_scheduler::view::ClusterView;

/// The hand-made recordings that test the harness itself.
fn data(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/compat")
        .join(name)
}

// req: SCH-004 (recordings: the pre-state, the job, the reference's runs)
#[test]
fn a_recording_loads() {
    let r = load(&data("binpack.json")).unwrap();
    assert_eq!(r.scenario, "binpack");
    assert!(r.deterministic);
    assert_eq!(r.runs, 1);
    let step = &r.steps[0];
    assert_eq!(step.name, "register");
    assert_eq!(step.before.nodes.len(), 2);
    assert_eq!(step.before.allocations.len(), 1);
    assert_eq!(step.job.id, "web");
    assert_eq!(step.eval_type, "service");
    assert_eq!(step.runs.len(), 1);
    assert_eq!(step.runs[0].evaluation.status, "complete");
    assert_eq!(step.runs[0].allocations.len(), 2);
}

// req: SCH-004 (a broken recording is reported with its file)
#[test]
fn a_broken_recording_names_its_file() {
    let err = load(&data("missing.json")).unwrap_err();
    assert!(err.contains("missing.json"), "{err}");
    let dir = std::env::temp_dir().join("rsmad-compat-broken");
    std::fs::create_dir_all(&dir).unwrap();
    let bad = dir.join("broken.json");
    std::fs::write(&bad, "{\"scenario\": 1}").unwrap();
    let err = load(&bad).unwrap_err();
    assert!(err.contains("broken.json"), "{err}");
}

// req: SCH-004 (the scheduler runs on the recorded pre-state)
#[test]
fn the_view_holds_the_pre_state() {
    let r = load(&data("binpack.json")).unwrap();
    let step = &r.steps[0];
    let mut stale = step.job.clone();
    stale.task_groups = None;
    let mut before = step.before.clone();
    before.jobs.push(stale);
    let v = before.view(&step.job);
    assert_eq!(v.nodes().count(), 2);
    assert_eq!(v.allocs_by_node("<uuid:1>").count(), 1);
    // The submitted job, not the stored one, is what the view has.
    let job = v.job("default", "web").unwrap();
    assert!(job.task_groups.is_some());
    assert_eq!(v.region(), "global");
}
