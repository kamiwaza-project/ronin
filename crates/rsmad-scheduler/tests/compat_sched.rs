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

use compat::observe::{GroupCounts, Metrics, Observed, observe_reference, observe_rsmad};
use compat::recording::{Before, Run, load};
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

fn alloc(id: &str, node: &str, desired: &str) -> rsmad_structs::Allocation {
    rsmad_structs::Allocation {
        id: id.into(),
        task_group: "g".into(),
        node_id: node.into(),
        desired_status: desired.into(),
        ..Default::default()
    }
}

fn node(id: &str, name: &str) -> rsmad_structs::Node {
    rsmad_structs::Node {
        id: id.into(),
        name: name.into(),
        ..Default::default()
    }
}

fn counts(placed: u64, stopped: u64, queued: i64) -> GroupCounts {
    GroupCounts {
        placed,
        stopped,
        preempted: 0,
        queued,
    }
}

// req: SCH-004 (same counts of placed and stopped allocations per group)
#[test]
fn reference_placements_and_stops_are_counted() {
    let before = Before {
        nodes: vec![node("i1", "n1"), node("i2", "n2")],
        allocations: vec![
            alloc("a", "i1", "run"),
            alloc("c", "i1", "run"),
            alloc("d", "i1", "stop"),
        ],
        ..Before::default()
    };
    let run = Run {
        evaluation: rsmad_structs::Evaluation {
            queued_allocations: Some(indexmap::IndexMap::from([("g".to_string(), 2)])),
            ..Default::default()
        },
        allocations: vec![
            alloc("a", "i1", "stop"),
            alloc("b", "i2", "run"),
            alloc("c", "i1", "run"),
            alloc("d", "i1", "stop"),
            alloc("e", "i2", "stop"),
        ],
    };
    let obs = observe_reference(&before, &run);
    assert_eq!(obs.groups["g"], counts(1, 1, 2));
    assert_eq!(obs.nodes, ["n2"]);
    assert!(obs.failed.is_empty());
}

// req: SCH-004 (nodes are compared by name: IDs differ between clusters)
#[test]
fn node_ids_become_names() {
    let before = Before {
        nodes: vec![node("<uuid:1>", "n1"), node("<uuid:2>", "n2")],
        ..Before::default()
    };
    let run = Run {
        evaluation: rsmad_structs::Evaluation::default(),
        allocations: vec![
            alloc("x", "<uuid:2>", "run"),
            alloc("y", "<uuid:1>", "run"),
            alloc("z", "unknown", "run"),
        ],
    };
    assert_eq!(
        observe_reference(&before, &run).nodes,
        ["n1", "n2", "unknown"]
    );
}

// req: SCH-004 (rsmad's plan in the same terms)
#[test]
fn rsmad_observes_its_plan() {
    let r = load(&data("binpack.json")).unwrap();
    let step = &r.steps[0];
    let ours = observe_rsmad(step, 1).unwrap();
    assert_eq!(ours.groups["g"], counts(1, 0, 0));
    assert_eq!(ours.nodes, ["n1"]);
    assert_eq!(ours, observe_reference(&step.before, &step.runs[0]));
    let mut odd = step.clone();
    odd.eval_type = "foo".into();
    odd.job.r#type = "foo".into();
    assert!(observe_rsmad(&odd, 1).is_err());
}

// req: SCH-004 (constraint-filtered counts and the other compared metrics)
#[test]
fn failed_groups_keep_the_compared_metrics_only() {
    use rsmad_structs::AllocMetric;
    let base = AllocMetric {
        nodes_evaluated: 3,
        nodes_filtered: 1,
        constraint_filtered: Some(indexmap::IndexMap::from([("k".to_string(), 1)])),
        dimension_exhausted: Some(indexmap::IndexMap::from([("cpu".to_string(), 2)])),
        ..Default::default()
    };
    let noisy = AllocMetric {
        allocation_time: 12_345,
        scores: Some(indexmap::IndexMap::from([("n1.binpack".to_string(), 0.5)])),
        node_pool: "default".into(),
        class_filtered: Some(indexmap::IndexMap::new()),
        ..base.clone()
    };
    assert_eq!(Metrics::of(&base), Metrics::of(&noisy));
    assert_eq!(Metrics::of(&base).constraint_filtered["k"], 1);
    // A failed group in rsmad's run: the full cluster.
    let r = load(&data("binpack.json")).unwrap();
    let mut step = r.steps[0].clone();
    step.job.task_groups.as_mut().unwrap()[0]
        .tasks
        .as_mut()
        .unwrap()[0]
        .resources
        .as_mut()
        .unwrap()
        .cpu = 5000;
    let ours: Observed = observe_rsmad(&step, 1).unwrap();
    assert_eq!(ours.failed["g"].nodes_exhausted, 2);
    assert_eq!(ours.groups["g"], counts(0, 0, 1));
}
