//! Job validation (JS-004; recorded scenario `jobs.toml`, step
//! `register-invalid`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::assert_is_empty
)] // test-only

use ronin_jobspec::canonical::canonicalize;
use ronin_jobspec::validate::{INVALID_TYPE, validate, warnings};
use serde_json::{Value, json};

fn problems(raw: &Value) -> Vec<String> {
    validate(&canonicalize(raw, "global").unwrap())
}

// req: JS-004 (the recorded invalid job: only its missing groups)
#[test]
fn a_job_without_groups_is_invalid() {
    let raw = json!({"ID": "fixture-invalid", "Type": "service", "TaskGroups": []});
    assert_eq!(problems(&raw), ["Missing job task groups"]);
    assert_eq!(problems(&json!({"ID": "x"})), ["Missing job task groups"]);
}

fn valid() -> Value {
    json!({"ID": "v", "Type": "batch", "TaskGroups": [{"Name": "g", "Tasks": [{"Name": "t"}]}]})
}

// req: JS-004 (a job type no scheduler runs)
#[test]
fn an_unknown_type_is_invalid() {
    let mut raw = valid();
    raw["Type"] = json!("cron");
    assert_eq!(problems(&raw), [format!("{INVALID_TYPE}: cron")]);
}

// req: JS-004 (a valid job has no problems)
#[test]
fn a_valid_job_has_no_errors() {
    assert!(problems(&valid()).is_empty());
    for kind in ["service", "system", "sysbatch"] {
        let mut raw = valid();
        raw["Type"] = json!(kind);
        assert!(problems(&raw).is_empty(), "{kind}");
    }
}

// req: JS-004 (problems are reported together)
#[test]
fn problems_are_listed_together() {
    assert_eq!(
        problems(&json!({"Type": "cron"})),
        [
            "Missing job ID".to_string(),
            "Missing job task groups".to_string(),
            format!("{INVALID_TYPE}: cron"),
        ]
    );
}

fn warned(raw: &Value) -> Vec<String> {
    warnings(&canonicalize(raw, "global").unwrap())
}

// req: JS-004 (a task with services and no shutdown_delay is warned about,
// as recorded: `search` step `runner`)
#[test]
fn a_task_service_without_a_shutdown_delay_warns() {
    let mut raw = valid();
    raw["TaskGroups"][0]["Tasks"][0]["Services"] = json!([{"Name": "svc", "Provider": "nomad"}]);
    assert_eq!(
        warned(&raw),
        ["task \"t\" in group \"g\" defines services, but has no shutdown_delay set"]
    );
    // A shutdown delay silences it.
    raw["TaskGroups"][0]["Tasks"][0]["ShutdownDelay"] = json!(5_000_000_000_i64);
    assert!(warned(&raw).is_empty());
}

// req: JS-004 (an explicit task `ShutdownDelay` of 0 counts as unset:
// observed on the 2.0.7 reference, docs/protocol/http-api.md "Search")
#[test]
fn a_zero_task_shutdown_delay_warns() {
    let mut raw = valid();
    raw["TaskGroups"][0]["Tasks"][0]["Services"] = json!([{"Name": "svc", "Provider": "nomad"}]);
    raw["TaskGroups"][0]["Tasks"][0]["ShutdownDelay"] = json!(0);
    assert_eq!(
        warned(&raw),
        ["task \"t\" in group \"g\" defines services, but has no shutdown_delay set"]
    );
}

const GROUP_ITEM: &str = "group \"g\" defines services, but neither the group nor any of its tasks have shutdown_delay set";

fn group_service() -> Value {
    let mut raw = valid();
    raw["TaskGroups"][0]["Services"] = json!([{"Name": "svc", "Provider": "nomad"}]);
    raw
}

// req: JS-004 (a group with services and an unset or zero group
// `ShutdownDelay` warns: observed on the 2.0.7 reference,
// docs/protocol/http-api.md "Search")
#[test]
fn a_group_service_without_a_shutdown_delay_warns() {
    let mut raw = group_service();
    assert_eq!(warned(&raw), [GROUP_ITEM]);
    raw["TaskGroups"][0]["ShutdownDelay"] = json!(0);
    assert_eq!(warned(&raw), [GROUP_ITEM]);
}

// req: JS-004 (a group `ShutdownDelay` above 0 silences the group item:
// observed with 1s on the 2.0.7 reference)
#[test]
fn a_group_shutdown_delay_silences_the_group_item() {
    let mut raw = group_service();
    raw["TaskGroups"][0]["ShutdownDelay"] = json!(1_000_000_000_i64);
    assert!(warned(&raw).is_empty());
}

// req: JS-004 (a task's `ShutdownDelay` silences the group item:
// provisional, plan Q142, read from the item's wording)
#[test]
fn a_task_shutdown_delay_silences_the_group_item() {
    let mut raw = group_service();
    raw["TaskGroups"][0]["Tasks"] = json!([
        {"Name": "t"},
        {"Name": "u", "ShutdownDelay": 1_000_000_000_i64},
    ]);
    assert!(warned(&raw).is_empty());
}

// req: JS-004 (task and group services: the task items first, then the
// group item; observed on the 2.0.7 reference)
#[test]
fn the_task_items_come_before_the_group_item() {
    let mut raw = group_service();
    raw["TaskGroups"][0]["Tasks"][0]["Services"] = json!([{"Name": "ts", "Provider": "nomad"}]);
    assert_eq!(
        warned(&raw),
        [
            "task \"t\" in group \"g\" defines services, but has no shutdown_delay set",
            GROUP_ITEM,
        ]
    );
}

// req: JS-004 (no services or an empty list of them: no warning)
#[test]
fn other_jobs_get_no_warning() {
    assert!(warned(&valid()).is_empty());
    let mut raw = valid();
    raw["TaskGroups"][0]["Tasks"][0]["Services"] = json!([]);
    assert!(warned(&raw).is_empty());
    let mut raw = valid();
    raw["TaskGroups"][0]["Services"] = json!([]);
    assert!(warned(&raw).is_empty());
    assert!(warned(&json!({"ID": "x"})).is_empty());
}

// req: JS-004 (each task is warned about in job order)
#[test]
fn warnings_follow_the_tasks() {
    let svc = json!([{"Name": "svc", "Provider": "nomad"}]);
    let raw = json!({"ID": "v", "Type": "service", "TaskGroups": [
        {"Name": "a", "Tasks": [{"Name": "x", "Services": svc}, {"Name": "y"}]},
        {"Name": "b", "Tasks": [{"Name": "z", "Services": svc}]},
    ]});
    assert_eq!(
        warned(&raw),
        [
            "task \"x\" in group \"a\" defines services, but has no shutdown_delay set",
            "task \"z\" in group \"b\" defines services, but has no shutdown_delay set",
        ]
    );
}
