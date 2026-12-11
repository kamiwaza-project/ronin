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
use ronin_jobspec::validate::{INVALID_TYPE, validate};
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
