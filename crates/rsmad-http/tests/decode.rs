//! Decoding the `job plan` request body (API-003, JS-003; recorded
//! scenario `jobs.toml`, step `plan-scale-up`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use rsmad_http::jobs::PlanBody;

/// The request body of the scenario step `name`.
fn scenario_body(name: &str) -> String {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/scenarios/jobs.toml"
    );
    let scenario: toml::Value = toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    scenario["step"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"].as_str() == Some(name))
        .unwrap()["body"]
        .as_str()
        .unwrap()
        .to_owned()
}

// req: JS-003 (the recorded plan request decodes)
#[test]
fn the_recorded_plan_body_decodes() {
    let body: PlanBody = serde_json::from_str(&scenario_body("plan-scale-up")).unwrap();
    assert!(body.diff);
    assert!(!body.policy_override);
    let job: rsmad_structs::Job = serde_json::from_value(body.job.unwrap()).unwrap();
    assert_eq!(
        (job.id.as_str(), job.r#type.as_str()),
        ("fixture-jobs", "service")
    );
    assert_eq!(job.datacenters, Some(vec!["*".to_string()]));
    let g = &job.task_groups.as_ref().unwrap()[0];
    assert_eq!((g.name.as_str(), g.count), ("g", 2));
    let t = &g.tasks.as_ref().unwrap()[0];
    assert_eq!(t.driver, "raw_exec");
    assert!(t.config.as_ref().unwrap().contains_key("command"));
    assert_eq!(t.resources.as_ref().unwrap().cpu, 50);
}

// req: API-003 (unknown request fields are ignored)
#[test]
fn unknown_fields_are_ignored() {
    let body: PlanBody =
        serde_json::from_str(r#"{"Job":{"ID":"x","Bogus":1},"Other":true}"#).unwrap();
    assert_eq!(body.job.unwrap()["ID"], "x");
}

// req: API-003 (a body without a job)
#[test]
fn a_missing_job_is_none() {
    let body: PlanBody = serde_json::from_str("{}").unwrap();
    assert!(body.job.is_none());
    let body: PlanBody = serde_json::from_str(r#"{"Job": null}"#).unwrap();
    assert!(body.job.is_none());
    assert!(!body.diff);
}
