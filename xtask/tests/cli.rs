//! Runs the xtask binary end to end against the real workspace.

#![allow(clippy::unwrap_used)] // test-only crate

use assert_cmd::Command;
use predicates::prelude::*;

fn xtask() -> Command {
    Command::cargo_bin("xtask").unwrap()
}

#[test]
fn layers_pass_on_workspace() {
    xtask()
        .arg("layers")
        .assert()
        .success()
        .stdout(predicate::str::contains("layers: ok"));
}

#[test]
fn exemptions_register_is_current() {
    xtask().args(["exemptions", "--check"]).assert().success();
}

#[test]
fn trace_writes_reports() {
    let out = tempfile::tempdir().unwrap();
    xtask()
        .args(["trace", "--out"])
        .arg(out.path())
        .assert()
        .success()
        .stdout(predicate::str::contains("requirements"));
    assert!(out.path().join("trace.json").exists());
    assert!(out.path().join("trace.html").exists());
}

#[test]
fn unknown_command_is_usage_error() {
    xtask().arg("nope").assert().code(2);
}

#[test]
fn mutation_score_gate() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("outcomes.json");
    std::fs::write(
        &path,
        r#"{"caught": 1, "missed": 1, "timeout": 0, "outcomes": []}"#,
    )
    .unwrap();
    xtask()
        .args(["mutation-score", "--min", "50", "--outcomes"])
        .arg(&path)
        .assert()
        .success()
        .stdout(predicate::str::contains("mutation-score: 50.00%"));
    xtask()
        .args(["mutation-score", "--outcomes"])
        .arg(&path)
        .assert()
        .code(1)
        .stdout(predicate::str::contains("score 50.00% is below 85.00%"));
}

#[test]
fn vendored_ui_assets_match_lock() {
    xtask()
        .arg("ui-vendor")
        .assert()
        .success()
        .stdout(predicate::str::contains("ui-vendor: ok"));
}
