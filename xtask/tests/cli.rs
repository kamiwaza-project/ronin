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
