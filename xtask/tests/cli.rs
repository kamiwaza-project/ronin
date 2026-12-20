//! Runs the xtask binary end to end against the real workspace: the shared
//! gates through `kiyome_xtask::run`, and ronin's own commands.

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
    let html = std::fs::read_to_string(out.path().join("trace.html")).unwrap();
    assert!(
        html.contains("ronin traceability"),
        "product from xtask.toml"
    );
}

#[test]
fn unknown_command_is_usage_error() {
    xtask().arg("nope").assert().code(2);
}

#[test]
fn vendored_ui_assets_match_lock() {
    xtask()
        .arg("ui-vendor")
        .assert()
        .success()
        .stdout(predicate::str::contains("ui-vendor: ok"));
}

// req: TPL-001
#[test]
fn gotemplate_goldens_match_go() {
    // Runs the Go harness from the dev image against the committed goldens.
    xtask()
        .args(["gotemplate-golden", "--check"])
        .assert()
        .success()
        .stdout(predicate::str::contains("gotemplate-golden: up to date"));
}
