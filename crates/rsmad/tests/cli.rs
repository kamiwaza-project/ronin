//! End-to-end tests of the `rsmad` binary.

#![allow(clippy::unwrap_used)] // test-only crate

use assert_cmd::Command;
use predicates::prelude::*;

fn rsmad() -> Command {
    Command::cargo_bin("rsmad").unwrap()
}

// req: ARC-1
#[test]
fn version_command_succeeds() {
    rsmad()
        .arg("version")
        .assert()
        .success()
        .stdout(predicate::str::starts_with("rsmad v"))
        .stdout(predicate::str::contains(
            "Nomad compatibility baseline: 2.0.7",
        ));
}

#[test]
fn unknown_command_fails_with_exit_code_1() {
    rsmad()
        .arg("nope")
        .assert()
        .code(1)
        .stderr(predicate::str::contains("nope"));
}
