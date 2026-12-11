//! End-to-end tests of the `ronin` binary.

#![allow(clippy::unwrap_used)] // test-only crate

use assert_cmd::Command;
use predicates::prelude::*;

fn ronin() -> Command {
    Command::cargo_bin("ronin").unwrap()
}

// req: ARC-1
#[test]
fn version_command_succeeds() {
    ronin()
        .arg("version")
        .assert()
        .success()
        .stdout(predicate::str::starts_with("ronin v"))
        .stdout(predicate::str::contains(
            "Nomad compatibility baseline: 2.0.7",
        ));
}

#[test]
fn unknown_command_fails_with_exit_code_1() {
    ronin()
        .arg("nope")
        .assert()
        .code(1)
        .stderr(predicate::str::contains("nope"));
}

// req: ARC-1 (the agent command; only -dev, and not built yet)
#[test]
fn agent_command_line() {
    ronin()
        .arg("agent")
        .assert()
        .code(1)
        .stderr(predicate::str::contains(ronin_cli::ERR_NOT_DEV));
    ronin()
        .args(["agent", "-dev"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("not built yet"));
}
