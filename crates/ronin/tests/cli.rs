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

// req: CLI-002 (an unknown command exits 127 with the usage on stdout)
#[test]
fn unknown_command_fails_with_exit_code_127() {
    ronin()
        .arg("nope")
        .assert()
        .code(127)
        .stdout(predicate::str::starts_with("Usage: ronin"))
        .stderr("");
}

// req: CLI-002 (NOMAD_ADDR reaches the client through the process
// environment)
#[test]
fn nomad_addr_comes_from_the_environment() {
    ronin()
        .args(["status"])
        .env("NOMAD_ADDR", "nope://x")
        .assert()
        .code(1)
        .stderr(
            "Error querying jobs: Get \"nope://x/v1/jobs\": unsupported protocol scheme \"nope\"\n",
        );
}

// req: ARC-1 (the agent command: only -dev or -server)
#[test]
fn agent_command_line() {
    ronin()
        .arg("agent")
        .assert()
        .code(1)
        .stderr(predicate::str::contains(ronin_cli::ERR_NO_MODE));
}
