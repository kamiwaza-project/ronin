//! `cargo xtask schema-check` against a small repository tree.

#![allow(clippy::unwrap_used, clippy::expect_used)] // test-only crate

use assert_cmd::Command;
use predicates::prelude::*;

fn tree(recording: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let schema = dir.path().join("docs/protocol/schema");
    std::fs::create_dir_all(&schema).unwrap();
    std::fs::create_dir_all(dir.path().join("fixtures/wire/rpc")).unwrap();
    std::fs::create_dir_all(dir.path().join("fixtures/api/recorded")).unwrap();
    std::fs::write(
        schema.join("nomad-1.6.5.toml"),
        "[types.Thing]\n[[types.Thing.fields]]\nname = \"ID\"\nwire = \"ID\"\ntype = \"string\"\n",
    )
    .unwrap();
    std::fs::write(schema.join("nomad-2.0.7.toml"), "").unwrap();
    std::fs::write(
        schema.join("samples.toml"),
        "[json]\n\"things/read\" = \"Thing\"\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("fixtures/api/recorded/things.json"),
        recording,
    )
    .unwrap();
    dir
}

fn schema_check(dir: &tempfile::TempDir) -> assert_cmd::assert::Assert {
    Command::cargo_bin("xtask")
        .unwrap()
        .arg("--root")
        .arg(dir.path())
        .arg("schema-check")
        .assert()
}

const STEP: &str = r#"{"name":"read","response":{"status":200,"body":BODY}}"#;

fn recording(steps: &[String]) -> String {
    format!(r#"{{"scenario":"things","steps":[{}]}}"#, steps.join(","))
}

// req: WIRE-007
#[test]
fn clean_tree_passes_and_findings_fail() {
    let ok = tree(&recording(&[STEP.replace("BODY", r#"{"ID":"a"}"#)]));
    schema_check(&ok)
        .success()
        .stdout(predicate::str::contains("schema-check: ok"));

    let error_step =
        r#"{"name":"missing","response":{"status":404,"body":"not found"}}"#.to_owned();
    let bad = tree(&recording(&[
        STEP.replace("BODY", r#"{"ID":"a","New":1}"#),
        error_step,
        r#"{"name":"other","response":{"status":200,"body":{}}}"#.to_owned(),
    ]));
    schema_check(&bad)
        .failure()
        .stdout(predicate::str::contains(
            "unknown-key Thing.New ×1: things/read: int 1",
        ))
        .stdout(predicate::str::contains("unmapped sample things/other"))
        .stderr(predicate::str::contains("schema-check: 2 finding(s)"));
}
