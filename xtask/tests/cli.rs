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

/// A minimal workspace: one crate at `crates/a`, metadata, thresholds and an llvm-cov report.
fn coverage_workspace(covered_lines: u64) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let crate_dir = root.join("crates/a");
    std::fs::create_dir_all(&crate_dir).unwrap();
    let metadata = serde_json::json!({
        "packages": [{"name": "a", "id": "a-id", "manifest_path": crate_dir.join("Cargo.toml"), "dependencies": []}],
        "workspace_members": ["a-id"],
    });
    std::fs::write(root.join("metadata.json"), metadata.to_string()).unwrap();
    std::fs::write(
        root.join("coverage.toml"),
        "[default]\nline = 90.0\nbranch = 80.0\n",
    )
    .unwrap();
    let report = serde_json::json!({"data": [{"files": [{
        "filename": crate_dir.join("src/lib.rs"),
        "summary": {"lines": {"count": 100, "covered": covered_lines}, "branches": {"count": 0, "covered": 0}},
    }]}]});
    std::fs::write(root.join("report.json"), report.to_string()).unwrap();
    dir
}

fn coverage_gate(dir: &tempfile::TempDir, extra: &[&str]) -> assert_cmd::assert::Assert {
    xtask()
        .arg("--root")
        .arg(dir.path())
        .args([
            "coverage-gate",
            "--report",
            "report.json",
            "--metadata",
            "metadata.json",
        ])
        .args(extra)
        .assert()
}

// req: COV-2, COV-5
#[test]
fn coverage_gate_cli_enforces_thresholds_and_baseline() {
    let dir = coverage_workspace(95);
    coverage_gate(&dir, &["--update-baseline"])
        .success()
        .stdout(predicate::str::contains("baseline written to"));
    assert!(dir.path().join("coverage-baseline.json").exists());
    coverage_gate(&dir, &[])
        .success()
        .stdout(predicate::str::contains("coverage-gate: ok"));

    // 92 % passes the threshold but drops 3 pp below the recorded baseline.
    let lower = coverage_workspace(92);
    std::fs::copy(
        dir.path().join("coverage-baseline.json"),
        lower.path().join("coverage-baseline.json"),
    )
    .unwrap();
    coverage_gate(&lower, &[])
        .code(1)
        .stdout(predicate::str::contains("dropped from 95.00% to 92.00%"));

    let failing = coverage_workspace(50);
    coverage_gate(&failing, &[])
        .code(1)
        .stdout(predicate::str::contains("line coverage 50.00% < 90.00%"));
}

#[test]
fn exemptions_cli_writes_the_register() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("docs")).unwrap();
    xtask()
        .arg("--root")
        .arg(dir.path())
        .arg("exemptions")
        .assert()
        .success()
        .stdout(predicate::str::contains("wrote 0 entries"));
    assert!(
        std::fs::read_to_string(dir.path().join("docs/coverage-exemptions.md"))
            .unwrap()
            .contains("No exemptions.")
    );
    xtask()
        .arg("--root")
        .arg(dir.path())
        .args(["exemptions", "--check"])
        .assert()
        .success();
}

// req: CR-4
#[test]
fn similarity_cli_reports_shared_runs() {
    let dir = tempfile::tempdir().unwrap();
    let corpus = tempfile::tempdir().unwrap();
    let shared = (0..40)
        .map(|i| format!("tok{i}"))
        .collect::<Vec<_>>()
        .join(" ");
    std::fs::create_dir_all(dir.path().join("crates/a/src")).unwrap();
    std::fs::write(dir.path().join("crates/a/src/lib.rs"), &shared).unwrap();
    std::fs::write(corpus.path().join("copied.go"), &shared).unwrap();
    std::fs::write(corpus.path().join("other.go"), "package other").unwrap();
    xtask()
        .arg("--root")
        .arg(dir.path())
        .arg("similarity")
        .arg("--corpus")
        .arg(corpus.path())
        .assert()
        .code(1)
        .stdout(predicate::str::contains(
            "crates/a/src/lib.rs:1 shares 40 tokens with corpus copied.go:1",
        ));
    std::fs::remove_file(corpus.path().join("copied.go")).unwrap();
    xtask()
        .arg("--root")
        .arg(dir.path())
        .arg("similarity")
        .arg("--corpus")
        .arg(corpus.path())
        .assert()
        .success();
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
