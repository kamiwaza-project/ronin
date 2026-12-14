//! Variable paths, writes, check-and-set and locks (jobs HTTP API plan H14,
//! Q85–Q91; recorded scenario `variables.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_server::variables::check_path;

/// The raw recorded body of `step` in `variables`.
fn recorded(step: &str) -> String {
    let path = format!(
        "{}/../../fixtures/api/recorded/variables.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let all: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    all["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == step)
        .unwrap_or_else(|| panic!("no step {step}"))["response"]["body"]["raw"]
        .as_str()
        .unwrap()
        .to_owned()
}

// req: VAR-001 (the path rules and texts as recorded, plan Q87)
#[test]
fn variable_paths_as_recorded() {
    for ok in [
        "a/b",
        "a/b/",
        "nomad/jobs/j",
        "nomad/jobs",
        "nomad/job-templates/t",
        "~_-Z9",
        "nomadic/x",
    ] {
        assert_eq!(check_path(ok), Ok(()), "{ok}");
    }
    for (bad, step) in [
        ("a.b", "path-dot"),
        ("a@b", "path-at"),
        ("nomad/other", "path-nomad-other"),
    ] {
        let text = check_path(bad).unwrap_err();
        assert_eq!(format!("RPC Error:: 400,{text}"), recorded(step), "{bad}");
    }
    for bad in ["", "ä", "a b", "a%b", "nomad", "nomad/jobsx", "a\u{0}b"] {
        assert!(check_path(bad).is_err(), "{bad:?}");
    }
}
