//! What a test writes to stderr.

#![allow(clippy::unwrap_used)] // test-only

/// What `test` writes to stderr in a process of its own, so without
/// the lines of other tests; `None` in that process, which is to run the test.
pub fn stderr_of(test: &str) -> Option<String> {
    let own = "RONIN_TEST_IN_ITS_OWN_PROCESS";
    if std::env::var_os(own).is_some() {
        return None;
    }
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([test, "--exact", "--nocapture"])
        .env(own, "1")
        .output()
        .unwrap();
    let shown = String::from_utf8(out.stderr).unwrap();
    assert!(out.status.success(), "{shown}");
    Some(shown)
}
