//! Records the source revision the binary is built from as `RONIN_REVISION`
//! (reported by `/v1/agent/members` and `/v1/agent/self`, jobs HTTP API
//! plan Q98). A `RONIN_REVISION` in the build's environment wins; without
//! one, `git rev-parse HEAD`; outside a git checkout, empty.

use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=RONIN_REVISION");
    // A new commit or checkout moves HEAD or the branch it names.
    for path in [
        "../../.git/HEAD",
        "../../.git/refs/heads",
        "../../.git/packed-refs",
    ] {
        // Only paths that exist: a missing one reruns this on every build.
        if std::path::Path::new(path).exists() {
            println!("cargo:rerun-if-changed={path}");
        }
    }
    let revision = std::env::var("RONIN_REVISION").ok().or_else(|| {
        let out = Command::new("git")
            .args(["rev-parse", "HEAD"])
            .output()
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8(out.stdout).ok())
            .flatten()
    });
    println!(
        "cargo:rustc-env=RONIN_REVISION={}",
        revision.unwrap_or_default().trim()
    );
}
