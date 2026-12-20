//! The CLI recorder's commands (`fixtures cli-plan`, `cli-assemble`,
//! `cli-proxy`) run as the binary.

#![allow(clippy::unwrap_used, clippy::expect_used)] // test-only crate

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};

use assert_cmd::Command;
use predicates::prelude::*;

const SCENARIO: &str = "name = \"s\"\n[[step]]\nname = \"a\"\nargs = [\"status\"]\n";
/// The proxy reads `[fixtures] index_header` from the root's xtask.toml.
const CONFIG: &str = "product = \"t\"\n[similarity]\ncorpus_envs = []\nsources = []\n\
                      [fixtures]\nindex_header = \"x-nomad-index\"\n";

fn xtask() -> Command {
    Command::cargo_bin("xtask").unwrap()
}

// req: CR-2
#[test]
fn plans_and_assembles_a_recording() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("s.toml"), SCENARIO).unwrap();
    xtask()
        .arg("--root")
        .arg(dir.path())
        .args(["fixtures", "cli-plan", "s.toml", "--address", "http://p:1"])
        .assert()
        .success()
        .stdout(predicate::str::starts_with(
            "mark 'a'\nif podman exec -e 'NOMAD_ADDR=http://p:1' \"$CONTAINER\" nomad 'status'",
        ));

    std::fs::create_dir(dir.path().join("raw")).unwrap();
    std::fs::write(dir.path().join("raw/log.jsonl"), "{\"step\":\"a\"}\n").unwrap();
    for (ext, text) in [
        ("stdout", "No running jobs\n"),
        ("stderr", ""),
        ("exit", "0\n"),
    ] {
        std::fs::write(dir.path().join(format!("raw/a.{ext}")), text).unwrap();
    }
    xtask()
        .arg("--root")
        .arg(dir.path())
        .args(["fixtures", "cli-assemble", "s.toml", "raw", "out/s.json"])
        .assert()
        .success()
        .stdout(predicate::str::starts_with("assembled s (1 steps)"));
    let text = std::fs::read_to_string(dir.path().join("out/s.json")).unwrap();
    assert!(
        text.contains("\"stdout\": \"No running jobs\\n\""),
        "{text}"
    );
    xtask()
        .arg("--root")
        .arg(dir.path())
        .args(["fixtures", "cli-assemble", "s.toml", "nope", "out/s.json"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("log.jsonl"));
}

// req: CR-2
#[test]
fn the_proxy_runs_until_stopped() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("s.toml"), SCENARIO).unwrap();
    std::fs::write(dir.path().join("xtask.toml"), CONFIG).unwrap();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let listen = format!("127.0.0.1:{port}");
    let mut child = std::process::Command::new(assert_cmd::cargo::cargo_bin("xtask"))
        .arg("--root")
        .arg(dir.path())
        .args(["fixtures", "cli-proxy", "--listen", &listen])
        .args(["--upstream", "http://127.0.0.1:1", "--log", "raw/log.jsonl"])
        .args(["--scenario", "s.toml"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut stream = loop {
        if let Ok(s) = TcpStream::connect(&listen) {
            break s;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    stream.write_all(b"PUT /__stop HTTP/1.1\r\n\r\n").unwrap();
    assert!(child.wait().unwrap().success());
    let mut out = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut out)
        .unwrap();
    assert!(out.ends_with("cli-proxy: stopped\n"), "{out}");

    xtask()
        .arg("--root")
        .arg(dir.path())
        .args(["fixtures", "cli-proxy", "--listen", "nope"])
        .args(["--upstream", "http://127.0.0.1:1", "--log", "raw/log.jsonl"])
        .args(["--scenario", "s.toml"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("listening on nope"));
}
