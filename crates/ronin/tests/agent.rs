//! The dev agent (ARC-1, ARC-3; jobs HTTP API plan Q20–Q22, Task 16).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;

use ronin::agent::{DevAgent, run_until};
use ronin_cli::AgentArgs;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn rng() -> Arc<dyn ronin_core::Rng> {
    Arc::new(ronin_core::SystemRng::with_seed(1))
}

fn dev() -> AgentArgs {
    AgentArgs {
        dev: true,
        ..AgentArgs::default()
    }
}

/// The raw HTTP/1.1 response to `method path` with `body`.
async fn request(addr: std::net::SocketAddr, method: &str, path: &str, body: &str) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    out
}

fn body(response: &str) -> &str {
    response.split_once("\r\n\r\n").unwrap().1
}

// req: ARC-1 (a dev agent serves the API)
#[tokio::test]
async fn a_dev_agent_serves_the_api() {
    let agent = DevAgent::start(&dev(), 0, rng()).await.unwrap();
    let addr = agent.http_addr;
    assert_eq!(addr.ip().to_string(), "127.0.0.1");
    let leader = request(addr, "GET", "/v1/status/leader", "").await;
    assert_eq!(body(&leader), "\"127.0.0.1:4647\"");
    let peers = request(addr, "GET", "/v1/status/peers", "").await;
    assert_eq!(body(&peers), "[\"127.0.0.1:4647\"]");
    let jobs = request(addr, "GET", "/v1/jobs", "").await.to_lowercase();
    assert!(jobs.contains("x-nomad-index: 1\r\n"), "{jobs}");
    assert!(jobs.contains("x-nomad-knownleader: true\r\n"), "{jobs}");
    assert_eq!(body(&jobs), "[]");
    agent.stop().await.unwrap();
}

// req: ARC-1 (the bind address and the region come from the flags)
#[tokio::test]
async fn bind_and_region_are_used() {
    // 127.0.0.2 is a loopback address on Linux; elsewhere (macOS) it may
    // need an alias, so the bind part runs only where it binds.
    let bind = if std::net::TcpListener::bind("127.0.0.2:0").is_ok() {
        "127.0.0.2"
    } else {
        "127.0.0.1"
    };
    let args = AgentArgs {
        bind: Some(bind.into()),
        region: Some("eu".into()),
        ..dev()
    };
    let agent = DevAgent::start(&args, 0, rng()).await.unwrap();
    let addr = agent.http_addr;
    assert_eq!(addr.ip().to_string(), bind);
    let leader = request(addr, "GET", "/v1/status/leader", "").await;
    assert_eq!(body(&leader), format!("\"{bind}:4647\""));
    let job = r#"{"Diff": true, "Job": {"ID": "x", "TaskGroups": [{"Name": "g", "Tasks": [{"Name": "t", "Driver": "raw_exec"}]}]}}"#;
    let plan = request(addr, "POST", "/v1/job/x/plan", job).await;
    let plan: serde_json::Value = serde_json::from_str(body(&plan)).unwrap();
    let region = plan["Diff"]["Fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["Name"] == "Region")
        .unwrap()
        .clone();
    assert_eq!(
        region["New"], "eu",
        "a job without a region runs in the agent's"
    );
    agent.stop().await.unwrap();
}

// req: API-009 (the reported leader is a valid address, also for IPv6)
#[tokio::test]
async fn the_leader_is_a_valid_address() {
    let args = AgentArgs {
        bind: Some("::1".into()),
        ..dev()
    };
    let agent = DevAgent::start(&args, 0, rng()).await.unwrap();
    let leader = request(agent.http_addr, "GET", "/v1/status/leader", "").await;
    assert_eq!(body(&leader), "\"[::1]:4647\"");
    agent.stop().await.unwrap();
}

// req: ARC-1 (a taken port is an error, not a hang)
#[tokio::test]
async fn a_taken_port_is_an_error() {
    let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = taken.local_addr().unwrap().port();
    assert!(DevAgent::start(&dev(), port, rng()).await.is_err());
    assert_eq!(
        run_until(&dev(), port, rng(), async {}, std::future::pending()).await,
        1
    );
}

// req: ARC-1 (a second stop signal ends the agent at once, even while a
// request keeps the drain open)
#[tokio::test]
async fn a_second_signal_forces_the_exit() {
    let port = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let (force, forced) = tokio::sync::oneshot::channel::<()>();
    let agent = tokio::spawn(async move {
        run_until(
            &dev(),
            port,
            rng(),
            async {
                stopped.await.ok();
            },
            async {
                forced.await.ok();
            },
        )
        .await
    });
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let connect = async {
        loop {
            if let Ok(s) = TcpStream::connect(addr).await {
                break s;
            }
            tokio::task::yield_now().await;
        }
    };
    let mut s = tokio::time::timeout(std::time::Duration::from_secs(5), connect)
        .await
        .expect("the agent serves");
    // A request that never completes keeps the drain open.
    s.write_all(b"POST /v1/job/x/plan HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n{")
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    stop.send(()).unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!agent.is_finished(), "the drain waits for the request");
    force.send(()).unwrap();
    let code = tokio::time::timeout(std::time::Duration::from_secs(2), agent)
        .await
        .expect("a second signal ends the agent")
        .unwrap();
    assert_eq!(code, 1);
}

// req: ARC-1 (stopping ends the agent)
#[tokio::test]
async fn stop_ends_the_agent() {
    let agent = DevAgent::start(&dev(), 0, rng()).await.unwrap();
    let addr = agent.http_addr;
    agent.stop().await.unwrap();
    // stop returns once the server is gone: its port is free at once.
    assert!(
        std::net::TcpListener::bind(addr).is_ok(),
        "the port is released"
    );
    assert!(TcpStream::connect(addr).await.is_err());
    // run_until serves until its shutdown, then exits 0.
    assert_eq!(
        run_until(&dev(), 0, rng(), async {}, std::future::pending()).await,
        0
    );
}

// req: ARC-1 (the binary prints its address and stops on SIGTERM); needs
// port 4646 free, so it runs in the compat-api step (Task 17).
#[test]
#[ignore = "binds 127.0.0.1:4646; run by ./dev compat-api"]
fn the_binary_prints_its_address_and_stops_on_sigterm() {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    /// Kills the agent if the test fails before it stops it, so 4646 is
    /// free again.
    struct Reap(std::process::Child);
    impl Drop for Reap {
        fn drop(&mut self) {
            if self.0.try_wait().ok().flatten().is_none() {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }
    let mut child = Reap(
        Command::new(env!("CARGO_BIN_EXE_ronin"))
            .args(["agent", "-dev"])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut reader = BufReader::new(child.0.stderr.take().unwrap());
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert_eq!(
        line.trim_end(),
        "ronin agent: HTTP API on http://127.0.0.1:4646"
    );
    let mut second = String::new();
    reader.read_line(&mut second).unwrap();
    assert_eq!(second.trim_end(), ronin::agent::MSG_NO_RPC);
    let killed = Command::new("kill")
        .args(["-TERM", &child.0.id().to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    assert!(child.0.wait().unwrap().success(), "exits 0 on SIGTERM");
}
