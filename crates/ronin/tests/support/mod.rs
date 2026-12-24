//! What the tests that run agents share.

#![allow(clippy::panic)] // test-only

use std::fmt::Display;
use std::time::Duration;

/// What `open` gives on a data directory this process had open before, on
/// the ports it had. It tries again for up to 10 s while one of two passing
/// errors holds it up; any other error fails at once:
/// - redb still has the log's file open. openraft's shutdown does not wait
///   for its replication tasks: while a peer is unreachable, one keeps the
///   file open a little longer.
/// - A port is taken. It was handed out for port 0, so once it is free
///   another test's socket may get it for a moment.
pub async fn once_closed<T, E: Display, F>(mut open: impl FnMut() -> F) -> T
where
    F: Future<Output = Result<T, E>>,
{
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let why = match open().await {
            Ok(opened) => return opened,
            Err(e) => format!("{e:#}"),
        };
        let passing = ["Database already open", "Address already in use"];
        let passing = passing.iter().any(|p| why.contains(p));
        assert!(passing && tokio::time::Instant::now() < until, "{why}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
