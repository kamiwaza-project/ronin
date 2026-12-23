//! What the tests that run agents share.

#![allow(clippy::panic)] // test-only

use std::fmt::Display;
use std::time::Duration;

/// What `open` gives on a data directory this process had open before.
/// openraft's shutdown does not wait for its replication tasks: while a peer
/// is unreachable, one keeps the log's redb file open a little longer. So it
/// tries again for up to 10 s, only while redb says so; any other error
/// fails at once.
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
        let locked = why.contains("Database already open");
        assert!(locked && tokio::time::Instant::now() < until, "{why}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
