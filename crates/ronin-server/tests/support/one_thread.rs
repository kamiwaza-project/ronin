//! Whether work leaves the runtime's threads to other tasks.

#![allow(clippy::unwrap_used)] // test-only

use std::time::{Duration, Instant};

/// Runs `work` on a runtime of one thread, where another task must go on
/// meanwhile.
pub fn assert_leaves_the_thread(work: impl Future<Output = ()> + Send + 'static) {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    let runtime = runtime.worker_threads(1).enable_all().build().unwrap();
    let beside = runtime.spawn(async {
        let mut last = Instant::now();
        let started = last;
        let work = tokio::spawn(work);
        let mut longest = Duration::ZERO;
        while !work.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
            longest = longest.max(last.elapsed());
            last = Instant::now();
        }
        work.await.unwrap();
        (longest, started.elapsed())
    });
    let (longest, took) = runtime.block_on(beside).unwrap();
    assert!(
        longest < took / 2,
        "no other task ran for {longest:?} of {took:?}"
    );
}
