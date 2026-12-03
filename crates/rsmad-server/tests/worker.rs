//! Scheduler workers: processing, enabled schedulers, resizing, pause,
//! backoff, shutdown (spec 05 §3, worker pool lifecycle).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rsmad_core::{Clock, Supervisor};
use rsmad_server::worker::BoxFuture;
use rsmad_server::{
    BrokerConfig, Leader, LeaderHandle, ProcessError, Processor, WorkerConfig, WorkerDeps,
    WorkerPool, WorkerState, run,
};
use rsmad_state::{Snapshot, StateStore};
use rsmad_structs::Evaluation;
use rsmad_testkit::{FakeClock, SeqIdGen};
use tokio::sync::watch;

/// Records evaluations; fails some a number of times; holds `hold-*` ones
/// until released.
#[derive(Debug)]
struct Fake {
    seen: Mutex<Vec<String>>,
    failures: Mutex<HashMap<String, u32>>,
    release: watch::Sender<bool>,
}

impl Fake {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            seen: Mutex::new(Vec::new()),
            failures: Mutex::new(HashMap::new()),
            release: watch::channel(false).0,
        })
    }

    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }

    fn fail(&self, id: &str, times: u32) {
        self.failures.lock().unwrap().insert(id.into(), times);
    }
}

impl Processor for Fake {
    fn process(
        &self,
        eval: Arc<Evaluation>,
        _snapshot: Snapshot,
    ) -> BoxFuture<'static, Result<(), ProcessError>> {
        self.seen.lock().unwrap().push(eval.id.clone());
        let fail = self
            .failures
            .lock()
            .unwrap()
            .get_mut(&eval.id)
            .is_some_and(|n| {
                let left = *n > 0;
                *n = n.saturating_sub(1);
                left
            });
        let mut release = self.release.subscribe();
        let hold = eval.id.starts_with("hold");
        Box::pin(async move {
            if hold {
                release.wait_for(|r| *r).await.unwrap();
            }
            if fail {
                Err(ProcessError("scheduler failed".into()))
            } else {
                Ok(())
            }
        })
    }
}

fn eval(id: &str, kind: &str) -> Evaluation {
    Evaluation {
        id: id.into(),
        r#type: kind.into(),
        namespace: "default".into(),
        job_id: id.into(),
        priority: 50,
        status: "pending".into(),
        ..Default::default()
    }
}

struct Setup {
    clock: FakeClock,
    leader: LeaderHandle,
    fake: Arc<Fake>,
    pool: WorkerPool,
    pool_sup: Supervisor,
    leader_sup: Supervisor,
    index: u64,
}

impl Setup {
    async fn new(num: usize, enabled: &[&str]) -> Self {
        let clock = FakeClock::default();
        let clock_dyn: Arc<dyn Clock> = Arc::new(clock.clone());
        let leader = LeaderHandle::new(
            Leader::new(
                BrokerConfig::default(),
                Arc::clone(&clock_dyn),
                Arc::new(SeqIdGen::default()),
            ),
            Arc::clone(&clock_dyn),
        );
        let store = StateStore::new();
        let leader_sup = Supervisor::new("leader");
        let (tx, rx) = watch::channel(Some(1));
        leader_sup.spawn({
            let (h, reader, sup) = (leader.clone(), store.reader(), leader_sup.clone());
            move |_| async move {
                // Keeps the signal alive as long as the loop runs.
                let _tx = tx;
                run(h, reader, rx, sup).await;
            }
        });
        until("leading", || leader.read(Leader::is_leader)).await;

        let fake = Fake::new();
        let pool_sup = Supervisor::new("workers");
        let pool = WorkerPool::start(
            &WorkerConfig {
                num_schedulers: num,
                enabled_schedulers: enabled.iter().map(|s| (*s).to_owned()).collect(),
                ..WorkerConfig::default()
            },
            WorkerDeps {
                source: Arc::new(leader.clone()),
                processor: Arc::clone(&fake) as Arc<dyn Processor>,
                reader: store.reader(),
                clock: clock_dyn,
                ids: Arc::new(SeqIdGen::default()),
            },
            pool_sup.clone(),
        );
        Self {
            clock,
            leader,
            fake,
            pool,
            pool_sup,
            leader_sup,
            index: 0,
        }
    }

    fn commit(&mut self, e: Evaluation) {
        self.index += 1;
        let index = self.index;
        self.leader.with(|l| l.eval_committed(e, index));
    }

    fn states(&self) -> Vec<WorkerState> {
        self.pool.statuses().into_iter().map(|s| s.state).collect()
    }

    fn settled(&self) -> bool {
        self.leader.read(|l| {
            let s = l.broker().stats();
            s.total_ready + s.total_unacked + s.total_waiting + s.total_pending == 0
        })
    }

    async fn shutdown(self) {
        let grace = Duration::from_secs(1);
        self.pool_sup.shutdown(&self.clock, grace).await.unwrap();
        self.leader_sup.shutdown(&self.clock, grace).await.unwrap();
    }
}

/// Lets every task run until it waits. For checking that nothing happens.
async fn settle() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}

/// Yields until `cond` holds, failing after a bound.
async fn until(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..10_000 {
        if cond() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("never happened: {what}");
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

// req: spec 05 §3 (scheduler workers)
#[tokio::test]
async fn workers_process_and_ack() {
    let mut s = Setup::new(2, &["service", "batch"]).await;
    assert_eq!(s.pool.statuses().len(), 2);
    // Idle dequeues time out and start over.
    until("waiting", || s.clock.pending_sleepers() == 2).await;
    s.clock.advance(WorkerConfig::default().dequeue_timeout);
    until("waiting again", || s.clock.pending_sleepers() == 2).await;
    for (id, kind) in [("a", "service"), ("b", "batch"), ("c", "service")] {
        s.commit(eval(id, kind));
    }
    until("processed", || s.fake.seen().len() == 3).await;
    until("acked", || s.settled()).await;
    assert_eq!(sorted(s.fake.seen()), ["a", "b", "c"]);
    until("idle", || s.states() == [WorkerState::Dequeuing; 2]).await;
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: enabled_schedulers)
#[tokio::test]
async fn workers_dequeue_only_enabled_schedulers() {
    let mut s = Setup::new(1, &["batch"]).await;
    assert_eq!(s.pool.enabled_schedulers(), ["batch"]);
    s.commit(eval("svc", "service"));
    s.commit(eval("bat", "batch"));
    until("batch processed", || s.fake.seen() == ["bat"]).await;
    settle().await;
    assert_eq!(s.fake.seen(), ["bat"]);

    // Picked up by the running worker, without waiting for its dequeue.
    s.pool.reconfigure(1, vec!["service".into()]).await;
    until("service processed", || s.fake.seen().len() == 2).await;
    assert_eq!(s.fake.seen()[1], "svc");
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: num_schedulers)
#[tokio::test]
async fn the_pool_resizes() {
    let mut s = Setup::new(0, &["service"]).await;
    assert_eq!(s.pool.statuses(), [] as [rsmad_server::WorkerStatus; 0]);
    s.commit(eval("a", "service"));
    settle().await;
    assert_eq!(s.fake.seen(), [] as [std::string::String; 0]);

    s.pool.reconfigure(3, vec!["service".into()]).await;
    let ids: Vec<String> = s.pool.statuses().into_iter().map(|w| w.id).collect();
    assert_eq!(ids.len(), 3);
    until("processed", || s.fake.seen() == ["a"]).await;

    // Shrinking stops the newest.
    s.pool.reconfigure(1, vec!["service".into()]).await;
    let left: Vec<String> = s.pool.statuses().into_iter().map(|w| w.id).collect();
    assert_eq!(left, ids[..1]);
    s.commit(eval("b", "service"));
    until("processed", || s.fake.seen().len() == 2).await;
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: pause)
#[tokio::test]
async fn paused_workers_finish_the_evaluation_in_hand() {
    let mut s = Setup::new(1, &["service"]).await;
    s.commit(eval("hold", "service"));
    until("scheduling", || s.states() == [WorkerState::Scheduling]).await;

    s.pool.set_paused(true);
    assert!(s.pool.paused());
    settle().await;
    assert_eq!(s.states(), [WorkerState::Scheduling]);
    s.fake.release.send_replace(true);
    until("paused", || s.states() == [WorkerState::Paused]).await;
    until("acked", || s.settled()).await;

    // Nothing is dequeued while paused.
    s.commit(eval("later", "service"));
    settle().await;
    assert_eq!(s.fake.seen(), ["hold"]);

    s.pool.set_paused(false);
    until("resumed", || s.fake.seen().len() == 2).await;
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: backoff)
#[tokio::test]
async fn failures_nack_and_back_off_exponentially() {
    let mut s = Setup::new(1, &["service"]).await;
    s.fake.fail("f", 2);
    s.commit(eval("f", "service"));
    let base = WorkerConfig::default().backoff_base;

    // First failure: nacked, then the base backoff.
    until("backoff 1", || s.states() == [WorkerState::Backoff]).await;
    assert_eq!(s.leader.read(|l| l.broker().stats().total_waiting), 1);
    s.clock
        .advance(base.checked_sub(Duration::from_nanos(1)).unwrap());
    settle().await;
    assert_eq!(s.states(), [WorkerState::Backoff]);
    s.clock.advance(Duration::from_nanos(1));
    until("dequeuing", || s.states() == [WorkerState::Dequeuing]).await;

    // Redelivered after the broker's delay; the second failure doubles it.
    s.clock
        .advance(BrokerConfig::default().initial_redelivery_delay);
    until("backoff 2", || s.fake.seen().len() == 2).await;
    until("backoff 2", || s.states() == [WorkerState::Backoff]).await;
    s.clock
        .advance((base * 2).checked_sub(Duration::from_nanos(1)).unwrap());
    settle().await;
    assert_eq!(s.states(), [WorkerState::Backoff]);
    s.clock.advance(Duration::from_nanos(1));
    until("dequeuing", || s.states() == [WorkerState::Dequeuing]).await;

    // Third time succeeds and is acked.
    s.clock
        .advance(BrokerConfig::default().subsequent_redelivery_delay);
    until("processed", || s.fake.seen().len() == 3).await;
    until("acked", || s.settled()).await;
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: backoff cap)
#[tokio::test]
async fn backoff_is_capped() {
    let mut s = Setup::new(0, &["service"]).await;
    // Rebuilt with a small cap.
    let config = WorkerConfig {
        num_schedulers: 1,
        enabled_schedulers: vec!["service".into()],
        backoff_base: Duration::from_millis(500),
        backoff_max: Duration::from_secs(1),
        ..WorkerConfig::default()
    };
    s.pool = WorkerPool::start(
        &config,
        WorkerDeps {
            source: Arc::new(s.leader.clone()),
            processor: Arc::clone(&s.fake) as Arc<dyn Processor>,
            reader: StateStore::new().reader(),
            clock: Arc::new(s.clock.clone()),
            ids: Arc::new(SeqIdGen::default()),
        },
        s.pool_sup.clone(),
    );
    s.fake.fail("f", 3);
    s.commit(eval("f", "service"));
    let redeliver = BrokerConfig::default().subsequent_redelivery_delay;
    // Backoffs 0.5s, 1s, then 1s (capped, not 2s). Each ends before the
    // broker redelivers.
    for (n, backoff) in [(1, 500), (2, 1000), (3, 1000)] {
        until("failed", || s.fake.seen().len() == n).await;
        until("backoff", || s.states() == [WorkerState::Backoff]).await;
        s.clock.advance(
            Duration::from_millis(backoff)
                .checked_sub(Duration::from_nanos(1))
                .unwrap(),
        );
        settle().await;
        assert_eq!(s.states(), [WorkerState::Backoff], "failure {n}");
        s.clock.advance(Duration::from_nanos(1));
        until("dequeuing", || s.states() == [WorkerState::Dequeuing]).await;
        if n < 3 {
            s.clock.advance(redeliver);
        }
    }
    s.shutdown().await;
}

// req: spec 05 §3 (worker pool lifecycle: shutdown)
#[tokio::test]
async fn shutdown_nacks_the_evaluation_in_hand() {
    let mut s = Setup::new(1, &["service"]).await;
    s.commit(eval("hold", "service"));
    until("scheduling", || s.states() == [WorkerState::Scheduling]).await;
    s.pool_sup
        .shutdown(&s.clock, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(s.states(), [WorkerState::Stopped]);
    let stats = s.leader.read(|l| l.broker().stats());
    assert_eq!((stats.total_unacked, stats.total_waiting), (0, 1));
    s.leader_sup
        .shutdown(&s.clock, Duration::from_secs(1))
        .await
        .unwrap();
}

// req: spec 05 §3 (worker pool lifecycle)
#[tokio::test]
async fn dropping_the_pool_stops_its_workers() {
    let s = Setup::new(2, &["service"]).await;
    let Setup {
        pool,
        pool_sup,
        clock,
        leader_sup,
        ..
    } = s;
    drop(pool);
    until("stopped", || pool_sup.running() == 0).await;
    leader_sup
        .shutdown(&clock, Duration::from_secs(1))
        .await
        .unwrap();
}

// req: spec 05 §3 (scheduler workers: defaults)
#[test]
fn defaults_run_every_scheduler_on_every_cpu() {
    let c = WorkerConfig::default();
    assert!(c.num_schedulers >= 1);
    assert_eq!(
        c.enabled_schedulers,
        ["service", "batch", "system", "sysbatch", "_core"]
    );
}

// req: spec 05 §3 (worker pool lifecycle)
#[tokio::test]
async fn dropping_a_paused_pool_stops_its_workers() {
    let s = Setup::new(1, &["service"]).await;
    s.pool.set_paused(true);
    until("paused", || s.states() == [WorkerState::Paused]).await;
    let Setup {
        pool,
        pool_sup,
        clock,
        leader_sup,
        ..
    } = s;
    drop(pool);
    until("stopped", || pool_sup.running() == 0).await;
    leader_sup
        .shutdown(&clock, Duration::from_secs(1))
        .await
        .unwrap();
}
