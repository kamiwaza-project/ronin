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

use kiyome_core::{Clock, Env, Supervisor};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_server::worker::BoxFuture;
use ronin_server::{
    BrokerConfig, BrokerStats, Delivery, Leader, LeaderConfig, LeaderHandle, ProcessError,
    Processor, WorkerConfig, WorkerDeps, WorkerPool, WorkerState, leader_paused, run,
};
use ronin_state::{Snapshot, StateStore};
use ronin_structs::Evaluation;
use tokio::sync::watch;

/// Records evaluations; fails some a number of times (`panic-*` ones by
/// panicking); holds `hold-*` ones until released.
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
        delivery: Delivery,
        _snapshot: Snapshot,
    ) -> BoxFuture<'static, Result<(), ProcessError>> {
        let eval = delivery.eval;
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
        assert!(!(fail && eval.id.starts_with("panic")), "processor bug");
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

/// Long, so idle dequeues never time out unless a test means them to.
const DEQUEUE_TIMEOUT: Duration = Duration::from_secs(3600);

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
                LeaderConfig::default(),
                &Env::new(
                    Arc::clone(&clock_dyn),
                    Arc::new(SeededRng::new(1)),
                    Arc::new(SeqIdGen::default()),
                ),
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
                dequeue_timeout: DEQUEUE_TIMEOUT,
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

    /// Replaces the pool with one built from `config`.
    fn restart(&mut self, config: &WorkerConfig) {
        self.pool = WorkerPool::start(
            config,
            WorkerDeps {
                source: Arc::new(self.leader.clone()),
                processor: Arc::clone(&self.fake) as Arc<dyn Processor>,
                reader: StateStore::new().reader(),
                clock: Arc::new(self.clock.clone()),
                ids: Arc::new(SeqIdGen::default()),
            },
            self.pool_sup.clone(),
        );
    }

    fn stats(&self) -> BrokerStats {
        self.leader.read(|l| l.broker().stats())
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
    // Idle dequeues time out and start over (the third sleeper is the
    // leader's garbage collection timer).
    until("waiting", || s.clock.pending_sleepers() == 3).await;
    s.clock.advance(DEQUEUE_TIMEOUT);
    until("waiting again", || s.clock.pending_sleepers() == 3).await;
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

    // Picked up by the new worker.
    s.pool.reconfigure(1, vec!["service".into()]).await;
    until("service processed", || s.fake.seen().len() == 2).await;
    assert_eq!(s.fake.seen()[1], "svc");
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: num_schedulers)
#[tokio::test]
async fn the_pool_resizes() {
    let mut s = Setup::new(0, &["service"]).await;
    assert_eq!(s.pool.statuses(), [] as [ronin_server::WorkerStatus; 0]);
    s.commit(eval("a", "service"));
    settle().await;
    assert_eq!(s.fake.seen(), [] as [std::string::String; 0]);

    s.pool.reconfigure(3, vec!["service".into()]).await;
    let ids: Vec<String> = s.pool.statuses().into_iter().map(|w| w.id).collect();
    assert_eq!(ids.len(), 3);
    until("processed", || s.fake.seen() == ["a"]).await;

    // Shrinking replaces every worker (plan Q122).
    s.pool.reconfigure(1, vec!["service".into()]).await;
    let left: Vec<String> = s.pool.statuses().into_iter().map(|w| w.id).collect();
    assert_eq!(left.len(), 1);
    assert!(!ids.contains(&left[0]));
    assert_eq!(s.pool.config(), (1, vec!["service".to_owned()]));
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
        dequeue_timeout: DEQUEUE_TIMEOUT,
        ..WorkerConfig::default()
    };
    s.restart(&config);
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
    // The third failure was the last delivery.
    let out = s.leader.with(Leader::take_outbox);
    assert_eq!(out.failed.len(), 1);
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

// req: spec 05 §3 (scheduler workers: backoff); review: processor panic
#[tokio::test]
async fn a_panicking_processor_is_a_failure() {
    let mut s = Setup::new(1, &["service"]).await;
    s.fake.fail("panic", 1);
    s.commit(eval("panic", "service"));
    until("backoff", || s.states() == [WorkerState::Backoff]).await;
    assert_eq!(s.stats().total_waiting, 1);
    // The worker carries on: the redelivery succeeds.
    s.clock
        .advance(BrokerConfig::default().initial_redelivery_delay);
    until("processed", || s.fake.seen().len() == 2).await;
    until("acked", || s.settled()).await;
    assert_eq!(s.states(), [WorkerState::Dequeuing]);
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: pause); review: pause during backoff
#[tokio::test]
async fn a_worker_backing_off_pauses_at_once() {
    let mut s = Setup::new(1, &["service"]).await;
    s.fake.fail("f", 1);
    s.commit(eval("f", "service"));
    until("backoff", || s.states() == [WorkerState::Backoff]).await;
    // A change that is not a pause keeps it backing off.
    s.pool.set_paused(false);
    settle().await;
    assert_eq!(s.states(), [WorkerState::Backoff]);

    s.pool.set_paused(true);
    until("paused", || s.states() == [WorkerState::Paused]).await;
    s.pool.set_paused(false);
    until("dequeuing", || s.states() == [WorkerState::Dequeuing]).await;
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: pause, num_schedulers)
#[tokio::test]
async fn workers_added_while_paused_start_paused() {
    let mut s = Setup::new(1, &["service"]).await;
    s.pool.set_paused(true);
    s.pool.reconfigure(2, vec!["service".into()]).await;
    until("paused", || s.states() == [WorkerState::Paused; 2]).await;
    s.commit(eval("a", "service"));
    settle().await;
    assert_eq!(s.fake.seen(), [] as [std::string::String; 0]);
    s.pool.set_paused(false);
    until("processed", || s.fake.seen() == ["a"]).await;
    s.shutdown().await;
}

// req: spec 05 §3 (worker pool lifecycle); review: drop while scheduling
#[tokio::test]
async fn dropping_the_pool_lets_the_evaluation_in_hand_finish() {
    let mut s = Setup::new(1, &["service"]).await;
    s.commit(eval("hold", "service"));
    until("scheduling", || s.states() == [WorkerState::Scheduling]).await;
    let Setup {
        pool,
        pool_sup,
        clock,
        leader_sup,
        leader,
        fake,
        ..
    } = s;
    drop(pool);
    settle().await;
    assert_eq!(pool_sup.running(), 1);
    fake.release.send_replace(true);
    until("stopped", || pool_sup.running() == 0).await;
    // Acked, not nacked.
    let stats = leader.read(|l| l.broker().stats());
    assert_eq!((stats.total_unacked, stats.total_waiting), (0, 0));
    leader_sup
        .shutdown(&clock, Duration::from_secs(1))
        .await
        .unwrap();
}

// req: spec 05 §3 (worker pool lifecycle); review: start after shutdown
#[tokio::test]
async fn no_workers_start_after_shutdown() {
    let mut s = Setup::new(0, &["service"]).await;
    s.pool_sup
        .shutdown(&s.clock, Duration::from_secs(1))
        .await
        .unwrap();
    s.commit(eval("a", "service"));
    s.pool.reconfigure(2, vec!["service".into()]).await;
    assert_eq!(s.pool.statuses(), [] as [ronin_server::WorkerStatus; 0]);
    settle().await;
    assert_eq!(s.stats().total_ready, 1);
    s.leader_sup
        .shutdown(&s.clock, Duration::from_secs(1))
        .await
        .unwrap();
}

// req: spec 05 §3 (scheduler workers: backoff); review: idle reset
#[tokio::test]
async fn an_idle_dequeue_resets_the_backoff() {
    let mut s = Setup::new(0, &["service"]).await;
    let base = Duration::from_millis(100);
    s.restart(&WorkerConfig {
        num_schedulers: 1,
        enabled_schedulers: vec!["service".into()],
        dequeue_timeout: Duration::from_millis(500),
        backoff_base: base,
        ..WorkerConfig::default()
    });
    s.fake.fail("f", 2);
    s.commit(eval("f", "service"));
    // t=0: first failure, 100ms backoff.
    until("backoff", || s.states() == [WorkerState::Backoff]).await;
    s.clock.advance(base);
    until("dequeuing", || s.states() == [WorkerState::Dequeuing]).await;
    // t=0.6s: the dequeue found nothing.
    s.clock.advance(Duration::from_millis(500));
    settle().await;
    // t=1s: redelivered, second failure: the base backoff again, not 200ms.
    s.clock.advance(Duration::from_millis(400));
    until("failed again", || s.fake.seen().len() == 2).await;
    until("backoff", || s.states() == [WorkerState::Backoff]).await;
    s.clock.advance(base);
    until("dequeuing", || s.states() == [WorkerState::Dequeuing]).await;
    s.shutdown().await;
}

// req: spec 05 §3 (worker pool lifecycle); review: drop during backoff
#[tokio::test]
async fn dropping_the_pool_ends_a_backoff_at_once() {
    let mut s = Setup::new(1, &["service"]).await;
    s.fake.fail("f", 1);
    s.commit(eval("f", "service"));
    until("backoff", || s.states() == [WorkerState::Backoff]).await;
    let Setup {
        pool,
        pool_sup,
        clock,
        leader_sup,
        ..
    } = s;
    drop(pool);
    // No clock advance: the backoff is not waited out.
    until("stopped", || pool_sup.running() == 0).await;
    leader_sup
        .shutdown(&clock, Duration::from_secs(1))
        .await
        .unwrap();
}

fn names(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| (*s).to_owned()).collect()
}

// req: spec 05 §3 (scheduler workers: the leader pauses its 3n/4 oldest, plan Q123)
#[tokio::test]
async fn a_leading_pool_pauses_three_quarters() {
    let want = [0, 0, 1, 2, 3, 3, 4, 5, 6, 6, 7];
    for (n, paused) in want.iter().enumerate() {
        assert_eq!(leader_paused(n), *paused, "n = {n}");
    }
    let mut s = Setup::new(4, &["service"]).await;
    s.pool.set_leading(true);
    let leading = [
        WorkerState::Paused,
        WorkerState::Paused,
        WorkerState::Paused,
        WorkerState::Dequeuing,
    ];
    until("leader share paused", || s.states() == leading).await;
    // The unpaused one still schedules.
    s.commit(eval("a", "service"));
    until("processed", || s.fake.seen() == ["a"]).await;
    // A pool pause on top pauses them all; lifting it keeps the share.
    s.pool.set_paused(true);
    until("all paused", || s.states() == [WorkerState::Paused; 4]).await;
    s.pool.set_paused(false);
    until("share paused", || s.states() == leading).await;
    // Workers started while leading start paused.
    s.pool.reconfigure(2, names(&["batch"])).await;
    assert_eq!(s.states()[0], WorkerState::Paused);
    until("one paused", || {
        s.states() == [WorkerState::Paused, WorkerState::Dequeuing]
    })
    .await;
    s.pool.set_leading(false);
    until("resumed", || s.states() == [WorkerState::Dequeuing; 2]).await;
    s.shutdown().await;
}

// req: RFT-004 (raft cluster plan Q12: the workers follow leadership; a
// follower pauses them all, the leader its share)
#[tokio::test]
async fn a_pool_follows_leadership() {
    let s = Setup::new(4, &["service"]).await;
    let (lead, leadership) = tokio::sync::watch::channel(None);
    s.pool.follow(leadership);
    until("follower paused", || s.states() == [WorkerState::Paused; 4]).await;
    lead.send_replace(Some(2));
    let leading = [
        WorkerState::Paused,
        WorkerState::Paused,
        WorkerState::Paused,
        WorkerState::Dequeuing,
    ];
    until("leader share paused", || s.states() == leading).await;
    lead.send_replace(None);
    until("paused again", || s.states() == [WorkerState::Paused; 4]).await;
    // A closed watch ends the following; the pool stays as it was.
    lead.send_replace(Some(3));
    until("leading again", || s.states() == leading).await;
    drop(lead);
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: an unchanged update changes nothing, plan Q122)
#[tokio::test]
async fn an_unchanged_reconfigure_keeps_the_workers() {
    let mut s = Setup::new(2, &["service", "batch", "_core"]).await;
    let before = s.pool.statuses();
    assert_eq!(before[0].started, s.clock.now());
    s.clock.advance(Duration::from_secs(5));
    s.pool
        .reconfigure(2, names(&["_core", "batch", "service"]))
        .await;
    assert_eq!(s.pool.statuses(), before);
    assert_eq!(s.pool.config(), (2, names(&["service", "batch", "_core"])));
    assert_eq!(s.pool.enabled_schedulers(), ["service", "batch", "_core"]);
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: any other update replaces every worker, plan Q122)
#[tokio::test]
async fn a_changed_reconfigure_replaces_every_worker() {
    let mut s = Setup::new(2, &["service", "batch", "_core"]).await;
    let before: Vec<String> = s.pool.statuses().into_iter().map(|w| w.id).collect();
    s.clock.advance(Duration::from_secs(5));
    s.pool.reconfigure(2, names(&["service", "_core"])).await;
    let after = s.pool.statuses();
    assert_eq!(after.len(), 2);
    for w in &after {
        assert!(!before.contains(&w.id), "{} kept", w.id);
        assert_eq!(w.started, s.clock.now());
    }
    assert_eq!(s.pool.config(), (2, names(&["service", "_core"])));
    // A count change with the same names replaces them too.
    let ids: Vec<String> = after.into_iter().map(|w| w.id).collect();
    s.pool.reconfigure(3, names(&["service", "_core"])).await;
    let third: Vec<String> = s.pool.statuses().into_iter().map(|w| w.id).collect();
    assert_eq!(third.len(), 3);
    assert!(third.iter().all(|id| !ids.contains(id)));
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: a replaced worker finishes the evaluation in
// hand, plan Q122)
#[tokio::test]
async fn a_reconfigure_waits_for_the_evaluation_in_hand() {
    let mut s = Setup::new(1, &["service"]).await;
    s.commit(eval("hold", "service"));
    until("scheduling", || s.states() == [WorkerState::Scheduling]).await;
    {
        let reconfigure = s.pool.reconfigure(1, names(&["batch"]));
        tokio::pin!(reconfigure);
        tokio::select! {
            biased;
            () = &mut reconfigure => panic!("did not wait for the evaluation"),
            () = settle() => {}
        }
        s.fake.release.send_replace(true);
        reconfigure.await;
    }
    // Acked, not nacked: nothing is left in the broker, nothing redelivered.
    let stats = s.stats();
    assert_eq!((stats.total_unacked, stats.total_waiting), (0, 0));
    assert_eq!(s.fake.seen(), ["hold"]);
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: a replaced worker that is idle, paused or
// backing off stops at once, plan Q122)
#[tokio::test]
async fn a_reconfigure_stops_idle_paused_and_backing_off_workers() {
    let mut s = Setup::new(1, &["service"]).await;
    s.fake.fail("f", 1);
    s.commit(eval("f", "service"));
    until("backoff", || s.states() == [WorkerState::Backoff]).await;
    s.pool.reconfigure(1, names(&["batch"])).await;
    s.pool.set_paused(true);
    until("paused", || s.states() == [WorkerState::Paused]).await;
    s.pool.reconfigure(1, names(&["system"])).await;
    s.pool.set_paused(false);
    until("dequeuing", || s.states() == [WorkerState::Dequeuing]).await;
    s.pool.reconfigure(1, names(&["service"])).await;
    assert_eq!(s.pool.statuses().len(), 1);
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: a dropped reconfigure leaves the new
// workers running and the configuration in step with them, plan Q122)
#[tokio::test]
async fn a_dropped_reconfigure_keeps_the_new_workers() {
    let mut s = Setup::new(1, &["service"]).await;
    let old = s.pool.statuses()[0].id.clone();
    s.commit(eval("hold", "service"));
    until("scheduling", || s.states() == [WorkerState::Scheduling]).await;
    {
        let reconfigure = s.pool.reconfigure(2, names(&["service", "_core"]));
        tokio::pin!(reconfigure);
        tokio::select! {
            biased;
            () = &mut reconfigure => panic!("did not wait for the evaluation"),
            () = settle() => {}
        }
        // Dropped here, as when the client goes away mid-request.
    }
    let ids: Vec<String> = s.pool.statuses().into_iter().map(|w| w.id).collect();
    assert_eq!(ids.len(), 2);
    assert!(!ids.contains(&old));
    assert_eq!(s.pool.config(), (2, names(&["service", "_core"])));
    // The new workers schedule while the old one still holds its evaluation.
    s.commit(eval("next", "service"));
    until("next processed", || {
        s.fake.seen().contains(&"next".to_owned())
    })
    .await;
    // The old worker still finishes and acks its evaluation.
    s.fake.release.send_replace(true);
    until("acked", || s.settled()).await;
    assert_eq!(sorted(s.fake.seen()), ["hold", "next"]);
    // The same update again is a no-op that keeps the new workers.
    s.pool.reconfigure(2, names(&["_core", "service"])).await;
    let again: Vec<String> = s.pool.statuses().into_iter().map(|w| w.id).collect();
    assert_eq!(again, ids);
    s.shutdown().await;
}

// req: spec 05 §3 (scheduler workers: a pool that leads from the start lists
// its share paused before the workers first run, plan Q123)
#[tokio::test]
async fn a_pool_leading_from_the_start_lists_its_share_paused() {
    let mut s = Setup::new(0, &["service"]).await;
    s.restart(&WorkerConfig {
        num_schedulers: 4,
        enabled_schedulers: names(&["service"]),
        dequeue_timeout: DEQUEUE_TIMEOUT,
        leading: true,
        ..WorkerConfig::default()
    });
    // At once, without yielding to the workers.
    assert_eq!(
        s.states(),
        [
            WorkerState::Paused,
            WorkerState::Paused,
            WorkerState::Paused,
            WorkerState::Dequeuing
        ]
    );
    s.shutdown().await;
}
