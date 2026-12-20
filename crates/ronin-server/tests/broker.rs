//! Evaluation broker: ordering, per-job serialization, ack/nack, delivery
//! limit, nack timeout, delayed evaluations (spec 05 §3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use kiyome_core::Clock as _;
use kiyome_testkit::{FakeClock, SeqIdGen};
use proptest::prelude::*;
use ronin_server::{AckError, Broker, BrokerConfig, BrokerStats, Delivery};
use ronin_structs::Evaluation;
use ronin_structs::go::GoTime;

const ALL: &[&str] = &["service", "batch", "system", "sysbatch", "_core"];

fn broker() -> (Broker, FakeClock) {
    let clock = FakeClock::default();
    let mut b = Broker::new(
        BrokerConfig::default(),
        Arc::new(clock.clone()),
        Arc::new(SeqIdGen::default()),
    );
    b.set_enabled(true);
    (b, clock)
}

fn eval(id: &str, kind: &str, job: &str, priority: i64) -> Evaluation {
    Evaluation {
        id: id.into(),
        r#type: kind.into(),
        namespace: "default".into(),
        job_id: job.into(),
        priority,
        ..Default::default()
    }
}

fn ids(b: &mut Broker, schedulers: &[&str]) -> Vec<String> {
    let mut out = Vec::new();
    while let Some(d) = b.dequeue(schedulers) {
        out.push(d.eval.id.clone());
    }
    out
}

fn secs(s: u64) -> Duration {
    Duration::from_secs(s)
}

// req: spec 05 §3 (eval broker ordering)
#[test]
fn dequeues_by_priority_then_enqueue_order() {
    let (mut b, _) = broker();
    b.enqueue(eval("a", "service", "j1", 50));
    b.enqueue(eval("b", "service", "j2", 70));
    b.enqueue(eval("c", "batch", "j3", 70));
    b.enqueue(eval("d", "service", "j4", 50));
    b.enqueue(eval("e", "system", "j5", 90));

    // Only the requested types.
    assert_eq!(ids(&mut b, &["service", "batch"]), ["b", "c", "a", "d"]);
    assert_eq!(ids(&mut b, &["batch"]), Vec::<String>::new());
    assert_eq!(ids(&mut b, ALL), ["e"]);
    assert!(b.dequeue(&[]).is_none());
}

// req: spec 05 §3 (eval broker)
#[test]
fn a_disabled_broker_accepts_nothing_and_disabling_drops_everything() {
    let clock = FakeClock::default();
    let mut b = Broker::new(
        BrokerConfig::default(),
        Arc::new(clock),
        Arc::new(SeqIdGen::default()),
    );
    assert!(!b.enabled());
    assert!(!b.enqueue(eval("a", "service", "j", 50)));

    b.set_enabled(true);
    assert!(b.enabled());
    assert!(b.enqueue(eval("a", "service", "j", 50)));
    // The same id again is ignored.
    assert!(!b.enqueue(eval("a", "service", "j", 50)));
    b.enqueue(eval("b", "service", "j", 50));
    let d = b.dequeue(ALL).unwrap();

    b.set_enabled(false);
    assert_eq!(b.stats(), BrokerStats::default());
    assert_eq!(
        b.ack("a", &d.token),
        Err(AckError::NotOutstanding("a".into()))
    );
    assert_eq!(b.next_deadline(), None);
}

// req: spec 05 §3 (eval broker), nomad.nomad.broker.total_pending
#[test]
fn one_evaluation_per_job_at_a_time() {
    let (mut b, _) = broker();
    b.enqueue(eval("a", "service", "web", 50));
    b.enqueue(eval("b", "service", "web", 50));
    b.enqueue(eval("c", "service", "web", 80));
    // Same job id in another namespace, and jobless core evaluations.
    b.enqueue(Evaluation {
        namespace: "other".into(),
        ..eval("d", "service", "web", 50)
    });
    b.enqueue(eval("gc1", "_core", "", 50));
    b.enqueue(eval("gc2", "_core", "", 50));

    let s = b.stats();
    assert_eq!((s.total_ready, s.total_pending), (4, 2));
    assert_eq!(s.by_scheduler["service"], (2, 0));

    let first = b.dequeue(&["service"]).unwrap();
    assert_eq!(first.eval.id, "a");
    assert_eq!(ids(&mut b, &["service"]), ["d"]);
    assert_eq!(ids(&mut b, &["_core"]), ["gc1", "gc2"]);

    // Acking `a` releases the job: the highest priority pending one is next.
    b.ack("a", &first.token).unwrap();
    let next = b.dequeue(&["service"]).unwrap();
    assert_eq!(next.eval.id, "c");
    assert!(b.dequeue(&["service"]).is_none());
    b.ack("c", &next.token).unwrap();
    assert_eq!(ids(&mut b, &["service"]), ["b"]);
}

// req: spec 05 §3 (ack/nack)
#[test]
fn ack_and_nack_check_the_delivery() {
    let (mut b, _) = broker();
    b.enqueue(eval("a", "service", "j", 50));
    b.enqueue(eval("b", "service", "k", 50));
    assert_eq!(
        b.ack("a", "x").unwrap_err().to_string(),
        "evaluation a is not outstanding"
    );
    assert_eq!(b.ack("zz", "x"), Err(AckError::NotOutstanding("zz".into())));

    let d = b.dequeue(ALL).unwrap();
    assert_eq!(b.outstanding("a"), Some(d.token.as_str()));
    assert_eq!(b.outstanding("b"), None);
    assert_eq!(b.outstanding("zz"), None);
    let e = b.nack("a", "wrong").unwrap_err();
    assert_eq!(
        e.to_string(),
        "token does not match the delivery of evaluation a"
    );
    b.ack("a", &d.token).unwrap();
    assert_eq!(
        b.ack("a", &d.token),
        Err(AckError::NotOutstanding("a".into()))
    );
    assert_eq!(b.stats().total_unacked, 0);
}

// req: spec 05 §3 (delivery limit, at-least-once)
#[test]
fn nacks_redeliver_after_a_delay_until_the_delivery_limit() {
    let (mut b, clock) = broker();
    b.enqueue(eval("a", "service", "web", 50));
    b.enqueue(eval("next", "service", "web", 50));

    let d1 = b.dequeue(ALL).unwrap();
    b.nack("a", &d1.token).unwrap();
    // Waiting for the first redelivery delay, still holding the job.
    let s = b.stats();
    assert_eq!((s.total_waiting, s.total_pending, s.total_ready), (1, 1, 0));
    assert_eq!(b.next_deadline(), Some(secs(1)));
    assert!(b.dequeue(ALL).is_none());

    clock.advance(secs(1));
    let d2 = b.dequeue(ALL).unwrap();
    assert_eq!(d2.eval.id, "a");
    assert_ne!(d2.token, d1.token);
    // The old token is dead.
    assert_eq!(
        b.ack("a", &d1.token),
        Err(AckError::TokenMismatch("a".into()))
    );

    b.nack("a", &d2.token).unwrap();
    clock.advance(secs(19));
    assert!(b.dequeue(ALL).is_none());
    clock.advance(secs(1));
    let d3 = b.dequeue(ALL).unwrap();
    assert_eq!(d3.eval.id, "a");

    // Third delivery nacked: the limit is reached.
    b.nack("a", &d3.token).unwrap();
    let failed = b.take_failed();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].id, "a");
    assert_eq!(
        b.take_failed(),
        [] as [std::sync::Arc<ronin_structs::Evaluation>; 0]
    );
    // The job moves on.
    assert_eq!(ids(&mut b, ALL), ["next"]);
}

// req: spec 05 §3 (nack timeouts, fake clock)
#[test]
fn unacked_deliveries_time_out_as_nacks() {
    let (mut b, clock) = broker();
    let config = BrokerConfig {
        delivery_limit: 2,
        ..BrokerConfig::default()
    };
    assert_eq!(config.nack_timeout, secs(60));
    let mut b2 = Broker::new(
        config,
        Arc::new(clock.clone()),
        Arc::new(SeqIdGen::default()),
    );
    b2.set_enabled(true);

    for b in [&mut b, &mut b2] {
        b.enqueue(eval("a", "service", "j", 50));
        assert!(b.dequeue(ALL).is_some());
        assert_eq!(b.next_deadline(), Some(clock.monotonic() + secs(60)));
    }
    clock.advance(secs(59));
    b.tick();
    assert_eq!(b.stats().total_unacked, 1);

    clock.advance(secs(1));
    b.tick();
    assert_eq!(b.outstanding("a"), None);
    assert_eq!(b.stats().total_waiting, 1);
    clock.advance(secs(1));
    let again = b.dequeue(ALL).unwrap();
    b.ack("a", &again.token).unwrap();

    // With a limit of 2, the second timeout fails the evaluation. `b2`
    // notices its timeout only now, so its redelivery delay starts now.
    b2.tick();
    assert!(b2.dequeue(ALL).is_none());
    clock.advance(secs(1));
    let d = b2.dequeue(ALL).unwrap();
    assert_eq!(d.eval.id, "a");
    clock.advance(secs(60));
    b2.tick();
    assert_eq!(b2.take_failed().len(), 1);
    assert_eq!(b2.stats(), BrokerStats::default());
}

// req: spec 05 §3 (delayed evals)
#[test]
fn delayed_evaluations_wait_without_holding_their_job() {
    let (mut b, clock) = broker();
    let now = clock.now().as_second();
    b.enqueue(Evaluation {
        wait_until: GoTime::from_unix(now + 30, 0),
        ..eval("until", "service", "web", 50)
    });
    b.enqueue(Evaluation {
        wait: 10_000_000_000,
        ..eval("wait", "batch", "other", 50)
    });
    // In the past: no wait.
    b.enqueue(Evaluation {
        wait_until: GoTime::from_unix(now - 5, 0),
        ..eval("past", "service", "late", 50)
    });
    b.enqueue(eval("now", "service", "web", 40));

    assert_eq!(b.stats().total_waiting, 2);
    assert_eq!(b.next_deadline(), Some(secs(10)));
    let now_d = b.dequeue(&["service"]).unwrap();
    assert_eq!(now_d.eval.id, "past");
    let web = b.dequeue(&["service"]).unwrap();
    assert_eq!(web.eval.id, "now");

    clock.advance(secs(10));
    assert_eq!(ids(&mut b, &["batch"]), ["wait"]);

    // Due while its job is busy: it queues behind it.
    clock.advance(secs(20));
    b.tick();
    assert_eq!(b.stats().total_pending, 1);
    b.ack("now", &web.token).unwrap();
    assert_eq!(ids(&mut b, &["service"]), ["until"]);
}

// req: spec 05 §3 (eval broker metrics)
#[test]
fn stats_count_every_state() {
    let (mut b, _) = broker();
    b.enqueue(eval("a", "service", "j", 50));
    b.enqueue(eval("b", "service", "j", 50));
    b.enqueue(eval("c", "batch", "k", 50));
    b.enqueue(Evaluation {
        wait: 1,
        ..eval("d", "batch", "l", 50)
    });
    let _ = b.dequeue(&["service"]).unwrap();
    assert_eq!(
        b.stats(),
        BrokerStats {
            total_waiting: 1,
            total_pending: 1,
            total_ready: 1,
            total_unacked: 1,
            by_scheduler: BTreeMap::from([("batch".into(), (1, 0)), ("service".into(), (0, 1))]),
        }
    );
}

// req: spec 05 §3 (eval broker metrics: the totals the metrics route reads
// under the leader lock, without the per-scheduler map; H17 review)
#[test]
fn totals_count_every_state_without_the_per_scheduler_map() {
    let (mut b, _) = broker();
    for job in ["u1", "u2", "u3", "u4"] {
        b.enqueue(eval(job, "service", job, 50));
    }
    for _ in 0..4 {
        let _ = b.dequeue(&["service"]).unwrap();
    }
    b.enqueue(eval("p1", "service", "u1", 50));
    b.enqueue(eval("p2", "service", "u1", 50));
    for job in ["r1", "r2", "r3"] {
        b.enqueue(eval(job, "batch", job, 50));
    }
    b.enqueue(Evaluation {
        wait: 1,
        ..eval("w", "batch", "w", 50)
    });
    let totals = b.totals();
    assert_eq!(
        totals,
        BrokerStats {
            total_waiting: 1,
            total_pending: 2,
            total_ready: 3,
            total_unacked: 4,
            by_scheduler: BTreeMap::new(),
        }
    );
    assert_eq!(
        BrokerStats {
            by_scheduler: BTreeMap::new(),
            ..b.stats()
        },
        totals
    );
}

#[derive(Debug, Clone)]
enum Op {
    Enqueue { job: u8, priority: i64, wait: bool },
    Dequeue,
    Ack(usize),
    Nack(usize),
    Advance(u64),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0u8..4, 1i64..4, any::<bool>()).prop_map(|(job, p, wait)| Op::Enqueue {
            job,
            priority: p * 10,
            wait
        }),
        Just(Op::Dequeue),
        (0usize..4).prop_map(Op::Ack),
        (0usize..4).prop_map(Op::Nack),
        (0u64..90).prop_map(Op::Advance),
    ]
}

proptest! {
    // req: spec 05 §3 (at-least-once, one evaluation per job)
    #[test]
    fn every_evaluation_is_acked_or_failed_and_jobs_never_overlap(
        ops in prop::collection::vec(op(), 0..80)
    ) {
        let (mut b, clock) = broker();
        let mut enqueued = BTreeSet::new();
        let mut held: Vec<Delivery> = Vec::new();
        let mut acked = BTreeSet::new();
        let check = |held: &[Delivery]| {
            let jobs: BTreeSet<_> = held.iter().map(|d| d.eval.job_id.clone()).collect();
            jobs.len() == held.len()
        };
        let mut n = 0;
        for op in ops {
            match op {
                Op::Enqueue { job, priority, wait } => {
                    n += 1;
                    let id = format!("e{n}");
                    let mut e = eval(&id, "service", &format!("j{job}"), priority);
                    if wait {
                        e.wait = 5_000_000_000;
                    }
                    prop_assert!(b.enqueue(e));
                    enqueued.insert(id);
                }
                Op::Dequeue => {
                    if let Some(d) = b.dequeue(ALL) {
                        held.push(d);
                    }
                }
                Op::Ack(i) | Op::Nack(i) if i < held.len() => {
                    let d = held.remove(i);
                    let r = if matches!(op, Op::Ack(_)) {
                        b.ack(&d.eval.id, &d.token).map(|()| true)
                    } else {
                        b.nack(&d.eval.id, &d.token).map(|()| false)
                    };
                    // A delivery that timed out meanwhile is refused.
                    if r == Ok(true) {
                        acked.insert(d.eval.id.clone());
                    }
                }
                Op::Ack(_) | Op::Nack(_) => {}
                Op::Advance(s) => clock.advance(secs(s)),
            }
            held.retain(|d| b.outstanding(&d.eval.id) == Some(d.token.as_str()));
            prop_assert!(check(&held), "two deliveries of one job: {held:?}");
        }

        // Drain: ack everything that comes out.
        for _ in 0..1000 {
            while let Some(d) = b.dequeue(ALL) {
                b.ack(&d.eval.id, &d.token).unwrap();
                prop_assert!(acked.insert(d.eval.id.clone()), "acked twice");
            }
            held.clear();
            match b.next_deadline() {
                Some(due) => clock.advance(due.saturating_sub(clock.monotonic())),
                None => break,
            }
        }
        let failed: BTreeSet<String> = b.take_failed().iter().map(|e| e.id.clone()).collect();
        prop_assert!(acked.is_disjoint(&failed));
        let done: BTreeSet<String> = acked.union(&failed).cloned().collect();
        prop_assert_eq!(done, enqueued);
        prop_assert_eq!(b.stats(), BrokerStats::default());
    }
}

// req: spec 05 §3 (delayed evals); review: malformed WaitUntil
#[test]
fn wait_until_outside_the_calendar_or_malformed_does_not_hang() {
    let (mut b, clock) = broker();
    let now = clock.now().as_second();
    let at = |id: &str, job: &str, sec: i64, nsec: u32| Evaluation {
        wait_until: GoTime {
            sec,
            nsec,
            offset_min: -1,
        },
        ..eval(id, "service", job, 50)
    };
    // Long before the calendar's range: no wait (and no overflow).
    b.enqueue(at("ancient", "j1", i64::MIN, 0));
    // A bad nanosecond field on a past time: no wait.
    b.enqueue(at(
        "bad-nsec",
        "j2",
        GoTime::from_unix(now - 5, 0).sec,
        2_000_000_000,
    ));
    // A bad nanosecond field on a future time: waits for the seconds.
    b.enqueue(at(
        "bad-nsec-later",
        "j3",
        GoTime::from_unix(now + 30, 0).sec,
        u32::MAX,
    ));
    // Beyond the calendar: waits (for good).
    b.enqueue(at("far", "j4", i64::MAX, 0));
    // A negative Wait is no wait.
    b.enqueue(Evaluation {
        wait: -5,
        ..eval("negative", "service", "j5", 50)
    });

    assert_eq!(ids(&mut b, ALL), ["ancient", "bad-nsec", "negative"]);
    clock.advance(secs(30));
    assert_eq!(ids(&mut b, ALL), ["bad-nsec-later"]);
    assert_eq!(b.stats().total_waiting, 1);
}

// req: spec 05 §3 (nack timeouts); review: ack racing the timer
#[test]
fn a_delivery_past_its_nack_timeout_cannot_be_settled() {
    let (mut b, clock) = broker();
    b.enqueue(eval("a", "service", "j", 50));
    b.enqueue(eval("b", "service", "k", 50));
    let da = b.dequeue(ALL).unwrap();
    let db = b.dequeue(ALL).unwrap();
    clock.advance(secs(60));
    // No tick in between: ack and nack still see the timeout.
    assert_eq!(
        b.ack("a", &da.token),
        Err(AckError::NotOutstanding("a".into()))
    );
    assert_eq!(
        b.nack("b", &db.token),
        Err(AckError::NotOutstanding("b".into()))
    );
    assert_eq!(b.stats().total_waiting, 2);
}

// req: spec 05 §3 (eval broker ordering)
#[test]
fn extreme_priorities_order_correctly() {
    let (mut b, _) = broker();
    b.enqueue(eval("min", "service", "j1", i64::MIN));
    b.enqueue(eval("max", "batch", "j2", i64::MAX));
    b.enqueue(eval("zero", "service", "j3", 0));
    assert_eq!(ids(&mut b, ALL), ["max", "zero", "min"]);
}

// req: API-009 (`PauseEvalBroker`: a paused broker hands out nothing and
// keeps what it has; jobs HTTP API plan Q96)
#[test]
fn a_paused_broker_hands_out_nothing() {
    let (mut b, _) = broker();
    b.enqueue(eval("e1", "service", "j1", 50));
    b.set_paused(true);
    assert!(b.paused());
    assert_eq!(ids(&mut b, ALL), Vec::<String>::new());
    b.enqueue(eval("e2", "service", "j2", 60));
    assert_eq!(b.stats().total_ready, 2);
}

// req: API-009 (unpausing hands out what waited, in priority order; plan
// Q96)
#[test]
fn unpausing_resumes_in_order() {
    let (mut b, _) = broker();
    b.set_paused(true);
    b.enqueue(eval("e1", "service", "j1", 50));
    b.enqueue(eval("e2", "service", "j2", 60));
    b.set_paused(false);
    assert_eq!(ids(&mut b, ALL), ["e2", "e1"]);
}

// req: API-009 (a delivery made before a pause can still be acked or
// nacked; a nacked one waits, ready, until the broker resumes; plan Q96,
// H15 minor)
#[test]
fn deliveries_before_a_pause_still_ack_and_nack() {
    let (mut b, clock) = broker();
    b.enqueue(eval("e1", "service", "j1", 50));
    b.enqueue(eval("e2", "service", "j2", 50));
    let d1 = b.dequeue(ALL).unwrap();
    let d2 = b.dequeue(ALL).unwrap();
    b.set_paused(true);
    b.ack(&d1.eval.id, &d1.token).unwrap();
    b.nack(&d2.eval.id, &d2.token).unwrap();
    assert_eq!(ids(&mut b, ALL), Vec::<String>::new());
    b.set_paused(false);
    // After its redelivery delay.
    clock.advance(BrokerConfig::default().initial_redelivery_delay + secs(1));
    assert_eq!(ids(&mut b, ALL), ["e2"]);
}

// req: API-009 (a nack timeout fires while paused: the evaluation goes back
// to ready and is handed out once the broker resumes; plan Q96, H15 minor)
#[test]
fn a_nack_timeout_while_paused_waits_for_the_resume() {
    let (mut b, clock) = broker();
    b.enqueue(eval("e1", "service", "j1", 50));
    let d = b.dequeue(ALL).unwrap();
    b.set_paused(true);
    clock.advance(BrokerConfig::default().nack_timeout + secs(1));
    b.tick();
    assert_eq!(b.stats().total_unacked, 0);
    assert_eq!(ids(&mut b, ALL), Vec::<String>::new());
    b.set_paused(false);
    clock.advance(secs(60));
    let again = b.dequeue(ALL).unwrap();
    assert_eq!(again.eval.id, d.eval.id);
    assert_ne!(again.token, d.token);
}
