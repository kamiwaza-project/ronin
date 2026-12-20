//! Variable paths, writes, check-and-set and locks (jobs HTTP API plan H14,
//! Q85–Q91; recorded scenario `variables.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_server::variables::{ERR_TOO_BIG, MAX_SIZE, check_path, check_size};
use ronin_structs::variable::Variable;

/// The raw recorded body of `step` in `variables`.
fn recorded(step: &str) -> String {
    let path = format!(
        "{}/../../fixtures/api/recorded/variables.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let all: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    all["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == step)
        .unwrap_or_else(|| panic!("no step {step}"))["response"]["body"]["raw"]
        .as_str()
        .unwrap()
        .to_owned()
}

// req: VAR-001 (the path rules and texts as recorded, plan Q87)
#[test]
fn variable_paths_as_recorded() {
    for ok in [
        "a/b",
        "a/b/",
        "nomad/jobs/j",
        "nomad/jobs",
        "nomad/job-templates/t",
        "~_-Z9",
        "nomadic/x",
    ] {
        assert_eq!(check_path(ok), Ok(()), "{ok}");
    }
    for (bad, step) in [
        ("a.b", "path-dot"),
        ("a@b", "path-at"),
        ("nomad/other", "path-nomad-other"),
    ] {
        let text = check_path(bad).unwrap_err();
        assert_eq!(format!("RPC Error:: 400,{text}"), recorded(step), "{bad}");
    }
    for bad in ["", "ä", "a b", "a%b", "nomad", "nomad/jobsx", "a\u{0}b"] {
        assert!(check_path(bad).is_err(), "{bad:?}");
    }
}

mod writes {
    use std::collections::BTreeMap;

    use std::time::Duration;

    use ronin_server::commit::{CommitError, VarConflict, VarOp, Write, apply};
    use ronin_server::node_pools::bootstrap;
    use ronin_state::StateStore;
    use ronin_structs::Namespace;
    use ronin_structs::variable::VariableLock;

    fn set(path: &str, cas: Option<u64>) -> Write {
        Write::SetVariable {
            namespace: "default".into(),
            path: path.into(),
            items: BTreeMap::from([("x".to_owned(), "1".to_owned())]).into(),
            cas,
            op: VarOp::Set { lock: None },
        }
    }

    // req: VAR-001 (check-and-set is decided in the write, against the
    // state the write sees: of two creates with `cas=0`, one wins; plan
    // Q89)
    #[test]
    fn cas_is_checked_in_the_write() {
        let mut store = StateStore::new();
        bootstrap(&mut store);
        let mut txn = store.txn(2).unwrap();
        let applied = apply(&mut txn, set("c", Some(0)), 7).unwrap();
        let v = applied.variable.unwrap();
        assert_eq!((v.create_index, v.modify_index, v.create_time), (2, 2, 7));
        txn.commit();
        let mut txn = store.txn(3).unwrap();
        assert!(matches!(
            apply(&mut txn, set("c", Some(0)), 8),
            Err(CommitError::Variable(c)) if matches!(&*c, VarConflict::Changed(v) if v.modify_index == 2 && v.items["x"] == "1")
        ));
        drop(txn);
        let mut txn = store.txn(3).unwrap();
        let v = apply(&mut txn, set("c", Some(2)), 9)
            .unwrap()
            .variable
            .unwrap();
        assert_eq!(
            (v.create_index, v.modify_index, v.create_time, v.modify_time),
            (2, 3, 7, 9)
        );
        txn.commit();
        let mut txn = store.txn(4).unwrap();
        assert!(matches!(
            apply(&mut txn, set("d", Some(5)), 9),
            Err(CommitError::Variable(c)) if *c == VarConflict::Missing { namespace: "default".into(), path: "d".into() }
        ));
        assert!(matches!(
            apply(&mut txn, Write::DeleteVariable { namespace: "default".into(), path: "c".into(), cas: Some(2) }, 9),
            Err(CommitError::Variable(c)) if matches!(*c, VarConflict::Changed(_))
        ));
        apply(
            &mut txn,
            Write::DeleteVariable {
                namespace: "default".into(),
                path: "c".into(),
                cas: Some(3),
            },
            9,
        )
        .unwrap();
        assert!(txn.state().variable("default", "c").is_none());
    }

    // req: VAR-001 (a namespace holding variables is not deleted, recorded
    // `delete-namespace-with-variables`; plan Q91)
    #[test]
    fn a_namespace_with_variables_is_not_deleted() {
        let mut store = StateStore::new();
        bootstrap(&mut store);
        let mut txn = store.txn(2).unwrap();
        txn.upsert_namespace(Namespace {
            name: "dev".into(),
            ..Default::default()
        });
        let mut w = set("k", None);
        if let Write::SetVariable { namespace, .. } = &mut w {
            *namespace = "dev".into();
        }
        apply(&mut txn, w, 1).unwrap();
        let refused = apply(
            &mut txn,
            Write::DeleteNamespace {
                name: "dev".into(),
                region: "global".into(),
            },
            1,
        );
        assert_eq!(
            refused.map(|_| ()).unwrap_err().to_string(),
            super::recorded("delete-namespace-with-variables")
        );
    }

    fn lock_op(path: &str, op: VarOp) -> Write {
        Write::SetVariable {
            namespace: "default".into(),
            path: path.into(),
            items: BTreeMap::new().into(),
            cas: None,
            op,
        }
    }

    fn lock(id: &str) -> VariableLock {
        VariableLock {
            id: id.into(),
            ttl: Duration::from_secs(10),
            lock_delay: Duration::from_secs(1),
        }
    }

    fn refusal(w: Result<ronin_server::commit::Applied, CommitError>) -> VarConflict {
        match w {
            Err(CommitError::Variable(c)) => *c,
            other => panic!("{other:?}"),
        }
    }

    // req: VAR-001 (locks are decided in the write: an acquire on a held
    // lock, a release with another ID, a write or delete while locked are
    // refused; a release keeps the items and the modify time; plan Q90)
    #[test]
    fn locks_are_decided_in_the_write() {
        let mut store = StateStore::new();
        bootstrap(&mut store);
        let mut txn = store.txn(2).unwrap();
        assert_eq!(
            refusal(apply(
                &mut txn,
                lock_op("l", VarOp::Release { id: "a".into() }),
                1
            )),
            VarConflict::Gone
        );
        apply(&mut txn, set("l", None), 5).unwrap();
        assert_eq!(
            refusal(apply(
                &mut txn,
                lock_op("l", VarOp::Release { id: "a".into() }),
                6
            )),
            VarConflict::Unlocked
        );
        let v = apply(&mut txn, lock_op("l", VarOp::Acquire(lock("a"))), 6)
            .unwrap()
            .variable
            .unwrap();
        assert_eq!(v.lock, Some(lock("a")));
        assert!(v.items.is_empty(), "the acquire's items replace the old");
        assert_eq!(v.modify_time, 6);
        let held = VarConflict::Held {
            namespace: "default".into(),
            path: "l".into(),
        };
        let locked = VarConflict::Locked {
            namespace: "default".into(),
            path: "l".into(),
        };
        assert_eq!(
            refusal(apply(&mut txn, lock_op("l", VarOp::Acquire(lock("b"))), 7)),
            held
        );
        assert_eq!(
            refusal(apply(
                &mut txn,
                lock_op("l", VarOp::Release { id: "b".into() }),
                7
            )),
            held
        );
        assert_eq!(refusal(apply(&mut txn, set("l", None), 7)), locked);
        assert_eq!(
            refusal(apply(
                &mut txn,
                Write::DeleteVariable {
                    namespace: "default".into(),
                    path: "l".into(),
                    cas: None
                },
                7
            )),
            locked
        );
        let mut by_holder = set("l", None);
        if let Write::SetVariable { op, .. } = &mut by_holder {
            *op = VarOp::Set {
                lock: Some("a".into()),
            };
        }
        let v = apply(&mut txn, by_holder, 8).unwrap().variable.unwrap();
        assert_eq!(
            v.lock.as_ref().map(|l| (l.ttl, l.lock_delay)),
            Some((Duration::from_secs(15), Duration::from_secs(15)))
        );
        let v = apply(&mut txn, lock_op("l", VarOp::Release { id: "a".into() }), 9)
            .unwrap()
            .variable
            .unwrap();
        assert_eq!((v.lock.clone(), v.modify_time), (None, 8));
        assert_eq!(v.items["x"], "1");
    }
}

mod lapse {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;

    use kiyome_core::Env;
    use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
    use ronin_server::commit::{VarOp, Write, apply, report, writes_of};
    use ronin_server::node_pools::bootstrap;
    use ronin_server::variables::{LockLapse, LockTimers};
    use ronin_server::{Leader, LeaderConfig};
    use ronin_state::StateStore;
    use ronin_structs::variable::{Variable, VariableLock};

    const S: Duration = Duration::from_secs(1);

    fn locked(path: &str, id: &str) -> Variable {
        Variable {
            lock: Some(VariableLock {
                id: id.into(),
                ttl: 10 * S,
                lock_delay: S,
            }),
            ..Variable::zero("default", path)
        }
    }

    fn lapse(path: &str, id: &str) -> LockLapse {
        lapse_at(path, id, 0)
    }

    fn lapse_at(path: &str, id: &str, modify_index: u64) -> LockLapse {
        LockLapse {
            namespace: "default".into(),
            path: path.into(),
            id: id.into(),
            modify_index,
        }
    }

    // req: VAR-001 (a lock not renewed lapses 2 × TTL + LockDelay after
    // its acquire: 21 s for 10 s and 1 s; plan Q90)
    #[test]
    fn the_lock_lapses_after_twice_the_ttl_and_the_delay() {
        let mut t = LockTimers::default();
        t.committed(&locked("l", "a"), 5 * S);
        assert_eq!(t.next_deadline(), Some(26 * S));
        t.tick((26 * S).checked_sub(Duration::from_nanos(1)).unwrap());
        assert_eq!(t.take(), Vec::<LockLapse>::new());
        t.tick(26 * S);
        assert_eq!(t.take(), [lapse("l", "a")]);
        assert_eq!(t.next_deadline(), None);
    }

    // req: VAR-001 (a renew restarts the lapse, plan Q90)
    #[test]
    fn a_renew_restarts_the_ttl() {
        let mut t = LockTimers::default();
        t.committed(&locked("l", "a"), Duration::ZERO);
        assert!(t.renew("default", "l", "a", 15 * S));
        assert!(!t.renew("default", "l", "b", 15 * S), "another lock's ID");
        assert!(!t.renew("default", "m", "a", 15 * S), "no such lock");
        t.tick(21 * S);
        assert_eq!(t.take(), Vec::<LockLapse>::new());
        assert_eq!(t.next_deadline(), Some(36 * S));
    }

    // req: VAR-001 (once a lock is due, a renew is too late, plan Q90)
    #[test]
    fn a_renew_after_expiry_is_refused() {
        let mut t = LockTimers::default();
        t.committed(&locked("l", "a"), Duration::ZERO);
        t.tick(21 * S);
        assert!(!t.renew("default", "l", "a", 21 * S));
        assert_eq!(t.take(), [lapse("l", "a")]);
    }

    // req: VAR-001 (a released lock, or one replaced, is not lapsed; plan
    // Q90)
    #[test]
    fn a_released_lock_is_not_tracked() {
        let mut t = LockTimers::default();
        t.committed(&locked("l", "a"), Duration::ZERO);
        t.committed(&Variable::zero("default", "l"), S);
        assert_eq!(t.next_deadline(), None);
        t.committed(&locked("l", "b"), 2 * S);
        assert_eq!(t.next_deadline(), Some(23 * S));
    }

    // req: VAR-001 (a new leader restarts the lapse of every lock in the
    // state, plan Q90)
    #[test]
    fn a_new_leader_tracks_the_locks_it_finds() {
        let clock = FakeClock::default();
        let env = Env::new(
            Arc::new(clock.clone()),
            Arc::new(SeededRng::new(1)),
            Arc::new(SeqIdGen::default()),
        );
        let mut leader = Leader::new(LeaderConfig::default(), &env);
        let mut store = StateStore::new();
        bootstrap(&mut store);
        let mut txn = store.txn(2).unwrap();
        txn.upsert_variable(locked("l", "a"));
        txn.upsert_variable(Variable::zero("default", "free"));
        txn.commit();
        clock.advance(5 * S);
        leader.establish(&store.reader().snapshot());
        assert_eq!(leader.next_deadline(), Some(26 * S));
    }

    // req: VAR-001 (the dev agent's leader clears a lapsed lock: the lock
    // goes, the items and modify time stay; a lapse of a lock replaced
    // since changes nothing; an acquire right after the lapse holds; plan
    // Q90)
    #[test]
    fn an_expired_lock_is_released() {
        let clock = FakeClock::default();
        let env = Env::new(
            Arc::new(clock.clone()),
            Arc::new(SeededRng::new(1)),
            Arc::new(SeqIdGen::default()),
        );
        let mut leader = Leader::new(LeaderConfig::default(), &env);
        let mut store = StateStore::new();
        bootstrap(&mut store);
        leader.establish(&store.reader().snapshot());
        let acquire = |id: &str| Write::SetVariable {
            namespace: "default".into(),
            path: "l".into(),
            items: BTreeMap::from([("x".to_owned(), "1".to_owned())]).into(),
            cas: None,
            op: VarOp::Acquire(VariableLock {
                id: id.into(),
                ttl: 10 * S,
                lock_delay: S,
            }),
        };
        let mut txn = store.txn(2).unwrap();
        let applied = apply(&mut txn, acquire("a"), 7).unwrap();
        txn.commit();
        report(&mut leader, &applied, 2);
        clock.advance(21 * S);
        leader.tick_with(&store.reader().snapshot());
        let writes = writes_of(leader.take_outbox(), &SeqIdGen::default());
        assert_eq!(writes, [Write::LapseLocks(vec![lapse_at("l", "a", 2)])]);
        for (index, write) in (3..).zip(writes) {
            let mut txn = store.txn(index).unwrap();
            apply(&mut txn, write, 99).unwrap();
            txn.commit();
        }
        let s = store.reader().snapshot();
        let v = s.variable("default", "l").unwrap();
        assert_eq!(
            (v.lock.clone(), v.modify_time, v.modify_index),
            (None, 7, 3)
        );
        assert_eq!(v.items["x"], "1");
        // A lapse of a lock no longer held changes nothing.
        let mut txn = store.txn(4).unwrap();
        apply(&mut txn, acquire("b"), 8).unwrap();
        apply(&mut txn, Write::LapseLocks(vec![lapse_at("l", "a", 2)]), 9).unwrap();
        assert_eq!(
            txn.state()
                .variable("default", "l")
                .unwrap()
                .lock
                .as_ref()
                .map(|l| l.id.as_str()),
            Some("b")
        );
        apply(&mut txn, Write::LapseLocks(vec![lapse("gone", "a")]), 9).unwrap();
    }
}

// req: VAR-001 (keys and values together up to 64 KiB, observed; plan Q88)
#[test]
fn the_size_limit_is_64_kib() {
    assert_eq!(MAX_SIZE, 65_536);
    let sized = |n: usize| Variable {
        items: [("x".to_owned(), "a".repeat(n))].into(),
        ..Variable::default()
    };
    assert_eq!(check_size(&sized(65_535)), Ok(()));
    assert_eq!(check_size(&sized(65_536)), Err(ERR_TOO_BIG));
    assert_eq!(check_size(&sized(0)), Ok(()));
}

mod minors {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use ronin_server::commit::{VarOp, Write, apply};
    use ronin_server::node_pools::bootstrap;
    use ronin_server::variables::LockTimers;
    use ronin_state::StateStore;
    use ronin_structs::variable::VariableLock;

    const S: Duration = Duration::from_secs(1);

    // req: VAR-001 (a lock written again by its holder after it fell due
    // is not cleared by the lapse taken before; H14 minor)
    #[test]
    fn a_holder_write_outlives_a_stale_lapse() {
        let mut store = StateStore::new();
        bootstrap(&mut store);
        let mut t = LockTimers::default();
        let mut txn = store.txn(2).unwrap();
        let v = apply(
            &mut txn,
            Write::SetVariable {
                namespace: "default".into(),
                path: "l".into(),
                items: BTreeMap::from([("x".to_owned(), "1".to_owned())]).into(),
                cas: None,
                op: VarOp::Acquire(VariableLock {
                    id: "a".into(),
                    ttl: 10 * S,
                    lock_delay: S,
                }),
            },
            1,
        )
        .unwrap()
        .variable
        .unwrap();
        txn.commit();
        t.committed(&v, Duration::ZERO);
        t.tick(21 * S);
        let lapses = t.take();
        // The holder writes before the lapse commits.
        let mut txn = store.txn(3).unwrap();
        let v = apply(
            &mut txn,
            Write::SetVariable {
                namespace: "default".into(),
                path: "l".into(),
                items: BTreeMap::from([("x".to_owned(), "2".to_owned())]).into(),
                cas: None,
                op: VarOp::Set {
                    lock: Some("a".into()),
                },
            },
            2,
        )
        .unwrap()
        .variable
        .unwrap();
        txn.commit();
        t.committed(&v, 21 * S);
        let mut txn = store.txn(4).unwrap();
        apply(&mut txn, Write::LapseLocks(lapses), 3).unwrap();
        assert!(txn.state().variable("default", "l").unwrap().lock.is_some());
        assert_eq!(t.next_deadline(), Some(21 * S + 30 * S + 15 * S));
    }

    // req: SEC-004 (a variable write never prints its item values through
    // `Debug`; H14 minor)
    #[test]
    fn a_variable_write_debug_hides_values() {
        let w = Write::SetVariable {
            namespace: "default".into(),
            path: "l".into(),
            items: BTreeMap::from([("pass".to_owned(), "hunter2".to_owned())]).into(),
            cas: None,
            op: VarOp::Set { lock: None },
        };
        let printed = format!("{w:?}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(printed.contains("pass"), "{printed}");
    }
}
