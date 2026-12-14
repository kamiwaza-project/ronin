//! Variable paths, writes, check-and-set and locks (jobs HTTP API plan H14,
//! Q85–Q91; recorded scenario `variables.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_server::variables::check_path;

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
            items: BTreeMap::from([("x".to_owned(), "1".to_owned())]),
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
            items: BTreeMap::new(),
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
