//! Namespace writes: validation, hash, upsert and delete (jobs HTTP API plan
//! H13, Q79–Q82; recorded scenario `namespaces.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use ronin_server::commit::{CommitError, Write, apply};
use ronin_server::namespaces::{default_namespace, namespace_hash, validate};
use ronin_server::node_pools::bootstrap;
use ronin_state::StateStore;
use ronin_structs::{Job, Namespace};

/// The raw recorded body of `step` in `namespaces`.
fn recorded(step: &str) -> String {
    let path = format!(
        "{}/../../fixtures/api/recorded/namespaces.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let all: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    all["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == step)
        .unwrap()["response"]["body"]["raw"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn ns(name: &str) -> Namespace {
    Namespace {
        name: name.into(),
        ..Default::default()
    }
}

// req: API-003 (a namespace's name and quota, as recorded: 500 texts;
// `default` may be written; plan Q81)
#[test]
fn validation_as_recorded() {
    for (name, step) in [
        ("bad name!", "bad-name"),
        ("under_score", "underscore"),
        ("", "empty-name"),
    ] {
        assert_eq!(validate(&ns(name)), Err(recorded(step)), "{name:?}");
    }
    assert_eq!(
        validate(&Namespace {
            quota: "gold".into(),
            ..ns("q")
        }),
        Err(recorded("quota"))
    );
    let long = "a".repeat(128);
    for ok in ["dev", "a-B-9", "default", long.as_str()] {
        assert_eq!(validate(&ns(ok)), Ok(()), "{ok}");
    }
    assert!(validate(&ns(&"a".repeat(129))).is_err());
}

// req: API-002 (a namespace's hash follows its content, not its indexes or
// meta order; `default` is hashed; plan Q79, provisional derivation)
#[test]
fn the_hash_follows_the_namespace() {
    let meta = |pairs: &[(&str, &str)]| {
        Some(
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect::<IndexMap<_, _>>(),
        )
    };
    let base = Namespace {
        description: "d".into(),
        meta: meta(&[("a", "1"), ("b", "2")]),
        ..ns("dev")
    };
    let h = namespace_hash(&base);
    assert_eq!(h.len(), 32);
    assert_eq!(
        namespace_hash(&Namespace {
            meta: meta(&[("b", "2"), ("a", "1")]),
            modify_index: 9,
            ..base.clone()
        }),
        h
    );
    for other in [
        Namespace {
            description: "x".into(),
            ..base.clone()
        },
        Namespace {
            meta: None,
            ..base.clone()
        },
        Namespace {
            name: "api".into(),
            ..base.clone()
        },
        Namespace {
            quota: "q".into(),
            ..base.clone()
        },
    ] {
        assert_ne!(namespace_hash(&other), h, "{other:?}");
    }
    let d = default_namespace();
    assert_eq!(
        (
            d.name.as_str(),
            d.description.as_str(),
            d.hash.map(|h| h.0.len())
        ),
        ("default", "Default shared namespace", Some(32))
    );
}

fn store() -> StateStore {
    let mut store = StateStore::new();
    bootstrap(&mut store);
    store
}

fn write(store: &mut StateStore, w: Write) -> Result<u64, CommitError> {
    let mut txn = store.next_txn();
    let index = txn.index();
    apply(&mut txn, w, 0)?;
    txn.commit();
    Ok(index)
}

// req: API-002 (an upsert stamps the indexes, keeps CreateIndex and
// hashes; `default` may be updated; an invalid one is refused in the
// write too)
#[test]
fn upserts_keep_create_index() {
    let mut store = store();
    let first = write(&mut store, Write::UpsertNamespace(Box::new(ns("dev")))).unwrap();
    let second = write(
        &mut store,
        Write::UpsertNamespace(Box::new(Namespace {
            description: "changed".into(),
            ..ns("dev")
        })),
    )
    .unwrap();
    let s = store.reader().snapshot();
    let dev = s.namespace("dev").unwrap();
    assert_eq!((dev.create_index, dev.modify_index), (first, second));
    assert_eq!(dev.hash.as_ref().map(|h| h.0.len()), Some(32));
    let index = write(
        &mut store,
        Write::UpsertNamespace(Box::new(Namespace {
            description: "mine".into(),
            ..ns("default")
        })),
    )
    .unwrap();
    let s = store.reader().snapshot();
    let d = s.namespace("default").unwrap();
    assert_eq!(
        (d.create_index, d.modify_index, d.description.as_str()),
        (1, index, "mine")
    );
    assert_eq!(
        write(
            &mut store,
            Write::UpsertNamespace(Box::new(ns("bad name!")))
        )
        .map_err(|e| e.to_string()),
        Err(recorded("bad-name"))
    );
}

fn delete(store: &mut StateStore, name: &str) -> Result<u64, CommitError> {
    write(
        store,
        Write::DeleteNamespace {
            name: name.into(),
            region: "global".into(),
        },
    )
}

// req: API-003 (deleting namespaces as recorded: default, unknown, with
// non-terminal jobs; a dead job does not keep it; plan Q82)
#[test]
fn deleting_namespaces() {
    let mut store = store();
    for name in ["dev", "old"] {
        write(&mut store, Write::UpsertNamespace(Box::new(ns(name)))).unwrap();
    }
    let mut txn = store.next_txn();
    txn.upsert_job(Job {
        id: "j".into(),
        namespace: "dev".into(),
        status: "running".into(),
        ..Default::default()
    });
    txn.upsert_job(Job {
        id: "gone".into(),
        namespace: "old".into(),
        status: "dead".into(),
        ..Default::default()
    });
    txn.commit();
    let failed = |e: CommitError| e.to_string();
    for (name, step) in [
        ("dev", "delete-with-jobs"),
        ("default", "delete-default"),
        ("nope", "delete-unknown"),
    ] {
        assert_eq!(
            delete(&mut store, name).map_err(failed),
            Err(recorded(step)),
            "{name}"
        );
    }
    delete(&mut store, "old").unwrap();
    assert!(store.reader().snapshot().namespace("old").is_none());
}

// req: API-003 (a job's namespace must exist; empty and `default` always
// do; the recorded text; plan Q83)
#[test]
fn a_job_needs_its_namespace() {
    let mut store = StateStore::new();
    let mut txn = store.next_txn();
    txn.upsert_namespace(ns("dev"));
    let s = txn.commit();
    let job = |namespace: &str| Job {
        id: "k".into(),
        namespace: namespace.into(),
        ..Default::default()
    };
    for ok in ["", "default", "dev"] {
        assert_eq!(
            ronin_server::namespaces::check_job_namespace(&s, &job(ok)),
            Ok(()),
            "{ok:?}"
        );
    }
    assert_eq!(
        ronin_server::namespaces::check_job_namespace(&s, &job("ghost")),
        Err(r#"job "k" is in nonexistent namespace "ghost""#.to_owned())
    );
}

// req: API-003 (a revert applies the register checks: a stopped job whose
// namespace was deleted since is not brought back into it; plan Q83)
#[test]
fn a_revert_needs_the_namespace() {
    let mut store = store();
    write(&mut store, Write::UpsertNamespace(Box::new(ns("dev")))).unwrap();
    let job = Job {
        id: "j".into(),
        name: "j".into(),
        namespace: "dev".into(),
        r#type: "batch".into(),
        ..Default::default()
    };
    write(
        &mut store,
        Write::Register {
            job: Box::new(job),
            eval_id: None,
            submission: ronin_server::commit::Submission::Carried,
        },
    )
    .unwrap();
    write(
        &mut store,
        Write::Deregister {
            namespace: "dev".into(),
            job_id: "j".into(),
            purge: false,
            eval_id: "e".into(),
        },
    )
    .unwrap();
    // The stopped job holds its namespace until its evaluation ends (plan
    // Q119).
    let stop = store.reader().snapshot().eval("e").unwrap().clone();
    write(&mut store, Write::Cancel(vec![stop])).unwrap();
    assert_eq!(
        store.reader().snapshot().job("dev", "j").unwrap().status,
        "dead",
        "a stopped job does not hold its namespace once its evaluation ended"
    );
    delete(&mut store, "dev").unwrap();
    let reverted = write(
        &mut store,
        Write::Revert {
            namespace: "dev".into(),
            job_id: "j".into(),
            target: ronin_server::commit::VersionRef::Number(0),
            enforce_prior: None,
            eval_id: "r".into(),
        },
    );
    assert_eq!(
        reverted.map_err(|e| e.to_string()),
        Err("1 error occurred:\n\t* job \"j\" is in nonexistent namespace \"dev\"\n\n".to_owned())
    );
}
