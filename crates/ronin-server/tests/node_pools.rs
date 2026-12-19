//! Node pool writes: validation, hash, upsert and delete (jobs HTTP API plan
//! H12, Q73; recorded scenarios `node_pools.toml`, `node_drain.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use ronin_server::commit::{CommitError, Write, apply};
use ronin_server::node_pools::{bootstrap, pool_hash, validate};
use ronin_state::StateStore;
use ronin_structs::{Job, Node, NodePool};

/// The raw recorded body of `step` in `scenario`.
fn recorded(scenario: &str, step: &str) -> String {
    let path = format!(
        "{}/../../fixtures/api/recorded/{scenario}.json",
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

fn pool(name: &str) -> NodePool {
    NodePool {
        name: name.into(),
        ..Default::default()
    }
}

// req: API-003 (a pool's name and the built-ins, as recorded: 400 texts)
#[test]
fn validation_as_recorded() {
    for (name, step) in [
        ("bad name!", "bad-name"),
        ("", "empty-name"),
        ("all", "modify-all"),
        ("default", "modify-default"),
    ] {
        assert_eq!(
            validate(&pool(name)),
            Err(recorded("node_pools", step)),
            "{name:?}"
        );
    }
    let long = "a".repeat(128);
    for ok in ["web", "a-b_C9", long.as_str()] {
        assert_eq!(validate(&pool(ok)), Ok(()), "{ok}");
    }
    assert!(validate(&pool(&"a".repeat(129))).is_err());
}

// req: API-002 (a pool's hash follows its content, not its indexes or the
// order of its meta; plan Q73, provisional derivation)
#[test]
fn the_hash_is_stable_and_follows_the_pool() {
    let meta = |pairs: &[(&str, &str)]| {
        Some(
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect::<IndexMap<_, _>>(),
        )
    };
    let base = NodePool {
        description: "w".into(),
        meta: meta(&[("a", "1"), ("b", "2")]),
        ..pool("web")
    };
    let h = pool_hash(&base);
    assert_eq!(h.len(), 32);
    assert_eq!(
        pool_hash(&NodePool {
            meta: meta(&[("b", "2"), ("a", "1")]),
            create_index: 7,
            modify_index: 9,
            ..base.clone()
        }),
        h
    );
    for other in [
        NodePool {
            description: "x".into(),
            ..base.clone()
        },
        NodePool {
            meta: None,
            ..base.clone()
        },
        NodePool {
            name: "api".into(),
            ..base.clone()
        },
        NodePool {
            node_identity_ttl: 1,
            ..base.clone()
        },
    ] {
        assert_ne!(pool_hash(&other), h, "{other:?}");
    }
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

// req: API-002 (an upsert stamps the indexes, keeps CreateIndex, defaults
// the identity TTL to a day and hashes the pool)
#[test]
fn upserts_keep_create_index() {
    let mut store = store();
    let first = write(&mut store, Write::UpsertNodePool(Box::new(pool("web")))).unwrap();
    let second = write(
        &mut store,
        Write::UpsertNodePool(Box::new(NodePool {
            description: "changed".into(),
            node_identity_ttl: 3_600_000_000_000,
            ..pool("web")
        })),
    )
    .unwrap();
    let s = store.reader().snapshot();
    let web = s.node_pool("web").unwrap();
    assert_eq!((web.create_index, web.modify_index), (first, second));
    assert_eq!(web.node_identity_ttl, 3_600_000_000_000);
    assert_eq!(web.hash.as_ref().map(|h| h.0.len()), Some(32));
    write(&mut store, Write::UpsertNodePool(Box::new(pool("api")))).unwrap();
    let s = store.reader().snapshot();
    assert_eq!(
        s.node_pool("api").unwrap().node_identity_ttl,
        ronin_server::node_pools::DEFAULT_NODE_IDENTITY_TTL
    );
}

fn delete(store: &mut StateStore, name: &str) -> Result<u64, CommitError> {
    write(
        store,
        Write::DeleteNodePool {
            name: name.into(),
            region: "global".into(),
        },
    )
}

// req: API-003 (deleting pools as recorded: built-ins, unknown, with
// non-terminal jobs and/or nodes; a dead job does not keep it)
#[test]
fn deleting_pools() {
    let mut store = store();
    for name in ["web", "api"] {
        write(&mut store, Write::UpsertNodePool(Box::new(pool(name)))).unwrap();
    }
    let mut txn = store.next_txn();
    txn.upsert_job(Job {
        id: "j".into(),
        namespace: "default".into(),
        node_pool: "web".into(),
        status: "running".into(),
        ..Default::default()
    });
    txn.upsert_job(Job {
        id: "gone".into(),
        namespace: "default".into(),
        node_pool: "api".into(),
        status: "dead".into(),
        ..Default::default()
    });
    txn.upsert_node(Node {
        id: "n1".into(),
        node_pool: "default".into(),
        ..Default::default()
    });
    txn.upsert_job(Job {
        id: "d".into(),
        namespace: "default".into(),
        node_pool: "default".into(),
        status: "running".into(),
        ..Default::default()
    });
    txn.commit();
    let failed = |e: CommitError| e.to_string();
    assert_eq!(
        delete(&mut store, "web").map_err(failed),
        Err(recorded("node_pools", "delete-with-jobs"))
    );
    assert_eq!(
        delete(&mut store, "nope").map_err(failed),
        Err(recorded("node_pools", "delete-unknown"))
    );
    assert_eq!(
        delete(&mut store, "all").map_err(failed),
        Err(recorded("node_pools", "delete-all"))
    );
    assert_eq!(
        delete(&mut store, "default").map_err(failed),
        Err(recorded("node_drain", "delete-default"))
    );
    delete(&mut store, "api").unwrap();
    assert!(store.reader().snapshot().node_pool("api").is_none());
    // An unused `default` is refused too (provisional).
    let mut fresh = StateStore::new();
    bootstrap(&mut fresh);
    assert_eq!(
        delete(&mut fresh, "default").map_err(failed),
        Err(r#"deleting node pool "default" is not allowed"#.to_owned())
    );
}

// req: API-003 (a job naming a pool that does not exist is refused: the
// public node pool docs say the registration results in an error; the
// built-in pools always count as existing; plan Q73, text provisional)
#[test]
fn a_job_needs_its_pool() {
    let mut store = StateStore::new();
    let job = |pool: &str| Job {
        id: "web".into(),
        namespace: "default".into(),
        node_pool: pool.into(),
        ..Default::default()
    };
    let register = |pool: &str| Write::Register {
        job: Box::new(job(pool)),
        eval_id: None,
        submission: ronin_server::commit::Submission::Carried,
    };
    assert_eq!(
        write(&mut store, register("gone")).map_err(|e| e.to_string()),
        Err(
            "1 error occurred:\n\t* job \"web\" is in nonexistent node pool \"gone\"\n\n"
                .to_owned()
        )
    );
    for ok in ["", "default", "all"] {
        assert!(write(&mut store, register(ok)).is_ok(), "{ok:?}");
    }
    write(&mut store, Write::UpsertNodePool(Box::new(pool("web")))).unwrap();
    assert!(write(&mut store, register("web")).is_ok());
}

// req: API-002 (the built-in pools as recorded: names, descriptions, a
// day's identity TTL, no hash; bootstrap writes them at index 1; plan Q71)
#[test]
fn builtin_pools_and_bootstrap() {
    assert_eq!(
        ronin_server::node_pools::DEFAULT_NODE_IDENTITY_TTL,
        86_400_000_000_000
    );
    let pools = ronin_server::node_pools::builtin_pools();
    assert_eq!(
        pools
            .iter()
            .map(|p| (
                p.name.as_str(),
                p.description.as_str(),
                p.node_identity_ttl,
                p.hash.is_none()
            ))
            .collect::<Vec<_>>(),
        [
            (
                "all",
                "Node pool with all nodes in the cluster.",
                86_400_000_000_000,
                true
            ),
            ("default", "Default node pool.", 86_400_000_000_000, true),
        ]
    );
    let s = store().reader().snapshot();
    for name in ["all", "default"] {
        let p = s.node_pool(name).unwrap();
        assert_eq!((p.create_index, p.modify_index), (1, 1), "{name}");
    }
}

// req: API-002 (a node naming a pool that does not exist creates it, as
// the public client docs say for `node_pool`; an existing pool is kept)
#[test]
fn a_node_creates_its_pool() {
    let mut store = store();
    let index = write(
        &mut store,
        Write::UpsertNode(Box::new(Node {
            id: "n1".into(),
            node_pool: "gpu".into(),
            ..Default::default()
        })),
    )
    .unwrap();
    let s = store.reader().snapshot();
    let gpu = s.node_pool("gpu").unwrap();
    assert_eq!((gpu.create_index, gpu.modify_index), (index, index));
    assert_eq!(
        gpu.node_identity_ttl,
        ronin_server::node_pools::DEFAULT_NODE_IDENTITY_TTL
    );
    assert!(gpu.hash.is_some());
    write(
        &mut store,
        Write::UpsertNode(Box::new(Node {
            id: "n2".into(),
            node_pool: "gpu".into(),
            ..Default::default()
        })),
    )
    .unwrap();
    let s = store.reader().snapshot();
    assert_eq!(s.node_pool("gpu").unwrap().create_index, index, "kept");
    write(
        &mut store,
        Write::UpsertNode(Box::new(Node {
            id: "n3".into(),
            ..Default::default()
        })),
    )
    .unwrap();
    assert_eq!(
        store.reader().snapshot().node_pools().count(),
        3,
        "no pool for none"
    );
    // A built-in pool is never created by a node, not even in a store
    // without the built-ins.
    let mut bare = StateStore::new();
    for (id, pool) in [("n1", "default"), ("n2", "all")] {
        write(
            &mut bare,
            Write::UpsertNode(Box::new(Node {
                id: id.into(),
                node_pool: pool.into(),
                ..Default::default()
            })),
        )
        .unwrap();
    }
    assert_eq!(bare.reader().snapshot().node_pools().count(), 0);
}
