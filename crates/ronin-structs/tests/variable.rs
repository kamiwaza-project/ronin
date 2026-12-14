//! A stored variable: its answers and its `Debug` (jobs HTTP API plan H14,
//! Q85, Q88; recorded scenario `variables.toml`).

#![allow(clippy::unwrap_used)] // test-only

use std::collections::BTreeMap;
use std::time::Duration;

use ronin_structs::variable::{Variable, VariableLock};
use serde_json::json;

fn secret() -> Variable {
    Variable {
        namespace: "default".into(),
        path: "a/b".into(),
        items: BTreeMap::from([
            ("user".to_owned(), "u".to_owned()),
            ("pass".to_owned(), "hunter2".to_owned()),
        ]),
        lock: Some(VariableLock {
            id: "4a4f9157-a86d-0e94-7c91-9bb11d0615c4".into(),
            ttl: Duration::from_secs(10),
            lock_delay: Duration::from_secs(15),
        }),
        create_index: 2,
        create_time: 5,
        modify_index: 3,
        modify_time: 6,
    }
}

// req: SEC-004 (item values never print through `Debug`)
#[test]
fn variable_debug_hides_values() {
    let printed = format!("{:?}", secret());
    assert!(!printed.contains("hunter2"), "{printed}");
    assert!(!printed.contains("\"u\""), "{printed}");
    assert!(printed.contains("pass"), "keys show: {printed}");
    assert!(printed.contains("a/b"), "{printed}");
}

// req: VAR-001 (the answer's shape: `Items` and `Lock` only when there are
// any, durations in Go's form; recorded steps `acquire`, `release`)
#[test]
fn a_variable_answers_as_recorded() {
    let v = secret();
    assert_eq!(
        serde_json::to_value(&v).unwrap(),
        json!({
            "CreateIndex": 2, "CreateTime": 5,
            "Items": {"pass": "hunter2", "user": "u"},
            "Lock": {"TTL": "10s", "LockDelay": "15s", "ID": "4a4f9157-a86d-0e94-7c91-9bb11d0615c4"},
            "ModifyIndex": 3, "ModifyTime": 6, "Namespace": "default", "Path": "a/b",
        })
    );
    let bare = Variable {
        items: BTreeMap::new(),
        lock: None,
        ..v.clone()
    };
    assert_eq!(
        serde_json::to_value(&bare).unwrap(),
        json!({
            "CreateIndex": 2, "CreateTime": 5, "ModifyIndex": 3, "ModifyTime": 6,
            "Namespace": "default", "Path": "a/b",
        })
    );
    assert_eq!(
        serde_json::to_value(v.without_items()).unwrap(),
        json!({
            "CreateIndex": 2, "CreateTime": 5,
            "Lock": {"TTL": "10s", "LockDelay": "15s", "ID": "4a4f9157-a86d-0e94-7c91-9bb11d0615c4"},
            "ModifyIndex": 3, "ModifyTime": 6, "Namespace": "default", "Path": "a/b",
        })
    );
    // The list's metadata: neither items nor lock.
    assert_eq!(
        serde_json::to_value(v.metadata()).unwrap(),
        json!({
            "CreateIndex": 2, "CreateTime": 5, "ModifyIndex": 3, "ModifyTime": 6,
            "Namespace": "default", "Path": "a/b",
        })
    );
}

// req: VAR-001 (the zero body of a refused write, recorded `cas-missing`)
#[test]
fn the_zero_variable() {
    assert_eq!(
        serde_json::to_value(Variable::zero("default", "d")).unwrap(),
        json!({
            "CreateIndex": 0, "CreateTime": 0, "ModifyIndex": 0, "ModifyTime": 0,
            "Namespace": "default", "Path": "d",
        })
    );
}

// req: VAR-001 (the size is the bytes of all keys and values)
#[test]
fn a_variable_size_counts_keys_and_values() {
    assert_eq!(secret().size(), "user".len() + 1 + "pass".len() + 7);
}
