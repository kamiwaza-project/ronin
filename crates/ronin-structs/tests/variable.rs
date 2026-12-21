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

// req: VAR-001 (texts quote as Go's `%q`: observed `"a\x00b"`, `"a\nb"`,
// `"ä"`; H14 minor)
#[test]
fn strings_quote_as_go_quotes_them() {
    use ronin_structs::go::quote;
    assert_eq!(quote("a\0b"), r#""a\x00b""#);
    assert_eq!(quote("a\nb"), r#""a\nb""#);
    assert_eq!(quote("ä"), r#""ä""#);
    assert_eq!(
        quote("\"\\\u{7}\u{8}\u{c}\r\t\u{b}\u{7f} \u{85}\u{2028}"),
        r#""\"\\\a\b\f\r\t\v\x7f \u0085\u2028""#
    );
}

// req: SEC-004 (items on their way to the state print their keys only)
#[test]
fn items_debug_hides_values() {
    use ronin_structs::variable::Items;
    let mut items = Items::from(BTreeMap::from([("pass".to_owned(), "hunter2".to_owned())]));
    items.insert("user".to_owned(), "u".to_owned());
    let printed = format!("{items:?}");
    assert!(!printed.contains("hunter2"), "{printed}");
    assert_eq!(printed, r#"Items(["pass", "user"])"#);
}

// req: FSM-1 (a lock in a log entry reads back what it writes)
#[test]
fn a_lock_reads_back_its_form() {
    let lock = secret().lock.unwrap();
    let text = serde_json::to_string(&lock).unwrap();
    assert_eq!(serde_json::from_str::<VariableLock>(&text).unwrap(), lock);
    let bad = r#"{"ID":"l","TTL":"10x","LockDelay":"0s"}"#;
    let err = serde_json::from_str::<VariableLock>(bad).unwrap_err();
    assert!(
        err.to_string().starts_with(r#"invalid duration "10x""#),
        "{err}"
    );
}
