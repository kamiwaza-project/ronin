//! Interpolation of constraint targets (public runtime-variable
//! interpolation docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use ronin_scheduler::interp::{is_unique, resolve};
use ronin_structs::Node;

fn node() -> Node {
    Node {
        id: "n1".into(),
        name: "web-1".into(),
        datacenter: "dc1".into(),
        node_class: "large".into(),
        node_pool: "prod".into(),
        attributes: Some(IndexMap::from([("kernel.name".into(), "linux".into())])),
        meta: Some(IndexMap::from([("rack".into(), "r1".into())])),
        ..Default::default()
    }
}

fn r(target: &str) -> Option<String> {
    resolve(target, &node(), "global").map(std::borrow::Cow::into_owned)
}

// req: SCH-002 (constraints: node interpolation)
#[test]
fn node_variables_resolve() {
    for (target, want) in [
        ("${node.unique.id}", "n1"),
        ("${node.unique.name}", "web-1"),
        ("${node.datacenter}", "dc1"),
        ("${node.class}", "large"),
        ("${node.pool}", "prod"),
        ("${node.region}", "global"),
        ("${attr.kernel.name}", "linux"),
        ("${meta.rack}", "r1"),
    ] {
        assert_eq!(r(target).as_deref(), Some(want), "{target}");
    }
}

// req: SCH-002 (constraints: node interpolation)
#[test]
fn missing_attributes_resolve_to_none() {
    for target in ["${attr.nope}", "${meta.nope}", "${node.nope}", "${nope}"] {
        assert_eq!(r(target), None, "{target}");
    }
    let bare = Node::default();
    assert_eq!(resolve("${attr.kernel.name}", &bare, "global"), None);
    assert_eq!(resolve("${meta.rack}", &bare, "global"), None);
}

// req: SCH-002 (constraints: node interpolation)
#[test]
fn literals_are_themselves() {
    for target in ["linux", "", "${attr.x", "x${attr.kernel.name}"] {
        assert_eq!(r(target).as_deref(), Some(target), "{target}");
    }
}

// req: SCH-002 (node class caching)
#[test]
fn unique_targets_are_marked() {
    for target in [
        "${node.unique.id}",
        "${node.unique.name}",
        "${attr.unique.hostname}",
        "${meta.unique.x}",
    ] {
        assert!(is_unique(target), "{target}");
    }
    for target in [
        "${node.class}",
        "${attr.kernel.name}",
        "unique",
        "${meta.rack}",
    ] {
        assert!(!is_unique(target), "{target}");
    }
}
