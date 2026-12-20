//! Device assignment (public `device` block docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeSet;

use indexmap::IndexMap;
use kiyome_codec::Value;
use ronin_scheduler::ask::DeviceAsk;
use ronin_scheduler::capacity::Usage;
use ronin_scheduler::constraint::Matcher;
use ronin_scheduler::devices::assign;
use ronin_scheduler::interp::resolve_device;
use ronin_structs::{Constraint, Node, NodeDevice, NodeDeviceResource, NodeResources};

fn group(
    vendor: &str,
    kind: &str,
    model: &str,
    ids: &[(&str, bool)],
    memory: i64,
) -> NodeDeviceResource {
    NodeDeviceResource {
        vendor: vendor.into(),
        r#type: kind.into(),
        name: model.into(),
        instances: Some(
            ids.iter()
                .map(|(id, healthy)| NodeDevice {
                    id: (*id).into(),
                    healthy: *healthy,
                    ..Default::default()
                })
                .collect(),
        ),
        attributes: Some(IndexMap::from([
            ("memory".to_string(), Some(Value::Int(memory))),
            ("arch".to_string(), Some(Value::str("ampere"))),
            (
                "clock".to_string(),
                Some(Value::Map(vec![
                    (Value::str("Unit"), Value::str("MHz")),
                    (Value::str("Int"), Value::Int(1500)),
                ])),
            ),
        ])),
    }
}

fn node() -> Node {
    Node {
        node_resources: Some(Box::new(NodeResources {
            devices: Some(vec![
                group(
                    "nvidia",
                    "gpu",
                    "1080ti",
                    &[("g0", true), ("g1", true), ("g2", false)],
                    11,
                ),
                group("nvidia", "gpu", "a100", &[("a0", true), ("a1", true)], 40),
                group("intel", "fpga", "arria", &[("f0", true)], 0),
            ]),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn ask(name: &str, count: u64, constraints: Vec<Constraint>) -> DeviceAsk {
    DeviceAsk {
        task: "t".into(),
        name: name.into(),
        count,
        constraints,
        affinities: vec![],
    }
}

fn ids(
    name: &str,
    count: u64,
    constraints: Vec<Constraint>,
    used: &[&str],
) -> Result<Vec<String>, String> {
    let u = Usage {
        device_ids: used
            .iter()
            .map(ToString::to_string)
            .collect::<BTreeSet<_>>(),
        ..Default::default()
    };
    assign(
        &node(),
        &u,
        &[ask(name, count, constraints)],
        &mut Matcher::default(),
    )
    .map(|v| {
        v.into_iter()
            .flat_map(|(_, d)| d.device_i_ds.unwrap_or_default())
            .collect()
    })
}

// req: SCH-005 (devices: names)
#[test]
fn names_match_type_vendor_and_model() {
    assert_eq!(ids("gpu", 1, vec![], &[]), Ok(vec!["g0".into()]));
    assert_eq!(ids("nvidia/gpu", 1, vec![], &[]), Ok(vec!["g0".into()]));
    assert_eq!(
        ids("nvidia/gpu/a100", 1, vec![], &[]),
        Ok(vec!["a0".into()])
    );
    assert_eq!(ids("fpga", 1, vec![], &[]), Ok(vec!["f0".into()]));
    assert_eq!(
        ids("amd/gpu", 1, vec![], &[]),
        Err("devices: amd/gpu".into())
    );
    let got = assign(
        &node(),
        &Usage::default(),
        &[ask("nvidia/gpu/a100", 1, vec![])],
        &mut Matcher::default(),
    )
    .unwrap();
    assert_eq!(got[0].0, "t");
    assert_eq!(
        (
            got[0].1.vendor.as_str(),
            got[0].1.r#type.as_str(),
            got[0].1.name.as_str()
        ),
        ("nvidia", "gpu", "a100")
    );
}

// req: SCH-005 (devices: instances)
#[test]
fn only_healthy_unused_instances_count() {
    // g2 is unhealthy: two 1080ti at most.
    assert_eq!(
        ids("nvidia/gpu/1080ti", 2, vec![], &[]),
        Ok(vec!["g0".into(), "g1".into()])
    );
    assert!(ids("nvidia/gpu/1080ti", 3, vec![], &[]).is_err());
    assert_eq!(
        ids("nvidia/gpu/1080ti", 1, vec![], &["g0"]),
        Ok(vec!["g1".into()])
    );
    // Not enough 1080ti left: the next matching group serves.
    assert_eq!(
        ids("gpu", 2, vec![], &["g0"]),
        Ok(vec!["a0".into(), "a1".into()])
    );
}

fn c(l: &str, op: &str, r: &str) -> Constraint {
    Constraint {
        l_target: l.into(),
        operand: op.into(),
        r_target: r.into(),
    }
}

// req: SCH-005 (devices: constraints)
#[test]
fn device_constraints_filter_groups() {
    assert_eq!(
        ids("gpu", 1, vec![c("${device.attr.memory}", ">=", "16")], &[]),
        Ok(vec!["a0".into()])
    );
    assert_eq!(
        ids("gpu", 1, vec![c("${device.model}", "=", "1080ti")], &[]),
        Ok(vec!["g0".into()])
    );
    assert!(ids("gpu", 1, vec![c("${device.attr.nope}", "is_set", "")], &[]).is_err());
    assert!(ids("gpu", 1, vec![c("${device.vendor}", "!=", "nvidia")], &[]).is_err());
}

// req: SCH-005 (devices: count)
#[test]
fn count_defaults_to_one_and_must_fit() {
    assert_eq!(ids("fpga", 0, vec![], &[]), Ok(vec!["f0".into()]));
    assert_eq!(ids("fpga", 2, vec![], &[]), Err("devices: fpga".into()));
    // Two asks share the instances.
    let asks = [
        ask("nvidia/gpu/a100", 1, vec![]),
        ask("nvidia/gpu/a100", 1, vec![]),
    ];
    let got = assign(&node(), &Usage::default(), &asks, &mut Matcher::default()).unwrap();
    assert_eq!(got.len(), 2);
    assert_ne!(got[0].1.device_i_ds, got[1].1.device_i_ds);
    assert!(
        assign(
            &node(),
            &Usage::default(),
            &[
                ask("nvidia/gpu/a100", 2, vec![]),
                ask("nvidia/gpu/a100", 1, vec![])
            ],
            &mut Matcher::default()
        )
        .is_err()
    );
}

// req: SCH-005 (devices: attributes)
#[test]
fn device_variables_resolve() {
    let g = group("nvidia", "gpu", "a100", &[("a0", true), ("a1", false)], 40);
    let r = |t: &str| resolve_device(t, &g);
    assert_eq!(r("${device.type}").as_deref(), Some("gpu"));
    assert_eq!(r("${device.vendor}").as_deref(), Some("nvidia"));
    assert_eq!(r("${device.model}").as_deref(), Some("a100"));
    assert_eq!(r("${device.ids}").as_deref(), Some("a0"));
    assert_eq!(r("${device.attr.memory}").as_deref(), Some("40"));
    assert_eq!(r("${device.attr.arch}").as_deref(), Some("ampere"));
    // A value with a unit: the number and the unit.
    assert_eq!(r("${device.attr.clock}").as_deref(), Some("1500 MHz"));
    assert_eq!(r("${device.attr.nope}"), None);
    assert_eq!(r("${device.nope}"), None);
    assert_eq!(r("literal").as_deref(), Some("literal"));
}

// req: SCH-005 (devices: attributes)
#[test]
fn attribute_encodings_resolve_to_text() {
    let mut g = group("nvidia", "gpu", "a100", &[("a0", true)], 40);
    let attrs = g.attributes.as_mut().unwrap();
    for (k, v) in [
        ("bool", Value::Bool(true)),
        ("uint", Value::Uint(7)),
        ("f32", Value::F32(1.5)),
        ("f64", Value::F64(2.5)),
        (
            "text",
            Value::Map(vec![(Value::str("String"), Value::str("x"))]),
        ),
        (
            "count",
            Value::Map(vec![
                (Value::str("Int"), Value::Int(3)),
                (Value::str("Unit"), Value::str("")),
            ]),
        ),
        ("nil", Value::Nil),
        ("list", Value::Array(vec![])),
    ] {
        attrs.insert(k.into(), Some(v));
    }
    attrs.insert("none".into(), None);
    let r = |t: &str| resolve_device(t, &g);
    assert_eq!(r("${device.attr.bool}").as_deref(), Some("true"));
    assert_eq!(r("${device.attr.uint}").as_deref(), Some("7"));
    assert_eq!(r("${device.attr.f32}").as_deref(), Some("1.5"));
    assert_eq!(r("${device.attr.f64}").as_deref(), Some("2.5"));
    assert_eq!(r("${device.attr.text}").as_deref(), Some("x"));
    assert_eq!(r("${device.attr.count}").as_deref(), Some("3"));
    assert_eq!(r("${device.attr.nil}"), None);
    assert_eq!(r("${device.attr.list}"), None);
    assert_eq!(r("${device.attr.none}"), None);
}

// req: SCH-005 (devices: names)
#[test]
fn malformed_or_mismatched_names_match_nothing() {
    assert!(ids("a/b/c/d", 1, vec![], &[]).is_err());
    assert!(ids("intel/gpu", 1, vec![], &[]).is_err());
    assert!(ids("nvidia/fpga/a100", 1, vec![], &[]).is_err());
    assert!(ids("nvidia/gpu/v100", 1, vec![], &[]).is_err());
}

// req: SCH-005 (devices: units, the docs' example)
#[test]
fn constraints_with_units_compare_in_the_same_base_unit() {
    let mut n = node();
    for g in n.node_resources.as_mut().unwrap().devices.as_mut().unwrap() {
        let mib = if g.name == "a100" { 40960 } else { 1024 };
        g.attributes.as_mut().unwrap().insert(
            "memory".into(),
            Some(Value::Map(vec![
                (Value::str("Unit"), Value::str("MiB")),
                (Value::str("Int"), Value::Int(mib)),
            ])),
        );
    }
    let constraint = c("${device.attr.memory}", ">=", "2 GiB");
    let got = assign(
        &n,
        &Usage::default(),
        &[ask("gpu", 1, vec![constraint])],
        &mut Matcher::default(),
    )
    .unwrap();
    assert_eq!(got[0].1.name, "a100");
}
