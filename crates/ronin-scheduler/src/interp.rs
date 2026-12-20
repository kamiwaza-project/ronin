//! Interpolation of constraint, affinity and spread targets.
//!
//! A target that is exactly `${...}` names a node variable (public runtime
//! variable interpolation docs): `${node.unique.id}`,
//! `${node.unique.name}`, `${node.datacenter}`, `${node.class}`,
//! `${node.pool}`, `${node.region}`, `${attr.<key>}` and `${meta.<key>}`.
//! Any other string is a literal.
//!
//! Device constraints use device variables instead (public `device` block
//! docs): `${device.type}`, `${device.vendor}`, `${device.model}`,
//! `${device.ids}` (the healthy instances, comma-separated) and
//! `${device.attr.<key>}`. How attribute values are encoded is not in the
//! protocol docs (plan Q9): a scalar is used as it is; a structured value
//! gives its first number or boolean followed by its first string as the
//! unit (`1500 MHz`), or else its first string.

use std::borrow::Cow;

use kiyome_codec::Value;
use ronin_structs::{Node, NodeDeviceResource};

/// The value of `target` on `node`, in `region`: the variable's value, or
/// the literal itself. `None` when the node does not have the variable.
#[must_use]
pub fn resolve<'a>(target: &'a str, node: &'a Node, region: &'a str) -> Option<Cow<'a, str>> {
    let Some(name) = variable(target) else {
        return Some(Cow::Borrowed(target));
    };
    let value = match name {
        "node.unique.id" => node.id.as_str(),
        "node.unique.name" => node.name.as_str(),
        "node.datacenter" => node.datacenter.as_str(),
        "node.class" => node.node_class.as_str(),
        "node.pool" => node.node_pool.as_str(),
        "node.region" => region,
        _ => {
            if let Some(key) = name.strip_prefix("attr.") {
                node.attributes.as_ref()?.get(key)?.as_str()
            } else {
                let key = name.strip_prefix("meta.")?;
                node.meta.as_ref()?.get(key)?.as_str()
            }
        }
    };
    Some(Cow::Borrowed(value))
}

/// Whether `target` names a value unique to each node, so a result for it
/// cannot be shared by the nodes of a computed class.
#[must_use]
pub fn is_unique(target: &str) -> bool {
    variable(target).is_some_and(|name| {
        ["node.unique.", "attr.unique.", "meta.unique."]
            .iter()
            .any(|p| name.starts_with(p))
    })
}

/// The variable name of a `${...}` target.
fn variable(target: &str) -> Option<&str> {
    target.strip_prefix("${")?.strip_suffix('}')
}

/// The value of `target` for a device group: the variable's value, or the
/// literal itself. `None` when the device does not have the variable.
#[must_use]
pub fn resolve_device(target: &str, device: &NodeDeviceResource) -> Option<String> {
    let Some(name) = variable(target) else {
        return Some(target.to_owned());
    };
    match name {
        "device.type" => Some(device.r#type.clone()),
        "device.vendor" => Some(device.vendor.clone()),
        "device.model" => Some(device.name.clone()),
        "device.ids" => Some(
            device
                .instances
                .iter()
                .flatten()
                .filter(|i| i.healthy)
                .map(|i| i.id.as_str())
                .collect::<Vec<_>>()
                .join(","),
        ),
        _ => {
            let key = name.strip_prefix("device.attr.")?;
            scalar(device.attributes.as_ref()?.get(key)?.as_ref()?)
        }
    }
}

/// A device attribute as text (see the module docs).
fn scalar(value: &Value) -> Option<String> {
    match value {
        Value::Bool(b) => Some(b.to_string()),
        Value::Uint(n) => Some(n.to_string()),
        Value::Int(n) => Some(n.to_string()),
        Value::F32(f) => Some(f.to_string()),
        Value::F64(f) => Some(f.to_string()),
        Value::Raw(_) => value.as_str().map(str::to_owned),
        Value::Map(entries) => {
            let values = || entries.iter().map(|(_, v)| v);
            let number = values()
                .find(|v| {
                    matches!(
                        v,
                        Value::Bool(_)
                            | Value::Uint(_)
                            | Value::Int(_)
                            | Value::F32(_)
                            | Value::F64(_)
                    )
                })
                .and_then(scalar);
            let text = values().filter_map(Value::as_str).find(|t| !t.is_empty());
            match (number, text) {
                (Some(n), Some(unit)) => Some(format!("{n} {unit}")),
                (Some(n), None) => Some(n),
                (None, text) => text.map(str::to_owned),
            }
        }
        Value::Nil | Value::Array(_) => None,
    }
}
