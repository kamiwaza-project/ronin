//! Interpolation of constraint, affinity and spread targets.
//!
//! A target that is exactly `${...}` names a node variable (public runtime
//! variable interpolation docs): `${node.unique.id}`,
//! `${node.unique.name}`, `${node.datacenter}`, `${node.class}`,
//! `${node.pool}`, `${node.region}`, `${attr.<key>}` and `${meta.<key>}`.
//! Any other string is a literal.

use std::borrow::Cow;

use rsmad_structs::Node;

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
