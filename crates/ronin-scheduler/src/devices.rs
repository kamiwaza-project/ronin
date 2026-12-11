//! Device assignment (public `device` block docs).
//!
//! A request names a device group by type (`gpu`), vendor and type
//! (`nvidia/gpu`) or vendor, type and model (`nvidia/gpu/1080ti`). The
//! first of the node's groups with that name whose constraints hold and
//! that has `count` (default 1) healthy instances not in use gives them,
//! lowest IDs first. A failure names `devices: <name>` (plan Q7).

use std::collections::BTreeSet;

use ronin_structs::{AllocatedDeviceResource, Node, NodeDeviceResource};

use crate::ask::DeviceAsk;
use crate::capacity::Usage;
use crate::constraint::Matcher;
use crate::interp::resolve_device;

/// Assigns device instances to `asks` on `node`, given those `used` there.
/// Returns each request's task and devices.
///
/// # Errors
/// The first request that cannot be met.
pub fn assign(
    node: &Node,
    used: &Usage,
    asks: &[DeviceAsk],
    matcher: &mut Matcher,
) -> Result<Vec<(String, AllocatedDeviceResource)>, String> {
    let groups = node
        .node_resources
        .as_deref()
        .and_then(|r| r.devices.as_deref())
        .unwrap_or_default();
    let mut taken: BTreeSet<String> = used.device_ids.clone();
    let mut out = Vec::with_capacity(asks.len());
    for ask in asks {
        let count = usize::try_from(ask.count.max(1)).unwrap_or(usize::MAX);
        let found = groups
            .iter()
            .filter(|g| named(g, &ask.name))
            .filter(|g| {
                ask.constraints.iter().all(|c| {
                    let left = resolve_device(&c.l_target, g);
                    let right = resolve_device(&c.r_target, g);
                    matcher.compare(&c.operand, left.as_deref(), right.as_deref())
                })
            })
            .find_map(|g| {
                let mut free: Vec<&str> = g
                    .instances
                    .iter()
                    .flatten()
                    .filter(|i| i.healthy && !taken.contains(&i.id))
                    .map(|i| i.id.as_str())
                    .collect();
                free.sort_unstable();
                (free.len() >= count).then(|| {
                    (
                        g,
                        free.into_iter()
                            .take(count)
                            .map(str::to_owned)
                            .collect::<Vec<_>>(),
                    )
                })
            });
        let (group, ids) = found.ok_or_else(|| format!("devices: {}", ask.name))?;
        taken.extend(ids.iter().cloned());
        out.push((
            ask.task.clone(),
            AllocatedDeviceResource {
                vendor: group.vendor.clone(),
                r#type: group.r#type.clone(),
                name: group.name.clone(),
                device_i_ds: Some(ids),
            },
        ));
    }
    Ok(out)
}

/// Whether the group answers to `name`.
fn named(group: &NodeDeviceResource, name: &str) -> bool {
    let parts: Vec<&str> = name.split('/').collect();
    match parts.as_slice() {
        [kind] => group.r#type == *kind,
        [vendor, kind] => group.vendor == *vendor && group.r#type == *kind,
        [vendor, kind, model] => {
            group.vendor == *vendor && group.r#type == *kind && group.name == *model
        }
        _ => false,
    }
}
