//! Port assignment (public `network` block and client docs).
//!
//! A port is allocated on a host network: the node's network addresses
//! whose alias names it (an empty alias is `default`); the first such
//! address is used. Older nodes without named networks offer their plain
//! network IPs as `default`. Reserved are the client's
//! `reserved_ports` (on every address) and each address's own, as comma
//! lists with `a-b` ranges; entries that do not parse are ignored.
//!
//! A static port fails when it is used, reserved or asked for twice. A
//! dynamic port is drawn uniformly (plan Q10) from the free ports in
//! `min_dynamic_port..=max_dynamic_port`, 20000 and 32000 when unset.
//! `to` defaults to the allocated port. Failures name the dimension:
//! `network: port <label>` or `network: host network <name>` (plan Q7).

use std::collections::BTreeSet;

use rsmad_structs::{AllocatedPortMapping, Node};

use crate::ask::PortAsk;
use crate::capacity::Usage;
use crate::random::{Random, below};

const DEFAULT_HOST_NETWORK: &str = "default";
const DEFAULT_MIN_DYNAMIC: u16 = 20000;
const DEFAULT_MAX_DYNAMIC: u16 = 32000;

/// Assigns `asks` on `node`, given the ports `used` there.
///
/// # Errors
/// The exhausted dimension.
pub fn assign(
    node: &Node,
    used: &Usage,
    asks: &[PortAsk],
    rng: &dyn Random,
) -> Result<Vec<AllocatedPortMapping>, String> {
    if asks.is_empty() {
        return Ok(Vec::new());
    }
    let res = node.node_resources.as_deref();
    let global = node
        .reserved_resources
        .as_deref()
        .map(|r| parse_ports(&r.networks.reserved_host_ports))
        .unwrap_or_default();
    let (min, max) = res.map_or((DEFAULT_MIN_DYNAMIC, DEFAULT_MAX_DYNAMIC), |r| {
        (
            port_or(r.min_dynamic_port, DEFAULT_MIN_DYNAMIC),
            port_or(r.max_dynamic_port, DEFAULT_MAX_DYNAMIC),
        )
    });
    let mut taken: BTreeSet<(String, u16)> = used.ports.clone();
    let mut out = Vec::with_capacity(asks.len());
    for ask in asks {
        let (ip, reserved) = address(node, &ask.host_network)
            .ok_or_else(|| format!("network: host network {}", ask.host_network))?;
        let free = |p: u16, taken: &BTreeSet<(String, u16)>| {
            !global.contains(&p) && !reserved.contains(&p) && !taken.contains(&(ip.clone(), p))
        };
        let port = if let Some(p) = ask.value {
            free(p, &taken).then_some(p)
        } else {
            let candidates: Vec<u16> = (min..=max).filter(|p| free(*p, &taken)).collect();
            below(rng, candidates.len() as u64)
                .and_then(|i| usize::try_from(i).ok())
                .and_then(|i| candidates.get(i).copied())
        }
        .ok_or_else(|| format!("network: port {}", ask.label))?;
        taken.insert((ip.clone(), port));
        out.push(AllocatedPortMapping {
            label: ask.label.clone(),
            value: i64::from(port),
            to: if ask.to > 0 { ask.to } else { i64::from(port) },
            host_ip: ip,
        });
    }
    Ok(out)
}

/// The IP and reserved ports of the node's first address on `network`.
fn address(node: &Node, network: &str) -> Option<(String, BTreeSet<u16>)> {
    let res = node.node_resources.as_deref()?;
    let named = res
        .node_networks
        .iter()
        .flatten()
        .flat_map(|n| n.addresses.iter().flatten())
        .find(|a| {
            let alias = if a.alias.is_empty() {
                DEFAULT_HOST_NETWORK
            } else {
                a.alias.as_str()
            };
            alias == network
        })
        .map(|a| (a.address.clone(), parse_ports(&a.reserved_ports)));
    named.or_else(|| {
        (network == DEFAULT_HOST_NETWORK)
            .then(|| res.networks.iter().flatten().find(|n| !n.ip.is_empty()))
            .flatten()
            .map(|n| (n.ip.clone(), BTreeSet::new()))
    })
}

fn port_or(value: i64, default: u16) -> u16 {
    if value == 0 {
        default
    } else {
        u16::try_from(value).unwrap_or(default)
    }
}

/// Parses `"22,80-82"`; entries that do not parse are skipped.
fn parse_ports(list: &str) -> BTreeSet<u16> {
    let mut out = BTreeSet::new();
    for part in list.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        match part.split_once('-') {
            Some((a, b)) => {
                if let (Ok(a), Ok(b)) = (a.trim().parse::<u16>(), b.trim().parse::<u16>()) {
                    out.extend(a..=b);
                }
            }
            None => {
                if let Ok(p) = part.parse::<u16>() {
                    out.insert(p);
                }
            }
        }
    }
    out
}
