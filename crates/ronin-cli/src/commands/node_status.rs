//! `node status`: the node list (`docs/protocol/cli.md`, "Tables") and one
//! node (`docs/protocol/cli.md`, "`node status <id>`").

use std::io::Write;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use ronin_api::Client;
use serde_json::Value;
use tokio::runtime::Runtime;

use super::alloc_status::ibytes;
use super::status::{date, time_zone};
use super::{Env, NodeStatusArgs, cell, connect, finish, formatted, get_list, get_value, newest};
use crate::lookup::{alloc_table, newest_first, node_id};
use crate::output::{NONE, columns, format_flags, kv, short_id};
use crate::report;

/// The hint after the node list (`cli-lists/node-status`).
pub const HINT_NODES: &str = "View and manage Nomad clients in the Web UI";

/// The hint after one node, with the page `clients/<full id>`
/// (`cli-nodes/node-status`).
pub const HINT_NODE: &str = "View client details and metrics in the Web UI";

/// `Allocations` of a node without any (`cli-nodes/node-status`).
pub const NO_ALLOCS: &str = "No allocations placed";

/// Prefix of a failed node request (the list, the lookup, the node and its
/// allocations), followed by the error.
///
/// Provisional: unrecorded; it follows `Error querying jobs:`.
pub const ERR_QUERYING_NODES: &str = "Error querying nodes:";

/// More than one argument, or `-self` with one.
///
/// Provisional (CLI core plan Q20): unrecorded; after `job status`'s first
/// line, without its help-hint line.
pub const ERR_NODE_ARGS: &str = "This command takes either no arguments or one: <node>";

/// `-self` when `GET /v1/agent/self` names no node (`stats.client.node_id`,
/// `fixtures/api/recorded/agent.json`), followed by `: <error>` when the
/// read failed.
///
/// Provisional (CLI core plan Q20): ronin's dev agent has no client.
pub const ERR_NO_CLIENT: &str = "Error: the agent runs no client node";

/// `node status`: the node list, or with an ID or `-self` one node.
pub fn node_status(
    a: &NodeStatusArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    match (a.args.as_slice(), a.this == Some(true)) {
        ([], false) => list(a, env, out, err),
        ([], true) => one(a, None, env, out, err),
        ([prefix], false) => one(a, Some(prefix), env, out, err),
        _ => report(err, ERR_NODE_ARGS),
    }
}

/// The node list; `-verbose` adds `Address` and `Version`
/// (`cli-lists/node-status-verbose`), `-os` an `OS` column and `-allocs`
/// `Running Allocs`; `-quiet` prints the IDs alone, without the hint;
/// `-filter`, `-per-page` and `-page-token` go into the query
/// (`cli-phase1-flags/node-status-*`).
// shortcut: no pagination footer, unrecorded for nodes (one node); add it once a recording pages.
fn list(a: &NodeStatusArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    let conn = match connect(&a.global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let os = a.os == Some(true);
    let query: Vec<(&str, String)> = [("filter", &a.filter), ("next_token", &a.page_token)]
        .into_iter()
        .filter_map(|(k, v)| Some((k, v.clone()?)))
        .chain(os.then(|| ("os", "true".to_owned())))
        .chain(a.per_page.map(|n| ("per_page", n.to_string())))
        .collect();
    let (rt, client) = &conn;
    // Newest first, in every form (cli-cluster/node-status-list, -quiet, -json).
    let nodes = match get_list(rt, client, "/v1/nodes", &query, ERR_QUERYING_NODES) {
        Ok((nodes, _)) => newest_first(&nodes),
        Err(e) => return report(err, &e),
    };
    // Checked after the request, like `eval list` (unrecorded here).
    let format = match format_flags(a.json == Some(true), a.template.clone()) {
        Ok(f) => f,
        Err(e) => return report(err, e),
    };
    if let Some(text) = formatted(&format, &Value::Array(nodes.clone()), "NodeListStub") {
        return match text {
            Ok(text) => finish(&text, None, &conn, env, out, err),
            Err(e) => report(err, &e),
        };
    }
    if a.quiet == Some(true) {
        let ids: String = nodes.iter().map(|n| cell(n, "ID") + "\n").collect();
        return finish(&ids, None, &conn, env, out, err);
    }
    // Each node's allocations, read in list order.
    let running = if a.allocs == Some(true) {
        let counts: Result<Vec<usize>, String> = nodes
            .iter()
            .map(|n| {
                let path = format!("/v1/node/{}/allocations", cell(n, "ID"));
                let allocs = get_value(rt, client, &path, &[], ERR_QUERYING_NODES)?;
                Ok(allocs.as_array().map_or(0, |l| {
                    l.iter()
                        .filter(|al| cell(al, "ClientStatus") == "running")
                        .count()
                }))
            })
            .collect();
        match counts {
            Ok(c) => Some(c),
            Err(e) => return report(err, &e),
        }
    } else {
        None
    };
    let table = node_table(&nodes, a.verbose == Some(true), os, running.as_deref());
    finish(&table, Some((HINT_NODES, "clients")), &conn, env, out, err)
}

/// The node table of `node status` (`cli-lists/node-status`); `os` adds
/// `OS` after `Class` (the node's `os.name` attribute), `running` a last
/// column `Running Allocs` (`cli-phase1-flags/node-status-os`,
/// `node-status-allocs`).
///
/// Provisional (Q24): `Running Allocs` counts the allocations whose client
/// status is `running` (recorded with none); with `-verbose`, `OS` comes
/// before `Address`.
// shortcut: an empty list prints the header alone, unrecorded; fix once a recording has no node.
fn node_table(nodes: &[Value], verbose: bool, os: bool, running: Option<&[usize]>) -> String {
    let mut header = vec!["ID", "Node Pool", "DC", "Name", "Class"];
    if os {
        header.push("OS");
    }
    if verbose {
        header.extend(["Address", "Version"]);
    }
    header.extend(["Drain", "Eligibility", "Status"]);
    if running.is_some() {
        header.push("Running Allocs");
    }
    let mut rows = vec![header.into_iter().map(str::to_owned).collect()];
    rows.extend(nodes.iter().enumerate().map(|(i, n)| {
        let mut row = vec![
            short_id(&cell(n, "ID"), verbose).to_owned(),
            cell(n, "NodePool"),
            cell(n, "Datacenter"),
            cell(n, "Name"),
            or_none(cell(n, "NodeClass")),
        ];
        if os {
            let name = n.pointer("/Attributes/os.name").and_then(Value::as_str);
            row.push(or_none(name.unwrap_or_default().to_owned()));
        }
        if verbose {
            row.extend([cell(n, "Address"), cell(n, "Version")]);
        }
        row.extend([
            cell(n, "Drain"),
            cell(n, "SchedulingEligibility"),
            cell(n, "Status"),
        ]);
        row.extend(running.and_then(|r| r.get(i)).map(ToString::to_string));
        row
    }));
    columns(&rows)
}

/// The agent's own node ID, `stats.client.node_id` of `GET
/// /v1/agent/self` (`-self`); the error is the line to print,
/// [`ERR_NO_CLIENT`] and with a failed read the error.
pub(crate) fn self_id(rt: &Runtime, client: &Client) -> Result<String, String> {
    let agent = get_value(
        rt,
        client,
        "/v1/agent/self",
        &[],
        &format!("{ERR_NO_CLIENT}:"),
    )?;
    agent
        .pointer("/stats/client/node_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| ERR_NO_CLIENT.to_owned())
}

/// One node, the one `prefix` names or with `None` the agent's own
/// (`-self`): the lookup, the node, then unless `-json`/`-t` its
/// allocations and, unless `-short`, the client's stats and each live
/// allocation's (`docs/protocol/cli.md`, "Nodes (C4)", requests).
fn one(
    a: &NodeStatusArgs,
    prefix: Option<&String>,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    // Provisional: the format flags are checked before any request (unrecorded).
    let format = match format_flags(a.json == Some(true), a.template.clone()) {
        Ok(f) => f,
        Err(e) => return report(err, e),
    };
    let conn = match connect(&a.global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let (rt, client) = &conn;
    let prefix = match prefix {
        Some(p) => p.clone(),
        None => match self_id(rt, client) {
            Ok(id) => id,
            Err(e) => return report(err, &e),
        },
    };
    let id = match rt.block_on(node_id(client, &prefix, a.verbose == Some(true))) {
        Ok(id) => id,
        Err(e) => return e.print(out, err),
    };
    let read = |path: &str| get_value(rt, client, path, &[], ERR_QUERYING_NODES);
    let node = match read(&format!("/v1/node/{id}")) {
        Ok(node) => node,
        Err(e) => return report(err, &e),
    };
    if let Some(text) = formatted(&format, &node, "Node") {
        return match text {
            Ok(text) => finish(&text, None, &conn, env, out, err),
            Err(e) => report(err, &e),
        };
    }
    let allocs = match read(&format!("/v1/node/{id}/allocations")) {
        Ok(allocs) => newest(&allocs),
        Err(e) => return report(err, &e),
    };
    let short = a.short == Some(true);
    let page = format!("clients/{id}");
    let hint = Some((HINT_NODE, page.as_str()));
    let ctx = View {
        node: &node,
        allocs: &allocs,
        verbose: a.verbose == Some(true),
        stats: a.stats == Some(true),
        now: Timestamp::now(),
        tz: time_zone(env),
    };
    if short {
        return finish(&ctx.short(), hint, &conn, env, out, err);
    }
    // Client routes (Q20): a failed read leaves out what needs it.
    let host = get_value(
        rt,
        client,
        "/v1/client/stats",
        &[("node_id", id.clone())],
        "",
    )
    .ok();
    let usage: Vec<Value> = allocs
        .iter()
        .filter(|al| live(al))
        .filter_map(|al| {
            let path = format!("/v1/client/allocation/{}/stats", cell(al, "ID"));
            get_value(rt, client, &path, &[], "").ok()
        })
        .collect();
    finish(&ctx.full(host.as_ref(), &usage), hint, &conn, env, out, err)
}

/// An allocation that holds resources on its node.
///
/// Provisional (CLI core plan Q20): only running allocations are recorded;
/// pending ones count, stopped ones (`complete`, `failed`, `lost`) do not.
pub(crate) fn live(alloc: &Value) -> bool {
    !matches!(
        cell(alloc, "ClientStatus").as_str(),
        "complete" | "failed" | "lost"
    )
}

/// `<none>` for an empty value (`cli-nodes/node-status`).
pub(crate) fn or_none(text: String) -> String {
    if text.is_empty() {
        NONE.to_owned()
    } else {
        text
    }
}

/// A number at `ptr`, 0 when missing.
fn number(v: &Value, ptr: &str) -> f64 {
    v.pointer(ptr).and_then(Value::as_f64).unwrap_or(0.0)
}

/// Megabytes in binary units, as [`ibytes`].
fn mib(mb: f64) -> String {
    ibytes(mb * 1024.0 * 1024.0)
}

/// Seconds as a Go duration: `8h54m58s`, `1m5s`, `0s` (C4 probe, plan
/// "C4 Observed"; masked in the recordings, so provisional, Q20).
fn uptime(secs: u64) -> String {
    let (h, m, s) = (secs / 3600, secs / 60 % 60, secs % 60);
    if h > 0 {
        format!("{h}h{m}m{s}s")
    } else if m > 0 {
        format!("{m}m{s}s")
    } else {
        format!("{s}s")
    }
}

/// What one node's view is built from.
struct View<'a> {
    node: &'a Value,
    allocs: &'a [Value],
    verbose: bool,
    stats: bool,
    now: Timestamp,
    tz: TimeZone,
}

impl View<'_> {
    /// The keys of the node's map at `key`, joined by `,`, or `<none>`.
    // shortcut: what non-empty CSI plugin, host volume and host network maps print is unrecorded; their sorted names here.
    fn names(&self, key: &str) -> String {
        let names: Vec<&str> = self
            .node
            .get(key)
            .and_then(Value::as_object)
            .map(|m| m.keys().map(String::as_str).collect())
            .unwrap_or_default();
        or_none(names.join(","))
    }

    /// The drivers both detected and healthy, by name (`exec,raw_exec`;
    /// which of the two properties decides is open, `cli.md`).
    fn drivers(&self) -> String {
        let up = |d: &Value| {
            ["Detected", "Healthy"]
                .iter()
                .all(|k| d.get(k).and_then(Value::as_bool) == Some(true))
        };
        let names: Vec<&str> = self
            .node
            .get("Drivers")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .filter(|(_, d)| up(d))
            .map(|(n, _)| n.as_str())
            .collect();
        or_none(names.join(","))
    }

    /// The key block's first ten keys (`cli-nodes/node-status`).
    fn keys(&self) -> Vec<(&'static str, String)> {
        let n = self.node;
        vec![
            ("ID", cell(n, "ID")),
            ("Name", cell(n, "Name")),
            ("Node Pool", cell(n, "NodePool")),
            ("Class", or_none(cell(n, "NodeClass"))),
            ("DC", cell(n, "Datacenter")),
            ("Drain", cell(n, "Drain")),
            ("Eligibility", cell(n, "SchedulingEligibility")),
            ("Status", cell(n, "Status")),
            ("CSI Controllers", self.names("CSIControllerPlugins")),
            ("CSI Drivers", self.names("CSINodePlugins")),
        ]
    }

    /// The keys after `Uptime`, the last named `driver_key`.
    // shortcut: CSI Volumes is always <none>, as recorded for a node without CSI plugins.
    fn tail(&self, driver_key: &'static str) -> [(&'static str, String); 4] {
        [
            ("Host Volumes", self.names("HostVolumes")),
            ("Host Networks", self.names("HostNetworks")),
            ("CSI Volumes", NONE.to_owned()),
            (driver_key, self.drivers()),
        ]
    }

    /// `Allocations`: the allocation table, or [`NO_ALLOCS`]; full IDs with
    /// `-verbose` (unrecorded with allocations).
    fn allocations(&self) -> String {
        let table = if self.allocs.is_empty() {
            format!("{NO_ALLOCS}\n")
        } else {
            alloc_table(self.allocs, self.verbose, false, self.now, &self.tz)
        };
        format!("Allocations\n{table}")
    }

    /// `-short`: the key block with `Drivers`, then `Allocations`
    /// (`cli-nodes/node-status-short`).
    fn short(&self) -> String {
        let mut rows = self.keys();
        rows.extend(self.tail("Drivers"));
        format!("{}\n{}", kv(&rows), self.allocations())
    }

    /// Every section (`cli-nodes/node-status`, `node-status-verbose`,
    /// `node-status-alloc`); without `host` (Q20) no `Uptime` and no host
    /// section.
    fn full(&self, host: Option<&Value>, usage: &[Value]) -> String {
        let mut rows = self.keys();
        if let Some(h) = host {
            let secs = h.get("Uptime").and_then(Value::as_u64).unwrap_or(0);
            rows.push(("Uptime", uptime(secs)));
        }
        if !self.verbose {
            rows.extend(self.tail("Driver Status"));
        }
        let mut blocks = vec![kv(&rows)];
        if self.verbose {
            blocks.push(self.driver_table());
        }
        blocks.push(self.events());
        blocks.extend(self.resources(host, usage));
        if let Some(h) = host.filter(|_| self.stats) {
            blocks.extend(host_stats(h));
        }
        blocks.push(self.allocations());
        if self.verbose {
            for key in ["Attributes", "Meta"] {
                let rows: Vec<(&str, String)> = self
                    .node
                    .get(key)
                    .and_then(Value::as_object)
                    .into_iter()
                    .flatten()
                    .map(|(k, v)| (k.as_str(), v.as_str().unwrap_or_default().to_owned()))
                    .collect();
                blocks.push(format!("{key}\n{}", kv(&rows)));
            }
        }
        blocks.join("\n")
    }

    /// The RFC 3339 time at `key` of `v`, to the second.
    fn time(&self, v: &Value, key: &str) -> String {
        let ts = v
            .get(key)
            .and_then(Value::as_str)
            .and_then(|t| t.parse().ok());
        date(ts, &self.tz)
    }

    /// `-verbose`'s `Drivers`: every driver by name
    /// (`cli-nodes/node-status-verbose`).
    fn driver_table(&self) -> String {
        let mut rows = vec![
            ["Driver", "Detected", "Healthy", "Message", "Time"]
                .map(str::to_owned)
                .to_vec(),
        ];
        let drivers = self
            .node
            .get("Drivers")
            .and_then(Value::as_object)
            .into_iter()
            .flatten();
        rows.extend(drivers.map(|(name, d)| {
            vec![
                name.clone(),
                cell(d, "Detected"),
                cell(d, "Healthy"),
                or_none(cell(d, "HealthDescription")),
                self.time(d, "UpdateTime"),
            ]
        }));
        format!("Drivers\n{}", columns(&rows))
    }

    /// `Node Events`, newest first; `-verbose` adds `Details`.
    // shortcut: every event; the reference may cut long lists, unrecorded.
    fn events(&self) -> String {
        let mut header = vec!["Time", "Subsystem", "Message"];
        if self.verbose {
            header.push("Details");
        }
        let mut rows = vec![header.into_iter().map(str::to_owned).collect()];
        let events = self
            .node
            .get("Events")
            .and_then(Value::as_array)
            .map_or(&[][..], Vec::as_slice);
        rows.extend(events.iter().rev().map(|e| {
            let mut row = vec![
                self.time(e, "Timestamp"),
                cell(e, "Subsystem"),
                cell(e, "Message"),
            ];
            if self.verbose {
                row.push(details(e));
            }
            row
        }));
        format!("Node Events\n{}", columns(&rows))
    }

    /// `Allocated Resources` (sums over the live allocations),
    /// `Allocation Resource Utilization` (sums over their stats, `usage`)
    /// and, with `host`, `Host Resource Utilization`.
    fn resources(&self, host: Option<&Value>, usage: &[Value]) -> Vec<String> {
        let n = self.node;
        let (cpu, memory) = (
            number(n, "/NodeResources/Cpu/CpuShares"),
            number(n, "/NodeResources/Memory/MemoryMB"),
        );
        let live: Vec<&Value> = self.allocs.iter().filter(|al| live(al)).collect();
        // A fold from 0, as an empty f64 sum is -0 and prints `-0`.
        let sum = |ptr: &str| live.iter().fold(0.0, |t, al| t + number(al, ptr));
        let used = |ptr: &str| usage.iter().fold(0.0, |t, u| t + number(u, ptr));
        let disk = number(n, "/NodeResources/Disk/DiskMB");
        let mut blocks = vec![
            table(
                "Allocated Resources",
                &["CPU", "Memory", "Disk", "Alloc Count"],
                vec![
                    format!("{:.0}/{cpu:.0} MHz", sum("/Resources/CPU")),
                    format!("{}/{}", mib(sum("/Resources/MemoryMB")), mib(memory)),
                    format!("{}/{}", mib(sum("/Resources/DiskMB")), mib(disk)),
                    live.len().to_string(),
                ],
            ),
            table(
                "Allocation Resource Utilization",
                &["CPU", "Memory"],
                vec![
                    format!(
                        "{:.0}/{cpu:.0} MHz",
                        used("/ResourceUsage/CpuStats/TotalTicks")
                    ),
                    format!(
                        "{}/{}",
                        ibytes(used("/ResourceUsage/MemoryStats/RSS")),
                        mib(memory)
                    ),
                ],
            ),
        ];
        if let Some(h) = host {
            // shortcut: the disk shows the storage volume alone, as recorded with DiskStats null; its use is unrecorded.
            let volume = n
                .pointer("/Attributes/unique.storage.volume")
                .and_then(Value::as_str);
            blocks.push(table(
                "Host Resource Utilization",
                &["CPU", "Memory", "Disk"],
                vec![
                    format!("{:.0}/{cpu:.0} MHz", number(h, "/CPUTicksConsumed")),
                    format!(
                        "{}/{}",
                        ibytes(number(h, "/Memory/Used")),
                        ibytes(number(h, "/Memory/Total"))
                    ),
                    format!("({})", volume.unwrap_or_default()),
                ],
            ));
        }
        blocks
    }
}

/// `-stats` after `Host Resource Utilization`: a key block per CPU (its
/// `User`, `System` and `Idle` in percent), then the host's memory and
/// disk (`cli-phase1-flags/node-status-stats`).
// shortcut: Disk Stats prints its heading alone, as recorded with DiskStats null; set disk stats are unrecorded.
fn host_stats(h: &Value) -> [String; 3] {
    let cpus: Vec<String> = h
        .get("CPU")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|c| {
            let pct = |k: &str| format!("{:.2}%", number(c, &format!("/{k}")));
            kv(&[
                ("CPU", cell(c, "CPU")),
                ("User", pct("User")),
                ("System", pct("System")),
                ("Idle", pct("Idle")),
            ])
        })
        .collect();
    let mem = |k: &str| ibytes(number(h, &format!("/Memory/{k}")));
    let memory = kv(&[
        ("Total", mem("Total")),
        ("Available", mem("Available")),
        ("Used", mem("Used")),
        ("Free", mem("Free")),
    ]);
    [
        format!("CPU Stats\n{}", cpus.join("\n")),
        format!("Memory Stats\n{memory}"),
        "Disk Stats\n".to_owned(),
    ]
}

/// A titled table of one row.
fn table(title: &str, header: &[&str], row: Vec<String>) -> String {
    let header = header.iter().map(|h| (*h).to_owned()).collect();
    format!("{title}\n{}", columns(&[header, row]))
}

/// An event's `Details` (`-verbose`): `<none>` when empty
/// (`cli-nodes/node-status-verbose`).
// shortcut: set details print as `key: value` pairs joined by `, `, unrecorded; fix once a recording has some.
fn details(event: &Value) -> String {
    let pairs: Vec<String> = event
        .get("Details")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .map(|(k, v)| format!("{k}: {}", v.as_str().unwrap_or_default()))
        .collect();
    or_none(pairs.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: CLI-003 (Uptime as a Go duration, plan C4 probe `8h54m58s`;
    // provisional, Q20)
    #[test]
    fn uptime_reads_like_go() {
        for (secs, want) in [
            (0, "0s"),
            (59, "59s"),
            (65, "1m5s"),
            (3600, "1h0m0s"),
            (32_098, "8h54m58s"),
        ] {
            assert_eq!(uptime(secs), want);
        }
    }
}
