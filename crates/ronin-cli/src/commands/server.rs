//! `server members`, `server join` and `server force-leave`
//! (`docs/protocol/cli.md`, "Server gossip").

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;

use serde_json::Value;

use super::{
    ERR_ONE_ARG, Env, ServerForceLeaveArgs, ServerJoinArgs, ServerMembersArgs, answer, cell,
    connect, finish, formatted, get_value,
};
use crate::output::{columns, format_flags};
use crate::report;

/// The hint after the member table (`cli-server/members`).
pub const HINT_SERVERS: &str = "View and manage Nomad servers in the Web UI";

/// Prefix of a failed member list request, followed by the error.
///
/// Provisional: unrecorded.
pub const ERR_QUERYING_SERVERS: &str = "Error querying servers:";

/// Prefix of a failed leader request, followed by the error.
///
/// Provisional: unrecorded.
pub const ERR_QUERYING_LEADER: &str = "Error querying leader:";

/// Prefix of a failed join, followed by the agent's error
/// (`cli-server/join-nowhere`).
pub const ERR_JOINING: &str = "Error joining:";

/// What a successful join prints around the count (public `server join`
/// docs: `Joined 1 servers successfully`).
pub const JOINED: &str = "Joined";

/// Prefix of a failed force-leave, followed by the error.
///
/// Provisional: unrecorded.
pub const ERR_FORCE_LEAVE: &str = "Error force-leaving server:";

/// `server members [-detailed|-verbose] [-json|-t]`: `GET /v1/agent/members`,
/// then `GET /v1/status/leader?region=` for each member region; a member
/// leads when its `rpc_addr:port` is its region's leader. The table, with
/// the hint; `-verbose` (or `-detailed`) adds the protocol and the tags;
/// `-json` and `-t` print the members with the `Leader` tag added, without
/// the hint (`cli-server/members`,
/// `members-detailed`, `members-verbose`, `members-json`).
pub fn server_members(
    a: &ServerMembersArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let conn = match connect(&a.global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let (rt, client) = &conn;
    let members = match get_value(rt, client, "/v1/agent/members", &[], ERR_QUERYING_SERVERS) {
        Ok(v) => v,
        Err(e) => return report(err, &e),
    };
    // shortcut: rows in the agent's order (by name), as the one recorded member shows; sort once a recording has several.
    let mut members: Vec<Value> = members
        .get("Members")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    // Each region's leader, asked in that region (`?region=`), regions in name order.
    let regions: BTreeSet<String> = members
        .iter()
        .map(|m| cell(m.get("Tags").unwrap_or(&Value::Null), "region"))
        .collect();
    let mut leaders = BTreeMap::new();
    for region in regions {
        let query = [("region", region.clone())];
        match get_value(rt, client, "/v1/status/leader", &query, ERR_QUERYING_LEADER) {
            Ok(v) => leaders.insert(region, v.as_str().unwrap_or_default().to_owned()),
            Err(e) => return report(err, &e),
        };
    }
    let format = match format_flags(a.json == Some(true), a.template.clone()) {
        Ok(f) => f,
        Err(e) => return report(err, e),
    };
    for m in &mut members {
        let region = cell(m.get("Tags").unwrap_or(&Value::Null), "region");
        let leads = leaders.get(&region) == Some(&rpc_address(m));
        if let Some(tags) = m.get_mut("Tags").and_then(Value::as_object_mut) {
            tags.insert("Leader".into(), leads.to_string().into());
        }
    }
    if let Some(text) = formatted(&format, &Value::Array(members.clone()), "AgentMember") {
        return match text {
            Ok(text) => finish(&text, None, &conn, env, out, err),
            Err(e) => report(err, &e),
        };
    }
    let verbose = a.verbose == Some(true) || a.detailed == Some(true);
    let text = member_table(&members, verbose);
    finish(&text, Some((HINT_SERVERS, "servers")), &conn, env, out, err)
}

/// A member's `rpc_addr:port`, as `/v1/status/leader` names the leader
/// (an IPv6 address in brackets).
fn rpc_address(m: &Value) -> String {
    let tags = m.get("Tags").unwrap_or(&Value::Null);
    let (ip, port) = (cell(tags, "rpc_addr"), cell(tags, "port"));
    if ip.contains(':') {
        format!("[{ip}]:{port}")
    } else {
        format!("{ip}:{port}")
    }
}

/// The member table; `verbose` adds the protocol and the tags, `key=value`
/// joined by commas (`cli-server/members`, `members-verbose`).
fn member_table(members: &[Value], verbose: bool) -> String {
    let mut header = vec!["Name", "Address", "Port", "Status", "Leader"];
    if verbose {
        header.push("Protocol");
    }
    header.extend(["Raft Version", "Build", "Datacenter", "Region"]);
    if verbose {
        header.push("Tags");
    }
    let mut rows = vec![header.into_iter().map(str::to_owned).collect::<Vec<_>>()];
    for m in members {
        let tags = m.get("Tags").unwrap_or(&Value::Null);
        let mut row = vec![
            cell(m, "Name"),
            cell(m, "Addr"),
            cell(m, "Port"),
            cell(m, "Status"),
            cell(tags, "Leader"),
        ];
        if verbose {
            row.push(cell(m, "ProtocolCur"));
        }
        row.extend(["raft_vsn", "build", "dc", "region"].map(|k| cell(tags, k)));
        if verbose {
            // The table's tags are the agent's: without the added Leader.
            let pairs: Vec<String> = tags
                .as_object()
                .into_iter()
                .flatten()
                .filter(|(k, _)| *k != "Leader")
                .map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or_default()))
                .collect();
            row.push(pairs.join(","));
        }
        rows.push(row);
    }
    columns(&rows)
}

/// `server join <addr>...`: `PUT /v1/agent/join?address=…` for every
/// address; the count joined, or the agent's error on stderr as it is
/// (`cli-server/join-nowhere`).
pub fn server_join(
    a: &ServerJoinArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    if a.args.is_empty() {
        return report(err, &format!("{ERR_ONE_ARG} <addr>"));
    }
    let (rt, client) = match connect(&a.global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let query: Vec<(&str, String)> = a.args.iter().map(|x| ("address", x.clone())).collect();
    let answer = match answer(
        rt.block_on(client.put("/v1/agent/join", &query, None)),
        ERR_JOINING,
    ) {
        Ok(v) => v,
        Err(e) => return report(err, &e),
    };
    let error = cell(&answer, "error");
    if !error.is_empty() {
        // The agent's multierror ends in blank lines, printed as they are.
        let _ = writeln!(err, "{ERR_JOINING} failed joining: {error}");
        return 1;
    }
    match writeln!(
        out,
        "{JOINED} {} servers successfully",
        cell(&answer, "num_joined")
    ) {
        Ok(()) => 0,
        Err(e) => report(err, &e.to_string()),
    }
}

/// `server force-leave [-prune] <node>`: `PUT
/// /v1/agent/force-leave?node=…[&prune=1]`; prints nothing
/// (`cli-server/force-leave-unknown`, `force-leave-prune`).
pub fn server_force_leave(a: &ServerForceLeaveArgs, env: Env<'_>, err: &mut dyn Write) -> u8 {
    let [node] = a.args.as_slice() else {
        return report(err, &format!("{ERR_ONE_ARG} <node>"));
    };
    let (rt, client) = match connect(&a.global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let mut query = vec![("node", node.clone())];
    if a.prune == Some(true) {
        query.push(("prune", "1".into()));
    }
    match rt.block_on(client.put("/v1/agent/force-leave", &query, None)) {
        Ok(_) => 0,
        Err(e) => report(err, &format!("{ERR_FORCE_LEAVE} {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::tests::serve;
    use crate::output::ERR_BOTH_FORMATS;

    const MEMBERS: &str = r#"{"Members":[
        {"Name":"a.global","Addr":"10.0.0.1","Port":4648,"Status":"alive","ProtocolCur":2,
         "Tags":{"rpc_addr":"10.0.0.1","port":"4647","region":"global","dc":"dc1","build":"2.0.7","raft_vsn":"3"}},
        {"Name":"b.eu","Addr":"::1","Port":4648,"Status":"left","ProtocolCur":2,
         "Tags":{"rpc_addr":"::1","port":"4647","region":"eu","dc":"dc2","build":"2.0.7","raft_vsn":"3"}},
        {"Name":"c.global","Addr":"10.0.0.2","Port":4648,"Status":"failed","ProtocolCur":2,
         "Tags":{"rpc_addr":"10.0.0.2","port":"4647","region":"global","dc":"dc1","build":"2.0.7","raft_vsn":"3"}}]}"#;

    /// Runs `f` against an agent answering `bodies` in turn, hints off:
    /// exit code, stdout, stderr.
    fn run<A>(
        f: fn(&A, Env<'_>, &mut dyn Write, &mut dyn Write) -> u8,
        a: &A,
        bodies: Vec<&'static str>,
    ) -> (u8, String, String) {
        let addr = serve(bodies);
        let env = |k: &str| match k {
            "NOMAD_ADDR" => Some(addr.clone()),
            "NOMAD_CLI_SHOW_HINTS" => Some("0".into()),
            _ => None,
        };
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = f(a, &env, &mut out, &mut err);
        (
            code,
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    fn force_leave(
        a: &ServerForceLeaveArgs,
        env: Env<'_>,
        _: &mut dyn Write,
        err: &mut dyn Write,
    ) -> u8 {
        server_force_leave(a, env, err)
    }

    // req: CLI-002, WIRE-003 (server members: each region's leader asked in
    // that region, regions in name order; IPv6 leaders in brackets;
    // -verbose adds the protocol and the agent's tags)
    #[test]
    fn members_mark_each_regions_leader() {
        let bodies = vec![MEMBERS, r#""[::1]:4647""#, r#""10.0.0.1:4647""#];
        let (code, out, err) = run(
            server_members,
            &ServerMembersArgs::default(),
            bodies.clone(),
        );
        assert_eq!((code, err.as_str()), (0, ""));
        assert_eq!(
            out,
            "Name      Address   Port  Status  Leader  Raft Version  Build  Datacenter  Region\n\
             a.global  10.0.0.1  4648  alive   true    3             2.0.7  dc1         global\n\
             b.eu      ::1       4648  left    true    3             2.0.7  dc2         eu\n\
             c.global  10.0.0.2  4648  failed  false   3             2.0.7  dc1         global\n"
        );
        let verbose = ServerMembersArgs {
            verbose: Some(true),
            ..ServerMembersArgs::default()
        };
        let (_, out, _) = run(server_members, &verbose, bodies.clone());
        assert!(
            out.starts_with("Name      Address   Port  Status  Leader  Protocol  Raft Version"),
            "{out}"
        );
        assert!(out.contains("  2         3  "), "{out}");
        assert!(
            out.contains(
                "global  build=2.0.7,dc=dc1,port=4647,raft_vsn=3,region=global,rpc_addr=10.0.0.1\n"
            ),
            "{out}"
        );
        let detailed = ServerMembersArgs {
            detailed: Some(true),
            ..ServerMembersArgs::default()
        };
        assert_eq!(run(server_members, &detailed, bodies.clone()).1, out);
        let template = ServerMembersArgs {
            template: Some("{{range .}}{{.Name}} {{.Tags.Leader}};{{end}}".into()),
            ..ServerMembersArgs::default()
        };
        assert_eq!(
            run(server_members, &template, bodies.clone()).1,
            "a.global true;b.eu true;c.global false;\n"
        );
        let both = ServerMembersArgs {
            json: Some(true),
            ..template
        };
        assert_eq!(
            run(server_members, &both, bodies).2,
            format!("{ERR_BOTH_FORMATS}\n")
        );
    }

    // req: CLI-002 (server members: a member without tags has empty
    // cells and leads nothing; a template error)
    #[test]
    fn members_without_tags_and_template_errors() {
        let bare = r#"{"Members":[{"Name":"x","Tags":null}]}"#;
        let (code, out, _) = run(
            server_members,
            &ServerMembersArgs::default(),
            vec![bare, r#""""#],
        );
        assert_eq!(code, 0);
        // Name, then empty cells; the empty leader matches no `:` address.
        assert_eq!(out.lines().nth(1).map(str::trim_end), Some("x"));
        let broken = ServerMembersArgs {
            template: Some("{{".into()),
            ..ServerMembersArgs::default()
        };
        let (code, _, err) = run(server_members, &broken, vec![MEMBERS, r#""""#, r#""""#]);
        assert_eq!(code, 1);
        assert!(err.starts_with("Error formatting"), "{err}");
    }

    // req: CLI-002 (an unusable client and a closed stdout end the server
    // commands with exit 1)
    #[test]
    fn client_and_stdout_failures() {
        let global = crate::global::Global {
            ca_cert: Some("/nonexistent".into()),
            ..crate::global::Global::default()
        };
        let none = |_: &str| None;
        let mut err = Vec::new();
        let members = ServerMembersArgs {
            global: global.clone(),
            ..ServerMembersArgs::default()
        };
        assert_eq!(
            server_members(&members, &none, &mut Vec::new(), &mut err),
            1
        );
        let join = ServerJoinArgs {
            global: global.clone(),
            args: vec!["a".into()],
        };
        assert_eq!(server_join(&join, &none, &mut Vec::new(), &mut err), 1);
        let leave = ServerForceLeaveArgs {
            global,
            args: vec!["a".into()],
            ..ServerForceLeaveArgs::default()
        };
        assert_eq!(server_force_leave(&leave, &none, &mut err), 1);
        let err = String::from_utf8(err).unwrap();
        assert_eq!(
            err.lines()
                .filter(|l| l.starts_with(super::super::ERR_CLIENT))
                .count(),
            3,
            "{err}"
        );

        let addr = serve(vec![r#"{"error":"","num_joined":1}"#]);
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
        let join = ServerJoinArgs {
            args: vec!["a".into()],
            ..ServerJoinArgs::default()
        };
        let mut err = Vec::new();
        assert_eq!(
            server_join(&join, &env, &mut crate::commands::tests::Broken, &mut err),
            1
        );
        assert_eq!(String::from_utf8(err).unwrap(), "closed\n");
    }

    // req: CLI-002 (server members: a failed request names what it asked)
    #[test]
    fn members_report_failed_requests() {
        let a = ServerMembersArgs::default();
        let (code, _, err) = run(server_members, &a, vec!["HTTP/1.1 500 x\r\nno"]);
        assert_eq!(code, 1);
        assert_eq!(
            err,
            format!("{ERR_QUERYING_SERVERS} Unexpected response code: 500 (no)\n")
        );
        let (code, _, err) = run(server_members, &a, vec![MEMBERS, "HTTP/1.1 500 x\r\nno"]);
        assert_eq!(code, 1);
        assert_eq!(
            err,
            format!("{ERR_QUERYING_LEADER} Unexpected response code: 500 (no)\n")
        );
        // No members: no leader to ask, the header alone.
        let (code, out, _) = run(server_members, &a, vec!["{}"]);
        assert_eq!((code, out.lines().count()), (0, 1));
    }

    // req: CLI-002, WIRE-003 (server join: the count joined; the agent's
    // error as it is, blank lines kept (cli-server/join-nowhere); no address)
    #[test]
    fn join_prints_the_count_or_the_error() {
        let a = ServerJoinArgs {
            args: vec!["10.0.0.1".into(), "10.0.0.2:4648".into()],
            ..ServerJoinArgs::default()
        };
        // A 200 answer that is no JSON is an error, not a join.
        let (code, out, err) = run(server_join, &a, vec!["no json"]);
        assert_eq!((code, out.as_str()), (1, ""));
        assert!(err.starts_with(&format!("{ERR_JOINING} ")), "{err}");
        assert_eq!(
            run(
                server_join,
                &a,
                vec![r#"{"error":"","num_joined":2,"warning":""}"#]
            ),
            (
                0,
                format!("{JOINED} 2 servers successfully\n"),
                String::new()
            )
        );
        let failed = r#"{"error":"1 error occurred:\n\t* failed to join x: no\n\n","num_joined":0,"warning":""}"#;
        assert_eq!(
            run(server_join, &a, vec![failed]),
            (
                1,
                String::new(),
                format!(
                    "{ERR_JOINING} failed joining: 1 error occurred:\n\t* failed to join x: no\n\n\n"
                )
            )
        );
        assert_eq!(
            run(server_join, &a, vec!["HTTP/1.1 500 x\r\nno"]).2,
            format!("{ERR_JOINING} Unexpected response code: 500 (no)\n")
        );
        assert_eq!(
            run(server_join, &ServerJoinArgs::default(), vec![]),
            (1, String::new(), format!("{ERR_ONE_ARG} <addr>\n"))
        );
    }

    // req: CLI-002, WIRE-003 (server force-leave: silent on success; one
    // node only; a refusal)
    #[test]
    fn force_leave_is_silent() {
        let a = ServerForceLeaveArgs {
            prune: Some(true),
            args: vec!["b.global".into()],
            ..ServerForceLeaveArgs::default()
        };
        assert_eq!(
            run(force_leave, &a, vec![""]),
            (0, String::new(), String::new())
        );
        let kept = ServerForceLeaveArgs {
            prune: None,
            ..a.clone()
        };
        assert_eq!(run(force_leave, &kept, vec![""]).0, 0);
        assert_eq!(
            run(force_leave, &a, vec!["HTTP/1.1 500 x\r\nno"]).2,
            format!("{ERR_FORCE_LEAVE} Unexpected response code: 500 (no)\n")
        );
        let two = ServerForceLeaveArgs {
            args: vec!["a".into(), "b".into()],
            ..ServerForceLeaveArgs::default()
        };
        assert_eq!(
            run(force_leave, &two, vec![]).2,
            format!("{ERR_ONE_ARG} <node>\n")
        );
    }
}
