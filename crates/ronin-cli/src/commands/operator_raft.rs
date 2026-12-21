//! `operator raft list-peers`, `remove-peer` and `transfer-leadership`
//! (`docs/protocol/cli.md`, "Operator raft and `status <identifier>`").

use std::io::Write;

use ronin_api::ApiError;
use serde_json::Value;

use super::{Env, ListPeersArgs, PeerArgs, RemovePeerArgs, cell, connect, get_value};
use crate::output::columns;
use crate::report;

/// `remove-peer` with neither flag (`cli-operator-status/remove-peer-no-flag`).
pub const MISSING_PEER: &str = "Missing peer id required";

/// `transfer-leadership` with neither flag
/// (`cli-operator-status/transfer-leadership-no-flag`).
pub const ERR_TRANSFER_NO_PEER: &str =
    "Error transferring leadership to peer: an address or id is required for the destination peer";

/// Prefix of a failed `remove-peer`, followed by the error
/// (`cli-operator-status/remove-peer-unknown`).
pub const ERR_PEER_REMOVE: &str = "Error removing peer:";

/// Prefix of a failed `transfer-leadership`, followed by the error
/// (`cli-operator-status/transfer-leadership-unknown`).
pub const ERR_LEADERSHIP: &str = "Error transferring leadership to peer:";

/// Prefix of a failed `list-peers`, followed by the error.
///
/// Provisional (CLI core plan Q23): unrecorded.
pub const ERR_LISTING_PEERS: &str = "Error querying Raft configuration:";

/// After [`ERR_LEADERSHIP`]: `transfer-leadership` with both flags, before
/// any request (`cli-cluster/transfer-leadership-both`).
pub const BOTH_PEERS: &str = "cannot give both an address and id";

/// What a successful `remove-peer` prints before the quoted ID.
///
/// Provisional (Q23): seen in two recording runs of `cli-cluster` and a
/// probe (`docs/protocol/cli.md`, "Cluster (C6)"); the step is not kept
/// while schema-check takes no empty 200 body.
pub const PEER_REMOVED: &str = "Removed peer with id";

/// What a successful `transfer-leadership` prints before `id` or `address`
/// and the quoted peer (`cli-cluster/transfer-leadership-id`,
/// `transfer-leadership-address`).
pub const LEADERSHIP_TRANSFERRED: &str = "Transferred leadership to peer with";

/// The State of the leader's row (`cli-operator-status/list-peers`).
pub const LEADER: &str = "leader";

/// The State of every other row (`cli-cluster/list-peers`).
pub const FOLLOWER: &str = "follower";

/// `operator raft list-peers [-stale]`: `GET
/// /v1/operator/raft/configuration` and the server table, rows by node
/// name (`cli-operator-status/list-peers`, `list-peers-stale`,
/// `cli-cluster/list-peers`). No hint.
pub fn list_peers(a: &ListPeersArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    let (rt, client) = match connect(&a.global, env) {
        Ok(conn) => conn,
        Err(e) => return report(err, &e),
    };
    let query: Vec<(&str, String)> = if a.stale == Some(true) {
        vec![("stale", String::new())]
    } else {
        Vec::new()
    };
    let conf = match get_value(
        &rt,
        &client,
        "/v1/operator/raft/configuration",
        &query,
        ERR_LISTING_PEERS,
    ) {
        Ok(conf) => conf,
        Err(e) => return report(err, &e),
    };
    let mut rows = vec![
        ["Node", "ID", "Address", "State", "Voter", "RaftProtocol"]
            .map(String::from)
            .to_vec(),
    ];
    let mut servers: Vec<&Value> = conf
        .get("Servers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .collect();
    servers.sort_by_key(|s| cell(s, "Node"));
    for s in servers {
        let state = if s.get("Leader") == Some(&Value::Bool(true)) {
            LEADER
        } else {
            FOLLOWER
        };
        rows.push(vec![
            cell(s, "Node"),
            cell(s, "ID"),
            cell(s, "Address"),
            state.to_owned(),
            cell(s, "Voter"),
            cell(s, "RaftProtocol"),
        ]);
    }
    match write!(out, "{}", columns(&rows)) {
        Ok(()) => 0,
        Err(e) => report(err, &e.to_string()),
    }
}

/// A flag's value; an empty one counts as unset.
fn flag(v: Option<&String>) -> Option<&str> {
    v.map(String::as_str).filter(|s| !s.is_empty())
}

/// `operator raft remove-peer -peer-id`: `DELETE
/// /v1/operator/raft/peer?id=` (`cli-operator-status/remove-peer-unknown`;
/// success: [`PEER_REMOVED`]). It takes no `-peer-address`
/// (`cli-cluster/remove-peer-address`).
pub fn remove_peer(
    a: &RemovePeerArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let Some(id) = flag(a.peer_id.as_ref()) else {
        return report(err, MISSING_PEER);
    };
    let (rt, client) = match connect(&a.global, env) {
        Ok(conn) => conn,
        Err(e) => return report(err, &e),
    };
    let path = "/v1/operator/raft/peer";
    let sent = rt.block_on(client.delete(path, &[("id", id.to_owned())]));
    finish(
        sent,
        ERR_PEER_REMOVE,
        &format!("{PEER_REMOVED} {id:?}"),
        out,
        err,
    )
}

/// `operator raft transfer-leadership -peer-id|-peer-address`: `PUT
/// /v1/operator/raft/transfer-leadership?id=` (`address=`), no body
/// (`cli-operator-status/transfer-leadership-unknown`,
/// `cli-cluster/transfer-leadership-id`, `transfer-leadership-address`).
pub fn transfer_leadership(
    a: &PeerArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let (key, peer) = match (flag(a.peer_id.as_ref()), flag(a.peer_address.as_ref())) {
        (None, None) => return report(err, ERR_TRANSFER_NO_PEER),
        (Some(_), Some(_)) => return report(err, &format!("{ERR_LEADERSHIP} {BOTH_PEERS}")),
        (Some(id), None) => ("id", id),
        (None, Some(address)) => ("address", address),
    };
    let query = [(key, peer.to_owned())];
    let (rt, client) = match connect(&a.global, env) {
        Ok(conn) => conn,
        Err(e) => return report(err, &e),
    };
    let sent = rt.block_on(client.put("/v1/operator/raft/transfer-leadership", &query, None));
    let done = format!("{LEADERSHIP_TRANSFERRED} {key} {peer:?}");
    finish(sent, ERR_LEADERSHIP, &done, out, err)
}

/// Prints the failure after `prefix`, or `done`.
// shortcut: Rust's {:?} quoting stands in for Go's %q (R3); differs only for unusual characters.
fn finish<T>(
    sent: Result<T, ApiError>,
    prefix: &str,
    done: &str,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    if let Err(e) = sent {
        return report(err, &format!("{prefix} {e}"));
    }
    match writeln!(out, "{done}") {
        Ok(()) => 0,
        Err(e) => report(err, &e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::ERR_CLIENT;
    use crate::commands::tests::{Broken, serve};
    use crate::global::Global;

    const CONF: &str = r#"{"Servers":[{"Node":"n2","Leader":true},{"Address":"a:1","ID":"i1","Leader":false,"Node":"n1","RaftProtocol":"3","Voter":false}]}"#;

    /// `remove_peer` for the `PeerArgs` the other tests build.
    fn remove(a: &PeerArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
        let a = RemovePeerArgs {
            global: a.global.clone(),
            peer_id: a.peer_id.clone(),
        };
        remove_peer(&a, env, out, err)
    }

    fn run(
        f: fn(&PeerArgs, Env<'_>, &mut dyn Write, &mut dyn Write) -> u8,
        a: &PeerArgs,
        body: &'static str,
    ) -> (u8, String, String) {
        let addr = serve(vec![body]);
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = f(
            a,
            &|k| (k == "NOMAD_ADDR").then(|| addr.clone()),
            &mut out,
            &mut err,
        );
        (
            code,
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    // req: CLI-002 (list-peers: rows by node name, followers, servers
    // without fields, cli-cluster/list-peers; a refused answer; Q23)
    #[test]
    fn list_peers_rows_and_errors() {
        let addr = serve(vec![CONF]);
        let mut out = Vec::new();
        let a = ListPeersArgs {
            stale: Some(true),
            ..ListPeersArgs::default()
        };
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
        assert_eq!(list_peers(&a, &env, &mut out, &mut Vec::new()), 0);
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "Node  ID  Address  State     Voter  RaftProtocol\nn1    i1  a:1      follower  false  3\nn2                 leader           \n"
        );
        let addr = serve(vec!["{}"]);
        let mut out = Vec::new();
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
        assert_eq!(
            list_peers(&ListPeersArgs::default(), &env, &mut out, &mut Vec::new()),
            0
        );
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "Node  ID  Address  State  Voter  RaftProtocol\n"
        );
        let addr = serve(vec!["HTTP/1.1 500 x\r\nno"]);
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
        let mut err = Vec::new();
        assert_eq!(
            list_peers(&ListPeersArgs::default(), &env, &mut Vec::new(), &mut err),
            1
        );
        assert_eq!(
            String::from_utf8(err).unwrap(),
            format!("{ERR_LISTING_PEERS} Unexpected response code: 500 (no)\n")
        );
    }

    // req: CLI-002 (remove-peer and transfer-leadership: the success texts,
    // cli-cluster/transfer-leadership-id (remove-peer: Q23),
    // transfer-leadership-address; both flags, transfer-leadership-both)
    #[test]
    fn peer_writes() {
        let id = PeerArgs {
            peer_id: Some("i".into()),
            ..PeerArgs::default()
        };
        let address = PeerArgs {
            peer_address: Some("a:1".into()),
            ..PeerArgs::default()
        };
        assert_eq!(
            run(remove, &id, "{}"),
            (0, format!("{PEER_REMOVED} \"i\"\n"), String::new())
        );
        assert_eq!(
            run(transfer_leadership, &id, ""),
            (
                0,
                format!("{LEADERSHIP_TRANSFERRED} id \"i\"\n"),
                String::new()
            )
        );
        assert_eq!(
            run(transfer_leadership, &address, "{}"),
            (
                0,
                format!("{LEADERSHIP_TRANSFERRED} address \"a:1\"\n"),
                String::new()
            )
        );
        let both = PeerArgs {
            peer_address: Some("a:1".into()),
            ..id.clone()
        };
        assert_eq!(
            run(transfer_leadership, &both, "").2,
            format!("{ERR_LEADERSHIP} {BOTH_PEERS}\n")
        );
        let empty = PeerArgs {
            peer_id: Some(String::new()),
            ..PeerArgs::default()
        };
        assert_eq!(run(remove, &empty, "").2, format!("{MISSING_PEER}\n"));
        assert_eq!(
            run(transfer_leadership, &id, "HTTP/1.1 400 x\r\nbad").2,
            format!("{ERR_LEADERSHIP} Unexpected response code: 400 (bad)\n")
        );
    }

    // req: CLI-002 (an unusable client and a closed stdout end the command
    // with exit 1)
    #[test]
    fn client_and_stdout_failures() {
        let bad = Global {
            ca_cert: Some("/nonexistent".into()),
            ..Global::default()
        };
        let env = |_: &str| None;
        let id = PeerArgs {
            peer_id: Some("i".into()),
            global: bad.clone(),
            ..PeerArgs::default()
        };
        for f in [remove, transfer_leadership] {
            let mut err = Vec::new();
            assert_eq!(f(&id, &env, &mut Vec::new(), &mut err), 1);
            assert!(String::from_utf8(err).unwrap().starts_with(ERR_CLIENT));
        }
        let mut err = Vec::new();
        let a = ListPeersArgs {
            global: bad,
            ..ListPeersArgs::default()
        };
        assert_eq!(list_peers(&a, &env, &mut Vec::new(), &mut err), 1);
        assert!(String::from_utf8(err).unwrap().starts_with(ERR_CLIENT));

        for f in [remove, transfer_leadership] {
            let addr = serve(vec!["{}"]);
            let mut err = Vec::new();
            let id = PeerArgs {
                peer_id: Some("i".into()),
                ..PeerArgs::default()
            };
            assert_eq!(
                f(
                    &id,
                    &|k| (k == "NOMAD_ADDR").then(|| addr.clone()),
                    &mut Broken,
                    &mut err
                ),
                1
            );
            assert_eq!(String::from_utf8(err).unwrap(), "closed\n");
        }
        let addr = serve(vec![CONF]);
        let mut err = Vec::new();
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
        assert_eq!(
            list_peers(&ListPeersArgs::default(), &env, &mut Broken, &mut err),
            1
        );
        assert_eq!(String::from_utf8(err).unwrap(), "closed\n");
    }
}
