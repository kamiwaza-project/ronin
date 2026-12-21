//! Looking a job, allocation, evaluation or node up by ID prefix
//! (`docs/protocol/cli.md`, "Prefixes (Q13)").
//!
//! The one ID that equals the prefix wins over longer matches
//! (`cli-job-reads/job-status`: `web` beside `web2`); otherwise one match is
//! the ID, none is an error and several are listed. A match gives the stub's
//! ID and namespace: the reads after it send `namespace=<ns>`
//! (`cli-job-reads/job-status`).

use std::io::Write;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use ronin_api::Client;
use serde_json::Value;

use crate::commands::{
    ERR_QUERYING_JOBS, ERR_QUERYING_NODES, cell, date, eval_table, job_table, or_none,
};
use crate::output::{ago, columns, short_id};
use crate::report;

/// No job matches; followed by the quoted prefix and `found`
/// (`cli-job-reads/job-status-missing`). Provisional (CLI core plan Q19)
/// after a filtered lookup ([`job_id`] with `filter`): unrecorded there.
pub const ERR_NO_JOB: &str = "No job(s) with prefix or ID";
/// No allocation matches; followed by the quoted prefix and `found`
/// (`cli-alloc-eval/alloc-status-no-match`; `id` in lower case).
pub const ERR_NO_ALLOC: &str = "No allocation(s) with prefix or id";
/// No evaluation matches; followed by the quoted prefix and `found`
/// (`cli-alloc-eval/eval-status-no-match`).
pub const ERR_NO_EVAL: &str = "No evaluation(s) with prefix or id";
/// No node matches; followed by the quoted prefix and `found`
/// (`cli-nodes/node-status-no-match`: `prefix`, not `prefix or ID`).
pub const ERR_NO_NODE: &str = "No node(s) with prefix";
/// Before the node table of an ambiguous prefix, on stderr
/// (`cli-cluster/node-status-ambiguous`).
pub const MULTIPLE_NODES: &str = "Prefix matched multiple nodes";
/// Before the allocation table of an ambiguous prefix
/// (`cli-alloc-eval/alloc-status-ambiguous`).
pub const MULTIPLE_ALLOCS: &str = "Prefix matched multiple allocations";
/// Before the evaluation table of an ambiguous prefix
/// (`cli-alloc-eval/eval-status-ambiguous`).
pub const MULTIPLE_EVALS: &str = "Prefix matched multiple evaluations";
/// Prefix of a failed allocation lookup, followed by the error
/// (`cli-alloc-eval/alloc-status-missing`).
pub const ERR_QUERYING_ALLOC: &str = "Error querying allocation:";
/// Prefix of a failed evaluation lookup, followed by the error
/// (`cli-alloc-eval/eval-status-missing`).
pub const ERR_QUERYING_EVAL: &str = "Error querying evaluation:";
/// A one-character allocation prefix, refused before any request
/// (`cli-alloc-eval/alloc-status-one-char`).
pub const ERR_SHORT_ID: &str = "Identifier must contain at least two characters.";

/// Why a lookup gives no single ID: the text to print, and where.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliError {
    /// Printed on stderr; exit 1.
    Failed(String),
    /// Printed on stdout; exit 0. The reference answers an ambiguous
    /// allocation prefix this way (`cli-alloc-eval/alloc-status-ambiguous`).
    Listed(String),
}

impl CliError {
    /// Prints the text where it belongs and returns the exit code.
    pub fn print(&self, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
        match self {
            Self::Failed(text) => report(err, text),
            Self::Listed(text) => match write!(out, "{text}") {
                Ok(()) => 0,
                Err(e) => report(err, &e.to_string()),
            },
        }
    }
}

/// The job whose ID starts with `prefix`: `GET /v1/jobs?per_page=20&prefix=`,
/// with `filter=` when given (`cli-job-writes/dispatch`, `periodic-force`).
/// Several matches list the job table of `status` on stderr, with its
/// `Namespace` column when `ns` is `*` and Submit Dates in `tz`
/// (`cli-job-reads/job-status-ambiguous`; provisional with `filter`, Q19).
///
/// # Errors
///
/// No match, several, or a failed request: [`CliError::Failed`].
pub async fn job_id(
    client: &Client,
    prefix: &str,
    filter: Option<&str>,
    ns: Option<&str>,
    tz: &TimeZone,
) -> Result<(String, String), CliError> {
    let mut query = vec![("per_page", "20".to_owned())];
    query.extend(filter.map(|f| ("filter", f.to_owned())));
    let jobs = list(client, "/v1/jobs", &query, prefix, ERR_QUERYING_JOBS).await?;
    pick(&jobs, prefix, ERR_NO_JOB, |jobs| {
        CliError::Failed(format!(
            "Prefix {prefix:?} matched multiple jobs\n\n{}",
            job_table(jobs, ns, tz)
        ))
    })
}

/// The allocation whose ID starts with `prefix`: `GET /v1/allocations`.
///
/// # Errors
///
/// Several matches: [`CliError::Listed`]; no match, a one-character
/// prefix or a failed request: [`CliError::Failed`].
pub async fn alloc_id(client: &Client, prefix: &str) -> Result<(String, String), CliError> {
    if prefix.chars().count() == 1 {
        return Err(CliError::Failed(ERR_SHORT_ID.to_owned()));
    }
    let allocs = list(client, "/v1/allocations", &[], prefix, ERR_QUERYING_ALLOC).await?;
    pick(&allocs, prefix, ERR_NO_ALLOC, |allocs| {
        let table = alloc_table(
            &newest_first(allocs),
            false,
            false,
            Timestamp::now(),
            &TimeZone::UTC,
        );
        CliError::Listed(format!("{MULTIPLE_ALLOCS}\n\n{table}"))
    })
}

/// The evaluation whose ID starts with `prefix`: `GET /v1/evaluations`.
///
/// # Errors
///
/// No match, several, or a failed request: [`CliError::Failed`].
pub async fn eval_id(client: &Client, prefix: &str) -> Result<(String, String), CliError> {
    let evals = list(client, "/v1/evaluations", &[], prefix, ERR_QUERYING_EVAL).await?;
    pick(&evals, prefix, ERR_NO_EVAL, |evals| {
        let table = eval_table(&newest_first(evals), false);
        CliError::Failed(format!("{MULTIPLE_EVALS}\n\n{table}"))
    })
}

/// The node whose ID starts with `prefix`: `GET /v1/nodes?prefix=`, no
/// `per_page` (`cli-nodes/node-status`). One character is refused before
/// any request (`cli-cluster/node-status-one-char`). Several matches list
/// on stderr, newest first: `ID` (whole with `full`, as `node drain`,
/// `node eligibility` and `node status -verbose` print it), `DC`, `Name`,
/// `Class`, `Drain`, `Eligibility`, `Status` (`cli-cluster/node-status-ambiguous`,
/// `eligibility-ambiguous`, `drain-ambiguous`).
///
/// Provisional (CLI core plan Q24): the full IDs of `node status -verbose`
/// (a probe) and the one-character refusal for `node drain` and `node
/// eligibility` (recorded for `node status`).
///
/// # Errors
///
/// No match, several, one character, or a failed request: [`CliError::Failed`].
pub async fn node_id(client: &Client, prefix: &str, full: bool) -> Result<String, CliError> {
    if prefix.chars().count() == 1 {
        return Err(CliError::Failed(ERR_SHORT_ID.to_owned()));
    }
    let nodes = list(client, "/v1/nodes", &[], prefix, ERR_QUERYING_NODES).await?;
    pick(&nodes, prefix, ERR_NO_NODE, |nodes| {
        let mut rows = vec![
            [
                "ID",
                "DC",
                "Name",
                "Class",
                "Drain",
                "Eligibility",
                "Status",
            ]
            .map(String::from)
            .to_vec(),
        ];
        rows.extend(newest_first(nodes).iter().map(|n| {
            vec![
                short_id(&cell(n, "ID"), full).to_owned(),
                cell(n, "Datacenter"),
                cell(n, "Name"),
                or_none(cell(n, "NodeClass")),
                cell(n, "Drain"),
                cell(n, "SchedulingEligibility"),
                cell(n, "Status"),
            ]
        }));
        CliError::Failed(format!("{MULTIPLE_NODES}\n\n{}", columns(&rows)))
    })
    .map(|(id, _)| id)
}

/// `GET <path>` with `query` and the prefix (none when empty, as
/// `cli-alloc-eval/alloc-status-ambiguous` sends it): the items, or the
/// error after `what`.
async fn list(
    client: &Client,
    path: &str,
    query: &[(&str, String)],
    prefix: &str,
    what: &str,
) -> Result<Vec<Value>, CliError> {
    let mut query = query.to_vec();
    if !prefix.is_empty() {
        query.push(("prefix", prefix.to_owned()));
    }
    let fail = |e: &dyn std::fmt::Display| CliError::Failed(format!("{what} {e}"));
    let resp = client.get(path, &query).await.map_err(|e| fail(&e))?;
    // The decode error's text is provisional, as for the lists.
    serde_json::from_slice(&resp.body).map_err(|e| fail(&e))
}

/// The ID and namespace of the only item whose ID equals `prefix`, else of
/// the only match; no match is `<none> "<prefix>" found`, several are `many`.
fn pick(
    items: &[Value],
    prefix: &str,
    none: &str,
    many: impl FnOnce(&[Value]) -> CliError,
) -> Result<(String, String), CliError> {
    let found = |i: &Value| (cell(i, "ID"), cell(i, "Namespace"));
    // Only a unique exact ID wins: the same ID in several namespaces
    // (`-namespace=*`) falls through to `many` (Q13, unrecorded).
    let exact: Vec<_> = items.iter().filter(|i| cell(i, "ID") == prefix).collect();
    if let [one] = exact[..] {
        return Ok(found(one));
    }
    match items {
        // shortcut: Rust's {:?} quoting stands in for Go's %q; differs only for unusual characters, fix once recorded.
        [] => Err(CliError::Failed(format!("{none} {prefix:?} found"))),
        [one] => Ok(found(one)),
        _ => Err(many(items)),
    }
}

/// The query of a read after a lookup: `namespace=<ns>` of the stub found
/// (`cli-job-reads/job-status`), or nothing for a stub without one, so
/// that the configured `-namespace` applies.
pub(crate) fn ns_query(ns: &str) -> Vec<(&'static str, String)> {
    if ns.is_empty() {
        Vec::new()
    } else {
        vec![("namespace", ns.to_owned())]
    }
}

/// Newest first, by `CreateIndex`, ties by `Name` (CLI core plan Q14 and
/// Q18; provisional keys).
pub(crate) fn newest_first(items: &[Value]) -> Vec<Value> {
    let mut items = items.to_vec();
    let index = |i: &Value| i.get("CreateIndex").and_then(Value::as_u64);
    items.sort_by(|a, b| {
        index(b)
            .cmp(&index(a))
            .then_with(|| cell(a, "Name").cmp(&cell(b, "Name")))
    });
    items
}

/// The allocation table: short IDs, `Created` and `Modified` as relative
/// times (`cli-alloc-eval/alloc-status-ambiguous`, `cli-job-reads/job-allocs`);
/// with `verbose`, full IDs, `Eval ID` and `Node Name` columns, and times
/// to the second in `tz` (`cli-job-reads/job-allocs-verbose`); with
/// `full_ids` alone, full IDs (`cli-alloc-eval/eval-status-verbose`).
pub(crate) fn alloc_table(
    allocs: &[Value],
    full_ids: bool,
    verbose: bool,
    now: Timestamp,
    tz: &TimeZone,
) -> String {
    let when = |a: &Value, key| {
        let nanos = a.get(key).and_then(Value::as_i64).unwrap_or(0);
        if verbose {
            date(Timestamp::from_nanosecond(i128::from(nanos)).ok(), tz)
        } else {
            ago(nanos, now)
        }
    };
    let id = |a: &Value, key| short_id(&cell(a, key), full_ids || verbose).to_owned();
    let mut header = vec![
        "ID",
        "Node ID",
        "Task Group",
        "Version",
        "Desired",
        "Status",
        "Created",
        "Modified",
    ];
    if verbose {
        header.insert(1, "Eval ID");
        header.insert(3, "Node Name");
    }
    let mut rows = vec![header.into_iter().map(str::to_owned).collect()];
    rows.extend(allocs.iter().map(|a| {
        let mut row = vec![
            id(a, "ID"),
            id(a, "NodeID"),
            cell(a, "TaskGroup"),
            // Stubs carry JobVersion; full allocations (`cli-nodes/node-status-alloc`) their job's.
            match a.get("JobVersion") {
                Some(_) => cell(a, "JobVersion"),
                None => cell(a.get("Job").unwrap_or(&Value::Null), "Version"),
            },
            cell(a, "DesiredStatus"),
            cell(a, "ClientStatus"),
            when(a, "CreateTime"),
            when(a, "ModifyTime"),
        ];
        if verbose {
            row.insert(1, id(a, "EvalID"));
            row.insert(3, cell(a, "NodeName"));
        }
        row
    }));
    columns(&rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::tests::serve;
    use crate::output::recorded;

    #[derive(Debug, Clone, Copy)]
    enum Kind {
        Job,
        Alloc,
        Eval,
        Node,
        NodeFull,
    }

    /// Looks `prefix` up against the agent at `addr`.
    fn lookup(kind: Kind, addr: &str, prefix: &str) -> Result<(String, String), CliError> {
        let client = Client::new(ronin_api::Config {
            address: addr.to_owned(),
            ..ronin_api::Config::default()
        })
        .unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            match kind {
                Kind::Job => job_id(&client, prefix, None, None, &TimeZone::UTC).await,
                Kind::Alloc => alloc_id(&client, prefix).await,
                Kind::Eval => eval_id(&client, prefix).await,
                Kind::Node => node_id(&client, prefix, false)
                    .await
                    .map(|id| (id, String::new())),
                Kind::NodeFull => node_id(&client, prefix, true)
                    .await
                    .map(|id| (id, String::new())),
            }
        })
    }

    /// Runs the lookup of `scenario/step` against an agent answering its
    /// recorded first exchange. Returns the result, with an error's text
    /// masked as the recording masks it (`<id8:N>` for short IDs, `<ago>`,
    /// runs of spaces collapsed in a table with `<ago>`; `fixtures/README.md`),
    /// and the step.
    fn recorded_lookup(
        kind: Kind,
        scenario: &str,
        step: &str,
    ) -> (Result<(String, String), CliError>, Value) {
        let step = recorded::step(scenario, step);
        let ex = &step["exchanges"][0];
        // Masked times (`fixtures/README.md`) print as 2000-01-01T00:00:00Z.
        let mut body = ex["body"]
            .as_str()
            .unwrap()
            .replace("1000000000000000000", "946684800000000000");
        if ex["status"] != 200 {
            body = format!("HTTP/1.1 {} Error\r\n{body}", ex["status"]);
        }
        let addr = serve(vec![Box::leak(body.into_boxed_str())]);
        let args = step["args"].as_array().unwrap();
        let prefix = args.last().unwrap().as_str().unwrap();
        (lookup(kind, &addr, prefix).map_err(mask), step)
    }

    fn mask(e: CliError) -> CliError {
        let ago = regex::Regex::new(r"\d+[dhms](\d+[hms])? ago").unwrap();
        let spaces = regex::Regex::new(r"  +").unwrap();
        let text = |t: String| {
            let t = ago
                .replace_all(&t.replace("<uuid:", "<id8:"), "<ago>")
                .into_owned();
            if t.contains("<ago>") {
                spaces.replace_all(&t, "  ").into_owned()
            } else {
                t
            }
        };
        match e {
            CliError::Failed(t) => CliError::Failed(text(t)),
            CliError::Listed(t) => CliError::Listed(text(t)),
        }
    }

    // req: CLI-002 (an ambiguous prefix lists the matches and acts on none:
    // jobs and evaluations on stderr, allocations on stdout with exit 0,
    // newest first, cli-job-reads/job-status-ambiguous,
    // cli-alloc-eval/alloc-status-ambiguous, eval-status-ambiguous,
    // cli-cluster/node-status-ambiguous)
    #[test]
    fn ambiguous_prefix_lists_matches() {
        for (kind, scenario, step) in [
            (Kind::Job, "cli-job-reads", "job-status-ambiguous"),
            (Kind::Alloc, "cli-alloc-eval", "alloc-status-ambiguous"),
            (Kind::Eval, "cli-alloc-eval", "eval-status-ambiguous"),
        ] {
            let (got, step) = recorded_lookup(kind, scenario, step);
            let (out, err) = (
                step["stdout"].as_str().unwrap(),
                step["stderr"].as_str().unwrap(),
            );
            let want = if out.is_empty() {
                CliError::Failed(err.to_owned())
            } else {
                CliError::Listed(out.to_owned())
            };
            assert_eq!(got, Err(want), "{kind:?}");
        }
        // A prefix that is an ID wins over longer matches (cli-job-reads/job-status).
        let (got, _) = recorded_lookup(Kind::Job, "cli-job-reads", "job-status");
        assert_eq!(got.unwrap(), ("web".into(), "default".into()));
        // One match is the ID, whole (cli-alloc-eval/alloc-status, eval-status).
        let (got, _) = recorded_lookup(Kind::Alloc, "cli-alloc-eval", "alloc-status");
        assert_eq!(got.unwrap(), ("<uuid:2>".into(), "default".into()));
        let (got, _) = recorded_lookup(Kind::Eval, "cli-alloc-eval", "eval-status");
        assert_eq!(got.unwrap(), ("<uuid:1>".into(), "default".into()));
        let (got, _) = recorded_lookup(Kind::Node, "cli-nodes", "node-status");
        assert_eq!(got.unwrap(), ("<uuid:1>".into(), String::new()));
        // Two nodes list on stderr, newest first, without `Node Pool`
        // (cli-cluster/node-status-ambiguous); `node drain` and `node
        // eligibility` list full IDs (eligibility-ambiguous), as here.
        let (got, step) = recorded_lookup(Kind::Node, "cli-cluster", "node-status-ambiguous");
        let want = step["stderr"].as_str().unwrap().trim_end_matches('\n');
        assert_eq!(got, Err(CliError::Failed(format!("{want}\n"))));
        let addr = serve(vec![
            r#"[{"ID":"ab12345678","Name":"a","Datacenter":"dc1","NodeClass":"","Drain":false,"SchedulingEligibility":"eligible","Status":"ready","CreateIndex":1},{"ID":"ab98765432","Name":"b","CreateIndex":2}]"#,
        ]);
        let table = "ID          DC   Name  Class   Drain  Eligibility  Status\n\
                     ab98765432       b     <none>                      \n\
                     ab12345678  dc1  a     <none>  false  eligible     ready\n";
        assert_eq!(
            lookup(Kind::NodeFull, &addr, "ab"),
            Err(CliError::Failed(format!("{MULTIPLE_NODES}\n\n{table}")))
        );
        // The same ID in two namespaces (`-namespace=*`) lists both (Q13, unrecorded).
        let twice = serde_json::json!([
            {"ID": "web", "Namespace": "a"},
            {"ID": "web", "Namespace": "b"},
            {"ID": "web2", "Namespace": "a"},
        ]);
        let got = pick(twice.as_array().unwrap(), "web", ERR_NO_JOB, |m| {
            CliError::Failed(m.len().to_string())
        });
        assert_eq!(got, Err(CliError::Failed("3".into())));
    }

    // req: CLI-002 (no match and a failed lookup print the recorded errors,
    // cli-job-reads/job-status-missing, cli-alloc-eval/alloc-status-no-match,
    // eval-status-no-match, alloc-status-missing, eval-status-missing,
    // alloc-status-one-char, cli-cluster/node-status-one-char)
    #[test]
    fn missing_prefix_errors() {
        for (kind, scenario, step) in [
            (Kind::Job, "cli-job-reads", "job-status-missing"),
            (Kind::Alloc, "cli-alloc-eval", "alloc-status-no-match"),
            (Kind::Eval, "cli-alloc-eval", "eval-status-no-match"),
            (Kind::Alloc, "cli-alloc-eval", "alloc-status-missing"),
            (Kind::Eval, "cli-alloc-eval", "eval-status-missing"),
            (Kind::Node, "cli-nodes", "node-status-no-match"),
        ] {
            let (got, step) = recorded_lookup(kind, scenario, step);
            let want = step["stderr"].as_str().unwrap().trim_end().to_owned();
            assert_eq!(got, Err(CliError::Failed(want)), "{kind:?}");
        }
        // One character is refused before any request: nothing listens here
        // (cli-cluster/node-status-one-char for nodes).
        for kind in [Kind::Alloc, Kind::Node] {
            assert_eq!(
                lookup(kind, "http://127.0.0.1:1", "e"),
                Err(CliError::Failed(ERR_SHORT_ID.to_owned()))
            );
        }
        // A body that is no list fails the lookup.
        let got = format!("{:?}", lookup(Kind::Eval, &serve(vec!["{}"]), "ab"));
        assert!(
            got.starts_with("Err(Failed(\"Error querying evaluation: invalid type"),
            "{got}"
        );
    }

    // req: CLI-002 (lookup errors print where the reference prints them,
    // with its exit code)
    #[test]
    fn errors_print_where_recorded() {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        assert_eq!(CliError::Failed("a\n".into()).print(&mut out, &mut err), 1);
        assert_eq!(CliError::Listed("b\n".into()).print(&mut out, &mut err), 0);
        assert_eq!((out, err), (b"b\n".to_vec(), b"a\n".to_vec()));
        // stdout that takes nothing: the write error goes to stderr.
        let mut err = Vec::new();
        let mut full: &mut [u8] = &mut [];
        assert_eq!(CliError::Listed("b".into()).print(&mut full, &mut err), 1);
        assert_eq!(err, b"failed to write whole buffer\n");
    }

    #[test]
    fn a_create_index_tie_sorts_by_name() {
        let item = |ci: u64, name: &str| serde_json::json!({"CreateIndex": ci, "Name": name});
        let shuffled = [
            item(5, "w[2]"),
            item(9, "x"),
            item(5, "w[0]"),
            item(5, "w[1]"),
        ];
        let names: Vec<_> = newest_first(&shuffled)
            .iter()
            .map(|i| cell(i, "Name"))
            .collect();
        assert_eq!(names, ["x", "w[0]", "w[1]", "w[2]"]);
    }
}
