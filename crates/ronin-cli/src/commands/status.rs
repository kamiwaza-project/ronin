//! `status` and the job list it shares with `job status`
//! (`docs/protocol/cli.md`, "Tables").

use std::io::Write;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde_json::Value;

use super::{
    ERR_NOT_BUILT, ERR_QUERYING_JOBS, ERR_STATUS_ARGS, Env, HELP_HINT_STATUS, HINT_JOBS,
    NO_RUNNING_JOBS, StatusArgs, cell, connect, finish, get_list,
};
use crate::global::Global;
use crate::output::columns;
use crate::report;

/// `status`: the job list without an argument.
pub fn status(a: &StatusArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    match a.args.len() {
        0 => job_list(&a.global, env, out, err),
        // `status <prefix>` searches every kind of object: C5.
        1 => report(err, ERR_NOT_BUILT),
        _ => report(err, &format!("{ERR_STATUS_ARGS}\n{HELP_HINT_STATUS}")),
    }
}

/// The job list of `status` and `job status`, with a `Namespace` column
/// for `-namespace=*` (`cli-lists/status`, `status-all-namespaces`).
pub(super) fn job_list(
    global: &Global,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let conn = match connect(global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let jobs = match get_list(&conn.0, &conn.1, "/v1/jobs", &[], ERR_QUERYING_JOBS) {
        Ok((jobs, _)) => jobs,
        Err(e) => return report(err, &e),
    };
    let text = if jobs.is_empty() {
        format!("{NO_RUNNING_JOBS}\n")
    } else {
        let ns = global.config(env).namespace;
        job_table(&jobs, ns.as_deref(), &time_zone(env))
    };
    // `job status` with hints on is unrecorded; it gets the hint `status`
    // gets, as `status` without an argument is `job status`.
    finish(&text, Some((HINT_JOBS, "jobs")), &conn, env, out, err)
}

/// The job table: a `Namespace` column when `ns` is `*`, Submit Dates in
/// `tz` (`cli-lists/status`, `status-all-namespaces`,
/// `cli-job-reads/job-status-ambiguous`).
pub(crate) fn job_table(jobs: &[Value], ns: Option<&str>, tz: &TimeZone) -> String {
    let all = ns == Some("*");
    let mut header = vec!["ID", "Type", "Priority", "Status", "Submit Date"];
    if all {
        header.insert(1, "Namespace");
    }
    let mut rows = vec![header.into_iter().map(str::to_owned).collect()];
    rows.extend(jobs.iter().map(|j| {
        let mut row = vec![
            cell(j, "ID"),
            cell(j, "Type"),
            cell(j, "Priority"),
            cell(j, "Status"),
            date(nanos(j, "SubmitTime"), tz),
        ];
        if all {
            row.insert(1, cell(j, "Namespace"));
        }
        row
    }));
    columns(&rows)
}

/// The CLI's local time zone, as Go picks it: `TZ` names it, an empty or
/// unknown `TZ` is UTC, no `TZ` is the system's.
pub(crate) fn time_zone(env: Env<'_>) -> TimeZone {
    match env("TZ") {
        Some(name) => TimeZone::get(&name).unwrap_or(TimeZone::UTC),
        None => TimeZone::system(),
    }
}

/// The Unix-nanosecond time at `key` of `item` (`SubmitTime`).
pub(crate) fn nanos(item: &Value, key: &str) -> Option<Timestamp> {
    let n = item.get(key).and_then(Value::as_i64)?;
    Timestamp::from_nanosecond(i128::from(n)).ok()
}

/// A time to the second, RFC 3339, in `tz`: `Z` for a zero offset
/// (`cli-lists/status`, `status-time-zone`). Empty without one.
pub(crate) fn date(ts: Option<Timestamp>, tz: &TimeZone) -> String {
    let Some(ts) = ts else {
        return String::new();
    };
    let time = ts.to_zoned(tz.clone());
    let offset = if time.offset().seconds() == 0 {
        "Z"
    } else {
        "%:z"
    };
    time.strftime(&format!("%Y-%m-%dT%H:%M:%S{offset}"))
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: CLI-003 (Submit Date in the CLI's time zone, cli-lists/status,
    // status-time-zone)
    #[test]
    fn submit_dates_follow_the_time_zone() {
        let kolkata = time_zone(&|k| (k == "TZ").then(|| "Asia/Kolkata".to_owned()));
        let y2k = serde_json::json!({"SubmitTime": 946_684_800_000_000_000_i64});
        assert_eq!(
            date(nanos(&y2k, "SubmitTime"), &kolkata),
            "2000-01-01T05:30:00+05:30"
        );
        let utc = time_zone(&|k| (k == "TZ").then(String::new));
        assert_eq!(
            date(nanos(&y2k, "SubmitTime"), &utc),
            "2000-01-01T00:00:00Z"
        );
        assert_eq!(date(nanos(&y2k, "Nope"), &utc), "");
    }
}
