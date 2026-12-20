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
        let all = global.config(env).namespace.as_deref() == Some("*");
        let tz = time_zone(env);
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
                submit_date(j.get("SubmitTime").and_then(Value::as_i64), &tz),
            ];
            if all {
                row.insert(1, cell(j, "Namespace"));
            }
            row
        }));
        columns(&rows)
    };
    // `job status` with hints on is unrecorded; it gets the hint `status`
    // gets, as `status` without an argument is `job status`.
    finish(&text, Some((HINT_JOBS, "jobs")), &conn, env, out, err)
}

/// The CLI's local time zone, as Go picks it: `TZ` names it, an empty or
/// unknown `TZ` is UTC, no `TZ` is the system's.
fn time_zone(env: Env<'_>) -> TimeZone {
    match env("TZ") {
        Some(name) => TimeZone::get(&name).unwrap_or(TimeZone::UTC),
        None => TimeZone::system(),
    }
}

/// A `SubmitTime` (Unix nanoseconds) to the second, RFC 3339, in `tz`:
/// `Z` for a zero offset (`cli-lists/status`, `status-time-zone`). Empty
/// without one.
fn submit_date(nanos: Option<i64>, tz: &TimeZone) -> String {
    let Some(ts) = nanos.and_then(|n| Timestamp::from_nanosecond(i128::from(n)).ok()) else {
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
        assert_eq!(
            submit_date(Some(946_684_800_000_000_000), &kolkata),
            "2000-01-01T05:30:00+05:30"
        );
        let utc = time_zone(&|k| (k == "TZ").then(String::new));
        assert_eq!(
            submit_date(Some(946_684_800_000_000_000), &utc),
            "2000-01-01T00:00:00Z"
        );
        assert_eq!(submit_date(None, &utc), "");
    }
}
