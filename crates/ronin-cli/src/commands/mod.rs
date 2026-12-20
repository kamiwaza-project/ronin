//! The commands that talk to an agent, each with its flags
//! (`docs/protocol/cli.md`; flag names from the public command docs).
//!
//! C1 Task 3 builds the frame: flags, the global options, the argument
//! checks and the requests' error texts. `status` and `job status` answer
//! an empty job list; every other output comes with the output kit and the
//! list commands (C1 Task 5) and answers [`ERR_NOT_BUILT`] until then.

use std::io::Write;

use ronin_api::Client;

use crate::flags::go_bool;
use crate::global::Global;
use crate::output;
use crate::report;

/// What a command that is not built yet answers (exit 1).
///
/// Provisional: it disappears as the CLI core plan's milestones build the
/// commands.
pub const ERR_NOT_BUILT: &str = "Error: this command is not implemented yet";

/// `job status` with more than one argument (`cli-basics/flag-after-positional`).
pub const ERR_JOB_STATUS_ARGS: &str = "This command takes either no arguments or one: <job>";

/// `status` with more than one argument.
///
/// Provisional: only `job status`'s text is recorded
/// ([`ERR_JOB_STATUS_ARGS`]); this follows its form.
pub const ERR_STATUS_ARGS: &str = "This command takes either no arguments or one: <identifier>";

/// The line after an argument-count error of `status` and `job status`,
/// with the recorded words (`cli-basics/flag-after-positional`: `job status`
/// names `nomad status`).
pub const HELP_HINT_STATUS: &str = "For additional help try 'nomad status -help'";

/// Prefix of a failed job list request (`cli-basics/refused-address`),
/// followed by the error.
pub const ERR_QUERYING_JOBS: &str = "Error querying jobs:";

/// What `status` and `job status` print for an empty job list
/// (`cli-basics/hints-off`).
pub const NO_RUNNING_JOBS: &str = "No running jobs";

/// The hint after the job list (`cli-lists/status`, `empty-status`).
pub const HINT_JOBS: &str = "View and manage Nomad jobs in the Web UI";

/// `status [options] [<identifier>]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct StatusArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print full IDs.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// A job, allocation, evaluation, deployment or node, by ID or prefix.
    #[arg(value_name = "identifier")]
    pub args: Vec<String>,
}

/// `job status [options] [<job>]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct JobStatusArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print full IDs.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Print the job as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the job through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// The job, by ID or prefix.
    #[arg(value_name = "job")]
    pub args: Vec<String>,
}

/// `eval list [options]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct EvalListArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print full IDs.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Print the evaluations as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the evaluations through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// How many evaluations to list per page.
    #[arg(long, value_name = "n")]
    pub per_page: Option<i32>,
    /// Where the page starts.
    #[arg(long, value_name = "token")]
    pub page_token: Option<String>,
    /// A filter expression on the evaluations.
    #[arg(long, value_name = "expression")]
    pub filter: Option<String>,
    /// Only evaluations of this job.
    #[arg(long, value_name = "job")]
    pub job: Option<String>,
    /// Only evaluations with this status.
    #[arg(long, value_name = "status")]
    pub status: Option<String>,
    /// No arguments are taken.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

/// `node status [options] [<node>]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct NodeStatusArgs {
    #[command(flatten)]
    #[allow(missing_docs)]
    pub global: Global,
    /// Print full IDs and more columns.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub verbose: Option<bool>,
    /// Print the nodes as JSON.
    #[arg(long, num_args = 0..=1, require_equals = true,
          default_missing_value = "true", value_parser = go_bool)]
    pub json: Option<bool>,
    /// Print the nodes through a Go template.
    #[arg(long = "t", value_name = "template")]
    pub template: Option<String>,
    /// The node, by ID or prefix.
    #[arg(value_name = "node")]
    pub args: Vec<String>,
}

/// The environment a command reads its variables from.
pub type Env<'a> = &'a dyn Fn(&str) -> Option<String>;

/// `status`: the job list without an argument.
pub fn status(a: &StatusArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    jobs(&a.args, &a.global, ERR_STATUS_ARGS, env, out, err)
}

/// `job status`: the job list without an argument.
pub fn job_status(a: &JobStatusArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    jobs(&a.args, &a.global, ERR_JOB_STATUS_ARGS, env, out, err)
}

/// `status` and `job status`: the job list without an argument, `too_many`
/// with more than one.
fn jobs(
    args: &[String],
    global: &Global,
    too_many: &str,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    match args.len() {
        0 => match connect(global, env) {
            Ok((rt, client)) => {
                let code = list_jobs(&rt.block_on(client.get("/v1/jobs", &[])), out, err);
                // `job status` with hints on is unrecorded; it gets the hint
                // `status` gets, as `status` without an argument is `job status`.
                if code == 0
                    && output::hints_on(env)
                    && let Some(base) = rt.block_on(output::ui_base(&client))
                {
                    output::hint(err, HINT_JOBS, &format!("{base}/ui/jobs"));
                }
                code
            }
            Err(e) => report(err, &format!("{ERR_CLIENT} {e}")),
        },
        1 => report(err, ERR_NOT_BUILT),
        _ => report(err, &format!("{too_many}\n{HELP_HINT_STATUS}")),
    }
}

/// The client for the global options, and the current-thread runtime its
/// requests run on.
// coverage-exempt: OS glue; building a current-thread runtime fails only when
// the OS refuses its I/O driver, which no test can arrange (the client error
// is tested by unusable_tls_files_are_client_errors).
#[cfg_attr(coverage_nightly, coverage(off))]
fn connect(
    global: &Global,
    env: Env<'_>,
) -> Result<(tokio::runtime::Runtime, Client), Box<dyn std::error::Error>> {
    let client = Client::new(global.config(env))?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    Ok((rt, client))
}

/// Prefix of an error building the client or its runtime (unreadable TLS
/// files), followed by the error.
///
/// Provisional: no recording uses TLS.
pub const ERR_CLIENT: &str = "Error initializing client:";

/// The answer to `GET /v1/jobs`: [`NO_RUNNING_JOBS`] for an empty list.
fn list_jobs(
    answer: &Result<ronin_api::Response, ronin_api::ApiError>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let resp = match answer {
        Ok(r) => r,
        Err(e) => return report(err, &format!("{ERR_QUERYING_JOBS} {e}")),
    };
    // The decode error's text is provisional: no recording has a body that
    // is no JSON array.
    match serde_json::from_slice::<Vec<serde_json::Value>>(&resp.body) {
        Ok(jobs) if jobs.is_empty() => match writeln!(out, "{NO_RUNNING_JOBS}") {
            Ok(()) => 0,
            Err(e) => report(err, &e.to_string()),
        },
        Ok(_) => report(err, ERR_NOT_BUILT),
        Err(e) => report(err, &format!("{ERR_QUERYING_JOBS} {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;

    /// Answers one request per body with 200 and the body; returns the
    /// address.
    fn serve(bodies: Vec<&'static str>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for body in bodies {
                let (stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap() > 2 {
                    line.clear();
                }
                let mut stream = stream;
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });
        addr
    }

    fn job_list(body: &'static str, out: &mut dyn Write) -> (u8, String) {
        let addr = serve(vec![body]);
        let mut err = Vec::new();
        let args = JobStatusArgs::default();
        let code = job_status(
            &args,
            &|k| (k == "NOMAD_ADDR").then(|| addr.clone()),
            out,
            &mut err,
        );
        (code, String::from_utf8(err).unwrap())
    }

    // req: CLI-002 (an empty job list; the error texts of a job list)
    #[test]
    fn empty_and_broken_job_lists() {
        let mut out = Vec::new();
        assert_eq!(job_list("[]", &mut out), (0, String::new()));
        assert_eq!(String::from_utf8(out).unwrap(), "No running jobs\n");

        let mut out = Vec::new();
        let (code, err) = job_list(r#"[{"ID":"web"}]"#, &mut out);
        assert_eq!((code, err), (1, format!("{ERR_NOT_BUILT}\n")));
        assert_eq!(out, b"");

        let (code, err) = job_list("{}", &mut Vec::new());
        assert_eq!(code, 1);
        assert!(
            err.starts_with("Error querying jobs: invalid type"),
            "{err}"
        );

        let mut err = Vec::new();
        let code = status(
            &StatusArgs::default(),
            &|k| (k == "NOMAD_ADDR").then(|| "nope://x".to_owned()),
            &mut Vec::new(),
            &mut err,
        );
        assert_eq!(
            (code, String::from_utf8(err).unwrap()),
            (
                1,
                "Error querying jobs: Get \"nope://x/v1/jobs\": unsupported protocol scheme \"nope\"\n"
                    .to_owned()
            )
        );

        let (code, err) = job_list("[]", &mut Broken);
        assert_eq!((code, err.as_str()), (1, "closed\n"));
        Broken.flush().unwrap();
    }

    // req: CLI-003 (the hint after the job list names the CLI's address;
    // none with hints off, cli-basics/hints-on, hints-off)
    #[test]
    fn job_list_hint_names_the_address() {
        let addr = serve(vec!["[]", "{}"]);
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| format!("{addr}/"));
        let mut err = Vec::new();
        assert_eq!(
            status(&StatusArgs::default(), &env, &mut Vec::new(), &mut err),
            0
        );
        assert_eq!(
            String::from_utf8(err).unwrap(),
            format!("\n\n==> {HINT_JOBS}: {addr}/ui/jobs\n")
        );

        let addr = serve(vec!["[]"]);
        let env = |k: &str| match k {
            "NOMAD_ADDR" => Some(addr.clone()),
            "NOMAD_CLI_SHOW_HINTS" => Some("0".into()),
            _ => None,
        };
        let mut err = Vec::new();
        assert_eq!(
            status(&StatusArgs::default(), &env, &mut Vec::new(), &mut err),
            0
        );
        assert_eq!(err, b"");
    }

    #[test]
    fn unusable_tls_files_are_client_errors() {
        let args = StatusArgs {
            global: Global {
                ca_cert: Some("/nonexistent/ca.pem".into()),
                ..Global::default()
            },
            ..StatusArgs::default()
        };
        let mut err = Vec::new();
        assert_eq!(status(&args, &|_| None, &mut Vec::new(), &mut err), 1);
        let err = String::from_utf8(err).unwrap();
        assert!(
            err.starts_with("Error initializing client: /nonexistent/ca.pem"),
            "{err}"
        );
    }

    struct Broken;

    impl Write for Broken {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("closed"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
}
