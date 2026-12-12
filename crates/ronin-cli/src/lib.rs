//! ronin command-line interface (spec 04 §3).
//!
//! So far `ronin version` and `ronin agent -dev` (from the public `agent`
//! command docs, jobs HTTP API plan Q20). Nomad-compatible commands follow
//! once `docs/protocol/cli.md` exists (spec 02 §3).

use std::ffi::OsString;
use std::io::Write;

use clap::{Parser, Subcommand};

/// ronin version, from the package manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The Nomad release whose interfaces ronin targets (spec README, baseline).
pub const COMPAT_BASELINE: &str = "2.0.7";

/// `ronin agent` without `-dev` (provisional, jobs HTTP API plan Q20).
pub const ERR_NOT_DEV: &str = "only -dev agents are supported yet";
/// `ronin agent -config …` (provisional, plan Q20).
pub const ERR_NO_CONFIG: &str = "-config is not supported yet";

/// The `agent` flags that take a value: the word after them is never a
/// flag.
const AGENT_VALUE_FLAGS: &[&str] = &["bind", "region", "dc", "node", "config"];

#[derive(Debug, Parser)]
#[command(name = "ronin", disable_version_flag = true)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Print the ronin version and the compatibility baseline.
    Version,
    /// Run an agent (only `-dev` so far).
    Agent(AgentArgs),
}

/// The `agent` command's flags (public `agent` command docs; plan Q20).
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct AgentArgs {
    /// Run a development agent.
    #[arg(long)]
    pub dev: bool,
    /// The address to bind to.
    #[arg(long, allow_hyphen_values = true)]
    pub bind: Option<String>,
    /// The region.
    #[arg(long, allow_hyphen_values = true)]
    pub region: Option<String>,
    /// The datacenter (not used yet).
    #[arg(long, allow_hyphen_values = true)]
    pub dc: Option<String>,
    /// The node name (not used yet).
    #[arg(long, allow_hyphen_values = true)]
    pub node: Option<String>,
    /// Configuration files or directories (not supported yet).
    #[arg(long, allow_hyphen_values = true)]
    pub config: Vec<String>,
}

/// What the binary does after the command line was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Exit with this code; the command has run.
    Exit(u8),
    /// Run an agent.
    Agent(AgentArgs),
}

/// Runs the CLI: runs a command and says how to exit, or says to run an
/// agent.
///
/// Usage errors exit with 1; help output exits with 0.
pub fn run<I, T>(args: I, out: &mut dyn Write, err: &mut dyn Write) -> Outcome
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    run_os(args.into_iter().map(Into::into).collect(), out, err)
}

/// [`run`] on the arguments as collected: one copy of the logic, whatever
/// the caller's argument type.
fn run_os(args: Vec<OsString>, out: &mut dyn Write, err: &mut dyn Write) -> Outcome {
    match Cli::try_parse_from(single_dash(args)) {
        Ok(Cli {
            command: Command::Version,
        }) => match version(out) {
            Ok(()) => Outcome::Exit(0),
            Err(e) => Outcome::Exit(report(err, &e.to_string())),
        },
        Ok(Cli {
            command: Command::Agent(agent),
        }) => {
            if !agent.config.is_empty() {
                Outcome::Exit(report(err, ERR_NO_CONFIG))
            } else if agent.dev {
                Outcome::Agent(agent)
            } else {
                Outcome::Exit(report(err, ERR_NOT_DEV))
            }
        }
        Err(e) if e.use_stderr() => Outcome::Exit(report(err, &e.render().to_string())),
        Err(e) => Outcome::Exit(match write!(out, "{}", e.render()) {
            Ok(()) => 0,
            Err(_) => 1,
        }),
    }
}

/// Turns the single-dash long flags of the `agent` command (`-dev`,
/// `-bind=x`, `-bind x`) into their double-dash form for the parser, as
/// Nomad's flags are written (CLI-005); Nomad has no short flags. A flag's
/// value, a single letter (`-x`), anything after `--` and other commands'
/// arguments are left alone.
#[must_use]
pub fn single_dash(args: Vec<OsString>) -> Vec<OsString> {
    let mut out = Vec::with_capacity(args.len());
    let mut iter = args.into_iter();
    out.extend(iter.next());
    let Some(command) = iter.next() else {
        return out;
    };
    let agent = command == "agent";
    out.push(command);
    if !agent {
        out.extend(iter);
        return out;
    }
    let mut value_next = false;
    for arg in iter.by_ref() {
        if std::mem::take(&mut value_next) {
            out.push(arg);
            continue;
        }
        let Some(text) = arg.to_str() else {
            out.push(arg);
            continue;
        };
        if text == "--" {
            out.push(arg);
            break;
        }
        let dashes = text.len() - text.trim_start_matches('-').len();
        let rest = text.trim_start_matches('-');
        let (name, inline) = rest
            .split_once('=')
            .map_or((rest, false), |(n, _)| (n, true));
        let flag = (dashes == 1 && rest.chars().count() > 1) || dashes == 2;
        value_next = flag && !inline && AGENT_VALUE_FLAGS.contains(&name);
        if flag {
            out.push(format!("--{rest}").into());
        } else {
            out.push(arg);
        }
    }
    out.extend(iter);
    out
}

fn version(out: &mut dyn Write) -> std::io::Result<()> {
    writeln!(out, "ronin v{VERSION}")?;
    writeln!(out, "Nomad compatibility baseline: {COMPAT_BASELINE}")
}

fn report(err: &mut dyn Write, message: &str) -> u8 {
    let _ = write!(err, "{}", message.trim_end());
    let _ = writeln!(err);
    1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run_args(args: &[&str]) -> (Outcome, String, String) {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run(args, &mut out, &mut err);
        (
            code,
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    #[test]
    fn version_prints_version_and_baseline() {
        let (code, out, err) = run_args(&["ronin", "version"]);
        assert_eq!(code, Outcome::Exit(0));
        assert_eq!(
            out,
            format!("ronin v{VERSION}\nNomad compatibility baseline: 2.0.7\n")
        );
        assert_eq!(err, "");
    }

    #[test]
    fn unknown_command_is_a_usage_error() {
        let (code, out, err) = run_args(&["ronin", "frobnicate"]);
        assert_eq!(code, Outcome::Exit(1));
        assert_eq!(out, "");
        assert!(err.contains("frobnicate"));
    }

    #[test]
    fn missing_command_is_a_usage_error() {
        let (code, _, err) = run_args(&["ronin"]);
        assert_eq!(code, Outcome::Exit(1));
        assert!(err.contains("Usage"));
    }

    #[test]
    fn help_goes_to_stdout_with_success() {
        let (code, out, err) = run_args(&["ronin", "--help"]);
        assert_eq!(code, Outcome::Exit(0));
        assert!(out.contains("version"));
        assert_eq!(err, "");
    }

    fn agent(args: &[&str]) -> Result<AgentArgs, (u8, String)> {
        let mut out = Vec::new();
        let mut err = Vec::new();
        match run_outcome(args, &mut out, &mut err) {
            Outcome::Agent(a) => Ok(a),
            Outcome::Exit(code) => Err((code, String::from_utf8(err).unwrap())),
        }
    }

    fn run_outcome(args: &[&str], out: &mut Vec<u8>, err: &mut Vec<u8>) -> Outcome {
        run(args.iter().copied(), out, err)
    }

    // req: ARC-1 (the agent command line, single-dash flags as Nomad's)
    #[test]
    fn agent_dev_parses() {
        let a = agent(&[
            "ronin",
            "agent",
            "-dev",
            "-bind=0.0.0.0",
            "-region",
            "eu",
            "-dc",
            "dc2",
            "-node",
            "n1",
        ])
        .unwrap();
        assert_eq!(
            a,
            AgentArgs {
                dev: true,
                bind: Some("0.0.0.0".into()),
                region: Some("eu".into()),
                dc: Some("dc2".into()),
                node: Some("n1".into()),
                config: vec![],
            }
        );
    }

    #[test]
    fn double_dash_works_too() {
        let a = agent(&["ronin", "agent", "--dev", "--region=eu"]).unwrap();
        assert!(a.dev);
        assert_eq!(a.region.as_deref(), Some("eu"));
    }

    #[test]
    fn only_dev_agents_are_supported() {
        let (code, err) = agent(&["ronin", "agent", "-region", "eu"]).unwrap_err();
        assert_eq!((code, err.trim_end()), (1, ERR_NOT_DEV));
    }

    #[test]
    fn config_is_not_supported() {
        let (code, err) = agent(&["ronin", "agent", "-dev", "-config", "a.hcl"]).unwrap_err();
        assert_eq!((code, err.trim_end()), (1, ERR_NO_CONFIG));
    }

    #[test]
    fn unknown_agent_flags_are_usage_errors() {
        let (code, err) = agent(&["ronin", "agent", "-dev", "-frob"]).unwrap_err();
        assert_eq!(code, 1);
        assert!(err.contains("frob"), "{err}");
    }

    #[test]
    fn values_never_become_flags() {
        let a = agent(&["ronin", "agent", "-dev", "-bind", "-dev"]).unwrap();
        assert_eq!(a.bind.as_deref(), Some("-dev"));
        let a = agent(&["ronin", "agent", "-dev", "-node", "-x"]).unwrap();
        assert_eq!(a.node.as_deref(), Some("-x"));
    }

    #[cfg(unix)]
    #[test]
    fn arguments_that_are_no_text_stay() {
        use std::os::unix::ffi::OsStringExt;
        let bad = OsString::from_vec(vec![0x2d, 0xff, 0xfe]);
        let args = vec![
            OsString::from("ronin"),
            OsString::from("agent"),
            bad.clone(),
        ];
        assert_eq!(single_dash(args)[2], bad);
    }

    #[test]
    fn single_dash_leaves_other_arguments_alone() {
        let os = |v: &[&str]| v.iter().map(OsString::from).collect::<Vec<_>>();
        assert_eq!(
            single_dash(os(&["ronin", "version", "-dev"])),
            os(&["ronin", "version", "-dev"])
        );
        assert_eq!(
            single_dash(os(&["ronin", "agent", "-dev", "--", "-bind"])),
            os(&["ronin", "agent", "--dev", "--", "-bind"])
        );
        assert_eq!(
            single_dash(os(&["ronin", "agent", "-x", "-"])),
            os(&["ronin", "agent", "-x", "-"])
        );
        assert_eq!(single_dash(os(&["ronin"])), os(&["ronin"]));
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

    #[test]
    fn write_failures_exit_non_zero() {
        let mut err = Vec::new();
        assert_eq!(
            run(["ronin", "version"], &mut Broken, &mut err),
            Outcome::Exit(1)
        );
        assert_eq!(String::from_utf8(err).unwrap(), "closed\n");
        assert_eq!(
            run(["ronin", "--help"], &mut Broken, &mut Vec::new()),
            Outcome::Exit(1)
        );
        Broken.flush().unwrap();
    }
}
