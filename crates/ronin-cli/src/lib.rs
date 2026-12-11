//! ronin command-line interface (spec 04 §3).
//!
//! Phase 0 provides only `ronin version`. Nomad-compatible commands follow once
//! `docs/protocol/cli.md` exists (spec 02 §3).

use std::ffi::OsString;
use std::io::Write;

use clap::{Parser, Subcommand};

/// ronin version, from the package manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The Nomad release whose interfaces ronin targets (spec README, baseline).
pub const COMPAT_BASELINE: &str = "2.0.7";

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
}

/// Runs the CLI and returns the process exit code.
///
/// Usage errors exit with 1; help output exits with 0.
pub fn run<I, T>(args: I, out: &mut dyn Write, err: &mut dyn Write) -> u8
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    match Cli::try_parse_from(args) {
        Ok(cli) => match execute(&cli.command, out) {
            Ok(()) => 0,
            Err(e) => report(err, &e.to_string()),
        },
        Err(e) if e.use_stderr() => report(err, &e.render().to_string()),
        Err(e) => match write!(out, "{}", e.render()) {
            Ok(()) => 0,
            Err(_) => 1,
        },
    }
}

fn execute(command: &Command, out: &mut dyn Write) -> std::io::Result<()> {
    match command {
        Command::Version => {
            writeln!(out, "ronin v{VERSION}")?;
            writeln!(out, "Nomad compatibility baseline: {COMPAT_BASELINE}")
        }
    }
}

fn report(err: &mut dyn Write, message: &str) -> u8 {
    let _ = write!(err, "{}", message.trim_end());
    let _ = writeln!(err);
    1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run_args(args: &[&str]) -> (u8, String, String) {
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
        assert_eq!(code, 0);
        assert_eq!(
            out,
            format!("ronin v{VERSION}\nNomad compatibility baseline: 2.0.7\n")
        );
        assert_eq!(err, "");
    }

    #[test]
    fn unknown_command_is_a_usage_error() {
        let (code, out, err) = run_args(&["ronin", "frobnicate"]);
        assert_eq!(code, 1);
        assert_eq!(out, "");
        assert!(err.contains("frobnicate"));
    }

    #[test]
    fn missing_command_is_a_usage_error() {
        let (code, _, err) = run_args(&["ronin"]);
        assert_eq!(code, 1);
        assert!(err.contains("Usage"));
    }

    #[test]
    fn help_goes_to_stdout_with_success() {
        let (code, out, err) = run_args(&["ronin", "--help"]);
        assert_eq!(code, 0);
        assert!(out.contains("version"));
        assert_eq!(err, "");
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
        assert_eq!(run(["ronin", "version"], &mut Broken, &mut err), 1);
        assert_eq!(String::from_utf8(err).unwrap(), "closed\n");
        assert_eq!(run(["ronin", "--help"], &mut Broken, &mut Vec::new()), 1);
        Broken.flush().unwrap();
    }
}
