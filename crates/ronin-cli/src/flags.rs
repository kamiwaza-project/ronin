//! Go `flag`-style command lines (CLI-005; `docs/protocol/cli.md`, "Go
//! `flag` parsing" and "Exit codes and usage errors").
//!
//! The reference parses each command's flags with Go's `flag` package:
//! flags are long names with one or two dashes, a value flag takes `=v` or
//! the next word, a bool flag takes `=true`/`=false` only, and parsing stops
//! at the first positional argument or `--`. [`go_flags`] rewrites such a
//! command line into one clap reads the same way; [`usage_error`] words
//! clap's errors as the reference does.

use std::ffi::OsString;

/// First line of an unknown flag's error, followed by `-<name>`
/// (`cli-basics/unknown-flag`).
pub const FLAG_NOT_DEFINED: &str = "flag provided but not defined:";

/// Second line of every flag error, followed by the first line in Go's
/// quoting (`cli-basics/unknown-flag`).
pub const ERROR_PARSING_ARGUMENTS: &str = "Error parsing arguments:";

/// Second line of `operator raft remove-peer`'s flag errors, followed by
/// the first line unquoted (`cli-cluster/remove-peer-address`).
pub const FAILED_TO_PARSE_ARGS: &str = "Failed to parse args:";

/// Rewrites the arguments after a command's name (`status -verbose`,
/// `eval list -per-page 1`) into clap's form:
///
/// - `-x` and `--x` become `--x`; `-x=v` and `--x=v` become `--x=v`;
/// - a flag named in `value_flags` without `=` takes the next word as its
///   value, whatever it looks like (`-job -x` → `--job=-x`);
/// - any other flag is a bool flag, which takes a value only after `=`;
/// - parsing stops at the first positional argument (`-` included) or at
///   `--`: `--` is emitted, then every remaining argument unchanged;
/// - `-h` is `-help`, as with Go's `flag`.
///
/// An argument that is no UTF-8 text counts as positional.
#[must_use]
pub fn go_flags(args: Vec<OsString>, value_flags: &[&str]) -> Vec<OsString> {
    let mut out = Vec::with_capacity(args.len() + 1);
    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        let Some(text) = arg.to_str() else {
            out.push(OsString::from("--"));
            out.push(arg);
            break;
        };
        if text == "--" {
            out.push(arg);
            break;
        }
        let rest = text
            .strip_prefix("--")
            .or_else(|| text.strip_prefix('-'))
            .filter(|r| !r.is_empty());
        let Some(rest) = rest else {
            out.push(OsString::from("--"));
            out.push(arg);
            break;
        };
        let (name, inline) = match rest.split_once('=') {
            Some((name, value)) => (name, Some(value)),
            None => (rest, None),
        };
        let name = if name == "h" { "help" } else { name };
        match inline {
            Some(value) => out.push(format!("--{name}={value}").into()),
            None if value_flags.contains(&name) => match iter.next() {
                Some(value) => {
                    let mut flag = OsString::from(format!("--{name}="));
                    flag.push(value);
                    out.push(flag);
                }
                None => out.push(format!("--{name}").into()),
            },
            None => out.push(format!("--{name}").into()),
        }
    }
    out.extend(iter);
    out
}

/// The flags of `cmd` that take a value: every named argument that needs
/// at least one value. Bool flags take zero or one (`=false`).
#[must_use]
pub fn value_flags(cmd: &clap::Command) -> Vec<String> {
    let mut cmd = cmd.clone();
    cmd.build();
    cmd.get_arguments()
        .filter(|a| !a.is_positional())
        .filter(|a| a.get_num_args().is_some_and(|r| r.min_values() > 0))
        .filter_map(|a| a.get_long().map(str::to_owned))
        .collect()
}

/// Go's `strconv.ParseBool`, the values a bool flag takes after `=`.
///
/// # Errors
///
/// Any other value. The text is provisional (no recording passes one).
pub fn go_bool(value: &str) -> Result<bool, String> {
    match value {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        _ => Err(format!("{INVALID_BOOLEAN} {value:?}")),
    }
}

/// Text for a bool flag given a value [`go_bool`] refuses, followed by the
/// quoted value.
///
/// Provisional: no recording passes a bad bool value.
pub const INVALID_BOOLEAN: &str = "invalid boolean value";

/// The two stderr lines of a flag error: the error, then
/// [`ERROR_PARSING_ARGUMENTS`] with the error quoted as Go's `%q` would
/// (`cli-basics/unknown-flag`).
#[must_use]
pub fn usage_error(text: &str) -> String {
    format!("{text}\n{ERROR_PARSING_ARGUMENTS} {text:?}\n")
}

/// [`usage_error`] in `remove-peer`'s words ([`FAILED_TO_PARSE_ARGS`]).
#[must_use]
pub fn args_error(text: &str) -> String {
    format!("{text}\n{FAILED_TO_PARSE_ARGS} {text}\n")
}

/// The first line of a flag error for a clap error: the recorded unknown
/// flag text, or clap's own first line for every other error (provisional:
/// no recording shows a missing or malformed flag value).
#[must_use]
pub fn flag_error_text(e: &clap::Error) -> String {
    if e.kind() == clap::error::ErrorKind::UnknownArgument
        && let Some(clap::error::ContextValue::String(arg)) =
            e.get(clap::error::ContextKind::InvalidArg)
        && arg.starts_with('-')
    {
        let name = arg.trim_start_matches('-');
        let name = name.split_once('=').map_or(name, |(n, _)| n);
        return format!("{FLAG_NOT_DEFINED} -{name}");
    }
    let rendered = e.render().to_string();
    let first = rendered.lines().next().unwrap_or_default();
    first.strip_prefix("error: ").unwrap_or(first).to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(v: &[&str]) -> Vec<OsString> {
        v.iter().map(OsString::from).collect()
    }

    // req: CLI-005 (Go flag parsing stops at the first positional argument)
    #[test]
    fn positional_stops_flag_parsing() {
        assert_eq!(
            go_flags(os(&["web", "-json"]), &[]),
            os(&["--", "web", "-json"])
        );
        assert_eq!(
            go_flags(os(&["-verbose", "web", "-json", "--"]), &[]),
            os(&["--verbose", "--", "web", "-json", "--"])
        );
        assert_eq!(
            go_flags(os(&["-verbose", "--", "-json"]), &[]),
            os(&["--verbose", "--", "-json"])
        );
        assert_eq!(go_flags(os(&["-", "-x"]), &[]), os(&["--", "-", "-x"]));
        assert_eq!(go_flags(os(&["--", "--"]), &[]), os(&["--", "--"]));
        assert_eq!(go_flags(os(&[]), &[]), os(&[]));
    }

    // req: CLI-005 (`--verbose` is accepted like `-verbose`)
    #[test]
    fn double_dash_long_flags() {
        assert_eq!(
            go_flags(os(&["--verbose", "-json", "--t=x", "-address=a=b"]), &[]),
            os(&["--verbose", "--json", "--t=x", "--address=a=b"])
        );
        assert_eq!(go_flags(os(&["-h"]), &[]), os(&["--help"]));
        assert_eq!(go_flags(os(&["--h=1"]), &[]), os(&["--help=1"]));
    }

    // req: CLI-005 (a bool flag takes a value only after `=`)
    #[test]
    fn bool_flag_with_value() {
        assert_eq!(
            go_flags(os(&["-verbose=false", "true"]), &["t"]),
            os(&["--verbose=false", "--", "true"])
        );
        assert_eq!(go_bool("true"), Ok(true));
        assert_eq!(go_bool("T"), Ok(true));
        assert_eq!(go_bool("1"), Ok(true));
        assert_eq!(go_bool("False"), Ok(false));
        assert_eq!(go_bool("0"), Ok(false));
        assert_eq!(go_bool("yes"), Err(format!("{INVALID_BOOLEAN} \"yes\"")));
    }

    // req: CLI-005 (a value flag takes the next word, whatever it is)
    #[test]
    fn value_flag_takes_next_word() {
        assert_eq!(
            go_flags(
                os(&["-per-page", "1", "-job", "-x", "--t", "--"]),
                &["per-page", "job", "t"]
            ),
            os(&["--per-page=1", "--job=-x", "--t=--"])
        );
        assert_eq!(go_flags(os(&["-job"]), &["job"]), os(&["--job"]));
        assert_eq!(
            go_flags(os(&["-job", "a", "b"]), &["job"]),
            os(&["--job=a", "--", "b"])
        );
    }

    #[cfg(unix)]
    #[test]
    fn arguments_that_are_no_text_are_positional() {
        use std::os::unix::ffi::OsStringExt;
        let bad = OsString::from_vec(vec![0x2d, 0xff, 0xfe]);
        let args = vec![OsString::from("-v"), bad.clone(), OsString::from("-x")];
        assert_eq!(
            go_flags(args, &[]),
            vec![
                OsString::from("--v"),
                OsString::from("--"),
                bad,
                OsString::from("-x")
            ]
        );
        let bad = OsString::from_vec(vec![0xff]);
        let mut value = OsString::from("--job=");
        value.push(&bad);
        assert_eq!(
            go_flags(vec![OsString::from("-job"), bad], &["job"]),
            vec![value]
        );
    }

    #[derive(Debug, clap::Parser)]
    struct Probe {
        #[arg(long)]
        job: Option<String>,
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
              value_parser = go_bool)]
        verbose: Option<bool>,
        args: Vec<String>,
    }

    #[test]
    fn value_flags_are_those_needing_a_value() {
        use clap::CommandFactory;
        assert_eq!(value_flags(&Probe::command()), vec!["job".to_owned()]);
    }

    fn clap_error(args: &[&str]) -> clap::Error {
        use clap::Parser;
        Probe::try_parse_from(std::iter::once("probe").chain(args.iter().copied())).unwrap_err()
    }

    // req: CLI-005 (unknown flags read as recorded)
    #[test]
    fn unknown_flags_read_like_go() {
        assert_eq!(
            flag_error_text(&clap_error(&["--nope"])),
            "flag provided but not defined: -nope"
        );
        assert_eq!(
            flag_error_text(&clap_error(&["--nope=1"])),
            "flag provided but not defined: -nope"
        );
        assert_eq!(
            usage_error("flag provided but not defined: -nope"),
            "flag provided but not defined: -nope\nError parsing arguments: \"flag provided but not defined: -nope\"\n"
        );
    }

    #[test]
    fn unknown_arguments_without_a_flag_name_keep_clap_text() {
        use clap::error::{ContextKind, ContextValue, ErrorKind};
        let bare = clap::Error::new(ErrorKind::UnknownArgument);
        assert!(!flag_error_text(&bare).starts_with(FLAG_NOT_DEFINED));
        let mut odd = clap::Error::new(ErrorKind::UnknownArgument);
        odd.insert(ContextKind::InvalidArg, ContextValue::Bool(true));
        assert!(!flag_error_text(&odd).starts_with(FLAG_NOT_DEFINED));
        let mut word = clap::Error::new(ErrorKind::UnknownArgument);
        word.insert(ContextKind::InvalidArg, ContextValue::String("foo".into()));
        assert!(!flag_error_text(&word).starts_with(FLAG_NOT_DEFINED));
    }

    #[test]
    fn other_flag_errors_keep_clap_text() {
        let text = flag_error_text(&clap_error(&["--verbose=maybe"]));
        assert!(text.contains("invalid boolean value \"maybe\""), "{text}");
        assert!(!text.starts_with("error:"), "{text}");
        let text = flag_error_text(&clap_error(&["--job"]));
        assert!(text.contains("--job"), "{text}");
    }
}
