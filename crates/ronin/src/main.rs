//! The `ronin` binary: dispatches to the CLI or the agent (spec 03, ARC-1).

#![cfg_attr(coverage_nightly, feature(coverage_attribute))]

use std::process::ExitCode;

// coverage-exempt: OS-specific glue (the process entry), tested only by the
// system tests in tests/cli.rs and tests/agent.rs, which run the binary.
#[cfg_attr(coverage_nightly, coverage(off))]
fn main() -> ExitCode {
    let outcome = ronin_cli::run(
        std::env::args_os(),
        &|k| std::env::var(k).ok(),
        &mut std::io::stdin().lock(),
        &mut std::io::stdout().lock(),
        &mut std::io::stderr().lock(),
    );
    match outcome {
        ronin_cli::Outcome::Exit(code) => ExitCode::from(code),
        ronin_cli::Outcome::Agent(args) => ExitCode::from(ronin::agent::run_agent(&args)),
    }
}
