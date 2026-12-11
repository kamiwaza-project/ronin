//! The `ronin` binary: dispatches to the CLI (spec 03, ARC-1).

use std::process::ExitCode;

fn main() -> ExitCode {
    let code = ronin_cli::run(
        std::env::args_os(),
        &mut std::io::stdout().lock(),
        &mut std::io::stderr().lock(),
    );
    ExitCode::from(code)
}
