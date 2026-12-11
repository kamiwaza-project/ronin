//! The `ronin` binary: dispatches to the CLI (spec 03, ARC-1).

use std::io::Write;
use std::process::ExitCode;

fn main() -> ExitCode {
    let outcome = ronin_cli::run(
        std::env::args_os(),
        &mut std::io::stdout().lock(),
        &mut std::io::stderr().lock(),
    );
    match outcome {
        ronin_cli::Outcome::Exit(code) => ExitCode::from(code),
        ronin_cli::Outcome::Agent(_) => {
            let _ = writeln!(std::io::stderr().lock(), "ronin agent: not built yet");
            ExitCode::from(1)
        }
    }
}
