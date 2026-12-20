//! `cargo xtask` entry point.

use std::process::ExitCode;

fn main() -> ExitCode {
    ExitCode::from(xtask::run(
        std::env::args_os(),
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    ))
}
