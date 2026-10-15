//! Runs the UI spike for manual testing and the Playwright suite.
//!
//! `cargo run -p rsmad-ui --example spike -- 127.0.0.1:4646`

#![allow(clippy::print_stderr)] // example binary

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:4646".to_owned());
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    eprintln!("rsmad UI spike on http://{addr}/ui");
    axum::serve(
        listener,
        rsmad_ui::router(rsmad_ui::spike::SpikeState::default()),
    )
    .await
}
