//! The Web UI hint after a command's output (`docs/protocol/cli.md`,
//! "Hints").

use std::io::Write;

use ronin_api::Client;

/// Whether hints are on: `NOMAD_CLI_SHOW_HINTS=0` turns them off
/// (`cli-basics/hints-off`). Check it before [`ui_base`], so no request is
/// sent with hints off.
// shortcut: only the recorded "0" turns hints off; add Go's other false spellings once recorded.
#[must_use]
pub fn hints_on(env: &dyn Fn(&str) -> Option<String>) -> bool {
    env("NOMAD_CLI_SHOW_HINTS").as_deref() != Some("0")
}

/// Prints the hint on `err`: two newlines, then `==> <text>: <url>`
/// (`cli-basics/hints-on`). A failed write is ignored: the command's output
/// is already out.
pub fn hint(err: &mut dyn Write, text: &str, url: &str) {
    let _ = write!(err, "\n\n==> {text}: {url}\n");
}

/// The Web UI's base URL: the CLI's own address, without a trailing `/`
/// (CLI core plan Q6). The reference reads `GET /v1/agent/self` first, so
/// this does too.
///
/// `None` when that request fails, and then no hint is printed.
/// Provisional: no recording has a failing `/v1/agent/self`.
pub async fn ui_base(client: &Client) -> Option<String> {
    client.get("/v1/agent/self", &[]).await.ok()?;
    Some(client.address().trim_end_matches('/').to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output::recorded;

    // req: CLI-003 (hint framing on stderr, NOMAD_CLI_SHOW_HINTS=0 turns it
    // off, cli-basics/hints-on, hints-off)
    #[test]
    fn hint_framing_and_opt_out() {
        let mut err = Vec::new();
        hint(
            &mut err,
            "View and manage Nomad jobs in the Web UI",
            "<cli-addr>/ui/jobs",
        );
        assert_eq!(
            String::from_utf8(err).unwrap(),
            recorded::step("cli-basics", "hints-on")["stderr"]
        );
        let off = recorded::step("cli-basics", "hints-off");
        let off = off["env"]["NOMAD_CLI_SHOW_HINTS"].as_str().unwrap();
        assert!(!hints_on(
            &|k| (k == "NOMAD_CLI_SHOW_HINTS").then(|| off.to_owned())
        ));
        assert!(hints_on(&|_| None));
        assert!(hints_on(&|_| Some("1".into())));
    }

    // req: CLI-003 (no hint when /v1/agent/self fails)
    #[test]
    fn no_ui_base_without_an_agent() {
        let cfg = ronin_api::Config {
            address: "http://127.0.0.1:1".into(),
            ..ronin_api::Config::default()
        };
        let client = Client::new(cfg).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert_eq!(rt.block_on(ui_base(&client)), None);
    }
}
