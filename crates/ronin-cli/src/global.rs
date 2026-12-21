//! The global options every API command takes, and their environment
//! variables (`docs/protocol/cli.md`, "Global options and environment").

use ronin_api::Config;

use crate::flags::go_bool;

/// The general options of every command that talks to an agent.
///
/// A flag beats its environment variable, which beats the default
/// ([`Global::config`]). An empty value counts as unset, as for the
/// variables (provisional: no recording passes an empty flag).
// The field docs are the help text, so names stay without backticks.
#[allow(clippy::doc_markdown)]
#[derive(Debug, Clone, Default, PartialEq, Eq, clap::Args)]
pub struct Global {
    /// The agent's HTTP address [env: NOMAD_ADDR; default:
    /// http://127.0.0.1:4646].
    #[arg(long)]
    pub address: Option<String>,
    /// The region to send requests to [env: NOMAD_REGION].
    #[arg(long)]
    pub region: Option<String>,
    /// The namespace to use [env: NOMAD_NAMESPACE].
    #[arg(long)]
    pub namespace: Option<String>,
    /// The ACL token to send [env: NOMAD_TOKEN].
    #[arg(long)]
    pub token: Option<String>,
    /// PEM file of CA certificates to trust [env: NOMAD_CACERT].
    #[arg(long)]
    pub ca_cert: Option<String>,
    /// Directory of PEM CA certificates to trust [env: NOMAD_CAPATH].
    #[arg(long)]
    pub ca_path: Option<String>,
    /// PEM client certificate [env: NOMAD_CLIENT_CERT].
    #[arg(long)]
    pub client_cert: Option<String>,
    /// PEM client key [env: NOMAD_CLIENT_KEY].
    #[arg(long)]
    pub client_key: Option<String>,
    /// Server name to expect in the agent's certificate, in place of the
    /// address's host [env: NOMAD_TLS_SERVER_NAME].
    #[arg(long)]
    pub tls_server_name: Option<String>,
    /// Accept any server certificate [env: NOMAD_SKIP_VERIFY].
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          value_parser = go_bool)]
    pub tls_skip_verify: Option<bool>,
    /// Print no colour (ronin prints none yet) [env: NOMAD_CLI_NO_COLOR].
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          value_parser = go_bool)]
    pub no_color: Option<bool>,
    /// Force colour (ronin prints none yet) [env: NOMAD_CLI_FORCE_COLOR].
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          value_parser = go_bool)]
    pub force_color: Option<bool>,
}

impl Global {
    /// The client configuration: each flag given over its environment
    /// variable (read through `env`) over the default.
    #[must_use]
    pub fn config(&self, env: &dyn Fn(&str) -> Option<String>) -> Config {
        let mut cfg = Config::from_env(env);
        let flag = |v: &Option<String>| v.clone().filter(|v| !v.is_empty());
        if let Some(address) = flag(&self.address) {
            cfg.address = address;
        }
        cfg.region = flag(&self.region).or(cfg.region);
        cfg.namespace = flag(&self.namespace).or(cfg.namespace);
        cfg.token = flag(&self.token).or(cfg.token);
        let tls = &mut cfg.tls;
        tls.ca_cert = flag(&self.ca_cert).or(tls.ca_cert.take());
        tls.ca_path = flag(&self.ca_path).or(tls.ca_path.take());
        tls.client_cert = flag(&self.client_cert).or(tls.client_cert.take());
        tls.client_key = flag(&self.client_key).or(tls.client_key.take());
        tls.server_name = flag(&self.tls_server_name).or(tls.server_name.take());
        if let Some(skip) = self.tls_skip_verify {
            tls.skip_verify = skip;
        }
        cfg
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use ronin_api::{DEFAULT_ADDRESS, TlsConfig};

    #[derive(Debug, Parser)]
    struct Probe {
        #[command(flatten)]
        global: Global,
    }

    fn parse(args: &[&str]) -> Global {
        Probe::try_parse_from(std::iter::once("probe").chain(args.iter().copied()))
            .unwrap()
            .global
    }

    fn env_of(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |k| {
            pairs
                .iter()
                .find(|(name, _)| *name == k)
                .map(|(_, v)| (*v).to_owned())
        }
    }

    const ENV: &[(&str, &str)] = &[
        ("NOMAD_ADDR", "http://env:1"),
        ("NOMAD_REGION", "env-region"),
        ("NOMAD_NAMESPACE", "env-ns"),
        ("NOMAD_TOKEN", "env-token"),
        ("NOMAD_CACERT", "env-ca"),
        ("NOMAD_CAPATH", "env-capath"),
        ("NOMAD_CLIENT_CERT", "env-cert"),
        ("NOMAD_CLIENT_KEY", "env-key"),
        ("NOMAD_TLS_SERVER_NAME", "env-name"),
        ("NOMAD_SKIP_VERIFY", "true"),
    ];

    // req: CLI-002 (flag over env over default for every global option)
    #[test]
    fn flags_override_env() {
        let g = parse(&[
            "--address=http://flag:2",
            "--region=flag-region",
            "--namespace=flag-ns",
            "--token=flag-token",
            "--ca-cert=flag-ca",
            "--ca-path=flag-capath",
            "--client-cert=flag-cert",
            "--client-key=flag-key",
            "--tls-server-name=flag-name",
            "--tls-skip-verify=false",
        ]);
        let cfg = g.config(&env_of(ENV));
        assert_eq!(cfg.address, "http://flag:2");
        assert_eq!(cfg.region.as_deref(), Some("flag-region"));
        assert_eq!(cfg.namespace.as_deref(), Some("flag-ns"));
        assert_eq!(cfg.token.as_deref(), Some("flag-token"));
        assert_eq!(
            cfg.tls,
            TlsConfig {
                ca_cert: Some("flag-ca".into()),
                ca_path: Some("flag-capath".into()),
                client_cert: Some("flag-cert".into()),
                client_key: Some("flag-key".into()),
                server_name: Some("flag-name".into()),
                skip_verify: false,
            }
        );

        let cfg = parse(&[]).config(&env_of(ENV));
        assert_eq!(cfg.address, "http://env:1");
        assert_eq!(cfg.region.as_deref(), Some("env-region"));
        assert_eq!(cfg.namespace.as_deref(), Some("env-ns"));
        assert_eq!(cfg.token.as_deref(), Some("env-token"));
        assert_eq!(
            cfg.tls,
            TlsConfig {
                ca_cert: Some("env-ca".into()),
                ca_path: Some("env-capath".into()),
                client_cert: Some("env-cert".into()),
                client_key: Some("env-key".into()),
                server_name: Some("env-name".into()),
                skip_verify: true,
            }
        );

        let cfg = parse(&[]).config(&|_| None);
        assert_eq!(cfg.address, DEFAULT_ADDRESS);
        assert_eq!(cfg.region, None);
        assert_eq!(cfg.namespace, None);
        assert_eq!(cfg.token, None);
        assert_eq!(cfg.tls, TlsConfig::default());
    }

    // req: CLI-005 (`go_flags` always writes `--name=value`, so clap takes a
    // value that starts with `-` without `allow_hyphen_values`)
    #[test]
    fn hyphen_values_after_equals_are_values() {
        let names = [
            "address",
            "region",
            "namespace",
            "token",
            "ca-path",
            "ca-cert",
            "client-cert",
            "client-key",
            "tls-server-name",
        ];
        let args: Vec<String> = names.iter().map(|n| format!("-{n}")).collect();
        let args: Vec<std::ffi::OsString> =
            args.iter().flat_map(|a| [a.into(), "-v".into()]).collect();
        let args = crate::flags::go_flags(args, &names);
        let g = Probe::try_parse_from(std::iter::once("probe".into()).chain(args))
            .unwrap()
            .global;
        let tls = g.config(&|_| None).tls;
        assert_eq!(g.address.as_deref(), Some("-v"));
        assert_eq!(g.region.as_deref(), Some("-v"));
        assert_eq!(g.namespace.as_deref(), Some("-v"));
        assert_eq!(g.token.as_deref(), Some("-v"));
        for v in [
            tls.ca_path,
            tls.ca_cert,
            tls.client_cert,
            tls.client_key,
            tls.server_name,
        ] {
            assert_eq!(v.as_deref(), Some("-v"));
        }
    }

    #[test]
    fn bare_bool_flags_are_true_and_empty_flags_unset() {
        let g = parse(&["--tls-skip-verify", "--no-color", "--force-color=0"]);
        assert_eq!(g.tls_skip_verify, Some(true));
        assert_eq!(g.no_color, Some(true));
        assert_eq!(g.force_color, Some(false));
        assert!(g.config(&|_| None).tls.skip_verify);
        let cfg = parse(&["--address=", "--region="]).config(&env_of(ENV));
        assert_eq!(cfg.address, "http://env:1");
        assert_eq!(cfg.region.as_deref(), Some("env-region"));
    }
}
