//! Key blocks (`docs/protocol/cli.md`, "`job status <id>`").

use std::fmt::Write as _;

/// One line per row: the key padded to the longest key, ` = `, the value
/// (`cli-job-reads/job-status`; an empty value keeps the space after `=`,
/// `job-history-p`).
#[must_use]
pub fn kv(rows: &[(&str, String)]) -> String {
    let width = rows
        .iter()
        .map(|(k, _)| k.chars().count())
        .max()
        .unwrap_or(0);
    let mut out = String::new();
    for (k, v) in rows {
        let _ = writeln!(out, "{k:<width$} = {v}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output::recorded;

    // req: CLI-003 (key blocks as recorded, cli-job-reads/job-status)
    #[test]
    fn kv_pads_to_longest_key() {
        let rows: Vec<(&str, String)> = [
            ("ID", "web"),
            ("Name", "web"),
            ("Submit Date", "2000-01-01T00:00:00Z"),
            ("Type", "service"),
            ("Priority", "50"),
            ("Datacenters", "*"),
            ("Namespace", "default"),
            ("Node Pool", "default"),
            ("Status", "running"),
            ("Periodic", "false"),
            ("Parameterized", "false"),
        ]
        .map(|(k, v)| (k, v.to_owned()))
        .to_vec();
        let stdout = recorded::step("cli-job-reads", "job-status")["stdout"]
            .as_str()
            .unwrap()
            .to_owned();
        let want = stdout.split("\n\n").next().unwrap();
        assert_eq!(kv(&rows), format!("{want}\n"));
        assert_eq!(
            kv(&[("Diff", String::new()), ("Ä", "x".into())]),
            "Diff = \nÄ    = x\n"
        );
        assert_eq!(kv(&[]), "");
    }
}
