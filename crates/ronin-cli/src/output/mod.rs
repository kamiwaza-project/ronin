//! The output kit (`docs/protocol/cli.md`, "Tables", "`-json`", "`-t`",
//! "Hints"): tables, Go-style `-json`, `-t` templates, the format-flag check
//! and the Web UI hint. No colour (CLI core plan Q7).

mod ago;
mod hint;
mod json;
mod kv;
mod table;
mod template;

pub use ago::ago;
pub use hint::{hint, hints_on, ui_base};
pub use json::{fill, go_json};
pub use kv::kv;
pub use table::{NONE, columns, short_id};
pub use template::{
    ERR_BOTH_FORMATS, ERR_FORMATTING, Format, format_flags, render_template, render_typed,
};

#[cfg(test)]
pub(crate) mod recorded {
    use serde_json::Value;

    /// A step of `fixtures/cli/recorded/<scenario>.json`.
    pub fn step(scenario: &str, name: &str) -> Value {
        let path = format!(
            "{}/../../fixtures/cli/recorded/{scenario}.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let rec: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        rec["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["name"] == name)
            .unwrap()
            .clone()
    }
}
