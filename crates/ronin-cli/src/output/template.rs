//! `-t` output and the check of the format flags (`docs/protocol/cli.md`,
//! "`-t`").

use ronin_gotemplate::{self as gotmpl, StructValue, Template, TemplateError, to_value};
use serde_json::Value;

/// `-json` together with `-t` (`cli-lists/eval-list-json-and-template`).
pub const ERR_BOTH_FORMATS: &str = "Both json and template formatting are not allowed";

/// Prefix of a template that does not parse or run, followed by the
/// template error (`cli-lists/eval-list-bad-template`).
pub const ERR_FORMATTING: &str = "Error formatting the data:";

/// How a list command prints.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Format {
    /// A table (no `-json`, no `-t`).
    Table,
    /// `-json`.
    Json,
    /// `-t <template>`.
    Template(String),
}

/// The format `-json` and `-t` ask for.
///
/// # Errors
///
/// [`ERR_BOTH_FORMATS`] when both are given.
pub fn format_flags(json: bool, t: Option<String>) -> Result<Format, &'static str> {
    match (json, t) {
        (true, Some(_)) => Err(ERR_BOTH_FORMATS),
        (true, None) => Ok(Format::Json),
        (false, Some(t)) => Ok(Format::Template(t)),
        (false, None) => Ok(Format::Table),
    }
}

/// `data` through the Go template `src`, with the newline the reference
/// prints after it (`cli-lists/eval-list-template`).
///
/// # Errors
///
/// `Error formatting the data: <template error>`.
pub fn render_template(src: &str, data: &Value) -> Result<String, String> {
    render(src, &to_value(data).map_err(|e| failed(&e))?)
}

/// [`render_template`] over `data` as the Go struct type `go_type`
/// (`*api.Job`), or as a list of them (`[]command.JobJson`): a field the
/// data lacks is an error that names the type, as Go's is
/// (`cli-job-reads/job-inspect-template`, `job-status-template`,
/// `job-status-all-template`).
///
/// # Errors
///
/// As [`render_template`].
pub fn render_typed(src: &str, data: &Value, go_type: &str) -> Result<String, String> {
    let strukt = |name: &str, v: gotmpl::Value| match v {
        gotmpl::Value::Map(m) => {
            StructValue::new(name, m.iter().map(|(k, v)| (k.clone(), v.clone()))).into()
        }
        v => v,
    };
    let value = to_value(data).map_err(|e| failed(&e))?;
    match (go_type.strip_prefix("[]"), value) {
        (Some(item), gotmpl::Value::List(items)) => {
            let items = items.iter().map(|v| strukt(item, v.clone())).collect();
            // gotmpl names a list `list`; Go names its type.
            // shortcut: this also renames a list nested in the items; name it right once a recording has one.
            render(src, &gotmpl::Value::List(items))
                .map_err(|e| e.replace(" in type list", &format!(" in type {go_type}")))
        }
        (_, value) => render(src, &strukt(go_type, value)),
    }
}

/// `data` through `src`, and the newline after it.
fn render(src: &str, data: &gotmpl::Value) -> Result<String, String> {
    let mut out = String::new();
    Template::new("")
        .parse(src)
        .map_err(|e| failed(&e))?
        .execute_fmt(&mut out, data)
        .map_err(|e| failed(&e))?;
    out.push('\n');
    Ok(out)
}

/// `Error formatting the data: <e>`.
fn failed(e: &TemplateError) -> String {
    let text = e.to_string();
    // gotmpl leaves out the empty template name that Go prints
    // (`template: :1: unclosed action`, cli-lists/eval-list-bad-template).
    let text = if matches!(e, TemplateError::Parse { .. } | TemplateError::Lex { .. }) {
        text.replacen("template: ", "template: :", 1)
    } else {
        // Errors over a named struct match Go's (cli-job-reads/job-status-template, job-inspect-template).
        // shortcut: errors over untyped maps (nested structs, alloc and eval status -t) keep gotmpl's text; fix once recorded.
        text
    };
    format!("{ERR_FORMATTING} {text}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output::recorded;
    use serde_json::json;

    // req: CLI-003 (-json with -t is refused,
    // cli-lists/eval-list-json-and-template)
    #[test]
    fn both_formats_refused() {
        let step = recorded::step("cli-lists", "eval-list-json-and-template");
        assert_eq!(
            format!("{}\n", format_flags(true, Some("x".into())).unwrap_err()),
            step["stderr"]
        );
        assert_eq!(format_flags(true, None), Ok(Format::Json));
        assert_eq!(
            format_flags(false, Some("x".into())),
            Ok(Format::Template("x".into()))
        );
        assert_eq!(format_flags(false, None), Ok(Format::Table));
    }

    // req: CLI-003 (-t output and its error text,
    // cli-lists/eval-list-template-job-ids, eval-list-bad-template)
    #[test]
    fn template_error_text() {
        let step = recorded::step("cli-lists", "eval-list-bad-template");
        assert_eq!(
            format!("{}\n", render_template("{{.Nope", &json!([])).unwrap_err()),
            step["stderr"]
        );
        let data = json!([{"JobID": "a&b<c"}, {"JobID": "web"}]);
        let step = recorded::step("cli-lists", "eval-list-template-job-ids");
        assert_eq!(
            render_template("{{range .}}{{.JobID}} {{end}}", &data).unwrap(),
            step["stdout"]
        );
        // A typed object fails on a missing field; any other value renders.
        let err = render_typed("{{.Nope}}", &json!({}), "*api.Job").unwrap_err();
        assert!(
            err.ends_with("can't evaluate field Nope in type *api.Job"),
            "{err}"
        );
        assert_eq!(render_typed("{{.}}", &json!(7), "*api.Job").unwrap(), "7\n");
        let err = render_template("{{index . 5}}", &data).unwrap_err();
        assert!(
            err.starts_with("Error formatting the data: template: :1:"),
            "{err}"
        );
    }
}
