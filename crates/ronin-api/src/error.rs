//! Errors of the client.

use std::fmt;

/// What went wrong with a request.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ApiError {
    /// The request got no answer. Prints Go's form `Get "<url>": <text>`
    /// (`docs/protocol/cli.md`, "Transport errors").
    #[error("{} {url:?}: {text}", GoMethod(method))]
    Transport {
        /// HTTP method, upper case (`GET`).
        method: &'static str,
        /// The request URL as sent.
        url: String,
        /// Why it failed: the recorded Go text where one exists, otherwise
        /// provisional (see [`crate::TIMEOUT_TEXT`]).
        text: String,
    },
    /// The server answered with a status outside 2xx.
    ///
    /// The display text is provisional: no recording shows how the
    /// reference words it.
    #[error("{STATUS_TEXT} {code}: {body}")]
    Status {
        /// The status code.
        code: u16,
        /// The answer's body, lossily decoded as UTF-8.
        body: String,
    },
    /// The configuration cannot be used (unreadable or broken TLS files).
    /// The text is provisional.
    #[error("{0}")]
    Config(String),
}

/// Text before `<code>: <body>` in an [`ApiError::Status`].
///
/// Provisional: no recording shows how the reference words a non-2xx answer.
pub const STATUS_TEXT: &str = "server answered";

/// Go spells the method in transport errors with only its first letter in
/// upper case (`Get`), as recorded.
struct GoMethod<'a>(&'a str);

impl fmt::Display for GoMethod<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut chars = self.0.chars();
        if let Some(first) = chars.next() {
            write!(f, "{}", first.to_ascii_uppercase())?;
        }
        write!(f, "{}", chars.as_str().to_ascii_lowercase())
    }
}
