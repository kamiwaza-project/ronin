//! Browser security for the UI (spec 07, UI-004 and UI-006; spec 10, SEC-007).
//!
//! - A fresh CSP nonce per response. Scripts carry it, and so does every
//!   htmx element (`hx-nonce`): the `hx-csp` extension strips htmx attributes
//!   from elements without the page nonce, so injected HTML cannot trigger
//!   requests.
//! - A strict Content-Security-Policy with Trusted Types.
//! - CSRF protection: a random token in an `HttpOnly; SameSite=Strict` cookie
//!   that unsafe requests must echo in the `X-CSRF-Token` header (htmx) or
//!   the `_csrf` form field (no-JS forms).

use axum::extract::Request;
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::middleware::Next;
use axum::response::Response;
use base64::Engine;
use subtle::ConstantTimeEq;

/// Name of the CSRF cookie.
pub const CSRF_COOKIE: &str = "ronin_csrf";
/// Header carrying the CSRF token on htmx requests.
pub const CSRF_HEADER: &str = "x-csrf-token";

/// The CSP nonce of the current response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Nonce(pub String);

/// The CSRF token of the current session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsrfToken(pub String);

/// 128 bits of OS randomness, base64 encoded.
fn random_token() -> String {
    let mut bytes = [0_u8; 16];
    // Without OS entropy no secure token can be made. An empty token fails
    // closed: the CSP nonce matches nothing and the CSRF check rejects it.
    getrandom::fill(&mut bytes)
        .map(|()| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
        .unwrap_or_default()
}

/// Reads a cookie value from the request headers.
#[must_use]
pub fn cookie<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v)
}

/// The Content-Security-Policy for a response with `nonce`.
#[must_use]
pub fn content_security_policy(nonce: &str) -> String {
    format!(
        "default-src 'none'; script-src 'self' 'nonce-{nonce}'; style-src 'self'; img-src 'self' data:; \
         font-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'; \
         require-trusted-types-for 'script'; trusted-types htmx"
    )
}

/// Middleware: adds the nonce and CSRF token to the request and security headers to the response.
pub async fn layer(mut request: Request, next: Next) -> Response {
    let nonce = random_token();
    let existing = cookie(request.headers(), CSRF_COOKIE)
        .filter(|t| !t.is_empty())
        .map(str::to_owned);
    let new_token = existing.is_none().then(random_token);
    let csrf = existing.or_else(|| new_token.clone()).unwrap_or_default();
    request.extensions_mut().insert(Nonce(nonce.clone()));
    request.extensions_mut().insert(CsrfToken(csrf));

    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    let csp = HeaderValue::from_str(&content_security_policy(&nonce)).ok();
    headers.extend(csp.map(|v| (header::CONTENT_SECURITY_POLICY, v)));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        "cross-origin-opener-policy",
        HeaderValue::from_static("same-origin"),
    );
    // Only HTML responses carry forms that embed the token. Assets and event
    // streams must not mint cookies: browsers may fetch them before they have
    // stored the page's cookie (Firefox does), and a second token would
    // overwrite the one the page embedded.
    let is_html = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("text/html"));
    let cookie = new_token.filter(|_| is_html).and_then(|token| {
        HeaderValue::from_str(&format!(
            "{CSRF_COOKIE}={token}; Path=/ui; HttpOnly; SameSite=Strict"
        ))
        .ok()
    });
    headers.extend(cookie.map(|v| (header::SET_COOKIE, v)));
    response
}

/// Checks that an unsafe request echoes the session's CSRF token.
#[must_use]
pub fn csrf_ok(headers: &HeaderMap, form_token: Option<&str>) -> bool {
    let Some(expected) = cookie(headers, CSRF_COOKIE).filter(|t| !t.is_empty()) else {
        return false;
    };
    let presented = headers
        .get(CSRF_HEADER)
        .and_then(|v| v.to_str().ok())
        .or(form_token);
    presented.is_some_and(|p| bool::from(p.as_bytes().ct_eq(expected.as_bytes())))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (k, v) in pairs {
            map.append(
                axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        map
    }

    #[test]
    fn tokens_are_random_and_url_safe() {
        let a = random_token();
        assert_eq!(a.len(), 22);
        assert_ne!(a, random_token());
        let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(&a)
            .unwrap();
        assert_eq!(decoded.len(), 16);
    }

    #[test]
    fn cookies_are_parsed_across_headers() {
        let h = headers(&[("cookie", "a=1; ronin_csrf=tok"), ("cookie", "b=2")]);
        assert_eq!(cookie(&h, CSRF_COOKIE), Some("tok"));
        assert_eq!(cookie(&h, "b"), Some("2"));
        assert_eq!(cookie(&h, "missing"), None);
        assert_eq!(cookie(&headers(&[("cookie", "novalue")]), "novalue"), None);
    }

    // req: UI-006
    #[test]
    fn csrf_requires_matching_header_or_form_token() {
        let cookie_only = headers(&[("cookie", "ronin_csrf=tok")]);
        assert!(!csrf_ok(&cookie_only, None));
        assert!(csrf_ok(&cookie_only, Some("tok")));
        assert!(!csrf_ok(&cookie_only, Some("other")));
        assert!(csrf_ok(
            &headers(&[("cookie", "ronin_csrf=tok"), ("x-csrf-token", "tok")]),
            None
        ));
        assert!(!csrf_ok(
            &headers(&[("cookie", "ronin_csrf=tok"), ("x-csrf-token", "bad")]),
            Some("tok")
        ));
        assert!(!csrf_ok(&headers(&[("x-csrf-token", "tok")]), Some("tok")));
        assert!(!csrf_ok(&headers(&[("cookie", "ronin_csrf=")]), Some("")));
    }

    // req: UI-004
    #[test]
    fn csp_is_strict_and_carries_the_nonce() {
        let csp = content_security_policy("abc");
        assert!(csp.contains("script-src 'self' 'nonce-abc'"));
        assert!(csp.contains("default-src 'none'"));
        assert!(csp.contains("trusted-types htmx"));
        assert!(!csp.contains("unsafe"));
    }
}
