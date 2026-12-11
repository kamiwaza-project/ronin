//! HTTP-level tests of the UI router (spec 07 §5).

#![allow(clippy::unwrap_used, clippy::expect_used)] // test-only crate

use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use ronin_ui::spike::SpikeState;
use tower::ServiceExt;

struct Reply {
    status: StatusCode,
    headers: axum::http::HeaderMap,
    body: String,
}

impl Reply {
    fn header(&self, name: impl axum::http::header::AsHeaderName) -> &str {
        self.headers.get(name).map_or("", |v| v.to_str().unwrap())
    }

    /// The nonce from the CSP header.
    fn nonce(&self) -> String {
        let csp = self.header(header::CONTENT_SECURITY_POLICY);
        csp.split("'nonce-")
            .nth(1)
            .unwrap()
            .split('\'')
            .next()
            .unwrap()
            .to_owned()
    }

    /// The CSRF token from Set-Cookie.
    fn csrf(&self) -> String {
        let cookie = self.header(header::SET_COOKIE);
        cookie
            .strip_prefix("ronin_csrf=")
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_owned()
    }
}

async fn send(app: &Router, request: Request<Body>) -> Reply {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = String::from_utf8(
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    Reply {
        status,
        headers,
        body,
    }
}

fn get(uri: &str) -> axum::http::request::Builder {
    Request::get(uri)
}

fn post_form(uri: &str, cookie: &str, body: &str) -> axum::http::request::Builder {
    let _ = body;
    Request::post(uri)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header(header::COOKIE, cookie)
}

fn app() -> Router {
    ronin_ui::router(SpikeState::default())
}

/// Every `<tag ...>` start tag in `html` that contains `needle`.
fn tags_with<'a>(html: &'a str, needle: &str) -> Vec<&'a str> {
    html.split('<')
        .filter(|t| t.contains(needle))
        .map(|t| t.split('>').next().unwrap_or(t))
        .collect()
}

#[tokio::test]
async fn root_redirects_to_the_spike() {
    let reply = send(&app(), get("/ui").body(Body::empty()).unwrap()).await;
    assert_eq!(reply.status, StatusCode::SEE_OTHER);
    assert_eq!(reply.header(header::LOCATION), "/ui/spike");
}

// req: UI-001, UI-004, UI-006
#[tokio::test]
async fn full_page_is_nonce_stamped_and_sets_csrf_cookie() {
    let reply = send(&app(), get("/ui/spike").body(Body::empty()).unwrap()).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert!(reply.body.starts_with("<!doctype html>"));
    assert_eq!(reply.header(header::X_CONTENT_TYPE_OPTIONS), "nosniff");
    assert_eq!(reply.header(header::REFERRER_POLICY), "no-referrer");

    let nonce = reply.nonce();
    let scripts = tags_with(&reply.body, "script ");
    assert_eq!(scripts.len(), 4);
    assert!(
        scripts
            .iter()
            .all(|t| t.contains(&format!("nonce=\"{nonce}\""))),
        "{scripts:?}"
    );
    let htmx_elements: Vec<&str> = tags_with(&reply.body, " hx-")
        .into_iter()
        .filter(|t| !t.starts_with("meta"))
        .collect();
    assert!(htmx_elements.len() >= 4, "{htmx_elements:?}");
    for tag in &htmx_elements {
        assert!(
            tag.contains(&format!("hx-nonce=\"{nonce}\"")),
            "missing hx-nonce: <{tag}>"
        );
    }

    let cookie = reply.header(header::SET_COOKIE);
    assert!(
        cookie.ends_with("; Path=/ui; HttpOnly; SameSite=Strict"),
        "{cookie}"
    );
    let csrf = reply.csrf();
    assert!(reply.body.contains(&format!("value=\"{csrf}\"")));
    assert!(reply.body.contains("No items yet"));
    assert!(reply.body.contains("data-bs-theme=\"light\""));
}

#[tokio::test]
async fn nonces_differ_per_response_and_existing_csrf_cookie_is_kept() {
    let app = app();
    let first = send(&app, get("/ui/spike").body(Body::empty()).unwrap()).await;
    let cookie = format!("ronin_csrf={}", first.csrf());
    let second = send(
        &app,
        get("/ui/spike")
            .header(header::COOKIE, &cookie)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_ne!(first.nonce(), second.nonce());
    assert_eq!(second.header(header::SET_COOKIE), "");
    assert!(second.body.contains(&format!("value=\"{}\"", first.csrf())));
}

#[tokio::test]
async fn only_html_responses_set_the_csrf_cookie() {
    let app = app();
    let asset = send(
        &app,
        get(ronin_ui::assets::PAGE.htmx)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(asset.status, StatusCode::OK);
    assert_eq!(asset.header(header::SET_COOKIE), "");
    let redirect = send(&app, get("/ui").body(Body::empty()).unwrap()).await;
    assert_eq!(redirect.header(header::SET_COOKIE), "");
}

#[tokio::test]
async fn partial_requests_get_the_list_fragment() {
    let reply = send(
        &app(),
        get("/ui/spike")
            .header("hx-request", "true")
            .header("hx-request-type", "partial")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK);
    assert!(!reply.body.contains("<html"));
    assert!(reply.body.contains("No items yet"));

    // A full-type htmx request (e.g. boosted navigation) gets the page.
    let full = send(
        &app(),
        get("/ui/spike")
            .header("hx-request", "true")
            .header("hx-request-type", "full")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert!(full.body.starts_with("<!doctype html>"));
}

// req: UI-006
#[tokio::test]
async fn writes_without_a_valid_csrf_token_are_rejected() {
    let app = app();
    for (cookie, body) in [
        ("", "name=a"),
        ("ronin_csrf=tok", "name=a"),
        ("ronin_csrf=tok", "name=a&_csrf=wrong"),
    ] {
        let reply = send(
            &app,
            post_form("/ui/spike/items", cookie, body)
                .body(Body::from(body))
                .unwrap(),
        )
        .await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN, "{cookie} {body}");
    }
    let reply = send(
        &app,
        post_form("/ui/spike/theme", "ronin_csrf=tok", "")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn htmx_add_returns_fresh_form_and_list_partial() {
    let app = app();
    let reply = send(
        &app,
        post_form("/ui/spike/items", "ronin_csrf=tok", "")
            .header("hx-request", "true")
            .header("x-csrf-token", "tok")
            .body(Body::from("name=+web+"))
            .unwrap(),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK);
    assert!(reply.body.trim_start().starts_with("<form id=\"add-form\""));
    assert!(
        reply
            .body
            .contains("<hx-partial hx-target=\"#items\" hx-swap=\"innerMorph\"")
    );
    assert!(reply.body.contains(">web</li>"));
    assert!(
        reply
            .body
            .contains(&format!("hx-nonce=\"{}\"", reply.nonce()))
    );
}

#[tokio::test]
async fn no_js_add_redirects_and_item_is_listed() {
    let app = app();
    let reply = send(
        &app,
        post_form("/ui/spike/items", "ronin_csrf=tok", "")
            .body(Body::from("name=db&_csrf=tok"))
            .unwrap(),
    )
    .await;
    assert_eq!(reply.status, StatusCode::SEE_OTHER);
    assert_eq!(reply.header(header::LOCATION), "/ui/spike");
    let page = send(&app, get("/ui/spike").body(Body::empty()).unwrap()).await;
    assert!(page.body.contains(">db</li>"));
}

#[tokio::test]
async fn invalid_names_return_422_with_the_error() {
    let app = app();
    let htmx = send(
        &app,
        post_form("/ui/spike/items", "ronin_csrf=tok", "")
            .header("hx-request", "true")
            .header("x-csrf-token", "tok")
            .body(Body::from("name=+++"))
            .unwrap(),
    )
    .await;
    assert_eq!(htmx.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(htmx.body.trim_start().starts_with("<form"));
    assert!(htmx.body.contains("aria-invalid=\"true\""));
    assert!(htmx.body.contains("Enter a name."));

    let plain = send(
        &app,
        post_form("/ui/spike/items", "ronin_csrf=tok", "")
            .body(Body::from("_csrf=tok"))
            .unwrap(),
    )
    .await;
    assert_eq!(plain.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(plain.body.starts_with("<!doctype html>"));
    assert!(plain.body.contains("Enter a name."));
}

#[tokio::test]
async fn overlong_names_are_rejected() {
    let body = format!("name={}&_csrf=tok", "x".repeat(101));
    let reply = send(
        &app(),
        post_form("/ui/spike/items", "ronin_csrf=tok", "")
            .body(Body::from(body))
            .unwrap(),
    )
    .await;
    assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(reply.body.contains("Use at most 100 characters."));
}

#[tokio::test]
async fn item_names_are_html_escaped() {
    let app = app();
    send(
        &app,
        post_form("/ui/spike/items", "ronin_csrf=tok", "")
            .body(Body::from(
                "name=%3Cscript%3Ealert(1)%3C%2Fscript%3E&_csrf=tok",
            ))
            .unwrap(),
    )
    .await;
    let page = send(&app, get("/ui/spike").body(Body::empty()).unwrap()).await;
    assert!(
        page.body
            .contains("&#60;script&#62;alert(1)&#60;/script&#62;"),
        "{}",
        page.body
    );
    assert!(!page.body.contains("<script>alert"));
}

// req: UI-003
#[tokio::test]
async fn stream_sends_the_list_now_and_after_changes() {
    let state = SpikeState::default();
    let app = ronin_ui::router(state.clone());
    let response = app
        .clone()
        .oneshot(get("/ui/spike/stream").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let mut body = response.into_body();
    let mut next_event = async || {
        let frame = tokio::time::timeout(Duration::from_secs(5), body.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap()
    };

    let first = next_event().await;
    assert!(first.starts_with("data: "), "{first}");
    assert!(first.contains("No items yet"));

    send(
        &app,
        post_form("/ui/spike/items", "ronin_csrf=tok", "")
            .body(Body::from("name=live&_csrf=tok"))
            .unwrap(),
    )
    .await;
    let second = next_event().await;
    assert!(second.contains(">live</li>"), "{second}");
    assert!(
        second
            .lines()
            .all(|l| l.is_empty() || l.starts_with("data:")),
        "multi-line HTML must be split into data lines"
    );
}

#[tokio::test]
async fn theme_toggles_via_cookie() {
    let app = app();
    let reply = send(
        &app,
        post_form("/ui/spike/theme", "ronin_csrf=tok", "")
            .body(Body::from("_csrf=tok"))
            .unwrap(),
    )
    .await;
    assert_eq!(reply.status, StatusCode::SEE_OTHER);
    assert!(
        reply
            .headers
            .get_all(header::SET_COOKIE)
            .iter()
            .any(|c| c.to_str().unwrap().starts_with("ronin_theme=dark;"))
    );

    let dark = send(
        &app,
        get("/ui/spike")
            .header(header::COOKIE, "ronin_theme=dark")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert!(dark.body.contains("data-bs-theme=\"dark\""));
    assert!(dark.body.contains("Switch to light theme"));

    let back = send(
        &app,
        post_form("/ui/spike/theme", "ronin_csrf=tok; ronin_theme=dark", "")
            .body(Body::from("_csrf=tok"))
            .unwrap(),
    )
    .await;
    assert!(
        back.headers
            .get_all(header::SET_COOKIE)
            .iter()
            .any(|c| c.to_str().unwrap().starts_with("ronin_theme=light;"))
    );
}

#[tokio::test]
async fn assets_are_served_immutable_under_hashed_names() {
    let app = app();
    let page = ronin_ui::assets::PAGE.tabler_css;
    let reply = send(&app, get(page).body(Body::empty()).unwrap()).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.header(header::CONTENT_TYPE), "text/css");
    assert_eq!(
        reply.header(header::CACHE_CONTROL),
        "public, max-age=31536000, immutable"
    );
    assert!(reply.body.contains("Tabler v1.6.1"));

    let missing = send(
        &app,
        get("/ui/assets/tabler.min.css")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn page_markup_snapshot() {
    let reply = send(&app(), get("/ui/spike").body(Body::empty()).unwrap()).await;
    let normalised = reply
        .body
        .replace(&reply.nonce(), "NONCE")
        .replace(&reply.csrf(), "CSRF");
    let normalised = regex_lite_replace_hashes(&normalised);
    insta::assert_snapshot!(normalised);
}

/// Replaces the 12-hex-digit content hashes in asset URLs with `HASH`.
fn regex_lite_replace_hashes(html: &str) -> String {
    let mut out = String::with_capacity(html.len());
    let mut rest = html;
    while let Some(pos) = rest.find("/ui/assets/") {
        let (head, tail) = rest.split_at(pos);
        out.push_str(head);
        let end = tail.find(['"', '#']).unwrap_or(tail.len());
        let url = &tail[..end];
        let parts: Vec<&str> = url.split('.').collect();
        let replaced: Vec<&str> = parts
            .iter()
            .map(|p| {
                if p.len() == 12 && p.chars().all(|c| c.is_ascii_hexdigit()) {
                    "HASH"
                } else {
                    p
                }
            })
            .collect();
        out.push_str(&replaced.join("."));
        rest = &tail[end..];
    }
    out.push_str(rest);
    out
}
