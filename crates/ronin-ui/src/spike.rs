//! Phase 0 UI pattern spike (spec 11, ADR-0005): an item list that shows the
//! patterns every ronin page will use.
//!
//! - Full page on normal requests, fragment on `HX-Request-Type: partial`.
//! - Live updates over SSE, applied by htmx with `innerMorph`.
//! - htmx form posts answered with `<hx-partial>` for a second region.
//! - Validation errors as 422 fragments; htmx 4 swaps them like any response.
//! - No-JS fallback: plain form POST, 303 redirect back to the page.

use std::convert::Infallible;
use std::sync::{Arc, RwLock};

use askama::Template;
use axum::Router;
use axum::extract::{Extension, Form, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use futures::Stream;
use futures::StreamExt;
use serde::Deserialize;
use tokio::sync::watch;
use tokio_stream::wrappers::WatchStream;

use crate::assets::{self, AssetUrls};
use crate::security::{self, CsrfToken, Nonce};

/// Longest accepted item name.
pub const MAX_NAME: usize = 100;
const THEME_COOKIE: &str = "ronin_theme";

/// Shared spike state: the items and a change counter for live updates.
#[derive(Debug, Clone)]
pub struct SpikeState {
    items: Arc<RwLock<Vec<String>>>,
    changes: watch::Sender<u64>,
}

impl Default for SpikeState {
    fn default() -> Self {
        Self {
            items: Arc::default(),
            changes: watch::channel(0).0,
        }
    }
}

impl SpikeState {
    fn items(&self) -> Vec<String> {
        self.items
            .read()
            .map_or_else(|e| e.into_inner().clone(), |i| i.clone())
    }

    fn add(&self, item: String) {
        match self.items.write() {
            Ok(mut items) => items.push(item),
            Err(e) => e.into_inner().push(item),
        }
        self.changes.send_modify(|n| *n += 1);
    }
}

/// Light or dark Tabler theme, stored in a cookie.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Theme {
    /// Light theme (default).
    Light,
    /// Dark theme.
    Dark,
}

impl Theme {
    fn from_headers(headers: &HeaderMap) -> Self {
        if security::cookie(headers, THEME_COOKIE) == Some("dark") {
            Self::Dark
        } else {
            Self::Light
        }
    }

    /// The `data-bs-theme` value.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Light => "light",
            Self::Dark => "dark",
        }
    }

    /// Whether this is the dark theme.
    #[must_use]
    pub fn is_dark(self) -> bool {
        self == Self::Dark
    }
}

/// Per-request values every full page needs.
#[derive(Debug, Clone)]
pub struct PageContext {
    /// CSP nonce of this response.
    pub nonce: String,
    /// CSRF token of this session.
    pub csrf: String,
    /// Selected theme.
    pub theme: Theme,
    /// Hashed asset URLs.
    pub assets: &'static AssetUrls,
}

impl PageContext {
    fn new(nonce: Nonce, csrf: CsrfToken, headers: &HeaderMap) -> Self {
        Self {
            nonce: nonce.0,
            csrf: csrf.0,
            theme: Theme::from_headers(headers),
            assets: &assets::PAGE,
        }
    }
}

#[derive(Template)]
#[template(path = "spike/page.html")]
struct PageTemplate {
    page: PageContext,
    items: Vec<String>,
    error: Option<String>,
    value: String,
}

#[derive(Template)]
#[template(path = "spike/list.html")]
struct ListTemplate {
    items: Vec<String>,
}

#[derive(Template)]
#[template(path = "spike/form.html")]
struct FormTemplate {
    page: PageContext,
    error: Option<String>,
    value: String,
}

#[derive(Template)]
#[template(path = "spike/added.html")]
struct AddedTemplate {
    page: PageContext,
    items: Vec<String>,
    error: Option<String>,
    value: String,
}

fn html(template: &impl Template, status: StatusCode) -> Response {
    template.render().map_or_else(
        |_| StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        |body| (status, Html(body)).into_response(),
    )
}

fn is_htmx(headers: &HeaderMap) -> bool {
    headers.get("hx-request").is_some_and(|v| v == "true")
}

fn is_partial(headers: &HeaderMap) -> bool {
    is_htmx(headers)
        && headers
            .get("hx-request-type")
            .is_some_and(|v| v == "partial")
}

async fn page(
    State(state): State<SpikeState>,
    Extension(nonce): Extension<Nonce>,
    Extension(csrf): Extension<CsrfToken>,
    headers: HeaderMap,
) -> Response {
    if is_partial(&headers) {
        return html(
            &ListTemplate {
                items: state.items(),
            },
            StatusCode::OK,
        );
    }
    let page = PageContext::new(nonce, csrf, &headers);
    html(
        &PageTemplate {
            page,
            items: state.items(),
            error: None,
            value: String::new(),
        },
        StatusCode::OK,
    )
}

/// Form fields of the add-item form.
#[derive(Debug, Deserialize)]
pub struct AddForm {
    /// Item name.
    #[serde(default)]
    pub name: String,
    /// CSRF token (no-JS forms).
    #[serde(rename = "_csrf")]
    pub csrf: Option<String>,
}

fn validate(name: &str) -> Result<String, String> {
    let name = name.trim();
    if name.is_empty() {
        return Err("Enter a name.".into());
    }
    if name.chars().count() > MAX_NAME {
        return Err(format!("Use at most {MAX_NAME} characters."));
    }
    Ok(name.to_owned())
}

async fn add(
    State(state): State<SpikeState>,
    Extension(nonce): Extension<Nonce>,
    Extension(csrf): Extension<CsrfToken>,
    headers: HeaderMap,
    Form(form): Form<AddForm>,
) -> Response {
    if !security::csrf_ok(&headers, form.csrf.as_deref()) {
        return (StatusCode::FORBIDDEN, "CSRF token missing or invalid").into_response();
    }
    let page = PageContext::new(nonce, csrf, &headers);
    match (validate(&form.name), is_htmx(&headers)) {
        (Ok(name), true) => {
            state.add(name);
            html(
                &AddedTemplate {
                    page,
                    items: state.items(),
                    error: None,
                    value: String::new(),
                },
                StatusCode::OK,
            )
        }
        (Ok(name), false) => {
            state.add(name);
            Redirect::to("/ui/spike").into_response()
        }
        (Err(error), true) => html(
            &FormTemplate {
                page,
                error: Some(error),
                value: form.name,
            },
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (Err(error), false) => html(
            &PageTemplate {
                page,
                items: state.items(),
                error: Some(error),
                value: form.name,
            },
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
    }
}

/// The SSE stream: the rendered list now and after every change.
fn list_events(state: SpikeState) -> impl Stream<Item = Result<Event, Infallible>> {
    WatchStream::new(state.changes.subscribe()).map(move |_| {
        let body = ListTemplate {
            items: state.items(),
        }
        .render()
        .unwrap_or_default();
        Ok(Event::default().data(body))
    })
}

async fn stream(
    State(state): State<SpikeState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    Sse::new(list_events(state)).keep_alive(KeepAlive::default())
}

/// Form fields of the theme toggle.
#[derive(Debug, Deserialize)]
pub struct ThemeForm {
    /// CSRF token.
    #[serde(rename = "_csrf")]
    pub csrf: Option<String>,
}

async fn toggle_theme(headers: HeaderMap, Form(form): Form<ThemeForm>) -> Response {
    if !security::csrf_ok(&headers, form.csrf.as_deref()) {
        return (StatusCode::FORBIDDEN, "CSRF token missing or invalid").into_response();
    }
    let next = if Theme::from_headers(&headers).is_dark() {
        Theme::Light
    } else {
        Theme::Dark
    };
    let cookie = format!(
        "{THEME_COOKIE}={}; Path=/ui; SameSite=Strict; Max-Age=31536000",
        next.as_str()
    );
    ([(header::SET_COOKIE, cookie)], Redirect::to("/ui/spike")).into_response()
}

/// Routes of the spike.
pub fn routes(state: SpikeState) -> Router {
    Router::new()
        .route("/ui/spike", get(page))
        .route("/ui/spike/items", post(add))
        .route("/ui/spike/stream", get(stream))
        .route("/ui/spike/theme", post(toggle_theme))
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validation_trims_and_limits() {
        assert_eq!(validate("  web  "), Ok("web".into()));
        assert_eq!(validate("   "), Err("Enter a name.".into()));
        assert_eq!(validate(&"x".repeat(MAX_NAME)), Ok("x".repeat(MAX_NAME)));
        assert_eq!(
            validate(&"x".repeat(MAX_NAME + 1)),
            Err("Use at most 100 characters.".into())
        );
        assert_eq!(
            validate(&"ü".repeat(MAX_NAME)).map(|s| s.chars().count()),
            Ok(MAX_NAME)
        );
    }

    #[test]
    fn poisoned_state_is_still_usable() {
        let state = SpikeState::default();
        let shared = state.clone();
        let _ = std::thread::spawn(move || {
            let _guard = shared.items.write().unwrap();
            panic!("poison");
        })
        .join();
        state.add("after".into());
        assert_eq!(state.items(), ["after"]);
    }

    #[test]
    fn theme_from_cookie() {
        let mut headers = HeaderMap::new();
        assert_eq!(Theme::from_headers(&headers), Theme::Light);
        headers.insert(header::COOKIE, "ronin_theme=dark".parse().unwrap());
        assert!(Theme::from_headers(&headers).is_dark());
        assert_eq!(Theme::Dark.as_str(), "dark");
    }
}
