//! Vendored front-end assets (spec 07 §1).
//!
//! Files in `ui/vendor/` are embedded into the binary and served under
//! content-hashed names (`tabler.min.<hash>.css`) with immutable caching, so
//! a new release never serves stale assets and air-gapped clusters need no CDN.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::LazyLock;

use axum::extract::Path;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use rust_embed::RustEmbed;
use sha2::{Digest, Sha256};

/// URL prefix of served assets.
pub const PREFIX: &str = "/ui/assets/";

#[derive(RustEmbed)]
#[folder = "../../ui/vendor"]
#[exclude = "LICENSE*"]
struct Vendor;

struct Asset {
    data: Cow<'static, [u8]>,
    mime: String,
}

struct Registry {
    /// Original name → hashed URL.
    urls: HashMap<String, String>,
    /// Hashed file name → content.
    files: HashMap<String, Asset>,
}

/// Inserts the first 12 hex digits of the content hash before the extension.
fn hashed_name(name: &str, data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut hash = String::with_capacity(12);
    for byte in digest.iter().take(6) {
        let _ = write!(hash, "{byte:02x}");
    }
    match name.rsplit_once('.') {
        Some((stem, ext)) => format!("{stem}.{hash}.{ext}"),
        None => format!("{name}.{hash}"),
    }
}

static REGISTRY: LazyLock<Registry> = LazyLock::new(|| {
    let mut urls = HashMap::new();
    let mut files = HashMap::new();
    let embedded = Vendor::iter().filter_map(|name| Vendor::get(&name).map(|file| (name, file)));
    for (name, file) in embedded {
        let hashed = hashed_name(&name, &file.data);
        let mime = mime_guess::from_path(name.as_ref())
            .first_or_octet_stream()
            .to_string();
        urls.insert(name.to_string(), format!("{PREFIX}{hashed}"));
        files.insert(
            hashed,
            Asset {
                data: file.data,
                mime,
            },
        );
    }
    Registry { urls, files }
});

/// The hashed URL of a vendored file, if it exists.
#[must_use]
pub fn url(name: &str) -> Option<&'static str> {
    REGISTRY.urls.get(name).map(String::as_str)
}

/// URLs of the assets every page loads.
#[derive(Debug, Clone)]
pub struct AssetUrls {
    /// Tabler stylesheet.
    pub tabler_css: &'static str,
    /// Tabler JavaScript (Bootstrap components).
    pub tabler_js: &'static str,
    /// htmx core.
    pub htmx: &'static str,
    /// htmx CSP extension (nonce gating).
    pub hx_csp: &'static str,
    /// htmx SSE extension.
    pub hx_sse: &'static str,
    /// Icon sprite.
    pub icons: &'static str,
}

/// The page assets; every name is checked by a test.
pub static PAGE: LazyLock<AssetUrls> = LazyLock::new(|| AssetUrls {
    tabler_css: url("tabler.min.css").unwrap_or_default(),
    tabler_js: url("tabler.min.js").unwrap_or_default(),
    htmx: url("htmx.min.js").unwrap_or_default(),
    hx_csp: url("hx-csp.min.js").unwrap_or_default(),
    hx_sse: url("hx-sse.min.js").unwrap_or_default(),
    icons: url("icons.svg").unwrap_or_default(),
});

/// Serves `/ui/assets/{file}`.
pub async fn serve(Path(file): Path<String>) -> Response {
    match REGISTRY.files.get(&file) {
        Some(asset) => (
            [
                (header::CONTENT_TYPE, asset.mime.clone()),
                (
                    header::CACHE_CONTROL,
                    "public, max-age=31536000, immutable".to_owned(),
                ),
            ],
            asset.data.clone(),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashed_names_keep_the_extension() {
        let name = hashed_name("tabler.min.css", b"x");
        assert!(name.starts_with("tabler.min."), "{name}");
        assert_eq!(name.rsplit_once('.').map(|(_, ext)| ext), Some("css"));
        assert_eq!(name.len(), "tabler.min..css".len() + 12);
        assert_ne!(hashed_name("a.css", b"x"), hashed_name("a.css", b"y"));
        assert!(hashed_name("LICENSE", b"x").starts_with("LICENSE."));
    }

    #[test]
    fn every_page_asset_exists() {
        let page = &*PAGE;
        for url in [
            page.tabler_css,
            page.tabler_js,
            page.htmx,
            page.hx_csp,
            page.hx_sse,
            page.icons,
        ] {
            assert!(url.starts_with(PREFIX), "missing asset: {url:?}");
        }
        assert_eq!(url("LICENSE.htmx"), None, "licenses are not served");
        assert_eq!(url("nope.js"), None);
    }
}
