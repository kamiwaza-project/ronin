//! List order and next tokens against the `lists` recording (jobs HTTP API
//! plan H11, Q62, Task 46).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::http::StatusCode;
use common::{Recorded, concrete, get, json_of, recorded};
use serde_json::Value;

/// The `JobID` of each listed item.
fn job_ids(list: &Value) -> Vec<String> {
    list.as_array()
        .unwrap()
        .iter()
        .map(|x| x["JobID"].as_str().unwrap().to_owned())
        .collect()
}

/// The token of `item`: `<CreateIndex>.<ID>`.
fn token_of(item: &Value) -> String {
    format!("{}.{}", item["CreateIndex"], item["ID"].as_str().unwrap())
}

// req: API-006 (evaluations and allocations list, page and reverse as the
// reference does: by CreateIndex, tokens `<CreateIndex>.<ID>`; lists.toml)
#[tokio::test]
async fn lists_follow_the_recording() {
    let (api, _store) = Recorded::new("lists")
        .eval("evaluations", "/0")
        .eval("evaluations", "/1")
        .eval("evaluations", "/2")
        .alloc("allocations", "/0")
        .alloc("allocations", "/1")
        .alloc("allocations", "/2")
        .build();
    for kind in ["evaluations", "allocations"] {
        let all = concrete(&recorded("lists", kind)["body"]);
        let third = token_of(&all[2]);
        let index_only = all[2]["CreateIndex"].to_string();
        for (step, uri, token) in [
            (kind.to_owned(), format!("/v1/{kind}"), None),
            (
                format!("{kind}-page"),
                format!("/v1/{kind}?per_page=2"),
                Some(third.clone()),
            ),
            (
                format!("{kind}-token"),
                format!("/v1/{kind}?next_token={third}"),
                None,
            ),
            (
                format!("{kind}-reverse"),
                format!("/v1/{kind}?reverse=true&per_page=2"),
                Some(token_of(&all[0])),
            ),
            (
                format!("{kind}-reverse-token"),
                format!("/v1/{kind}?reverse=true&next_token={third}"),
                None,
            ),
            (
                format!("{kind}-token-index-only"),
                format!("/v1/{kind}?next_token={index_only}"),
                None,
            ),
            (
                format!("{kind}-token-no-number"),
                format!("/v1/{kind}?next_token=x"),
                None,
            ),
            (
                format!("{kind}-token-far"),
                format!("/v1/{kind}?next_token=100000.a"),
                None,
            ),
        ] {
            let want = recorded("lists", &step);
            let r = get(api.clone(), &uri).await;
            assert_eq!(r.status(), StatusCode::OK, "{step}");
            assert_eq!(
                r.headers()
                    .get("x-nomad-nexttoken")
                    .map(|v| v.to_str().unwrap().to_owned()),
                token,
                "{step}"
            );
            assert_eq!(job_ids(&json_of(r).await), job_ids(&want["body"]), "{step}");
        }
    }
}
