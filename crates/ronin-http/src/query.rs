//! Query parameters (jobs HTTP API plan Q131).
//!
//! Boolean parameters parse as Go's `strconv.ParseBool`
//! (<https://pkg.go.dev/strconv#ParseBool>): `1`, `t`, `T`, `TRUE`,
//! `true` and `True` are true; `0`, `f`, `F`, `FALSE`, `false` and `False`
//! are false; an empty value is false. Anything else is a 500 naming the
//! parameter and the value ([`go_bool`]; recorded `backlog` `diffs-yes`,
//! `meta-yes`). A query struct's boolean field takes
//! `deserialize_with = "go_bool_param::<Name, _>"`, with `Name` the marker
//! type of its parameter ([`BoolName`]), and the route reads the struct
//! with this module's [`Query`], which answers that 500.

use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use ronin_structs::go::quote;
use serde::de::{self, DeserializeOwned};
use serde::{Deserialize, Deserializer};

use crate::response::ApiError;

/// The lead of a boolean parameter's 500 (recorded `diffs-yes`).
pub const BOOL_LEAD: &str = "Failed to parse value of ";

/// `value` of the boolean query parameter `name`, as Go parses it (module
/// docs).
///
/// # Errors
/// [`ApiError::Refused`] with the recorded text for any other value.
pub fn go_bool(name: &str, value: &str) -> Result<bool, ApiError> {
    match value {
        "" | "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        _ => Err(ApiError::Refused(format!(
            "{BOOL_LEAD}{} ({value}) as a bool: strconv.ParseBool: parsing {}: invalid syntax",
            quote(name),
            quote(value)
        ))),
    }
}

/// The name of a boolean query parameter, for [`go_bool_param`].
pub trait BoolName {
    /// The parameter's name in the query.
    const NAME: &'static str;
}

/// Marker types naming the boolean query parameters.
macro_rules! bool_names {
    ($($marker:ident = $name:literal),* $(,)?) => {
        $(
            #[doc = concat!("The `", $name, "` query parameter.")]
            #[derive(Debug, Clone, Copy)]
            pub enum $marker {}

            impl BoolName for $marker {
                const NAME: &'static str = $name;
            }
        )*
    };
}

bool_names! {
    Diffs = "diffs",
    Meta = "meta",
    Os = "os",
    Purge = "purge",
    Related = "related",
    Resources = "resources",
    Reverse = "reverse",
}

/// Deserializes the boolean query parameter `N` with [`go_bool`]; its
/// error carries the 500's text for [`Query`] to answer.
///
/// # Errors
/// The deserializer's error, or [`go_bool`]'s text as a custom error.
pub fn go_bool_param<'de, N: BoolName, D: Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    let value = String::deserialize(d)?;
    go_bool(N::NAME, &value).map_err(de::Error::custom)
}

/// The query string as `T`, like axum's `Query`, except that a boolean
/// parameter Go cannot parse answers [`go_bool`]'s 500 (module docs).
#[derive(Debug, Clone, Copy, Default)]
pub struct Query<T>(pub T);

impl<T: DeserializeOwned, S: Send + Sync> FromRequestParts<S> for Query<T> {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match axum::extract::Query::<T>::from_request_parts(parts, state).await {
            Ok(axum::extract::Query(value)) => Ok(Self(value)),
            Err(rejection) => {
                let text = rejection.body_text();
                Err(match text.split_once(BOOL_LEAD) {
                    Some((_, rest)) => {
                        ApiError::Refused(format!("{BOOL_LEAD}{rest}")).into_response()
                    }
                    None => rejection.into_response(),
                })
            }
        }
    }
}
