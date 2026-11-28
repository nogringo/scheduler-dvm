mod api;
mod assets;
mod error;
mod nip86;
pub mod nip98;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{FromRequestParts, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, Method, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use nostr::prelude::*;
use serde_json::json;

pub use self::assets::{admin_asset, admin_index};
pub use self::error::ApiError;
pub use self::nip86::handle as nip86;

pub fn nip86_content_type() -> &'static str {
    nip86::CONTENT_TYPE
}
use crate::http::AppState;

pub const SESSION_COOKIE: &str = "sdvm_session";
/// Mutating requests must carry it: a cross-site form cannot set custom headers.
pub const CSRF_HEADER: &str = "x-requested-with";

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/login", post(login))
        .route("/logout", post(logout))
        .route("/me", get(me))
        .route("/overview", get(api::overview))
        .route("/jobs", get(api::jobs))
        .route("/jobs/{id}", get(api::job))
        .route("/jobs/{id}/reveal", post(api::reveal))
        .route("/jobs/{id}/cancel", post(api::cancel))
        .route("/jobs/{id}/retry", post(api::retry))
        .route("/relays", get(api::relays))
        .route("/settings", get(api::settings).put(api::put_settings))
        .route("/bans", get(api::bans).post(api::add_ban))
        .route("/bans/{kind}/{value}", delete(api::remove_ban))
        .route("/audit", get(api::audit))
}

/// An authenticated admin, from the session cookie.
pub struct Admin(pub PublicKey);

fn session_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(name, _)| *name == SESSION_COOKIE)
        .map(|(_, value)| value.to_string())
}

impl FromRequestParts<AppState> for Admin {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, ApiError> {
        if !matches!(parts.method, Method::GET | Method::HEAD) && !parts.headers.contains_key(CSRF_HEADER) {
            return Err(ApiError::forbidden("missing X-Requested-With header"));
        }
        let token = session_token(&parts.headers).ok_or_else(|| ApiError::unauthorized("not logged in"))?;
        let ctx = &state.ctx;
        match ctx.store.session(&nip98::sha256_hex(token.as_bytes()), ctx.clock.now()).await? {
            Some(admin) if ctx.is_admin(&admin) => Ok(Admin(admin)),
            _ => Err(ApiError::unauthorized("session expired")),
        }
    }
}

fn cookie(state: &AppState, value: &str, max_age: u64) -> HeaderValue {
    let secure = if state.ctx.http_base.starts_with("https://") { "; Secure" } else { "" };
    let cookie = format!("{SESSION_COOKIE}={value}; Path=/; HttpOnly; SameSite=Strict; Max-Age={max_age}{secure}");
    HeaderValue::from_str(&cookie).expect("cookie is ascii")
}

fn identity(pubkey: &PublicKey) -> serde_json::Value {
    json!({ "pubkey": pubkey.to_hex(), "npub": pubkey.to_bech32().unwrap_or_default() })
}

/// Signing every call through a NIP-46 signer would be too slow: one NIP-98 login opens a session.
async fn login(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Result<Response, ApiError> {
    let ctx = &state.ctx;
    if ctx.admins.is_empty() {
        return Err(ApiError::forbidden("no admin is configured"));
    }
    let urls = [format!("{}/api/admin/login", ctx.http_base)];
    let request = nip98::Request {
        authorization: headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()),
        method: "POST",
        urls: &urls,
        body: &body,
        require_payload: false,
    };
    let pubkey = nip98::verify(&request, ctx.clock.now().as_secs(), &ctx.replay).map_err(ApiError::unauthorized)?;
    if !ctx.is_admin(&pubkey) {
        return Err(ApiError::forbidden("this pubkey is not an admin"));
    }

    let token = hex::encode(rand::random::<[u8; 32]>());
    let now = ctx.clock.now();
    let lifetime = ctx.admin.session_hours.max(1) * 3600;
    let expires = Timestamp::from_secs(now.as_secs() + lifetime);
    ctx.store.create_session(&nip98::sha256_hex(token.as_bytes()), &pubkey, now, expires).await?;
    ctx.audit(&pubkey, "login", None, None).await;
    Ok(([(header::SET_COOKIE, cookie(&state, &token, lifetime))], Json(identity(&pubkey))).into_response())
}

async fn logout(State(state): State<AppState>, admin: Admin, headers: HeaderMap) -> Result<Response, ApiError> {
    if let Some(token) = session_token(&headers) {
        state.ctx.store.delete_session(&nip98::sha256_hex(token.as_bytes())).await?;
    }
    state.ctx.audit(&admin.0, "logout", None, None).await;
    Ok(([(header::SET_COOKIE, cookie(&state, "", 0))], axum::http::StatusCode::NO_CONTENT).into_response())
}

async fn me(admin: Admin) -> Json<serde_json::Value> {
    Json(identity(&admin.0))
}
