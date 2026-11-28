use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use hyper_util::rt::TokioIo;
use nostr::prelude::{PublicKey, ToBech32};
use nostr_sdk::local_relay::LocalRelay;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;

use crate::admin;
use crate::context::Context;
use crate::relay::{MAX_EVENT_SIZE, MAX_MESSAGE_SIZE};
use crate::settings::Profile;

#[derive(Clone)]
pub struct AppState {
    pub relay: LocalRelay,
    pub ctx: Arc<Context>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(root).post(rpc).options(preflight))
        .route("/healthz", get(healthz))
        .nest("/api/admin", admin::router())
        .route("/admin", get(admin::admin_index))
        .route("/admin/", get(admin::admin_index))
        .route("/admin/{*path}", get(admin::admin_asset))
        .with_state(state)
}

/// `self` is the DVM; `pubkey` is the operator to contact, when one is configured.
pub fn nip11(dvm: &PublicKey, admin: Option<&PublicKey>, profile: &Profile) -> Value {
    let mut doc = json!({
        "name": profile.name,
        "description": format!("{} This relay only accepts kind 5905 job requests and their kind 5 cancellations.", profile.about),
        "self": dvm.to_hex(),
        "supported_nips": [1, 9, 11, 77, 90],
        "version": env!("CARGO_PKG_VERSION"),
        // Values the inbox relay enforces (nostr-sdk LocalRelay defaults and our overrides).
        "limitation": {
            "max_message_length": MAX_MESSAGE_SIZE,
            "max_subscriptions": 500,
            "max_subid_length": 250,
            "max_limit": 500,
            "default_limit": 500,
            "max_content_length": MAX_EVENT_SIZE,
            "min_pow_difficulty": 0,
            "auth_required": false,
            "payment_required": false,
            "restricted_writes": true,
        },
    });
    if let Some(admin) = admin {
        doc["pubkey"] = json!(admin.to_hex());
    }
    if let Some(picture) = &profile.picture {
        doc["icon"] = json!(picture);
    }
    doc
}

pub fn landing(npub: &str, public_url: &str, profile: &Profile) -> String {
    let name = escape(&profile.name);
    let about = escape(&profile.about);
    format!(
        "<!doctype html><meta charset=utf-8><title>{name}</title>\
         <h1>{name}</h1><p>{about}</p>\
         <p>Send kind 5905 job requests to <code>{public_url}</code>.</p>\
         <p>DVM: <code>{npub}</code></p>"
    )
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

const CORS: [(header::HeaderName, &str); 3] = [
    (header::ACCESS_CONTROL_ALLOW_ORIGIN, "*"),
    (header::ACCESS_CONTROL_ALLOW_HEADERS, "*"),
    (header::ACCESS_CONTROL_ALLOW_METHODS, "GET, OPTIONS"),
];

async fn preflight() -> Response {
    (StatusCode::NO_CONTENT, CORS).into_response()
}

async fn root(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    mut req: Request,
) -> Response {
    let headers = req.headers().clone();
    let ctx = &state.ctx;
    let client = client_addr(&headers, peer, ctx.trust_proxy_headers);
    if ctx.bans.ip(&client.ip()) {
        return (StatusCode::FORBIDDEN, "blocked").into_response();
    }

    if is_websocket_upgrade(&headers) {
        let Some(key) = headers.get(header::SEC_WEBSOCKET_KEY) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let accept = derive_accept_key(key.as_bytes());
        let upgrade = hyper::upgrade::on(&mut req);
        let relay = state.relay.clone();
        tokio::spawn(async move {
            match upgrade.await {
                Ok(upgraded) => {
                    if let Err(e) = relay.take_connection(TokioIo::new(upgraded), client).await {
                        tracing::debug!("relay connection from {client} ended: {e}");
                    }
                }
                Err(e) => tracing::debug!("websocket upgrade from {client} failed: {e}"),
            }
        });
        return Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(header::UPGRADE, "websocket")
            .header(header::CONNECTION, "Upgrade")
            .header(header::SEC_WEBSOCKET_ACCEPT, accept)
            .body(Body::empty())
            .unwrap();
    }

    let wants_nip11 = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("application/nostr+json"));
    let profile = ctx.settings.get().profile;
    if wants_nip11 {
        let doc = nip11(&ctx.keys.public_key(), ctx.admins.first(), &profile);
        return (CORS, [(header::CONTENT_TYPE, "application/nostr+json")], doc.to_string()).into_response();
    }

    let npub = ctx.keys.public_key().to_bech32().unwrap_or_default();
    Html(landing(&npub, ctx.public_url.as_str(), &profile)).into_response()
}

/// NIP-86 lives on the relay's own url.
async fn rpc(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    let is_rpc = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with(admin::nip86_content_type()));
    if !is_rpc {
        return (StatusCode::UNSUPPORTED_MEDIA_TYPE, "expected application/nostr+json+rpc").into_response();
    }
    admin::nip86(State(state), headers, body).await
}

async fn healthz(State(state): State<AppState>) -> Response {
    match sqlx::query("SELECT 1").execute(state.ctx.store.pool()).await {
        Ok(_) => "ok".into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, format!("state store: {e}")).into_response(),
    }
}

fn is_websocket_upgrade(headers: &HeaderMap) -> bool {
    headers
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
}

/// Behind a trusted proxy, the right-most `X-Forwarded-For` entry is the one the proxy added.
fn client_addr(headers: &HeaderMap, peer: SocketAddr, trust_proxy_headers: bool) -> SocketAddr {
    if !trust_proxy_headers {
        return peer;
    }
    headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.rsplit(',').next())
        .and_then(|ip| ip.trim().parse::<IpAddr>().ok())
        .map(|ip| SocketAddr::new(ip, 0))
        .unwrap_or(peer)
}
