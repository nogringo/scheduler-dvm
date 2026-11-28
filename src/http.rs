use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use hyper_util::rt::TokioIo;
use nostr_sdk::local_relay::LocalRelay;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;

use crate::store::Store;

#[derive(Clone)]
pub struct HttpState {
    pub relay: LocalRelay,
    pub store: Store,
    pub nip11: Arc<Value>,
    pub landing: Arc<String>,
    pub trust_proxy_headers: bool,
}

pub fn router(state: HttpState) -> Router {
    Router::new()
        .route("/", get(root))
        .route("/healthz", get(healthz))
        .with_state(state)
}

pub fn nip11(npub_hex: &str, settings_max_event: usize, max_message: usize) -> Value {
    json!({
        "name": "Scheduler DVM",
        "description": "Publishes signed Nostr events at a scheduled time (kind 5905). This relay only accepts job requests and their cancellations.",
        "pubkey": npub_hex,
        "supported_nips": [1, 9, 11, 44, 89, 90],
        "software": "scheduler-dvm",
        "version": env!("CARGO_PKG_VERSION"),
        "limitation": {
            "max_message_length": max_message,
            "max_content_length": settings_max_event,
            "auth_required": false,
            "restricted_writes": true,
        },
    })
}

pub fn landing(npub: &str, public_url: &str) -> String {
    format!(
        "<!doctype html><meta charset=utf-8><title>Scheduler DVM</title>\
         <h1>Scheduler DVM</h1>\
         <p>Send kind 5905 job requests to <code>{public_url}</code> to publish signed Nostr events later.</p>\
         <p>DVM: <code>{npub}</code></p>"
    )
}

async fn root(
    State(state): State<HttpState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    mut req: Request,
) -> Response {
    let headers = req.headers().clone();
    let client = client_addr(&headers, peer, state.trust_proxy_headers);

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
    if wants_nip11 {
        return (
            [
                (header::CONTENT_TYPE, "application/nostr+json"),
                (header::ACCESS_CONTROL_ALLOW_ORIGIN, "*"),
            ],
            state.nip11.to_string(),
        )
            .into_response();
    }

    Html(state.landing.as_str().to_owned()).into_response()
}

async fn healthz(State(state): State<HttpState>) -> Response {
    match sqlx::query("SELECT 1").execute(state.store.pool()).await {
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
