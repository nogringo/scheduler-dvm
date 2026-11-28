use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use nostr::prelude::*;
use serde::Deserialize;
use serde_json::{Value, json};

use super::nip98;
use crate::context::Context;
use crate::http::AppState;
use crate::moderation::{self, Target};
use crate::store::BanKind;

pub const CONTENT_TYPE: &str = "application/nostr+json+rpc";

const METHODS: [&str; 13] = [
    "supportedmethods",
    "banpubkey",
    "unbanpubkey",
    "listbannedpubkeys",
    "banevent",
    "unbanevent",
    "listbannedevents",
    "blockip",
    "unblockip",
    "listblockedips",
    "changerelayname",
    "changerelaydescription",
    "changerelayicon",
];

#[derive(Deserialize)]
struct Call {
    method: String,
    #[serde(default)]
    params: Vec<Value>,
}

fn reply(status: StatusCode, body: Value) -> Response {
    (status, [(header::CONTENT_TYPE, CONTENT_TYPE)], body.to_string()).into_response()
}

/// NIP-86 relay management, on the relay's own url. Every call is signed with NIP-98.
pub async fn handle(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    let ctx = &state.ctx;
    // NIP-86 says "the relay URL": accept its https form and its wss form.
    let urls = [ctx.http_base.clone(), ctx.public_url.as_str().to_string()];
    let request = nip98::Request {
        authorization: headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()),
        method: "POST",
        urls: &urls,
        body: &body,
        require_payload: true,
    };
    let admin = match nip98::verify(&request, ctx.clock.now().as_secs(), &ctx.replay) {
        Ok(pubkey) if ctx.is_admin(&pubkey) => pubkey,
        Ok(_) => return reply(StatusCode::UNAUTHORIZED, json!({ "error": "this pubkey is not an admin" })),
        Err(e) => return reply(StatusCode::UNAUTHORIZED, json!({ "error": e })),
    };
    let call: Call = match serde_json::from_slice(&body) {
        Ok(call) => call,
        Err(e) => return reply(StatusCode::BAD_REQUEST, json!({ "error": format!("invalid request: {e}") })),
    };
    match dispatch(ctx, &admin, &call).await {
        Ok(result) => reply(StatusCode::OK, json!({ "result": result })),
        Err(error) => reply(StatusCode::OK, json!({ "result": null, "error": error })),
    }
}

fn param(call: &Call, i: usize) -> Result<&str, String> {
    call.params.get(i).and_then(Value::as_str).ok_or_else(|| format!("{} needs parameter {}", call.method, i + 1))
}

fn optional(call: &Call, i: usize) -> Option<String> {
    call.params.get(i).and_then(Value::as_str).map(String::from)
}

async fn dispatch(ctx: &Context, admin: &PublicKey, call: &Call) -> Result<Value, String> {
    let ban = |kind: BanKind| async move {
        let target = Target::parse(kind, param(call, 0)?).map_err(|e| e.to_string())?;
        let reason = moderation::reason(optional(call, 1).as_deref()).map_err(|e| e.to_string())?;
        ctx.ban(target, reason, admin).await.map_err(|e| e.to_string())?;
        Ok(json!(true))
    };
    let unban = |kind: BanKind| async move {
        let target = Target::parse(kind, param(call, 0)?).map_err(|e| e.to_string())?;
        ctx.unban(target, admin).await.map_err(|e| e.to_string())?;
        Ok(json!(true))
    };
    let list = |kind: BanKind, field: &'static str| async move {
        let bans = ctx.store.bans().await.map_err(|e| e.to_string())?;
        let items: Vec<Value> = moderation::of_kind(bans, kind)
            .iter()
            .map(|b| json!({ field: b.value, "reason": b.reason }))
            .collect();
        Ok(json!(items))
    };
    let profile = |field: &'static str| async move {
        let value = param(call, 0)?.to_string();
        let mut profile = ctx.settings.get().profile;
        match field {
            "name" => profile.name = value,
            "about" => profile.about = value,
            _ => profile.picture = Some(value).filter(|v| !v.is_empty()),
        }
        ctx.update_settings(json!({ "profile": profile }), admin).await.map_err(|e| e.message)?;
        Ok(json!(true))
    };

    match call.method.as_str() {
        "supportedmethods" => Ok(json!(METHODS)),
        "banpubkey" => ban(BanKind::Pubkey).await,
        "unbanpubkey" => unban(BanKind::Pubkey).await,
        "listbannedpubkeys" => list(BanKind::Pubkey, "pubkey").await,
        "banevent" => ban(BanKind::Event).await,
        "unbanevent" => unban(BanKind::Event).await,
        "listbannedevents" => list(BanKind::Event, "id").await,
        "blockip" => ban(BanKind::Ip).await,
        "unblockip" => unban(BanKind::Ip).await,
        "listblockedips" => list(BanKind::Ip, "ip").await,
        "changerelayname" => profile("name").await,
        "changerelaydescription" => profile("about").await,
        "changerelayicon" => profile("picture").await,
        other => Err(format!("unsupported method: {other}")),
    }
}
