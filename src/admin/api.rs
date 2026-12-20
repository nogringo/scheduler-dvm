use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use nostr::prelude::*;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{Admin, ApiError};
use crate::http::AppState;
use crate::moderation::{self, Target};
use crate::store::{Ban, BanKind, DeliveryRow, JobQuery, JobRow, JobState, RelayHealth};

const DAY: u64 = 24 * 3600;

/// Metadata only: the scheduled event's content never appears here (see `reveal`).
fn job_json(row: &JobRow) -> Value {
    json!({
        "request_id": row.request_id.to_hex(),
        "requester": row.requester.to_hex(),
        "job_id": row.job_id,
        "schedule_at": row.schedule_at.as_secs(),
        "event_id": row.event_id.to_hex(),
        "event_kind": row.event_kind,
        "event_author": row.event_author.to_hex(),
        "relays": row.relays.iter().map(RelayUrl::as_str).collect::<Vec<_>>(),
        "source": row.source,
        "state": row.state.as_str(),
        "state_at": row.state_at.as_secs(),
        "published_at": row.published_at.map(|t| t.as_secs()),
        "lateness_ms": row.lateness_ms,
        "last_error": row.last_error,
        "received_at": row.received_at.as_secs(),
    })
}

fn delivery_json(d: &DeliveryRow) -> Value {
    json!({
        "relay": d.relay,
        "attempt": d.attempt,
        "outcome": d.outcome,
        "message": d.message,
        "latency_ms": d.latency_ms,
        "at": d.at.as_secs(),
    })
}

fn health_json(h: &RelayHealth) -> Value {
    json!({
        "relay": h.relay,
        "attempts": h.attempts,
        "accepted": h.accepted,
        "rejected": h.rejected,
        "unreachable": h.unreachable,
        "timeout": h.timeout,
        "success_rate": if h.attempts == 0 { 0.0 } else { h.accepted as f64 / h.attempts as f64 },
        "avg_latency_ms": h.avg_latency_ms,
        "last_at": h.last_at.as_secs(),
        "last_error": h.last_error,
    })
}

fn ban_json(b: &Ban) -> Value {
    json!({ "value": b.value, "reason": b.reason, "at": b.at.as_secs() })
}

fn parse_id(id: &str) -> Result<EventId, ApiError> {
    EventId::parse(id).map_err(|_| ApiError::bad_request("invalid event id"))
}

fn percentile(sorted: &[i64], p: usize) -> Option<i64> {
    (!sorted.is_empty()).then(|| sorted[(sorted.len() - 1) * p / 100])
}

pub async fn overview(State(state): State<AppState>, _admin: Admin) -> Result<Json<Value>, ApiError> {
    let ctx = &state.ctx;
    let now = ctx.clock.now();
    let mut counts = json!({ "scheduled": 0, "publishing": 0, "published": 0, "failed": 0, "cancelled": 0 });
    for (job_state, count) in ctx.store.state_counts().await? {
        counts[job_state.as_str()] = json!(count);
    }
    let mut purged = json!({ "published": 0, "failed": 0, "cancelled": 0 });
    for (job_state, count) in ctx.store.purged_counts().await? {
        purged[job_state.as_str()] = json!(count);
    }
    let lateness = ctx.store.lateness_since(Timestamp::from_secs(now.as_secs() - DAY)).await?;
    let failures = ctx.store.recent_failures(10).await?;
    let mut intake = Vec::new();
    for (url, status) in ctx.intake.statuses() {
        let cursor = ctx.store.cursor(&url).await?;
        intake.push(json!({
            "relay": url.as_str(),
            "connected": status.connected,
            "last_error": status.last_error,
            "cursor": cursor.map(|c| c.as_secs()),
        }));
    }
    Ok(Json(json!({
        "pubkey": ctx.keys.public_key().to_hex(),
        "npub": ctx.keys.public_key().to_bech32().unwrap_or_default(),
        "nprofile": ctx.nprofile(),
        "public_url": ctx.public_url.as_str(),
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_secs": now.as_secs().saturating_sub(ctx.started_at.as_secs()),
        "jobs": counts,
        "purged": purged,
        "next_due": ctx.store.next_due().await?.map(|t| t.as_secs()),
        "lateness_ms": {
            "count": lateness.len(),
            "p50": percentile(&lateness, 50),
            "p95": percentile(&lateness, 95),
            "max": lateness.last(),
        },
        "recent_failures": failures.iter().map(job_json).collect::<Vec<_>>(),
        "intake": intake,
        "announce_relays": ctx.settings.get().announce_relays,
    })))
}

#[derive(Deserialize)]
pub struct JobsParams {
    state: Option<String>,
    requester: Option<String>,
    kind: Option<u16>,
    after: Option<String>,
    order: Option<String>,
    limit: Option<u32>,
}

pub async fn jobs(State(state): State<AppState>, _admin: Admin, Query(p): Query<JobsParams>) -> Result<Json<Value>, ApiError> {
    let job_state = match p.state.as_deref().filter(|s| !s.is_empty()) {
        Some(s) => Some(s.parse::<JobState>().map_err(|e| ApiError::bad_request(e.to_string()))?),
        None => None,
    };
    let requester = match p.requester.as_deref().filter(|s| !s.is_empty()) {
        Some(r) => Some(PublicKey::parse(r).map_err(|_| ApiError::bad_request("invalid requester pubkey"))?),
        None => None,
    };
    let after = match p.after.as_deref() {
        Some(cursor) => {
            let (at, id) = cursor.split_once(':').ok_or_else(|| ApiError::bad_request("invalid cursor"))?;
            let at = at.parse::<u64>().map_err(|_| ApiError::bad_request("invalid cursor"))?;
            Some((Timestamp::from_secs(at), parse_id(id)?))
        }
        None => None,
    };
    let limit = p.limit.unwrap_or(50).clamp(1, 200);
    let query = JobQuery {
        state: job_state,
        requester,
        kind: p.kind,
        after,
        ascending: p.order.as_deref() == Some("asc"),
        limit,
    };
    let rows = state.ctx.store.list_jobs(&query).await?;
    let next = (rows.len() == limit as usize)
        .then(|| rows.last().map(|r| format!("{}:{}", r.schedule_at.as_secs(), r.request_id.to_hex())))
        .flatten();
    Ok(Json(json!({ "jobs": rows.iter().map(job_json).collect::<Vec<_>>(), "next": next })))
}

pub async fn job(State(state): State<AppState>, _admin: Admin, Path(id): Path<String>) -> Result<Json<Value>, ApiError> {
    let id = parse_id(&id)?;
    let row = state.ctx.store.job(&id).await?.ok_or_else(|| ApiError::not_found("no job with this request id"))?;
    let deliveries = state.ctx.store.deliveries(&id).await?;
    Ok(Json(json!({ "job": job_json(&row), "deliveries": deliveries.iter().map(delivery_json).collect::<Vec<_>>() })))
}

pub async fn reveal(State(state): State<AppState>, admin: Admin, Path(id): Path<String>) -> Result<Json<Value>, ApiError> {
    let event = state.ctx.reveal(&parse_id(&id)?, &admin.0).await?;
    Ok(Json(json!({ "event": event })))
}

pub async fn cancel(State(state): State<AppState>, admin: Admin, Path(id): Path<String>) -> Result<StatusCode, ApiError> {
    if state.ctx.operator_cancel(&parse_id(&id)?, &admin.0).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::conflict("only scheduled jobs can be cancelled"))
    }
}

pub async fn retry(State(state): State<AppState>, admin: Admin, Path(id): Path<String>) -> Result<StatusCode, ApiError> {
    state.ctx.retry(&parse_id(&id)?, &admin.0).await?;
    Ok(StatusCode::ACCEPTED)
}

pub async fn relays(State(state): State<AppState>, _admin: Admin) -> Result<Json<Value>, ApiError> {
    let ctx = &state.ctx;
    let since = Timestamp::from_secs(ctx.clock.now().as_secs() - 7 * DAY);
    let targets = ctx.store.relay_health(since).await?;
    let mut intake = Vec::new();
    for (url, status) in ctx.intake.statuses() {
        intake.push(json!({
            "relay": url.as_str(),
            "connected": status.connected,
            "last_error": status.last_error,
            "cursor": ctx.store.cursor(&url).await?.map(|c| c.as_secs()),
        }));
    }
    Ok(Json(json!({
        "targets": targets.iter().map(health_json).collect::<Vec<_>>(),
        "intake": intake,
        "announce": ctx.settings.get().announce_relays,
    })))
}

pub async fn settings(State(state): State<AppState>, _admin: Admin) -> Json<Value> {
    Json(serde_json::to_value(state.ctx.settings.get()).unwrap_or_default())
}

pub async fn put_settings(State(state): State<AppState>, admin: Admin, Json(changes): Json<Value>) -> Result<Json<Value>, ApiError> {
    let (settings, restart_required) = state.ctx.update_settings(changes, &admin.0).await?;
    Ok(Json(json!({ "settings": settings, "restart_required": restart_required })))
}

pub async fn bans(State(state): State<AppState>, _admin: Admin) -> Result<Json<Value>, ApiError> {
    let all = state.ctx.store.bans().await?;
    let list = |kind| moderation::of_kind(all.clone(), kind).iter().map(ban_json).collect::<Vec<_>>();
    Ok(Json(json!({ "pubkeys": list(BanKind::Pubkey), "events": list(BanKind::Event), "ips": list(BanKind::Ip) })))
}

#[derive(Deserialize)]
pub struct NewBan {
    kind: String,
    value: String,
    reason: Option<String>,
}

pub async fn add_ban(State(state): State<AppState>, admin: Admin, Json(ban): Json<NewBan>) -> Result<StatusCode, ApiError> {
    let kind: BanKind = ban.kind.parse().map_err(|e: anyhow::Error| ApiError::bad_request(e.to_string()))?;
    let target = Target::parse(kind, &ban.value).map_err(|e| ApiError::bad_request(e.to_string()))?;
    let reason = moderation::reason(ban.reason.as_deref()).map_err(|e| ApiError::bad_request(e.to_string()))?;
    state.ctx.ban(target, reason, &admin.0).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn remove_ban(
    State(state): State<AppState>,
    admin: Admin,
    Path((kind, value)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let kind: BanKind = kind.parse().map_err(|e: anyhow::Error| ApiError::bad_request(e.to_string()))?;
    let target = Target::parse(kind, &value).map_err(|e| ApiError::bad_request(e.to_string()))?;
    if state.ctx.unban(target, &admin.0).await? {
        Ok(StatusCode::NO_CONTENT.into_response())
    } else {
        Err(ApiError::not_found("no such ban"))
    }
}

#[derive(Deserialize)]
pub struct AuditParams {
    before: Option<i64>,
    limit: Option<u32>,
}

pub async fn audit(State(state): State<AppState>, _admin: Admin, Query(p): Query<AuditParams>) -> Result<Json<Value>, ApiError> {
    let entries = state.ctx.store.audit_log(p.before, p.limit.unwrap_or(100)).await?;
    let entries: Vec<Value> = entries
        .iter()
        .map(|e| {
            json!({
                "id": e.id,
                "at": e.at.as_secs(),
                "admin": e.admin,
                "action": e.action,
                "target": e.target,
                "details": e.details,
            })
        })
        .collect();
    Ok(Json(json!({ "entries": entries })))
}
