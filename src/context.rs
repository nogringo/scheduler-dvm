use std::sync::Arc;

use axum::http::Uri;
use nostr::prelude::*;
use nostr_database::NostrDatabase;
use serde_json::Value;
use tokio::sync::Notify;

use crate::admin::ApiError;
use crate::admin::nip98::ReplayGuard;
use crate::announce::intake_relays;
use crate::clock::SharedClock;
use crate::config::AdminConfig;
use crate::feedback::Feedback;
use crate::health::{Health, SCHEDULER_STALL};
use crate::intake::IntakeSupervisor;
use crate::jobs::{self, Job};
use crate::lifecycle::{self, CancelOrigin};
use crate::metrics::Metrics;
use crate::moderation::{Bans, Target};
use crate::publisher::Publisher;
use crate::settings::{Settings, SharedSettings};
use crate::store::{JobQuery, JobState, Store};

/// Everything the admin API and NIP-86 act on.
pub struct Context {
    pub keys: Keys,
    pub public_url: RelayUrl,
    /// `https://host/path` for a `wss://host/path` public url: what NIP-98 `u` tags must start with.
    pub http_base: String,
    pub admins: Vec<PublicKey>,
    pub admin: AdminConfig,
    pub trust_proxy_headers: bool,
    pub metrics_token: Option<String>,
    pub started_at: Timestamp,
    pub store: Store,
    pub events: Arc<dyn NostrDatabase>,
    pub settings: SharedSettings,
    pub bans: Bans,
    pub feedback: Feedback,
    pub publisher: Arc<Publisher>,
    pub intake: IntakeSupervisor,
    pub announce: Arc<Notify>,
    pub clock: SharedClock,
    pub replay: ReplayGuard,
    pub metrics: Arc<Metrics>,
    pub health: Arc<Health>,
}

impl Context {
    pub fn nprofile(&self) -> String {
        nprofile(self.keys.public_key(), self.public_url.clone())
    }

    /// What has to work for jobs to go out, with the error of what does not.
    pub async fn checks(&self) -> [(&'static str, Result<(), String>); 3] {
        let state_store = sqlx::query("SELECT 1").execute(self.store.pool()).await.map(|_| ()).map_err(|e| e.to_string());
        let event_store =
            self.events.check_id(&EventId::from_byte_array([0; 32])).await.map(|_| ()).map_err(|e| e.to_string());
        let since = self.health.since_heartbeat();
        let scheduler = if since > SCHEDULER_STALL { Err(format!("no heartbeat for {} s", since.as_secs())) } else { Ok(()) };
        [("state_store", state_store), ("event_store", event_store), ("scheduler", scheduler)]
    }
}

/// The DVM's address with its own relay, so a client finds it even when it is announced nowhere.
pub fn nprofile(dvm: PublicKey, public_url: RelayUrl) -> String {
    Nip19Profile::new(dvm, [public_url]).to_bech32().unwrap_or_default()
}

/// Settings that only take effect after a restart.
const RESTART_REQUIRED: [&str; 1] = ["publish_concurrency"];

pub fn http_base(public_url: &str) -> anyhow::Result<String> {
    let uri: Uri = public_url.parse()?;
    let scheme = match uri.scheme_str() {
        Some("wss") => "https",
        Some("ws") => "http",
        other => anyhow::bail!("unsupported public_url scheme: {other:?}"),
    };
    let authority = uri.authority().ok_or_else(|| anyhow::anyhow!("public_url has no host"))?;
    Ok(format!("{scheme}://{authority}{}", uri.path().trim_end_matches('/')))
}

pub fn validate(settings: &Settings) -> Result<(), String> {
    for url in settings.intake_relays.iter().chain(&settings.announce_relays) {
        RelayUrl::parse(url).map_err(|_| format!("invalid relay url: {url}"))?;
    }
    let name = settings.profile.name.trim();
    if name.is_empty() || name.chars().count() > 100 {
        return Err("profile name must have 1 to 100 characters".into());
    }
    if settings.profile.about.chars().count() > 2000 {
        return Err("profile about is longer than 2000 characters".into());
    }
    if let Some(picture) = &settings.profile.picture
        && !(picture.starts_with("https://") || picture.starts_with("http://")) {
            return Err("profile picture must be an http(s) url".into());
        }
    if settings.publish_concurrency == 0 {
        return Err("publish_concurrency must be at least 1".into());
    }
    if settings.max_target_relays == 0 {
        return Err("max_target_relays must be at least 1".into());
    }
    if settings.retry_delays_ms.iter().any(|d| *d > 24 * 3600 * 1000) {
        return Err("a retry delay cannot exceed 24 hours".into());
    }
    if settings.attempt_timeout_ms < 100 || settings.connect_timeout_ms < 100 {
        return Err("timeouts must be at least 100 ms".into());
    }
    // Background retries must be over, and a purged request sent again must be refused as past.
    if settings.retention_secs != 0 && settings.retention_secs < 24 * 3600 {
        return Err("retention must be 0 (keep forever) or at least 1 day".into());
    }
    if settings.retention_secs != 0 && settings.past_grace_secs >= settings.retention_secs {
        return Err("the accepted delay for a past time must be shorter than the retention".into());
    }
    Ok(())
}

impl Context {
    pub fn is_admin(&self, pubkey: &PublicKey) -> bool {
        self.admins.contains(pubkey)
    }

    pub async fn audit(&self, admin: &PublicKey, action: &str, target: Option<&str>, details: Option<&str>) {
        if let Err(e) = self.store.audit(admin, action, target, details, self.clock.now()).await {
            tracing::error!("cannot write the audit log: {e:#}");
        }
    }

    /// Merges top-level keys into the current settings, then applies what can change live.
    pub async fn update_settings(&self, changes: Value, admin: &PublicKey) -> Result<(Settings, Vec<String>), ApiError> {
        let Value::Object(changes) = changes else {
            return Err(ApiError::bad_request("settings must be a JSON object"));
        };
        let old = self.settings.get();
        let Value::Object(mut merged) = serde_json::to_value(&old).map_err(anyhow::Error::from)? else {
            unreachable!("settings serialize to an object");
        };
        for (key, value) in changes {
            if !merged.contains_key(&key) {
                return Err(ApiError::bad_request(format!("unknown setting: {key}")));
            }
            merged.insert(key, value);
        }
        let new: Settings = serde_json::from_value(Value::Object(merged.clone()))
            .map_err(|e| ApiError::bad_request(format!("invalid settings: {e}")))?;
        validate(&new).map_err(ApiError::bad_request)?;

        let Value::Object(before) = serde_json::to_value(&old).map_err(anyhow::Error::from)? else { unreachable!() };
        let changed: Vec<String> =
            merged.iter().filter(|(k, v)| before.get(*k) != Some(*v)).map(|(k, _)| k.clone()).collect();
        if changed.is_empty() {
            return Ok((new, vec![]));
        }

        self.store.save_settings(&new).await?;
        self.settings.set(new.clone());
        if old.intake_relays != new.intake_relays {
            self.intake.sync(&intake_relays(&new, &self.public_url));
        }
        if old.profile != new.profile || old.intake_relays != new.intake_relays || old.announce_relays != new.announce_relays {
            self.announce.notify_one();
        }
        self.audit(admin, "settings", None, Some(&changed.join(", "))).await;
        let restart = changed.iter().filter(|k| RESTART_REQUIRED.contains(&k.as_str())).cloned().collect();
        Ok((new, restart))
    }

    pub async fn ban(&self, target: Target, reason: Option<String>, admin: &PublicKey) -> anyhow::Result<()> {
        let now = self.clock.now();
        self.store.add_ban(target.kind(), &target.value(), reason.as_deref(), now).await?;
        self.bans.insert(target);
        let mut cancelled = 0;
        match target {
            Target::Pubkey(pubkey) => {
                let query = JobQuery { state: Some(JobState::Scheduled), requester: Some(pubkey), limit: 500, ..Default::default() };
                loop {
                    let jobs = self.store.list_jobs(&query).await?;
                    if jobs.is_empty() {
                        break;
                    }
                    for job in jobs {
                        if self.cancel(&job.request_id).await? {
                            cancelled += 1;
                        }
                    }
                }
            }
            Target::Event(id) => {
                if self.cancel(&id).await? {
                    cancelled += 1;
                }
                self.events.delete(Filter::new().id(id)).await?;
            }
            Target::Ip(_) => {}
        }
        let mut details = reason.unwrap_or_default();
        if cancelled > 0 {
            details = format!("{details} ({cancelled} job(s) cancelled)").trim().to_string();
        }
        let target_text = format!("{}:{}", target.kind().as_str(), target.value());
        self.audit(admin, "ban", Some(&target_text), Some(&details).filter(|d| !d.is_empty()).map(|d| d.as_str())).await;
        Ok(())
    }

    pub async fn unban(&self, target: Target, admin: &PublicKey) -> anyhow::Result<bool> {
        let removed = self.store.remove_ban(target.kind(), &target.value()).await?;
        self.bans.remove(target);
        if removed {
            let target_text = format!("{}:{}", target.kind().as_str(), target.value());
            self.audit(admin, "unban", Some(&target_text), None).await;
        }
        Ok(removed)
    }

    async fn cancel(&self, request_id: &EventId) -> anyhow::Result<bool> {
        lifecycle::cancel(&self.store, &self.feedback, request_id, self.clock.now(), CancelOrigin::Operator).await
    }

    pub async fn operator_cancel(&self, request_id: &EventId, admin: &PublicKey) -> anyhow::Result<bool> {
        let cancelled = self.cancel(request_id).await?;
        if cancelled {
            self.audit(admin, "cancel", Some(&request_id.to_hex()), None).await;
        }
        Ok(cancelled)
    }

    async fn stored_job(&self, request_id: &EventId) -> anyhow::Result<Option<Job>> {
        let Some(request) = self.events.event_by_id(request_id).await? else {
            return Ok(None);
        };
        Ok(jobs::parse(&self.keys, &request).ok())
    }

    pub async fn retry(&self, request_id: &EventId, admin: &PublicKey) -> Result<(), ApiError> {
        let job = self
            .stored_job(request_id)
            .await?
            .ok_or_else(|| ApiError::conflict("the request is no longer stored"))?;
        if !self.store.retry(request_id, self.clock.now()).await? {
            return Err(ApiError::conflict("only failed jobs can be retried"));
        }
        let permit = self.publisher.permit().await;
        self.publisher.spawn(job, permit);
        self.audit(admin, "retry", Some(&request_id.to_hex()), None).await;
        Ok(())
    }

    /// The only way the admin sees what a job will publish. Audited.
    pub async fn reveal(&self, request_id: &EventId, admin: &PublicKey) -> Result<Event, ApiError> {
        if !self.admin.allow_content_reveal {
            return Err(ApiError::forbidden("content reveal is disabled in the configuration"));
        }
        let job = self.stored_job(request_id).await?.ok_or_else(|| ApiError::not_found("no stored request with this id"))?;
        self.audit(admin, "reveal", Some(&request_id.to_hex()), None).await;
        Ok(job.event)
    }
}
