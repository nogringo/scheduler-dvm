use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};

/// Runtime settings, stored in SQLite and editable from the admin.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub max_horizon_secs: u64,
    pub past_grace_secs: u64,
    pub max_target_relays: usize,
    /// Jobs a requester can have waiting for publication. 0 disables the limit.
    pub max_pending_jobs: u64,
    /// Job requests a requester can send per minute, in bursts up to this number. 0 disables the limit.
    pub requests_per_minute: u32,
    /// Target relays resolving to private, loopback or link-local addresses are refused unless set (SSRF).
    pub allow_private_relays: bool,
    /// 0 publishes overdue jobs whatever their lateness.
    pub max_lateness_secs: u64,
    pub prewarm_secs: u64,
    pub publish_concurrency: usize,
    pub connect_timeout_ms: u64,
    pub attempt_timeout_ms: u64,
    pub retry_delays_ms: Vec<u64>,
    pub idle_connection_secs: u64,
    /// How long finished jobs (published, failed, cancelled) are kept. 0 keeps them forever.
    pub retention_secs: u64,
    /// Public relays listened to as a fallback inbox.
    pub intake_relays: Vec<String>,
    /// Where the kinds 0, 10002 and 31990 are published.
    pub announce_relays: Vec<String>,
    /// Overlap when resuming an intake subscription, against clock skew and slow propagation.
    pub intake_margin_secs: u64,
    /// How far back negentropy reconciles with each intake relay.
    pub intake_lookback_secs: u64,
    pub negentropy_interval_secs: u64,
    pub announce_interval_secs: u64,
    pub profile: Profile,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Profile {
    pub name: String,
    pub about: String,
    pub picture: Option<String>,
}

impl Profile {
    /// The configured picture, else the one the DVM serves itself.
    pub fn picture_url(&self, http_base: &str) -> String {
        self.picture.clone().unwrap_or_else(|| format!("{http_base}{}", crate::http::PICTURE_PATH))
    }
}

impl Default for Profile {
    fn default() -> Self {
        Self {
            name: "Scheduler DVM".into(),
            about: "Publishes signed Nostr events at a scheduled time (kind 5905).".into(),
            picture: None,
        }
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            max_horizon_secs: 365 * 24 * 3600,
            past_grace_secs: 60,
            max_target_relays: 20,
            max_pending_jobs: 1_000,
            requests_per_minute: 60,
            allow_private_relays: false,
            max_lateness_secs: 3600,
            prewarm_secs: 15,
            publish_concurrency: 64,
            connect_timeout_ms: 5_000,
            attempt_timeout_ms: 10_000,
            retry_delays_ms: vec![10_000, 60_000, 300_000, 1_800_000, 7_200_000],
            idle_connection_secs: 300,
            retention_secs: 30 * 24 * 3600,
            intake_relays: default_relays(),
            announce_relays: default_relays(),
            intake_margin_secs: 600,
            intake_lookback_secs: 7 * 24 * 3600,
            negentropy_interval_secs: 900,
            announce_interval_secs: 24 * 3600,
            profile: Profile::default(),
        }
    }
}

impl Settings {
    /// What applies until the admin saves settings.
    pub fn initial(unlisted: bool) -> Self {
        let settings = Self::default();
        if !unlisted {
            return settings;
        }
        Self { intake_relays: vec![], announce_relays: vec![], ..settings }
    }
}

fn default_relays() -> Vec<String> {
    vec!["wss://relay.primal.net".into(), "wss://relay.ditto.pub".into()]
}

#[derive(Clone, Default)]
pub struct SharedSettings(Arc<RwLock<Settings>>);

impl SharedSettings {
    pub fn new(settings: Settings) -> Self {
        Self(Arc::new(RwLock::new(settings)))
    }

    pub fn get(&self) -> Settings {
        self.0.read().unwrap().clone()
    }

    pub fn set(&self, settings: Settings) {
        *self.0.write().unwrap() = settings;
    }
}
