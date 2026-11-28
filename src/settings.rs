use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};

/// Runtime settings, stored in SQLite and editable from the admin.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub max_horizon_secs: u64,
    pub past_grace_secs: u64,
    pub max_target_relays: usize,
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
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            max_horizon_secs: 365 * 24 * 3600,
            past_grace_secs: 60,
            max_target_relays: 20,
            allow_private_relays: false,
            max_lateness_secs: 3600,
            prewarm_secs: 15,
            publish_concurrency: 64,
            connect_timeout_ms: 5_000,
            attempt_timeout_ms: 10_000,
            retry_delays_ms: vec![10_000, 60_000, 300_000, 1_800_000, 7_200_000],
            idle_connection_secs: 300,
        }
    }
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
}
