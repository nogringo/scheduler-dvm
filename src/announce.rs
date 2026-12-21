use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use nostr::prelude::*;
use nostr_database::NostrDatabase;
use nostr_sdk::local_relay::LocalRelay;
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::clock::SharedClock;
use crate::jobs::JOB_REQUEST;
use crate::publisher::Pool;
use crate::settings::{Profile, Settings, SharedSettings};

pub const HANDLER_ID: &str = "scheduler-dvm";

/// Publishes the DVM's profile (0), inbox relays (10002) and NIP-89 handler (31990).
pub struct Announcer {
    pub keys: Keys,
    pub public_url: RelayUrl,
    pub relay: LocalRelay,
    pub events: Arc<dyn NostrDatabase>,
    pub pool: Arc<Pool>,
    pub clock: SharedClock,
    pub settings: SharedSettings,
    /// Notified when the profile or the relay lists change.
    pub trigger: Arc<Notify>,
}

impl Announcer {
    pub async fn run(self) {
        loop {
            self.announce().await;
            let every = self.settings.get().announce_interval_secs.max(60);
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(every)) => {}
                _ = self.trigger.notified() => {}
            }
        }
    }

    /// Replaceable events: one with the same created_at as the stored one loses the tie.
    async fn next_created_at(&self) -> Timestamp {
        let now = self.clock.now();
        let filter = Filter::new()
            .author(self.keys.public_key())
            .kinds([Kind::Metadata, Kind::RelayList, Kind::from(31990)]);
        let latest = match self.events.query(filter).await {
            Ok(events) => events.iter().map(|e| e.created_at.as_secs()).max(),
            Err(_) => None,
        };
        match latest {
            Some(latest) if latest >= now.as_secs() => Timestamp::from_secs(latest + 1),
            _ => now,
        }
    }

    pub async fn announce(&self) {
        let settings = self.settings.get();
        let created_at = self.next_created_at().await;
        let events = match build(&self.keys, &self.public_url, &settings, created_at) {
            Ok(events) => events,
            Err(e) => {
                tracing::error!("cannot build the announcements: {e:#}");
                return;
            }
        };
        for event in &events {
            if let Err(e) = self.relay.add_event(event.clone()).await {
                tracing::error!("cannot store announcement kind {}: {e}", event.kind.as_u16());
            }
        }
        let relays = parse_relays(&settings.announce_relays);
        let sends = relays.iter().flat_map(|url| {
            events.iter().map(move |event| async move { (url, event.kind, self.pool.publish(url, event).await) })
        });
        for (url, kind, outcome) in join_all(sends).await {
            if !outcome.is_accepted() {
                tracing::warn!("{url} did not accept announcement kind {}: {outcome:?}", kind.as_u16());
            }
        }
    }
}

fn parse_relays(urls: &[String]) -> Vec<RelayUrl> {
    urls.iter()
        .filter_map(|url| match RelayUrl::parse(url) {
            Ok(url) => Some(url),
            Err(_) => {
                tracing::warn!("ignoring invalid relay url {url}");
                None
            }
        })
        .collect()
}

/// The relays listened to and named in the kind 10002, besides the DVM's own.
pub fn intake_relays(settings: &Settings, own: &RelayUrl) -> Vec<RelayUrl> {
    let mut urls = parse_relays(&settings.intake_relays);
    urls.retain(|url| url != own);
    urls
}

fn metadata(profile: &Profile, http_base: &str) -> Value {
    json!({ "name": profile.name, "about": profile.about, "picture": profile.picture_url(http_base), "bot": true })
}

pub fn build(keys: &Keys, public_url: &RelayUrl, settings: &Settings, now: Timestamp) -> anyhow::Result<Vec<Event>> {
    let http_base = crate::context::http_base(public_url.as_str())?;
    let content = metadata(&settings.profile, &http_base).to_string();
    let profile = EventBuilder::new(Kind::Metadata, content.clone()).custom_created_at(now).finalize(keys)?;

    // The DVM's own relay first and unmarked (read and write), then the others it reads.
    let mut relay_tags = vec![Tag::parse(["r", public_url.as_str()])?];
    for url in intake_relays(settings, public_url) {
        relay_tags.push(Tag::parse(["r", url.as_str(), "read"])?);
    }
    let relays = EventBuilder::new(Kind::RelayList, "").tags(relay_tags).custom_created_at(now).finalize(keys)?;

    let handler = EventBuilder::new(Kind::from(31990), content)
        .tags([
            Tag::parse(["d", HANDLER_ID])?,
            Tag::parse(["k", &JOB_REQUEST.to_string()])?,
            Tag::parse(["t", "scheduler"])?,
        ])
        .custom_created_at(now)
        .finalize(keys)?;

    Ok(vec![profile, relays, handler])
}
