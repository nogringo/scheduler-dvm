use std::sync::Arc;
use std::time::Duration;

use nostr::nips::nip44;
use nostr::prelude::*;
use nostr_database::NostrDatabase;

use crate::clock::SharedClock;
use crate::feedback::KIND_FEEDBACK;
use crate::settings::SharedSettings;
use crate::store::{JobRow, Store};

const INTERVAL: Duration = Duration::from_secs(3600);
const BATCH: u32 = 500;
const FEEDBACK_PAGES: usize = 20;

/// Removes finished jobs from both stores once the retention period is over.
pub struct Purger {
    pub store: Store,
    pub events: Arc<dyn NostrDatabase>,
    pub keys: Keys,
    pub clock: SharedClock,
    pub settings: SharedSettings,
}

impl Purger {
    pub async fn run(self: Arc<Self>) {
        let mut tick = tokio::time::interval(INTERVAL);
        loop {
            tick.tick().await;
            match self.purge().await {
                Ok(0) => {}
                Ok(n) => tracing::info!("purged {n} finished job(s)"),
                Err(e) => tracing::error!("purge failed: {e:#}"),
            }
        }
    }

    /// Returns how many jobs were removed.
    ///
    /// A job goes once both its last state change and its `schedule_at` are older than the
    /// retention period. A copy of its request sent again later is then refused as past.
    pub async fn purge(&self) -> anyhow::Result<usize> {
        let retention = self.settings.get().retention_secs;
        if retention == 0 {
            return Ok(0);
        }
        let cutoff = Timestamp::from_secs(self.clock.now().as_secs().saturating_sub(retention));
        let mut purged = 0;
        loop {
            let rows = self.store.purgeable(cutoff, BATCH).await?;
            let mut removed = 0;
            for row in &rows {
                if self.purge_job(row).await? {
                    removed += 1;
                }
            }
            purged += removed;
            if rows.len() < BATCH as usize || removed == 0 {
                break;
            }
        }
        // The deletion marks they left behind stay, so a cancelled request still cannot come back.
        self.events.delete(Filter::new().kind(Kind::EventDeletion).until(cutoff)).await?;
        self.purge_orphan_feedback(cutoff).await?;
        Ok(purged)
    }

    /// Event store first: a row without its request is harmless, while a request without
    /// its row would be scheduled again by the boot reconciliation.
    async fn purge_job(&self, row: &JobRow) -> anyhow::Result<bool> {
        let feedback = self.events.query(self.feedback_filter().custom_tag(SingleLetterTag::LOWERCASE_R, &row.job_id)).await?;
        // job_id is unique per requester only: another requester's 7000s do not decrypt with this one's key.
        let ids: Vec<EventId> = feedback
            .iter()
            .filter(|e| nip44::decrypt(self.keys.secret_key(), &row.requester, &e.content).is_ok())
            .map(|e| e.id)
            .collect();
        if !ids.is_empty() {
            self.events.delete(Filter::new().ids(ids)).await?;
        }
        self.events.delete(Filter::new().id(row.request_id)).await?;
        self.store.delete_job(&row.request_id, row.state).await
    }

    /// 7000s whose job_id no job uses any more: mostly errors for refused requests.
    async fn purge_orphan_feedback(&self, cutoff: Timestamp) -> anyhow::Result<()> {
        let mut until = cutoff;
        for _ in 0..FEEDBACK_PAGES {
            let page = self.events.query(self.feedback_filter().until(until).limit(BATCH as usize)).await?;
            let mut orphans = Vec::new();
            for event in &page {
                let job_id = event.tags.iter().find(|t| t.kind() == "r").and_then(|t| t.content());
                let in_use = match job_id {
                    Some(id) => self.store.job_id_in_use(id).await?,
                    None => false,
                };
                if !in_use {
                    orphans.push(event.id);
                }
            }
            if !orphans.is_empty() {
                self.events.delete(Filter::new().ids(orphans)).await?;
            }
            let oldest = page.iter().map(|e| e.created_at.as_secs()).min().unwrap_or(0);
            if page.len() < BATCH as usize || oldest == 0 {
                break;
            }
            until = Timestamp::from_secs(oldest - 1);
        }
        Ok(())
    }

    fn feedback_filter(&self) -> Filter {
        Filter::new().kind(Kind::from(KIND_FEEDBACK)).author(self.keys.public_key())
    }
}
