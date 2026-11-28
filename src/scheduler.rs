use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use nostr::prelude::*;
use nostr_database::NostrDatabase;
use tokio::sync::Notify;

use crate::clock::SharedClock;
use crate::feedback::{Feedback, Status};
use crate::health::Health;
use crate::jobs::{self, Job};
use crate::lifecycle::{self, CancelOrigin, MISSED};
use crate::publisher::Publisher;
use crate::settings::SharedSettings;
use crate::store::{JobRow, JobState, Store};

const BATCH: u32 = 256;
const MAX_SLEEP: Duration = Duration::from_secs(60);

/// Driven by the state store: no in-memory queue to keep in sync.
pub struct Scheduler {
    pub store: Store,
    pub events: Arc<dyn NostrDatabase>,
    pub keys: Keys,
    pub clock: SharedClock,
    pub settings: SharedSettings,
    pub publisher: Arc<Publisher>,
    pub feedback: Feedback,
    pub wake: Arc<Notify>,
    pub health: Arc<Health>,
}

impl Scheduler {
    pub async fn run(self) {
        // Jobs decrypted during prewarm. Loading before the claim is what makes a
        // concurrent kind 5 either win the claim or arrive too late, never half-way.
        let mut ready: HashMap<EventId, Job> = HashMap::new();
        loop {
            self.health.beat();
            if let Err(e) = self.tick(&mut ready).await {
                tracing::error!("scheduler tick failed: {e:#}");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            let wait = self.next_wait().await.unwrap_or(Duration::from_secs(1));
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = self.wake.notified() => {}
            }
        }
    }

    async fn tick(&self, ready: &mut HashMap<EventId, Job>) -> anyhow::Result<()> {
        let settings = self.settings.get();
        loop {
            let now = self.clock.now();
            let due = self.store.due(now, BATCH).await?;
            for row in &due {
                self.health.beat();
                let job = ready.remove(&row.request_id);
                self.dispatch(row, job, now, settings.max_lateness_secs).await?;
            }
            if due.len() < BATCH as usize {
                break;
            }
        }

        let horizon = Timestamp::from_secs(self.clock.now().as_secs() + settings.prewarm_secs);
        let soon = self.store.due(horizon, BATCH).await?;
        ready.retain(|id, _| soon.iter().any(|row| &row.request_id == id));
        for row in soon {
            if ready.contains_key(&row.request_id) {
                continue;
            }
            if let Some(job) = self.load(&row).await? {
                self.publisher.prewarm(&job.relays);
                ready.insert(row.request_id, job);
            }
        }
        Ok(())
    }

    async fn dispatch(&self, row: &JobRow, job: Option<Job>, now: Timestamp, max_lateness: u64) -> anyhow::Result<()> {
        if max_lateness > 0 && now.as_secs() > row.schedule_at.as_secs() + max_lateness {
            if self.store.mark_failed(&row.request_id, JobState::Scheduled, MISSED, now).await? {
                tracing::warn!("missed request {} job {}", row.request_id.to_hex(), row.job_id);
                self.feedback.send(Some(row.request_id), row.requester, &row.job_id, Status::Failed, Some(MISSED.into()));
            }
            return Ok(());
        }
        let job = match job {
            Some(job) => job,
            None => match self.load(row).await? {
                Some(job) => job,
                None => return Ok(()),
            },
        };
        let permit = self.publisher.permit().await;
        if self.store.claim(&row.request_id, self.clock.now()).await? {
            self.publisher.spawn(job, permit);
        }
        Ok(())
    }

    async fn load(&self, row: &JobRow) -> anyhow::Result<Option<Job>> {
        let Some(request) = self.events.event_by_id(&row.request_id).await? else {
            let now = self.clock.now();
            lifecycle::cancel(&self.store, &self.feedback, &row.request_id, now, CancelOrigin::MissingRequest).await?;
            return Ok(None);
        };
        match jobs::parse(&self.keys, &request) {
            Ok(job) => Ok(Some(job)),
            Err(rejection) => {
                let error = format!("unreadable request: {}", rejection.message);
                if self.store.mark_failed(&row.request_id, JobState::Scheduled, &error, self.clock.now()).await? {
                    self.feedback.send(Some(row.request_id), row.requester, &row.job_id, Status::Failed, Some(error));
                }
                Ok(None)
            }
        }
    }

    /// Wakes for the next prewarm, or for the next due time once inside the prewarm window.
    async fn next_wait(&self) -> anyhow::Result<Duration> {
        let Some(next) = self.store.next_due().await? else {
            return Ok(MAX_SLEEP);
        };
        let now_ms = self.clock.now_ms();
        let due_ms = next.as_secs() * 1000;
        let prewarm_ms = self.settings.get().prewarm_secs * 1000;
        let target = if due_ms > now_ms + prewarm_ms { due_ms - prewarm_ms } else { due_ms };
        Ok(Duration::from_millis(target.saturating_sub(now_ms)).min(MAX_SLEEP))
    }
}
