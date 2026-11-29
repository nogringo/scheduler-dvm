mod pool;
mod proxy;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use nostr::prelude::*;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub use self::pool::Pool;
pub use self::proxy::Proxy;
use crate::clock::SharedClock;
use crate::feedback::{Feedback, Status};
use crate::jobs::Job;
use crate::metrics::Metrics;
use crate::settings::SharedSettings;
use crate::store::Store;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Accepted(String),
    Rejected(String),
    Unreachable(String),
    Timeout,
}

impl Outcome {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Accepted(_) => "accepted",
            Self::Rejected(_) if self.is_accepted() => "accepted",
            Self::Rejected(_) => "rejected",
            Self::Unreachable(_) => "unreachable",
            Self::Timeout => "timeout",
        }
    }

    pub fn message(&self) -> Option<&str> {
        match self {
            Self::Accepted(m) | Self::Rejected(m) | Self::Unreachable(m) => Some(m).filter(|m| !m.is_empty()).map(|m| m.as_str()),
            Self::Timeout => None,
        }
    }

    pub fn is_accepted(&self) -> bool {
        match self {
            Self::Accepted(_) => true,
            Self::Rejected(m) => matches!(MachineReadablePrefix::parse(m), Some(MachineReadablePrefix::Duplicate)),
            _ => false,
        }
    }

    /// A relay that refused the event on purpose is not asked again. The pool already
    /// answered `auth-required:` with NIP-42, so one that gets here is final too.
    pub fn is_retryable(&self) -> bool {
        if self.is_accepted() {
            return false;
        }
        match self {
            Self::Rejected(m) => matches!(
                MachineReadablePrefix::parse(m),
                None | Some(MachineReadablePrefix::RateLimited | MachineReadablePrefix::Error | MachineReadablePrefix::Custom(_))
            ),
            _ => true,
        }
    }

    fn reason(&self) -> String {
        match self {
            Self::Timeout => "timeout".into(),
            other => other.message().unwrap_or(other.label()).to_string(),
        }
    }
}

pub struct Publisher {
    pool: Arc<Pool>,
    store: Store,
    feedback: Feedback,
    clock: SharedClock,
    settings: SharedSettings,
    metrics: Arc<Metrics>,
    permits: Arc<Semaphore>,
}

impl Publisher {
    pub fn new(
        pool: Arc<Pool>,
        store: Store,
        feedback: Feedback,
        clock: SharedClock,
        settings: SharedSettings,
        metrics: Arc<Metrics>,
    ) -> Arc<Self> {
        let permits = Arc::new(Semaphore::new(settings.get().publish_concurrency.max(1)));
        Arc::new(Self { pool, store, feedback, clock, settings, metrics, permits })
    }

    pub fn prewarm(&self, relays: &[RelayUrl]) {
        for url in relays {
            self.pool.prewarm(url);
        }
    }

    /// Bounds how many jobs run their first round at once (jobs pile up on round times).
    pub async fn permit(&self) -> OwnedSemaphorePermit {
        self.permits.clone().acquire_owned().await.expect("semaphore never closes")
    }

    /// Publishes a job the caller already claimed (`publishing`).
    pub fn spawn(self: &Arc<Self>, job: Job, permit: OwnedSemaphorePermit) {
        let this = self.clone();
        tokio::spawn(async move {
            if let Err(e) = this.run(job, permit).await {
                tracing::error!("publication failed: {e:#}");
            }
        });
    }

    async fn run(&self, job: Job, permit: OwnedSemaphorePermit) -> anyhow::Result<()> {
        let total = job.relays.len();
        let mut accepted = 0;
        let mut reasons: BTreeMap<RelayUrl, String> = BTreeMap::new();
        let mut pending: Vec<RelayUrl> = Vec::new();

        let first = self.round(&job, &job.relays, 1).await?;
        drop(permit);
        tally(first, &mut accepted, &mut pending, &mut reasons);

        let mut published = false;
        if accepted > 0 {
            published = self.published(&job, accepted, total).await?;
        }

        let delays = self.settings.get().retry_delays_ms;
        for (i, delay) in delays.iter().enumerate() {
            if pending.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(*delay)).await;
            let relays = std::mem::take(&mut pending);
            let results = self.round(&job, &relays, i as u32 + 2).await?;
            tally(results, &mut accepted, &mut pending, &mut reasons);
            if !published && accepted > 0 {
                published = self.published(&job, accepted, total).await?;
            }
        }

        if accepted == 0 {
            let summary = reasons.iter().map(|(url, why)| format!("{url}: {why}")).collect::<Vec<_>>().join("; ");
            let error = format!("no relay accepted the event ({summary})");
            if self.store.mark_failed(&job.request_id, crate::store::JobState::Publishing, &error, self.clock.now()).await? {
                tracing::info!("failed {}: {error}", job.summary());
                self.feedback.send(Some(job.request_id), job.requester, &job.job_id, Status::Failed, Some(error));
            }
        }
        Ok(())
    }

    async fn round(&self, job: &Job, relays: &[RelayUrl], attempt: u32) -> anyhow::Result<Vec<(RelayUrl, Outcome)>> {
        let attempts = relays.iter().map(|url| async move {
            let started = Instant::now();
            let outcome = self.pool.publish(url, &job.event).await;
            (url.clone(), outcome, started.elapsed().as_millis() as u64)
        });
        let results = join_all(attempts).await;
        let now = self.clock.now();
        let mut out = Vec::with_capacity(results.len());
        for (url, outcome, latency) in results {
            self.metrics.relay_publish(&url, outcome.label());
            self.store
                .record_delivery(&job.request_id, &url, attempt, outcome.label(), outcome.message(), Some(latency), now)
                .await?;
            out.push((url, outcome));
        }
        Ok(out)
    }

    async fn published(&self, job: &Job, accepted: usize, total: usize) -> anyhow::Result<bool> {
        let now_ms = self.clock.now_ms();
        let changed = self.store.mark_published(&job.request_id, now_ms).await?;
        if changed {
            self.metrics.publish_lateness(now_ms as i64 - job.schedule_at.as_secs() as i64 * 1000);
            tracing::info!("published {} ({accepted}/{total} relays)", job.summary());
            let text = published_message(accepted, total);
            self.feedback.send(Some(job.request_id), job.requester, &job.job_id, Status::Published, Some(text));
        }
        Ok(changed)
    }
}

pub fn published_message(accepted: usize, total: usize) -> String {
    format!("accepted by {accepted}/{total} relays")
}

fn tally(
    results: Vec<(RelayUrl, Outcome)>,
    accepted: &mut usize,
    pending: &mut Vec<RelayUrl>,
    reasons: &mut BTreeMap<RelayUrl, String>,
) {
    for (url, outcome) in results {
        if outcome.is_accepted() {
            *accepted += 1;
            reasons.remove(&url);
        } else {
            reasons.insert(url.clone(), outcome.reason());
            if outcome.is_retryable() {
                pending.push(url);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Outcome;

    #[test]
    fn classifies_relay_answers() {
        let cases = [
            (Outcome::Accepted(String::new()), true, false),
            (Outcome::Accepted("duplicate: have it".into()), true, false),
            (Outcome::Rejected("duplicate: have it".into()), true, false),
            (Outcome::Rejected("blocked: no".into()), false, false),
            (Outcome::Rejected("invalid: bad".into()), false, false),
            (Outcome::Rejected("auth-required: who are you".into()), false, false),
            (Outcome::Rejected("restricted: members only".into()), false, false),
            (Outcome::Rejected("pow: difficulty 20".into()), false, false),
            (Outcome::Rejected("rate-limited: slow down".into()), false, true),
            (Outcome::Rejected("error: database".into()), false, true),
            (Outcome::Rejected("something odd".into()), false, true),
            (Outcome::Unreachable("refused".into()), false, true),
            (Outcome::Timeout, false, true),
        ];
        for (outcome, accepted, retry) in cases {
            assert_eq!(outcome.is_accepted(), accepted, "{outcome:?}");
            assert_eq!(outcome.is_retryable(), retry, "{outcome:?}");
        }
    }
}
