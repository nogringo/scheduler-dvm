use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use nostr::prelude::*;
use nostr_database::{DatabaseEventStatus, NostrDatabase};
use nostr_sdk::local_relay::{WritePolicy, WritePolicyResult};

use crate::clock::SharedClock;
use crate::feedback::{Feedback, Status};
use crate::health::Health;
use crate::host::Admit;
use crate::jobs::{self, Rejection};
use crate::limits::{ErrorFeedbackLimiter, RateLimiter};
use crate::metrics::Metrics;
use crate::moderation::Bans;
use crate::settings::SharedSettings;
use crate::store::Store;

/// Decides what the inbox relay stores. A 5905 is fully validated here, so `OK true`
/// is only sent for a job that will run.
#[derive(Clone)]
pub struct SchedulerWritePolicy {
    pub keys: Keys,
    pub events: Arc<dyn NostrDatabase>,
    pub store: Store,
    pub clock: SharedClock,
    pub settings: SharedSettings,
    pub feedback: Feedback,
    pub bans: Bans,
    pub requests: Arc<RateLimiter>,
    pub errors: Arc<ErrorFeedbackLimiter>,
    pub metrics: Arc<Metrics>,
    pub health: Arc<Health>,
    pub admit: Option<Arc<Admit>>,
}

impl std::fmt::Debug for SchedulerWritePolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SchedulerWritePolicy")
    }
}

impl SchedulerWritePolicy {
    /// `source` is the intake relay the event came from, where an `error` 7000 must go too.
    pub async fn check(&self, event: &Event, source: Option<&RelayUrl>) -> Result<(), Rejection> {
        if self.bans.pubkey(&event.pubkey) || self.bans.event(&event.id) {
            return Err(Rejection::blocked("banned from this DVM"));
        }
        if jobs::is_job_request(event) {
            self.check_job(event, source).await
        } else if event.kind == Kind::EventDeletion {
            self.check_deletion(event).await
        } else {
            Err(Rejection::blocked("this relay only accepts kind 5905 jobs and their kind 5 cancellations"))
        }
    }

    async fn check_job(&self, event: &Event, source: Option<&RelayUrl>) -> Result<(), Rejection> {
        if !jobs::addressed_to(event, &self.keys.public_key()) {
            return Err(Rejection::blocked("job is not addressed to this DVM"));
        }
        // The relay checks duplicates only after this policy: answer them before decrypting.
        match self.events.check_id(&event.id).await {
            Ok(DatabaseEventStatus::Saved) => return Ok(()),
            Ok(DatabaseEventStatus::Deleted) => return Err(Rejection::blocked("this job was cancelled")),
            _ => {}
        }
        let result = self.check_new_job(event, source).await;
        self.metrics.job_received(source, &result);
        // Intake events can be days old; inbox requests are signed right before they are sent.
        if source.is_none() && result.is_ok() {
            self.health.record_skew(self.clock.now().as_secs() as i64 - event.created_at.as_secs() as i64);
        }
        result
    }

    async fn check_new_job(&self, event: &Event, source: Option<&RelayUrl>) -> Result<(), Rejection> {
        let settings = self.settings.get();
        let per_minute = settings.requests_per_minute;
        if !self.requests.allow(&event.pubkey, per_minute, self.clock.now_ms()) {
            return Err(Rejection::rate_limited(format!("at most {per_minute} job requests per minute")));
        }
        let job = jobs::parse(&self.keys, event).map_err(|r| self.with_feedback(event, r, source))?;
        jobs::check_limits(&job, self.clock.now(), &settings).map_err(|r| self.with_feedback(event, r, source))?;
        // No feedback: it would land on the existing job's status.
        if self.store.job_id_taken(&job.requester, &job.job_id).await.map_err(internal)? {
            return Err(Rejection::invalid("job_id already used"));
        }
        let max = settings.max_pending_jobs;
        if max > 0 && self.store.pending_jobs(&job.requester).await.map_err(internal)? >= max {
            let rejection = Rejection::blocked(format!("too many pending jobs, at most {max} per requester"));
            return Err(self.with_feedback(event, rejection.for_job(Some(&job.job_id)), source));
        }
        Ok(())
    }

    async fn check_deletion(&self, event: &Event) -> Result<(), Rejection> {
        if !jobs::addressed_to(event, &self.keys.public_key()) {
            return Err(Rejection::blocked("deletion is not addressed to this DVM"));
        }
        if !event.tags.iter().any(|t| t.kind() == "k" && t.content() == Some("5905")) {
            return Err(Rejection::invalid("missing k tag with value 5905"));
        }
        if event.tags.event_ids().next().is_none() {
            return Err(Rejection::invalid("missing e tag"));
        }
        for id in event.tags.event_ids() {
            if let Ok(Some(target)) = self.events.event_by_id(&id).await
                && target.pubkey != event.pubkey {
                    return Err(Rejection::blocked("only the requester can cancel a job"));
                }
        }
        Ok(())
    }

    /// Clients that only watch 7000 events learn about the rejection too.
    fn with_feedback(&self, event: &Event, rejection: Rejection, source: Option<&RelayUrl>) -> Rejection {
        if let Some(job_id) = &rejection.job_id
            && self.errors.allow(&event.pubkey, self.clock.now_ms())
        {
            let text = format!("{}: {}", rejection.prefix, rejection.message);
            self.feedback.send_via(source.cloned(), event.pubkey, job_id, Status::Error, Some(text));
        }
        rejection
    }
}

impl WritePolicy for SchedulerWritePolicy {
    fn admit_event<'a>(
        &'a self,
        event: &'a Event,
        addr: &'a SocketAddr,
        _public_key: Option<&'a PublicKey>,
    ) -> Pin<Box<dyn Future<Output = WritePolicyResult> + Send + 'a>> {
        Box::pin(async move {
            if self.bans.ip(&addr.ip()) {
                return WritePolicyResult::reject(MachineReadablePrefix::Blocked, "banned from this DVM");
            }
            let admitted = self.admit.as_ref().map_or(Ok(()), |admit| admit(event, addr.ip()));
            let result = match admitted {
                Ok(()) => self.check(event, None).await,
                refused => refused,
            };
            match result {
                Ok(()) => WritePolicyResult::Accept,
                Err(rejection) => WritePolicyResult::reject(rejection.prefix, rejection.message),
            }
        })
    }
}

fn internal(e: anyhow::Error) -> Rejection {
    tracing::error!("cannot check a job request: {e:#}");
    Rejection { prefix: MachineReadablePrefix::Error, message: "internal error".into(), job_id: None }
}
