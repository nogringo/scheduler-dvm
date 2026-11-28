use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use nostr::prelude::*;
use nostr_database::{DatabaseEventStatus, NostrDatabase};
use nostr_sdk::local_relay::{WritePolicy, WritePolicyResult};

use crate::clock::SharedClock;
use crate::feedback::{Feedback, Status};
use crate::jobs::{self, Rejection};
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
        let job = jobs::parse(&self.keys, event).map_err(|r| self.with_feedback(event, r, source))?;
        jobs::check_limits(&job, self.clock.now(), &self.settings.get())
            .map_err(|r| self.with_feedback(event, r, source))?;
        match self.store.job_id_taken(&job.requester, &job.job_id).await {
            // No feedback: it would land on the existing job's status.
            Ok(true) => Err(Rejection::invalid("job_id already used")),
            Ok(false) => Ok(()),
            Err(e) => {
                tracing::error!("cannot check job_id: {e:#}");
                Err(Rejection { prefix: MachineReadablePrefix::Error, message: "internal error".into(), job_id: None })
            }
        }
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
        if let Some(job_id) = &rejection.job_id {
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
    ) -> Pin<Box<dyn Future<Output = WritePolicyResult> + Send + 'a>> {
        Box::pin(async move {
            if self.bans.ip(&addr.ip()) {
                return WritePolicyResult::reject(MachineReadablePrefix::Blocked, "banned from this DVM");
            }
            match self.check(event, None).await {
                Ok(()) => WritePolicyResult::Accept,
                Err(rejection) => WritePolicyResult::reject(rejection.prefix, rejection.message),
            }
        })
    }
}
