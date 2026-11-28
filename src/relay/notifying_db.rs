use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use nostr::prelude::*;
use nostr_database::error::Error as DatabaseError;
use nostr_database::{DatabaseEventStatus, Features, NostrDatabase, SaveEventStatus};
use tokio::sync::Notify;

use crate::clock::SharedClock;
use crate::feedback::{Feedback, Status};
use crate::jobs;
use crate::lifecycle::{self, CancelOrigin};
use crate::store::{InsertOutcome, Store};

/// The intake relay each request in flight came from. Requests absent from it came to the inbox.
pub type Sources = Arc<Mutex<HashMap<EventId, RelayUrl>>>;

/// Wraps the event store so job state follows each successful save, before the relay
/// answers `OK`. If the process dies in between, boot reconciliation catches up.
pub struct NotifyingDb {
    pub inner: Arc<dyn NostrDatabase>,
    pub keys: Keys,
    pub store: Store,
    pub feedback: Feedback,
    pub clock: SharedClock,
    pub wake: Arc<Notify>,
    pub sources: Sources,
}

impl std::fmt::Debug for NotifyingDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NotifyingDb")
    }
}

impl NotifyingDb {
    async fn after_save(&self, event: &Event) -> anyhow::Result<()> {
        if jobs::is_job_request(event) {
            let job = match jobs::parse(&self.keys, event) {
                Ok(job) => job,
                Err(r) => {
                    tracing::warn!("stored an unreadable request {}: {}", event.id, r.message);
                    return Ok(());
                }
            };
            let source = self.sources.lock().unwrap().remove(&event.id);
            let source = source.as_ref().map_or("inbox", RelayUrl::as_str);
            match self.store.insert_job(&job, source, self.clock.now()).await? {
                InsertOutcome::Inserted => {
                    tracing::info!("scheduled {}", job.summary());
                    self.feedback.send(Some(job.request_id), job.requester, &job.job_id, Status::Scheduled, None);
                    self.wake.notify_one();
                }
                InsertOutcome::JobIdTaken => {
                    tracing::warn!("request {} reuses job_id {}", event.id, job.job_id);
                }
                InsertOutcome::AlreadyExists => {}
            }
        } else if event.kind == Kind::EventDeletion {
            for id in event.tags.event_ids() {
                lifecycle::cancel(&self.store, &self.feedback, &id, self.clock.now(), CancelOrigin::Deletion).await?;
            }
        }
        Ok(())
    }
}

impl NostrDatabase for NotifyingDb {
    fn backend(&self) -> &'static str {
        "lmdb"
    }

    fn features(&self) -> Features {
        self.inner.features()
    }

    fn save_event<'a>(
        &'a self,
        event: &'a Event,
    ) -> Pin<Box<dyn Future<Output = Result<SaveEventStatus, DatabaseError>> + Send + 'a>> {
        Box::pin(async move {
            let status = self.inner.save_event(event).await?;
            if status.is_success()
                && let Err(e) = self.after_save(event).await {
                    tracing::error!("event {} saved but its job state was not updated: {e:#}", event.id);
                }
            Ok(status)
        })
    }

    fn check_id<'a>(
        &'a self,
        event_id: &'a EventId,
    ) -> Pin<Box<dyn Future<Output = Result<DatabaseEventStatus, DatabaseError>> + Send + 'a>> {
        self.inner.check_id(event_id)
    }

    fn event_by_id<'a>(
        &'a self,
        event_id: &'a EventId,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Event>, DatabaseError>> + Send + 'a>> {
        self.inner.event_by_id(event_id)
    }

    fn count(&self, filter: Filter) -> Pin<Box<dyn Future<Output = Result<usize, DatabaseError>> + Send + '_>> {
        self.inner.count(filter)
    }

    fn query(
        &self,
        filter: Filter,
    ) -> Pin<Box<dyn Future<Output = Result<BTreeSet<Event>, DatabaseError>> + Send + '_>> {
        self.inner.query(filter)
    }

    fn negentropy_items(
        &self,
        filter: Filter,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<(EventId, Timestamp)>, DatabaseError>> + Send + '_>> {
        self.inner.negentropy_items(filter)
    }

    fn delete(&self, filter: Filter) -> Pin<Box<dyn Future<Output = Result<(), DatabaseError>> + Send + '_>> {
        self.inner.delete(filter)
    }

    fn wipe(&self) -> Pin<Box<dyn Future<Output = Result<(), DatabaseError>> + Send + '_>> {
        self.inner.wipe()
    }
}
