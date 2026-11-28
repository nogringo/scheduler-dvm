use std::collections::HashMap;
use std::sync::Arc;

use nostr::nips::nip44;
use nostr::prelude::*;
use nostr_database::NostrDatabase;
use nostr_sdk::local_relay::LocalRelay;
use serde_json::json;
use tokio::sync::mpsc;

use crate::clock::SharedClock;
use crate::publisher::Pool;
use crate::store::{JobState, Store};

pub const KIND_FEEDBACK: u16 = 7000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Scheduled,
    Published,
    Failed,
    Cancelled,
    Error,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "scheduled",
            Self::Published => "published",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Error => "error",
        }
    }

    /// The job state this status reports, if any (`error` is not a state).
    pub fn state(self) -> Option<JobState> {
        match self {
            Self::Scheduled => Some(JobState::Scheduled),
            Self::Published => Some(JobState::Published),
            Self::Failed => Some(JobState::Failed),
            Self::Cancelled => Some(JobState::Cancelled),
            Self::Error => None,
        }
    }
}

#[derive(Debug)]
pub struct Message {
    request_id: Option<EventId>,
    /// Intake relay to answer on when there is no job row to read it from.
    source: Option<RelayUrl>,
    requester: PublicKey,
    job_id: String,
    status: Status,
    text: Option<String>,
}

/// Queues 7000 events. One task publishes them in order, so a job's statuses never swap.
#[derive(Clone)]
pub struct Feedback {
    tx: mpsc::UnboundedSender<Message>,
}

impl Feedback {
    pub fn channel() -> (Self, mpsc::UnboundedReceiver<Message>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (Self { tx }, rx)
    }

    /// `request_id` ties the feedback to a job row, so a crash before it is stored gets caught up at boot.
    pub fn send(
        &self,
        request_id: Option<EventId>,
        requester: PublicKey,
        job_id: &str,
        status: Status,
        text: Option<String>,
    ) {
        self.queue(Message { request_id, source: None, requester, job_id: job_id.to_owned(), status, text });
    }

    /// For feedback with no job row behind it, such as an `error` on a request seen on an intake relay.
    pub fn send_via(
        &self,
        source: Option<RelayUrl>,
        requester: PublicKey,
        job_id: &str,
        status: Status,
        text: Option<String>,
    ) {
        self.queue(Message { request_id: None, source, requester, job_id: job_id.to_owned(), status, text });
    }

    fn queue(&self, message: Message) {
        let status = message.status;
        let job_id = message.job_id.clone();
        if self.tx.send(message).is_err() {
            tracing::warn!("feedback queue closed, dropped a {} for job {job_id}", status.as_str());
        }
    }
}

pub fn build(
    keys: &Keys,
    requester: &PublicKey,
    job_id: &str,
    status: Status,
    text: Option<&str>,
    created_at: Timestamp,
) -> anyhow::Result<Event> {
    let mut body = json!({ "status": status.as_str() });
    if let Some(text) = text {
        body["message"] = json!(text);
    }
    let content = nip44::encrypt(keys.secret_key(), requester, body.to_string(), nip44::Version::V2)?;
    Ok(EventBuilder::new(Kind::from(KIND_FEEDBACK), content)
        .tag(Tag::parse(["r", job_id])?)
        .custom_created_at(created_at)
        .finalize(keys)?)
}

pub struct Sink {
    pub relay: LocalRelay,
    pub events: Arc<dyn NostrDatabase>,
    pub store: Store,
    pub pool: Arc<Pool>,
    pub keys: Keys,
    pub clock: SharedClock,
}

pub async fn run(sink: Sink, mut rx: mpsc::UnboundedReceiver<Message>) {
    let Sink { relay, events, store, pool, keys, clock } = sink;
    // Clients keep the newest 7000 per job, so each one gets a strictly later created_at,
    // also across restarts.
    let mut last: HashMap<String, Timestamp> = HashMap::new();
    while let Some(msg) = rx.recv().await {
        let now = clock.now();
        let previous = match last.get(&msg.job_id) {
            Some(at) => Some(*at),
            None => latest_stored(&events, &msg.job_id).await,
        };
        let created_at = match previous {
            Some(prev) if prev.as_secs() >= now.as_secs() => Timestamp::from_secs(prev.as_secs() + 1),
            _ => now,
        };
        if last.len() > 10_000 {
            last.retain(|_, at| at.as_secs() + 3600 > now.as_secs());
        }
        last.insert(msg.job_id.clone(), created_at);

        let event = match build(&keys, &msg.requester, &msg.job_id, msg.status, msg.text.as_deref(), created_at) {
            Ok(event) => event,
            Err(e) => {
                tracing::error!("cannot build feedback for job {}: {e}", msg.job_id);
                continue;
            }
        };
        if let Err(e) = relay.add_event(event.clone()).await {
            tracing::error!("cannot store feedback for job {}: {e}", msg.job_id);
            continue;
        }
        let route = match msg.request_id {
            Some(id) => store.job(&id).await.ok().flatten().and_then(|row| RelayUrl::parse(&row.source).ok()),
            None => msg.source.clone(),
        };
        if let Some(url) = route {
            // Spawned: a slow intake relay must not hold up the queue. created_at keeps the order.
            let pool = pool.clone();
            tokio::spawn(async move {
                let outcome = pool.publish(&url, &event).await;
                if !outcome.is_accepted() {
                    tracing::warn!("feedback {} not accepted by {url}: {outcome:?}", event.id);
                }
            });
        }
        if let (Some(request_id), Some(state)) = (msg.request_id, msg.status.state())
            && let Err(e) = store.mark_notified(&request_id, state).await {
                tracing::error!("cannot record feedback for job {}: {e:#}", msg.job_id);
            }
    }
}

async fn latest_stored(events: &Arc<dyn NostrDatabase>, job_id: &str) -> Option<Timestamp> {
    let filter = Filter::new()
        .kind(Kind::from(KIND_FEEDBACK))
        .custom_tag(SingleLetterTag::LOWERCASE_R, job_id)
        .limit(1);
    let found = events.query(filter).await.ok()?;
    found.iter().map(|e| e.created_at).max()
}
