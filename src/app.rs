use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context;
use nostr::prelude::*;
use nostr_database::{DatabaseEventStatus, NostrDatabase};
use nostr_lmdb::NostrLmdb;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::clock::SharedClock;
use crate::config::Config;
use crate::feedback::{self, Feedback, Status};
use crate::http::{self, HttpState};
use crate::jobs;
use crate::lifecycle::{self, CancelOrigin};
use crate::publisher::{Publisher, published_message};
use crate::relay::{self, NotifyingDb, SchedulerQueryPolicy, SchedulerWritePolicy};
use crate::scheduler::Scheduler;
use crate::settings::SharedSettings;
use crate::store::{InsertOutcome, JobState, Store};

pub struct Dvm {
    pub keys: Keys,
    pub addr: SocketAddr,
    pub store: Store,
    tasks: Vec<JoinHandle<()>>,
}

impl Dvm {
    pub async fn shutdown(mut self) {
        for task in self.tasks.drain(..) {
            task.abort();
        }
        self.store.close().await;
    }
}

impl Drop for Dvm {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

pub async fn start(config: &Config, keys: Keys, clock: SharedClock) -> anyhow::Result<Dvm> {
    std::fs::create_dir_all(&config.data_dir)
        .with_context(|| format!("cannot create {}", config.data_dir.display()))?;
    let events: Arc<dyn NostrDatabase> = Arc::new(
        NostrLmdb::open(config.data_dir.join("lmdb"))
            .await
            .context("cannot open the event store")?,
    );
    let store = Store::open(&config.data_dir.join("state.sqlite")).await?;
    let settings = SharedSettings::new(store.settings().await?);
    let (feedback, feedback_rx) = Feedback::channel();
    let wake = Arc::new(Notify::new());
    let publisher = Publisher::new(store.clone(), feedback.clone(), clock.clone(), settings.clone());

    // Before anything can change the stores, so no request or cancellation slips past.
    reconcile(&events, &store, &keys, &feedback, &clock).await?;
    renotify(&store, &feedback).await?;
    resume_publications(&events, &store, &keys, &publisher, &clock).await?;

    let relay = relay::build(
        NotifyingDb {
            inner: events.clone(),
            keys: keys.clone(),
            store: store.clone(),
            feedback: feedback.clone(),
            clock: clock.clone(),
            wake: wake.clone(),
        },
        SchedulerWritePolicy {
            keys: keys.clone(),
            events: events.clone(),
            store: store.clone(),
            clock: clock.clone(),
            settings: settings.clone(),
            feedback: feedback.clone(),
        },
        SchedulerQueryPolicy,
    );

    let mut tasks = Vec::new();
    let sink = feedback::Sink {
        relay: relay.clone(),
        events: events.clone(),
        store: store.clone(),
        keys: keys.clone(),
        clock: clock.clone(),
    };
    tasks.push(tokio::spawn(feedback::run(sink, feedback_rx)));
    tasks.push(tokio::spawn(
        Scheduler {
            store: store.clone(),
            events: events.clone(),
            keys: keys.clone(),
            clock: clock.clone(),
            settings: settings.clone(),
            publisher: publisher.clone(),
            feedback: feedback.clone(),
            wake,
        }
        .run(),
    ));

    let npub = keys.public_key().to_bech32()?;
    let state = HttpState {
        relay,
        store: store.clone(),
        nip11: Arc::new(http::nip11(&keys.public_key().to_hex(), relay::MAX_EVENT_SIZE, relay::MAX_MESSAGE_SIZE)),
        landing: Arc::new(http::landing(&npub, &config.public_url)),
        trust_proxy_headers: config.trust_proxy_headers,
    };
    let listener = tokio::net::TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("cannot listen on {}", config.listen))?;
    let addr = listener.local_addr()?;
    let app = http::router(state).into_make_service_with_connect_info::<SocketAddr>();
    tasks.push(tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, app).await {
            tracing::error!("http server stopped: {e}");
        }
    }));

    tracing::info!("scheduler DVM {npub} listening on {addr}");
    Ok(Dvm { keys, addr, store, tasks })
}

/// The event store is the source of truth for "this job exists". Brings the state store
/// back in line after a crash between the two writes.
async fn reconcile(
    events: &Arc<dyn NostrDatabase>,
    store: &Store,
    keys: &Keys,
    feedback: &Feedback,
    clock: &SharedClock,
) -> anyhow::Result<()> {
    let requests = events
        .query(Filter::new().kind(jobs::job_request_kind()).pubkey(keys.public_key()))
        .await?;
    for request in requests {
        if store.job(&request.id).await?.is_some() {
            continue;
        }
        match jobs::parse(keys, &request) {
            Ok(job) => {
                if store.insert_job(&job, "inbox", clock.now()).await? == InsertOutcome::Inserted {
                    tracing::info!("reconciled {}", job.summary());
                }
            }
            Err(r) => tracing::warn!("stored request {} is unreadable: {}", request.id, r.message),
        }
    }

    for row in store.in_state(JobState::Scheduled).await? {
        if events.check_id(&row.request_id).await? != DatabaseEventStatus::Saved {
            lifecycle::cancel(store, feedback, &row.request_id, clock.now(), CancelOrigin::MissingRequest).await?;
        }
    }
    Ok(())
}

/// Feedback is queued in memory: a crash can lose the 7000 of the latest state change.
async fn renotify(store: &Store, feedback: &Feedback) -> anyhow::Result<()> {
    for row in store.unnotified().await? {
        let (status, text) = match row.state {
            JobState::Scheduled => (Status::Scheduled, None),
            JobState::Cancelled => (Status::Cancelled, None),
            JobState::Failed => (Status::Failed, row.last_error.clone()),
            JobState::Published => {
                let accepted = store.accepted_relays(&row.request_id).await?;
                (Status::Published, Some(published_message(accepted, row.relays.len())))
            }
            JobState::Publishing => continue,
        };
        feedback.send(Some(row.request_id), row.requester, &row.job_id, status, text);
    }
    Ok(())
}

/// Jobs still `publishing` were interrupted. Relays deduplicate by event id, so sending again is safe.
async fn resume_publications(
    events: &Arc<dyn NostrDatabase>,
    store: &Store,
    keys: &Keys,
    publisher: &Arc<Publisher>,
    clock: &SharedClock,
) -> anyhow::Result<()> {
    for row in store.in_state(JobState::Publishing).await? {
        let job = match events.event_by_id(&row.request_id).await? {
            Some(request) => jobs::parse(keys, &request).ok(),
            None => None,
        };
        match job {
            Some(job) => {
                tracing::info!("resuming {}", job.summary());
                let permit = publisher.permit().await;
                publisher.spawn(job, permit);
            }
            None => {
                let error = "request lost during publication";
                store.mark_failed(&row.request_id, JobState::Publishing, error, clock.now()).await?;
            }
        }
    }
    Ok(())
}
