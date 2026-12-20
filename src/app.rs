use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context as _;
use nostr::prelude::*;
use nostr_database::{DatabaseEventStatus, NostrDatabase};
use nostr_lmdb::NostrLmdb;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::admin::nip98::ReplayGuard;
use crate::announce::{self, Announcer};
use crate::clock::SharedClock;
use crate::config::Config;
use crate::context::{self, Context};
use crate::feedback::{self, Feedback, Status};
use crate::health::Health;
use crate::http::{self, AppState};
use crate::intake::{Intake, IntakeSupervisor};
use crate::jobs;
use crate::lifecycle::{self, CancelOrigin};
use crate::limits::{ErrorFeedbackLimiter, RateLimiter};
use crate::metrics::Metrics;
use crate::moderation::Bans;
use crate::publisher::{Pool, Publisher, published_message};
use crate::purge::Purger;
use crate::relay::{self, NotifyingDb, SchedulerQueryPolicy, SchedulerWritePolicy, Sources};
use crate::scheduler::Scheduler;
use crate::settings::{Settings, SharedSettings};
use crate::store::{InsertOutcome, JobState, Store};

pub struct Dvm {
    pub keys: Keys,
    pub addr: SocketAddr,
    pub store: Store,
    ctx: Arc<Context>,
    purger: Arc<Purger>,
    tasks: Vec<JoinHandle<()>>,
}

impl Dvm {
    /// Runs the retention purge now instead of waiting for the hourly round.
    pub async fn purge_now(&self) -> anyhow::Result<usize> {
        self.purger.purge().await
    }

    pub async fn shutdown(mut self) {
        self.stop();
        self.store.close().await;
    }

    fn stop(&mut self) {
        for task in self.tasks.drain(..) {
            task.abort();
        }
        self.ctx.intake.shutdown();
    }
}

impl Drop for Dvm {
    fn drop(&mut self) {
        self.stop();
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
    let settings = store.settings(&Settings::initial(config.unlisted)).await?;
    if config.unlisted && !(settings.announce_relays.is_empty() && settings.intake_relays.is_empty()) {
        tracing::warn!("unlisted is set, but the settings saved from the admin name public relays");
    }
    let settings = SharedSettings::new(settings);
    let bans = Bans::load(&store).await?;
    let (feedback, feedback_rx) = Feedback::channel();
    let wake = Arc::new(Notify::new());
    let metrics = Arc::new(Metrics::default());
    let health = Arc::new(Health::default());
    let pool = Arc::new(Pool::new(settings.clone(), None));
    // Apart from the DVM's own events, so a relay never sees both on one connection.
    let publish_pool = Arc::new(Pool::new(settings.clone(), config.publish_proxy()?));
    let publisher =
        Publisher::new(publish_pool, store.clone(), feedback.clone(), clock.clone(), settings.clone(), metrics.clone());
    let sources = Sources::default();
    let public_url = RelayUrl::parse(&config.public_url)?;

    // Before anything can change the stores, so no request or cancellation slips past.
    reconcile(&events, &store, &keys, &feedback, &clock).await?;
    renotify(&store, &feedback).await?;
    resume_publications(&events, &store, &keys, &publisher, &clock).await?;

    let policy = SchedulerWritePolicy {
        keys: keys.clone(),
        events: events.clone(),
        store: store.clone(),
        clock: clock.clone(),
        settings: settings.clone(),
        feedback: feedback.clone(),
        bans: bans.clone(),
        requests: Arc::new(RateLimiter::default()),
        errors: Arc::new(ErrorFeedbackLimiter::default()),
        metrics: metrics.clone(),
        health: health.clone(),
    };
    let relay = relay::build(
        NotifyingDb {
            inner: events.clone(),
            keys: keys.clone(),
            store: store.clone(),
            feedback: feedback.clone(),
            clock: clock.clone(),
            wake: wake.clone(),
            sources: sources.clone(),
        },
        policy.clone(),
        SchedulerQueryPolicy { dvm: keys.public_key() },
        public_url.clone(),
    );

    let mut tasks = Vec::new();
    let sink = feedback::Sink {
        relay: relay.clone(),
        events: events.clone(),
        store: store.clone(),
        pool: pool.clone(),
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
            health: health.clone(),
        }
        .run(),
    ));
    let purger = Arc::new(Purger {
        store: store.clone(),
        events: events.clone(),
        keys: keys.clone(),
        clock: clock.clone(),
        settings: settings.clone(),
    });
    tasks.push(tokio::spawn(purger.clone().run()));

    let intake = IntakeSupervisor::new(Intake {
        url: public_url.clone(),
        keys: keys.clone(),
        policy: policy.clone(),
        relay: relay.clone(),
        sources: sources.clone(),
        events: events.clone(),
        store: store.clone(),
        clock: clock.clone(),
        settings: settings.clone(),
        statuses: Default::default(),
    });
    intake.sync(&announce::parse_relays(&settings.get().intake_relays));

    let announce = Arc::new(Notify::new());
    tasks.push(tokio::spawn(
        Announcer {
            keys: keys.clone(),
            public_url: public_url.clone(),
            relay: relay.clone(),
            events: events.clone(),
            pool: pool.clone(),
            clock: clock.clone(),
            settings: settings.clone(),
            trigger: announce.clone(),
        }
        .run(),
    ));

    let ctx = Arc::new(Context {
        keys: keys.clone(),
        http_base: context::http_base(&config.public_url)?,
        public_url,
        admins: config.admin_keys()?,
        admin: config.admin.clone(),
        trust_proxy_headers: config.trust_proxy_headers,
        metrics_token: config.metrics_token.clone(),
        started_at: clock.now(),
        store: store.clone(),
        events: events.clone(),
        settings: settings.clone(),
        bans,
        feedback: feedback.clone(),
        publisher: publisher.clone(),
        intake,
        announce,
        clock: clock.clone(),
        replay: ReplayGuard::default(),
        metrics,
        health,
    });
    let npub = keys.public_key().to_bech32()?;
    let state = AppState { relay, ctx: ctx.clone() };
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
    tracing::info!("address for clients: {}", ctx.nprofile());
    Ok(Dvm { keys, addr, store, ctx, purger, tasks })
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
