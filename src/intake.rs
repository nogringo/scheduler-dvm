use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, bail};
use futures_util::{SinkExt, StreamExt};
use negentropy::{Id, Negentropy, NegentropyStorageVector};
use nostr::prelude::*;
use nostr_database::{DatabaseEventStatus, NostrDatabase};
use nostr_sdk::local_relay::LocalRelay;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio::time::{Instant, interval, sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::clock::SharedClock;
use crate::jobs::job_request_kind;
use crate::relay::{SchedulerWritePolicy, Sources};
use crate::settings::SharedSettings;
use crate::store::Store;

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Reconciler = Negentropy<'static, NegentropyStorageVector>;

const LIVE: &str = "intake";
const NEG: &str = "intake-neg";
const FETCH: &str = "intake-fetch-";
const FRAME_LIMIT: u64 = 60_000;
const MAX_BACKOFF: Duration = Duration::from_secs(60);
const MAX_REFUSED: usize = 100_000;
const MAX_DEFERRED: usize = 10_000;
const RETRY_DEFERRED: Duration = Duration::from_secs(2);

/// Listens to one public relay as a fallback inbox. Requests go through the same
/// validation as the inbox relay, then into the event store.
#[derive(Clone)]
pub struct Intake {
    pub url: RelayUrl,
    pub keys: Keys,
    pub policy: SchedulerWritePolicy,
    pub relay: LocalRelay,
    pub sources: Sources,
    pub events: Arc<dyn NostrDatabase>,
    pub store: Store,
    pub clock: SharedClock,
    pub settings: SharedSettings,
    pub statuses: IntakeStatuses,
}

#[derive(Debug, Clone, Default)]
pub struct IntakeStatus {
    /// Subscribed and past the first EOSE.
    pub connected: bool,
    pub last_error: Option<String>,
}

pub type IntakeStatuses = Arc<Mutex<HashMap<RelayUrl, IntakeStatus>>>;

/// Runs one intake task per configured relay, and follows changes to the list.
pub struct IntakeSupervisor {
    prototype: Intake,
    tasks: Mutex<HashMap<RelayUrl, JoinHandle<()>>>,
}

impl IntakeSupervisor {
    /// `prototype.url` is ignored: each task gets its own.
    pub fn new(prototype: Intake) -> Self {
        Self { prototype, tasks: Mutex::new(HashMap::new()) }
    }

    pub fn sync(&self, urls: &[RelayUrl]) {
        let mut tasks = self.tasks.lock().unwrap();
        tasks.retain(|url, task| {
            let keep = urls.contains(url);
            if !keep {
                task.abort();
                self.prototype.statuses.lock().unwrap().remove(url);
            }
            keep
        });
        for url in urls {
            if !tasks.contains_key(url) {
                let intake = Intake { url: url.clone(), ..self.prototype.clone() };
                tasks.insert(url.clone(), tokio::spawn(intake.run()));
            }
        }
    }

    pub fn statuses(&self) -> Vec<(RelayUrl, IntakeStatus)> {
        let statuses = self.prototype.statuses.lock().unwrap();
        let tasks = self.tasks.lock().unwrap();
        tasks.keys().map(|url| (url.clone(), statuses.get(url).cloned().unwrap_or_default())).collect()
    }

    pub fn shutdown(&self) {
        for (_, task) in self.tasks.lock().unwrap().drain() {
            task.abort();
        }
    }
}

/// What a task remembers across reconnections.
#[derive(Default)]
struct Memory {
    /// Refused for good, so negentropy does not fetch and refuse them every round.
    refused: HashSet<EventId>,
    /// Refused for now (rate limit, internal error), tried again shortly.
    deferred: HashMap<EventId, Event>,
}

struct Session {
    ws: Ws,
    live: Filter,
    synced: bool,
    reconciler: Option<Reconciler>,
    auth_event: Option<EventId>,
    fetches: u32,
}

impl Intake {
    pub async fn run(self) {
        let mut memory = Memory::default();
        let mut backoff = Duration::from_secs(1);
        loop {
            let started = Instant::now();
            if let Err(e) = self.session(&mut memory).await {
                tracing::warn!("intake {}: {e:#}", self.url);
                self.set_status(false, Some(format!("{e:#}")));
            }
            if started.elapsed() > MAX_BACKOFF {
                backoff = Duration::from_secs(1);
            }
            sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    fn filter(&self, since: u64) -> Filter {
        Filter::new()
            .kinds([job_request_kind(), Kind::EventDeletion])
            .pubkey(self.keys.public_key())
            .since(Timestamp::from_secs(since))
    }

    async fn session(&self, memory: &mut Memory) -> anyhow::Result<()> {
        let settings = self.settings.get();
        let limit = Duration::from_millis(settings.connect_timeout_ms);
        let (ws, _) = timeout(limit, tokio_tungstenite::connect_async(self.url.as_str()))
            .await
            .context("connection timeout")??;

        let now = self.clock.now().as_secs();
        let resume_from = self.store.cursor(&self.url).await?.map_or(now, |c| c.as_secs());
        let live = self.filter(resume_from.saturating_sub(settings.intake_margin_secs));
        let mut s = Session { ws, live, synced: false, reconciler: None, auth_event: None, fetches: 0 };
        send(&mut s.ws, json!(["REQ", LIVE, s.live])).await?;

        let mut cursor_tick = interval(Duration::from_secs(60));
        let mut reconcile_tick = interval(Duration::from_secs(settings.negentropy_interval_secs.max(1)));
        let mut retry_tick = interval(RETRY_DEFERRED);
        cursor_tick.tick().await;
        reconcile_tick.tick().await;
        retry_tick.tick().await;

        loop {
            tokio::select! {
                frame = s.ws.next() => {
                    let text = match frame {
                        Some(Ok(Message::Text(text))) => text,
                        Some(Ok(Message::Close(_))) | None => bail!("connection closed"),
                        Some(Err(e)) => return Err(e.into()),
                        Some(Ok(_)) => continue,
                    };
                    if let Ok(Value::Array(msg)) = serde_json::from_str::<Value>(&text) {
                        self.handle(&mut s, &msg, memory).await?;
                    }
                }
                _ = retry_tick.tick(), if !memory.deferred.is_empty() => {
                    for (_, event) in std::mem::take(&mut memory.deferred) {
                        self.ingest_event(event, memory).await;
                    }
                }
                _ = cursor_tick.tick(), if s.synced => self.save_cursor().await,
                _ = reconcile_tick.tick(), if s.synced && s.reconciler.is_none() => {
                    s.reconciler = self.open_reconciliation(&mut s.ws).await?;
                }
            }
        }
    }

    async fn handle(&self, s: &mut Session, msg: &[Value], memory: &mut Memory) -> anyhow::Result<()> {
        let verb = msg.first().and_then(Value::as_str).unwrap_or_default();
        let sub = msg.get(1).and_then(Value::as_str).unwrap_or_default();
        match verb {
            "EVENT" if sub == LIVE || sub.starts_with(FETCH) => {
                if let Some(event) = msg.get(2) {
                    self.ingest(event, memory).await;
                }
            }
            "EOSE" if sub == LIVE && !s.synced => {
                s.synced = true;
                self.set_status(true, None);
                self.save_cursor().await;
                s.reconciler = self.open_reconciliation(&mut s.ws).await?;
            }
            "EOSE" if sub.starts_with(FETCH) => send(&mut s.ws, json!(["CLOSE", sub])).await?,
            "CLOSED" if sub == LIVE => {
                let reason = msg.get(2).and_then(Value::as_str).unwrap_or_default();
                // An AUTH challenge comes with it; the subscription is sent again once authenticated.
                if !reason.starts_with("auth-required:") {
                    bail!("subscription closed: {reason}");
                }
            }
            "AUTH" => s.auth_event = Some(self.authenticate(&mut s.ws, sub).await?),
            "OK" if s.auth_event.is_some_and(|id| id.to_hex() == sub) => {
                s.auth_event = None;
                if msg.get(2).and_then(Value::as_bool) != Some(true) {
                    bail!("authentication refused: {}", msg.get(3).and_then(Value::as_str).unwrap_or_default());
                }
                send(&mut s.ws, json!(["REQ", LIVE, s.live])).await?;
            }
            "NEG-MSG" if sub == NEG => {
                let payload = msg.get(2).and_then(Value::as_str).unwrap_or_default();
                if let Some(reconciler) = s.reconciler.take() {
                    s.reconciler = self.reconcile(s, reconciler, payload, &memory.refused).await?;
                }
            }
            "NEG-ERR" if sub == NEG => {
                let reason = msg.get(2).and_then(Value::as_str).unwrap_or_default();
                tracing::debug!("intake {}: negentropy refused: {reason}", self.url);
                s.reconciler = None;
            }
            _ => {}
        }
        Ok(())
    }

    async fn ingest(&self, value: &Value, memory: &mut Memory) {
        self.policy.metrics.intake_event(&self.url);
        let Ok(event) = serde_json::from_value::<Event>(value.clone()) else {
            return;
        };
        if memory.refused.contains(&event.id) || event.verify().is_err() {
            return;
        }
        self.ingest_event(event, memory).await;
    }

    async fn ingest_event(&self, event: Event, memory: &mut Memory) {
        // Already stored, or deleted by a cancellation.
        if !matches!(self.events.check_id(&event.id).await, Ok(DatabaseEventStatus::NotExistent)) {
            return;
        }
        match self.policy.check(&event, Some(&self.url)).await {
            Ok(()) => {
                let id = event.id;
                self.sources.lock().unwrap().insert(id, self.url.clone());
                if let Err(e) = self.relay.add_event(event).await {
                    tracing::warn!("intake {}: cannot store {id}: {e}", self.url);
                }
                self.sources.lock().unwrap().remove(&id);
            }
            Err(rejection) if rejection.is_transient() => {
                tracing::debug!("intake {}: deferred {}: {}", self.url, event.id, rejection.message);
                // Past this, negentropy fetches the request again in a later round.
                if memory.deferred.len() < MAX_DEFERRED {
                    memory.deferred.insert(event.id, event);
                }
            }
            Err(rejection) => {
                tracing::debug!("intake {}: refused {}: {}", self.url, event.id, rejection.message);
                if memory.refused.len() >= MAX_REFUSED {
                    memory.refused.clear();
                }
                memory.refused.insert(event.id);
            }
        }
    }

    async fn authenticate(&self, ws: &mut Ws, challenge: &str) -> anyhow::Result<EventId> {
        let event = EventBuilder::new(Kind::Authentication, "")
            .tags([Tag::parse(["relay", self.url.as_str()])?, Tag::parse(["challenge", challenge])?])
            .finalize(&self.keys)?;
        send(ws, json!(["AUTH", event])).await?;
        Ok(event.id)
    }

    fn set_status(&self, connected: bool, last_error: Option<String>) {
        let mut statuses = self.statuses.lock().unwrap();
        let status = statuses.entry(self.url.clone()).or_default();
        status.connected = connected;
        if last_error.is_some() || connected {
            status.last_error = last_error;
        }
    }

    async fn save_cursor(&self) {
        if let Err(e) = self.store.save_cursor(&self.url, self.clock.now()).await {
            tracing::error!("intake {}: cannot save the cursor: {e:#}", self.url);
        }
    }

    /// NIP-77 over the lookback window: catches requests the live subscription cannot see,
    /// such as one whose created_at is older than the subscription's `since`.
    async fn open_reconciliation(&self, ws: &mut Ws) -> anyhow::Result<Option<Reconciler>> {
        let settings = self.settings.get();
        let filter = self.filter(self.clock.now().as_secs().saturating_sub(settings.intake_lookback_secs));
        let items = self.events.negentropy_items(filter.clone()).await?;
        let mut storage = NegentropyStorageVector::with_capacity(items.len());
        for (id, at) in items {
            storage.insert(at.as_secs(), Id::from_byte_array(id.to_bytes()))?;
        }
        storage.seal()?;
        let mut reconciler = Negentropy::owned(storage, FRAME_LIMIT)?;
        let first = reconciler.initiate()?;
        send(ws, json!(["NEG-OPEN", NEG, filter, hex::encode(first)])).await?;
        Ok(Some(reconciler))
    }

    async fn reconcile(
        &self,
        s: &mut Session,
        mut reconciler: Reconciler,
        payload: &str,
        refused: &HashSet<EventId>,
    ) -> anyhow::Result<Option<Reconciler>> {
        let query = hex::decode(payload).context("negentropy message is not hex")?;
        let (mut have, mut need) = (Vec::new(), Vec::new());
        let next = reconciler.reconcile_with_ids(&query, &mut have, &mut need)?;

        let mut missing = Vec::new();
        for id in need {
            let id = EventId::from_byte_array(id.to_bytes());
            if refused.contains(&id) {
                continue;
            }
            // A deleted request is absent here but still on the public relay: no need to fetch it again.
            if matches!(self.events.check_id(&id).await, Ok(DatabaseEventStatus::NotExistent)) {
                missing.push(id);
            }
        }
        for chunk in missing.chunks(100) {
            s.fetches += 1;
            let sub = format!("{FETCH}{}", s.fetches);
            send(&mut s.ws, json!(["REQ", sub, { "ids": chunk }])).await?;
        }

        match next {
            Some(message) => {
                send(&mut s.ws, json!(["NEG-MSG", NEG, hex::encode(message)])).await?;
                Ok(Some(reconciler))
            }
            None => {
                send(&mut s.ws, json!(["NEG-CLOSE", NEG])).await?;
                Ok(None)
            }
        }
    }
}

async fn send(ws: &mut Ws, message: Value) -> anyhow::Result<()> {
    ws.send(Message::text(message.to_string())).await?;
    Ok(())
}
