//! Spike: LocalRelay as the scheduler DVM's own relay, behind our own HTTP server.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures_util::{SinkExt, StreamExt};
use hyper_util::rt::TokioIo;
use nostr::nips::nip44;
use nostr_database::error::Error as DatabaseError;
use nostr_lmdb::NostrLmdb;
use nostr_sdk::prelude::*;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const KIND_JOB: u16 = 5905;
const DATA_DIR: &str = "data";
const MAX_HORIZON_SECS: u64 = 365 * 24 * 3600;
const PAST_GRACE_SECS: u64 = 60;
const MAX_TARGET_RELAYS: usize = 20;

#[derive(Deserialize)]
struct JobPayload {
    job_id: String,
    schedule_at: u64,
    signed_event: Event,
    relays: Vec<String>,
}

/// Metadata only: the scheduled event's content never leaves this struct's `event`.
#[derive(Debug, Clone)]
struct Job {
    request_id: EventId,
    author: PublicKey,
    job_id: String,
    schedule_at: Timestamp,
    event: Event,
    relays: Vec<RelayUrl>,
}

impl Job {
    fn summary(&self) -> String {
        format!(
            "job {}.. author {}.. kind {} at {} -> {} relay(s)",
            &self.job_id[..8],
            &self.author.to_hex()[..8],
            self.event.kind.as_u16(),
            self.schedule_at.as_secs(),
            self.relays.len()
        )
    }
}

type Rejection = (MachineReadablePrefix, String);

fn parse_job(dvm: &Keys, request: &Event) -> Result<Job, Rejection> {
    let invalid = |m: String| (MachineReadablePrefix::Invalid, m);

    if !request.tags.iter().any(|t| t.kind() == "encrypted") {
        return Err(invalid("missing encrypted tag".into()));
    }
    let plaintext = nip44::decrypt(dvm.secret_key(), &request.pubkey, &request.content)
        .map_err(|_| invalid("cannot decrypt payload with this DVM's key".into()))?;
    let payload: JobPayload =
        serde_json::from_str(&plaintext).map_err(|e| invalid(format!("malformed payload: {e}")))?;

    if payload.job_id.len() != 64 || !payload.job_id.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(invalid("job_id must be 64 hex characters".into()));
    }
    let now = Timestamp::now().as_secs();
    if payload.schedule_at + PAST_GRACE_SECS < now {
        return Err(invalid("schedule_at is in the past".into()));
    }
    if payload.schedule_at > now + MAX_HORIZON_SECS {
        return Err(invalid("schedule_at is too far in the future".into()));
    }
    if payload.signed_event.verify().is_err() {
        return Err(invalid("signed_event has an invalid id or signature".into()));
    }
    if payload.relays.is_empty() || payload.relays.len() > MAX_TARGET_RELAYS {
        return Err(invalid(format!("relays must hold 1 to {MAX_TARGET_RELAYS} urls")));
    }
    let relays = payload
        .relays
        .iter()
        .map(|r| RelayUrl::parse(r).map_err(|_| invalid(format!("bad relay url: {r}"))))
        .collect::<Result<Vec<_>, _>>()?;

    Ok(Job {
        request_id: request.id,
        author: request.pubkey,
        job_id: payload.job_id,
        schedule_at: Timestamp::from_secs(payload.schedule_at),
        event: payload.signed_event,
        relays,
    })
}

#[derive(Debug)]
struct SchedulerPolicy {
    keys: Keys,
    db: Arc<dyn NostrDatabase>,
    pending: Arc<Mutex<HashMap<EventId, Job>>>,
}

impl SchedulerPolicy {
    async fn check(&self, event: &Event) -> Result<Option<Job>, Rejection> {
        let blocked = |m: &str| (MachineReadablePrefix::Blocked, m.to_string());
        let addressed_to_us = event.tags.public_keys().any(|p| p == self.keys.public_key());

        match event.kind.as_u16() {
            KIND_JOB => {
                if !addressed_to_us {
                    return Err(blocked("job is not addressed to this DVM"));
                }
                match self.db.check_id(&event.id).await {
                    Ok(DatabaseEventStatus::Saved) => return Ok(None),
                    Ok(DatabaseEventStatus::Deleted) => return Err(blocked("this job was cancelled")),
                    _ => {}
                }
                parse_job(&self.keys, event).map(Some)
            }
            5 => {
                if !addressed_to_us {
                    return Err(blocked("deletion is not addressed to this DVM"));
                }
                let k_ok = event.tags.iter().any(|t| t.kind() == "k" && t.content() == Some("5905"));
                if !k_ok {
                    return Err((MachineReadablePrefix::Invalid, "missing k=5905 tag".into()));
                }
                for id in event.tags.event_ids() {
                    if let Ok(Some(target)) = self.db.event_by_id(&id).await {
                        if target.pubkey != event.pubkey {
                            return Err(blocked("only the job's author can cancel it"));
                        }
                    }
                }
                Ok(None)
            }
            _ => Err(blocked("this relay only accepts kind 5905 jobs and their kind 5 cancellations")),
        }
    }
}

impl WritePolicy for SchedulerPolicy {
    fn admit_event<'a>(
        &'a self,
        event: &'a Event,
        _addr: &'a SocketAddr,
    ) -> Pin<Box<dyn Future<Output = WritePolicyResult> + Send + 'a>> {
        Box::pin(async move {
            match self.check(event).await {
                Ok(Some(job)) => {
                    self.pending.lock().unwrap().insert(event.id, job);
                    WritePolicyResult::Accept
                }
                Ok(None) => WritePolicyResult::Accept,
                Err((prefix, message)) => WritePolicyResult::reject(prefix, message),
            }
        })
    }
}

#[derive(Debug)]
enum SchedulerMsg {
    Scheduled(Job),
    Cancelled(Vec<EventId>),
}

/// Wraps the real store so the scheduler hears about a job only once it is durably saved.
#[derive(Debug)]
struct NotifyingDb {
    inner: Arc<dyn NostrDatabase>,
    pending: Arc<Mutex<HashMap<EventId, Job>>>,
    tx: mpsc::UnboundedSender<SchedulerMsg>,
}

impl NostrDatabase for NotifyingDb {
    fn backend(&self) -> &'static str {
        "notifying-lmdb"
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
            let job = self.pending.lock().unwrap().remove(&event.id);
            if status.is_success() {
                match (event.kind.as_u16(), job) {
                    (KIND_JOB, Some(job)) => {
                        let _ = self.tx.send(SchedulerMsg::Scheduled(job));
                    }
                    (5, _) => {
                        let _ = self.tx.send(SchedulerMsg::Cancelled(event.tags.event_ids().collect()));
                    }
                    _ => {}
                }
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

    fn delete(&self, filter: Filter) -> Pin<Box<dyn Future<Output = Result<(), DatabaseError>> + Send + '_>> {
        self.inner.delete(filter)
    }

    fn wipe(&self) -> Pin<Box<dyn Future<Output = Result<(), DatabaseError>> + Send + '_>> {
        self.inner.wipe()
    }
}

async fn feedback(relay: &LocalRelay, keys: &Keys, job: &Job, status: &str) {
    let body = json!({ "status": status }).to_string();
    let content = nip44::encrypt(keys.secret_key(), &job.author, body, nip44::Version::V2).unwrap();
    let event = EventBuilder::new(Kind::JobFeedback, content)
        .tag(Tag::parse(["r", job.job_id.as_str()]).unwrap())
        .finalize(keys)
        .unwrap();
    relay.add_event(event).await.unwrap();
}

async fn run_scheduler(relay: LocalRelay, keys: Keys, mut rx: mpsc::UnboundedReceiver<SchedulerMsg>) {
    let mut jobs: HashMap<EventId, Job> = HashMap::new();
    while let Some(msg) = rx.recv().await {
        match msg {
            SchedulerMsg::Scheduled(job) => {
                println!("  [scheduler] queued {}", job.summary());
                feedback(&relay, &keys, &job, "scheduled").await;
                jobs.insert(job.request_id, job);
            }
            SchedulerMsg::Cancelled(ids) => {
                for id in ids {
                    if let Some(job) = jobs.remove(&id) {
                        println!("  [scheduler] cancelled {}", job.summary());
                        feedback(&relay, &keys, &job, "cancelled").await;
                    }
                }
            }
        }
    }
}

#[derive(Clone)]
struct AppState {
    relay: LocalRelay,
    nip11: Value,
}

fn is_websocket_upgrade(headers: &HeaderMap) -> bool {
    headers
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
}

async fn root(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    mut req: axum::extract::Request,
) -> Response {
    let headers = req.headers().clone();

    if is_websocket_upgrade(&headers) {
        let Some(key) = headers.get(header::SEC_WEBSOCKET_KEY) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let accept = derive_accept_key(key.as_bytes());
        let on_upgrade = hyper::upgrade::on(&mut req);
        let relay = state.relay.clone();
        tokio::spawn(async move {
            match on_upgrade.await {
                Ok(upgraded) => {
                    if let Err(e) = relay.take_connection(TokioIo::new(upgraded), addr).await {
                        eprintln!("  [http] relay connection ended: {e}");
                    }
                }
                Err(e) => eprintln!("  [http] upgrade failed: {e}"),
            }
        });
        return Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(header::UPGRADE, "websocket")
            .header(header::CONNECTION, "Upgrade")
            .header(header::SEC_WEBSOCKET_ACCEPT, accept)
            .body(Body::empty())
            .unwrap();
    }

    let wants_nip11 = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("application/nostr+json"));
    if wants_nip11 {
        return (
            [
                (header::CONTENT_TYPE, "application/nostr+json"),
                (header::ACCESS_CONTROL_ALLOW_ORIGIN, "*"),
            ],
            state.nip11.to_string(),
        )
            .into_response();
    }

    "Scheduler DVM. Connect with a Nostr client.".into_response()
}

async fn admin() -> &'static str {
    "admin placeholder"
}

fn load_or_create_keys() -> Keys {
    let path = Path::new(DATA_DIR).join("dvm.key");
    if let Ok(hex) = std::fs::read_to_string(&path) {
        return Keys::parse(hex.trim()).unwrap();
    }
    let keys = Keys::generate();
    std::fs::write(&path, keys.secret_key().to_secret_hex()).unwrap();
    keys
}

struct Dvm {
    keys: Keys,
    port: u16,
    store: Arc<dyn NostrDatabase>,
}

async fn start_dvm(port: u16) -> Dvm {
    std::fs::create_dir_all(DATA_DIR).unwrap();
    let keys = load_or_create_keys();
    let store: Arc<dyn NostrDatabase> = Arc::new(NostrLmdb::open(Path::new(DATA_DIR).join("lmdb")).await.unwrap());
    let pending = Arc::new(Mutex::new(HashMap::new()));
    let (tx, rx) = mpsc::unbounded_channel();

    let relay = LocalRelay::builder()
        .addr(IpAddr::V4(Ipv4Addr::LOCALHOST))
        .port(port)
        .max_event_size(256 * 1024)
        .database(NotifyingDb { inner: store.clone(), pending: pending.clone(), tx })
        .write_policy(SchedulerPolicy { keys: keys.clone(), db: store.clone(), pending })
        .build();

    tokio::spawn(run_scheduler(relay.clone(), keys.clone(), rx));

    let nip11 = json!({
        "name": "Scheduler DVM (spike)",
        "description": "Schedules signed Nostr events for later publication.",
        "pubkey": keys.public_key().to_hex(),
        "supported_nips": [1, 9, 11, 44, 89, 90],
        "software": "scheduler-dvm",
        "limitation": { "max_message_length": 256 * 1024, "restricted_writes": true, "auth_required": false }
    });
    let app = axum::Router::new()
        .route("/", get(root))
        .route("/admin", get(admin))
        .with_state(AppState { relay, nip11 });
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await.unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
            .await
            .unwrap();
    });

    Dvm { keys, port, store }
}

// ---------- test client ----------

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn connect(url: &str) -> Ws {
    tokio_tungstenite::connect_async(url).await.unwrap().0
}

async fn next_json(ws: &mut Ws) -> Option<Value> {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(3), ws.next()).await.ok()??.ok()?;
        if let Message::Text(text) = msg {
            return serde_json::from_str(&text).ok();
        }
    }
}

async fn publish(ws: &mut Ws, event: &Event) -> (bool, String) {
    ws.send(Message::text(json!(["EVENT", event]).to_string())).await.unwrap();
    while let Some(msg) = next_json(ws).await {
        if msg[0] == "OK" && msg[1] == event.id.to_hex() {
            return (msg[2].as_bool().unwrap(), msg[3].as_str().unwrap_or("").to_string());
        }
    }
    panic!("no OK for {}", event.id);
}

async fn query(ws: &mut Ws, filter: Value) -> Vec<Value> {
    let sub = "q";
    ws.send(Message::text(json!(["REQ", sub, filter]).to_string())).await.unwrap();
    let mut events = Vec::new();
    while let Some(msg) = next_json(ws).await {
        match msg[0].as_str() {
            Some("EVENT") if msg[1] == sub => events.push(msg[2].clone()),
            Some("EOSE") | Some("CLOSED") if msg[1] == sub => break,
            _ => {}
        }
    }
    ws.send(Message::text(json!(["CLOSE", sub]).to_string())).await.unwrap();
    events
}

fn job_request(client: &Keys, dvm: PublicKey, payload: Value) -> Event {
    let content = nip44::encrypt(client.secret_key(), &dvm, payload.to_string(), nip44::Version::V2).unwrap();
    EventBuilder::new(Kind::from(KIND_JOB), content)
        .tags([Tag::public_key(dvm), Tag::parse(["encrypted"]).unwrap()])
        .finalize(client)
        .unwrap()
}

fn payload(client: &Keys, job_id: &str, at: u64) -> Value {
    let note = EventBuilder::new(Kind::TextNote, "hello from the future")
        .custom_created_at(Timestamp::from_secs(at))
        .finalize(client)
        .unwrap();
    json!({
        "job_id": job_id,
        "schedule_at": at,
        "signed_event": note,
        "relays": ["wss://relay.primal.net", "wss://relay.ditto.pub"],
    })
}

fn random_job_id() -> String {
    Keys::generate().public_key().to_hex()
}

fn cancellation(author: &Keys, dvm: PublicKey, job: EventId) -> Event {
    EventBuilder::new(Kind::EventDeletion, "")
        .tags([Tag::event(job), Tag::parse(["k", "5905"]).unwrap(), Tag::public_key(dvm)])
        .finalize(author)
        .unwrap()
}

struct Report {
    failures: usize,
}

impl Report {
    fn check(&mut self, name: &str, ok: bool, detail: impl std::fmt::Display) {
        if !ok {
            self.failures += 1;
        }
        println!("{} {name}: {detail}", if ok { "PASS" } else { "FAIL" });
    }
}

async fn wait_feedback(ws: &mut Ws, client: &Keys, dvm: PublicKey) -> Option<String> {
    while let Some(msg) = next_json(ws).await {
        if msg[0] == "EVENT" && msg[1] == "fb" {
            let content = msg[2]["content"].as_str()?;
            let plain = nip44::decrypt(client.secret_key(), &dvm, content).ok()?;
            let v: Value = serde_json::from_str(&plain).ok()?;
            return v["status"].as_str().map(String::from);
        }
    }
    None
}

async fn scenario(report: &mut Report) {
    let _ = std::fs::remove_dir_all(DATA_DIR);
    let port = 47391;
    let dvm = start_dvm(port).await;
    let dvm_pk = dvm.keys.public_key();
    let base = format!("http://127.0.0.1:{port}");
    let client = Keys::generate();
    let now = Timestamp::now().as_secs();

    println!("\n== 1. One HTTP server: NIP-11, admin and websocket on the same port");
    let http = reqwest::Client::new();
    let nip11 = http.get(&base).header("Accept", "application/nostr+json").send().await.unwrap();
    let ct = nip11.headers().get("content-type").map(|v| v.to_str().unwrap().to_string());
    let doc: Value = nip11.json().await.unwrap();
    report.check("NIP-11", doc["pubkey"] == dvm_pk.to_hex(), format!("content-type {ct:?}, name {}", doc["name"]));
    let admin = http.get(format!("{base}/admin")).send().await.unwrap();
    report.check("admin route", admin.status() == 200, admin.text().await.unwrap());
    let mut ws = connect(&format!("ws://127.0.0.1:{port}")).await;
    report.check("websocket upgrade handed to LocalRelay", true, "connected");

    println!("\n== 2. Write policy decrypts and validates the 5905 before OK");
    let job_id = random_job_id();
    ws.send(Message::text(json!(["REQ", "fb", {"kinds": [7000], "#r": [job_id]}]).to_string())).await.unwrap();
    let _eose = next_json(&mut ws).await;

    let job = job_request(&client, dvm_pk, payload(&client, &job_id, now + 3600));
    let (ok, msg) = publish(&mut ws, &job).await;
    report.check("valid job accepted", ok, format!("OK {ok} {msg:?}"));
    let fb = wait_feedback(&mut ws, &client, dvm_pk).await;
    report.check("7000 feedback after save", fb.as_deref() == Some("scheduled"), format!("{fb:?}"));

    let (ok, msg) = publish(&mut ws, &job).await;
    report.check("duplicate job", ok && msg.starts_with("duplicate"), format!("OK {ok} {msg:?}"));

    let cases: Vec<(&str, Event)> = vec![
        ("past schedule_at", job_request(&client, dvm_pk, payload(&client, &random_job_id(), now - 3600))),
        ("too far in the future", job_request(&client, dvm_pk, payload(&client, &random_job_id(), now + MAX_HORIZON_SECS + 3600))),
        ("addressed to another DVM", job_request(&client, Keys::generate().public_key(), payload(&client, &random_job_id(), now + 60))
),
        ("bad job_id", job_request(&client, dvm_pk, payload(&client, "abc", now + 60))),
        ("tampered signed_event", {
            let mut p = payload(&client, &random_job_id(), now + 60);
            p["signed_event"]["content"] = json!("tampered");
            job_request(&client, dvm_pk, p)
        }),
        ("no target relays", {
            let mut p = payload(&client, &random_job_id(), now + 60);
            p["relays"] = json!([]);
            job_request(&client, dvm_pk, p)
        }),
        ("kind 1 note", EventBuilder::new(Kind::TextNote, "spam").finalize(&client).unwrap()),
    ];
    for (name, event) in cases {
        let (ok, msg) = publish(&mut ws, &event).await;
        report.check(&format!("rejected: {name}"), !ok, format!("OK {ok} {msg:?}"));
    }
    // Encrypted to another key but p-tagged to us: decryption must fail.
    let foreign = {
        let content = nip44::encrypt(client.secret_key(), &Keys::generate().public_key(), "{}", nip44::Version::V2).unwrap();
        EventBuilder::new(Kind::from(KIND_JOB), content)
            .tags([Tag::public_key(dvm_pk), Tag::parse(["encrypted"]).unwrap()])
            .finalize(&client)
            .unwrap()
    };
    let (ok, msg) = publish(&mut ws, &foreign).await;
    report.check("rejected: p-tagged to us, undecryptable", !ok, format!("OK {ok} {msg:?}"));

    println!("\n== 3. Cancellation (kind 5)");
    let stranger = Keys::generate();
    let (ok, msg) = publish(&mut ws, &cancellation(&stranger, dvm_pk, job.id)).await;
    report.check("stranger cannot cancel", !ok, format!("OK {ok} {msg:?}"));
    let (ok, msg) = publish(&mut ws, &cancellation(&client, dvm_pk, job.id)).await;
    report.check("author cancels", ok, format!("OK {ok} {msg:?}"));
    let fb = wait_feedback(&mut ws, &client, dvm_pk).await;
    report.check("cancelled feedback", fb.as_deref() == Some("cancelled"), format!("{fb:?}"));
    let left = query(&mut ws, json!({"ids": [job.id.to_hex()]})).await;
    report.check("cancelled 5905 gone from relay", left.is_empty(), format!("{} event(s)", left.len()));
    let (ok, msg) = publish(&mut ws, &job).await;
    report.check("cancelled job cannot be resubmitted", !ok, format!("OK {ok} {msg:?}"));

    println!("\n== 4. Jobs survive in the store (checked again by `cargo run -- boot`)");
    let kept_id = random_job_id();
    let kept = job_request(&client, dvm_pk, payload(&client, &kept_id, now + 7200));
    let (ok, msg) = publish(&mut ws, &kept).await;
    report.check("second job accepted", ok, format!("OK {ok} {msg:?}"));
    let mine = query(&mut ws, json!({"kinds": [KIND_JOB], "authors": [client.public_key().to_hex()]})).await;
    report.check("client lists its jobs (spec section 3)", mine.len() == 1, format!("{} job(s)", mine.len()));
    let stored = dvm.store.query(Filter::new().kind(Kind::from(KIND_JOB)).pubkey(dvm_pk)).await.unwrap();
    report.check("DVM rebuilds its queue from the store", stored.len() == 1, format!("{} job(s)", stored.len()));

    println!("\n== 5. NIP-42 relay URL check");
    let nip42_port = dvm.port + 1;
    let auth_relay = LocalRelay::builder()
        .port(nip42_port)
        .nip42(LocalRelayBuilderNip42::read())
        .build();
    auth_relay.run().await.unwrap();
    for host in ["127.0.0.1", "localhost"] {
        let url = format!("ws://{host}:{nip42_port}");
        let mut ws = connect(&url).await;
        ws.send(Message::text(json!(["REQ", "a", {"kinds": [1]}]).to_string())).await.unwrap();
        let mut challenge = None;
        while let Some(msg) = next_json(&mut ws).await {
            if msg[0] == "AUTH" {
                challenge = msg[1].as_str().map(String::from);
                break;
            }
        }
        let auth = EventBuilder::new(Kind::Authentication, "")
            .tags([
                Tag::parse(["relay", url.as_str()]).unwrap(),
                Tag::parse(["challenge", challenge.unwrap().as_str()]).unwrap(),
            ])
            .finalize(&client)
            .unwrap();
        ws.send(Message::text(json!(["AUTH", auth]).to_string())).await.unwrap();
        let mut result = None;
        while let Some(msg) = next_json(&mut ws).await {
            if msg[0] == "OK" {
                result = Some((msg[2].as_bool().unwrap(), msg[3].as_str().unwrap_or("").to_string()));
                break;
            }
        }
        let (ok, msg) = result.unwrap();
        let expected = host == "127.0.0.1";
        report.check(
            &format!("AUTH via {url}"),
            ok == expected,
            format!("OK {ok} {msg:?} (relay compares with {})", auth_relay.url().await),
        );
    }
}

async fn boot() {
    let dvm = start_dvm(47393).await;
    let jobs = dvm.store.query(Filter::new().kind(Kind::from(KIND_JOB)).pubkey(dvm.keys.public_key())).await.unwrap();
    println!("after restart, {} job(s) in the store:", jobs.len());
    for request in jobs {
        match parse_job(&dvm.keys, &request) {
            Ok(job) => println!("  {}", job.summary()),
            Err((_, e)) => println!("  unreadable job {}: {e}", request.id),
        }
    }
}

#[tokio::main]
async fn main() {
    if std::env::args().nth(1).as_deref() == Some("boot") {
        boot().await;
        return;
    }
    let mut report = Report { failures: 0 };
    scenario(&mut report).await;
    println!("\n{} failure(s)", report.failures);
    std::process::exit(if report.failures == 0 { 0 } else { 1 });
}
