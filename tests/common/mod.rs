#![allow(dead_code)]

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use nostr::nips::nip44;
use nostr::prelude::*;
use scheduler_dvm::Dvm;
use scheduler_dvm::clock::{SharedClock, SystemClock};
use scheduler_dvm::config::{AdminConfig, Config};
use scheduler_dvm::jobs::job_request_kind;
use scheduler_dvm::settings::Settings;
use scheduler_dvm::store::{JobRow, Store};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

pub fn now() -> u64 {
    now_ms() / 1000
}

/// Fast retries, short timeouts, relays on 127.0.0.1, and never a public relay.
pub fn test_settings() -> Settings {
    Settings {
        allow_private_relays: true,
        prewarm_secs: 2,
        connect_timeout_ms: 500,
        attempt_timeout_ms: 1_000,
        retry_delays_ms: vec![200, 400],
        intake_relays: vec![],
        announce_relays: vec![],
        intake_margin_secs: 60,
        negentropy_interval_secs: 1,
        ..Settings::default()
    }
}

pub async fn sleep_until_ms(at_ms: u64) {
    let now = now_ms();
    if at_ms > now {
        tokio::time::sleep(Duration::from_millis(at_ms - now)).await;
    }
}

pub async fn eventually<F, Fut>(timeout: Duration, mut check: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if check().await {
            return true;
        }
        if tokio::time::Instant::now() > deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// Target relays

#[derive(Clone, Debug)]
pub enum Reply {
    Accept,
    Reject(&'static str),
    Silent,
}

/// A relay the DVM publishes to. Replies follow the script, then the fallback.
#[derive(Clone)]
pub struct TargetRelay {
    pub url: String,
    received: Arc<Mutex<Vec<(Event, u64)>>>,
    script: Arc<Mutex<VecDeque<Reply>>>,
    fallback: Reply,
}

impl TargetRelay {
    pub async fn start(fallback: Reply) -> Self {
        Self::scripted(vec![], fallback).await
    }

    pub async fn scripted(script: Vec<Reply>, fallback: Reply) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay = Self {
            url: format!("ws://{}", listener.local_addr().unwrap()),
            received: Arc::default(),
            script: Arc::new(Mutex::new(script.into())),
            fallback,
        };
        let server = relay.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let server = server.clone();
                tokio::spawn(async move { server.serve(stream).await });
            }
        });
        relay
    }

    async fn serve(&self, stream: TcpStream) {
        let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
            return;
        };
        while let Some(Ok(msg)) = ws.next().await {
            let Message::Text(text) = msg else { continue };
            let Ok(value) = serde_json::from_str::<Value>(&text) else { continue };
            if value[0] != "EVENT" {
                continue;
            }
            let Ok(event) = serde_json::from_value::<Event>(value[1].clone()) else { continue };
            self.received.lock().unwrap().push((event.clone(), now_ms()));
            let reply = self.script.lock().unwrap().pop_front().unwrap_or_else(|| self.fallback.clone());
            let ok = match reply {
                Reply::Accept => json!(["OK", event.id, true, ""]),
                Reply::Reject(message) => json!(["OK", event.id, false, message]),
                Reply::Silent => continue,
            };
            if ws.send(Message::text(ok.to_string())).await.is_err() {
                return;
            }
        }
    }

    /// When each copy of the event arrived, in ms.
    pub fn received(&self, id: &EventId) -> Vec<u64> {
        self.received.lock().unwrap().iter().filter(|(e, _)| &e.id == id).map(|(_, at)| *at).collect()
    }

    pub fn events(&self) -> Vec<Event> {
        self.received.lock().unwrap().iter().map(|(e, _)| e.clone()).collect()
    }

    pub async fn wait_for(&self, id: &EventId, timeout: Duration) -> Option<u64> {
        let found = eventually(timeout, || async { !self.received(id).is_empty() }).await;
        found.then(|| self.received(id)[0])
    }
}

pub async fn unreachable_url() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    format!("ws://{addr}")
}

// The DVM under test

pub fn test_config(dir: &Path, listen: SocketAddr) -> Config {
    Config {
        listen,
        public_url: "wss://dvm.example.com".into(),
        data_dir: dir.to_path_buf(),
        secret_key_file: None,
        admins: vec![],
        trust_proxy_headers: false,
        admin: AdminConfig::default(),
    }
}

pub async fn seed_settings(data_dir: &Path, settings: &Settings) {
    std::fs::create_dir_all(data_dir).unwrap();
    let store = Store::open(&data_dir.join("state.sqlite")).await.unwrap();
    store.save_settings(settings).await.unwrap();
    store.close().await;
}

pub struct TestDvm {
    pub dvm: Dvm,
    pub dir: TempDir,
    pub url: String,
    pub http: String,
}

impl TestDvm {
    pub async fn start(settings: Settings) -> Self {
        Self::start_with_clock(settings, Arc::new(SystemClock)).await
    }

    pub async fn start_with_keys(settings: Settings, keys: Keys) -> Self {
        Self::launch(settings, Arc::new(SystemClock), keys).await
    }

    pub async fn start_with_clock(settings: Settings, clock: SharedClock) -> Self {
        Self::launch(settings, clock, Keys::generate()).await
    }

    async fn launch(settings: Settings, clock: SharedClock, keys: Keys) -> Self {
        let dir = tempfile::tempdir().unwrap();
        seed_settings(dir.path(), &settings).await;
        let config = test_config(dir.path(), "127.0.0.1:0".parse().unwrap());
        let dvm = scheduler_dvm::start(&config, keys, clock).await.unwrap();
        let url = format!("ws://{}", dvm.addr);
        let http = format!("http://{}", dvm.addr);
        Self { dvm, dir, url, http }
    }

    pub fn pubkey(&self) -> PublicKey {
        self.dvm.keys.public_key()
    }

    pub async fn client(&self, keys: &Keys) -> Client {
        Client::connect(&self.url, self.pubkey(), keys.clone()).await
    }

    pub async fn job(&self, request_id: &EventId) -> JobRow {
        self.dvm.store.job(request_id).await.unwrap().expect("job row")
    }
}

// A Nostr client speaking raw JSON, to see the exact relay answers

pub struct Client {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    pub keys: Keys,
    dvm: PublicKey,
    subs: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedbackEntry {
    pub created_at: u64,
    pub status: String,
    pub message: Option<String>,
}

impl Client {
    pub async fn connect(url: &str, dvm: PublicKey, keys: Keys) -> Self {
        let (ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        Self { ws, keys, dvm, subs: 0 }
    }

    async fn next_json(&mut self) -> Option<Value> {
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(5), self.ws.next()).await.ok()??.ok()?;
            if let Message::Text(text) = frame {
                return serde_json::from_str(&text).ok();
            }
        }
    }

    pub async fn publish(&mut self, event: &Event) -> (bool, String) {
        self.ws.send(Message::text(json!(["EVENT", event]).to_string())).await.unwrap();
        while let Some(msg) = self.next_json().await {
            if msg[0] == "OK" && msg[1] == event.id.to_hex() {
                return (msg[2].as_bool().unwrap(), msg[3].as_str().unwrap_or_default().to_string());
            }
        }
        panic!("no OK for {}", event.id);
    }

    /// Stored events, or the CLOSED message when the relay refuses the filter.
    pub async fn query(&mut self, filter: Value) -> Result<Vec<Event>, String> {
        self.subs += 1;
        let sub = format!("q{}", self.subs);
        self.ws.send(Message::text(json!(["REQ", sub, filter]).to_string())).await.unwrap();
        let mut events = Vec::new();
        while let Some(msg) = self.next_json().await {
            if msg[1] != sub.as_str() {
                continue;
            }
            match msg[0].as_str() {
                Some("EVENT") => events.push(serde_json::from_value(msg[2].clone()).unwrap()),
                Some("EOSE") => break,
                Some("CLOSED") => return Err(msg[2].as_str().unwrap_or_default().to_string()),
                _ => {}
            }
        }
        let _ = self.ws.send(Message::text(json!(["CLOSE", sub]).to_string())).await;
        Ok(events)
    }

    pub async fn feedback(&mut self, job_id: &str) -> Vec<FeedbackEntry> {
        let events = self.query(json!({ "kinds": [7000], "#r": [job_id] })).await.unwrap();
        let mut entries: Vec<FeedbackEntry> = events
            .iter()
            .map(|e| {
                assert_eq!(e.pubkey, self.dvm);
                assert!(e.tags.public_keys().next().is_none(), "7000 must not carry a p tag");
                let plain = nip44::decrypt(self.keys.secret_key(), &self.dvm, &e.content).unwrap();
                let body: Value = serde_json::from_str(&plain).unwrap();
                FeedbackEntry {
                    created_at: e.created_at.as_secs(),
                    status: body["status"].as_str().unwrap().to_string(),
                    message: body["message"].as_str().map(String::from),
                }
            })
            .collect();
        entries.sort_by_key(|e| e.created_at);
        entries
    }

    pub async fn latest_feedback(&mut self, job_id: &str) -> Option<FeedbackEntry> {
        self.feedback(job_id).await.pop()
    }

    /// Waits until the newest 7000 for the job has this status.
    pub async fn wait_feedback(&mut self, job_id: &str, status: &str, timeout: Duration) -> Option<FeedbackEntry> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(entry) = self.latest_feedback(job_id).await
                && entry.status == status {
                    return Some(entry);
                }
            if tokio::time::Instant::now() > deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

// Event builders

pub fn new_job_id() -> String {
    Keys::generate().public_key().to_hex()
}

pub fn note(author: &Keys, text: &str) -> Event {
    EventBuilder::new(Kind::TextNote, text).finalize(author).unwrap()
}

pub fn payload(job_id: &str, at: u64, event: &Event, relays: &[&str]) -> Value {
    json!({ "job_id": job_id, "schedule_at": at, "signed_event": event, "relays": relays })
}

pub fn job_request(client: &Keys, dvm: &PublicKey, payload: &Value) -> Event {
    job_request_at(client, dvm, payload, Timestamp::now())
}

pub fn job_request_at(client: &Keys, dvm: &PublicKey, payload: &Value, created_at: Timestamp) -> Event {
    let content = nip44::encrypt(client.secret_key(), dvm, payload.to_string(), nip44::Version::V2).unwrap();
    EventBuilder::new(job_request_kind(), content)
        .tags([Tag::public_key(*dvm), Tag::parse(["encrypted"]).unwrap()])
        .custom_created_at(created_at)
        .finalize(client)
        .unwrap()
}

pub fn cancellation(author: &Keys, dvm: &PublicKey, request: &EventId) -> Event {
    EventBuilder::new(Kind::EventDeletion, "")
        .tags([Tag::event(*request), Tag::parse(["k", "5905"]).unwrap(), Tag::public_key(*dvm)])
        .finalize(author)
        .unwrap()
}
