#![allow(dead_code)]

use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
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
use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

/// What a target relay asks of NIP-42 before it takes an event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthRule {
    None,
    AnyKey,
    Author,
}

/// A relay the DVM publishes to. Replies follow the script, then the fallback.
#[derive(Clone)]
pub struct TargetRelay {
    pub url: String,
    received: Arc<Mutex<Vec<(Event, u64)>>>,
    authenticated: Arc<Mutex<Vec<PublicKey>>>,
    script: Arc<Mutex<VecDeque<Reply>>>,
    fallback: Reply,
    auth: AuthRule,
}

impl TargetRelay {
    pub async fn start(fallback: Reply) -> Self {
        Self::scripted(vec![], fallback).await
    }

    pub async fn scripted(script: Vec<Reply>, fallback: Reply) -> Self {
        Self::launch(script, fallback, AuthRule::None).await
    }

    /// Refuses events with `auth-required:` until the rule is met, sending a challenge first.
    pub async fn with_auth(auth: AuthRule, fallback: Reply) -> Self {
        Self::launch(vec![], fallback, auth).await
    }

    async fn launch(script: Vec<Reply>, fallback: Reply, auth: AuthRule) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay = Self {
            url: format!("ws://{}", listener.local_addr().unwrap()),
            received: Arc::default(),
            authenticated: Arc::default(),
            script: Arc::new(Mutex::new(script.into())),
            fallback,
            auth,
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
        let challenge = new_job_id();
        let mut signer: Option<PublicKey> = None;
        while let Some(Ok(msg)) = ws.next().await {
            let Message::Text(text) = msg else { continue };
            let Ok(value) = serde_json::from_str::<Value>(&text) else { continue };
            let Ok(event) = serde_json::from_value::<Event>(value[1].clone()) else { continue };
            let frames = match value[0].as_str() {
                Some("AUTH") => {
                    let url = RelayUrl::parse(&self.url).unwrap();
                    let valid = event.verify().is_ok() && nip42::is_valid_auth_event(&event, &url, &challenge);
                    if valid {
                        signer = Some(event.pubkey);
                        self.authenticated.lock().unwrap().push(event.pubkey);
                    }
                    vec![json!(["OK", event.id, valid, if valid { "" } else { "invalid: bad AUTH" }])]
                }
                Some("EVENT") => {
                    self.received.lock().unwrap().push((event.clone(), now_ms()));
                    let allowed = match self.auth {
                        AuthRule::None => true,
                        AuthRule::AnyKey => signer.is_some(),
                        AuthRule::Author => signer == Some(event.pubkey),
                    };
                    if !allowed {
                        vec![json!(["AUTH", challenge]), json!(["OK", event.id, false, "auth-required: authenticate first"])]
                    } else {
                        match self.script.lock().unwrap().pop_front().unwrap_or_else(|| self.fallback.clone()) {
                            Reply::Accept => vec![json!(["OK", event.id, true, ""])],
                            Reply::Reject(message) => vec![json!(["OK", event.id, false, message])],
                            Reply::Silent => vec![],
                        }
                    }
                }
                _ => continue,
            };
            for frame in frames {
                if ws.send(Message::text(frame.to_string())).await.is_err() {
                    return;
                }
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

    /// The pubkeys that passed NIP-42 on this relay.
    pub fn authenticated(&self) -> Vec<PublicKey> {
        self.authenticated.lock().unwrap().clone()
    }

    pub async fn wait_for(&self, id: &EventId, timeout: Duration) -> Option<u64> {
        let found = eventually(timeout, || async { !self.received(id).is_empty() }).await;
        found.then(|| self.received(id)[0])
    }
}

/// A SOCKS5 proxy that records the username and target of each connection.
#[derive(Clone)]
pub struct SocksProxy {
    pub url: String,
    connections: Arc<Mutex<Vec<(String, SocketAddr)>>>,
}

impl SocksProxy {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = Self { url: format!("socks5://{}", listener.local_addr().unwrap()), connections: Arc::default() };
        let server = proxy.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let server = server.clone();
                tokio::spawn(async move { server.serve(stream).await });
            }
        });
        proxy
    }

    async fn serve(&self, mut client: TcpStream) -> std::io::Result<()> {
        let mut greeting = [0u8; 2];
        client.read_exact(&mut greeting).await?;
        let mut methods = vec![0u8; greeting[1] as usize];
        client.read_exact(&mut methods).await?;
        let mut username = String::new();
        if methods.contains(&2) {
            client.write_all(&[5, 2]).await?;
            let [_version, length] = [client.read_u8().await?, client.read_u8().await?];
            let mut user = vec![0u8; length as usize];
            client.read_exact(&mut user).await?;
            let mut password = vec![0u8; client.read_u8().await? as usize];
            client.read_exact(&mut password).await?;
            username = String::from_utf8_lossy(&user).into_owned();
            client.write_all(&[1, 0]).await?;
        } else {
            client.write_all(&[5, 0]).await?;
        }
        let mut request = [0u8; 4];
        client.read_exact(&mut request).await?;
        let ip = match request[3] {
            1 => IpAddr::from(client.read_u32().await?.to_be_bytes()),
            4 => IpAddr::from(client.read_u128().await?.to_be_bytes()),
            // A hostname would reach the proxy unchecked: refused (address type not supported).
            _ => return client.write_all(&[5, 8, 0, 1, 0, 0, 0, 0, 0, 0]).await,
        };
        let target = SocketAddr::new(ip, client.read_u16().await?);
        self.connections.lock().unwrap().push((username, target));
        let mut upstream = TcpStream::connect(target).await?;
        client.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0]).await?;
        tokio::io::copy_bidirectional(&mut client, &mut upstream).await.map(|_| ())
    }

    pub fn connections(&self) -> Vec<(String, SocketAddr)> {
        self.connections.lock().unwrap().clone()
    }
}

pub async fn unreachable_url() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    format!("ws://{addr}")
}

// The DVM under test

/// What NIP-42 AUTH events must name, whatever address the socket reached.
pub const PUBLIC_URL: &str = "wss://dvm.example.com";

pub fn test_config(dir: &Path, listen: SocketAddr) -> Config {
    Config {
        listen,
        public_url: PUBLIC_URL.into(),
        data_dir: dir.to_path_buf(),
        secret_key_file: None,
        admins: vec![],
        trust_proxy_headers: false,
        metrics_token: None,
        publish_proxy: None,
        unlisted: false,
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
        Self::launch(settings, Arc::new(SystemClock), keys, |_| {}).await
    }

    pub async fn start_with_clock(settings: Settings, clock: SharedClock) -> Self {
        Self::launch(settings, clock, Keys::generate(), |_| {}).await
    }

    pub async fn start_with_config(settings: Settings, tweak: impl FnOnce(&mut Config)) -> Self {
        Self::launch(settings, Arc::new(SystemClock), Keys::generate(), tweak).await
    }

    /// With these admins, and a chance to adjust the static config.
    pub async fn start_admin(settings: Settings, admins: &[&Keys], tweak: impl FnOnce(&mut Config)) -> Self {
        let admins: Vec<String> = admins.iter().map(|k| k.public_key().to_bech32().unwrap()).collect();
        Self::launch(settings, Arc::new(SystemClock), Keys::generate(), |config| {
            config.admins = admins;
            tweak(config);
        })
        .await
    }

    async fn launch(settings: Settings, clock: SharedClock, keys: Keys, tweak: impl FnOnce(&mut Config)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        seed_settings(dir.path(), &settings).await;
        let mut config = test_config(dir.path(), "127.0.0.1:0".parse().unwrap());
        tweak(&mut config);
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

// The admin API, as the browser app uses it

/// What NIP-98 `u` tags name for the test config's `wss://dvm.example.com`.
pub const HTTP_BASE: &str = "https://dvm.example.com";

pub fn nip98(keys: &Keys, url: &str, method: &str, body: Option<&[u8]>, created_at: Timestamp) -> String {
    use base64::Engine;
    use sha2::Digest;
    let mut tags = vec![Tag::parse(["u", url]).unwrap(), Tag::parse(["method", method]).unwrap()];
    if let Some(body) = body {
        tags.push(Tag::parse(["payload", &hex::encode(sha2::Sha256::digest(body))]).unwrap());
    }
    let event = EventBuilder::new(Kind::HttpAuth, "").tags(tags).custom_created_at(created_at).finalize(keys).unwrap();
    format!("Nostr {}", base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&event).unwrap()))
}

pub struct AdminClient {
    http: reqwest::Client,
    base: String,
    pub cookie: Option<String>,
}

pub type ApiReply = (u16, Value);

impl AdminClient {
    pub fn new(t: &TestDvm) -> Self {
        Self { http: reqwest::Client::new(), base: t.http.clone(), cookie: None }
    }

    async fn read(response: reqwest::Response) -> (u16, Value, Option<String>) {
        let status = response.status().as_u16();
        let cookie = response.headers().get("set-cookie").map(|v| v.to_str().unwrap().to_string());
        let text = response.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap_or(Value::String(text)), cookie)
    }

    pub async fn login_with(&mut self, authorization: Option<String>) -> (u16, Value, Option<String>) {
        let mut req = self.http.post(format!("{}/api/admin/login", self.base));
        if let Some(auth) = authorization {
            req = req.header("Authorization", auth);
        }
        let (status, body, set_cookie) = Self::read(req.send().await.unwrap()).await;
        if let Some(c) = &set_cookie {
            self.cookie = c.split(';').next().map(String::from).filter(|c| !c.ends_with('='));
        }
        (status, body, set_cookie)
    }

    pub async fn login(&mut self, keys: &Keys) {
        let auth = nip98(keys, &format!("{HTTP_BASE}/api/admin/login"), "POST", None, Timestamp::now());
        let (status, body, _) = self.login_with(Some(auth)).await;
        assert_eq!(status, 200, "{body}");
    }

    fn with_cookie(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.cookie {
            Some(cookie) => req.header("Cookie", cookie),
            None => req,
        }
    }

    pub async fn get(&self, path: &str) -> ApiReply {
        let req = self.with_cookie(self.http.get(format!("{}{path}", self.base)));
        let (status, body, _) = Self::read(req.send().await.unwrap()).await;
        (status, body)
    }

    pub async fn send(&self, method: reqwest::Method, path: &str, body: Option<Value>) -> ApiReply {
        let mut req = self
            .with_cookie(self.http.request(method, format!("{}{path}", self.base)))
            .header("X-Requested-With", "scheduler-dvm");
        if let Some(body) = body {
            req = req.json(&body);
        }
        let (status, body, _) = Self::read(req.send().await.unwrap()).await;
        (status, body)
    }

    pub async fn post(&self, path: &str, body: Option<Value>) -> ApiReply {
        self.send(reqwest::Method::POST, path, body).await
    }

    pub async fn put(&self, path: &str, body: Value) -> ApiReply {
        self.send(reqwest::Method::PUT, path, Some(body)).await
    }

    pub async fn delete(&self, path: &str) -> ApiReply {
        self.send(reqwest::Method::DELETE, path, None).await
    }

    pub async fn nip86(&self, keys: &Keys, url: &str, method: &str, params: Value) -> ApiReply {
        let body = serde_json::to_vec(&json!({ "method": method, "params": params })).unwrap();
        let auth = nip98(keys, url, "POST", Some(&body), Timestamp::now());
        let req = self
            .http
            .post(format!("{}/", self.base))
            .header("Content-Type", "application/nostr+json+rpc")
            .header("Authorization", auth)
            .body(body);
        let (status, body, _) = Self::read(req.send().await.unwrap()).await;
        (status, body)
    }

    pub async fn nip11(&self) -> Value {
        let response = self.http.get(&self.base).header("Accept", "application/nostr+json").send().await.unwrap();
        response.json().await.unwrap()
    }
}

// A Nostr client speaking raw JSON, to see the exact relay answers

pub struct Client {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    pub keys: Keys,
    dvm: PublicKey,
    subs: u32,
    challenge: Option<String>,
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
        Self { ws, keys, dvm, subs: 0, challenge: None }
    }

    async fn next_json(&mut self) -> Option<Value> {
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(5), self.ws.next()).await.ok()??.ok()?;
            if let Message::Text(text) = frame {
                let msg: Value = serde_json::from_str(&text).ok()?;
                if msg[0] == "AUTH" {
                    self.challenge = msg[1].as_str().map(String::from);
                }
                return Some(msg);
            }
        }
    }

    async fn wait_ok(&mut self, id: &EventId) -> (bool, String) {
        while let Some(msg) = self.next_json().await {
            if msg[0] == "OK" && msg[1] == id.to_hex() {
                return (msg[2].as_bool().unwrap(), msg[3].as_str().unwrap_or_default().to_string());
            }
        }
        panic!("no OK for {id}");
    }

    pub async fn publish(&mut self, event: &Event) -> (bool, String) {
        self.ws.send(Message::text(json!(["EVENT", event]).to_string())).await.unwrap();
        self.wait_ok(&event.id).await
    }

    /// Answers the last AUTH challenge the relay sent, naming `relay` in the event.
    pub async fn authenticate(&mut self, relay: &str) -> (bool, String) {
        let challenge = self.challenge.clone().expect("no AUTH challenge received");
        let event = nip42::ClientAuthentication::new(challenge, RelayUrl::parse(relay).unwrap())
            .into_event_builder()
            .finalize(&self.keys)
            .unwrap();
        self.ws.send(Message::text(json!(["AUTH", event]).to_string())).await.unwrap();
        let (ok, msg) = self.wait_ok(&event.id).await;
        if ok {
            self.challenge = None;
        }
        (ok, msg)
    }

    /// Authenticates the way a client reacts to `auth-required:`.
    pub async fn auth(&mut self) {
        if self.challenge.is_none() {
            let me = self.keys.public_key();
            let closed = self.query(json!({ "kinds": [5905], "authors": [me] })).await.unwrap_err();
            assert!(closed.starts_with("auth-required:"), "{closed}");
        }
        let (ok, msg) = self.authenticate(PUBLIC_URL).await;
        assert!(ok, "{msg}");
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
