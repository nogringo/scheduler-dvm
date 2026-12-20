use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use nostr::prelude::*;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use super::{Outcome, Proxy};
use crate::host::HostRelay;
use crate::net;
use crate::settings::SharedSettings;

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Reply = oneshot::Sender<Outcome>;

enum Command {
    Warm,
    Publish { event: Event, reply: Reply },
}

/// One long-lived connection per target relay, opened on demand and closed when idle.
pub struct Pool {
    actors: Mutex<HashMap<RelayUrl, mpsc::Sender<Command>>>,
    settings: SharedSettings,
    proxy: Option<Proxy>,
    /// Never goes through the pool.
    inside: Option<HostRelay>,
}

impl Pool {
    pub fn new(settings: SharedSettings, proxy: Option<Proxy>, inside: Option<HostRelay>) -> Self {
        Self { actors: Mutex::new(HashMap::new()), settings, proxy, inside }
    }

    fn inside(&self, url: &RelayUrl) -> Option<&HostRelay> {
        self.inside.as_ref().filter(|relay| relay.is_at(url))
    }

    fn actor(&self, url: &RelayUrl) -> mpsc::Sender<Command> {
        let mut actors = self.actors.lock().unwrap();
        if let Some(tx) = actors.get(url).filter(|tx| !tx.is_closed()) {
            return tx.clone();
        }
        let (tx, rx) = mpsc::channel(256);
        tokio::spawn(run_actor(url.clone(), rx, self.settings.clone(), self.proxy.clone()));
        actors.insert(url.clone(), tx.clone());
        tx
    }

    pub fn prewarm(&self, url: &RelayUrl) {
        if self.inside(url).is_some() {
            return;
        }
        let _ = self.actor(url).try_send(Command::Warm);
    }

    pub async fn publish(&self, url: &RelayUrl, event: &Event) -> Outcome {
        let limit = Duration::from_millis(self.settings.get().attempt_timeout_ms);
        if let Some(relay) = self.inside(url) {
            return timeout(limit, relay.publish(event.clone())).await.unwrap_or(Outcome::Timeout);
        }
        // An actor can exit for idleness right as a command reaches it: retry once on a fresh one.
        for _ in 0..2 {
            let (reply, answer) = oneshot::channel();
            let command = Command::Publish { event: event.clone(), reply };
            if self.actor(url).send(command).await.is_err() {
                continue;
            }
            return match timeout(limit, answer).await {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(_)) => continue,
                Err(_) => Outcome::Timeout,
            };
        }
        Outcome::Unreachable("connection closed".into())
    }
}

async fn run_actor(url: RelayUrl, mut rx: mpsc::Receiver<Command>, settings: SharedSettings, proxy: Option<Proxy>) {
    let mut conn: Option<Connection> = None;
    let mut last_used = Instant::now();

    loop {
        let idle = Duration::from_secs(settings.get().idle_connection_secs);

        let Some(connection) = conn.as_mut() else {
            let command = match timeout(idle, rx.recv()).await {
                Ok(Some(command)) => command,
                _ => return close(rx),
            };
            let connection = match connect(&url, &settings, proxy.as_ref()).await {
                Ok(ws) => conn.insert(Connection::new(ws)),
                Err(error) => {
                    // Everyone queued behind this attempt gets the same answer instead of reconnecting in turn.
                    fail(command, &error);
                    while let Ok(queued) = rx.try_recv() {
                        fail(queued, &error);
                    }
                    continue;
                }
            };
            if let Err(error) = handle(command, connection, &mut last_used).await {
                drop_connection(&mut conn, &error);
            }
            continue;
        };

        tokio::select! {
            command = rx.recv() => {
                let Some(command) = command else { return };
                if let Err(error) = handle(command, connection, &mut last_used).await {
                    drop_connection(&mut conn, &error);
                }
            }
            frame = connection.stream.next() => match frame {
                Some(Ok(Message::Text(text))) => {
                    if let Err(error) = connection.receive(&text, &url).await {
                        drop_connection(&mut conn, &error);
                    }
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                    drop_connection(&mut conn, "connection closed by the relay");
                }
                Some(Ok(_)) => {}
            },
            _ = sleep(Duration::from_secs(5)) => {
                connection.forget_abandoned();
                if connection.is_idle() && last_used.elapsed() > idle {
                    let _ = connection.sink.close().await;
                    return close(rx);
                }
            }
        }
    }
}

async fn handle(command: Command, connection: &mut Connection, last_used: &mut Instant) -> Result<(), String> {
    let Command::Publish { event, reply } = command else {
        return Ok(());
    };
    *last_used = Instant::now();
    connection.publish(event, vec![reply]).await
}

struct Connection {
    sink: SplitSink<Ws, Message>,
    stream: SplitStream<Ws>,
    sent: HashMap<EventId, Pending>,
    challenge: Option<String>,
    auth: AuthState,
    /// Refused with `auth-required:`, sent again once the relay accepts the AUTH.
    held: Vec<(Pending, String)>,
}

struct Pending {
    event: Event,
    replies: Vec<Reply>,
    /// Sent on an authenticated connection, so another `auth-required:` is final.
    authenticated: bool,
}

#[derive(PartialEq)]
enum AuthState {
    None,
    Sent(EventId),
    Accepted,
    Refused,
}

impl Connection {
    fn new(ws: Ws) -> Self {
        let (sink, stream) = ws.split();
        Self { sink, stream, sent: HashMap::new(), challenge: None, auth: AuthState::None, held: Vec::new() }
    }

    async fn send(&mut self, frame: Value) -> Result<(), String> {
        self.sink.send(Message::text(frame.to_string())).await.map_err(|e| format!("send failed: {e}"))
    }

    async fn publish(&mut self, event: Event, replies: Vec<Reply>) -> Result<(), String> {
        let frame = json!(["EVENT", event]);
        let authenticated = self.auth == AuthState::Accepted;
        self.sent
            .entry(event.id)
            .or_insert_with(|| Pending { event, replies: Vec::new(), authenticated })
            .replies
            .extend(replies);
        self.send(frame).await
    }

    async fn receive(&mut self, text: &str, url: &RelayUrl) -> Result<(), String> {
        let Ok(Value::Array(msg)) = serde_json::from_str::<Value>(text) else {
            return Ok(());
        };
        match msg.first().and_then(Value::as_str) {
            Some("AUTH") => {
                self.challenge = msg.get(1).and_then(Value::as_str).map(String::from);
                Ok(())
            }
            Some("OK") => {
                let (Some(id), Some(accepted)) = (
                    msg.get(1).and_then(Value::as_str).and_then(|id| EventId::from_hex(id).ok()),
                    msg.get(2).and_then(Value::as_bool),
                ) else {
                    return Ok(());
                };
                let message = msg.get(3).and_then(Value::as_str).unwrap_or_default().to_string();
                self.answered(id, accepted, message, url).await
            }
            _ => Ok(()),
        }
    }

    async fn answered(&mut self, id: EventId, accepted: bool, message: String, url: &RelayUrl) -> Result<(), String> {
        if self.auth == AuthState::Sent(id) {
            return self.authenticated(accepted, &message, url).await;
        }
        let Some(pending) = self.sent.remove(&id) else {
            return Ok(());
        };
        if accepted {
            pending.resolve(Outcome::Accepted(message));
        } else if pending.authenticated || MachineReadablePrefix::parse(&message) != Some(MachineReadablePrefix::AuthRequired) {
            pending.resolve(Outcome::Rejected(message));
        } else {
            return self.authenticate(pending, message, url).await;
        }
        Ok(())
    }

    /// NIP-42 with a throwaway key, never the DVM's, so target relays cannot tie what it publishes to it.
    async fn authenticate(&mut self, pending: Pending, refusal: String, url: &RelayUrl) -> Result<(), String> {
        match self.auth {
            AuthState::Accepted => return self.publish(pending.event, pending.replies).await,
            AuthState::Refused => {
                pending.resolve(Outcome::Rejected(refusal));
                return Ok(());
            }
            AuthState::Sent(_) => {
                self.held.push((pending, refusal));
                return Ok(());
            }
            AuthState::None => {}
        }
        // NIP-42 relays send their challenge before they refuse: without one there is nothing to answer.
        let Some(challenge) = self.challenge.clone() else {
            pending.resolve(Outcome::Rejected(refusal));
            return Ok(());
        };
        let auth = nip42::ClientAuthentication::new(challenge, url.clone())
            .into_event_builder()
            .finalize(&Keys::generate())
            .map_err(|e| format!("AUTH signing failed: {e}"))?;
        self.auth = AuthState::Sent(auth.id);
        self.held.push((pending, refusal));
        self.send(json!(["AUTH", auth])).await
    }

    async fn authenticated(&mut self, accepted: bool, message: &str, url: &RelayUrl) -> Result<(), String> {
        let mut held = std::mem::take(&mut self.held).into_iter();
        if !accepted {
            tracing::info!("{url} refused the AUTH: {message}");
            self.auth = AuthState::Refused;
            for (pending, refusal) in held {
                pending.resolve(Outcome::Rejected(refusal));
            }
            return Ok(());
        }
        self.auth = AuthState::Accepted;
        while let Some((pending, _)) = held.next() {
            if let Err(error) = self.publish(pending.event, pending.replies).await {
                self.held.extend(held);
                return Err(error);
            }
        }
        Ok(())
    }

    fn forget_abandoned(&mut self) {
        self.sent.retain(|_, pending| pending.keep_open());
        self.held.retain_mut(|(pending, _)| pending.keep_open());
    }

    fn is_idle(&self) -> bool {
        self.sent.is_empty() && self.held.is_empty()
    }
}

impl Pending {
    fn resolve(self, outcome: Outcome) {
        for reply in self.replies {
            let _ = reply.send(outcome.clone());
        }
    }

    /// Drops the replies nobody waits for anymore, and says whether some are left.
    fn keep_open(&mut self) -> bool {
        self.replies.retain(|r| !r.is_closed());
        !self.replies.is_empty()
    }
}

fn fail(command: Command, error: &str) {
    if let Command::Publish { reply, .. } = command {
        let _ = reply.send(Outcome::Unreachable(error.to_string()));
    }
}

fn drop_connection(conn: &mut Option<Connection>, error: &str) {
    let Some(connection) = conn.take() else {
        return;
    };
    let held = connection.held.into_iter().map(|(pending, _)| pending);
    for pending in connection.sent.into_values().chain(held) {
        pending.resolve(Outcome::Unreachable(error.to_string()));
    }
}

fn close(mut rx: mpsc::Receiver<Command>) {
    rx.close();
    while let Ok(command) = rx.try_recv() {
        drop(command);
    }
}

async fn connect(url: &RelayUrl, settings: &SharedSettings, proxy: Option<&Proxy>) -> Result<Ws, String> {
    let settings = settings.get();
    let limit = Duration::from_millis(settings.connect_timeout_ms);
    let target = net::target(url.as_str()).ok_or("unsupported relay url")?;

    let addrs: Vec<SocketAddr> = timeout(limit, tokio::net::lookup_host((target.host.as_str(), target.port)))
        .await
        .map_err(|_| "dns timeout".to_string())?
        .map_err(|e| format!("dns error: {e}"))?
        .collect();
    let mut allowed: Vec<SocketAddr> = addrs
        .into_iter()
        .filter(|a| settings.allow_private_relays || net::is_public(a.ip()))
        .collect();
    if allowed.is_empty() {
        return Err("no public address for this relay".into());
    }
    if proxy.is_some() {
        // Tor exits reach IPv4 more reliably than IPv6.
        allowed.sort_by_key(SocketAddr::is_ipv6);
    }

    // Connect to the address we checked, so DNS rebinding cannot swap it afterwards.
    let mut last_error = String::from("connection failed");
    for addr in allowed {
        let stream = match proxy {
            Some(proxy) => proxy.connect(addr, limit).await,
            None => match timeout(limit, TcpStream::connect(addr)).await {
                Ok(Ok(stream)) => Ok(stream),
                Ok(Err(e)) => Err(format!("connection failed: {e}")),
                Err(_) => Err("connection timeout".into()),
            },
        };
        match stream {
            Ok(stream) => {
                return match timeout(limit, tokio_tungstenite::client_async_tls(url.as_str(), stream)).await {
                    Ok(Ok((ws, _))) => Ok(ws),
                    Ok(Err(e)) => Err(format!("websocket handshake failed: {e}")),
                    Err(_) => Err("websocket handshake timeout".into()),
                };
            }
            Err(error) => last_error = error,
        }
    }
    Err(last_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::Settings;

    #[tokio::test]
    #[ignore = "needs network access"]
    async fn connects_to_a_public_relay_over_tls() {
        let settings = SharedSettings::new(Settings::default());
        let url = RelayUrl::parse("wss://relay.primal.net").unwrap();
        let mut ws = connect(&url, &settings, None).await.expect("tls handshake");
        ws.close(None).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs Tor listening on 127.0.0.1:9050"]
    async fn connects_to_a_public_relay_through_tor() {
        let settings = SharedSettings::new(Settings { connect_timeout_ms: 30_000, ..Settings::default() });
        let proxy = Proxy::parse("socks5://127.0.0.1:9050").unwrap();
        let url = RelayUrl::parse("wss://relay.primal.net").unwrap();
        let mut ws = connect(&url, &settings, Some(&proxy)).await.expect("handshake through tor");
        ws.close(None).await.unwrap();
    }

    #[tokio::test]
    async fn refuses_hosts_resolving_to_private_addresses() {
        let settings = SharedSettings::new(Settings::default());
        let url = RelayUrl::parse("ws://localhost:7777").unwrap();
        assert_eq!(connect(&url, &settings, None).await.unwrap_err(), "no public address for this relay");
    }
}
