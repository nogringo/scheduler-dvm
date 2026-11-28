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

use super::Outcome;
use crate::net;
use crate::settings::SharedSettings;

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

enum Command {
    Warm,
    Publish { event: Event, reply: oneshot::Sender<Outcome> },
}

/// One long-lived connection per target relay, opened on demand and closed when idle.
pub struct Pool {
    actors: Mutex<HashMap<RelayUrl, mpsc::Sender<Command>>>,
    settings: SharedSettings,
}

impl Pool {
    pub fn new(settings: SharedSettings) -> Self {
        Self { actors: Mutex::new(HashMap::new()), settings }
    }

    fn actor(&self, url: &RelayUrl) -> mpsc::Sender<Command> {
        let mut actors = self.actors.lock().unwrap();
        if let Some(tx) = actors.get(url).filter(|tx| !tx.is_closed()) {
            return tx.clone();
        }
        let (tx, rx) = mpsc::channel(256);
        tokio::spawn(run_actor(url.clone(), rx, self.settings.clone()));
        actors.insert(url.clone(), tx.clone());
        tx
    }

    pub fn prewarm(&self, url: &RelayUrl) {
        let _ = self.actor(url).try_send(Command::Warm);
    }

    pub async fn publish(&self, url: &RelayUrl, event: &Event) -> Outcome {
        let limit = Duration::from_millis(self.settings.get().attempt_timeout_ms);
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

async fn run_actor(url: RelayUrl, mut rx: mpsc::Receiver<Command>, settings: SharedSettings) {
    let mut waiting: HashMap<EventId, Vec<oneshot::Sender<Outcome>>> = HashMap::new();
    let mut conn: Option<(SplitSink<Ws, Message>, SplitStream<Ws>)> = None;
    let mut last_used = Instant::now();

    loop {
        let idle = Duration::from_secs(settings.get().idle_connection_secs);

        let Some((sink, stream)) = conn.as_mut() else {
            let command = match timeout(idle, rx.recv()).await {
                Ok(Some(command)) => command,
                _ => return close(rx),
            };
            match connect(&url, &settings).await {
                Ok(ws) => conn = Some(ws.split()),
                Err(error) => {
                    // Everyone queued behind this attempt gets the same answer instead of reconnecting in turn.
                    fail(command, &error);
                    while let Ok(queued) = rx.try_recv() {
                        fail(queued, &error);
                    }
                    continue;
                }
            }
            let (sink, _) = conn.as_mut().unwrap();
            if let Err(error) = handle(command, sink, &mut waiting, &mut last_used).await {
                drop_connection(&mut conn, &mut waiting, &error);
            }
            continue;
        };

        tokio::select! {
            command = rx.recv() => {
                let Some(command) = command else { return };
                if let Err(error) = handle(command, sink, &mut waiting, &mut last_used).await {
                    drop_connection(&mut conn, &mut waiting, &error);
                }
            }
            frame = stream.next() => match frame {
                Some(Ok(Message::Text(text))) => resolve(&text, &mut waiting),
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                    drop_connection(&mut conn, &mut waiting, "connection closed by the relay");
                }
                Some(Ok(_)) => {}
            },
            _ = sleep(Duration::from_secs(5)) => {
                waiting.retain(|_, replies| {
                    replies.retain(|r| !r.is_closed());
                    !replies.is_empty()
                });
                if waiting.is_empty() && last_used.elapsed() > idle {
                    let _ = sink.close().await;
                    return close(rx);
                }
            }
        }
    }
}

async fn handle(
    command: Command,
    sink: &mut SplitSink<Ws, Message>,
    waiting: &mut HashMap<EventId, Vec<oneshot::Sender<Outcome>>>,
    last_used: &mut Instant,
) -> Result<(), String> {
    let Command::Publish { event, reply } = command else {
        return Ok(());
    };
    *last_used = Instant::now();
    let frame = json!(["EVENT", event]).to_string();
    if let Err(e) = sink.send(Message::text(frame)).await {
        let error = format!("send failed: {e}");
        let _ = reply.send(Outcome::Unreachable(error.clone()));
        return Err(error);
    }
    waiting.entry(event.id).or_default().push(reply);
    Ok(())
}

fn resolve(text: &str, waiting: &mut HashMap<EventId, Vec<oneshot::Sender<Outcome>>>) {
    let Ok(Value::Array(msg)) = serde_json::from_str::<Value>(text) else {
        return;
    };
    if msg.first().and_then(Value::as_str) != Some("OK") {
        return;
    }
    let (Some(id), Some(accepted)) = (
        msg.get(1).and_then(Value::as_str).and_then(|id| EventId::from_hex(id).ok()),
        msg.get(2).and_then(Value::as_bool),
    ) else {
        return;
    };
    let message = msg.get(3).and_then(Value::as_str).unwrap_or_default().to_string();
    for reply in waiting.remove(&id).unwrap_or_default() {
        let outcome = if accepted { Outcome::Accepted(message.clone()) } else { Outcome::Rejected(message.clone()) };
        let _ = reply.send(outcome);
    }
}

fn fail(command: Command, error: &str) {
    if let Command::Publish { reply, .. } = command {
        let _ = reply.send(Outcome::Unreachable(error.to_string()));
    }
}

fn drop_connection(
    conn: &mut Option<(SplitSink<Ws, Message>, SplitStream<Ws>)>,
    waiting: &mut HashMap<EventId, Vec<oneshot::Sender<Outcome>>>,
    error: &str,
) {
    *conn = None;
    for (_, replies) in waiting.drain() {
        for reply in replies {
            let _ = reply.send(Outcome::Unreachable(error.to_string()));
        }
    }
}

fn close(mut rx: mpsc::Receiver<Command>) {
    rx.close();
    while let Ok(command) = rx.try_recv() {
        drop(command);
    }
}

async fn connect(url: &RelayUrl, settings: &SharedSettings) -> Result<Ws, String> {
    let settings = settings.get();
    let limit = Duration::from_millis(settings.connect_timeout_ms);
    let target = net::target(url.as_str()).ok_or("unsupported relay url")?;

    let addrs: Vec<SocketAddr> = timeout(limit, tokio::net::lookup_host((target.host.as_str(), target.port)))
        .await
        .map_err(|_| "dns timeout".to_string())?
        .map_err(|e| format!("dns error: {e}"))?
        .collect();
    let allowed: Vec<SocketAddr> = addrs
        .into_iter()
        .filter(|a| settings.allow_private_relays || net::is_public(a.ip()))
        .collect();
    if allowed.is_empty() {
        return Err("no public address for this relay".into());
    }

    // Connect to the address we checked, so DNS rebinding cannot swap it afterwards.
    let mut last_error = String::from("connection failed");
    for addr in allowed {
        match timeout(limit, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => {
                return match timeout(limit, tokio_tungstenite::client_async_tls(url.as_str(), stream)).await {
                    Ok(Ok((ws, _))) => Ok(ws),
                    Ok(Err(e)) => Err(format!("websocket handshake failed: {e}")),
                    Err(_) => Err("websocket handshake timeout".into()),
                };
            }
            Ok(Err(e)) => last_error = format!("connection failed: {e}"),
            Err(_) => last_error = "connection timeout".into(),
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
        let mut ws = connect(&url, &settings).await.expect("tls handshake");
        ws.close(None).await.unwrap();
    }

    #[tokio::test]
    async fn refuses_hosts_resolving_to_private_addresses() {
        let settings = SharedSettings::new(Settings::default());
        let url = RelayUrl::parse("ws://localhost:7777").unwrap();
        assert_eq!(connect(&url, &settings).await.unwrap_err(), "no public address for this relay");
    }
}
