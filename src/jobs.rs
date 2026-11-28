use nostr::nips::nip44;
use nostr::prelude::*;
use serde::Deserialize;
use serde_json::Value;

use crate::net;
use crate::settings::Settings;

pub const JOB_REQUEST: u16 = 5905;

pub fn job_request_kind() -> Kind {
    Kind::from(JOB_REQUEST)
}

pub fn is_job_request(event: &Event) -> bool {
    event.kind.as_u16() == JOB_REQUEST
}

pub fn addressed_to(event: &Event, dvm: &PublicKey) -> bool {
    event.tags.public_keys().any(|p| &p == dvm)
}

/// A decrypted, structurally valid job request.
#[derive(Debug, Clone)]
pub struct Job {
    pub request_id: EventId,
    pub requester: PublicKey,
    pub job_id: String,
    pub schedule_at: Timestamp,
    pub event: Event,
    pub relays: Vec<RelayUrl>,
}

impl Job {
    /// Metadata only, safe to log.
    pub fn summary(&self) -> String {
        format!(
            "request {} job {} kind {} at {} to {} relay(s)",
            self.request_id.to_hex(),
            self.job_id,
            self.event.kind.as_u16(),
            self.schedule_at.as_secs(),
            self.relays.len()
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejection {
    pub prefix: MachineReadablePrefix,
    pub message: String,
    /// Set when the payload was readable, so a 7000 `error` can be sent.
    pub job_id: Option<String>,
}

impl Rejection {
    pub fn invalid(message: impl Into<String>) -> Self {
        Self { prefix: MachineReadablePrefix::Invalid, message: message.into(), job_id: None }
    }

    pub fn blocked(message: impl Into<String>) -> Self {
        Self { prefix: MachineReadablePrefix::Blocked, message: message.into(), job_id: None }
    }

    pub fn rate_limited(message: impl Into<String>) -> Self {
        Self { prefix: MachineReadablePrefix::RateLimited, message: message.into(), job_id: None }
    }

    /// A rate limit or an internal error: the same request may pass later.
    pub fn is_transient(&self) -> bool {
        matches!(self.prefix, MachineReadablePrefix::RateLimited | MachineReadablePrefix::Error)
    }

    pub(crate) fn for_job(mut self, job_id: Option<&str>) -> Self {
        self.job_id = job_id.filter(|id| is_job_id(id)).map(str::to_owned);
        self
    }
}

#[derive(Deserialize)]
struct Payload {
    job_id: String,
    schedule_at: u64,
    signed_event: Event,
    relays: Vec<String>,
}

fn is_job_id(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Decrypts and checks the request's structure. It does not depend on the time or the
/// settings, so boot reconciliation can run it again on stored requests.
pub fn parse(keys: &Keys, request: &Event) -> Result<Job, Rejection> {
    if !is_job_request(request) {
        return Err(Rejection::invalid("not a kind 5905 job request"));
    }
    if !addressed_to(request, &keys.public_key()) {
        return Err(Rejection::blocked("job is not addressed to this DVM"));
    }
    if !request.tags.iter().any(|t| t.kind() == "encrypted") {
        return Err(Rejection::invalid("missing encrypted tag"));
    }
    let plaintext = nip44::decrypt(keys.secret_key(), &request.pubkey, &request.content)
        .map_err(|_| Rejection::invalid("cannot decrypt the payload with this DVM's key"))?;
    let value: Value = serde_json::from_str(&plaintext)
        .map_err(|e| Rejection::invalid(format!("payload is not JSON: {e}")))?;
    let job_id = value.get("job_id").and_then(Value::as_str).map(str::to_owned);
    let payload: Payload = serde_json::from_value(value)
        .map_err(|e| Rejection::invalid(format!("malformed payload: {e}")).for_job(job_id.as_deref()))?;

    if !is_job_id(&payload.job_id) {
        return Err(Rejection::invalid("job_id must be 64 hex characters"));
    }
    let job_id = Some(payload.job_id.as_str());
    if payload.signed_event.verify().is_err() {
        return Err(Rejection::invalid("signed_event has an invalid id or signature").for_job(job_id));
    }
    if payload.relays.is_empty() {
        return Err(Rejection::invalid("relays must not be empty").for_job(job_id));
    }
    let mut relays: Vec<RelayUrl> = Vec::with_capacity(payload.relays.len());
    for raw in &payload.relays {
        let url = RelayUrl::parse(raw)
            .map_err(|_| Rejection::invalid(format!("invalid relay url: {raw}")).for_job(job_id))?;
        if !relays.contains(&url) {
            relays.push(url);
        }
    }

    Ok(Job {
        request_id: request.id,
        requester: request.pubkey,
        job_id: payload.job_id,
        schedule_at: Timestamp::from_secs(payload.schedule_at),
        event: payload.signed_event,
        relays,
    })
}

/// Checks what depends on the time and the settings. Runs once, when the request arrives.
pub fn check_limits(job: &Job, now: Timestamp, settings: &Settings) -> Result<(), Rejection> {
    let job_id = Some(job.job_id.as_str());
    let at = job.schedule_at.as_secs();
    let now = now.as_secs();
    if at + settings.past_grace_secs < now {
        return Err(Rejection::invalid("schedule_at is in the past").for_job(job_id));
    }
    if at > now + settings.max_horizon_secs {
        return Err(Rejection::invalid("schedule_at is too far in the future").for_job(job_id));
    }
    if job.relays.len() > settings.max_target_relays {
        let max = settings.max_target_relays;
        return Err(Rejection::invalid(format!("at most {max} target relays are allowed")).for_job(job_id));
    }
    if !settings.allow_private_relays
        && let Some(url) = job.relays.iter().find(|u| net::names_private_host(u.as_str())) {
            return Err(Rejection::invalid(format!("private relay url refused: {url}")).for_job(job_id));
        }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn request(client: &Keys, dvm: &Keys, payload: Value) -> Event {
        let content =
            nip44::encrypt(client.secret_key(), &dvm.public_key(), payload.to_string(), nip44::Version::V2).unwrap();
        EventBuilder::new(job_request_kind(), content)
            .tags([Tag::public_key(dvm.public_key()), Tag::parse(["encrypted"]).unwrap()])
            .finalize(client)
            .unwrap()
    }

    fn payload(client: &Keys, at: u64, relays: Value) -> Value {
        let note = EventBuilder::new(Kind::TextNote, "later").finalize(client).unwrap();
        json!({ "job_id": "ab".repeat(32), "schedule_at": at, "signed_event": note, "relays": relays })
    }

    #[test]
    fn parses_a_valid_request_and_dedupes_relays() {
        let (client, dvm) = (Keys::generate(), Keys::generate());
        let relays = json!(["wss://relay.primal.net", "wss://relay.primal.net", "wss://relay.ditto.pub"]);
        let job = parse(&dvm, &request(&client, &dvm, payload(&client, 1_900_000_000, relays))).unwrap();
        assert_eq!(job.requester, client.public_key());
        assert_eq!(job.relays.len(), 2);
    }

    #[test]
    fn accepts_events_signed_by_someone_else() {
        let (client, author, dvm) = (Keys::generate(), Keys::generate(), Keys::generate());
        let mut p = payload(&client, 1_900_000_000, json!(["wss://relay.primal.net"]));
        p["signed_event"] = json!(EventBuilder::new(Kind::TextNote, "theirs").finalize(&author).unwrap());
        let job = parse(&dvm, &request(&client, &dvm, p)).unwrap();
        assert_eq!(job.event.pubkey, author.public_key());
    }

    #[test]
    fn keeps_the_job_id_for_error_feedback() {
        let (client, dvm) = (Keys::generate(), Keys::generate());
        let mut p = payload(&client, 1_900_000_000, json!(["wss://relay.primal.net"]));
        p["signed_event"]["content"] = json!("tampered");
        let rejection = parse(&dvm, &request(&client, &dvm, p)).unwrap_err();
        assert_eq!(rejection.job_id.as_deref(), Some("ab".repeat(32).as_str()));
    }

    #[test]
    fn refuses_private_relays_unless_allowed() {
        let (client, dvm) = (Keys::generate(), Keys::generate());
        let now = Timestamp::now();
        let p = payload(&client, now.as_secs() + 60, json!(["ws://127.0.0.1:7777"]));
        let job = parse(&dvm, &request(&client, &dvm, p)).unwrap();
        assert!(check_limits(&job, now, &Settings::default()).is_err());
        let open = Settings { allow_private_relays: true, ..Settings::default() };
        assert!(check_limits(&job, now, &open).is_ok());
    }
}
