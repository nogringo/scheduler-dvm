use std::collections::HashMap;
use std::sync::Mutex;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use nostr::prelude::*;
use sha2::{Digest, Sha256};

/// NIP-98 suggests 60 seconds.
const WINDOW_SECS: u64 = 60;

/// Each signed authorization is accepted once. Keyed on the signature, not the id: two
/// events signed in the same second for the same request share an id, but a replay
/// reuses the exact signature, and a fresh one needs the key.
#[derive(Default)]
pub struct ReplayGuard(Mutex<HashMap<String, u64>>);

impl ReplayGuard {
    fn first_use(&self, signature: String, now: u64) -> bool {
        let mut seen = self.0.lock().unwrap();
        seen.retain(|_, expires| *expires > now);
        seen.insert(signature, now + 2 * WINDOW_SECS).is_none()
    }
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

pub struct Request<'a> {
    pub authorization: Option<&'a str>,
    pub method: &'a str,
    /// Absolute urls the `u` tag may name (trailing slashes ignored).
    pub urls: &'a [String],
    pub body: &'a [u8],
    pub require_payload: bool,
}

/// Returns the signer of a valid `Authorization: Nostr <base64 event>` header.
pub fn verify(req: &Request<'_>, now: u64, replay: &ReplayGuard) -> Result<PublicKey, String> {
    let header = req.authorization.ok_or("missing Authorization header")?;
    let token = header.strip_prefix("Nostr ").ok_or("the Authorization scheme must be Nostr")?;
    let json = STANDARD.decode(token.trim()).map_err(|_| "the Authorization token is not base64")?;
    let event: Event = serde_json::from_slice(&json).map_err(|_| "the Authorization token is not an event")?;
    event.verify().map_err(|_| "invalid event signature")?;
    if event.kind != Kind::HttpAuth {
        return Err("the event must be kind 27235".into());
    }
    if event.created_at.as_secs().abs_diff(now) > WINDOW_SECS {
        return Err("the event is too old or in the future".into());
    }

    let tag = |name: &str| event.tags.iter().find(|t| t.kind() == name).and_then(|t| t.content());
    let url = tag("u").ok_or("missing u tag")?;
    if !req.urls.iter().any(|u| u.trim_end_matches('/') == url.trim_end_matches('/')) {
        return Err("the u tag does not match the request url".into());
    }
    if !tag("method").is_some_and(|m| m.eq_ignore_ascii_case(req.method)) {
        return Err("the method tag does not match the request".into());
    }
    match tag("payload") {
        Some(hash) if !hash.eq_ignore_ascii_case(&sha256_hex(req.body)) => return Err("payload hash mismatch".into()),
        None if req.require_payload => return Err("missing payload tag".into()),
        _ => {}
    }
    if !replay.first_use(event.sig.to_string(), now) {
        return Err("this authorization event was already used".into());
    }
    Ok(event.pubkey)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(keys: &Keys, url: &str, method: &str, body: Option<&[u8]>, created_at: Timestamp) -> String {
        let mut tags = vec![Tag::parse(["u", url]).unwrap(), Tag::parse(["method", method]).unwrap()];
        if let Some(body) = body {
            tags.push(Tag::parse(["payload", &sha256_hex(body)]).unwrap());
        }
        let event = EventBuilder::new(Kind::HttpAuth, "").tags(tags).custom_created_at(created_at).finalize(keys).unwrap();
        format!("Nostr {}", STANDARD.encode(serde_json::to_vec(&event).unwrap()))
    }

    #[test]
    fn checks_every_binding() {
        let keys = Keys::generate();
        let now = Timestamp::now();
        let urls = vec!["https://dvm.example.com/api/admin/login".to_string()];
        let replay = ReplayGuard::default();
        let check = |auth: &str, method: &str, body: &[u8], require_payload: bool| {
            let req = Request { authorization: Some(auth), method, urls: &urls, body, require_payload };
            verify(&req, now.as_secs(), &replay)
        };

        let good = header(&keys, &urls[0], "POST", None, now);
        assert_eq!(check(&good, "POST", b"", false), Ok(keys.public_key()));
        assert!(check(&good, "POST", b"", false).unwrap_err().contains("already used"));

        let other_url = header(&keys, "https://evil.example.com/api/admin/login", "POST", None, now);
        assert!(check(&other_url, "POST", b"", false).unwrap_err().contains("u tag"));

        let wrong_method = header(&keys, &urls[0], "GET", None, now);
        assert!(check(&wrong_method, "POST", b"", false).unwrap_err().contains("method"));

        let stale = header(&keys, &urls[0], "POST", None, Timestamp::from_secs(now.as_secs() - 120));
        assert!(check(&stale, "POST", b"", false).unwrap_err().contains("too old"));

        let no_payload = header(&keys, &urls[0], "POST", None, now);
        assert!(check(&no_payload, "POST", b"{}", true).unwrap_err().contains("payload"));

        let bad_payload = header(&keys, &urls[0], "POST", Some(b"{}"), now);
        assert!(check(&bad_payload, "POST", b"{ }", false).unwrap_err().contains("mismatch"));
    }
}
