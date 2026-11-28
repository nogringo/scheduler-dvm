mod common;

use std::time::Duration;

use common::*;
use nostr::nips::nip44;
use nostr::prelude::*;
use scheduler_dvm::jobs::job_request_kind;
use scheduler_dvm::settings::Settings;
use scheduler_dvm::store::JobState;
use serde_json::json;

const TARGET: &str = "wss://relay.primal.net";

#[tokio::test]
async fn serves_nip11_landing_page_and_health() {
    let t = TestDvm::start(test_settings()).await;
    let http = reqwest::Client::new();

    let nip11 = http.get(&t.http).header("Accept", "application/nostr+json").send().await.unwrap();
    assert_eq!(nip11.headers()["content-type"], "application/nostr+json");
    assert_eq!(nip11.headers()["access-control-allow-origin"], "*");
    let doc: serde_json::Value = nip11.json().await.unwrap();
    assert_eq!(doc["pubkey"], t.pubkey().to_hex());
    assert_eq!(doc["limitation"]["restricted_writes"], true);

    let landing = http.get(&t.http).send().await.unwrap().text().await.unwrap();
    assert!(landing.contains(&t.pubkey().to_bech32().unwrap()));

    let health = http.get(format!("{}/healthz", t.http)).send().await.unwrap();
    assert_eq!(health.status(), 200);
}

#[tokio::test]
async fn accepts_a_valid_job_once() {
    let t = TestDvm::start(test_settings()).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 3600, &note(&keys, "later"), &[TARGET]));

    let (ok, msg) = c.publish(&request).await;
    assert!(ok, "{msg}");
    assert_eq!(t.job(&request.id).await.state, JobState::Scheduled);
    assert!(c.wait_feedback(&id, "scheduled", Duration::from_secs(3)).await.is_some());

    let (ok, msg) = c.publish(&request).await;
    assert!(ok && msg.starts_with("duplicate:"), "{msg}");
}

#[tokio::test]
async fn rejects_invalid_requests_with_a_reason() {
    let t = TestDvm::start(test_settings()).await;
    let dvm = t.pubkey();
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let n = note(&keys, "later");
    let soon = now() + 60;

    let undecryptable = {
        let content = nip44::encrypt(keys.secret_key(), &Keys::generate().public_key(), "{}", nip44::Version::V2).unwrap();
        EventBuilder::new(job_request_kind(), content)
            .tags([Tag::public_key(dvm), Tag::parse(["encrypted"]).unwrap()])
            .finalize(&keys)
            .unwrap()
    };
    let no_encrypted_tag = EventBuilder::new(job_request_kind(), "x")
        .tag(Tag::public_key(dvm))
        .finalize(&keys)
        .unwrap();
    let mut tampered = payload(&new_job_id(), soon, &n, &[TARGET]);
    tampered["signed_event"]["content"] = json!("tampered");
    let too_many: Vec<String> = (0..21).map(|i| format!("wss://relay{i}.example.com")).collect();
    let too_many: Vec<&str> = too_many.iter().map(String::as_str).collect();

    let cases = [
        ("past schedule_at", job_request(&keys, &dvm, &payload(&new_job_id(), now() - 3600, &n, &[TARGET])), "invalid: schedule_at is in the past"),
        ("beyond the horizon", job_request(&keys, &dvm, &payload(&new_job_id(), now() + 400 * 86400, &n, &[TARGET])), "invalid: schedule_at is too far"),
        ("another DVM", job_request(&keys, &Keys::generate().public_key(), &payload(&new_job_id(), soon, &n, &[TARGET])), "blocked: job is not addressed"),
        ("undecryptable", undecryptable, "invalid: cannot decrypt"),
        ("no encrypted tag", no_encrypted_tag, "invalid: missing encrypted tag"),
        ("bad job_id", job_request(&keys, &dvm, &payload("abc", soon, &n, &[TARGET])), "invalid: job_id must be"),
        ("tampered event", job_request(&keys, &dvm, &tampered), "invalid: signed_event has an invalid"),
        ("no relays", job_request(&keys, &dvm, &payload(&new_job_id(), soon, &n, &[])), "invalid: relays must not be empty"),
        ("bad relay url", job_request(&keys, &dvm, &payload(&new_job_id(), soon, &n, &["https://nope"])), "invalid: invalid relay url"),
        ("too many relays", job_request(&keys, &dvm, &payload(&new_job_id(), soon, &n, &too_many)), "invalid: at most 20"),
        ("kind 1", note(&keys, "spam"), "blocked: this relay only accepts"),
    ];
    for (name, event, expected) in cases {
        let (ok, msg) = c.publish(&event).await;
        assert!(!ok && msg.starts_with(expected), "{name}: OK {ok} {msg:?}");
    }
}

#[tokio::test]
async fn refuses_private_target_relays_by_default() {
    let t = TestDvm::start(Settings { allow_private_relays: false, ..test_settings() }).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let request = job_request(&keys, &t.pubkey(), &payload(&new_job_id(), now() + 60, &note(&keys, "x"), &["ws://127.0.0.1:7777"]));
    let (ok, msg) = c.publish(&request).await;
    assert!(!ok && msg.starts_with("invalid: private relay url refused"), "{msg}");
}

#[tokio::test]
async fn a_job_id_is_used_once_per_requester() {
    let t = TestDvm::start(test_settings()).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let first = job_request(&keys, &t.pubkey(), &payload(&id, now() + 3600, &note(&keys, "one"), &[TARGET]));
    let second = job_request(&keys, &t.pubkey(), &payload(&id, now() + 3600, &note(&keys, "two"), &[TARGET]));
    assert!(c.publish(&first).await.0);
    let (ok, msg) = c.publish(&second).await;
    assert!(!ok && msg == "invalid: job_id already used", "{msg}");
    let feedback = c.feedback(&id).await;
    assert!(feedback.iter().all(|f| f.status != "error"), "{feedback:?}");
}

#[tokio::test]
async fn invalid_jobs_also_get_error_feedback() {
    let t = TestDvm::start(test_settings()).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() - 3600, &note(&keys, "x"), &[TARGET]));
    assert!(!c.publish(&request).await.0);
    let entry = c.wait_feedback(&id, "error", Duration::from_secs(3)).await.expect("error feedback");
    assert_eq!(entry.message.as_deref(), Some("invalid: schedule_at is in the past"));
}

#[tokio::test]
async fn reads_need_a_pubkey_or_a_job_id() {
    let t = TestDvm::start(test_settings()).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let request = job_request(&keys, &t.pubkey(), &payload(&new_job_id(), now() + 3600, &note(&keys, "x"), &[TARGET]));
    assert!(c.publish(&request).await.0);

    let mine = c.query(json!({ "kinds": [5905], "authors": [keys.public_key()] })).await.unwrap();
    assert_eq!(mine.len(), 1);
    let by_id = c.query(json!({ "ids": [request.id] })).await.unwrap();
    assert_eq!(by_id.len(), 1);

    for filter in [json!({ "kinds": [5905] }), json!({ "kinds": [7000] }), json!({ "kinds": [1] }), json!({})] {
        let closed = c.query(filter.clone()).await.unwrap_err();
        assert!(closed.starts_with("restricted:"), "{filter}: {closed}");
    }
}
