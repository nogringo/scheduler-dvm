mod common;

use std::time::Duration;

use common::*;
use nostr::prelude::*;
use serde_json::json;

const TARGET: &str = "wss://relay.primal.net";

async fn schedule(t: &TestDvm, c: &mut Client) -> (String, Event) {
    let id = new_job_id();
    let request = job_request(&c.keys, &t.pubkey(), &payload(&id, now() + 3600, &note(&c.keys, "later"), &[TARGET]));
    let (ok, msg) = c.publish(&request).await;
    assert!(ok, "{msg}");
    (id, request)
}

fn ids(events: &[Event]) -> Vec<EventId> {
    events.iter().map(|e| e.id).collect()
}

#[tokio::test]
async fn job_requests_are_only_served_to_their_authenticated_author() {
    let t = TestDvm::start(test_settings()).await;
    let mut alice = t.client(&Keys::generate()).await;
    let mut bob = t.client(&Keys::generate()).await;
    let (_, request) = schedule(&t, &mut alice).await;
    let (_, bob_request) = schedule(&t, &mut bob).await;

    let mine = json!({ "kinds": [5905], "authors": [alice.keys.public_key()] });
    let closed = alice.query(mine.clone()).await.unwrap_err();
    assert!(closed.starts_with("auth-required:"), "{closed}");
    assert!(alice.query(json!({ "ids": [request.id] })).await.unwrap().is_empty());

    let (ok, msg) = alice.authenticate(&t.url).await;
    assert!(!ok, "AUTH must name the public url, not the socket address: {msg}");
    let (ok, msg) = alice.authenticate(PUBLIC_URL).await;
    assert!(ok, "{msg}");
    assert_eq!(ids(&alice.query(mine.clone()).await.unwrap()), [request.id]);
    assert_eq!(ids(&alice.query(json!({ "kinds": [5905] })).await.unwrap()), [request.id]);
    assert_eq!(ids(&alice.query(json!({ "ids": [request.id] })).await.unwrap()), [request.id]);

    bob.auth().await;
    let closed = bob.query(mine).await.unwrap_err();
    assert!(closed.starts_with("restricted:"), "{closed}");
    assert!(bob.query(json!({ "ids": [request.id] })).await.unwrap().is_empty());
    assert_eq!(ids(&bob.query(json!({ "ids": [request.id, bob_request.id] })).await.unwrap()), [bob_request.id]);
}

#[tokio::test]
async fn cancellations_are_only_served_to_their_authenticated_author() {
    let t = TestDvm::start(test_settings()).await;
    let mut alice = t.client(&Keys::generate()).await;
    let (_, request) = schedule(&t, &mut alice).await;
    let cancel = cancellation(&alice.keys, &t.pubkey(), &request.id);
    assert!(alice.publish(&cancel).await.0);

    let deletions = json!({ "kinds": [5], "authors": [alice.keys.public_key()] });
    let mut anonymous = t.client(&Keys::generate()).await;
    let closed = anonymous.query(deletions.clone()).await.unwrap_err();
    assert!(closed.starts_with("auth-required:"), "{closed}");
    assert!(anonymous.query(json!({ "ids": [cancel.id] })).await.unwrap().is_empty());

    alice.auth().await;
    assert_eq!(ids(&alice.query(deletions).await.unwrap()), [cancel.id]);
}

#[tokio::test]
async fn feedback_and_announcements_stay_readable_without_authentication() {
    let t = TestDvm::start(test_settings()).await;
    let mut alice = t.client(&Keys::generate()).await;
    let (job_id, _) = schedule(&t, &mut alice).await;
    assert!(alice.wait_feedback(&job_id, "scheduled", Duration::from_secs(3)).await.is_some());

    let mut anonymous = t.client(&Keys::generate()).await;
    let feedback = anonymous.query(json!({ "kinds": [7000], "#r": [job_id] })).await.unwrap();
    assert_eq!(feedback.len(), 1);
    assert_eq!(ids(&anonymous.query(json!({ "ids": [feedback[0].id] })).await.unwrap()), ids(&feedback));
    let announcements = anonymous.query(json!({ "kinds": [0, 10002, 31990], "authors": [t.pubkey()] })).await.unwrap();
    assert_eq!(announcements.len(), 3);

    for filter in [json!({ "kinds": [7000] }), json!({ "kinds": [1] }), json!({})] {
        let closed = anonymous.query(filter.clone()).await.unwrap_err();
        assert!(closed.starts_with("restricted:"), "{filter}: {closed}");
    }
}

#[tokio::test]
async fn nip11_lists_nip42() {
    let t = TestDvm::start(test_settings()).await;
    let doc: serde_json::Value = reqwest::Client::new()
        .get(&t.http)
        .header("Accept", "application/nostr+json")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(doc["supported_nips"].as_array().unwrap().contains(&json!(42)));
    assert_eq!(doc["limitation"]["auth_required"], false);
}
