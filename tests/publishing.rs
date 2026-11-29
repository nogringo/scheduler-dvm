mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use nostr::prelude::*;
use scheduler_dvm::clock::OffsetClock;
use scheduler_dvm::lifecycle::MISSED;
use scheduler_dvm::settings::Settings;
use scheduler_dvm::store::JobState;

const WAIT: Duration = Duration::from_secs(8);

#[tokio::test]
async fn publishes_on_time_to_every_relay() {
    let t = TestDvm::start(test_settings()).await;
    let (a, b) = (TargetRelay::start(Reply::Accept).await, TargetRelay::start(Reply::Accept).await);
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let event = note(&keys, "on time");
    let at = now() + 3;
    let request = job_request(&keys, &t.pubkey(), &payload(&id, at, &event, &[&a.url, &b.url]));
    assert!(c.publish(&request).await.0);

    for relay in [&a, &b] {
        let received = relay.wait_for(&event.id, WAIT).await.expect("event published");
        let lateness = received as i64 - (at * 1000) as i64;
        assert!((0..1000).contains(&lateness), "published {lateness} ms after schedule_at");
    }
    let entry = c.wait_feedback(&id, "published", WAIT).await.expect("published feedback");
    assert_eq!(entry.message.as_deref(), Some("accepted by 2/2 relays"));
    assert_eq!(t.job(&request.id).await.state, JobState::Published);
    let deliveries = t.dvm.store.deliveries(&request.id).await.unwrap();
    assert_eq!(deliveries.len(), 2);
    assert!(deliveries.iter().all(|d| d.outcome == "accepted"));
}

#[tokio::test]
async fn publishes_events_signed_by_someone_else() {
    let t = TestDvm::start(test_settings()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    let (requester, author) = (Keys::generate(), Keys::generate());
    let mut c = t.client(&requester).await;
    let event = note(&author, "signed elsewhere");
    let request = job_request(&requester, &t.pubkey(), &payload(&new_job_id(), now() + 2, &event, &[&target.url]));
    assert!(c.publish(&request).await.0);
    assert!(target.wait_for(&event.id, WAIT).await.is_some());
}

#[tokio::test]
async fn partial_acceptance_counts_as_published() {
    let t = TestDvm::start(test_settings()).await;
    let ok = TargetRelay::start(Reply::Accept).await;
    let blocked = TargetRelay::start(Reply::Reject("blocked: no thanks")).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let event = note(&keys, "partial");
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 2, &event, &[&ok.url, &blocked.url]));
    assert!(c.publish(&request).await.0);

    let entry = c.wait_feedback(&id, "published", WAIT).await.expect("published feedback");
    assert_eq!(entry.message.as_deref(), Some("accepted by 1/2 relays"));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(blocked.received(&event.id).len(), 1, "a blocked relay is not asked again");
}

#[tokio::test]
async fn fails_when_every_relay_refuses() {
    let t = TestDvm::start(test_settings()).await;
    let a = TargetRelay::start(Reply::Reject("blocked: no thanks")).await;
    let b = TargetRelay::start(Reply::Reject("invalid: too old")).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 2, &note(&keys, "refused"), &[&a.url, &b.url]));
    assert!(c.publish(&request).await.0);

    let entry = c.wait_feedback(&id, "failed", WAIT).await.expect("failed feedback");
    let message = entry.message.unwrap();
    assert!(message.contains("blocked: no thanks") && message.contains("invalid: too old"), "{message}");
    assert_eq!(t.job(&request.id).await.state, JobState::Failed);
}

#[tokio::test]
async fn authenticates_with_a_throwaway_key_when_a_relay_asks() {
    let t = TestDvm::start(test_settings()).await;
    let target = TargetRelay::with_auth(AuthRule::AnyKey, Reply::Accept).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let event = note(&keys, "members only");
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 2, &event, &[&target.url]));
    assert!(c.publish(&request).await.0);

    let entry = c.wait_feedback(&id, "published", WAIT).await.expect("published feedback");
    assert_eq!(entry.message.as_deref(), Some("accepted by 1/1 relays"));
    assert_eq!(target.received(&event.id).len(), 2, "sent again once authenticated");
    let signers = target.authenticated();
    assert_eq!(signers.len(), 1);
    assert!(signers[0] != t.pubkey() && signers[0] != keys.public_key(), "a throwaway key, not the DVM's");
    let deliveries = t.dvm.store.deliveries(&request.id).await.unwrap();
    let outcomes: Vec<_> = deliveries.iter().map(|d| (d.attempt, d.outcome.as_str())).collect();
    assert_eq!(outcomes, [(1, "accepted")]);
}

#[tokio::test]
async fn auth_required_once_authenticated_is_final() {
    let t = TestDvm::start(test_settings()).await;
    let target = TargetRelay::with_auth(AuthRule::Author, Reply::Accept).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let event = note(&keys, "author only");
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 2, &event, &[&target.url]));
    assert!(c.publish(&request).await.0);

    let entry = c.wait_feedback(&id, "failed", WAIT).await.expect("failed feedback");
    assert!(entry.message.unwrap().contains("auth-required: authenticate first"));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(target.received(&event.id).len(), 2, "not retried after the authenticated refusal");
    assert_eq!(target.authenticated().len(), 1);
}

#[tokio::test]
async fn auth_required_without_a_challenge_is_final() {
    let t = TestDvm::start(test_settings()).await;
    let target = TargetRelay::start(Reply::Reject("auth-required: no challenge here")).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let event = note(&keys, "no challenge");
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 2, &event, &[&target.url]));
    assert!(c.publish(&request).await.0);

    assert!(c.wait_feedback(&id, "failed", WAIT).await.is_some());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(target.received(&event.id).len(), 1);
    assert!(target.authenticated().is_empty());
}

#[tokio::test]
async fn publishes_through_the_proxy_apart_from_the_dvm_events() {
    let proxy = SocksProxy::start().await;
    let (a, b) = (TargetRelay::start(Reply::Accept).await, TargetRelay::start(Reply::Accept).await);
    let settings = Settings { announce_relays: vec![a.url.clone()], ..test_settings() };
    let t = TestDvm::start_with_config(settings, |config| config.publish_proxy = Some(proxy.url.clone())).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let event = note(&keys, "via the proxy");
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 2, &event, &[&a.url, &b.url]));
    assert!(c.publish(&request).await.0);

    assert!(c.wait_feedback(&id, "published", WAIT).await.is_some());
    let announced = eventually(WAIT, || async { a.events().iter().any(|e| e.kind == Kind::from(31990)) }).await;
    assert!(announced, "the DVM's own events still reach the relay");
    let connections = proxy.connections();
    let mut targets: Vec<String> = connections.iter().map(|(_, target)| format!("ws://{target}")).collect();
    targets.sort();
    let mut expected = vec![a.url.clone(), b.url.clone()];
    expected.sort();
    assert_eq!(targets, expected, "only scheduled events go through the proxy");
    assert_ne!(connections[0].0, connections[1].0, "one Tor circuit per connection");
}

#[tokio::test]
async fn never_falls_back_to_a_direct_connection() {
    let target = TargetRelay::start(Reply::Accept).await;
    let down = unreachable_url().await.replace("ws://", "socks5://");
    let t = TestDvm::start_with_config(test_settings(), |config| config.publish_proxy = Some(down)).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let event = note(&keys, "proxy down");
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 2, &event, &[&target.url]));
    assert!(c.publish(&request).await.0);

    let entry = c.wait_feedback(&id, "failed", WAIT).await.expect("failed feedback");
    assert!(entry.message.unwrap().contains("proxy connection failed"));
    assert!(target.received(&event.id).is_empty());
}

#[tokio::test]
async fn retries_rate_limited_relays() {
    let t = TestDvm::start(test_settings()).await;
    let target = TargetRelay::scripted(vec![Reply::Reject("rate-limited: slow down")], Reply::Accept).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let event = note(&keys, "retry");
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 2, &event, &[&target.url]));
    assert!(c.publish(&request).await.0);

    assert!(c.wait_feedback(&id, "published", WAIT).await.is_some());
    assert_eq!(target.received(&event.id).len(), 2);
    let deliveries = t.dvm.store.deliveries(&request.id).await.unwrap();
    let outcomes: Vec<_> = deliveries.iter().map(|d| (d.attempt, d.outcome.as_str())).collect();
    assert_eq!(outcomes, [(1, "rejected"), (2, "accepted")]);
}

#[tokio::test]
async fn unreachable_relays_fail_after_the_retries() {
    let t = TestDvm::start(test_settings()).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let down = unreachable_url().await;
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 2, &note(&keys, "down"), &[&down]));
    assert!(c.publish(&request).await.0);

    let entry = c.wait_feedback(&id, "failed", WAIT).await.expect("failed feedback");
    assert!(entry.message.unwrap().contains("connection"));
    let deliveries = t.dvm.store.deliveries(&request.id).await.unwrap();
    assert_eq!(deliveries.len(), 3, "first attempt and two retries");
    assert!(deliveries.iter().all(|d| d.outcome == "unreachable"));
}

#[tokio::test]
async fn silent_relays_time_out() {
    let t = TestDvm::start(test_settings()).await;
    let target = TargetRelay::start(Reply::Silent).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 2, &note(&keys, "silent"), &[&target.url]));
    assert!(c.publish(&request).await.0);

    assert!(c.wait_feedback(&id, "failed", Duration::from_secs(12)).await.is_some());
    let deliveries = t.dvm.store.deliveries(&request.id).await.unwrap();
    assert!(deliveries.iter().all(|d| d.outcome == "timeout"), "{deliveries:?}");
}

#[tokio::test]
async fn jobs_too_late_are_missed() {
    let clock = Arc::new(OffsetClock::default());
    let t = TestDvm::start_with_clock(test_settings(), clock.clone()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let event = note(&keys, "missed");
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 3, &event, &[&target.url]));
    assert!(c.publish(&request).await.0);

    clock.advance(2 * 3600 * 1000);
    let entry = c.wait_feedback(&id, "failed", WAIT).await.expect("failed feedback");
    assert_eq!(entry.message.as_deref(), Some(MISSED));
    assert!(target.received(&event.id).is_empty());
}
