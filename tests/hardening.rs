mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use nostr::prelude::*;
use scheduler_dvm::clock::OffsetClock;
use scheduler_dvm::settings::Settings;
use scheduler_dvm::store::JobState;
use serde_json::{Value, json};

const WAIT: Duration = Duration::from_secs(8);
const DAY_MS: i64 = 24 * 3600 * 1000;
const TARGET: &str = "wss://relay.primal.net";
const METRICS_TOKEN: &str = "0123456789abcdef-test";

fn later(keys: &Keys, dvm: &PublicKey, job_id: &str, at: u64) -> Event {
    job_request(keys, dvm, &payload(job_id, at, &note(keys, "later"), &[TARGET]))
}

#[tokio::test]
async fn limits_job_requests_per_minute_per_requester() {
    let t = TestDvm::start(Settings { requests_per_minute: 2, ..test_settings() }).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    for _ in 0..2 {
        assert!(c.publish(&later(&keys, &t.pubkey(), &new_job_id(), now() + 3600)).await.0);
    }
    let (ok, message) = c.publish(&later(&keys, &t.pubkey(), &new_job_id(), now() + 3600)).await;
    assert!(!ok);
    assert_eq!(message, "rate-limited: at most 2 job requests per minute");

    let other = Keys::generate();
    let mut c2 = t.client(&other).await;
    assert!(c2.publish(&later(&other, &t.pubkey(), &new_job_id(), now() + 3600)).await.0, "limits are per requester");
}

#[tokio::test]
async fn limits_pending_jobs_per_requester() {
    let t = TestDvm::start(Settings { max_pending_jobs: 2, ..test_settings() }).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let first = later(&keys, &t.pubkey(), &new_job_id(), now() + 3600);
    assert!(c.publish(&first).await.0);
    assert!(c.publish(&later(&keys, &t.pubkey(), &new_job_id(), now() + 3600)).await.0);

    let id = new_job_id();
    let (ok, message) = c.publish(&later(&keys, &t.pubkey(), &id, now() + 3600)).await;
    assert!(!ok);
    assert_eq!(message, "blocked: too many pending jobs, at most 2 per requester");
    let entry = c.wait_feedback(&id, "error", WAIT).await.expect("error feedback");
    assert_eq!(entry.message.as_deref(), Some("blocked: too many pending jobs, at most 2 per requester"));

    assert!(c.publish(&cancellation(&keys, &t.pubkey(), &first.id)).await.0);
    assert!(c.publish(&later(&keys, &t.pubkey(), &new_job_id(), now() + 3600)).await.0, "a cancelled job frees its slot");
}

#[tokio::test]
async fn caps_error_feedback_per_requester() {
    let t = TestDvm::start(test_settings()).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let ids: Vec<String> = (0..12).map(|_| new_job_id()).collect();
    for id in &ids {
        let (ok, _) = c.publish(&later(&keys, &t.pubkey(), id, now() - 3600)).await;
        assert!(!ok);
    }

    let deadline = tokio::time::Instant::now() + WAIT;
    while count_feedback(&mut c, &ids).await < 10 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let total = count_feedback(&mut c, &ids).await;
    assert_eq!(total, 10);
}

async fn count_feedback(c: &mut Client, ids: &[String]) -> usize {
    let mut total = 0;
    for id in ids {
        total += c.feedback(id).await.len();
    }
    total
}

#[tokio::test]
async fn purges_finished_jobs_after_the_retention() {
    let clock = Arc::new(OffsetClock::default());
    let target = TargetRelay::start(Reply::Accept).await;
    let t = TestDvm::start_with_clock(test_settings(), clock.clone()).await;
    let dvm = t.pubkey();
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;

    let done_id = new_job_id();
    let done = job_request(&keys, &dvm, &payload(&done_id, now() + 1, &note(&keys, "now"), &[&target.url]));
    assert!(c.publish(&done).await.0);
    assert!(c.wait_feedback(&done_id, "published", WAIT).await.is_some());

    let cancelled_id = new_job_id();
    let cancelled = later(&keys, &dvm, &cancelled_id, now() + 60 * 24 * 3600);
    assert!(c.publish(&cancelled).await.0);
    assert!(c.publish(&cancellation(&keys, &dvm, &cancelled.id)).await.0);
    assert!(c.wait_feedback(&cancelled_id, "cancelled", WAIT).await.is_some());

    let kept_id = new_job_id();
    let kept = later(&keys, &dvm, &kept_id, now() + 200 * 24 * 3600);
    assert!(c.publish(&kept).await.0);
    assert!(c.wait_feedback(&kept_id, "scheduled", WAIT).await.is_some());

    let refused_id = new_job_id();
    assert!(!c.publish(&later(&keys, &dvm, &refused_id, now() - 3600)).await.0);
    assert!(c.wait_feedback(&refused_id, "error", WAIT).await.is_some());

    clock.advance(31 * DAY_MS);
    assert_eq!(t.dvm.purge_now().await.unwrap(), 1, "only the published job is due");
    assert!(t.dvm.store.job(&done.id).await.unwrap().is_none());
    assert!(t.dvm.store.deliveries(&done.id).await.unwrap().is_empty());
    assert!(c.feedback(&done_id).await.is_empty());
    assert!(c.feedback(&refused_id).await.is_empty(), "orphan error feedback is purged");
    assert_eq!(c.feedback(&kept_id).await.len(), 1, "a scheduled job keeps its feedback");
    c.auth().await;
    let requests = c.query(json!({ "kinds": [5905], "authors": [keys.public_key()] })).await.unwrap();
    assert!(requests.iter().all(|r| r.id != done.id));
    let deletions = c.query(json!({ "kinds": [5], "authors": [keys.public_key()] })).await.unwrap();
    assert!(deletions.is_empty());

    let (ok, message) = c.publish(&done).await;
    assert!(!ok);
    assert_eq!(message, "invalid: schedule_at is in the past", "a purged request cannot come back");
    let (ok, message) = c.publish(&cancelled).await;
    assert!(!ok);
    assert_eq!(message, "blocked: this job was cancelled");

    assert_eq!(t.job(&cancelled.id).await.state, JobState::Cancelled, "kept until its schedule_at is old enough");
    clock.advance(60 * DAY_MS);
    assert_eq!(t.dvm.purge_now().await.unwrap(), 1);
    assert!(t.dvm.store.job(&cancelled.id).await.unwrap().is_none());
    let counts = t.dvm.store.purged_counts().await.unwrap();
    assert!(counts.contains(&(JobState::Published, 1)) && counts.contains(&(JobState::Cancelled, 1)), "{counts:?}");
    assert_eq!(t.job(&kept.id).await.state, JobState::Scheduled);
}

#[tokio::test]
async fn keeps_everything_when_retention_is_zero() {
    let clock = Arc::new(OffsetClock::default());
    let t = TestDvm::start_with_clock(Settings { retention_secs: 0, ..test_settings() }, clock.clone()).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let request = later(&keys, &t.pubkey(), &new_job_id(), now() + 3600);
    assert!(c.publish(&request).await.0);
    assert!(c.publish(&cancellation(&keys, &t.pubkey(), &request.id)).await.0);
    clock.advance(400 * DAY_MS);
    assert_eq!(t.dvm.purge_now().await.unwrap(), 0);
    assert!(t.dvm.store.job(&request.id).await.unwrap().is_some());
}

#[tokio::test]
async fn reports_health() {
    let t = TestDvm::start(test_settings()).await;
    let response = reqwest::get(format!("{}/healthz", t.http)).await.unwrap();
    assert_eq!(response.status(), 200);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["status"], "ok");
    assert_eq!(body["checks"], json!({ "state_store": "ok", "event_store": "ok", "scheduler": "ok" }));
    assert!(body.get("clock").is_none(), "no skew before enough requests");
}

#[tokio::test]
async fn serves_metrics_only_with_the_token() {
    let closed = TestDvm::start(test_settings()).await;
    assert_eq!(reqwest::get(format!("{}/metrics", closed.http)).await.unwrap().status(), 404);

    let target = TargetRelay::start(Reply::Accept).await;
    let t = TestDvm::start_admin(test_settings(), &[], |config| config.metrics_token = Some(METRICS_TOKEN.into())).await;
    let http = reqwest::Client::new();
    let url = format!("{}/metrics", t.http);
    assert_eq!(http.get(&url).send().await.unwrap().status(), 401);
    assert_eq!(http.get(&url).bearer_auth("wrong-token-of-some-length").send().await.unwrap().status(), 401);

    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    assert!(c.publish(&job_request(&keys, &t.pubkey(), &payload(&id, now() + 1, &note(&keys, "m"), &[&target.url]))).await.0);
    assert!(!c.publish(&later(&keys, &t.pubkey(), &new_job_id(), now() - 3600)).await.0);
    assert!(c.wait_feedback(&id, "published", WAIT).await.is_some());

    let response = http.get(&url).bearer_auth(METRICS_TOKEN).send().await.unwrap();
    assert_eq!(response.status(), 200);
    let text = response.text().await.unwrap();
    for line in [
        "scheduler_dvm_jobs_received_total{source=\"inbox\",result=\"accepted\"} 1",
        "scheduler_dvm_jobs_received_total{source=\"inbox\",result=\"invalid\"} 1",
        "scheduler_dvm_jobs{state=\"published\"} 1",
        "scheduler_dvm_publish_lateness_seconds_count 1",
    ] {
        assert!(text.contains(line), "missing {line} in\n{text}");
    }
    assert!(text.lines().any(|l| l.starts_with("scheduler_dvm_relay_publish_total{") && l.contains("outcome=\"accepted\"} 1")), "{text}");
}
