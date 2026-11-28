mod common;

use std::time::Duration;

use common::*;
use futures_util::future::join_all;
use nostr::prelude::*;
use scheduler_dvm::lifecycle::TOO_LATE;
use scheduler_dvm::store::JobState;
use serde_json::json;

const WAIT: Duration = Duration::from_secs(8);

#[tokio::test]
async fn cancelled_jobs_are_never_published() {
    let t = TestDvm::start(test_settings()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let event = note(&keys, "cancel me");
    let at = now() + 3;
    let request = job_request(&keys, &t.pubkey(), &payload(&id, at, &event, &[&target.url]));
    assert!(c.publish(&request).await.0);

    let (ok, msg) = c.publish(&cancellation(&keys, &t.pubkey(), &request.id)).await;
    assert!(ok, "{msg}");
    assert_eq!(t.job(&request.id).await.state, JobState::Cancelled);
    assert!(c.wait_feedback(&id, "cancelled", WAIT).await.is_some());
    c.auth().await;
    assert!(c.query(json!({ "ids": [request.id] })).await.unwrap().is_empty());

    let (ok, msg) = c.publish(&request).await;
    assert!(!ok && msg == "blocked: this job was cancelled", "{msg}");

    sleep_until_ms((at + 2) * 1000).await;
    assert!(target.received(&event.id).is_empty());
}

#[tokio::test]
async fn only_the_requester_can_cancel() {
    let t = TestDvm::start(test_settings()).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let request = job_request(&keys, &t.pubkey(), &payload(&new_job_id(), now() + 3600, &note(&keys, "mine"), &["wss://relay.primal.net"]));
    assert!(c.publish(&request).await.0);

    let (ok, msg) = c.publish(&cancellation(&Keys::generate(), &t.pubkey(), &request.id)).await;
    assert!(!ok && msg == "blocked: only the requester can cancel a job", "{msg}");
    assert_eq!(t.job(&request.id).await.state, JobState::Scheduled);
}

#[tokio::test]
async fn cancelling_after_publication_is_too_late() {
    let t = TestDvm::start(test_settings()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let id = new_job_id();
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 2, &note(&keys, "gone"), &[&target.url]));
    assert!(c.publish(&request).await.0);
    assert!(c.wait_feedback(&id, "published", WAIT).await.is_some());

    assert!(c.publish(&cancellation(&keys, &t.pubkey(), &request.id)).await.0);
    let entry = c.wait_feedback(&id, "error", WAIT).await.expect("too late feedback");
    assert_eq!(entry.message.as_deref(), Some(TOO_LATE));
    assert_eq!(t.job(&request.id).await.state, JobState::Published);
}

/// Cancellations land around the scheduled second. Each job must end up either cancelled
/// and never sent, or published with a "too late" answer to its cancellation.
#[tokio::test]
async fn a_cancel_racing_the_publication_has_one_winner() {
    const JOBS: usize = 24;
    let t = TestDvm::start(test_settings()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;
    let at = now() + 3;

    let mut jobs = Vec::new();
    for i in 0..JOBS {
        let id = new_job_id();
        let event = note(&keys, &format!("race {i}"));
        let request = job_request(&keys, &t.pubkey(), &payload(&id, at, &event, &[&target.url]));
        assert!(c.publish(&request).await.0);
        jobs.push((id, event, request));
    }

    let cancels = jobs.iter().enumerate().map(|(i, (_, _, request))| {
        let (url, dvm, keys) = (t.url.clone(), t.pubkey(), keys.clone());
        let offset = i as i64 * 600 / JOBS as i64 - 300;
        let request_id = request.id;
        async move {
            let mut c = Client::connect(&url, dvm, keys.clone()).await;
            sleep_until_ms((at as i64 * 1000 + offset) as u64).await;
            c.publish(&cancellation(&keys, &dvm, &request_id)).await
        }
    });
    for (ok, msg) in join_all(cancels).await {
        assert!(ok, "{msg}");
    }
    sleep_until_ms((at + 3) * 1000).await;

    let (mut cancelled, mut published) = (0, 0);
    for (id, event, request) in &jobs {
        let row = t.job(&request.id).await;
        let sent = !target.received(&event.id).is_empty();
        let feedback = c.feedback(id).await;
        match row.state {
            JobState::Cancelled => {
                assert!(!sent, "cancelled job {id} was published");
                cancelled += 1;
            }
            JobState::Published => {
                assert!(sent);
                assert!(
                    feedback.iter().any(|f| f.status == "error" && f.message.as_deref() == Some(TOO_LATE)),
                    "{feedback:?}"
                );
                published += 1;
            }
            other => panic!("job {id} ended {other:?}"),
        }
    }
    println!("race: {cancelled} cancelled, {published} published too late");
    assert_eq!(cancelled + published, JOBS);
}
