//! Runs the real binary and kills it with SIGKILL, then edits the state store while
//! it is down to reproduce each crash point of the architecture (section 6).

mod common;

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use common::*;
use nostr::prelude::*;
use scheduler_dvm::lifecycle::MISSED;
use scheduler_dvm::settings::Settings;
use scheduler_dvm::store::{JobState, Store};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(8);

struct Harness {
    dir: TempDir,
    port: u16,
    keys: Keys,
    child: Option<Child>,
}

impl Harness {
    async fn new(settings: Settings) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let keys = Keys::generate();
        let key_file = dir.path().join("secret.key");
        std::fs::write(&key_file, keys.secret_key().to_secret_hex()).unwrap();
        #[cfg(unix)]
        std::fs::set_permissions(&key_file, std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();
        let port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let config = format!(
            "listen = \"127.0.0.1:{port}\"\npublic_url = \"wss://dvm.example.com\"\ndata_dir = {:?}\nsecret_key_file = {:?}\n",
            dir.path().join("data"),
            dir.path().join("secret.key"),
        );
        std::fs::write(dir.path().join("config.toml"), config).unwrap();
        seed_settings(&dir.path().join("data"), &settings).await;
        Self { dir, port, keys, child: None }
    }

    fn data(&self) -> PathBuf {
        self.dir.path().join("data")
    }

    async fn start(&mut self) {
        let child = Command::new(env!("CARGO_BIN_EXE_scheduler-dvm"))
            .args(["run", "--config"])
            .arg(self.dir.path().join("config.toml"))
            .env("RUST_LOG", std::env::var("DVM_LOG").unwrap_or("warn".into()))
            .stdout(if std::env::var("DVM_LOG").is_ok() { Stdio::inherit() } else { Stdio::null() })
            .spawn()
            .unwrap();
        self.child = Some(child);
        let health = format!("http://127.0.0.1:{}/healthz", self.port);
        let ready = eventually(Duration::from_secs(10), || async {
            reqwest::get(&health).await.is_ok_and(|r| r.status() == 200)
        })
        .await;
        assert!(ready, "DVM did not start");
    }

    fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().unwrap();
            child.wait().unwrap();
        }
    }

    async fn client(&self, keys: &Keys) -> Client {
        Client::connect(&format!("ws://127.0.0.1:{}", self.port), self.keys.public_key(), keys.clone()).await
    }

    /// Only while the DVM is down.
    async fn with_store<F, Fut>(&self, edit: F)
    where
        F: FnOnce(Store) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        assert!(self.child.is_none());
        let store = Store::open(&self.data().join("state.sqlite")).await.unwrap();
        edit(store.clone()).await;
        store.close().await;
    }

    async fn state(&self, request: &EventId) -> JobState {
        let store = Store::open(&self.data().join("state.sqlite")).await.unwrap();
        let state = store.job(request).await.unwrap().expect("job row").state;
        store.close().await;
        state
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.kill();
    }
}

async fn schedule(h: &Harness, keys: &Keys, target: &TargetRelay, at: u64) -> (String, Event, Event) {
    let mut c = h.client(keys).await;
    let id = new_job_id();
    let event = note(keys, &format!("restart {id}"));
    let request = job_request(keys, &h.keys.public_key(), &payload(&id, at, &event, &[&target.url]));
    let (ok, msg) = c.publish(&request).await;
    assert!(ok, "{msg}");
    (id, event, request)
}

#[tokio::test]
async fn a_job_survives_a_crash() {
    let mut h = Harness::new(test_settings()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    h.start().await;
    let at = now() + 4;
    let (_, event, _) = schedule(&h, &Keys::generate(), &target, at).await;
    h.kill();

    h.start().await;
    let received = target.wait_for(&event.id, WAIT).await.expect("published after restart");
    let lateness = received as i64 - (at * 1000) as i64;
    assert!((0..1000).contains(&lateness), "published {lateness} ms after schedule_at");
}

#[tokio::test]
async fn a_lost_state_row_is_rebuilt_from_the_event_store() {
    let mut h = Harness::new(test_settings()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    h.start().await;
    let (_, event, request) = schedule(&h, &Keys::generate(), &target, now() + 4).await;
    h.kill();
    h.with_store(|store| async move {
        sqlx::query("DELETE FROM jobs WHERE request_id = ?")
            .bind(request.id.to_hex())
            .execute(store.pool())
            .await
            .unwrap();
    })
    .await;

    h.start().await;
    assert!(target.wait_for(&event.id, WAIT).await.is_some());
}

#[tokio::test]
async fn a_lost_cancellation_is_applied_at_boot() {
    let mut h = Harness::new(test_settings()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    let keys = Keys::generate();
    h.start().await;
    let at = now() + 5;
    let (id, event, request) = schedule(&h, &keys, &target, at).await;
    let mut c = h.client(&keys).await;
    assert!(c.publish(&cancellation(&keys, &h.keys.public_key(), &request.id)).await.0);
    h.kill();
    h.with_store(|store| async move {
        sqlx::query("UPDATE jobs SET state = 'scheduled' WHERE request_id = ?")
            .bind(request.id.to_hex())
            .execute(store.pool())
            .await
            .unwrap();
    })
    .await;

    h.start().await;
    let mut c = h.client(&keys).await;
    assert!(c.wait_feedback(&id, "cancelled", WAIT).await.is_some());
    assert_strictly_ordered(&c.feedback(&id).await);
    sleep_until_ms((at + 2) * 1000).await;
    assert!(target.received(&event.id).is_empty());
    h.kill();
    assert_eq!(h.state(&request.id).await, JobState::Cancelled);
}

fn assert_strictly_ordered(feedback: &[FeedbackEntry]) {
    for pair in feedback.windows(2) {
        assert!(pair[0].created_at < pair[1].created_at, "ambiguous order: {feedback:?}");
    }
}

/// Feedback is queued in memory, so a crash can lose the 7000 of the last state change.
#[tokio::test]
async fn lost_feedback_is_sent_again_at_boot() {
    let mut h = Harness::new(test_settings()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    let keys = Keys::generate();
    h.start().await;
    let (id, _, request) = schedule(&h, &keys, &target, now() + 3600).await;
    let mut c = h.client(&keys).await;
    assert!(c.publish(&cancellation(&keys, &h.keys.public_key(), &request.id)).await.0);
    assert!(c.wait_feedback(&id, "cancelled", WAIT).await.is_some());
    h.kill();
    h.with_store(|store| async move {
        sqlx::query("UPDATE jobs SET notified = 'scheduled' WHERE request_id = ?")
            .bind(request.id.to_hex())
            .execute(store.pool())
            .await
            .unwrap();
    })
    .await;

    h.start().await;
    let mut c = h.client(&keys).await;
    assert!(eventually(WAIT, || async { h.client(&keys).await.feedback(&id).await.len() == 3 }).await);
    let feedback = c.feedback(&id).await;
    assert_eq!(feedback.last().unwrap().status, "cancelled");
    assert_strictly_ordered(&feedback);
}

#[tokio::test]
async fn an_interrupted_publication_resumes() {
    let mut h = Harness::new(test_settings()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    h.start().await;
    let (_, event, request) = schedule(&h, &Keys::generate(), &target, now() + 3600).await;
    h.kill();
    h.with_store(|store| async move {
        sqlx::query("UPDATE jobs SET state = 'publishing' WHERE request_id = ?")
            .bind(request.id.to_hex())
            .execute(store.pool())
            .await
            .unwrap();
    })
    .await;

    h.start().await;
    assert!(target.wait_for(&event.id, WAIT).await.is_some());
}

#[tokio::test]
async fn a_job_late_beyond_the_threshold_is_missed() {
    let mut h = Harness::new(test_settings()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    let keys = Keys::generate();
    h.start().await;
    let at = now() + 2;
    let (id, event, request) = schedule(&h, &keys, &target, at).await;
    h.kill();
    h.with_store(|store| async move {
        store.save_settings(&Settings { max_lateness_secs: 1, ..test_settings() }).await.unwrap();
    })
    .await;
    sleep_until_ms((at + 3) * 1000).await;

    h.start().await;
    let mut c = h.client(&keys).await;
    let entry = c.wait_feedback(&id, "failed", WAIT).await.expect("missed feedback");
    assert_eq!(entry.message.as_deref(), Some(MISSED));
    assert!(target.received(&event.id).is_empty());
    h.kill();
    assert_eq!(h.state(&request.id).await, JobState::Failed);
}

#[tokio::test]
async fn a_job_late_within_the_threshold_is_published_at_once() {
    let mut h = Harness::new(test_settings()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    h.start().await;
    let at = now() + 2;
    let (_, event, _) = schedule(&h, &Keys::generate(), &target, at).await;
    h.kill();
    sleep_until_ms((at + 3) * 1000).await;

    let restarted = now_ms();
    h.start().await;
    let received = target.wait_for(&event.id, WAIT).await.expect("published late");
    assert!(received - restarted < 3000, "published {} ms after the restart", received - restarted);
}
