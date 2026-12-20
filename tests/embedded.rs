mod common;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use common::*;
use nostr::prelude::*;
use scheduler_dvm::backup::{pending_requests, restore_requests};
use scheduler_dvm::clock::SystemClock;
use scheduler_dvm::config::Config;
use scheduler_dvm::jobs::Rejection;
use scheduler_dvm::publisher::Outcome;
use scheduler_dvm::settings::Settings;
use scheduler_dvm::{Dvm, Host, HostRelay};

const HOST_RELAY: &str = "wss://host.example.com";
const SECOND: Duration = Duration::from_secs(1);

/// A relay the program around the DVM holds.
#[derive(Clone, Default)]
struct Inside(Arc<Mutex<Vec<Event>>>);

impl Inside {
    fn relay(&self) -> HostRelay {
        let events = self.0.clone();
        HostRelay::new(RelayUrl::parse(HOST_RELAY).unwrap(), move |event| {
            events.lock().unwrap().push(event);
            async { Outcome::Accepted(String::new()) }
        })
    }

    fn has(&self, id: &EventId) -> bool {
        self.0.lock().unwrap().iter().any(|event| &event.id == id)
    }
}

fn config(dir: &Path) -> Config {
    let mut config = test_config(dir, "127.0.0.1:0".parse().unwrap());
    config.public_url = "wss://host.example.com/scheduler".into();
    config
}

/// As the program around does: under a path, on its own port.
async fn serve(dvm: &Dvm) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().nest("/scheduler", dvm.router());
    let app = app.into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

#[tokio::test]
async fn runs_under_a_path_of_another_program() {
    let (dir, inside, me) = (tempfile::tempdir().unwrap(), Inside::default(), Keys::generate());
    // what the host gives wins over what was saved
    seed_settings(dir.path(), &Settings { max_target_relays: 1, ..test_settings() }).await;
    let host = Host {
        settings: Some(Settings { allow_private_relays: false, ..test_settings() }),
        relay: Some(inside.relay()),
        admit: None,
    };
    let dvm = Dvm::open(&config(dir.path()), Keys::generate(), Arc::new(SystemClock), host).await.unwrap();
    let addr = serve(&dvm).await;

    let http = reqwest::Client::new();
    let nip11 = http.get(format!("http://{addr}/scheduler")).header("Accept", "application/nostr+json");
    let nip11: serde_json::Value = nip11.send().await.unwrap().json().await.unwrap();
    assert_eq!(nip11["self"], dvm.keys.public_key().to_hex());
    assert_eq!(nip11["icon"], "https://host.example.com/scheduler/picture.png");
    for path in ["admin", "api/admin/me", "metrics", "healthz"] {
        let answer = http.get(format!("http://{addr}/scheduler/{path}")).send().await.unwrap();
        assert_eq!(answer.status(), 404, "{path}");
    }
    assert!(dvm.is_healthy().await);

    let mut client = Client::connect(&format!("ws://{addr}/scheduler"), dvm.keys.public_key(), me.clone()).await;
    let (job_id, event) = (new_job_id(), note(&me, "for a neighbour"));
    let relays = ["wss://host.example.com/", "wss://nowhere.invalid"];
    let request = job_request(&me, &dvm.keys.public_key(), &payload(&job_id, now() + 1, &event, &relays));
    let (accepted, message) = client.publish(&request).await;
    assert!(accepted, "{message}");

    assert!(eventually(5 * SECOND, || async { inside.has(&event.id) }).await);
    let stored = || async { dvm.store.accepted_relays(&request.id).await.unwrap() == 1 };
    assert!(eventually(5 * SECOND, stored).await);
    assert!(dvm.metrics().await.unwrap().contains("scheduler_dvm_jobs{state=\"published\"} 1"));
    dvm.shutdown().await;
}

#[tokio::test]
async fn the_host_can_refuse_an_event() {
    let dir = tempfile::tempdir().unwrap();
    let (me, unwanted) = (Keys::generate(), Keys::generate());
    let blocked = unwanted.public_key();
    let host = Host {
        settings: Some(test_settings()),
        relay: Some(Inside::default().relay()),
        admit: Some(Arc::new(move |event, ip| match event.pubkey == blocked && ip.is_loopback() {
            true => Err(Rejection::blocked("not here")),
            false => Ok(()),
        })),
    };
    let dvm = Dvm::open(&config(dir.path()), Keys::generate(), Arc::new(SystemClock), host).await.unwrap();
    let url = format!("ws://{}/scheduler", serve(&dvm).await);
    for (keys, answer) in [(me, (true, "")), (unwanted, (false, "blocked: not here"))] {
        let mut client = Client::connect(&url, dvm.keys.public_key(), keys.clone()).await;
        let job = payload(&new_job_id(), now() + 60, &note(&keys, "later"), &[HOST_RELAY]);
        let (accepted, message) = client.publish(&job_request(&keys, &dvm.keys.public_key(), &job)).await;
        assert_eq!((accepted, message.as_str()), answer);
    }
}

#[tokio::test]
async fn a_backup_brings_back_what_was_still_to_go() {
    let (old, new) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (me, keys, inside) = (Keys::generate(), Keys::generate(), Inside::default());
    let host = || Host { settings: Some(test_settings()), relay: Some(inside.relay()), admit: None };
    assert!(pending_requests(old.path()).await.unwrap().is_empty());

    let dvm = Dvm::open(&config(old.path()), keys.clone(), Arc::new(SystemClock), host()).await.unwrap();
    let mut client = Client::connect(&format!("ws://{}/scheduler", serve(&dvm).await), keys.public_key(), me.clone()).await;
    let mut schedule = async |text: &str, at: u64| {
        let event = note(&me, text);
        let request = job_request(&me, &keys.public_key(), &payload(&new_job_id(), at, &event, &[HOST_RELAY]));
        let (accepted, message) = client.publish(&request).await;
        assert!(accepted, "{message}");
        (event.id, request.id)
    };
    let (sent, _) = schedule("already gone", now()).await;
    let (waiting, request) = schedule("still to go", now() + 4).await;
    let (_, cancelled) = schedule("cancelled", now() + 4).await;
    let (accepted, message) = client.publish(&cancellation(&me, &keys.public_key(), &cancelled)).await;
    assert!(accepted, "{message}");
    assert!(eventually(5 * SECOND, || async { inside.has(&sent) }).await);
    let only_one = || async { pending_requests(old.path()).await.unwrap().len() == 1 };
    assert!(eventually(5 * SECOND, only_one).await);
    let requests = pending_requests(old.path()).await.unwrap();
    assert_eq!(requests[0].id, request);
    dvm.shutdown().await;

    restore_requests(new.path(), &requests).await.unwrap();
    let dvm = Dvm::open(&config(new.path()), keys, Arc::new(SystemClock), host()).await.unwrap();
    assert!(dvm.store.job(&request).await.unwrap().is_some());
    assert!(eventually(10 * SECOND, || async { inside.has(&waiting) }).await);
    dvm.shutdown().await;
}
