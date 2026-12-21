mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use nostr::prelude::*;
use nostr_sdk::local_relay::{LocalRelay, LocalRelayBuilderNip42};
use scheduler_dvm::announce::{self, HANDLER_ID};
use scheduler_dvm::clock::OffsetClock;
use scheduler_dvm::settings::Settings;
use scheduler_dvm::store::{JobState, Store};
use serde_json::{Value, json};

const WAIT: Duration = Duration::from_secs(8);

/// Stands in for a public relay: stores anything, supports NIP-09, NIP-42 and NIP-77.
async fn public_relay(nip42: bool) -> (LocalRelay, String) {
    let mut builder = LocalRelay::builder();
    if nip42 {
        builder = builder.nip42(LocalRelayBuilderNip42::read());
    }
    let relay = builder.build();
    relay.run().await.unwrap();
    let url = relay.url().await.to_string();
    (relay, url)
}

fn listening_to(url: &str) -> Settings {
    Settings { intake_relays: vec![url.into()], ..test_settings() }
}

fn same_relay(a: &str, b: &str) -> bool {
    RelayUrl::parse(a).unwrap() == RelayUrl::parse(b).unwrap()
}

fn tag<'a>(event: &'a Event, name: &str) -> Vec<&'a [String]> {
    event.tags.iter().filter(|t| t.kind() == name).map(|t| t.as_slice()).collect()
}

#[tokio::test]
async fn nip11_describes_the_dvm_and_its_limits() {
    let t = TestDvm::start(test_settings()).await;
    let http = reqwest::Client::new();

    let response = http.get(&t.http).header("Accept", "application/nostr+json").send().await.unwrap();
    assert_eq!(response.headers()["access-control-allow-methods"], "GET, OPTIONS");
    assert_eq!(response.headers()["access-control-allow-headers"], "*");
    let doc: Value = response.json().await.unwrap();
    assert_eq!(doc["self"], t.pubkey().to_hex());
    assert!(doc.get("pubkey").is_none(), "no operator configured");
    assert!(doc.get("software").is_none(), "software must be a URL");
    assert_eq!(doc["name"], "Scheduler DVM");
    assert_eq!(doc["limitation"]["max_subscriptions"], 500);

    let preflight = http.request(reqwest::Method::OPTIONS, &t.http).send().await.unwrap();
    assert_eq!(preflight.status(), 204);
    assert_eq!(preflight.headers()["access-control-allow-origin"], "*");
}

#[tokio::test]
async fn announces_its_profile_relays_and_handler() {
    let target = TargetRelay::start(Reply::Accept).await;
    let (_public, public_url) = public_relay(false).await;
    let settings = Settings {
        intake_relays: vec!["wss://dvm.example.com".into(), public_url.clone()],
        announce_relays: vec![target.url.clone()],
        ..test_settings()
    };
    let t = TestDvm::start(settings).await;

    let announced = eventually(WAIT, || async { target.events().len() == 3 }).await;
    assert!(announced, "got {:?}", target.events().iter().map(|e| e.kind).collect::<Vec<_>>());
    assert!(target.events().iter().all(|e| e.pubkey == t.pubkey()));

    let mut c = t.client(&Keys::generate()).await;
    let own = c.query(json!({ "kinds": [0, 10002, 31990], "authors": [t.pubkey()] })).await.unwrap();
    assert_eq!(own.len(), 3);
    let find = |kind: u16| own.iter().find(|e| e.kind.as_u16() == kind).unwrap();

    let profile: Value = serde_json::from_str(&find(0).content).unwrap();
    assert_eq!(profile["name"], "Scheduler DVM");
    assert_eq!(profile["bot"], true);
    assert_eq!(profile["picture"], "https://dvm.example.com/picture.png");
    let picture = reqwest::get(format!("{}/picture.png", t.http)).await.unwrap();
    assert_eq!(picture.headers()["content-type"], "image/png");
    assert!(picture.bytes().await.unwrap().starts_with(b"\x89PNG"));

    let relays = tag(find(10002), "r");
    assert_eq!(relays.len(), 2, "the DVM's own relay is there once: {relays:?}");
    assert!(same_relay(&relays[0][1], "wss://dvm.example.com") && relays[0].len() == 2, "{relays:?}");
    assert!(same_relay(&relays[1][1], &public_url) && relays[1][2] == "read", "{relays:?}");

    let handler = find(31990);
    assert_eq!(tag(handler, "d")[0][1], HANDLER_ID);
    assert_eq!(tag(handler, "k")[0][1], "5905");
    assert_eq!(tag(handler, "t")[0][1], "scheduler");
}

#[test]
fn names_only_its_own_relay_by_default() {
    let own = RelayUrl::parse("wss://dvm.example.com").unwrap();
    let events = announce::build(&Keys::generate(), &own, &Settings::default(), Timestamp::now()).unwrap();
    let relays = tag(events.iter().find(|e| e.kind == Kind::RelayList).unwrap(), "r");
    assert_eq!(relays.len(), 1, "{relays:?}");
    assert!(same_relay(&relays[0][1], own.as_str()));
}

#[tokio::test]
async fn an_unlisted_dvm_starts_without_public_relays() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("state.sqlite")).await.unwrap();

    assert_eq!(store.settings(&Settings::initial(false)).await.unwrap(), Settings::default());
    let unlisted = store.settings(&Settings::initial(true)).await.unwrap();
    assert!(unlisted.announce_relays.is_empty() && unlisted.intake_relays.is_empty());

    // What the admin saves wins.
    let announce_relays = vec!["wss://relay.example.com".to_string()];
    store.save_settings(&Settings { announce_relays: announce_relays.clone(), ..unlisted }).await.unwrap();
    assert_eq!(store.settings(&Settings::initial(true)).await.unwrap().announce_relays, announce_relays);
}

#[tokio::test]
async fn schedules_jobs_sent_to_a_public_relay() {
    let (_public, public_url) = public_relay(false).await;
    let target = TargetRelay::start(Reply::Accept).await;
    let t = TestDvm::start(listening_to(&public_url)).await;
    let keys = Keys::generate();
    let mut public = Client::connect(&public_url, t.pubkey(), keys.clone()).await;
    let id = new_job_id();
    let event = note(&keys, "via a public relay");
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 3, &event, &[&target.url]));
    assert!(public.publish(&request).await.0);

    assert!(target.wait_for(&event.id, WAIT).await.is_some());
    let row = t.job(&request.id).await;
    assert!(same_relay(&row.source, &public_url), "source {}", row.source);
    let entry = public.wait_feedback(&id, "published", WAIT).await.expect("feedback on the public relay");
    assert_eq!(entry.message.as_deref(), Some("accepted by 1/1 relays"));
    let cursor = t.dvm.store.cursor(&RelayUrl::parse(&public_url).unwrap()).await.unwrap();
    assert!(cursor.is_some());
}

#[tokio::test]
async fn answers_invalid_requests_on_the_public_relay() {
    let (_public, public_url) = public_relay(false).await;
    let t = TestDvm::start(listening_to(&public_url)).await;
    let keys = Keys::generate();
    let mut public = Client::connect(&public_url, t.pubkey(), keys.clone()).await;
    let id = new_job_id();
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() - 3600, &note(&keys, "late"), &["wss://relay.primal.net"]));
    assert!(public.publish(&request).await.0);

    let entry = public.wait_feedback(&id, "error", WAIT).await.expect("error on the public relay");
    assert_eq!(entry.message.as_deref(), Some("invalid: schedule_at is in the past"));
    assert!(t.dvm.store.job(&request.id).await.unwrap().is_none());
}

#[tokio::test]
async fn cancels_through_a_public_relay() {
    let (_public, public_url) = public_relay(false).await;
    let t = TestDvm::start(listening_to(&public_url)).await;
    let keys = Keys::generate();
    let mut public = Client::connect(&public_url, t.pubkey(), keys.clone()).await;
    let id = new_job_id();
    let request = job_request(&keys, &t.pubkey(), &payload(&id, now() + 3600, &note(&keys, "x"), &["wss://relay.primal.net"]));
    assert!(public.publish(&request).await.0);
    assert!(public.wait_feedback(&id, "scheduled", WAIT).await.is_some());

    assert!(public.publish(&cancellation(&keys, &t.pubkey(), &request.id)).await.0);
    assert!(public.wait_feedback(&id, "cancelled", WAIT).await.is_some());
    assert_eq!(t.job(&request.id).await.state, JobState::Cancelled);
}

#[tokio::test]
async fn picks_up_requests_sent_while_it_was_down() {
    let (_public, public_url) = public_relay(false).await;
    let keys = Keys::generate();
    let dvm_keys = Keys::generate();
    let mut public = Client::connect(&public_url, dvm_keys.public_key(), keys.clone()).await;
    let request = job_request(&keys, &dvm_keys.public_key(), &payload(&new_job_id(), now() + 3600, &note(&keys, "early"), &["wss://relay.primal.net"]));
    assert!(public.publish(&request).await.0);

    let t = TestDvm::start_with_keys(listening_to(&public_url), dvm_keys).await;
    let found = eventually(WAIT, || async { t.dvm.store.job(&request.id).await.unwrap().is_some() }).await;
    assert!(found);
}

/// The live subscription only asks for events newer than `since`. A request dated
/// before that is only reachable through negentropy.
#[tokio::test]
async fn negentropy_finds_requests_the_subscription_cannot_see() {
    let (_public, public_url) = public_relay(false).await;
    let t = TestDvm::start(listening_to(&public_url)).await;
    let url = RelayUrl::parse(&public_url).unwrap();
    assert!(eventually(WAIT, || async { t.dvm.store.cursor(&url).await.unwrap().is_some() }).await);

    let keys = Keys::generate();
    let mut public = Client::connect(&public_url, t.pubkey(), keys.clone()).await;
    let backdated = Timestamp::from_secs(now() - 2 * 3600);
    let p = payload(&new_job_id(), now() + 3600, &note(&keys, "backdated"), &["wss://relay.primal.net"]);
    let request = job_request_at(&keys, &t.pubkey(), &p, backdated);
    assert!(public.publish(&request).await.0);

    let found = eventually(WAIT, || async { t.dvm.store.job(&request.id).await.unwrap().is_some() }).await;
    assert!(found, "negentropy did not fetch the backdated request");
}

#[tokio::test]
async fn authenticates_to_relays_that_require_it() {
    let (_public, public_url) = public_relay(true).await;
    let t = TestDvm::start(listening_to(&public_url)).await;
    let keys = Keys::generate();
    let mut public = Client::connect(&public_url, t.pubkey(), keys.clone()).await;
    let request = job_request(&keys, &t.pubkey(), &payload(&new_job_id(), now() + 3600, &note(&keys, "auth"), &["wss://relay.primal.net"]));
    assert!(public.publish(&request).await.0);

    let found = eventually(WAIT, || async { t.dvm.store.job(&request.id).await.unwrap().is_some() }).await;
    assert!(found);
}

/// A burst over the rate limit is not dropped: the extra requests wait and go through later.
#[tokio::test]
async fn defers_intake_requests_over_the_rate_limit() {
    let (_public, public_url) = public_relay(false).await;
    let clock = Arc::new(OffsetClock::default());
    let t = TestDvm::start_with_clock(Settings { requests_per_minute: 2, ..listening_to(&public_url) }, clock.clone()).await;
    let keys = Keys::generate();
    let mut public = Client::connect(&public_url, t.pubkey(), keys.clone()).await;
    let mut requests = Vec::new();
    for i in 0..3 {
        let p = payload(&new_job_id(), now() + 3600, &note(&keys, &format!("burst {i}")), &["wss://relay.primal.net"]);
        let request = job_request(&keys, &t.pubkey(), &p);
        assert!(public.publish(&request).await.0);
        requests.push(request);
    }
    let scheduled = || async {
        let mut n = 0;
        for r in &requests {
            if t.dvm.store.job(&r.id).await.unwrap().is_some() {
                n += 1;
            }
        }
        n
    };

    assert!(eventually(WAIT, || async { scheduled().await == 2 }).await);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(scheduled().await, 2, "the third request waits for the limit");
    clock.advance(60_000);
    assert!(eventually(WAIT, || async { scheduled().await == 3 }).await, "the deferred request was dropped");
}

/// Read only: subscribes and reconciles with a real public relay, publishes nothing.
#[tokio::test]
#[ignore = "needs network access"]
async fn listens_to_a_real_public_relay() {
    let url = "wss://relay.primal.net";
    let settings = Settings { allow_private_relays: false, connect_timeout_ms: 5_000, ..listening_to(url) };
    let t = TestDvm::start(settings).await;
    let url = RelayUrl::parse(url).unwrap();
    let synced = eventually(Duration::from_secs(15), || async { t.dvm.store.cursor(&url).await.unwrap().is_some() }).await;
    assert!(synced, "no EOSE from {url}");
}
