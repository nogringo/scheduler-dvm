mod common;

use std::time::Duration;

use common::*;
use nostr::prelude::*;
use nostr_sdk::local_relay::LocalRelay;
use scheduler_dvm::lifecycle::BY_OPERATOR;
use scheduler_dvm::settings::Settings;
use scheduler_dvm::store::JobState;
use serde_json::{Value, json};

const WAIT: Duration = Duration::from_secs(8);
const TARGET: &str = "wss://relay.primal.net";

async fn logged_in(settings: Settings) -> (TestDvm, AdminClient, Keys) {
    let admin = Keys::generate();
    let t = TestDvm::start_admin(settings, &[&admin], |_| {}).await;
    let mut api = AdminClient::new(&t);
    api.login(&admin).await;
    (t, api, admin)
}

async fn schedule(t: &TestDvm, keys: &Keys, at: u64, relays: &[&str]) -> (String, Event, Event) {
    let mut c = t.client(keys).await;
    let id = new_job_id();
    let event = note(keys, &format!("secret plans {id}"));
    let request = job_request(keys, &t.pubkey(), &payload(&id, at, &event, relays));
    let (ok, msg) = c.publish(&request).await;
    assert!(ok, "{msg}");
    (id, event, request)
}

fn actions(audit: &Value) -> Vec<String> {
    audit["entries"].as_array().unwrap().iter().map(|e| e["action"].as_str().unwrap().to_string()).collect()
}

#[tokio::test]
async fn login_checks_the_nip98_event() {
    let admin = Keys::generate();
    let t = TestDvm::start_admin(test_settings(), &[&admin], |_| {}).await;
    let mut api = AdminClient::new(&t);
    let url = format!("{HTTP_BASE}/api/admin/login");
    let now = Timestamp::now();

    let cases = [
        ("no header", None, 401),
        ("not an admin", Some(nip98(&Keys::generate(), &url, "POST", None, now)), 403),
        ("another url", Some(nip98(&admin, "https://evil.example.com/api/admin/login", "POST", None, now)), 401),
        ("wrong method", Some(nip98(&admin, &url, "GET", None, now)), 401),
        ("stale", Some(nip98(&admin, &url, "POST", None, Timestamp::from_secs(now.as_secs() - 300))), 401),
    ];
    for (name, auth, expected) in cases {
        let (status, body, _) = api.login_with(auth).await;
        assert_eq!(status, expected, "{name}: {body}");
    }

    let auth = nip98(&admin, &url, "POST", None, now);
    let (status, body, cookie) = api.login_with(Some(auth.clone())).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["pubkey"], admin.public_key().to_hex());
    let cookie = cookie.unwrap();
    for attribute in ["HttpOnly", "SameSite=Strict", "Secure", "Max-Age=43200", "Path=/"] {
        assert!(cookie.contains(attribute), "{cookie}");
    }
    let (status, _, _) = api.login_with(Some(auth)).await;
    assert_eq!(status, 401, "a NIP-98 event is accepted once");
}

#[tokio::test]
async fn login_is_closed_without_configured_admins() {
    let t = TestDvm::start(test_settings()).await;
    let mut api = AdminClient::new(&t);
    let auth = nip98(&Keys::generate(), &format!("{HTTP_BASE}/api/admin/login"), "POST", None, Timestamp::now());
    let (status, _, _) = api.login_with(Some(auth)).await;
    assert_eq!(status, 403);
}

#[tokio::test]
async fn sessions_guard_the_api() {
    let admin = Keys::generate();
    let t = TestDvm::start_admin(test_settings(), &[&admin], |_| {}).await;
    let mut api = AdminClient::new(&t);
    assert_eq!(api.get("/api/admin/me").await.0, 401);

    api.login(&admin).await;
    let (status, me) = api.get("/api/admin/me").await;
    assert_eq!(status, 200);
    assert_eq!(me["npub"], admin.public_key().to_bech32().unwrap());

    let cookie = api.cookie.clone().unwrap();
    let bare = reqwest::Client::new()
        .post(format!("{}/api/admin/logout", t.http))
        .header("Cookie", cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(bare.status(), 403, "mutations need X-Requested-With");

    assert_eq!(api.post("/api/admin/logout", None).await.0, 204);
    assert_eq!(api.get("/api/admin/me").await.0, 401);
    api.login(&admin).await;
    let (_, audit) = api.get("/api/admin/audit").await;
    assert_eq!(actions(&audit), ["login", "logout", "login"]);
}

#[tokio::test]
async fn lists_jobs_and_deliveries_without_their_content() {
    let (t, api, _) = logged_in(test_settings()).await;
    let target = TargetRelay::start(Reply::Accept).await;
    let keys = Keys::generate();
    let (id, event, request) = schedule(&t, &keys, now() + 2, &[&target.url]).await;
    assert!(target.wait_for(&event.id, WAIT).await.is_some());
    assert!(eventually(WAIT, || async { t.job(&request.id).await.state == JobState::Published }).await);

    let (status, list) = api.get("/api/admin/jobs?state=published").await;
    assert_eq!(status, 200);
    let jobs = list["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0]["job_id"], id);
    assert_eq!(jobs[0]["event_id"], event.id.to_hex());
    assert!(!list.to_string().contains("secret plans"), "content leaked into the list");

    let (_, detail) = api.get(&format!("/api/admin/jobs/{}", request.id)).await;
    assert!(!detail.to_string().contains("secret plans"));
    assert_eq!(detail["deliveries"][0]["outcome"], "accepted");

    let (_, overview) = api.get("/api/admin/overview").await;
    let nprofile = Nip19Profile::from_bech32(overview["nprofile"].as_str().unwrap()).unwrap();
    assert_eq!(nprofile.public_key, t.pubkey());
    assert_eq!(nprofile.relays, [RelayUrl::parse(PUBLIC_URL).unwrap()]);
    assert_eq!(overview["jobs"]["published"], 1);
    assert_eq!(overview["lateness_ms"]["count"], 1);
    assert!(overview["lateness_ms"]["p50"].as_i64().unwrap() < 1000);

    let (_, relays) = api.get("/api/admin/relays").await;
    assert_eq!(relays["targets"][0]["accepted"], 1);
}

#[tokio::test]
async fn revealing_content_is_explicit_and_audited() {
    let (t, api, _) = logged_in(test_settings()).await;
    let keys = Keys::generate();
    let (_, event, request) = schedule(&t, &keys, now() + 3600, &[TARGET]).await;

    let (status, revealed) = api.post(&format!("/api/admin/jobs/{}/reveal", request.id), None).await;
    assert_eq!(status, 200);
    assert_eq!(revealed["event"]["content"], event.content);
    let (_, audit) = api.get("/api/admin/audit").await;
    assert_eq!(audit["entries"][0]["action"], "reveal");
    assert_eq!(audit["entries"][0]["target"], request.id.to_hex());
}

#[tokio::test]
async fn revealing_can_be_disabled() {
    let admin = Keys::generate();
    let t = TestDvm::start_admin(test_settings(), &[&admin], |c| c.admin.allow_content_reveal = false).await;
    let mut api = AdminClient::new(&t);
    api.login(&admin).await;
    let (_, _, request) = schedule(&t, &Keys::generate(), now() + 3600, &[TARGET]).await;
    let (status, _) = api.post(&format!("/api/admin/jobs/{}/reveal", request.id), None).await;
    assert_eq!(status, 403);
}

#[tokio::test]
async fn the_operator_cancels_and_retries_jobs() {
    let (t, api, _) = logged_in(test_settings()).await;
    let keys = Keys::generate();
    let mut c = t.client(&keys).await;

    let (id, _, request) = schedule(&t, &keys, now() + 3600, &[TARGET]).await;
    assert_eq!(api.post(&format!("/api/admin/jobs/{}/cancel", request.id), None).await.0, 204);
    let entry = c.wait_feedback(&id, "cancelled", WAIT).await.expect("cancelled feedback");
    assert_eq!(entry.message.as_deref(), Some(BY_OPERATOR));
    assert_eq!(api.post(&format!("/api/admin/jobs/{}/cancel", request.id), None).await.0, 409);

    let target = TargetRelay::scripted(vec![Reply::Reject("blocked: not yet")], Reply::Accept).await;
    let (id, event, request) = schedule(&t, &keys, now() + 2, &[&target.url]).await;
    assert!(c.wait_feedback(&id, "failed", WAIT).await.is_some());
    assert_eq!(api.post(&format!("/api/admin/jobs/{}/retry", request.id), None).await.0, 202);
    assert!(c.wait_feedback(&id, "published", WAIT).await.is_some());
    assert_eq!(target.received(&event.id).len(), 2);
    assert_eq!(api.post(&format!("/api/admin/jobs/{}/retry", request.id), None).await.0, 409);
}

#[tokio::test]
async fn settings_apply_without_a_restart() {
    let (t, api, _) = logged_in(test_settings()).await;

    let mut profile = serde_json::to_value(Settings::default().profile).unwrap();
    profile["name"] = json!("Night Shift");
    let (status, body) = api.put("/api/admin/settings", json!({ "profile": profile })).await;
    assert_eq!(status, 200, "{body}");
    let nip11 = api.nip11().await;
    assert_eq!(nip11["name"], "Night Shift");
    assert_eq!(nip11["icon"], "https://dvm.example.com/picture.png");
    let renamed = eventually(WAIT, || async {
        let mut c = t.client(&Keys::generate()).await;
        let profiles = c.query(json!({ "kinds": [0], "authors": [t.pubkey()] })).await.unwrap();
        profiles.iter().any(|e| e.content.contains("Night Shift"))
    })
    .await;
    assert!(renamed, "kind 0 not announced again");

    let public = LocalRelay::builder().build();
    public.run().await.unwrap();
    let public_url = public.url().await.to_string();
    let own = "wss://dvm.example.com";
    let (status, _) = api.put("/api/admin/settings", json!({ "intake_relays": [own, public_url] })).await;
    assert_eq!(status, 200);
    let (_, relays) = api.get("/api/admin/relays").await;
    assert_eq!(relays["intake"].as_array().unwrap().len(), 1, "the DVM does not listen to itself: {relays}");
    let listed = eventually(WAIT, || async {
        let mut c = t.client(&Keys::generate()).await;
        let lists = c.query(json!({ "kinds": [10002], "authors": [t.pubkey()] })).await.unwrap();
        lists.iter().any(|e| e.tags.iter().filter(|t| t.kind() == "r").count() == 2)
    })
    .await;
    assert!(listed, "kind 10002 not announced again");
    let keys = Keys::generate();
    let mut via_public = Client::connect(&public_url, t.pubkey(), keys.clone()).await;
    let request = job_request(&keys, &t.pubkey(), &payload(&new_job_id(), now() + 3600, &note(&keys, "x"), &[TARGET]));
    assert!(via_public.publish(&request).await.0);
    assert!(eventually(WAIT, || async { t.dvm.store.job(&request.id).await.unwrap().is_some() }).await);

    let (status, body) = api.put("/api/admin/settings", json!({ "publish_concurrency": 8 })).await;
    assert_eq!(body["restart_required"], json!(["publish_concurrency"]), "{status} {body}");
    assert_eq!(api.put("/api/admin/settings", json!({ "lisen": 1 })).await.0, 400);
    assert_eq!(api.put("/api/admin/settings", json!({ "intake_relays": ["nope"] })).await.0, 400);
}

#[tokio::test]
async fn bans_cancel_pending_jobs_and_block_new_ones() {
    let (t, api, _) = logged_in(test_settings()).await;
    let spammer = Keys::generate();
    let mut c = t.client(&spammer).await;
    let (id, _, request) = schedule(&t, &spammer, now() + 3600, &[TARGET]).await;

    let npub = spammer.public_key().to_bech32().unwrap();
    let ban = json!({ "kind": "pubkey", "value": npub, "reason": "spam" });
    assert_eq!(api.post("/api/admin/bans", Some(ban)).await.0, 204);
    assert_eq!(t.job(&request.id).await.state, JobState::Cancelled);
    let entry = c.wait_feedback(&id, "cancelled", WAIT).await.unwrap();
    assert_eq!(entry.message.as_deref(), Some(BY_OPERATOR));
    let another = job_request(&spammer, &t.pubkey(), &payload(&new_job_id(), now() + 3600, &note(&spammer, "y"), &[TARGET]));
    let (ok, msg) = c.publish(&another).await;
    assert!(!ok && msg == "blocked: banned from this DVM", "{msg}");

    let (_, bans) = api.get("/api/admin/bans").await;
    assert_eq!(bans["pubkeys"][0]["value"], spammer.public_key().to_hex());
    assert_eq!(bans["pubkeys"][0]["reason"], "spam");
    assert_eq!(api.delete(&format!("/api/admin/bans/pubkey/{}", spammer.public_key())).await.0, 204);
    assert!(c.publish(&another).await.0);

    let author = Keys::generate();
    let (_, _, request) = schedule(&t, &author, now() + 3600, &[TARGET]).await;
    let ban = json!({ "kind": "event", "value": request.id.to_hex() });
    assert_eq!(api.post("/api/admin/bans", Some(ban)).await.0, 204);
    assert_eq!(t.job(&request.id).await.state, JobState::Cancelled);
    let mut reader = t.client(&author).await;
    reader.auth().await;
    assert!(reader.query(json!({ "ids": [request.id] })).await.unwrap().is_empty());

    assert_eq!(api.post("/api/admin/bans", Some(json!({ "kind": "ip", "value": "127.0.0.1" }))).await.0, 204);
    assert!(tokio_tungstenite::connect_async(&t.url).await.is_err(), "blocked IP still connects");
    assert_eq!(api.delete("/api/admin/bans/ip/127.0.0.1").await.0, 204);
    assert!(tokio_tungstenite::connect_async(&t.url).await.is_ok());

    let (_, audit) = api.get("/api/admin/audit").await;
    assert_eq!(actions(&audit)[..4], ["unban", "ban", "ban", "unban"]);
}

#[tokio::test]
async fn nip86_manages_the_relay() {
    let admin = Keys::generate();
    let t = TestDvm::start_admin(test_settings(), &[&admin], |_| {}).await;
    let api = AdminClient::new(&t);
    let url = format!("{HTTP_BASE}/");

    let (status, body) = api.nip86(&admin, &url, "supportedmethods", json!([])).await;
    assert_eq!(status, 200);
    assert!(body["result"].as_array().unwrap().contains(&json!("banpubkey")));

    let spammer = Keys::generate().public_key().to_hex();
    let (_, body) = api.nip86(&admin, &url, "banpubkey", json!([spammer, "spam"])).await;
    assert_eq!(body["result"], true);
    let (_, body) = api.nip86(&admin, "wss://dvm.example.com", "listbannedpubkeys", json!([])).await;
    assert_eq!(body["result"], json!([{ "pubkey": spammer, "reason": "spam" }]));

    let (_, body) = api.nip86(&admin, &url, "changerelayname", json!(["Night Shift"])).await;
    assert_eq!(body["result"], true);
    assert_eq!(api.nip11().await["name"], "Night Shift");

    let (_, body) = api.nip86(&admin, &url, "allowkind", json!([1])).await;
    assert!(body["error"].as_str().unwrap().contains("unsupported"));
    let (status, _) = api.nip86(&Keys::generate(), &url, "supportedmethods", json!([])).await;
    assert_eq!(status, 401, "not an admin");

    let unsigned_body = serde_json::to_vec(&json!({ "method": "supportedmethods", "params": [] })).unwrap();
    let no_payload = reqwest::Client::new()
        .post(format!("{}/", t.http))
        .header("Content-Type", "application/nostr+json+rpc")
        .header("Authorization", nip98(&admin, &url, "POST", None, Timestamp::now()))
        .body(unsigned_body)
        .send()
        .await
        .unwrap();
    assert_eq!(no_payload.status(), 401, "NIP-86 requires the payload tag");
}

#[tokio::test]
async fn serves_the_admin_app_with_a_fallback_for_its_routes() {
    let t = TestDvm::start(test_settings()).await;
    let built = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("admin/build/index.html").exists();
    for path in ["/admin", "/admin/", "/admin/jobs", "/admin/settings"] {
        let response = reqwest::get(format!("{}{path}", t.http)).await.unwrap();
        if built {
            assert_eq!(response.status(), 200, "{path}");
            assert!(response.text().await.unwrap().contains("<!doctype html>"), "{path}");
        } else {
            assert_eq!(response.status(), 503, "{path}");
        }
    }
    if built {
        let icon = reqwest::get(format!("{}/admin/favicon.svg", t.http)).await.unwrap();
        assert_eq!(icon.headers()["content-type"], "image/svg+xml");
    }
}
