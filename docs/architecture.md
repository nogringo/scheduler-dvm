# Scheduler DVM architecture

Status: draft, 2026-11-28. Implements the [Scheduler DVM spec](https://openspecs.uid.ovh/spec/npub1kg4sdvz3l4fr99n2jdz2vdxe2mpacva87hkdetv76ywacsfq5leqquw5te/scheduler-dvm) (kinds 5905, 7000, 5 and 31990).

## 1. Goal

A scheduler DVM accepts a signed Nostr event and publishes it at a requested time. Its whole promise is reliability: a job that got an `OK true` is published on time, and a job that was cancelled is never published. Everything below follows from that promise, then from privacy, then from ease of self-hosting.

## 2. Decisions

| Decision | Why |
|---|---|
| The DVM runs its own relay, which is its inbox and its event store | A real `OK` (the job is on disk), no missed requests or cancellations, request metadata stays off public relays |
| One list, empty by default, for the other relays the DVM listens to and names in its kind 10002 | In NIP-65, a `read` relay is one that is listened to. Such a relay takes requests while the DVM is down, but it sees who sends them, so the operator has to choose it |
| Anyone can schedule any signed event | The spec says so. The DVM never compares `signed_event.pubkey` with the requester |
| Rust for the service, built on rust-nostr's `LocalRelay` | Ready-made embeddable relay, strong typing for the job state machine, one small binary |
| SvelteKit admin (static adapter), embedded in the binary | The admin is a web UI. Small bundle to embed, little boilerplate for a handful of screens. One binary to deploy |
| The admin shows job metadata only by default | Operating the service does not need the content. Revealing it is an explicit, audited action |
| nostr-sdk is forked in `forks/nostr-sdk` to close the `LocalRelay` gaps (section 14) | No waiting on upstream. The changes can be proposed upstream later |
| Abuse and timing defaults from section 8 | Confirmed as they are |

The `LocalRelay` choices were validated by the spike in [spikes/local-relay](../spikes/local-relay/src/main.rs).

## 3. Overview

One process, one listening port, behind a TLS reverse proxy.

```
  Nostr clients                                  public relays
       |  5905, kind 5, REQ                           |  5905, kind 5 (fallback)
       v                                              v
+------+----------------------------------------------+---------------+
|  HTTP front (axum)                           Public relay intake    |
|    websocket upgrade ----+                          |               |
|    NIP-11, NIP-86,       |                          |               |
|    /admin, /api/admin,   v                          v               |
|    /metrics          Inbox relay  --------->  Job validation        |
|                     (LocalRelay)   policy          |               |
|                          |                         | add_event     |
|                          v                         v               |
|                     Event store (LMDB) <-----------+               |
|                          | save hook                               |
|                          v                                         |
|                     State store (SQLite) <---> Scheduler           |
|                                                    |               |
|                                                    v               |
|                     Feedback (7000) <---------- Publisher ---------+--> target relays
+---------------------------------------------------------------------+
```

## 4. Components

### 4.1 HTTP front

A single axum server owns the port. It dispatches on the request:

- `GET /` with `Upgrade: websocket`: axum does the handshake and hands the upgraded stream to `LocalRelay::take_connection`.
- `GET /` with `Accept: application/nostr+json`: the NIP-11 document, with the CORS headers NIP-11 requires (`OPTIONS /` answers preflights). `name`, `description` and `icon` come from the profile setting. `self` is the DVM's pubkey, `pubkey` the first configured admin (omitted when there is none). `limitation` gives the values the inbox relay enforces. There is no `software` field until the project has a homepage, since NIP-11 requires a URL there.
- `POST /` with `Content-Type: application/nostr+json+rpc`: the NIP-86 relay management API, authorized with NIP-98.
- `GET /`: a short landing page that says what the service is, its npub and its `nprofile`, and how to use it.
- `/admin/*`: the embedded admin app (static files).
- `/api/admin/*`: the admin API (see 4.10).
- `/healthz` and `/metrics` (section 10).
- `/picture.png`: the default profile picture, embedded in the binary (source in `assets/picture.svg`).

The client address passed to the relay comes from `X-Forwarded-For` only when `trust_proxy_headers` is set.

### 4.2 Inbox relay

`LocalRelay` from nostr-sdk 0.45 (`local-relay` feature), configured with:

- the LMDB store wrapped by `NotifyingDb` (4.5), so the state store hears about a request only after it is saved;
- a write policy that accepts only kind 5905 events with `p` = DVM and kind 5 events with `p` = DVM and `k` = 5905. A 5905 is decrypted and validated (4.4) before the relay answers, so a bad job gets `OK false` with a clear message such as `invalid: schedule_at is in the past`;
- a query policy that limits what can be read, given the NIP-42 authenticated pubkey (section 7);
- NIP-42 on demand: the relay never asks for authentication by itself. The query policy asks for it when a filter reaches kind 5905 or kind 5, and the relay then sends an AUTH challenge followed by `CLOSED auth-required:`. AUTH events must name `public_url`, not the address the socket reached;
- `max_event_size` raised to 256 KB (the default 64 KB is too small for long-form events).

The library's order of operations is policy, duplicate check, save, `OK true`. An `OK true` therefore means the job is on disk.

The DVM's own events (7000 feedback, kind 0, 10002, 31990) are inserted with `add_event`, which bypasses the write policy.

### 4.3 Public relay intake

The intake relays are the NIP-65 relays of the DVM besides its own. There are none by default. One task per intake relay subscribes with `{"kinds":[5905,5],"#p":[<dvm>],"since":...}`. It is written by hand on tokio-tungstenite: the nostr-sdk client stores what it receives straight into its database, which would skip validation and lose the source relay.

- **Cursor.** Each relay has a cursor in SQLite, set to the current time at the first EOSE and every minute while connected. A new session subscribes from the cursor minus `intake_margin_secs` (10 minutes), or from now minus that margin the first time.
- **Negentropy (NIP-77).** Right after the first EOSE, then every `negentropy_interval_secs` (15 minutes), the task reconciles the last `intake_lookback_secs` (7 days) with the relay and fetches what the event store lacks. This catches what the live subscription cannot see, such as a request dated before its `since` or one missed during a websocket drop. Requests the DVM deleted (cancelled) or refused are not fetched again. A relay without NIP-77 answers `NEG-ERR` and only the subscription is used.
- **NIP-42.** When a relay asks for authentication, the task answers with the DVM's key, then subscribes again.
- **Reconnection.** Exponential backoff from 1 second to 1 minute.

Received events go through the same validation as the write policy, then into the event store with `add_event`. The source relay is recorded with the job, so its feedback is published there too. An `error` for a request refused on an intake relay goes to that relay.

A request refused for a passing reason (the requester's rate limit, an internal error) is kept in memory and tried again every 2 seconds, since its author never sees the `OK` and cannot retry. Past 10,000 such requests, the extra ones wait for the next negentropy round. A request refused for good is remembered and not fetched again.

Changing the list from the admin starts and stops the tasks at once. An empty list disables this component.

### 4.4 Job validation

One function, shared by the write policy and the intake, turns a 5905 into a `Job` or a rejection:

1. The requester is not banned, the `p` tag is the DVM and the `encrypted` tag is present.
2. The requester is under `requests_per_minute` (a token bucket per pubkey, bursts up to the same number). This is checked before decrypting, so a flood costs little. Answer: `rate-limited:`.
3. The content decrypts with NIP-44 (DVM secret key, requester pubkey).
4. The payload parses: `job_id`, `schedule_at`, `signed_event`, `relays`.
5. `job_id` is 64 hex characters and not already used by this requester.
6. `schedule_at` is no more than 60 seconds in the past and no more than `max_horizon` in the future.
7. `signed_event` has a valid id and signature. Its author and kind are not checked: any signed event is accepted, including ephemeral events and gift wraps.
8. `relays` holds 1 to `max_target_relays` valid relay URLs.
9. The requester has fewer than `max_pending_jobs` jobs `scheduled` or `publishing`. Answer: `blocked:`, since retrying soon would not help. Two requests arriving at the same moment can both pass the count, so the quota can be exceeded by a few jobs.

A kind 5 is accepted when every referenced 5905 that exists was written by the kind 5's author.

When a request is rejected but its `job_id` could be read, a 7000 `error` is also published, so clients that only watch feedback still learn about it. These are capped at 10 per minute per requester and 300 per minute in total: refused requests must not turn the DVM into a spammer on its intake relays.

### 4.5 Storage

Two stores in the data directory, each used for what it does well:

- **Event store, LMDB** (`nostr-lmdb`): the relay's events. The 5905 requests stay encrypted at rest, so the scheduled content is never stored in clear. The store handles NIP-09 deletion itself, checking that the author matches.
- **State store, SQLite** (sqlx, WAL mode, migrations): job state, delivery attempts, settings, bans, audit log, intake cursors. Metadata only, never the content.

`NotifyingDb` wraps the LMDB store. When a save succeeds it updates the state store: a new 5905 inserts a `scheduled` row, a kind 5 cancels the referenced jobs. The two stores cannot share a transaction, so the event store is the source of truth for "this job exists" and a reconciliation runs at boot (section 6).

Main tables:

```
jobs(
  request_id   TEXT PRIMARY KEY,  -- 5905 event id
  requester    TEXT NOT NULL,     -- 5905 author
  job_id       TEXT NOT NULL,
  schedule_at  INTEGER NOT NULL,
  event_id     TEXT NOT NULL,     -- id of signed_event
  event_kind   INTEGER NOT NULL,
  event_author TEXT NOT NULL,
  relays       TEXT NOT NULL,     -- JSON array
  source       TEXT NOT NULL,     -- 'inbox' or an intake relay URL
  state        TEXT NOT NULL,     -- scheduled | publishing | published | failed | cancelled
  state_at     INTEGER NOT NULL,
  published_at INTEGER,
  last_error   TEXT,
  received_at  INTEGER NOT NULL,
  notified     TEXT,              -- state whose 7000 is stored (section 4.8)
  UNIQUE(requester, job_id)
)
INDEX jobs(state, schedule_at), jobs(requester)

deliveries(request_id, relay, attempt, outcome, message, latency_ms, at)
  -- outcome: accepted | rejected | unreachable | timeout
settings(key PRIMARY KEY, value JSON)
bans(kind, value, reason, at)          -- kind: pubkey | event | ip
audit(at, admin, action, target, details)
intake_cursors(relay PRIMARY KEY, last_seen)
purged_jobs(state PRIMARY KEY, count)  -- totals of the retention purge
```

**Retention purge.** Every hour, finished jobs (published, failed, cancelled) whose last state change and `schedule_at` are both older than `retention_secs` (default 30 days, 0 keeps everything) are removed:

1. From LMDB: the job's 7000s, then the 5905. A `job_id` is only unique per requester, so only the 7000s that decrypt with this requester's key are taken.
2. From SQLite: the row, with its deliveries, while `purged_jobs` counts it.

LMDB goes first: a row without its request is harmless, while a request without its row would be scheduled again by the boot reconciliation. Requiring `schedule_at` to be old too is what keeps a purged job from coming back: a copy of its request sent again is refused as past. Retention is therefore at least 1 day and longer than the past grace period.

The same round deletes the kind 5 events older than the retention. The deletion marks they left in LMDB stay, so a cancelled request still cannot be saved again. It also deletes the old 7000s whose `job_id` no job uses any more, mostly `error`s for refused requests. The board shows the purged totals next to the live counts.

### 4.6 Scheduler

The scheduler is driven by the state store, with no in-memory queue to keep in sync:

1. Read the earliest `schedule_at` among `scheduled` jobs.
2. Sleep until that time minus the prewarm delay (15 s), or until a new job arrives with an earlier time.
3. Prewarm: load and decrypt the due jobs from LMDB, and ask the publisher to open connections to their target relays.
4. At `schedule_at`, hand each job to the publisher.

Many jobs land on round times (on the hour, at midnight), so publication runs with bounded concurrency (64 jobs at a time by default). The target precision is publication within one second of `schedule_at`.

Jobs found overdue at boot (the DVM was down) are published at once if they are less than `max_lateness` late (default 1 hour). Older ones become `failed` with the message `missed: the DVM was offline at the scheduled time`. A post published days late can do more harm than good. Setting `max_lateness` to 0 always publishes.

Time comes from the system clock (UTC). The host must run NTP. A `Clock` trait is injected so tests control time.

### 4.7 Publisher

1. Claim the job: `UPDATE jobs SET state='publishing' WHERE request_id=? AND state='scheduled'`. If no row changed, the job was cancelled in the meantime and nothing is sent.
2. Send the signed event to every target relay in parallel, through the DVM's own connection pool (tokio-tungstenite): one long-lived connection per target relay, opened on demand and closed after 5 idle minutes. nostr-sdk's pool reports relay answers as opaque errors, and the publisher needs the exact `OK` message to decide whether to retry.
3. Record every attempt in `deliveries`.
4. Once every relay has answered its first attempt (or after 10 seconds), set the job to `published` if at least one relay accepted, and publish the 7000 (`accepted by 3/4 relays`).
5. Keep retrying the relays that did not accept, in the background. These retries live in memory: after a restart, the remaining relays of an already published job are not retried.

Relay answers are classified as follows:

| Answer | Outcome |
|---|---|
| `OK true`, or any answer starting with `duplicate:` | accepted |
| `OK false` with `invalid:`, `blocked:`, `pow:`, `restricted:`, `auth-required:` | rejected, no retry (`auth-required:` only gets here once NIP-42 failed, see below) |
| `OK false` with `rate-limited:`, `error:`, an unknown prefix or none, timeout, connection failure | retry |

**NIP-42.** When a relay refuses an event with `auth-required:`, the pool answers the challenge the relay sent with a throwaway key, never the DVM's, so target relays cannot tie what the DVM publishes to its key. Once the relay accepts the AUTH, the event is sent again on the same connection. The refusal is final when the relay sent no challenge, refuses the AUTH, or answers `auth-required:` again once authenticated (a relay that wants the event's author, for example). This opens relays that only want an authenticated client.

**Proxy.** Without one, target relays see the DVM's IP address, the one its domain resolves to, and can tell which events it publishes. With `publish_proxy` set to a SOCKS5 url, such as a Tor daemon at `socks5://127.0.0.1:9050`, the publisher reaches target relays through it. Each connection sends new random SOCKS credentials, so Tor gives it its own circuit (`IsolateSOCKSAuth`) and the relays see exit addresses unrelated to each other. When the proxy is down, the attempt fails and is retried like any connection failure: the publisher never falls back to a direct connection. The DVM's own events (feedback, announcements) go through a second pool, connected directly: they are signed by the DVM key anyway, and a connection shared with scheduled events would link them. Some relays refuse or throttle Tor exits, and a new circuit takes a few seconds, which the prewarm absorbs. The proxy hides the address only: an event that arrives right after a round second with an old `created_at` still looks scheduled.

The pool resolves the relay's hostname itself and connects to the checked address, so a target relay cannot point the DVM at a private network (section 8), even through DNS rebinding.

Retries happen at +10 s, +1 min, +5 min, +30 min and +2 h. A job with no accepting relay once every relay is rejected or out of retries becomes `failed`, with a 7000 that summarizes the reasons.

Publishing is idempotent: a relay that already has the event answers `duplicate:`. Sending the same event twice after a crash is therefore harmless, which makes at-least-once delivery safe.

### 4.8 Feedback

Kind 7000 events follow the spec: authored by the DVM, no `p` tag, content encrypted with NIP-44 to the requester, `r` tag holding the `job_id`. They go to the inbox relay, and also to the source relay when the job came through the intake.

Statuses sent:

- `scheduled`: once the job is saved.
- `published`: once a relay accepts it.
- `failed`: when no relay accepts it, or the job is missed.
- `cancelled`: when a kind 5 cancels it.
- `error`: for an invalid request, or a cancellation that arrives after publication (`too late: the event was already published`). A request that reuses one of the requester's `job_id`s gets no `error`, since it would land on the existing job's status.

Clients keep the newest 7000 of a job, so each one gets a strictly later `created_at` than the previous one, even when both happen in the same second. This holds across restarts: the first feedback of a job in a process starts from the latest 7000 already stored.

Feedback is queued in memory, so a crash can lose the 7000 of the last state change. The `notified` column records which state already has its 7000 stored. At boot, every job whose `notified` lags behind its `state` gets its feedback again. An `error` is not a state and is not caught up.

### 4.9 Announcements

At boot, and whenever the operator changes them, the DVM publishes to its own relay and to the configured announcement relays:

- kind 0: profile (name, about, picture), with `"bot": true`. Without a configured picture, it points to the DVM's own `/picture.png`, which NIP-11 `icon` and the landing page use too;
- kind 10002: its own relay first and unmarked (read and write: the DVM also publishes its 7000s there), then the intake relays marked `read`. Clients that follow the outbox model (NIP-65: send to the read relays of each tagged user) then send their 5905s to the right place;
- kind 31990 (NIP-89): `d` = `scheduler-dvm`, `k` = 5905, `t` = scheduler, and the profile as content.

They are stored in the inbox relay and sent to the announcement relays at boot, then every `announce_interval_secs` (24 hours).

A DVM with no announcement relay is reached through its `nprofile`, which carries its own relay: the kind 10002 is there. The landing page, the admin and the startup log show it.

### 4.10 Admin

**Login.** The operator signs in with a NIP-07 extension or a NIP-46 remote signer (a `bunker://` address, or a `nostrconnect://` QR code asking only for `sign_event:27235`). For `nostrconnect://`, the relays are `wss://promenade.fiatjaf.com`, `wss://relay.ditto.pub` and `wss://relay.primal.net`. The login request is signed with NIP-98 (kind 27235). The server checks:

- the pubkey is in `admins` from the static config (no admin configured means no login);
- `created_at` is within 60 seconds;
- the `u` tag is `<public url in https form>/api/admin/login`, and the method matches (and the payload hash, when present);
- the signature has not been used before. The guard is keyed on the signature, not the id: two events signed in the same second for the same request share an id, while a replay reuses the exact signature.

It then sets an `HttpOnly`, `SameSite=Strict` session cookie (`Secure` when the public url is `wss://`), valid 12 hours by default. Only a SHA-256 hash of the token is stored in SQLite, so sessions survive a restart. Signing every API call through a NIP-46 signer would be too slow. Mutating requests must carry an `X-Requested-With` header, which a cross-site form cannot set. Admins cannot be added from the UI, so a stolen session cannot create new admins.

**NIP-86.** Implemented on `POST /` with `Content-Type: application/nostr+json+rpc`, so any NIP-86 tool works too: `supportedmethods`, `banpubkey`, `unbanpubkey`, `listbannedpubkeys`, `banevent`, `unbanevent`, `listbannedevents`, `blockip`, `unblockip`, `listblockedips`, `changerelayname`, `changerelaydescription`, `changerelayicon`. Every call is authorized with NIP-98 and must carry the `payload` tag, as NIP-86 requires. NIP-86 says `u` is "the relay URL": both its `https://` and `wss://` forms are accepted. Other methods answer with an `error`.

**Admin API** (JSON, session cookie):

| Endpoint | Purpose |
|---|---|
| `POST /api/admin/login`, `POST /api/admin/logout`, `GET /api/admin/me` | session |
| `GET /api/admin/overview` | job counts and purged totals, next due job, publication lateness over 24 hours (p50, p95, max, in ms), recent failures, intake relay status |
| `GET /api/admin/jobs` | job list, filtered by state, requester or kind, with a keyset cursor |
| `GET /api/admin/jobs/{id}` | job metadata and its delivery timeline |
| `POST /api/admin/jobs/{id}/reveal` | decrypts and returns the scheduled event. Audited. Disabled when `admin.allow_content_reveal = false` |
| `POST /api/admin/jobs/{id}/cancel` | operator cancellation, with a 7000 `cancelled` (`cancelled by the operator`) |
| `POST /api/admin/jobs/{id}/retry` | publishes a failed job again, now |
| `GET /api/admin/relays` | target relay health over 7 days, intake relay status, announcement relays |
| `GET/PUT /api/admin/settings` | runtime settings (section 9). `PUT` merges the top-level keys it receives, refuses unknown ones, and applies the rest live |
| `GET/POST /api/admin/bans`, `DELETE /api/admin/bans/{kind}/{value}` | bans, the same as through NIP-86 |
| `GET /api/admin/audit` | admin actions, newest first |

Settings apply without a restart: a new intake list restarts the intake tasks, and a new profile or relay list is announced again at once (with a `created_at` strictly later than the stored announcements, since replaceable events lose ties). `publish_concurrency` is the exception: the answer lists it in `restart_required`.

**Screens.** The app has six screens:

- Board: the next scheduled publications as a departure board (time, countdown, event kind, target relay, requester), punctuality over 24 hours, job counts, recent failures, intake status;
- Jobs, with a side panel showing metadata, deliveries, the actions (cancel, publish now, ban the requester) and a button to show the content;
- Relays;
- Moderation;
- Settings, in human units (days, minutes, seconds);
- Audit log.

The SvelteKit app (SvelteKit 3, Svelte 5) is built with the static adapter into `admin/build`, served under `/admin` with absolute asset paths, and embedded in the binary with `rust-embed`. Unknown `/admin/...` paths get `index.html`, so client-side routes survive a reload. Fonts are bundled: the admin page loads nothing from third parties. Without a build, `/admin` answers 503 with the command to run.

## 5. Job lifecycle

```
              OK true (saved)
                    |
                    v
             +-------------+   kind 5, operator cancel   +-----------+
             |  scheduled  | --------------------------> | cancelled |
             +-------------+                             +-----------+
               |         |
      due time |         | overdue by more than max_lateness
               v         v
      +------------+   +--------+
      | publishing |-->| failed |   no relay accepted after all retries
      +------------+   +--------+
               |
               | at least one relay accepted
               v
         +-----------+
         | published |   other relays keep retrying in the background
         +-----------+
```

Invalid requests never get a state: the relay rejects them before they are saved.

## 6. Concurrency and crash safety

**Cancel and publish race.** Both sides use a conditional update on the same row: the publisher sets `scheduled -> publishing`, the cancellation sets `scheduled -> cancelled`. SQLite serializes them, so exactly one wins. The publisher loads the event during prewarm, before it claims the job. If the kind 5 arrives first, the claim fails and nothing is sent. If the claim wins, the cancellation gets a 7000 `error` (`too late: already published`).

**Crash points.**

| Crash between | Recovery at boot |
|---|---|
| LMDB save of a 5905 and the SQLite insert | Reconciliation inserts every 5905 that has no row |
| LMDB deletion (kind 5) and the SQLite cancel | Reconciliation cancels every `scheduled` row whose 5905 is deleted |
| Claim (`publishing`) and the end of publishing | The job is published again. Relays deduplicate by event id |
| A state change and the storage of its 7000 | `notified` lags behind `state`, and the 7000 is sent again |

Reconciliation runs before the scheduler starts. A single instance runs per DVM key. Two instances sharing a key are not supported.

## 7. Privacy

- **Requests stay off public relays.** By default, the DVM's 10002 names its own relay only, so it sends no client to a public one. Public relays see neither the request nor the link between the requester and the DVM, unless the client sends its requests to other relays too, such as the requester's own. Each intake relay the operator adds gets a copy of the requests and sees that link, never the content.
- **Content is encrypted at rest.** It stays inside the 5905, encrypted to the DVM key. SQLite, the logs and the admin show metadata only. The key lives in a separate file, so a copy of the data directory alone does not reveal what is scheduled.
- **Read restrictions on the inbox relay**, enforced by the query policy:
  - kind 5905 and kind 5 only to their author, authenticated with NIP-42. Without authentication the answer is `auth-required:`. A filter that names another author is refused with `restricted:`, and one without `authors` is narrowed to the reader;
  - lookups by `ids` only reach the DVM's own events and, once authenticated, the reader's;
  - kind 7000 only with an `#r` filter, without authentication: the `job_id` is the secret;
  - kinds 0, 10002 and 31990 only from the DVM;
  - everything else is refused with `restricted:`.

  Nobody can list who uses the DVM, and knowing a pubkey does not reveal its jobs: only the key holder can read them. A client that lists its schedules with `{"kinds":[5905],"authors":[...]}`, as the spec describes, must answer the AUTH challenge on this relay.
- **Purge.** Terminal jobs are purged after the retention period (4.5).
- **Metrics stay private.** `/metrics` names the target relays requesters chose, so it is only served with a bearer token set in the static config.
- **Optional proxy.** Publication can go through a SOCKS proxy (Tor), which nostr-sdk supports, so target relays do not see the DVM's address.

## 8. Abuse limits

Defaults, all editable from the admin except the event size and the `error` caps:

| Limit | Default |
|---|---|
| Max 5905 size | 256 KB |
| Max horizon (`schedule_at` in the future) | 1 year |
| Max target relays per job | 20 |
| Max pending jobs per requester (`max_pending_jobs`) | 1,000 |
| Job requests per requester (`requests_per_minute`) | 60 per minute |
| 7000 `error` for refused requests | 10 per minute per requester, 300 per minute in total |
| Events per connection | the library's limiter (60 per minute) |
| `max_lateness` | 1 hour |
| `retention` | 30 days |
| Target relays on private, loopback or link-local addresses | refused (`allow_private_relays = false`) |

Setting `max_pending_jobs` or `requests_per_minute` to 0 removes that limit. Pubkeys cost nothing, so the per-requester limits slow down a careless or greedy client, not a determined attacker: the per-connection limiter and IP blocks are the answer there.

Anyone can make the DVM open a connection to a URL of their choice, so private targets are refused twice: a URL naming `localhost` or a private address is rejected on arrival with an `invalid:` answer, and the publisher only connects to the public addresses a hostname resolves to. Through a proxy, the DVM still resolves and checks the address itself, then hands the proxy that address, never the hostname: `socks5h://` is refused for that reason.

Bans are managed from the admin or through NIP-86. Banning a pubkey cancels its scheduled jobs and refuses its new requests. Banning a request cancels its job and deletes it from the event store. A blocked IP address cannot connect to the relay (403 at the HTTP level) nor write through a connection opened before the block. Payment is out of scope for v1. A later version could add a NIP-90 `payment-required` step.

## 9. Configuration

Static config is a TOML file, overridable by environment variables. It covers what must not change from the UI:

```toml
listen = "127.0.0.1:7777"
public_url = "wss://dvm.example.com"
data_dir = "/var/lib/scheduler-dvm"
secret_key_file = "/etc/scheduler-dvm/secret.key"
admins = ["npub1..."]
trust_proxy_headers = true
metrics_token = "..."   # optional, serves /metrics to this bearer token
publish_proxy = "socks5://127.0.0.1:9050"   # optional, see section 4.7
unlisted = false   # optional, starts with no announcement relay

[admin]
allow_content_reveal = true
session_hours = 12
```

Environment variables override `listen`, `public_url`, `data_dir`, `admins` (comma separated), `trust_proxy_headers`, `metrics_token`, `publish_proxy` and `unlisted`, all prefixed with `SCHEDULER_DVM_`. That is enough to run the Docker image without writing a file.

Runtime settings live in SQLite and are edited from the admin:

- limits;
- intake relays (none by default), announcement relays (`wss://relay.primal.net` and `wss://relay.ditto.pub` by default, none with `unlisted`), the intake margin and lookback, the negentropy and announcement intervals;
- retention and `max_lateness`;
- the profile.

The secret key is read from a file (mode 0600) or from the `SCHEDULER_DVM_SECRET_KEY` environment variable, and never shown in the UI.

## 10. Observability

Logs use `tracing` with structured fields, and never contain event content.

Prometheus metrics, on `/metrics` with `Authorization: Bearer <metrics_token>`. Without a token in the config, `/metrics` answers 404. All names start with `scheduler_dvm_`:

- `build_info{version}`
- `jobs_received_total{source,result}`: `source` is `inbox` or the intake relay, `result` is `accepted`, `invalid`, `blocked`, `rate_limited` or `error`
- `jobs{state}`, read from SQLite at scrape time
- `publish_lateness_seconds` (histogram of actual publication time minus `schedule_at`)
- `relay_publish_total{relay,outcome}`: requesters choose the relays, so past 200 of them the others share `relay="other"`
- `intake_events_total{relay}`

Counters live in memory and restart from zero with the process, as Prometheus expects.

`/healthz` answers JSON, with 503 when a check fails:

- `state_store` and `event_store`: a read from SQLite and from LMDB;
- `scheduler`: the loop beats at every round and for every job it hands out, and fails after 3 minutes of silence;
- `clock`: the median of our time minus the `created_at` of the last 25 requests accepted on the inbox, shown from 5 requests, with a warning beyond 2 minutes. Clients sign right before sending, so a large median points at the host's NTP. Anyone can send odd timestamps, so this never fails the check.

## 11. Deployment

- A multi-stage `Dockerfile`: Node builds the admin, Rust on Alpine builds a static musl binary, and the image is distroless and runs as a non-root user. `/data` and `/keys` are separate volumes, so a copy of the data does not carry the key.
- The `docker` workflow publishes the image to `ghcr.io/nogringo/scheduler-dvm` for amd64 and arm64, each built on a native runner: `main` on every push to the branch, `X.Y.Z`, `X.Y` and `latest` on every `vX.Y.Z` tag.
- A reverse proxy handles TLS and websocket upgrades, for example Caddy with `reverse_proxy 127.0.0.1:7777`.
- `deploy/` holds a Compose file (the DVM and Caddy), a hardened systemd unit (dynamic user, key passed with `LoadCredential`), a Caddyfile, a config for each, and a README with the steps.
- Data directory contents:
  - `lmdb/`
  - `state.sqlite`
  - the key file, ideally stored elsewhere.

  Backups use SQLite's online backup, then LMDB's copy tool, in that order: at boot the event store wins, and the reconciliation brings the job state in line with it.

## 12. Code layout

A single crate to start with, split into a workspace only if needed.

```
scheduler-dvm/
  Cargo.toml
  migrations/        SQLite schema
  src/
    main.rs          CLI: run, check-config, keygen
    app.rs           wiring, boot reconciliation, feedback catch-up, resumed publications
    config.rs        static configuration
    settings.rs      runtime settings
    clock.rs         injectable clock
    http.rs          router, NIP-11, websocket upgrade
    admin/           NIP-98 login, sessions, admin API, NIP-86, embedded app
    context.rs       what the admin and NIP-86 act on: live settings, bans, cancel, retry, reveal
    moderation.rs    in-memory ban sets read on every event
    limits.rs        per-requester token buckets, error feedback caps
    metrics.rs       Prometheus counters and text rendering
    health.rs        scheduler heartbeat, clock skew samples
    purge.rs         retention purge
    relay/           LocalRelay setup, write policy, query policy, NotifyingDb
    jobs.rs          payload parsing and validation
    lifecycle.rs     cancellation, shared by the save hook, the scheduler and boot
    store.rs         SQLite access
    scheduler.rs     due loop, prewarm, lateness
    publisher/       connection pool, delivery attempts, retries
    feedback.rs      7000 building and ordering
    net.rs           relay url parsing, private address checks
    intake.rs        public relay subscriptions, cursors, negentropy catch-up, NIP-42
    announce.rs      kinds 0, 10002, 31990
  forks/             nostr-sdk with the LocalRelay fixes (section 14)
  tests/             integration tests (in process, and the real binary for restarts)
  admin/             SvelteKit app (npm run build), built into admin/build and embedded
  Dockerfile
  .github/workflows/ image publication to GHCR
  deploy/            Compose, systemd, Caddy, configs
  docs/
  spikes/
```

## 13. Testing

- **Unit tests**: validation (every rejection case from the spike), relay answer classification, state transitions.
- **Integration tests**: the DVM runs in process on an ephemeral port, and nostr-sdk `MockRelay` instances act as target relays that accept, reject, time out or are down. Time is controlled through the `Clock` trait.
- **Race tests**: a cancellation sent at the scheduled time, many times in a row. The job must end up either `cancelled` with nothing published, or `published` with a "too late" error.
- **Restart tests**: kill the process at each crash point from section 6, reopen the data directory and check the reconciliation.
- **Admin API tests**: NIP-98 signed requests, including expired, replayed and wrong-URL ones.
- **Privacy tests**: reads of job requests and cancellations with and without NIP-42, by their author and by someone else, and AUTH events that name the socket address instead of the public URL.

## 14. Known gaps

In rust-nostr's `LocalRelay`, found by the spike and fixed in our fork, [forks/nostr-sdk](../forks/README.md), used through `[patch.crates-io]`:

- NIP-42 compared the AUTH `relay` tag with `ws://{bind address}`, which cannot be configured, so authentication always failed behind a public URL. Fixed with `LocalRelayBuilderNip42::relay_url`, backported from upstream `master`, where it is not released yet.
- The query and write policies did not receive the authenticated pubkey, so reads could not be limited to the author. They now do. A policy that answers `auth-required:` also makes the relay send a challenge, and a new `OnDemand` NIP-42 mode leaves the decision to the policies.
- A client that disconnected without a close frame was logged at `ERROR` level, which flooded the operator's logs. It is now a debug message.

Upstream status, tracked in [nostrdevkit/nostr#1518](https://github.com/nostrdevkit/nostr/issues/1518): the log level change ([#1523](https://github.com/nostrdevkit/nostr/pull/1523)) and the AUTH challenge on `auth-required:` are merged into `master`, the authenticated pubkey is in review as a `PolicyContext` argument ([#1524](https://github.com/nostrdevkit/nostr/pull/1524)), and the `OnDemand` mode is in review ([#1525](https://github.com/nostrdevkit/nostr/pull/1525)). None of it is released yet.

In the spec, to propose upstream:

- Where the DVM receives requests: its kind 10002 `read` relays, with an optional relay hint in the 31990.
- How a client reads back its requests when the DVM's relay restricts them: after NIP-42 authentication.
- What a cancellation that arrives after publication returns. Proposal: `error` with a message.
- What happens to jobs missed during downtime. Proposal: `failed` with a `missed` message beyond a lateness threshold.
- The meaning of `published` when only some relays accepted. Proposal: at least one, with counts in `message`.

## 15. Milestones

1. **Core** (done 2026-11-28): config, key, HTTP front and inbox relay (from the spike), validation, both stores, reconciliation, scheduler, publisher with retries, feedback. Integration, race and restart tests.
2. **Reach** (done 2026-11-28): announcements (0, 10002, 31990), full NIP-11, public relay intake with cursors and negentropy.
3. **Admin** (done 2026-11-28): NIP-98 login, sessions, admin API, NIP-86, then the SvelteKit app.
4. **Hardening** (done 2026-11-28): per-requester quotas and error feedback caps, retention purge, metrics and health checks, Docker image, deploy examples.
5. **Privacy upgrade** (done 2026-11-28): the `LocalRelay` changes in our fork, then author-only reads with NIP-42.
