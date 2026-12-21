# Scheduler DVM

A Nostr Data Vending Machine that publishes your signed events at the time you choose. Sign a note now, hand it to the DVM, and it goes out to your relays at `schedule_at`, even while you are offline.

It implements the [Scheduler DVM spec](https://openspecs.uid.ovh/spec/npub1kg4sdvz3l4fr99n2jdz2vdxe2mpacva87hkdetv76ywacsfq5leqquw5te/scheduler-dvm) (kinds 5905, 7000, 5 and 31990) as a single Rust binary that embeds its own relay and a web admin.

## Highlights

- **Reliable.** An `OK true` means the job is on disk. Jobs survive restarts and crashes, every target relay is retried for up to 2 hours, and a cancelled job is never published, even when the cancellation arrives at the scheduled second.
- **Private.** The scheduled event stays encrypted (NIP-44) inside the request, at rest too. Requests go to the DVM's own relay instead of public ones, and only their author can read them back, after NIP-42 authentication. Scheduled events can go out through Tor, so target relays do not see the DVM's address.
- **Easy to find.** The DVM announces itself with kinds 0, 10002 and 31990 (NIP-89). Its kind 10002 names its own relay, and others if you add some: it listens to them too, with negentropy (NIP-77) to catch what a subscription misses.
- **Any signed event.** Notes, long-form articles, reactions, gift wraps: the DVM checks the signature, not the author or the kind.
- **Easy to host.** One static binary or a small distroless image (amd64 and arm64). SQLite and LMDB, no external database. Prometheus metrics and a health check.
- **Admin included.** A web app you sign in to with NIP-07 or NIP-46. It shows job metadata only, revealing a job's content is an explicit, audited action. Bans, live settings, relay health and an audit log, plus NIP-86 relay management.

## Public instance

`wss://scheduler.nmail.li`, run by the author: `npub1yhr4hpznkvvvtydv3gy52h7dl9ketqk3vdhycr0c03w5893lym2q6pf205`.

## Using it from a client

1. **Find the DVM.** Its kind 31990 has `k` = `5905`. Send your requests to the `read` relays of its kind 10002, where its own comes first.
2. **Schedule.** Encrypt this payload with NIP-44 to the DVM's pubkey, and publish it as the content of a kind 5905 tagged `["p", <dvm pubkey>]` and `["encrypted"]`:

   ```json
   {
     "job_id": "<64 hex characters, unique among your jobs>",
     "schedule_at": 1798761600,
     "signed_event": { "id": "...", "pubkey": "...", "created_at": 1798761600, "kind": 1, "tags": [], "content": "Happy new year", "sig": "..." },
     "relays": ["wss://relay.primal.net", "wss://relay.ditto.pub"]
   }
   ```

   A bad request gets `OK false` with the reason, such as `invalid: schedule_at is in the past`.
3. **Follow it.** The DVM answers with kind 7000 events tagged `["r", <job_id>]`, their content encrypted to you: `{"status": "...", "message": "..."}`, where the status is `scheduled`, `published`, `failed`, `cancelled` or `error`. The newest one is the job's current status.
4. **Cancel.** Publish a kind 5 tagged `["e", <5905 id>]`, `["k", "5905"]` and `["p", <dvm pubkey>]`.
5. **List your jobs.** Ask the DVM's relay for `{"kinds": [5905], "authors": [<your pubkey>]}` and answer its NIP-42 challenge.

## Running your own

### Docker Compose

The image is published to `ghcr.io/nogringo/scheduler-dvm`. [deploy/compose.yaml](deploy/compose.yaml) runs it behind Caddy, which handles TLS:

1. Set your domain in `SCHEDULER_DVM_PUBLIC_URL` and `DVM_DOMAIN`, and your npub in `SCHEDULER_DVM_ADMINS`.
2. Create the DVM key: `docker compose run --rm scheduler-dvm keygen --out /keys/secret.key`. It prints the DVM's npub.
3. Start it: `docker compose up -d`. The admin is at `https://<your domain>/admin`.

[deploy/README.md](deploy/README.md) also covers systemd, monitoring and backups.

### From source

Requires Rust and Node.js 24.

```sh
(cd admin && npm ci && npm run build)
cargo build --release
cp config.example.toml config.toml   # set public_url, add admins = ["npub1..."]
./target/release/scheduler-dvm keygen --out secret.key
./target/release/scheduler-dvm run
```

Out of the box, the DVM announces itself on `wss://relay.primal.net` and `wss://relay.ditto.pub`, and takes requests on its own relay only. Both can be changed from the admin. A relay added to the NIP-65 list still takes requests while the DVM is down, but it sees who sends them and when.

### A DVM for yourself

With a DVM of your own, nobody else learns what you schedule, for whom and when. It also makes a good second scheduler, on another host, for clients that use several. It needs a small server that stays on and a domain.

1. **Keep it off the public relays.** Set `SCHEDULER_DVM_UNLISTED=true` (or `unlisted = true` in the config file) before the first start: an announcement that went out stays on the relays. On a DVM that already runs, empty both relay lists in the admin's settings.
2. **Install it** as above, with your npub as admin.
3. **Give its address to your client.** It is an `nprofile`, which holds the DVM's key and its relay. The Board of the admin has it, with a button to copy it, and the DVM prints it when it starts. The npub alone is not enough: no public relay says where an unlisted DVM is.

Unlisted does not mean closed. Anyone who learns the address can use the DVM, within its limits. It cannot accept your key alone, since some clients sign each request with a key made for it.

Target relays see where events come from. On a shared DVM, yours are mixed with those of others. On your own, all that comes from its address is yours, which says more than you may want when you schedule gift wraps. [Publish through Tor](deploy/README.md#publishing-through-tor) to hide that address.

## Inside another program

The DVM is a library too. `Dvm::open` starts it without a port, `Dvm::router` is its relay to nest under the path of `public_url`, without the admin, and a `Host` gives it fixed settings, a say on each event that comes in, and a relay of the same program that it reaches without the network. [iolite-server](https://github.com/nogringo/iolite-server) uses it this way.

## Configuration

Static settings live in a TOML file ([config.example.toml](config.example.toml)), and `SCHEDULER_DVM_*` environment variables override them, so the Docker image runs without a config file. Limits, relays, retention and the DVM's profile are runtime settings, edited from the admin and applied without a restart. The defaults are listed in [docs/architecture.md](docs/architecture.md#8-abuse-limits).

## Development

```sh
cargo test
```

The integration tests run the DVM in process against mock relays, with a controlled clock, and cover cancellation races, crash recovery, the admin API and the privacy rules. For the admin app, `npm run dev` in `admin/` proxies `/api` to a DVM running on `127.0.0.1:7777`.

The DVM uses a patched copy of nostr-sdk in [forks/nostr-sdk](forks/README.md) to close gaps in its `LocalRelay`. The changes are on their way upstream ([nostrdevkit/nostr#1518](https://github.com/nostrdevkit/nostr/issues/1518)), and the fork goes away once they are released.

## Documentation

- [docs/architecture.md](docs/architecture.md): design, job lifecycle, crash safety, privacy rules, limits.
- [deploy/README.md](deploy/README.md): deployment, monitoring, backups.
- [forks/README.md](forks/README.md): the nostr-sdk patches.

## License

[MIT](LICENSE). The patched nostr-sdk in `forks/nostr-sdk` keeps its own [MIT license](forks/nostr-sdk/LICENSE).
