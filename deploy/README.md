# Deploying the Scheduler DVM

Two ways to run it: Docker Compose (the DVM and Caddy), or the binary under systemd behind Caddy. In both cases Caddy handles TLS and websocket upgrades.

## Docker Compose

1. In `compose.yaml`, set your domain in `SCHEDULER_DVM_PUBLIC_URL` and `DVM_DOMAIN`, and your npub in `SCHEDULER_DVM_ADMINS`.
2. Create the DVM key. It lives in its own volume, apart from the data: `docker compose run --rm scheduler-dvm keygen --out /keys/secret.key`. The command prints the DVM's npub.
3. Start everything: `docker compose up -d`. The log gives the address of the DVM for clients, an `nprofile`, and the admin shows it too.

For a DVM that only you use, set `SCHEDULER_DVM_UNLISTED` before the first start: see [A DVM for yourself](../README.md#a-dvm-for-yourself).

To update, run `docker compose pull && docker compose up -d`.

The image is published to `ghcr.io/nogringo/scheduler-dvm` for `linux/amd64` and `linux/arm64`. `latest` and `X.Y.Z` follow the `vX.Y.Z` release tags, `main` follows the `main` branch, and `sha-<commit>` pins a single build. To build from source instead, replace `image:` with `build: ..` in `compose.yaml`.

The image runs as a non-root user on a distroless base. The main static settings can come from `SCHEDULER_DVM_*` variables, listed at the top of `config.example.toml` in the repository root. For the others, mount your own file at `/etc/scheduler-dvm/config.toml`.

### Publishing through Tor

Target relays see the address scheduled events come from, so they can tell which events the DVM publishes. To hide it, run Tor beside the DVM and point `SCHEDULER_DVM_PUBLISH_PROXY` at it. Add to `compose.yaml`:

```yaml
services:
  tor:
    build:
      dockerfile_inline: |
        FROM alpine:3
        RUN apk add --no-cache tor
        USER tor
        ENTRYPOINT ["tor", "--SocksPort", "0.0.0.0:9050"]
    restart: unless-stopped

  scheduler-dvm:
    environment:
      SCHEDULER_DVM_PUBLISH_PROXY: socks5://tor:9050
```

Do not publish port 9050: the DVM reaches Tor over the compose network. While Tor is down, publications fail and are retried, never sent directly. Some relays refuse Tor exits: the admin's relay page shows the target relays that keep failing.

## systemd

1. Build the admin app (`npm ci && npm run build` in `admin/`), then the binary (`cargo build --release`). Copy `target/release/scheduler-dvm` to `/usr/local/bin/`.
2. Copy `systemd.toml` to `/etc/scheduler-dvm/config.toml` and edit it.
3. Create the key: `sudo scheduler-dvm keygen --out /etc/scheduler-dvm/secret.key`. It stays owned by root: systemd hands it to the service through `LoadCredential`.
4. Copy `scheduler-dvm.service` to `/etc/systemd/system/`, then run `sudo systemctl enable --now scheduler-dvm`.
5. Put Caddy in front with `Caddyfile` and your domain (`DVM_DOMAIN`).

The service runs under a dynamic user with a read-only system, and keeps its data in `/var/lib/scheduler-dvm`.

## Monitoring

- `GET /healthz` answers 200 with a JSON report, or 503 when a store or the scheduler fails. It also gives the median gap between the host clock and the timestamps of recent requests, a hint that NTP is off.
- `GET /metrics` serves Prometheus metrics once `metrics_token` (or `SCHEDULER_DVM_METRICS_TOKEN`) is set. Give Prometheus the token with `authorization: { credentials: <token> }`.

## Backups

The data directory holds `state.sqlite` (job state) and `lmdb/` (events). Back up `state.sqlite` first, then `lmdb/`: at boot the DVM trusts the event store and brings the job state in line with it.

- `sqlite3 state.sqlite ".backup /backup/state.sqlite"`
- `mdb_copy -c lmdb /backup/lmdb` (from the LMDB tools)

Keep the secret key out of these backups and store it separately: without it, the backed up requests cannot be decrypted.
