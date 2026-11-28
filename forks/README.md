# Forks

## nostr-sdk

A copy of the nostr-sdk 0.45.7 crate as published on crates.io (upstream commit `603803770441fff34866aad1a06ba60d5a10f9ef`), used instead of the registry crate through `[patch.crates-io]` in the root `Cargo.toml`. It closes the `LocalRelay` gaps listed in section 14 of [docs/architecture.md](../docs/architecture.md).

Changes, in `src/local_relay/` unless stated otherwise:

- `LocalRelayBuilderNip42::relay_url`: the URL that AUTH events must name, instead of `ws://{bind address}`. Backported from upstream `master` (commit `53ff9e572`, not released yet).
- `LocalRelayBuilderNip42Mode::OnDemand`, built with `LocalRelayBuilderNip42::on_demand()`: the relay never requires authentication by itself, the policies ask for it.
- `WritePolicy::admit_event` and `QueryPolicy::admit_query` receive the connection's authenticated public key. A policy that rejects with the `auth-required` prefix on an unauthenticated connection also sends an AUTH challenge, so the client has one to answer.
- A websocket read error, such as a client gone without a close frame, ends the session with a debug message instead of an `ERROR` line.
- Tests for the behaviours above. The existing policies and `LocalRelayBuilderNip42` literals in the tests, `src/relay/api/send_event.rs` and `examples/local-relay-policy.rs` follow the new signatures.
- `Cargo.toml` gets back the dev-dependencies the published package lost (`nostr` with `all-nips`, `nostr-gossip-memory`), so the crate's own tests run.

Run the crate's tests:

```sh
cargo test --manifest-path forks/nostr-sdk/Cargo.toml --features local-relay --target-dir target/fork --lib
```

See the changes against the published crate:

```sh
diff -ru ~/.cargo/registry/src/index.crates.io-*/nostr-sdk-0.45.7/src forks/nostr-sdk/src
```

When upstream releases `relay_url`, that change can go. The other three are the ones to propose upstream.
