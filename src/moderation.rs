use std::collections::HashSet;
use std::net::IpAddr;
use std::sync::{Arc, RwLock};

use anyhow::{Context as _, bail};
use nostr::prelude::*;

use crate::store::{Ban, BanKind, Store};

/// In-memory copy of the bans table, read on every incoming event.
#[derive(Clone, Default)]
pub struct Bans(Arc<RwLock<Sets>>);

#[derive(Default)]
struct Sets {
    pubkeys: HashSet<PublicKey>,
    events: HashSet<EventId>,
    ips: HashSet<IpAddr>,
}

/// What a ban targets, parsed and normalized (hex pubkeys and ids, canonical IPs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Pubkey(PublicKey),
    Event(EventId),
    Ip(IpAddr),
}

impl Target {
    pub fn parse(kind: BanKind, value: &str) -> anyhow::Result<Self> {
        let value = value.trim();
        Ok(match kind {
            BanKind::Pubkey => Self::Pubkey(PublicKey::parse(value).context("invalid pubkey")?),
            BanKind::Event => Self::Event(EventId::parse(value).context("invalid event id")?),
            BanKind::Ip => Self::Ip(value.parse().context("invalid IP address")?),
        })
    }

    pub fn kind(&self) -> BanKind {
        match self {
            Self::Pubkey(_) => BanKind::Pubkey,
            Self::Event(_) => BanKind::Event,
            Self::Ip(_) => BanKind::Ip,
        }
    }

    pub fn value(&self) -> String {
        match self {
            Self::Pubkey(pk) => pk.to_hex(),
            Self::Event(id) => id.to_hex(),
            Self::Ip(ip) => ip.to_string(),
        }
    }
}

impl Bans {
    pub async fn load(store: &Store) -> anyhow::Result<Self> {
        let bans = Self::default();
        for ban in store.bans().await? {
            match Target::parse(ban.kind, &ban.value) {
                Ok(target) => bans.insert(target),
                Err(e) => tracing::warn!("ignoring stored ban {} {}: {e}", ban.kind.as_str(), ban.value),
            }
        }
        Ok(bans)
    }

    pub fn insert(&self, target: Target) {
        let mut sets = self.0.write().unwrap();
        match target {
            Target::Pubkey(pk) => sets.pubkeys.insert(pk),
            Target::Event(id) => sets.events.insert(id),
            Target::Ip(ip) => sets.ips.insert(ip),
        };
    }

    pub fn remove(&self, target: Target) {
        let mut sets = self.0.write().unwrap();
        match target {
            Target::Pubkey(pk) => sets.pubkeys.remove(&pk),
            Target::Event(id) => sets.events.remove(&id),
            Target::Ip(ip) => sets.ips.remove(&ip),
        };
    }

    pub fn pubkey(&self, pk: &PublicKey) -> bool {
        self.0.read().unwrap().pubkeys.contains(pk)
    }

    pub fn event(&self, id: &EventId) -> bool {
        self.0.read().unwrap().events.contains(id)
    }

    pub fn ip(&self, ip: &IpAddr) -> bool {
        let ip = match ip {
            IpAddr::V6(v6) => v6.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(*ip),
            v4 => *v4,
        };
        self.0.read().unwrap().ips.contains(&ip)
    }
}

pub fn of_kind(bans: Vec<Ban>, kind: BanKind) -> Vec<Ban> {
    bans.into_iter().filter(|b| b.kind == kind).collect()
}

pub fn reason(reason: Option<&str>) -> anyhow::Result<Option<String>> {
    match reason.map(str::trim).filter(|r| !r.is_empty()) {
        Some(r) if r.chars().count() > 500 => bail!("reason is longer than 500 characters"),
        other => Ok(other.map(String::from)),
    }
}
