//! The requests still to publish: all it takes to schedule them again elsewhere, with the same key.

use std::path::Path;
use std::sync::Arc;

use anyhow::Context;
use nostr::prelude::*;
use nostr_database::NostrDatabase;
use nostr_lmdb::NostrLmdb;

use crate::store::{JobState, Store};

const EVENTS: &str = "lmdb";
const STATE: &str = "state.sqlite";

pub(crate) async fn open_events(data_dir: &Path) -> anyhow::Result<Arc<dyn NostrDatabase>> {
    let events = NostrLmdb::open(data_dir.join(EVENTS)).await.context("cannot open the event store")?;
    Ok(Arc::new(events))
}

pub(crate) async fn open_state(data_dir: &Path) -> anyhow::Result<Store> {
    Store::open(&data_dir.join(STATE)).await
}

/// Encrypted, as they came. Can run next to the DVM.
pub async fn pending_requests(data_dir: &Path) -> anyhow::Result<Vec<Event>> {
    if !data_dir.join(STATE).exists() {
        return Ok(vec![]);
    }
    let store = open_state(data_dir).await?;
    let events = open_events(data_dir).await?;
    let mut requests = Vec::new();
    for state in [JobState::Scheduled, JobState::Publishing] {
        for job in store.in_state(state).await? {
            requests.extend(events.event_by_id(&job.request_id).await?);
        }
    }
    store.close().await;
    Ok(requests)
}

/// Into a data folder no DVM used yet: the next start schedules them.
pub async fn restore_requests(data_dir: &Path, requests: &[Event]) -> anyhow::Result<()> {
    std::fs::create_dir_all(data_dir).with_context(|| format!("cannot create {}", data_dir.display()))?;
    let events = open_events(data_dir).await?;
    for request in requests {
        events.save_event(request).await?;
    }
    Ok(())
}
