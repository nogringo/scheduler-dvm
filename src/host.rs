use std::future::Future;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;

use nostr::prelude::{Event, RelayUrl};

use crate::jobs::Rejection;
use crate::publisher::Outcome;
use crate::settings::Settings;

type Publish = dyn Fn(Event) -> Pin<Box<dyn Future<Output = Outcome> + Send>> + Send + Sync;
pub(crate) type Admit = dyn Fn(&Event, IpAddr) -> Result<(), Rejection> + Send + Sync;

/// What a program that runs the DVM inside it decides. By default, nothing.
#[derive(Clone, Default)]
pub struct Host {
    /// Used as they are, instead of those saved from the admin.
    pub settings: Option<Settings>,
    pub relay: Option<HostRelay>,
    /// Asked before each event a client sends to the DVM's relay.
    pub admit: Option<Arc<Admit>>,
}

/// A relay of the same program. What is scheduled for it does not go through the network,
/// where the program may not reach its own address.
#[derive(Clone)]
pub struct HostRelay {
    url: RelayUrl,
    publish: Arc<Publish>,
}

impl HostRelay {
    pub fn new<F, A>(url: RelayUrl, publish: F) -> Self
    where
        F: Fn(Event) -> A + Send + Sync + 'static,
        A: Future<Output = Outcome> + Send + 'static,
    {
        Self { url, publish: Arc::new(move |event| Box::pin(publish(event))) }
    }

    pub(crate) fn is_at(&self, url: &RelayUrl) -> bool {
        self.url.as_str_without_trailing_slash() == url.as_str_without_trailing_slash()
    }

    pub(crate) async fn publish(&self, event: Event) -> Outcome {
        (self.publish)(event).await
    }
}
