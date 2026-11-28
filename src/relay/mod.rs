mod notifying_db;
mod query_policy;
mod write_policy;

use std::sync::Arc;

use nostr::types::RelayUrl;
use nostr_sdk::local_relay::{LocalRelay, LocalRelayBuilderNip42};

pub use self::notifying_db::{NotifyingDb, Sources};
pub use self::query_policy::SchedulerQueryPolicy;
pub use self::write_policy::SchedulerWritePolicy;

pub const MAX_EVENT_SIZE: usize = 256 * 1024;
pub const MAX_MESSAGE_SIZE: usize = 512 * 1024;

/// The inbox relay. It never listens on its own: the HTTP front hands it upgraded connections.
/// NIP-42 is only asked for by the query policy, and AUTH events must name `public_url`.
pub fn build(db: NotifyingDb, write: SchedulerWritePolicy, query: SchedulerQueryPolicy, public_url: RelayUrl) -> LocalRelay {
    LocalRelay::builder()
        .max_event_size(MAX_EVENT_SIZE)
        .max_websocket_message_size(MAX_MESSAGE_SIZE)
        .database(Arc::new(db))
        .write_policy(write)
        .query_policy(query)
        .nip42(LocalRelayBuilderNip42::on_demand().relay_url(public_url))
        .build()
}
