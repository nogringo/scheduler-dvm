use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;

use nostr::prelude::*;
use nostr_sdk::local_relay::{QueryPolicy, QueryPolicyResult};

use crate::feedback::KIND_FEEDBACK;
use crate::jobs::JOB_REQUEST;

/// Nobody can list who uses the DVM: reading jobs needs the requester's pubkey,
/// reading feedback needs the job_id.
#[derive(Debug, Clone)]
pub struct SchedulerQueryPolicy;

const PUBLIC_KINDS: [u16; 3] = [0, 10002, 31990];

impl SchedulerQueryPolicy {
    fn check(&self, filter: &Filter) -> Result<(), &'static str> {
        if filter.ids.as_ref().is_some_and(|ids| !ids.is_empty()) {
            return Ok(());
        }
        let Some(kinds) = filter.kinds.as_ref().filter(|k| !k.is_empty()) else {
            return Err("filters need kinds or ids");
        };
        let has_authors = filter.authors.as_ref().is_some_and(|a| !a.is_empty());
        let has_r = filter
            .generic_tags
            .get(&SingleLetterTag::LOWERCASE_R)
            .is_some_and(|r| !r.is_empty());
        for kind in kinds {
            match kind.as_u16() {
                JOB_REQUEST | 5 if !has_authors => return Err("kind 5905 and kind 5 queries need authors"),
                KIND_FEEDBACK if !has_r => return Err("kind 7000 queries need an #r filter"),
                JOB_REQUEST | 5 | KIND_FEEDBACK => {}
                k if PUBLIC_KINDS.contains(&k) => {}
                _ => return Err("this relay only serves scheduler jobs, their feedback and the DVM's announcements"),
            }
        }
        Ok(())
    }
}

impl QueryPolicy for SchedulerQueryPolicy {
    fn admit_query<'a>(
        &'a self,
        query: &'a mut Filter,
        _addr: &'a SocketAddr,
    ) -> Pin<Box<dyn Future<Output = QueryPolicyResult> + Send + 'a>> {
        Box::pin(async move {
            match self.check(query) {
                Ok(()) => QueryPolicyResult::Accept,
                Err(message) => QueryPolicyResult::reject(MachineReadablePrefix::Restricted, message),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allows_targeted_reads_only() {
        let me = Keys::generate().public_key();
        let p = SchedulerQueryPolicy;
        assert!(p.check(&Filter::new().kind(Kind::from(JOB_REQUEST)).author(me)).is_ok());
        assert!(p.check(&Filter::new().kind(Kind::from(JOB_REQUEST))).is_err());
        assert!(p.check(&Filter::new().kind(Kind::from(KIND_FEEDBACK)).custom_tag(SingleLetterTag::LOWERCASE_R, "x")).is_ok());
        assert!(p.check(&Filter::new().kind(Kind::from(KIND_FEEDBACK))).is_err());
        assert!(p.check(&Filter::new().kind(Kind::from(31990))).is_ok());
        assert!(p.check(&Filter::new().kind(Kind::TextNote)).is_err());
        assert!(p.check(&Filter::new()).is_err());
        assert!(p.check(&Filter::new().id(EventId::from_byte_array([0; 32]))).is_ok());
    }
}
