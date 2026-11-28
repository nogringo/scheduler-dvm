use std::collections::BTreeSet;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;

use nostr::prelude::*;
use nostr_sdk::local_relay::{QueryPolicy, QueryPolicyResult};

use crate::feedback::KIND_FEEDBACK;
use crate::jobs::JOB_REQUEST;

/// Nobody can list who uses the DVM: job requests and their cancellations are only
/// served to their NIP-42 authenticated author, and reading feedback needs the job_id.
#[derive(Debug, Clone)]
pub struct SchedulerQueryPolicy {
    pub dvm: PublicKey,
}

const PUBLIC_KINDS: [u16; 3] = [0, 10002, 31990];

type Refusal = (MachineReadablePrefix, &'static str);

fn is_private(kind: &Kind) -> bool {
    matches!(kind.as_u16(), JOB_REQUEST | 5)
}

impl SchedulerQueryPolicy {
    /// Narrows the filter to what `reader` may see, or refuses it.
    fn check(&self, filter: &mut Filter, reader: Option<&PublicKey>) -> Result<(), Refusal> {
        let by_id = filter.ids.as_ref().is_some_and(|ids| !ids.is_empty());
        let kinds = filter.kinds.clone().unwrap_or_default();
        if !by_id {
            if kinds.is_empty() {
                return Err((MachineReadablePrefix::Restricted, "filters need kinds or ids"));
            }
            let has_r = filter
                .generic_tags
                .get(&SingleLetterTag::LOWERCASE_R)
                .is_some_and(|r| !r.is_empty());
            for kind in &kinds {
                match kind.as_u16() {
                    KIND_FEEDBACK if !has_r => {
                        return Err((MachineReadablePrefix::Restricted, "kind 7000 queries need an #r filter"));
                    }
                    JOB_REQUEST | 5 | KIND_FEEDBACK => {}
                    k if PUBLIC_KINDS.contains(&k) => {}
                    _ => {
                        return Err((
                            MachineReadablePrefix::Restricted,
                            "this relay only serves scheduler jobs, their feedback and the DVM's announcements",
                        ));
                    }
                }
            }
        }
        let private = kinds.iter().any(is_private);
        if private && reader.is_none() {
            return Err((MachineReadablePrefix::AuthRequired, "authenticate to read your job requests"));
        }

        // Lookups by id reach the DVM's events and the reader's own, whatever their kind.
        let allowed: BTreeSet<PublicKey> = if by_id {
            [Some(self.dvm), reader.copied()].into_iter().flatten().collect()
        } else if private {
            reader.into_iter().copied().collect()
        } else {
            return Ok(());
        };
        let authors = match filter.authors.take().filter(|a| !a.is_empty()) {
            Some(asked) if !asked.is_subset(&allowed) => {
                return Err((MachineReadablePrefix::Restricted, "you can only read your own job requests"));
            }
            Some(asked) => asked,
            None => allowed,
        };
        filter.authors = Some(authors);
        Ok(())
    }
}

impl QueryPolicy for SchedulerQueryPolicy {
    fn admit_query<'a>(
        &'a self,
        query: &'a mut Filter,
        _addr: &'a SocketAddr,
        public_key: Option<&'a PublicKey>,
    ) -> Pin<Box<dyn Future<Output = QueryPolicyResult> + Send + 'a>> {
        Box::pin(async move {
            match self.check(query, public_key) {
                Ok(()) => QueryPolicyResult::Accept,
                Err((prefix, message)) => QueryPolicyResult::reject(prefix, message),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn jobs() -> Filter {
        Filter::new().kind(Kind::from(JOB_REQUEST))
    }

    fn prefix(result: Result<(), Refusal>) -> Option<MachineReadablePrefix> {
        result.err().map(|(prefix, _)| prefix)
    }

    #[test]
    fn job_requests_are_served_to_their_authenticated_author_only() {
        let dvm = Keys::generate().public_key();
        let me = Keys::generate().public_key();
        let other = Keys::generate().public_key();
        let p = SchedulerQueryPolicy { dvm };

        assert_eq!(prefix(p.check(&mut jobs().author(me), None)), Some(MachineReadablePrefix::AuthRequired));
        assert_eq!(prefix(p.check(&mut Filter::new().kind(Kind::EventDeletion).author(me), None)), Some(MachineReadablePrefix::AuthRequired));
        assert_eq!(prefix(p.check(&mut jobs().author(other), Some(&me))), Some(MachineReadablePrefix::Restricted));
        assert_eq!(prefix(p.check(&mut jobs().authors([me, other]), Some(&me))), Some(MachineReadablePrefix::Restricted));

        let mut mine = jobs().author(me);
        assert!(p.check(&mut mine, Some(&me)).is_ok());
        assert_eq!(mine.authors, Some(BTreeSet::from([me])));
        let mut unscoped = jobs();
        assert!(p.check(&mut unscoped, Some(&me)).is_ok());
        assert_eq!(unscoped.authors, Some(BTreeSet::from([me])));
    }

    #[test]
    fn lookups_by_id_only_reach_the_dvm_and_the_reader() {
        let dvm = Keys::generate().public_key();
        let me = Keys::generate().public_key();
        let p = SchedulerQueryPolicy { dvm };
        let by_id = || Filter::new().id(EventId::from_byte_array([0; 32]));

        let mut anonymous = by_id();
        assert!(p.check(&mut anonymous, None).is_ok());
        assert_eq!(anonymous.authors, Some(BTreeSet::from([dvm])));
        let mut authenticated = by_id();
        assert!(p.check(&mut authenticated, Some(&me)).is_ok());
        assert_eq!(authenticated.authors, Some(BTreeSet::from([dvm, me])));

        let other = Keys::generate().public_key();
        assert_eq!(prefix(p.check(&mut by_id().author(other), Some(&me))), Some(MachineReadablePrefix::Restricted));
        assert_eq!(prefix(p.check(&mut by_id().kind(Kind::from(JOB_REQUEST)), None)), Some(MachineReadablePrefix::AuthRequired));
    }

    #[test]
    fn feedback_and_announcements_need_no_authentication() {
        let p = SchedulerQueryPolicy { dvm: Keys::generate().public_key() };
        let feedback = || Filter::new().kind(Kind::from(KIND_FEEDBACK));

        let mut by_job = feedback().custom_tag(SingleLetterTag::LOWERCASE_R, "x");
        assert!(p.check(&mut by_job, None).is_ok());
        assert_eq!(by_job.authors, None);
        assert!(p.check(&mut Filter::new().kind(Kind::from(31990)), None).is_ok());

        for mut refused in [feedback(), Filter::new().kind(Kind::TextNote), Filter::new()] {
            assert_eq!(prefix(p.check(&mut refused, None)), Some(MachineReadablePrefix::Restricted));
        }
    }
}
