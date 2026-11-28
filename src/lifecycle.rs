use nostr::prelude::{EventId, Timestamp};

use crate::feedback::{Feedback, Status};
use crate::store::{CancelOutcome, JobState, Store};

pub const TOO_LATE: &str = "too late: the event was already published";
pub const MISSED: &str = "missed: the DVM was offline at the scheduled time";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOrigin {
    /// A kind 5 from the requester.
    Deletion,
    /// The stored request disappeared before its state caught up (a crash, or a deletion in flight).
    MissingRequest,
}

/// Whoever wins the `scheduled -> cancelled` update sends the feedback, so it is sent once.
pub async fn cancel(
    store: &Store,
    feedback: &Feedback,
    request_id: &EventId,
    now: Timestamp,
    origin: CancelOrigin,
) -> anyhow::Result<()> {
    match store.cancel(request_id, now).await? {
        CancelOutcome::Cancelled(job) => {
            tracing::info!("cancelled request {} job {}", request_id.to_hex(), job.job_id);
            feedback.send(Some(*request_id), job.requester, &job.job_id, Status::Cancelled, None);
        }
        CancelOutcome::NotCancellable(job)
            if origin == CancelOrigin::Deletion && matches!(job.state, JobState::Publishing | JobState::Published) =>
        {
            feedback.send(None, job.requester, &job.job_id, Status::Error, Some(TOO_LATE.into()));
        }
        CancelOutcome::NotCancellable(_) | CancelOutcome::Unknown => {}
    }
    Ok(())
}
