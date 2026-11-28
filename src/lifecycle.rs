use nostr::prelude::{EventId, Timestamp};

use crate::feedback::{Feedback, Status};
use crate::store::{CancelOutcome, JobState, Store};

pub const TOO_LATE: &str = "too late: the event was already published";
pub const MISSED: &str = "missed: the DVM was offline at the scheduled time";
pub const BY_OPERATOR: &str = "cancelled by the operator";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOrigin {
    /// A kind 5 from the requester.
    Deletion,
    /// The stored request disappeared before its state caught up (a crash, or a deletion in flight).
    MissingRequest,
    /// From the admin: a cancellation, or a ban of the requester or the request.
    Operator,
}

/// Whoever wins the `scheduled -> cancelled` update sends the feedback, so it is sent once.
/// Returns true when this call cancelled the job.
pub async fn cancel(
    store: &Store,
    feedback: &Feedback,
    request_id: &EventId,
    now: Timestamp,
    origin: CancelOrigin,
) -> anyhow::Result<bool> {
    let outcome = store.cancel(request_id, now).await?;
    let cancelled = matches!(outcome, CancelOutcome::Cancelled(_));
    match outcome {
        CancelOutcome::Cancelled(job) => {
            tracing::info!("cancelled request {} job {}", request_id.to_hex(), job.job_id);
            let text = (origin == CancelOrigin::Operator).then(|| BY_OPERATOR.to_string());
            feedback.send(Some(*request_id), job.requester, &job.job_id, Status::Cancelled, text);
        }
        CancelOutcome::NotCancellable(job)
            if origin == CancelOrigin::Deletion && matches!(job.state, JobState::Publishing | JobState::Published) =>
        {
            feedback.send(None, job.requester, &job.job_id, Status::Error, Some(TOO_LATE.into()));
        }
        CancelOutcome::NotCancellable(_) | CancelOutcome::Unknown => {}
    }
    Ok(cancelled)
}
