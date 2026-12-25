//! Per-job execution context passed to spawned async job closures.

use std::fmt;

use crate::{
    error::AsyncJobsError,
    ids::{JobGeneration, JobId},
    jobs::{AsyncJobManager, JobCancellationToken},
    widgets::JobWidgetView,
};

/// Handle passed into a spawned async job body for streaming output, widgets, and cancellation.
#[derive(Clone)]
pub struct JobRunContext {
    pub(super) manager: AsyncJobManager,
    pub(super) job_id: JobId,
    pub(super) generation: JobGeneration,
    pub(super) cancel_token: JobCancellationToken,
}

impl fmt::Debug for JobRunContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobRunContext")
            .field("job_id", &self.job_id)
            .field("generation", &self.generation)
            .field("cancelled", &self.cancel_token.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl JobRunContext {
    /// Return this job's typed identifier.
    pub fn job_id(&self) -> &JobId {
        &self.job_id
    }

    /// Return this job's monotonic generation.
    pub const fn generation(&self) -> JobGeneration {
        self.generation
    }

    /// Borrow the cooperative cancellation token.
    pub const fn cancel_token(&self) -> &JobCancellationToken {
        &self.cancel_token
    }

    /// Clone a cancellation token that can be awaited inside `tokio::select!`.
    pub fn clone_cancel_token(&self) -> JobCancellationToken {
        self.cancel_token.clone()
    }

    /// Returns `true` if cancellation was requested for this job.
    pub fn is_cancelled(&self) -> bool {
        self.cancel_token.is_cancelled()
    }

    /// Mark a previously queued job as actively running (consuming an active slot).
    pub fn mark_running(&self) -> Result<(), AsyncJobsError> {
        self.manager
            .mark_job_running_for_generation(&self.job_id, self.generation)
    }

    /// Append a UTF-8 output chunk to this job's bounded ring buffer.
    pub fn append_output(&self, chunk: &str) -> Result<(), AsyncJobsError> {
        self.manager
            .append_output_for_generation(&self.job_id, self.generation, chunk)
    }

    /// Update this job's live [`JobWidgetView`].
    pub fn set_widget_view(&self, view: JobWidgetView) -> Result<(), AsyncJobsError> {
        self.manager
            .update_widget_view_for_generation(&self.job_id, self.generation, view)
    }
}
