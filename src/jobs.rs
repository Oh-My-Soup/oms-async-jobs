//! Cross-turn async job lifecycle types, cancellation tokens, auto-backgrounding, and `/jobs`
//! inspection/control commands (`P1-24`).

pub mod auto_background;
pub mod command;
pub mod manager;

use std::{
    fmt,
    sync::{Arc, Mutex, PoisonError},
};

use oms_contracts::SessionId;
use oms_sdk::CancelSignal;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, watch};

pub use self::{
    auto_background::{
        AutoBackgroundConfig, DEFAULT_AUTO_BACKGROUND_THRESHOLD_MS,
        DEFAULT_AUTO_BACKGROUND_TIMEOUT_BUFFER_MS, ForegroundOutcome,
        MAX_AUTO_BACKGROUND_THRESHOLD_MS, race_job_settlement, resolve_auto_background_wait_ms,
    },
    command::{
        JobsCommand, JobsCommandReport, JobsKillTarget, execute_jobs_command,
        format_duration_compact, parse_jobs_command, render_jobs_report,
    },
    manager::{
        AsyncJobManager, AsyncJobManagerConfig, DEFAULT_CONSUMED_EVICTION_MS,
        DEFAULT_MAX_EVICTED_RECORDS, DEFAULT_MAX_RETAINED_JOBS, DEFAULT_MAX_RUNNING_JOBS,
        DEFAULT_RETENTION_MS, JobRunContext, MAX_CONFIGURED_EVICTED_RECORDS,
        MAX_CONFIGURED_RETAINED_JOBS, MAX_CONFIGURED_RUNNING_JOBS, MAX_JOB_ERROR_BYTES,
        MAX_JOB_INTENT_BYTES, MAX_JOB_LABEL_BYTES, MAX_JOB_RESULT_BYTES,
    },
};
use crate::{
    ids::{JobGeneration, JobId, JobOwnerId},
    redaction::scrub_generic_secret_patterns,
};

/// Kind of work performed by an async job.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    #[default]
    Bash,
    Task,
    Eval,
    Extension,
}

impl JobKind {
    /// Compact lowercase badge string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bash => "bash",
            Self::Task => "task",
            Self::Eval => "eval",
            Self::Extension => "extension",
        }
    }
}

impl fmt::Display for JobKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Lifecycle state of an async job managed by [`AsyncJobManager`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    /// Job is active (running or queued behind a concurrency gate).
    Running,
    /// Job settled successfully.
    Completed,
    /// Job settled with an error or non-zero exit status.
    Failed,
    /// Job was cancelled via its [`JobCancellationToken`].
    Cancelled,
}

impl JobStatus {
    /// Returns `true` if this status is terminal (`Completed`, `Failed`, or `Cancelled`).
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }

    /// Compact lowercase status string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

impl fmt::Display for JobStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Initial visibility placement of a registered job.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobPlacement {
    /// Directly visible in `/jobs`, `wait`, and TUI `JobLines`.
    #[default]
    Background,
    /// Backing an active foreground tool call; hidden until promoted via auto-backgrounding.
    Foreground,
}

/// Specification supplied when registering or spawning an async job.
#[derive(Debug, Clone)]
pub struct JobSpec {
    /// Owning OMS session (`RFC-0001` session isolation).
    pub session_id: SessionId,
    /// Optional agent/caller owner identifier within the session.
    pub owner_id: Option<JobOwnerId>,
    /// Optional explicit [`JobId`]; if omitted, a unique slug is derived automatically.
    pub id: Option<JobId>,
    /// Optional slug hint used when deriving an automatic [`JobId`].
    pub slug_hint: Option<String>,
    /// Job kind driving display badges and slug derivation.
    pub kind: JobKind,
    /// Human-readable command or task label (sanitized and secret-redacted on registration).
    pub label: String,
    /// Optional concise intent sentence shown ahead of `label` in job listings and HUD lines.
    pub intent: Option<String>,
    /// Whether this job keeps its owner's run open while active (default `true`).
    pub holds_run: bool,
    /// Whether this job begins parked in a queued state before calling `mark_running`.
    pub queued: bool,
    /// Initial visibility placement (`Background` or `Foreground`).
    pub placement: JobPlacement,
    /// Optional absolute deadline (Unix ms).
    pub deadline_unix_ms: Option<u64>,
}

impl JobSpec {
    /// Create a default background job specification for `session_id`.
    pub fn new(session_id: SessionId, kind: JobKind, label: impl Into<String>) -> Self {
        Self {
            session_id,
            owner_id: None,
            id: None,
            slug_hint: None,
            kind,
            label: label.into(),
            intent: None,
            holds_run: true,
            queued: false,
            placement: JobPlacement::Background,
            deadline_unix_ms: None,
        }
    }

    /// Assign an owner identifier for scoped queries and cancellation.
    pub fn with_owner(mut self, owner_id: JobOwnerId) -> Self {
        self.owner_id = Some(owner_id);
        self
    }

    /// Assign an explicit [`JobId`].
    pub fn with_id(mut self, id: JobId) -> Self {
        self.id = Some(id);
        self
    }

    /// Assign an optional slug hint for automatic [`JobId`] derivation.
    pub fn with_slug_hint(mut self, slug_hint: impl Into<String>) -> Self {
        self.slug_hint = Some(slug_hint.into());
        self
    }

    /// Assign an intent line shown ahead of `label`.
    pub fn with_intent(mut self, intent: impl Into<String>) -> Self {
        self.intent = Some(intent.into());
        self
    }

    /// Configure whether this job holds its owner's run open.
    pub const fn with_holds_run(mut self, holds_run: bool) -> Self {
        self.holds_run = holds_run;
        self
    }

    /// Configure whether this job starts parked in queued state.
    pub const fn with_queued(mut self, queued: bool) -> Self {
        self.queued = queued;
        self
    }

    /// Configure initial placement (`Foreground` vs `Background`).
    pub const fn with_placement(mut self, placement: JobPlacement) -> Self {
        self.placement = placement;
        self
    }

    /// Assign an optional absolute deadline (Unix ms).
    pub const fn with_deadline_unix_ms(mut self, deadline_unix_ms: u64) -> Self {
        self.deadline_unix_ms = Some(deadline_unix_ms);
        self
    }
}

/// Scope filter applied when listing, inspecting, waiting on, or cancelling jobs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobFilter {
    /// When `Some`, only match jobs belonging to this session.
    pub session_id: Option<SessionId>,
    /// When `Some(owner)`, match jobs whose `owner_id` equals `owner`.
    pub owner_id: Option<Option<JobOwnerId>>,
    /// Include foreground-placed jobs that have not yet been promoted to background.
    pub include_foreground: bool,
}

impl JobFilter {
    /// Filter jobs belonging to `session_id` across all owners.
    pub const fn for_session(session_id: SessionId) -> Self {
        Self {
            session_id: Some(session_id),
            owner_id: None,
            include_foreground: false,
        }
    }

    /// Filter jobs belonging to `session_id` and exact `owner_id` (or unowned if `None`).
    pub const fn for_session_and_owner(
        session_id: SessionId,
        owner_id: Option<JobOwnerId>,
    ) -> Self {
        Self {
            session_id: Some(session_id),
            owner_id: Some(owner_id),
            include_foreground: false,
        }
    }

    /// Include foreground-placed jobs in query results.
    pub const fn including_foreground(mut self) -> Self {
        self.include_foreground = true;
        self
    }

    pub(crate) fn matches(
        &self,
        session_id: SessionId,
        owner_id: Option<&JobOwnerId>,
        placement: JobPlacement,
    ) -> bool {
        if !self.include_foreground && placement == JobPlacement::Foreground {
            return false;
        }
        if let Some(expected_session) = self.session_id {
            if expected_session != session_id {
                return false;
            }
        }
        if let Some(expected_owner) = &self.owner_id {
            if expected_owner.as_ref() != owner_id {
                return false;
            }
        }
        true
    }
}

/// Terminal outcome produced by a spawned async job body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum JobOutcome {
    /// Job completed normally with summary text and optional exit code.
    Completed {
        summary: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
    },
    /// Job failed with a redacted error summary and optional exit code.
    Failed {
        error: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
    },
    /// Job was cancelled cooperatively.
    Cancelled {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

/// Result of attempting to cancel a job via [`AsyncJobManager::cancel_job`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CancelOutcome {
    /// Running job was transitioned to `Cancelled` and its cancellation token triggered.
    Cancelled,
    /// Job had already settled in the given terminal state.
    AlreadyTerminal { status: JobStatus },
    /// Job was not found within the caller's scope.
    NotFound,
}

/// Immutable point-in-time snapshot of a managed async job.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobSnapshot {
    pub id: JobId,
    pub generation: JobGeneration,
    pub session_id: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_id: Option<JobOwnerId>,
    pub kind: JobKind,
    pub status: JobStatus,
    pub placement: JobPlacement,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent: Option<String>,
    pub started_at_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_unix_ms: Option<u64>,
    pub elapsed_ms: u64,
    pub holds_run: bool,
    pub queued: bool,
    pub result_consumed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_reason: Option<String>,
    pub output_lines: u64,
    pub output_bytes: u64,
}

impl fmt::Debug for JobSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobSnapshot")
            .field("id", &self.id)
            .field("generation", &self.generation)
            .field("session_id", &self.session_id)
            .field("owner_id", &self.owner_id)
            .field("kind", &self.kind)
            .field("status", &self.status)
            .field("placement", &self.placement)
            .field("label", &scrub_generic_secret_patterns(&self.label))
            .field("elapsed_ms", &self.elapsed_ms)
            .field("output_lines", &self.output_lines)
            .finish_non_exhaustive()
    }
}

/// Tombstone retained for an evicted terminal job so `wait` and `/jobs` can explain where it went.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvictedJobRecord {
    pub id: JobId,
    pub generation: JobGeneration,
    pub session_id: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_id: Option<JobOwnerId>,
    pub kind: JobKind,
    pub label: String,
    pub status: JobStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_unix_ms: Option<u64>,
    pub evicted_at_unix_ms: u64,
    pub result_consumed: bool,
    pub reason: EvictionReason,
}

impl fmt::Debug for EvictedJobRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EvictedJobRecord")
            .field("id", &self.id)
            .field("generation", &self.generation)
            .field("session_id", &self.session_id)
            .field("owner_id", &self.owner_id)
            .field("kind", &self.kind)
            .field("label", &scrub_generic_secret_patterns(&self.label))
            .field("status", &self.status)
            .field("evicted_at_unix_ms", &self.evicted_at_unix_ms)
            .field("result_consumed", &self.result_consumed)
            .field("reason", &self.reason)
            .finish_non_exhaustive()
    }
}

/// Why a terminal job row was evicted from live retention.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvictionReason {
    /// Retention or post-consumption grace window expired.
    Expired,
    /// Evicted to satisfy bounded retention capacity (`CS-37`).
    Capacity,
    /// Explicitly cleared by caller or session reset.
    Cleared,
}

/// Cooperative cancellation source paired with one or more [`JobCancellationToken`] clones.
#[derive(Clone)]
pub struct JobCancellationSource {
    tx: Arc<watch::Sender<bool>>,
    reason: Arc<Mutex<Option<String>>>,
    cancelled_notify: Arc<Notify>,
}

impl fmt::Debug for JobCancellationSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobCancellationSource")
            .field("cancelled", &*self.tx.borrow())
            .finish_non_exhaustive()
    }
}

impl JobCancellationSource {
    /// Create a fresh `(source, token)` pair.
    pub fn new() -> (Self, JobCancellationToken) {
        let (tx, rx) = watch::channel(false);
        let reason = Arc::new(Mutex::new(None));
        let source = Self {
            tx: Arc::new(tx),
            reason: Arc::clone(&reason),
            cancelled_notify: Arc::new(Notify::new()),
        };
        let token = JobCancellationToken { rx, reason };
        (source, token)
    }

    /// Signal cancellation with an optional redacted reason.
    pub fn cancel(&self, reason: Option<String>) {
        if let Some(text) = reason {
            let mut guard = self.reason.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.is_none() {
                *guard = Some(scrub_generic_secret_patterns(&text));
            }
        }
        let _previous = self.tx.send_replace(true);
        self.cancelled_notify.notify_waiters();
    }

    /// Returns `true` if cancellation has been signalled.
    pub fn is_cancelled(&self) -> bool {
        *self.tx.borrow()
    }

    /// Create another [`JobCancellationToken`] observing this source.
    pub fn token(&self) -> JobCancellationToken {
        JobCancellationToken {
            rx: self.tx.subscribe(),
            reason: Arc::clone(&self.reason),
        }
    }
}

/// Cooperative cancellation token observed by running async jobs.
#[derive(Clone)]
pub struct JobCancellationToken {
    rx: watch::Receiver<bool>,
    reason: Arc<Mutex<Option<String>>>,
}

impl fmt::Debug for JobCancellationToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobCancellationToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl JobCancellationToken {
    /// Returns `true` if cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        *self.rx.borrow()
    }

    /// Return the optional redacted cancellation reason if provided.
    pub fn reason(&self) -> Option<String> {
        self.reason
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Wait asynchronously until cancellation is requested.
    pub async fn cancelled(&mut self) {
        if *self.rx.borrow() {
            return;
        }
        if self.rx.wait_for(|flag| *flag).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// Bridge cancellation from an [`oms_sdk::CancelSignal`] onto a [`JobCancellationSource`].
    ///
    /// The spawned bridge exits automatically once `signal` triggers, `target` is cancelled
    /// elsewhere, or all [`JobCancellationToken`] receivers observing `target` are dropped so
    /// completed jobs never leak background Tokio tasks.
    pub fn link_from_sdk_signal(mut signal: CancelSignal, target: JobCancellationSource) {
        if target.is_cancelled() || target.tx.is_closed() {
            return;
        }
        if signal.is_cancelled() {
            target.cancel(Some("caller cancelled".to_owned()));
            return;
        }
        let _bridge_handle = tokio::spawn(async move {
            let cancelled_notify = target.cancelled_notify.notified();
            tokio::pin!(cancelled_notify);
            cancelled_notify.as_mut().enable();
            if target.is_cancelled() || target.tx.is_closed() {
                return;
            }
            tokio::select! {
                biased;
                () = signal.cancelled() => {
                    target.cancel(Some("caller cancelled".to_owned()));
                }
                () = target.tx.closed() => {}
                () = &mut cancelled_notify => {}
            }
        });
    }
}

#[cfg(test)]
mod cancellation_link_tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn sdk_signal_link_exits_without_leaking_task_when_job_finishes_uncancelled() {
        let (source, token) = JobCancellationSource::new();
        let weak_tx = Arc::downgrade(&source.tx);
        JobCancellationToken::link_from_sdk_signal(CancelSignal::never(), source);

        // Dropping the last token simulates the job finishing without caller cancellation.
        drop(token);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while weak_tx.strong_count() > 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "bridge task leaked strong reference to cancellation channel"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn sdk_signal_link_exits_when_target_cancelled_directly_even_while_token_held() {
        let (source, _token) = JobCancellationSource::new();
        let weak_tx = Arc::downgrade(&source.tx);
        JobCancellationToken::link_from_sdk_signal(CancelSignal::never(), source.clone());

        // Trigger cancellation on the source directly, then drop our copy of source while keeping token alive.
        source.cancel(Some("done".to_owned()));
        drop(source);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while weak_tx.strong_count() > 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "bridge task did not exit after direct target cancellation"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn sdk_signal_link_propagates_caller_cancellation_and_exits() {
        let (cancel_tx, signal) = CancelSignal::channel();
        let (source, mut token) = JobCancellationSource::new();
        let weak_tx = Arc::downgrade(&source.tx);
        JobCancellationToken::link_from_sdk_signal(signal, source);

        let _prev = cancel_tx.send_replace(true);
        tokio::time::timeout(Duration::from_secs(5), token.cancelled())
            .await
            .expect("token did not observe caller cancellation");
        assert!(token.is_cancelled());
        assert_eq!(token.reason().as_deref(), Some("caller cancelled"));

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while weak_tx.strong_count() > 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "bridge task did not exit after propagating cancellation"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}
