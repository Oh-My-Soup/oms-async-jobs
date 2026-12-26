//! Core cross-turn [`AsyncJobManager`] implementation (`CS-36`, `CS-37`).

mod context;
mod query;
mod state;
mod worker;

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    future::Future,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use oms_sdk::{Clock, SystemClock};
use tokio::sync::watch;

pub use self::{
    context::JobRunContext,
    state::{
        AsyncJobManagerConfig, DEFAULT_CONSUMED_EVICTION_MS, DEFAULT_MAX_EVICTED_RECORDS,
        DEFAULT_MAX_RETAINED_JOBS, DEFAULT_MAX_RUNNING_JOBS, DEFAULT_RETENTION_MS,
        MAX_CONFIGURED_EVICTED_RECORDS, MAX_CONFIGURED_RETAINED_JOBS, MAX_CONFIGURED_RUNNING_JOBS,
        MAX_JOB_ERROR_BYTES, MAX_JOB_INTENT_BYTES, MAX_JOB_LABEL_BYTES, MAX_JOB_RESULT_BYTES,
    },
};
use self::{
    state::{ManagedJobRecord, ManagerState, SettlementReceiver},
    worker::spawn_worker_task,
};
use crate::{
    error::AsyncJobsError,
    ids::{JobGeneration, JobId, derive_bash_job_slug, derive_text_slug, sanitize_job_slug},
    jobs::{
        CancelOutcome, ForegroundOutcome, JobCancellationSource, JobCancellationToken, JobFilter,
        JobKind, JobOutcome, JobPlacement, JobSnapshot, JobSpec, JobStatus,
        auto_background::{
            SettlementRaceResult, race_job_settlement, resolve_auto_background_wait_ms,
        },
    },
    redaction::truncate_utf8_bytes,
    ring_buffer::{BoundedOutputRingBuffer, TailCursorTracker},
    widgets::JobWidgetView,
};

/// Cross-turn async job manager.
///
/// Thread-safe and cheaply cloneable (`Arc`-backed). Manages bounded job execution, automatic
/// foreground-to-background promotion, bounded UTF-8 output ring buffers, cooperative cancellation
/// tokens, live HUD widget snapshots, and reactive state change notifications.
#[derive(Clone)]
pub struct AsyncJobManager {
    inner: Arc<AsyncJobManagerInner>,
}

struct AsyncJobManagerInner {
    config: AsyncJobManagerConfig,
    clock: Arc<dyn Clock>,
    state: Mutex<ManagerState>,
    changes_tx: watch::Sender<u64>,
}

impl fmt::Debug for AsyncJobManager {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.lock_state();
        formatter
            .debug_struct("AsyncJobManager")
            .field("job_count", &state.jobs.len())
            .field("running_active_count", &state.running_active_count())
            .field("evicted_count", &state.evicted.len())
            .field(
                "auto_background_ms",
                &self.inner.config.auto_background.threshold_ms,
            )
            .finish()
    }
}

impl AsyncJobManager {
    /// Create a new [`AsyncJobManager`] using the system wall clock.
    pub fn new(config: AsyncJobManagerConfig) -> Result<Self, AsyncJobsError> {
        Self::with_clock(config, Arc::new(SystemClock))
    }

    /// Create a new [`AsyncJobManager`] with an injectable [`Clock`] (ideal for deterministic tests).
    pub fn with_clock(
        config: AsyncJobManagerConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, AsyncJobsError> {
        config.validate()?;
        let (changes_tx, _changes_rx) = watch::channel(0u64);
        Ok(Self {
            inner: Arc::new(AsyncJobManagerInner {
                config,
                clock,
                state: Mutex::new(ManagerState {
                    jobs: BTreeMap::new(),
                    evicted: VecDeque::new(),
                    evicted_id_counts: BTreeMap::new(),
                    cursors: TailCursorTracker::new(),
                    next_generation: JobGeneration::initial(),
                    change_seq: 0,
                }),
                changes_tx,
            }),
        })
    }

    /// Return a reference to the manager's configuration.
    pub fn config(&self) -> &AsyncJobManagerConfig {
        &self.inner.config
    }

    /// Return the current timestamp (Unix ms) from the manager's clock.
    pub fn now_unix_ms(&self) -> u64 {
        self.inner.clock.now_unix_ms()
    }

    /// Subscribe to reactive state-change notifications (monotonic change sequence number).
    pub fn subscribe_changes(&self) -> watch::Receiver<u64> {
        self.inner.changes_tx.subscribe()
    }

    /// Return how many active running-job slots remain available.
    pub fn available_slots(&self) -> usize {
        let state = self.lock_state();
        self.inner
            .config
            .max_running_jobs
            .saturating_sub(state.running_active_count())
    }

    /// Register an externally driven job and return `(JobSnapshot, JobCancellationToken)`.
    pub fn register_external_job(
        &self,
        spec: JobSpec,
    ) -> Result<(JobSnapshot, JobCancellationToken), AsyncJobsError> {
        let (snapshot, token, _settlement_rx) = self.register_internal(spec)?;
        Ok((snapshot, token))
    }

    /// Spawn an async job directly in the background and return its initial [`JobSnapshot`].
    pub fn spawn_background_job<F, Fut>(
        &self,
        mut spec: JobSpec,
        work: F,
    ) -> Result<JobSnapshot, AsyncJobsError>
    where
        F: FnOnce(JobRunContext) -> Fut + Send + 'static,
        Fut: Future<Output = JobOutcome> + Send + 'static,
    {
        spec.placement = JobPlacement::Background;
        let (snapshot, cancel_token, _settlement_rx) = self.register_internal(spec)?;
        spawn_worker_task(
            self.clone(),
            snapshot.id.clone(),
            snapshot.generation,
            cancel_token,
            work,
        );
        Ok(snapshot)
    }

    /// Run a job in the foreground up to the configured auto-background threshold (default 60s),
    /// automatically promoting it to a cross-turn background job if it does not finish in time.
    pub async fn run_with_auto_background<F, Fut>(
        &self,
        mut spec: JobSpec,
        threshold_override_ms: Option<u64>,
        caller_timeout_ms: Option<u64>,
        external_cancel: Option<JobCancellationToken>,
        work: F,
    ) -> Result<ForegroundOutcome, AsyncJobsError>
    where
        F: FnOnce(JobRunContext) -> Fut + Send + 'static,
        Fut: Future<Output = JobOutcome> + Send + 'static,
    {
        let mut auto_cfg = self.inner.config.auto_background;
        if let Some(override_ms) = threshold_override_ms {
            auto_cfg.threshold_ms = override_ms;
            let _valid = auto_cfg.validate()?;
        }
        let wait_ms = resolve_auto_background_wait_ms(auto_cfg, caller_timeout_ms);
        spec.placement = if wait_ms == 0 {
            JobPlacement::Background
        } else {
            JobPlacement::Foreground
        };

        let (initial_snapshot, cancel_token, mut settlement_rx) = self.register_internal(spec)?;
        let job_id = initial_snapshot.id.clone();
        let generation = initial_snapshot.generation;
        let mut foreground_guard = ForegroundWaitGuard {
            manager: self.clone(),
            job_id: job_id.clone(),
            generation,
            armed: wait_ms > 0,
        };
        spawn_worker_task(self.clone(), job_id.clone(), generation, cancel_token, work);

        let settlement_wait = async {
            if let Some(existing) = settlement_rx.borrow().clone() {
                return existing;
            }
            let waited = settlement_rx.wait_for(Option::is_some).await;
            match waited {
                Ok(guard) => guard.clone().unwrap_or_else(|| {
                    (
                        JobOutcome::Cancelled {
                            reason: Some("job settlement closed".to_owned()),
                        },
                        initial_snapshot.clone(),
                    )
                }),
                Err(_) => (
                    JobOutcome::Cancelled {
                        reason: Some("job settlement dropped".to_owned()),
                    },
                    initial_snapshot.clone(),
                ),
            }
        };

        match race_job_settlement(settlement_wait, Some(wait_ms), external_cancel).await {
            SettlementRaceResult::Settled((outcome, settled_snapshot)) => {
                let snapshot = self
                    .release_foreground_job_for_generation(&job_id, generation)
                    .unwrap_or(settled_snapshot);
                foreground_guard.disarm();
                Ok(ForegroundOutcome::Settled { snapshot, outcome })
            }
            SettlementRaceResult::ImmediateBackground => {
                foreground_guard.disarm();
                let snapshot = self.get_job(&job_id, None).unwrap_or(initial_snapshot);
                Ok(ForegroundOutcome::Backgrounded {
                    snapshot,
                    foreground_window_spent: false,
                })
            }
            SettlementRaceResult::ThresholdElapsed => {
                let promoted =
                    self.promote_to_background_for_generation(&job_id, generation, true)?;
                foreground_guard.disarm();
                Ok(ForegroundOutcome::Backgrounded {
                    snapshot: promoted,
                    foreground_window_spent: true,
                })
            }
            SettlementRaceResult::Cancelled => {
                let snapshot = self
                    .cancel_and_release_foreground_job_for_generation(
                        &job_id,
                        generation,
                        Some("cancelled during foreground wait"),
                    )
                    .or_else(|| {
                        settlement_rx
                            .borrow()
                            .as_ref()
                            .map(|(_, snap)| snap.clone())
                    })
                    .unwrap_or(initial_snapshot);
                foreground_guard.disarm();
                Ok(ForegroundOutcome::Cancelled { snapshot })
            }
        }
    }

    /// Promote a foreground job to a cross-turn background job visible in `/jobs`, `wait`, and HUD.
    pub fn promote_to_background(
        &self,
        job_id: &JobId,
        foreground_window_spent: bool,
    ) -> Result<JobSnapshot, AsyncJobsError> {
        self.promote_to_background_internal(job_id, None, foreground_window_spent)
    }

    fn promote_to_background_for_generation(
        &self,
        job_id: &JobId,
        generation: JobGeneration,
        foreground_window_spent: bool,
    ) -> Result<JobSnapshot, AsyncJobsError> {
        self.promote_to_background_internal(job_id, Some(generation), foreground_window_spent)
    }

    fn promote_to_background_internal(
        &self,
        job_id: &JobId,
        expected_generation: Option<JobGeneration>,
        foreground_window_spent: bool,
    ) -> Result<JobSnapshot, AsyncJobsError> {
        let now = self.now_unix_ms();
        let mut state = self.lock_state();
        let record = state
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?;
        ensure_matching_generation(record, expected_generation)?;
        record.placement = JobPlacement::Background;
        if foreground_window_spent {
            record.foreground_window_spent = true;
        }
        let snapshot = record.snapshot(now);
        self.bump_change_locked(&mut state);
        Ok(snapshot)
    }

    /// Release a foreground-only settled job so it does not linger in `/jobs`.
    pub fn release_foreground_job(
        &self,
        job_id: &JobId,
    ) -> Result<Option<JobSnapshot>, AsyncJobsError> {
        Ok(self.release_foreground_job_internal(job_id, None))
    }

    fn release_foreground_job_for_generation(
        &self,
        job_id: &JobId,
        generation: JobGeneration,
    ) -> Option<JobSnapshot> {
        self.release_foreground_job_internal(job_id, Some(generation))
    }

    fn release_foreground_job_internal(
        &self,
        job_id: &JobId,
        expected_generation: Option<JobGeneration>,
    ) -> Option<JobSnapshot> {
        let now = self.now_unix_ms();
        let mut state = self.lock_state();
        let existing = state.jobs.get(job_id)?;
        if let Some(expected) = expected_generation {
            if existing.generation != expected {
                return None;
            }
        }
        if existing.placement != JobPlacement::Foreground {
            return Some(existing.snapshot(now));
        }
        if let Some(record) = state.jobs.remove(job_id) {
            let snap = record.snapshot(now);
            state.cursors.forget_job(&record.id, record.generation);
            self.bump_change_locked(&mut state);
            return Some(snap);
        }
        None
    }

    /// Transition a queued running job into active execution (enforcing `max_running_jobs`).
    pub fn mark_job_running(&self, job_id: &JobId) -> Result<(), AsyncJobsError> {
        self.mark_job_running_internal(job_id, None)
    }

    pub(super) fn mark_job_running_for_generation(
        &self,
        job_id: &JobId,
        generation: JobGeneration,
    ) -> Result<(), AsyncJobsError> {
        self.mark_job_running_internal(job_id, Some(generation))
    }

    fn mark_job_running_internal(
        &self,
        job_id: &JobId,
        expected_generation: Option<JobGeneration>,
    ) -> Result<(), AsyncJobsError> {
        let mut state = self.lock_state();
        let is_queued = {
            let record = state
                .jobs
                .get(job_id)
                .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?;
            ensure_matching_generation(record, expected_generation)?;
            if record.status != JobStatus::Running {
                return Err(AsyncJobsError::InvalidTransition(format!(
                    "cannot mark `{job_id}` running from terminal state `{}`",
                    record.status
                )));
            }
            record.queued
        };
        if !is_queued {
            return Ok(());
        }
        if state.running_active_count() >= self.inner.config.max_running_jobs {
            return Err(AsyncJobsError::CapacityExceeded(format!(
                "running job capacity ({}) reached",
                self.inner.config.max_running_jobs
            )));
        }
        let record = state
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?;
        record.queued = false;
        self.bump_change_locked(&mut state);
        Ok(())
    }

    /// Append a UTF-8 output chunk to `job_id`'s bounded ring buffer.
    pub fn append_output(&self, job_id: &JobId, chunk: &str) -> Result<(), AsyncJobsError> {
        self.append_output_internal(job_id, None, chunk)
    }

    pub(super) fn append_output_for_generation(
        &self,
        job_id: &JobId,
        generation: JobGeneration,
        chunk: &str,
    ) -> Result<(), AsyncJobsError> {
        self.append_output_internal(job_id, Some(generation), chunk)
    }

    fn append_output_internal(
        &self,
        job_id: &JobId,
        expected_generation: Option<JobGeneration>,
        chunk: &str,
    ) -> Result<(), AsyncJobsError> {
        let now = self.now_unix_ms();
        let mut state = self.lock_state();
        let record = state
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?;
        ensure_matching_generation(record, expected_generation)?;
        if record.status.is_terminal() {
            return Err(AsyncJobsError::InvalidTransition(format!(
                "cannot append output to terminal job `{job_id}` (`{}`)",
                record.status
            )));
        }
        record
            .output
            .push_chunk(chunk, now, &self.inner.config.redactor);
        self.bump_change_locked(&mut state);
        Ok(())
    }

    /// Update the live [`JobWidgetView`] attached to `job_id`.
    pub fn update_widget_view(
        &self,
        job_id: &JobId,
        view: JobWidgetView,
    ) -> Result<(), AsyncJobsError> {
        self.update_widget_view_internal(job_id, None, view)
    }

    pub(super) fn update_widget_view_for_generation(
        &self,
        job_id: &JobId,
        generation: JobGeneration,
        view: JobWidgetView,
    ) -> Result<(), AsyncJobsError> {
        self.update_widget_view_internal(job_id, Some(generation), view)
    }

    fn update_widget_view_internal(
        &self,
        job_id: &JobId,
        expected_generation: Option<JobGeneration>,
        view: JobWidgetView,
    ) -> Result<(), AsyncJobsError> {
        let sanitized = view.sanitize_and_bound(&self.inner.config.redactor);
        let mut state = self.lock_state();
        let record = state
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?;
        ensure_matching_generation(record, expected_generation)?;
        if record.status.is_terminal() {
            return Err(AsyncJobsError::InvalidTransition(format!(
                "cannot update widget on terminal job `{job_id}` (`{}`)",
                record.status
            )));
        }
        record.widget = Some(sanitized);
        self.bump_change_locked(&mut state);
        Ok(())
    }

    /// Transition a `Running` job to `Completed` fail-closed.
    pub fn complete_job(
        &self,
        job_id: &JobId,
        summary: impl Into<String>,
        exit_code: Option<i32>,
    ) -> Result<JobSnapshot, AsyncJobsError> {
        let cleaned = self
            .inner
            .config
            .redactor
            .sanitize_and_redact(&summary.into());
        let (bounded, _) = truncate_utf8_bytes(&cleaned, MAX_JOB_RESULT_BYTES);
        self.settle_job(
            job_id,
            JobOutcome::Completed {
                summary: bounded,
                exit_code,
            },
        )
    }

    /// Transition a `Running` job to `Failed` fail-closed.
    pub fn fail_job(
        &self,
        job_id: &JobId,
        error: impl Into<String>,
        exit_code: Option<i32>,
    ) -> Result<JobSnapshot, AsyncJobsError> {
        let cleaned = self
            .inner
            .config
            .redactor
            .sanitize_and_redact(&error.into());
        let (bounded, _) = truncate_utf8_bytes(&cleaned, MAX_JOB_ERROR_BYTES);
        self.settle_job(
            job_id,
            JobOutcome::Failed {
                error: bounded,
                exit_code,
            },
        )
    }

    /// Cancel a running job within the caller's optional [`JobFilter`] scope.
    pub fn cancel_job(
        &self,
        job_id: &JobId,
        reason: Option<&str>,
        filter: Option<&JobFilter>,
    ) -> Result<CancelOutcome, AsyncJobsError> {
        let now = self.now_unix_ms();
        let redacted_reason = reason.map(|text| {
            let cleaned = self.inner.config.redactor.sanitize_and_redact(text);
            truncate_utf8_bytes(&cleaned, MAX_JOB_ERROR_BYTES).0
        });
        let mut state = self.lock_state();
        let Some(record) = state.jobs.get_mut(job_id) else {
            return Ok(CancelOutcome::NotFound);
        };
        if !record_matches_optional_filter(record, filter) {
            return Ok(CancelOutcome::NotFound);
        }
        if record.status.is_terminal() {
            return Ok(CancelOutcome::AlreadyTerminal {
                status: record.status,
            });
        }
        record.apply_cancel(redacted_reason, now, &self.inner.config.redactor);
        self.bump_change_locked(&mut state);
        Ok(CancelOutcome::Cancelled)
    }

    /// Cancel any running jobs whose `deadline_unix_ms` has passed at the current clock time.
    pub fn cancel_expired_deadlines(
        &self,
        filter: Option<&JobFilter>,
    ) -> Result<Vec<JobId>, AsyncJobsError> {
        let now = self.now_unix_ms();
        let overdue_ids: Vec<JobId> = {
            let state = self.lock_state();
            state
                .jobs
                .values()
                .filter(|record| {
                    record.status == JobStatus::Running
                        && record.deadline_unix_ms.is_some_and(|dl| dl <= now)
                        && record_matches_optional_filter(record, filter)
                })
                .map(|record| record.id.clone())
                .collect()
        };
        let mut cancelled = Vec::new();
        for job_id in overdue_ids {
            if self.cancel_job(&job_id, Some("job deadline exceeded"), filter)?
                == CancelOutcome::Cancelled
            {
                cancelled.push(job_id);
            }
        }
        Ok(cancelled)
    }

    /// Cancel every running job matching `filter`; returns the IDs of jobs actually cancelled.
    ///
    /// When `filter` is `None`, matches only visible `Background` jobs (consistent with
    /// [`Self::list_jobs`]); pass `Some(&JobFilter::default().including_foreground())` to also
    /// cancel foreground jobs.
    pub fn cancel_all(
        &self,
        reason: Option<&str>,
        filter: Option<&JobFilter>,
    ) -> Result<Vec<JobId>, AsyncJobsError> {
        let target_ids: Vec<JobId> = {
            let state = self.lock_state();
            state
                .jobs
                .values()
                .filter(|record| {
                    record.status == JobStatus::Running
                        && record_visible_for_listing(record, filter)
                })
                .map(|record| record.id.clone())
                .collect()
        };
        let mut cancelled = Vec::new();
        for job_id in target_ids {
            if self.cancel_job(&job_id, reason, filter)? == CancelOutcome::Cancelled {
                cancelled.push(job_id);
            }
        }
        Ok(cancelled)
    }

    fn cancel_and_release_foreground_job_for_generation(
        &self,
        job_id: &JobId,
        generation: JobGeneration,
        reason: Option<&str>,
    ) -> Option<JobSnapshot> {
        let now = self.now_unix_ms();
        let redacted_reason = reason.map(|text| {
            let cleaned = self.inner.config.redactor.sanitize_and_redact(text);
            truncate_utf8_bytes(&cleaned, MAX_JOB_ERROR_BYTES).0
        });
        let mut state = self.lock_state();
        let mut changed = false;
        let is_foreground = {
            let record = state.jobs.get_mut(job_id)?;
            if record.generation != generation {
                return None;
            }
            if !record.status.is_terminal() {
                record.apply_cancel(redacted_reason, now, &self.inner.config.redactor);
                changed = true;
            }
            record.placement == JobPlacement::Foreground
        };
        if is_foreground {
            if let Some(record) = state.jobs.remove(job_id) {
                let snap = record.snapshot(now);
                state.cursors.forget_job(&record.id, record.generation);
                self.bump_change_locked(&mut state);
                return Some(snap);
            }
            return None;
        }
        let snap = state.jobs.get(job_id).map(|record| record.snapshot(now));
        if changed {
            self.bump_change_locked(&mut state);
        }
        snap
    }

    fn register_internal(
        &self,
        spec: JobSpec,
    ) -> Result<(JobSnapshot, JobCancellationToken, SettlementReceiver), AsyncJobsError> {
        let now = self.now_unix_ms();
        let cleaned_label = self
            .inner
            .config
            .redactor
            .sanitize_and_redact(spec.label.trim());
        if cleaned_label.is_empty() {
            return Err(AsyncJobsError::InvalidArgument(
                "job label must not be empty".to_owned(),
            ));
        }
        let (bounded_label, _) = truncate_utf8_bytes(&cleaned_label, MAX_JOB_LABEL_BYTES);
        let bounded_intent = spec
            .intent
            .as_deref()
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(|text| {
                let cleaned = self.inner.config.redactor.sanitize_and_redact(text);
                truncate_utf8_bytes(&cleaned, MAX_JOB_INTENT_BYTES).0
            });

        let mut state = self.lock_state();
        if !spec.queued && state.running_active_count() >= self.inner.config.max_running_jobs {
            return Err(AsyncJobsError::CapacityExceeded(format!(
                "running job limit ({}) reached",
                self.inner.config.max_running_jobs
            )));
        }
        while state.jobs.len() >= self.inner.config.max_retained_jobs {
            if !state.evict_one_oldest_terminal(now, self.inner.config.max_evicted_records) {
                return Err(AsyncJobsError::CapacityExceeded(format!(
                    "retained job limit ({}) reached with no evictable terminal jobs",
                    self.inner.config.max_retained_jobs
                )));
            }
        }

        let job_id = if let Some(explicit_id) = spec.id {
            if state.jobs.contains_key(&explicit_id) {
                return Err(AsyncJobsError::AlreadyExists(format!(
                    "job `{explicit_id}` already exists"
                )));
            }
            explicit_id
        } else {
            let base_slug = spec
                .slug_hint
                .as_deref()
                .and_then(sanitize_job_slug)
                .unwrap_or_else(|| match spec.kind {
                    JobKind::Bash => derive_bash_job_slug(&bounded_label),
                    JobKind::Task | JobKind::Eval | JobKind::Extension => {
                        let derived = derive_text_slug(&bounded_label);
                        if derived.is_empty() {
                            spec.kind.as_str().to_owned()
                        } else {
                            derived
                        }
                    }
                });
            state.allocate_auto_id(&base_slug)?
        };

        let generation = state.next_generation;
        state.next_generation = generation.checked_next()?;
        let (cancel_source, cancel_token) = JobCancellationSource::new();
        let (settlement_tx, settlement_rx) = watch::channel(None);
        let output = BoundedOutputRingBuffer::new(self.inner.config.ring_buffer)?;

        let record = ManagedJobRecord {
            id: job_id.clone(),
            generation,
            session_id: spec.session_id,
            owner_id: spec.owner_id,
            kind: spec.kind,
            status: JobStatus::Running,
            placement: spec.placement,
            label: bounded_label,
            intent: bounded_intent,
            started_at_unix_ms: now,
            deadline_unix_ms: spec.deadline_unix_ms,
            finished_at_unix_ms: None,
            consumed_at_unix_ms: None,
            holds_run: spec.holds_run,
            queued: spec.queued,
            foreground_window_spent: false,
            exit_code: None,
            result_summary: None,
            error_summary: None,
            cancel_reason: None,
            output,
            widget: None,
            cancel_source,
            settlement_tx,
        };
        let snapshot = record.snapshot(now);
        state.jobs.insert(job_id, record);
        self.bump_change_locked(&mut state);
        Ok((snapshot, cancel_token, settlement_rx))
    }

    pub(super) fn try_settle_for_generation(
        &self,
        job_id: &JobId,
        generation: JobGeneration,
        outcome: JobOutcome,
    ) -> bool {
        let now = self.now_unix_ms();
        let mut state = self.lock_state();
        let Some(record) = state.jobs.get_mut(job_id) else {
            return false;
        };
        if record.generation != generation || record.status.is_terminal() {
            return false;
        }
        let _snapshot = record.commit_settlement(outcome, now, &self.inner.config.redactor);
        self.bump_change_locked(&mut state);
        true
    }

    fn settle_job(
        &self,
        job_id: &JobId,
        outcome: JobOutcome,
    ) -> Result<JobSnapshot, AsyncJobsError> {
        let now = self.now_unix_ms();
        let mut state = self.lock_state();
        let record = state
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?;
        let snapshot = record.apply_settlement(outcome, now, &self.inner.config.redactor)?;
        self.bump_change_locked(&mut state);
        Ok(snapshot)
    }

    fn lock_state(&self) -> MutexGuard<'_, ManagerState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn bump_change_locked(&self, state: &mut ManagerState) {
        state.change_seq = state.change_seq.saturating_add(1);
        let _previous = self.inner.changes_tx.send_replace(state.change_seq);
    }
}

struct ForegroundWaitGuard {
    manager: AsyncJobManager,
    job_id: JobId,
    generation: JobGeneration,
    armed: bool,
}

impl ForegroundWaitGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ForegroundWaitGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let _released = self
            .manager
            .cancel_and_release_foreground_job_for_generation(
                &self.job_id,
                self.generation,
                Some("foreground wait dropped"),
            );
    }
}

fn ensure_matching_generation(
    record: &ManagedJobRecord,
    expected_generation: Option<JobGeneration>,
) -> Result<(), AsyncJobsError> {
    if let Some(expected) = expected_generation {
        if record.generation != expected {
            return Err(AsyncJobsError::InvalidTransition(format!(
                "stale generation {expected} for job `{}` (current generation is {})",
                record.id, record.generation
            )));
        }
    }
    Ok(())
}

fn record_matches_optional_filter(record: &ManagedJobRecord, filter: Option<&JobFilter>) -> bool {
    filter.is_none_or(|scope| {
        scope.matches(
            record.session_id,
            record.owner_id.as_ref(),
            record.placement,
        )
    })
}

fn record_visible_for_listing(record: &ManagedJobRecord, filter: Option<&JobFilter>) -> bool {
    match filter {
        Some(scope) => scope.matches(
            record.session_id,
            record.owner_id.as_ref(),
            record.placement,
        ),
        None => record.placement == JobPlacement::Background,
    }
}
