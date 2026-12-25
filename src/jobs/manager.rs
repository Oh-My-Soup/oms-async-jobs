//! Core cross-turn [`AsyncJobManager`] implementation (`P1-24`, `CS-36`, `CS-37`).

mod context;
mod state;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt,
    future::Future,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use oms_sdk::{Clock, SystemClock};
use tokio::sync::watch;

use self::state::{ManagedJobRecord, ManagerState};
pub use self::{
    context::JobRunContext,
    state::{
        AsyncJobManagerConfig, DEFAULT_CONSUMED_EVICTION_MS, DEFAULT_MAX_EVICTED_RECORDS,
        DEFAULT_MAX_RETAINED_JOBS, DEFAULT_MAX_RUNNING_JOBS, DEFAULT_RETENTION_MS,
        MAX_CONFIGURED_EVICTED_RECORDS, MAX_CONFIGURED_RETAINED_JOBS, MAX_CONFIGURED_RUNNING_JOBS,
        MAX_JOB_ERROR_BYTES, MAX_JOB_INTENT_BYTES, MAX_JOB_LABEL_BYTES, MAX_JOB_RESULT_BYTES,
    },
};
use crate::{
    error::AsyncJobsError,
    ids::{JobGeneration, JobId, derive_bash_job_slug, derive_text_slug, sanitize_job_slug},
    jobs::{
        CancelOutcome, EvictedJobRecord, ForegroundOutcome, JobCancellationSource,
        JobCancellationToken, JobFilter, JobKind, JobOutcome, JobPlacement, JobSnapshot, JobSpec,
        JobStatus,
        auto_background::{
            SettlementRaceResult, race_job_settlement, resolve_auto_background_wait_ms,
        },
    },
    redaction::truncate_utf8_bytes,
    ring_buffer::{
        BoundedOutputRingBuffer, OutputBufferStats, OutputLine, OutputLinesPage, TailCursorTracker,
    },
    widgets::{JobLinesHudSnapshot, JobWidgetSnapshot, JobWidgetView, project_job_lines_hud},
};

/// Cross-turn async job manager (`P1-24`).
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
                    used_auto_ids: BTreeSet::new(),
                    evicted: VecDeque::new(),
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
        self.spawn_worker(snapshot.id.clone(), snapshot.generation, cancel_token, work);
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
        self.spawn_worker(
            job_id.clone(),
            initial_snapshot.generation,
            cancel_token,
            work,
        );

        let settlement_wait = async {
            if let Some(existing) = settlement_rx.borrow().clone() {
                return existing;
            }
            let waited = settlement_rx.wait_for(Option::is_some).await;
            match waited {
                Ok(guard) => guard.clone().unwrap_or(JobOutcome::Cancelled {
                    reason: Some("job settlement closed".to_owned()),
                }),
                Err(_) => JobOutcome::Cancelled {
                    reason: Some("job settlement dropped".to_owned()),
                },
            }
        };

        match race_job_settlement(settlement_wait, Some(wait_ms), external_cancel).await {
            SettlementRaceResult::Settled(outcome) => {
                let snapshot = self
                    .release_foreground_job(&job_id)?
                    .unwrap_or(initial_snapshot);
                Ok(ForegroundOutcome::Settled { snapshot, outcome })
            }
            SettlementRaceResult::ImmediateBackground => {
                let snapshot = self.get_job(&job_id, None).unwrap_or(initial_snapshot);
                Ok(ForegroundOutcome::Backgrounded {
                    snapshot,
                    foreground_window_spent: false,
                })
            }
            SettlementRaceResult::ThresholdElapsed => {
                let promoted = self.promote_to_background(&job_id, true)?;
                Ok(ForegroundOutcome::Backgrounded {
                    snapshot: promoted,
                    foreground_window_spent: true,
                })
            }
            SettlementRaceResult::Cancelled => {
                let _outcome =
                    self.cancel_job(&job_id, Some("cancelled during foreground wait"), None)?;
                let snapshot = self
                    .get_job(&job_id, Some(&JobFilter::default().including_foreground()))
                    .unwrap_or(initial_snapshot);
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
        let now = self.now_unix_ms();
        let mut state = self.lock_state();
        let record = state
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?;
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
        let now = self.now_unix_ms();
        let mut state = self.lock_state();
        let should_remove = state
            .jobs
            .get(job_id)
            .is_some_and(|record| record.placement == JobPlacement::Foreground);
        if !should_remove {
            return Ok(state.jobs.get(job_id).map(|record| record.snapshot(now)));
        }
        if let Some(record) = state.jobs.remove(job_id) {
            let snap = record.snapshot(now);
            state.cursors.forget_job(&record.id, record.generation);
            self.bump_change_locked(&mut state);
            return Ok(Some(snap));
        }
        Ok(None)
    }

    /// Transition a queued running job into active execution (enforcing `max_running_jobs`).
    pub fn mark_job_running(&self, job_id: &JobId) -> Result<(), AsyncJobsError> {
        let mut state = self.lock_state();
        let is_queued = state
            .jobs
            .get(job_id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?
            .queued;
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
        if record.status != JobStatus::Running {
            return Err(AsyncJobsError::InvalidTransition(format!(
                "cannot mark `{job_id}` running from terminal state `{}`",
                record.status
            )));
        }
        record.queued = false;
        self.bump_change_locked(&mut state);
        Ok(())
    }

    /// Append a UTF-8 output chunk to `job_id`'s bounded ring buffer.
    pub fn append_output(&self, job_id: &JobId, chunk: &str) -> Result<(), AsyncJobsError> {
        let now = self.now_unix_ms();
        let mut state = self.lock_state();
        let record = state
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?;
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
        let sanitized = view.sanitize_and_bound(&self.inner.config.redactor);
        let mut state = self.lock_state();
        let record = state
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?;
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
                        && record_matches_optional_filter(record, filter)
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

    /// Look up a single job snapshot, optionally scoped by `filter`.
    pub fn get_job(&self, job_id: &JobId, filter: Option<&JobFilter>) -> Option<JobSnapshot> {
        let now = self.now_unix_ms();
        let state = self.lock_state();
        let record = state.jobs.get(job_id)?;
        if !record_matches_optional_filter(record, filter) {
            return None;
        }
        Some(record.snapshot(now))
    }

    /// List all jobs matching `filter` (running jobs oldest-first, then terminal jobs newest-first).
    pub fn list_jobs(&self, filter: Option<&JobFilter>) -> Vec<JobSnapshot> {
        let now = self.now_unix_ms();
        let state = self.lock_state();
        let mut snapshots: Vec<JobSnapshot> = state
            .jobs
            .values()
            .filter(|record| record_visible_for_listing(record, filter))
            .map(|record| record.snapshot(now))
            .collect();
        snapshots.sort_by(|left, right| {
            let left_running = left.status == JobStatus::Running;
            let right_running = right.status == JobStatus::Running;
            right_running.cmp(&left_running).then_with(|| {
                if left_running {
                    left.started_at_unix_ms.cmp(&right.started_at_unix_ms)
                } else {
                    right
                        .finished_at_unix_ms
                        .unwrap_or(right.started_at_unix_ms)
                        .cmp(&left.finished_at_unix_ms.unwrap_or(left.started_at_unix_ms))
                }
            })
        });
        snapshots
    }

    /// List running background jobs matching `filter` in oldest-first order.
    pub fn running_jobs(&self, filter: Option<&JobFilter>) -> Vec<JobSnapshot> {
        self.list_jobs(filter)
            .into_iter()
            .filter(|snap| snap.status == JobStatus::Running)
            .collect()
    }

    /// List terminal jobs whose results have not yet been marked consumed.
    pub fn undelivered_terminal_jobs(&self, filter: Option<&JobFilter>) -> Vec<JobSnapshot> {
        self.list_jobs(filter)
            .into_iter()
            .filter(|snap| snap.status.is_terminal() && !snap.result_consumed)
            .collect()
    }

    /// Mark terminal job results as consumed (by a `wait` snapshot or async delivery).
    pub fn mark_consumed(&self, job_ids: &[JobId]) -> usize {
        let now = self.now_unix_ms();
        let mut state = self.lock_state();
        let mut count = 0usize;
        for job_id in job_ids {
            if let Some(record) = state.jobs.get_mut(job_id) {
                if record.status.is_terminal() && record.consumed_at_unix_ms.is_none() {
                    record.consumed_at_unix_ms = Some(now);
                    count = count.saturating_add(1);
                }
            }
        }
        if count > 0 {
            self.bump_change_locked(&mut state);
        }
        count
    }

    /// Read paginated or tailed output lines from `job_id`'s bounded ring buffer.
    pub fn read_output_lines(
        &self,
        job_id: &JobId,
        from_line: u64,
        max_lines: usize,
        newest: bool,
        filter: Option<&JobFilter>,
    ) -> Result<OutputLinesPage, AsyncJobsError> {
        let state = self.lock_state();
        let record = state
            .jobs
            .get(job_id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?;
        if !record_matches_optional_filter(record, filter) {
            return Err(AsyncJobsError::NotFound(format!(
                "job `{job_id}` not found"
            )));
        }
        Ok(record.output.read_lines(from_line, max_lines, newest))
    }

    /// Read output buffer statistics for `job_id`.
    pub fn output_stats(
        &self,
        job_id: &JobId,
        filter: Option<&JobFilter>,
    ) -> Result<OutputBufferStats, AsyncJobsError> {
        let state = self.lock_state();
        let record = state
            .jobs
            .get(job_id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?;
        if !record_matches_optional_filter(record, filter) {
            return Err(AsyncJobsError::NotFound(format!(
                "job `{job_id}` not found"
            )));
        }
        Ok(record.output.stats())
    }

    /// Build a [`JobWidgetSnapshot`] for a single job.
    pub fn job_widget_snapshot(
        &self,
        job_id: &JobId,
        filter: Option<&JobFilter>,
    ) -> Option<JobWidgetSnapshot> {
        let now = self.now_unix_ms();
        let state = self.lock_state();
        let record = state.jobs.get(job_id)?;
        if !record_matches_optional_filter(record, filter) {
            return None;
        }
        Some(record.widget_snapshot(now, &self.inner.config.redactor))
    }

    /// Build [`JobWidgetSnapshot`] rows for every job matching `filter`.
    pub fn job_widget_snapshots(&self, filter: Option<&JobFilter>) -> Vec<JobWidgetSnapshot> {
        let now = self.now_unix_ms();
        let state = self.lock_state();
        state
            .jobs
            .values()
            .filter(|record| record_visible_for_listing(record, filter))
            .map(|record| record.widget_snapshot(now, &self.inner.config.redactor))
            .collect()
    }

    /// Build a TUI `JobLines` HUD snapshot for running jobs matching `filter`.
    pub fn job_lines_hud_snapshot(
        &self,
        filter: Option<&JobFilter>,
        max_shown: usize,
    ) -> JobLinesHudSnapshot {
        let snapshots = self.job_widget_snapshots(filter);
        project_job_lines_hud(&snapshots, max_shown)
    }

    /// Evict expired terminal jobs according to `retention_ms` and `consumed_eviction_ms`.
    pub fn evict_expired(&self) -> usize {
        let now = self.now_unix_ms();
        let mut state = self.lock_state();
        let removed_count = state.evict_expired_jobs(
            now,
            self.inner.config.retention_ms,
            self.inner.config.consumed_eviction_ms,
            self.inner.config.max_evicted_records,
        );
        if removed_count > 0 {
            self.bump_change_locked(&mut state);
        }
        removed_count
    }

    /// Look up an evicted job tombstone, optionally scoped by `filter`.
    pub fn get_evicted_job(
        &self,
        job_id: &JobId,
        filter: Option<&JobFilter>,
    ) -> Option<EvictedJobRecord> {
        let state = self.lock_state();
        state
            .evicted
            .iter()
            .rev()
            .find(|record| {
                record.id == *job_id
                    && filter.is_none_or(|scope| {
                        scope.matches(
                            record.session_id,
                            record.owner_id.as_ref(),
                            JobPlacement::Background,
                        )
                    })
            })
            .cloned()
    }

    /// List recently evicted jobs matching `filter`, most recently evicted first.
    pub fn evicted_jobs(&self, filter: Option<&JobFilter>) -> Vec<EvictedJobRecord> {
        let state = self.lock_state();
        state
            .evicted
            .iter()
            .rev()
            .filter(|record| {
                filter.is_none_or(|scope| {
                    scope.matches(
                        record.session_id,
                        record.owner_id.as_ref(),
                        JobPlacement::Background,
                    )
                })
            })
            .cloned()
            .collect()
    }

    /// Consume the one-time long-first-wait credit from any watched jobs that already spent their
    /// foreground auto-background window.
    pub(crate) fn take_foreground_window_credit(&self, job_ids: &[JobId]) -> bool {
        let mut state = self.lock_state();
        let mut took = false;
        for job_id in job_ids {
            if let Some(record) = state.jobs.get_mut(job_id) {
                if record.foreground_window_spent {
                    record.foreground_window_spent = false;
                    took = true;
                }
            }
        }
        took
    }

    /// Collect unseen output tail lines for `job_id` for `reader_id` and advance the reader cursor.
    pub(crate) fn collect_incremental_tail(
        &self,
        reader_id: &str,
        job_id: &JobId,
        max_lines: usize,
    ) -> Option<(JobGeneration, Vec<OutputLine>, OutputBufferStats)> {
        let mut state = self.lock_state();
        let (generation, page) = {
            let record = state.jobs.get(job_id)?;
            let generation = record.generation;
            let consumed = state.cursors.consumed(reader_id, job_id, generation);
            let next_line = consumed.saturating_add(1);
            let page = record.output.read_lines(next_line, max_lines, true);
            (generation, page)
        };
        if let Some(last) = page.lines.last() {
            state
                .cursors
                .advance(reader_id, job_id.clone(), generation, last.line_number);
        }
        Some((generation, page.lines, page.stats))
    }

    fn register_internal(
        &self,
        spec: JobSpec,
    ) -> Result<
        (
            JobSnapshot,
            JobCancellationToken,
            watch::Receiver<Option<JobOutcome>>,
        ),
        AsyncJobsError,
    > {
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
            state.used_auto_ids.insert(explicit_id.as_str().to_owned());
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

    fn spawn_worker<F, Fut>(
        &self,
        job_id: JobId,
        generation: JobGeneration,
        cancel_token: JobCancellationToken,
        work: F,
    ) where
        F: FnOnce(JobRunContext) -> Fut + Send + 'static,
        Fut: Future<Output = JobOutcome> + Send + 'static,
    {
        let manager = self.clone();
        let ctx = JobRunContext {
            manager: self.clone(),
            job_id: job_id.clone(),
            generation,
            cancel_token,
        };
        drop(tokio::spawn(async move {
            let outcome = work(ctx).await;
            let sanitized_outcome = match outcome {
                JobOutcome::Completed { summary, exit_code } => {
                    let cleaned = manager.inner.config.redactor.sanitize_and_redact(&summary);
                    let (bounded, _) = truncate_utf8_bytes(&cleaned, MAX_JOB_RESULT_BYTES);
                    JobOutcome::Completed {
                        summary: bounded,
                        exit_code,
                    }
                }
                JobOutcome::Failed { error, exit_code } => {
                    let cleaned = manager.inner.config.redactor.sanitize_and_redact(&error);
                    let (bounded, _) = truncate_utf8_bytes(&cleaned, MAX_JOB_ERROR_BYTES);
                    JobOutcome::Failed {
                        error: bounded,
                        exit_code,
                    }
                }
                JobOutcome::Cancelled { reason } => JobOutcome::Cancelled {
                    reason: reason.map(|text| {
                        let cleaned = manager.inner.config.redactor.sanitize_and_redact(&text);
                        truncate_utf8_bytes(&cleaned, MAX_JOB_ERROR_BYTES).0
                    }),
                },
            };
            let settled = manager.settle_job(&job_id, sanitized_outcome);
            drop(settled);
        }));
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
