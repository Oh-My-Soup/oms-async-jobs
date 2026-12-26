//! Internal state structures and configuration for [`crate::jobs::AsyncJobManager`].

use std::collections::{BTreeMap, VecDeque};

use oms_contracts::SessionId;
use tokio::sync::watch;

use crate::{
    error::AsyncJobsError,
    ids::{JobGeneration, JobId, JobOwnerId},
    jobs::{
        AutoBackgroundConfig, EvictedJobRecord, EvictionReason, JobCancellationSource, JobKind,
        JobOutcome, JobPlacement, JobSnapshot, JobStatus,
    },
    redaction::{SecretRedactor, truncate_utf8_bytes},
    ring_buffer::{BoundedOutputRingBuffer, RingBufferConfig, TailCursorTracker},
    widgets::{JobWidgetSnapshot, JobWidgetView, MAX_HUD_TEXT_BYTES},
};

/// Default maximum simultaneously running (non-queued) jobs.
pub const DEFAULT_MAX_RUNNING_JOBS: usize = 15;
/// Hard upper bound on configurable simultaneously running jobs (`CS-37`).
pub const MAX_CONFIGURED_RUNNING_JOBS: usize = 128;

/// Default maximum total retained job records (running + terminal).
pub const DEFAULT_MAX_RETAINED_JOBS: usize = 256;
/// Hard upper bound on configurable retained job records (`CS-37`).
pub const MAX_CONFIGURED_RETAINED_JOBS: usize = 1_024;

/// Default retention duration for unconsumed terminal jobs (5 minutes).
pub const DEFAULT_RETENTION_MS: u64 = 5 * 60 * 1_000;
/// Default retention grace period after a terminal job result has been consumed (30 seconds).
pub const DEFAULT_CONSUMED_EVICTION_MS: u64 = 30_000;

/// Default maximum tombstones retained in the evicted-job ring.
pub const DEFAULT_MAX_EVICTED_RECORDS: usize = 256;
/// Hard upper bound on configurable evicted-job tombstones (`CS-37`).
pub const MAX_CONFIGURED_EVICTED_RECORDS: usize = 1_024;

/// Maximum byte length stored for a job's label.
pub const MAX_JOB_LABEL_BYTES: usize = 4_096;
/// Maximum byte length stored for a job's intent line.
pub const MAX_JOB_INTENT_BYTES: usize = 240;
/// Maximum byte length stored for a job's result summary.
pub const MAX_JOB_RESULT_BYTES: usize = 64 * 1024;
/// Maximum byte length stored for a job's error summary.
pub const MAX_JOB_ERROR_BYTES: usize = 16 * 1024;

const MAX_AUTO_ID_ATTEMPTS: u64 = 10_000;

/// Configuration for [`crate::jobs::AsyncJobManager`].
#[derive(Debug, Clone)]
pub struct AsyncJobManagerConfig {
    /// Foreground auto-backgrounding threshold and timeout margin (default 60s).
    pub auto_background: AutoBackgroundConfig,
    /// Maximum concurrently running (non-queued) jobs (`CS-37`).
    pub max_running_jobs: usize,
    /// Maximum retained live + terminal job rows (`CS-37`).
    pub max_retained_jobs: usize,
    /// Retention window for unconsumed terminal jobs (ms).
    pub retention_ms: u64,
    /// Grace window for already-consumed terminal jobs (ms).
    pub consumed_eviction_ms: u64,
    /// Maximum evicted job tombstones remembered (`CS-37`).
    pub max_evicted_records: usize,
    /// Per-job bounded output ring buffer configuration (`CS-37`).
    pub ring_buffer: RingBufferConfig,
    /// Secret redactor applied to labels, outputs, summaries, and widgets (`CS-54`, `CS-55`).
    pub redactor: SecretRedactor,
}

impl Default for AsyncJobManagerConfig {
    fn default() -> Self {
        Self {
            auto_background: AutoBackgroundConfig::default(),
            max_running_jobs: DEFAULT_MAX_RUNNING_JOBS,
            max_retained_jobs: DEFAULT_MAX_RETAINED_JOBS,
            retention_ms: DEFAULT_RETENTION_MS,
            consumed_eviction_ms: DEFAULT_CONSUMED_EVICTION_MS,
            max_evicted_records: DEFAULT_MAX_EVICTED_RECORDS,
            ring_buffer: RingBufferConfig::default(),
            redactor: SecretRedactor::new(),
        }
    }
}

impl AsyncJobManagerConfig {
    /// Validate all configuration limits fail-closed (`CS-34`, `CS-37`).
    pub fn validate(&self) -> Result<(), AsyncJobsError> {
        let _auto = self.auto_background.validate()?;
        let _ring = self.ring_buffer.validate()?;
        if self.max_running_jobs == 0 || self.max_running_jobs > MAX_CONFIGURED_RUNNING_JOBS {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "max_running_jobs {} must be in 1..={MAX_CONFIGURED_RUNNING_JOBS}",
                self.max_running_jobs
            )));
        }
        if self.max_retained_jobs < self.max_running_jobs
            || self.max_retained_jobs > MAX_CONFIGURED_RETAINED_JOBS
        {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "max_retained_jobs {} must be in {}..={MAX_CONFIGURED_RETAINED_JOBS}",
                self.max_retained_jobs, self.max_running_jobs
            )));
        }
        if self.max_evicted_records == 0
            || self.max_evicted_records > MAX_CONFIGURED_EVICTED_RECORDS
        {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "max_evicted_records {} must be in 1..={MAX_CONFIGURED_EVICTED_RECORDS}",
                self.max_evicted_records
            )));
        }
        Ok(())
    }
}

pub(super) type SettlementPayload = (JobOutcome, JobSnapshot);
pub(super) type SettlementReceiver = watch::Receiver<Option<SettlementPayload>>;

pub(super) struct ManagedJobRecord {
    pub(super) id: JobId,
    pub(super) generation: JobGeneration,
    pub(super) session_id: SessionId,
    pub(super) owner_id: Option<JobOwnerId>,
    pub(super) kind: JobKind,
    pub(super) status: JobStatus,
    pub(super) placement: JobPlacement,
    pub(super) label: String,
    pub(super) intent: Option<String>,
    pub(super) started_at_unix_ms: u64,
    pub(super) deadline_unix_ms: Option<u64>,
    pub(super) finished_at_unix_ms: Option<u64>,
    pub(super) consumed_at_unix_ms: Option<u64>,
    pub(super) holds_run: bool,
    pub(super) queued: bool,
    pub(super) foreground_window_spent: bool,
    pub(super) exit_code: Option<i32>,
    pub(super) result_summary: Option<String>,
    pub(super) error_summary: Option<String>,
    pub(super) cancel_reason: Option<String>,
    pub(super) output: BoundedOutputRingBuffer,
    pub(super) widget: Option<JobWidgetView>,
    pub(super) cancel_source: JobCancellationSource,
    pub(super) settlement_tx: watch::Sender<Option<SettlementPayload>>,
}

impl ManagedJobRecord {
    pub(super) fn elapsed_ms(&self, now_unix_ms: u64) -> u64 {
        let end = self.finished_at_unix_ms.unwrap_or(now_unix_ms);
        end.saturating_sub(self.started_at_unix_ms)
    }

    pub(super) fn display_name(&self) -> String {
        let source = self.intent.as_deref().unwrap_or(self.label.as_str());
        let first_line = source.lines().next().unwrap_or(source).trim();
        truncate_utf8_bytes(first_line, MAX_HUD_TEXT_BYTES).0
    }

    pub(super) fn snapshot(&self, now_unix_ms: u64) -> JobSnapshot {
        let stats = self.output.stats();
        JobSnapshot {
            id: self.id.clone(),
            generation: self.generation,
            session_id: self.session_id,
            owner_id: self.owner_id.clone(),
            kind: self.kind,
            status: self.status,
            placement: self.placement,
            label: self.label.clone(),
            intent: self.intent.clone(),
            started_at_unix_ms: self.started_at_unix_ms,
            deadline_unix_ms: self.deadline_unix_ms,
            finished_at_unix_ms: self.finished_at_unix_ms,
            elapsed_ms: self.elapsed_ms(now_unix_ms),
            holds_run: self.holds_run,
            queued: self.queued,
            result_consumed: self.consumed_at_unix_ms.is_some(),
            exit_code: self.exit_code,
            result_summary: self.result_summary.clone(),
            error_summary: self.error_summary.clone(),
            cancel_reason: self.cancel_reason.clone(),
            output_lines: stats.total_lines,
            output_bytes: stats.total_bytes_received,
        }
    }

    pub(super) fn widget_snapshot(
        &self,
        now_unix_ms: u64,
        redactor: &SecretRedactor,
    ) -> JobWidgetSnapshot {
        let stats = self.output.stats();
        let glance_opt = self
            .widget
            .as_ref()
            .and_then(JobWidgetView::glance_text)
            .filter(|text| !text.is_empty());

        let tail = if self.queued && self.status == JobStatus::Running {
            "queued".to_owned()
        } else if let Some(glance) = glance_opt {
            glance
        } else if let Some(line) = self.output.latest_non_blank_line(redactor) {
            truncate_utf8_bytes(&line, MAX_HUD_TEXT_BYTES).0
        } else if let Some(summary) = self
            .error_summary
            .as_deref()
            .or(self.result_summary.as_deref())
            .or(self.cancel_reason.as_deref())
        {
            truncate_utf8_bytes(
                summary.lines().next().unwrap_or(summary),
                MAX_HUD_TEXT_BYTES,
            )
            .0
        } else {
            String::new()
        };

        JobWidgetSnapshot {
            job_id: self.id.clone(),
            generation: self.generation,
            kind: self.kind,
            status: self.status,
            display_name: self.display_name(),
            label: self.label.clone(),
            tail,
            started_at_unix_ms: self.started_at_unix_ms,
            finished_at_unix_ms: self.finished_at_unix_ms,
            elapsed_ms: self.elapsed_ms(now_unix_ms),
            queued: self.queued,
            holds_run: self.holds_run,
            output_lines: stats.total_lines,
            output_bytes: stats.total_bytes_received,
            widget: self.widget.clone(),
        }
    }

    pub(super) fn to_evicted_record(
        &self,
        now_unix_ms: u64,
        reason: EvictionReason,
    ) -> EvictedJobRecord {
        EvictedJobRecord {
            id: self.id.clone(),
            generation: self.generation,
            session_id: self.session_id,
            owner_id: self.owner_id.clone(),
            kind: self.kind,
            label: self.label.clone(),
            status: self.status,
            finished_at_unix_ms: self.finished_at_unix_ms,
            evicted_at_unix_ms: now_unix_ms,
            result_consumed: self.consumed_at_unix_ms.is_some(),
            reason,
        }
    }

    pub(super) fn apply_settlement(
        &mut self,
        outcome: JobOutcome,
        now_unix_ms: u64,
        redactor: &SecretRedactor,
    ) -> Result<JobSnapshot, AsyncJobsError> {
        if self.status.is_terminal() {
            return Err(AsyncJobsError::InvalidTransition(format!(
                "job `{}` is already terminal (`{}`)",
                self.id, self.status
            )));
        }
        Ok(self.commit_settlement(outcome, now_unix_ms, redactor))
    }

    pub(super) fn commit_settlement(
        &mut self,
        outcome: JobOutcome,
        now_unix_ms: u64,
        redactor: &SecretRedactor,
    ) -> JobSnapshot {
        self.queued = false;
        self.finished_at_unix_ms = Some(now_unix_ms);
        self.output.finish(now_unix_ms, redactor);
        match &outcome {
            JobOutcome::Completed { summary, exit_code } => {
                self.status = JobStatus::Completed;
                self.exit_code = *exit_code;
                self.result_summary = Some(summary.clone());
            }
            JobOutcome::Failed { error, exit_code } => {
                self.status = JobStatus::Failed;
                self.exit_code = *exit_code;
                self.error_summary = Some(error.clone());
            }
            JobOutcome::Cancelled { reason } => {
                self.status = JobStatus::Cancelled;
                self.cancel_reason.clone_from(reason);
                self.cancel_source.cancel(reason.clone());
            }
        }
        let snapshot = self.snapshot(now_unix_ms);
        let _previous = self
            .settlement_tx
            .send_replace(Some((outcome, snapshot.clone())));
        snapshot
    }

    pub(super) fn apply_cancel(
        &mut self,
        redacted_reason: Option<String>,
        now_unix_ms: u64,
        redactor: &SecretRedactor,
    ) {
        self.status = JobStatus::Cancelled;
        self.queued = false;
        self.finished_at_unix_ms = Some(now_unix_ms);
        self.cancel_reason.clone_from(&redacted_reason);
        self.output.finish(now_unix_ms, redactor);
        self.cancel_source.cancel(redacted_reason.clone());
        let outcome = JobOutcome::Cancelled {
            reason: redacted_reason,
        };
        let snapshot = self.snapshot(now_unix_ms);
        let _previous = self.settlement_tx.send_replace(Some((outcome, snapshot)));
    }
}

pub(super) struct ManagerState {
    pub(super) jobs: BTreeMap<JobId, ManagedJobRecord>,
    pub(super) evicted: VecDeque<EvictedJobRecord>,
    pub(super) evicted_id_counts: BTreeMap<JobId, usize>,
    pub(super) cursors: TailCursorTracker,
    pub(super) next_generation: JobGeneration,
    pub(super) change_seq: u64,
}

impl ManagerState {
    pub(super) fn running_active_count(&self) -> usize {
        self.jobs
            .values()
            .filter(|record| record.status == JobStatus::Running && !record.queued)
            .count()
    }

    pub(super) fn allocate_auto_id(&self, base_slug: &str) -> Result<JobId, AsyncJobsError> {
        let base = if base_slug.is_empty() {
            "job"
        } else {
            base_slug
        };
        let base_id = JobId::new(base)?;
        if !self.is_id_occupied(&base_id) {
            return Ok(base_id);
        }
        for suffix in 2..=MAX_AUTO_ID_ATTEMPTS {
            let candidate = JobId::new(format!("{base}-{suffix}"))?;
            if !self.is_id_occupied(&candidate) {
                return Ok(candidate);
            }
        }
        Err(AsyncJobsError::CapacityExceeded(format!(
            "exhausted automatic job id disambiguation for `{base}`"
        )))
    }

    fn is_id_occupied(&self, job_id: &JobId) -> bool {
        self.jobs.contains_key(job_id) || self.evicted_id_counts.contains_key(job_id)
    }

    pub(super) fn record_evicted(&mut self, record: EvictedJobRecord, max_evicted: usize) {
        self.cursors.forget_job(&record.id, record.generation);
        while self.evicted.len() >= max_evicted {
            if let Some(dropped) = self.evicted.pop_front() {
                decrement_evicted_id_count(&mut self.evicted_id_counts, &dropped.id);
            }
        }
        let count = self.evicted_id_counts.entry(record.id.clone()).or_insert(0);
        *count = count.saturating_add(1);
        self.evicted.push_back(record);
    }

    pub(super) fn evict_expired_jobs(
        &mut self,
        now_unix_ms: u64,
        retention_ms: u64,
        consumed_ms: u64,
        max_evicted: usize,
    ) -> usize {
        let expired_ids: Vec<JobId> = self
            .jobs
            .values()
            .filter(|record| {
                if record.placement != JobPlacement::Background || !record.status.is_terminal() {
                    return false;
                }
                if let Some(consumed_at) = record.consumed_at_unix_ms {
                    return now_unix_ms.saturating_sub(consumed_at) >= consumed_ms;
                }
                let finished_at = record
                    .finished_at_unix_ms
                    .unwrap_or(record.started_at_unix_ms);
                now_unix_ms.saturating_sub(finished_at) >= retention_ms
            })
            .map(|record| record.id.clone())
            .collect();

        let mut removed_count = 0usize;
        for job_id in expired_ids {
            if let Some(record) = self.jobs.remove(&job_id) {
                self.record_evicted(
                    record.to_evicted_record(now_unix_ms, EvictionReason::Expired),
                    max_evicted,
                );
                removed_count = removed_count.saturating_add(1);
            }
        }
        removed_count
    }

    pub(super) fn evict_one_oldest_terminal(
        &mut self,
        now_unix_ms: u64,
        max_evicted: usize,
    ) -> bool {
        let candidate_id = self
            .jobs
            .values()
            .filter(|record| {
                record.placement == JobPlacement::Background && record.status.is_terminal()
            })
            .min_by_key(|record| {
                (
                    record.consumed_at_unix_ms.is_none(),
                    record
                        .finished_at_unix_ms
                        .unwrap_or(record.started_at_unix_ms),
                    record.generation.as_u64(),
                )
            })
            .map(|record| record.id.clone());

        if let Some(job_id) = candidate_id {
            if let Some(removed) = self.jobs.remove(&job_id) {
                self.record_evicted(
                    removed.to_evicted_record(now_unix_ms, EvictionReason::Capacity),
                    max_evicted,
                );
                return true;
            }
        }
        false
    }
}

fn decrement_evicted_id_count(counts: &mut BTreeMap<JobId, usize>, job_id: &JobId) {
    let should_remove = match counts.get_mut(job_id) {
        Some(count) => {
            *count = count.saturating_sub(1);
            *count == 0
        }
        None => false,
    };
    if should_remove {
        counts.remove(job_id);
    }
}
