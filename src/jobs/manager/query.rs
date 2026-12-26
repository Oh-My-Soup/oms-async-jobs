//! Read/query, HUD snapshot, eviction, and tail-cursor inspection methods for [`AsyncJobManager`].

use crate::{
    error::AsyncJobsError,
    ids::{JobGeneration, JobId},
    jobs::{
        AsyncJobManager, EvictedJobRecord, JobFilter, JobPlacement, JobSnapshot, JobStatus,
        manager::{record_matches_optional_filter, record_visible_for_listing},
    },
    ring_buffer::{OutputBufferStats, OutputLine, OutputLinesPage},
    widgets::{JobLinesHudSnapshot, JobWidgetSnapshot, project_job_lines_hud},
};

impl AsyncJobManager {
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

    /// Mark terminal job results matching `filter` as consumed (by a `wait` snapshot or async delivery).
    pub fn mark_consumed(&self, job_ids: &[JobId], filter: Option<&JobFilter>) -> usize {
        let now = self.now_unix_ms();
        let mut state = self.lock_state();
        let mut count = 0usize;
        for job_id in job_ids {
            if let Some(record) = state.jobs.get_mut(job_id) {
                if record.status.is_terminal()
                    && record.consumed_at_unix_ms.is_none()
                    && record_matches_optional_filter(record, filter)
                {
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

    /// Consume the one-time long-first-wait credit from any watched jobs matching `filter` that
    /// already spent their foreground auto-background window.
    pub(crate) fn take_foreground_window_credit(
        &self,
        job_ids: &[JobId],
        filter: Option<&JobFilter>,
    ) -> bool {
        let mut state = self.lock_state();
        let mut took = false;
        for job_id in job_ids {
            if let Some(record) = state.jobs.get_mut(job_id) {
                if record_matches_optional_filter(record, filter) && record.foreground_window_spent
                {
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
        filter: Option<&JobFilter>,
    ) -> Option<(JobGeneration, Vec<OutputLine>, OutputBufferStats)> {
        let mut state = self.lock_state();
        let (generation, page) = {
            let record = state.jobs.get(job_id)?;
            if !record_matches_optional_filter(record, filter) {
                return None;
            }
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
}
