//! Unified `wait` tool (`oms_sdk::Tool`) with progressive idle backoff ladder and bounded
//! max-wait timeout (RFC-0001 §4.3–§4.4).

mod render;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Mutex, PoisonError},
    time::Duration,
};

use async_trait::async_trait;
use oms_contracts::{
    ApprovalSeverity, CapabilitySpec, ContentBlock, MountMode, SchedulingClass, SessionId,
    SpeculationClass, ToolDescriptor, ToolInvocation, ToolOutput,
};
use oms_sdk::{SdkError, Tool, ToolExecutionContext};
use serde::{Deserialize, Serialize};
use serde_json::json;

use self::render::render_wait_summary;
pub use self::render::wait_input_schema_json;
use crate::{
    error::AsyncJobsError,
    ids::{JobId, JobOwnerId},
    jobs::{AsyncJobManager, EvictedJobRecord, JobFilter, JobStatus},
    ring_buffer::OutputLine,
    widgets::JobWidgetSnapshot,
};

/// Canonical OMS tool identifier for [`WaitTool`].
pub const WAIT_TOOL_ID: &str = "wait";

/// Default progressive idle backoff ladder steps in milliseconds (`5s -> 15s -> 60s -> 4m`).
pub const DEFAULT_IDLE_LADDER_STEPS_MS: &[u64] = &[5_000, 15_000, 60_000, 240_000];
/// Default gap between idle waits after which the ladder resets to step 0 (60 seconds).
pub const DEFAULT_LADDER_RESET_MS: u64 = 60_000;
/// Hard maximum wait duration allowed by [`WaitTool`] (30 minutes, `CS-37`).
pub const MAX_WAIT_TIMEOUT_MS: u64 = 30 * 60 * 1_000;
/// Maximum number of explicit `job_ids` accepted in a single `wait` invocation (`CS-37`).
pub const MAX_WAIT_JOB_IDS: usize = 64;
/// Maximum incremental output tail lines included per job on an elapsed wait tick (`CS-37`).
pub const DEFAULT_TAIL_LINES_PER_JOB: usize = 11;
/// Default coalescing window (ms) to gather near-simultaneous finishes after a first job settles.
pub const DEFAULT_SETTLE_COALESCE_MS: u64 = 100;
/// Maximum per-session idle streak records retained (`CS-37`).
const MAX_TRACKED_IDLE_STREAKS: usize = 256;

/// Waiting semantics when multiple jobs are watched.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitMode {
    /// Wake as soon as any watched job reaches a terminal state.
    #[default]
    Any,
    /// Wait until every watched job reaches a terminal state (or the wait window elapses).
    All,
}

/// Configuration for the progressive idle backoff ladder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitIdleLadderConfig {
    /// Strictly positive, monotonically non-decreasing idle wait windows (ms).
    pub steps_ms: Vec<u64>,
    /// Idle gap (ms) after which consecutive-idle escalation resets back to step 0.
    pub reset_after_gap_ms: u64,
    /// Hard upper bound (ms) enforced on every wait window (`CS-37`).
    pub hard_max_wait_ms: u64,
}

impl Default for WaitIdleLadderConfig {
    fn default() -> Self {
        Self {
            steps_ms: DEFAULT_IDLE_LADDER_STEPS_MS.to_vec(),
            reset_after_gap_ms: DEFAULT_LADDER_RESET_MS,
            hard_max_wait_ms: MAX_WAIT_TIMEOUT_MS,
        }
    }
}

impl WaitIdleLadderConfig {
    /// Validate ladder step bounds fail-closed (`CS-34`, `CS-37`).
    pub fn validate(&self) -> Result<(), AsyncJobsError> {
        if self.steps_ms.is_empty() || self.steps_ms.len() > 16 {
            return Err(AsyncJobsError::InvalidArgument(
                "wait idle ladder steps_ms must contain between 1 and 16 entries".to_owned(),
            ));
        }
        if self.hard_max_wait_ms == 0 || self.hard_max_wait_ms > MAX_WAIT_TIMEOUT_MS {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "hard_max_wait_ms {} must be in 1..={MAX_WAIT_TIMEOUT_MS}",
                self.hard_max_wait_ms
            )));
        }
        let mut previous = 0u64;
        for &step in &self.steps_ms {
            if step == 0 || step > self.hard_max_wait_ms {
                return Err(AsyncJobsError::InvalidArgument(format!(
                    "ladder step {step}ms must be in 1..={}ms",
                    self.hard_max_wait_ms
                )));
            }
            if step < previous {
                return Err(AsyncJobsError::InvalidArgument(format!(
                    "ladder steps must be monotonically non-decreasing ({step} < {previous})"
                )));
            }
            previous = step;
        }
        Ok(())
    }

    /// Return the window (ms) for zero-based `step_index`, clamping to the top step.
    pub fn window_for_step(&self, step_index: usize) -> u64 {
        let clamped_idx = step_index.min(self.steps_ms.len().saturating_sub(1));
        self.steps_ms
            .get(clamped_idx)
            .copied()
            .unwrap_or(self.hard_max_wait_ms)
            .min(self.hard_max_wait_ms)
    }
}

/// Configuration for [`WaitTool`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitToolConfig {
    /// Progressive idle backoff ladder configuration.
    pub ladder: WaitIdleLadderConfig,
    /// Optional fixed owner scope enforced on all `wait` calls from this tool instance.
    pub owner_id: Option<JobOwnerId>,
    /// Short settle-coalescing window (ms) after a first completion when other watched jobs still run.
    pub settle_coalesce_ms: u64,
    /// Maximum incremental tail lines emitted per running job on idle timeout.
    pub tail_lines_per_job: usize,
}

impl Default for WaitToolConfig {
    fn default() -> Self {
        Self {
            ladder: WaitIdleLadderConfig::default(),
            owner_id: None,
            settle_coalesce_ms: DEFAULT_SETTLE_COALESCE_MS,
            tail_lines_per_job: DEFAULT_TAIL_LINES_PER_JOB,
        }
    }
}

impl WaitToolConfig {
    /// Validate configuration fail-closed (`CS-34`, `CS-37`).
    pub fn validate(&self) -> Result<(), AsyncJobsError> {
        self.ladder.validate()?;
        if self.settle_coalesce_ms > 10_000 {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "settle_coalesce_ms {} exceeds max 10000",
                self.settle_coalesce_ms
            )));
        }
        if self.tail_lines_per_job > 100 {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "tail_lines_per_job {} exceeds max 100",
                self.tail_lines_per_job
            )));
        }
        Ok(())
    }
}

/// Strict JSON input accepted by [`WaitTool`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WaitInput {
    /// Optional explicit job IDs to wait on; omit to wait on any active job in the session.
    #[serde(default)]
    pub job_ids: Option<Vec<JobId>>,
    /// Wait for `any` (default) or `all` targeted jobs to settle.
    #[serde(default)]
    pub mode: WaitMode,
    /// Optional bounded maximum wait duration (ms) for this invocation.
    #[serde(default)]
    pub max_wait_ms: Option<u64>,
    /// Whether to include newly produced output tail lines when reporting running jobs.
    #[serde(default = "default_true")]
    pub include_output_tail: bool,
}

const fn default_true() -> bool {
    true
}

/// Why a [`WaitTool`] invocation returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitOutcome {
    /// One or more watched jobs reached a terminal state.
    Settled,
    /// The idle ladder window or caller `max_wait_ms` elapsed while watched jobs remain running.
    IdleTimeout,
    /// No active or undelivered jobs were found to wait on.
    NothingToWaitFor,
}

/// Incremental unseen output tail collected for one running job on an elapsed wait tick.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobElapsedTail {
    pub job_id: JobId,
    pub lines: Vec<OutputLine>,
    pub has_partial_line: bool,
    pub binary_omitted: bool,
}

/// Structured JSON payload stored in [`ToolOutput::details_json`] by [`WaitTool`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WaitToolDetails {
    pub outcome: WaitOutcome,
    pub mode: WaitMode,
    pub ladder_step: usize,
    pub waited_ms: u64,
    pub applied_window_ms: u64,
    pub next_window_ms: u64,
    pub settled_job_ids: Vec<JobId>,
    pub still_running_job_ids: Vec<JobId>,
    pub jobs: Vec<JobWidgetSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tails: Vec<JobElapsedTail>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evicted: Vec<EvictedJobRecord>,
}

#[derive(Debug, Clone, Copy, Default)]
struct IdleStreakState {
    step_index: usize,
    last_idle_ended_unix_ms: u64,
    cumulative_idle_wait_ms: u64,
    consecutive_idle_waits: u32,
}

/// Unified Slot 3 `wait` tool (`oms_sdk::Tool`) over an [`AsyncJobManager`].
#[derive(Debug)]
pub struct WaitTool {
    manager: AsyncJobManager,
    config: WaitToolConfig,
    streaks: Mutex<BTreeMap<SessionId, IdleStreakState>>,
}

impl WaitTool {
    /// Construct a [`WaitTool`] backed by `manager` and validated `config`.
    pub fn new(manager: AsyncJobManager, config: WaitToolConfig) -> Result<Self, AsyncJobsError> {
        config.validate()?;
        Ok(Self {
            manager,
            config,
            streaks: Mutex::new(BTreeMap::new()),
        })
    }

    /// Borrow the underlying [`AsyncJobManager`].
    pub const fn manager(&self) -> &AsyncJobManager {
        &self.manager
    }

    /// Borrow the active [`WaitToolConfig`].
    pub const fn config(&self) -> &WaitToolConfig {
        &self.config
    }

    /// Inspect the current progressive ladder step index for `session_id`.
    pub fn current_ladder_step(&self, session_id: SessionId) -> usize {
        let now = self.manager.now_unix_ms();
        let guard = self.streaks.lock().unwrap_or_else(PoisonError::into_inner);
        guard.get(&session_id).map_or(0, |streak| {
            if now.saturating_sub(streak.last_idle_ended_unix_ms)
                >= self.config.ladder.reset_after_gap_ms
            {
                0
            } else {
                streak.step_index
            }
        })
    }

    fn filter_for(&self, session_id: SessionId) -> JobFilter {
        match &self.config.owner_id {
            Some(owner) => JobFilter::for_session_and_owner(session_id, Some(owner.clone())),
            None => JobFilter::for_session(session_id),
        }
    }

    fn reset_streak(&self, session_id: SessionId) {
        let mut guard = self.streaks.lock().unwrap_or_else(PoisonError::into_inner);
        guard.remove(&session_id);
    }

    fn resolve_window(
        &self,
        session_id: SessionId,
        watched_ids: &[JobId],
        filter: &JobFilter,
        requested_max_wait_ms: Option<u64>,
        now_unix_ms: u64,
    ) -> (usize, u64) {
        let took_foreground_credit = self
            .manager
            .take_foreground_window_credit(watched_ids, Some(filter));
        let base_step = {
            let mut guard = self.streaks.lock().unwrap_or_else(PoisonError::into_inner);
            match guard.get(&session_id).copied() {
                Some(streak)
                    if now_unix_ms.saturating_sub(streak.last_idle_ended_unix_ms)
                        < self.config.ladder.reset_after_gap_ms =>
                {
                    streak.step_index
                }
                Some(_) => {
                    guard.remove(&session_id);
                    0
                }
                None => 0,
            }
        };

        let effective_step =
            if took_foreground_credit && base_step == 0 && self.config.ladder.steps_ms.len() > 1 {
                1
            } else {
                base_step
            };
        let ladder_ms = self.config.ladder.window_for_step(effective_step);
        let bounded_ms = requested_max_wait_ms
            .map_or(ladder_ms, |limit| ladder_ms.min(limit))
            .min(self.config.ladder.hard_max_wait_ms);
        (effective_step, bounded_ms)
    }

    fn record_idle_elapsed(
        &self,
        session_id: SessionId,
        applied_step: usize,
        waited_ms: u64,
        ended_unix_ms: u64,
    ) -> (usize, u64) {
        let max_step = self.config.ladder.steps_ms.len().saturating_sub(1);
        let next_step = applied_step.saturating_add(1).min(max_step);
        let mut guard = self.streaks.lock().unwrap_or_else(PoisonError::into_inner);
        if !guard.contains_key(&session_id) && guard.len() >= MAX_TRACKED_IDLE_STREAKS {
            if let Some(oldest_key) = guard.keys().next().copied() {
                guard.remove(&oldest_key);
            }
        }
        let previous = guard.get(&session_id).copied().unwrap_or_default();
        guard.insert(
            session_id,
            IdleStreakState {
                step_index: next_step,
                last_idle_ended_unix_ms: ended_unix_ms,
                cumulative_idle_wait_ms: previous.cumulative_idle_wait_ms.saturating_add(waited_ms),
                consecutive_idle_waits: previous.consecutive_idle_waits.saturating_add(1),
            },
        );
        (next_step, self.config.ladder.window_for_step(next_step))
    }

    fn parse_and_validate_input(&self, raw: serde_json::Value) -> Result<WaitInput, SdkError> {
        let normalized = if raw.is_null() { json!({}) } else { raw };
        let input: WaitInput = serde_json::from_value(normalized).map_err(|error| {
            SdkError::InvalidArgument(format!("invalid wait arguments: {error}"))
        })?;
        if let Some(ids) = &input.job_ids {
            if ids.is_empty() {
                return Err(SdkError::InvalidArgument(
                    "job_ids must not be empty when provided; omit job_ids to wait on any active job"
                        .to_owned(),
                ));
            }
            if ids.len() > MAX_WAIT_JOB_IDS {
                return Err(SdkError::InvalidArgument(format!(
                    "job_ids length {} exceeds max {MAX_WAIT_JOB_IDS}",
                    ids.len()
                )));
            }
        }
        if let Some(max_wait_ms) = input.max_wait_ms {
            if max_wait_ms == 0 || max_wait_ms > self.config.ladder.hard_max_wait_ms {
                return Err(SdkError::InvalidArgument(format!(
                    "max_wait_ms {max_wait_ms} must be in 1..={}",
                    self.config.ladder.hard_max_wait_ms
                )));
            }
        }
        Ok(input)
    }
}

#[async_trait]
impl Tool for WaitTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            tool_id: WAIT_TOOL_ID.to_owned(),
            description: "Wait for specific async background jobs or any active job in the session with progressive idle backoff and bounded timeout.".to_owned(),
            input_schema_json: wait_input_schema_json(),
            scheduling_class: SchedulingClass::Write,
            conflict_footprint: None,
            approval_severity: ApprovalSeverity::Low,
            speculation_class: SpeculationClass::None,
            mount_mode: MountMode::TopLevel,
            required_capabilities: vec![CapabilitySpec::SessionRead {
                session_scope: None,
            }],
        }
    }

    fn invocation_capabilities(
        &self,
        _arguments: &serde_json::Value,
    ) -> Result<Vec<CapabilitySpec>, SdkError> {
        Ok(self.descriptor().required_capabilities)
    }

    async fn execute(
        &self,
        invocation: ToolInvocation,
        mut ctx: ToolExecutionContext,
    ) -> Result<ToolOutput, SdkError> {
        authorize_session_read(&invocation)?;

        if ctx.earlier_settled.is_settled() == Some(false) {
            ctx.earlier_settled.wait().await?;
        }
        if ctx.cancel.is_cancelled() {
            return Err(SdkError::Cancelled(
                "wait cancelled before start".to_owned(),
            ));
        }

        let input = self.parse_and_validate_input(invocation.arguments_json)?;
        let filter = self.filter_for(invocation.session_id);
        let started_unix_ms = self.manager.now_unix_ms();

        let (watched_ids, evicted_matches) = if let Some(requested) = &input.job_ids {
            let mut deduped = Vec::new();
            let mut seen = BTreeSet::new();
            for job_id in requested {
                if seen.insert(job_id.clone()) {
                    deduped.push(job_id.clone());
                }
            }
            let mut live = Vec::new();
            let mut evicted = Vec::new();
            let mut missing = Vec::new();
            for job_id in deduped {
                if self.manager.get_job(&job_id, Some(&filter)).is_some() {
                    live.push(job_id);
                } else if let Some(tombstone) = self.manager.get_evicted_job(&job_id, Some(&filter))
                {
                    evicted.push(tombstone);
                } else {
                    missing.push(job_id);
                }
            }
            if !missing.is_empty() {
                let missing_list = missing
                    .iter()
                    .map(JobId::as_str)
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(SdkError::NotFound(format!(
                    "requested job_id(s) not found in this session scope: {missing_list}"
                )));
            }
            if live.is_empty() {
                self.reset_streak(invocation.session_id);
                let details = WaitToolDetails {
                    outcome: WaitOutcome::NothingToWaitFor,
                    mode: input.mode,
                    ladder_step: 0,
                    waited_ms: 0,
                    applied_window_ms: 0,
                    next_window_ms: self.config.ladder.window_for_step(0),
                    settled_job_ids: Vec::new(),
                    still_running_job_ids: Vec::new(),
                    jobs: Vec::new(),
                    tails: Vec::new(),
                    evicted: evicted.clone(),
                };
                let text = render_wait_summary(&details);
                return build_wait_output(&details, text);
            }
            (live, evicted)
        } else {
            // Immediately surface undelivered terminal jobs for `WaitMode::Any`, or for
            // `WaitMode::All` when no active jobs remain running in this session scope.
            let undelivered = self.manager.undelivered_terminal_jobs(Some(&filter));
            let running = self.manager.running_jobs(Some(&filter));
            if !undelivered.is_empty() && (input.mode == WaitMode::Any || running.is_empty()) {
                let settled_ids: Vec<JobId> =
                    undelivered.iter().map(|snap| snap.id.clone()).collect();
                let _consumed = self.manager.mark_consumed(&settled_ids, Some(&filter));
                self.reset_streak(invocation.session_id);
                let still_running_ids: Vec<JobId> =
                    running.iter().map(|snap| snap.id.clone()).collect();
                let mut widget_snaps = Vec::new();
                let mut evicted = Vec::new();
                let mut evicted_seen = BTreeSet::new();
                for job_id in settled_ids.iter().chain(still_running_ids.iter()) {
                    if let Some(snap) = self.manager.job_widget_snapshot(job_id, Some(&filter)) {
                        widget_snaps.push(snap);
                    } else if let Some(tombstone) =
                        self.manager.get_evicted_job(job_id, Some(&filter))
                    {
                        if evicted_seen.insert(tombstone.id.clone()) {
                            evicted.push(tombstone);
                        }
                    }
                }
                let details = WaitToolDetails {
                    outcome: WaitOutcome::Settled,
                    mode: input.mode,
                    ladder_step: 0,
                    waited_ms: 0,
                    applied_window_ms: 0,
                    next_window_ms: self.config.ladder.window_for_step(0),
                    settled_job_ids: settled_ids,
                    still_running_job_ids: still_running_ids,
                    jobs: widget_snaps,
                    tails: Vec::new(),
                    evicted,
                };
                let text = render_wait_summary(&details);
                return build_wait_output(&details, text);
            }

            if running.is_empty() {
                self.reset_streak(invocation.session_id);
                let evicted: Vec<EvictedJobRecord> = self
                    .manager
                    .evicted_jobs(Some(&filter))
                    .into_iter()
                    .take(3)
                    .collect();
                let details = WaitToolDetails {
                    outcome: WaitOutcome::NothingToWaitFor,
                    mode: input.mode,
                    ladder_step: 0,
                    waited_ms: 0,
                    applied_window_ms: 0,
                    next_window_ms: self.config.ladder.window_for_step(0),
                    settled_job_ids: Vec::new(),
                    still_running_job_ids: Vec::new(),
                    jobs: Vec::new(),
                    tails: Vec::new(),
                    evicted,
                };
                let text = render_wait_summary(&details);
                return build_wait_output(&details, text);
            }

            let mut watched = Vec::with_capacity(undelivered.len().saturating_add(running.len()));
            let mut seen = BTreeSet::new();
            if input.mode == WaitMode::All {
                for snap in undelivered {
                    if seen.insert(snap.id.clone()) {
                        watched.push(snap.id);
                    }
                }
            }
            for snap in running {
                if seen.insert(snap.id.clone()) {
                    watched.push(snap.id);
                }
            }
            (watched, Vec::new())
        };

        // Subscribe BEFORE checking completion so no concurrent settlement can be missed.
        let mut changes_rx = self.manager.subscribe_changes();

        if is_wait_satisfied(&self.manager, &watched_ids, &filter, input.mode) {
            return self.finish_settled(SettledReportArgs {
                session_id: invocation.session_id,
                watched_ids: &watched_ids,
                filter: &filter,
                mode: input.mode,
                waited_ms: 0,
                applied_window_ms: 0,
                evicted: evicted_matches,
            });
        }

        let (applied_step, applied_window_ms) = self.resolve_window(
            invocation.session_id,
            &watched_ids,
            &filter,
            input.max_wait_ms,
            started_unix_ms,
        );

        let wait_started = tokio::time::Instant::now();
        let deadline = tokio::time::sleep(Duration::from_millis(applied_window_ms));
        tokio::pin!(deadline);
        let mut progress_enabled = true;

        let settled_before_deadline = loop {
            tokio::select! {
                biased;
                () = ctx.cancel.cancelled() => {
                    return Err(SdkError::Cancelled("wait cancelled by caller".to_owned()));
                }
                changed = changes_rx.changed() => {
                    if changed.is_err() {
                        break is_wait_satisfied(&self.manager, &watched_ids, &filter, input.mode);
                    }
                    if is_wait_satisfied(&self.manager, &watched_ids, &filter, input.mode) {
                        break true;
                    }
                    if progress_enabled {
                        let running_count = watched_ids
                            .iter()
                            .filter(|id| {
                                self.manager
                                    .get_job(id, Some(&filter))
                                    .is_some_and(|snap| snap.status == JobStatus::Running)
                            })
                            .count();
                        match ctx
                            .progress
                            .emit(
                                format!("waiting on {running_count} running job(s)"),
                                None,
                                None,
                            )
                            .await
                        {
                            Ok(()) => {}
                            Err(err @ SdkError::Cancelled(_)) => return Err(err),
                            Err(_sink_error) => {
                                // Progress notifications are advisory; stop emitting after a sink
                                // error rather than aborting the wait on active background jobs.
                                progress_enabled = false;
                            }
                        }
                    }
                }
                () = &mut deadline => {
                    break is_wait_satisfied(&self.manager, &watched_ids, &filter, input.mode);
                }
            }
        };

        if settled_before_deadline {
            // Optional short settle-coalescing window when multiple watched jobs are in `Any` mode
            // and at least one sibling is still running.
            if input.mode == WaitMode::Any
                && self.config.settle_coalesce_ms > 0
                && watched_ids.iter().any(|id| {
                    self.manager
                        .get_job(id, Some(&filter))
                        .is_some_and(|snap| snap.status == JobStatus::Running)
                })
            {
                let coalesce =
                    tokio::time::sleep(Duration::from_millis(self.config.settle_coalesce_ms));
                tokio::pin!(coalesce);
                loop {
                    tokio::select! {
                        biased;
                        () = ctx.cancel.cancelled() => {
                            return Err(SdkError::Cancelled("wait cancelled by caller".to_owned()));
                        }
                        () = &mut coalesce => break,
                        changed = changes_rx.changed() => {
                            if changed.is_err() || is_wait_satisfied(&self.manager, &watched_ids, &filter, WaitMode::All) {
                                break;
                            }
                        }
                    }
                }
            }

            let elapsed_ms = u64::try_from(wait_started.elapsed().as_millis()).unwrap_or(u64::MAX);
            return self.finish_settled(SettledReportArgs {
                session_id: invocation.session_id,
                watched_ids: &watched_ids,
                filter: &filter,
                mode: input.mode,
                waited_ms: elapsed_ms,
                applied_window_ms,
                evicted: evicted_matches,
            });
        }

        // Idle timeout elapsed without satisfying the wait condition.
        let elapsed_ms = u64::try_from(wait_started.elapsed().as_millis())
            .unwrap_or(applied_window_ms)
            .max(applied_window_ms);
        let ended_unix_ms = self.manager.now_unix_ms();
        let (_next_step, next_window_ms) = self.record_idle_elapsed(
            invocation.session_id,
            applied_step,
            elapsed_ms,
            ended_unix_ms,
        );

        let reader_key = format!("session:{}", invocation.session_id.as_u64());
        let mut settled_ids = Vec::new();
        let mut still_running_ids = Vec::new();
        let mut widget_snaps = Vec::new();
        let mut tails = Vec::new();
        let mut evicted = evicted_matches;
        let mut evicted_seen: BTreeSet<JobId> =
            evicted.iter().map(|record| record.id.clone()).collect();

        for job_id in &watched_ids {
            let Some(snap) = self.manager.job_widget_snapshot(job_id, Some(&filter)) else {
                if let Some(tombstone) = self.manager.get_evicted_job(job_id, Some(&filter)) {
                    if evicted_seen.insert(tombstone.id.clone()) {
                        evicted.push(tombstone);
                    }
                }
                settled_ids.push(job_id.clone());
                continue;
            };
            if snap.status.is_terminal() {
                settled_ids.push(job_id.clone());
            } else {
                still_running_ids.push(job_id.clone());
                if input.include_output_tail && self.config.tail_lines_per_job > 0 {
                    if let Some((_gen, lines, stats)) = self.manager.collect_incremental_tail(
                        &reader_key,
                        job_id,
                        self.config.tail_lines_per_job,
                        Some(&filter),
                    ) {
                        tails.push(JobElapsedTail {
                            job_id: job_id.clone(),
                            lines,
                            has_partial_line: stats.has_partial_line,
                            binary_omitted: stats.binary_detected,
                        });
                    }
                }
            }
            widget_snaps.push(snap);
        }

        let details = WaitToolDetails {
            outcome: WaitOutcome::IdleTimeout,
            mode: input.mode,
            ladder_step: applied_step,
            waited_ms: elapsed_ms,
            applied_window_ms,
            next_window_ms,
            settled_job_ids: settled_ids,
            still_running_job_ids: still_running_ids,
            jobs: widget_snaps,
            tails,
            evicted,
        };
        let text = render_wait_summary(&details);
        build_wait_output(&details, text)
    }
}

struct SettledReportArgs<'scope> {
    session_id: SessionId,
    watched_ids: &'scope [JobId],
    filter: &'scope JobFilter,
    mode: WaitMode,
    waited_ms: u64,
    applied_window_ms: u64,
    evicted: Vec<EvictedJobRecord>,
}

impl WaitTool {
    fn finish_settled(&self, args: SettledReportArgs<'_>) -> Result<ToolOutput, SdkError> {
        let mut settled_ids = Vec::new();
        let mut still_running_ids = Vec::new();
        let mut widget_snaps = Vec::new();
        let mut evicted = args.evicted;
        let mut evicted_seen: BTreeSet<JobId> =
            evicted.iter().map(|record| record.id.clone()).collect();
        for job_id in args.watched_ids {
            if let Some(snap) = self.manager.job_widget_snapshot(job_id, Some(args.filter)) {
                if snap.status.is_terminal() {
                    settled_ids.push(job_id.clone());
                } else {
                    still_running_ids.push(job_id.clone());
                }
                widget_snaps.push(snap);
            } else {
                if let Some(tombstone) = self.manager.get_evicted_job(job_id, Some(args.filter)) {
                    if evicted_seen.insert(tombstone.id.clone()) {
                        evicted.push(tombstone);
                    }
                }
                settled_ids.push(job_id.clone());
            }
        }
        let _consumed = self.manager.mark_consumed(&settled_ids, Some(args.filter));
        self.reset_streak(args.session_id);
        let details = WaitToolDetails {
            outcome: WaitOutcome::Settled,
            mode: args.mode,
            ladder_step: 0,
            waited_ms: args.waited_ms,
            applied_window_ms: args.applied_window_ms,
            next_window_ms: self.config.ladder.window_for_step(0),
            settled_job_ids: settled_ids,
            still_running_job_ids: still_running_ids,
            jobs: widget_snaps,
            tails: Vec::new(),
            evicted,
        };
        let text = render_wait_summary(&details);
        build_wait_output(&details, text)
    }
}

fn build_wait_output(details: &WaitToolDetails, text: String) -> Result<ToolOutput, SdkError> {
    let details_json = serde_json::to_value(details).map_err(|error| {
        SdkError::Internal(format!("failed to serialize wait details: {error}"))
    })?;
    Ok(ToolOutput {
        content_blocks: vec![ContentBlock::Text { text }],
        details_json,
        is_error: false,
        artifacts: Vec::new(),
    })
}

fn is_wait_satisfied(
    manager: &AsyncJobManager,
    watched_ids: &[JobId],
    filter: &JobFilter,
    mode: WaitMode,
) -> bool {
    if watched_ids.is_empty() {
        return true;
    }
    let mut any_settled = false;
    let mut all_settled = true;
    for job_id in watched_ids {
        let is_terminal = manager
            .get_job(job_id, Some(filter))
            .is_none_or(|snap| snap.status.is_terminal());
        if is_terminal {
            any_settled = true;
        } else {
            all_settled = false;
        }
    }
    match mode {
        WaitMode::Any => any_settled,
        WaitMode::All => all_settled,
    }
}

fn authorize_session_read(invocation: &ToolInvocation) -> Result<(), SdkError> {
    if invocation.tool_id != WAIT_TOOL_ID {
        return Err(SdkError::CapabilityDenied(format!(
            "wait tool invocation tool_id does not match `{WAIT_TOOL_ID}`"
        )));
    }
    if let Some(auth_binding) = invocation.binding.as_ref() {
        if auth_binding.tool_id != WAIT_TOOL_ID {
            return Err(SdkError::CapabilityDenied(format!(
                "wait tool authorization binding tool_id does not match `{WAIT_TOOL_ID}`"
            )));
        }
        if auth_binding.session_id != invocation.session_id {
            return Err(SdkError::CapabilityDenied(format!(
                "wait tool authorization binding session {} does not match invocation session {}",
                auth_binding.session_id.as_u64(),
                invocation.session_id.as_u64()
            )));
        }
        if auth_binding.logical_call_id != invocation.logical_call_id {
            return Err(SdkError::CapabilityDenied(format!(
                "wait tool authorization binding logical_call_id {} does not match invocation logical_call_id {}",
                auth_binding.logical_call_id.as_u64(),
                invocation.logical_call_id.as_u64()
            )));
        }
        if auth_binding.branch_id != invocation.branch_id {
            return Err(SdkError::CapabilityDenied(format!(
                "wait tool authorization binding branch_id {} does not match invocation branch_id {}",
                auth_binding.branch_id.as_u64(),
                invocation.branch_id.as_u64()
            )));
        }
    }
    let has_read = invocation.granted_capabilities.iter().any(|cap| {
        matches!(
            cap,
            CapabilitySpec::SessionRead { session_scope }
                if session_scope.is_none() || *session_scope == Some(invocation.session_id)
        )
    });
    if !has_read {
        return Err(SdkError::CapabilityDenied(format!(
            "wait tool for session {} requires SessionRead capability",
            invocation.session_id.as_u64()
        )));
    }
    Ok(())
}
