//! Crash-safe [`Scheduler`] engine managing `/schedule` and `/heartbeat` prompts.

use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use oms_contracts::SessionId;
use oms_sdk::{Clock, SystemClock};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::{
    error::AsyncJobsError,
    ids::ScheduleId,
    jobs::JobCancellationToken,
    redaction::{SecretRedactor, truncate_utf8_bytes},
    schedule::{
        CoalesceReport, CreateScheduleInput, MAX_SCHEDULE_ERROR_BYTES,
        MAX_SCHEDULE_EXPRESSION_LABEL_BYTES, MAX_SCHEDULE_LABEL_BYTES, MAX_SCHEDULE_PROMPT_BYTES,
        MissedRunPolicy, ScheduleOrigin, ScheduleStatus, ScheduledPromptRecord, TriggerKind,
        commands::build_scheduled_prompt_text, store::ScheduleStore,
    },
};

/// Default maximum live (`Active` + `Paused`) schedules permitted per session.
pub const DEFAULT_MAX_SCHEDULES_PER_SESSION: usize = 8;
/// Hard upper bound on configurable per-session schedules (`CS-37`).
pub const MAX_CONFIGURED_SCHEDULES_PER_SESSION: usize = 128;
/// Default delay before re-offering a due schedule when the host reports `Busy` (2 seconds).
pub const DEFAULT_BUSY_RETRY_MS: u64 = 2_000;
const MAX_SLEEP_SLICE_MS: u64 = 60 * 60 * 1_000;

/// Outcome returned by [`ScheduleDeliveryHost::deliver`] when a due prompt fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryOutcome {
    /// Host accepted the prompt (started a turn or queued it).
    Delivered,
    /// Host is temporarily unable to accept a prompt (e.g. compaction in progress); roll back
    /// claim and retry after `busy_retry_ms`.
    Busy,
}

/// Host callback receiving claimed due scheduled prompts.
#[async_trait]
pub trait ScheduleDeliveryHost: Send + Sync {
    /// Deliver a claimed scheduled prompt with its formatted prompt text.
    async fn deliver(
        &self,
        record: &ScheduledPromptRecord,
        prompt_text: String,
    ) -> Result<DeliveryOutcome, AsyncJobsError>;
}

/// Configuration for [`Scheduler`].
#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    /// Master enable switch (fails closed with [`AsyncJobsError::Disabled`] when `false`).
    pub enabled: bool,
    /// Maximum live (`Active` + `Paused`) schedules per session (`CS-37`).
    pub max_schedules_per_session: usize,
    /// Restart policy for schedules that missed slots while offline.
    pub missed_run_policy: MissedRunPolicy,
    /// Delay (ms) before retrying after [`DeliveryOutcome::Busy`].
    pub busy_retry_ms: u64,
    /// Secret redactor applied to prompts, labels, and stored delivery errors (`CS-54`, `CS-55`).
    pub redactor: SecretRedactor,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_schedules_per_session: DEFAULT_MAX_SCHEDULES_PER_SESSION,
            missed_run_policy: MissedRunPolicy::CoalesceSingleLateFire,
            busy_retry_ms: DEFAULT_BUSY_RETRY_MS,
            redactor: SecretRedactor::new(),
        }
    }
}

impl SchedulerConfig {
    /// Validate scheduler bounds fail-closed (`CS-34`, `CS-37`).
    pub fn validate(&self) -> Result<(), AsyncJobsError> {
        if self.max_schedules_per_session == 0
            || self.max_schedules_per_session > MAX_CONFIGURED_SCHEDULES_PER_SESSION
        {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "max_schedules_per_session {} must be in 1..={MAX_CONFIGURED_SCHEDULES_PER_SESSION}",
                self.max_schedules_per_session
            )));
        }
        if self.busy_retry_ms == 0 || self.busy_retry_ms > 300_000 {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "busy_retry_ms {} must be in 1..=300000",
                self.busy_retry_ms
            )));
        }
        Ok(())
    }
}

/// Summary of one [`Scheduler::poll_due`] execution cycle.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PollDueReport {
    /// Schedules claimed and delivered successfully.
    pub delivered: Vec<ScheduleId>,
    /// Schedules whose delivery failed with an error (recorded in `last_error`, never re-fired).
    pub failed: Vec<ScheduleId>,
    /// Schedules returned to unclaimed state because the host reported `Busy`.
    pub deferred_busy: Vec<ScheduleId>,
    /// Extra missed slots collapsed across all claimed schedules during this poll.
    pub extra_missed_slots_coalesced: u64,
}

/// Crash-safe persistent scheduler for `/schedule` and `/heartbeat` prompts.
pub struct Scheduler {
    store: Arc<dyn ScheduleStore>,
    clock: Arc<dyn Clock>,
    config: SchedulerConfig,
    next_id_seq: AtomicU64,
    mutation_tx: watch::Sender<u64>,
    mutation_seq: AtomicU64,
    control_tx: watch::Sender<u64>,
    control_seq: AtomicU64,
}

impl fmt::Debug for Scheduler {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Scheduler")
            .field("enabled", &self.config.enabled)
            .field(
                "max_schedules_per_session",
                &self.config.max_schedules_per_session,
            )
            .field("missed_run_policy", &self.config.missed_run_policy)
            .finish_non_exhaustive()
    }
}

impl Scheduler {
    /// Create a [`Scheduler`] backed by `store` using the wall clock.
    pub fn new(
        store: Arc<dyn ScheduleStore>,
        config: SchedulerConfig,
    ) -> Result<Self, AsyncJobsError> {
        Self::with_clock(store, config, Arc::new(SystemClock))
    }

    /// Create a [`Scheduler`] with an injectable [`Clock`] for deterministic testing.
    pub fn with_clock(
        store: Arc<dyn ScheduleStore>,
        config: SchedulerConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, AsyncJobsError> {
        config.validate()?;
        let (mutation_tx, _rx) = watch::channel(0u64);
        let (control_tx, _control_rx) = watch::channel(0u64);
        Ok(Self {
            store,
            clock,
            config,
            next_id_seq: AtomicU64::new(1),
            mutation_tx,
            mutation_seq: AtomicU64::new(0),
            control_tx,
            control_seq: AtomicU64::new(0),
        })
    }

    /// Borrow the underlying [`ScheduleStore`].
    pub fn store(&self) -> &Arc<dyn ScheduleStore> {
        &self.store
    }

    /// Borrow the active [`SchedulerConfig`].
    pub const fn config(&self) -> &SchedulerConfig {
        &self.config
    }

    /// Return current timestamp (Unix ms) from the scheduler's clock.
    pub fn now_unix_ms(&self) -> u64 {
        self.clock.now_unix_ms()
    }

    /// Subscribe to mutation notifications (wakes timer loops and HUD views).
    pub fn subscribe_mutations(&self) -> watch::Receiver<u64> {
        self.mutation_tx.subscribe()
    }

    /// Create and durably persist a new scheduled prompt.
    pub fn create(
        &self,
        input: CreateScheduleInput,
    ) -> Result<ScheduledPromptRecord, AsyncJobsError> {
        if !self.config.enabled {
            return Err(AsyncJobsError::Disabled(
                "scheduled prompts are disabled".to_owned(),
            ));
        }

        let live_count = self.store.list_for_session(input.session_id, false)?.len();
        if live_count >= self.config.max_schedules_per_session {
            return Err(AsyncJobsError::CapacityExceeded(format!(
                "scheduled prompt limit reached ({live_count}/{}); cancel one first",
                self.config.max_schedules_per_session
            )));
        }

        let cleaned_prompt = self
            .config
            .redactor
            .sanitize_and_redact(input.prompt.trim());
        if cleaned_prompt.is_empty() {
            return Err(AsyncJobsError::InvalidArgument(
                "scheduled prompt cannot be empty".to_owned(),
            ));
        }
        if cleaned_prompt.len() > MAX_SCHEDULE_PROMPT_BYTES {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "scheduled prompt length {} exceeds max {MAX_SCHEDULE_PROMPT_BYTES} bytes",
                cleaned_prompt.len()
            )));
        }

        let cleaned_label = input
            .label
            .as_deref()
            .map(str::trim)
            .filter(|label| !label.is_empty())
            .map(|label| {
                let scrubbed = self.config.redactor.sanitize_and_redact(label);
                truncate_utf8_bytes(&scrubbed, MAX_SCHEDULE_LABEL_BYTES).0
            });

        let trimmed_expression_label = input.expression_label.trim();
        if trimmed_expression_label.len() > MAX_SCHEDULE_EXPRESSION_LABEL_BYTES {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "schedule expression_label length {} exceeds max {MAX_SCHEDULE_EXPRESSION_LABEL_BYTES} bytes",
                trimmed_expression_label.len()
            )));
        }

        let now = self.now_unix_ms();
        let next_fire_at_unix_ms = input.trigger.initial_fire_at_unix_ms(now)?;
        let scrubbed_expression_label = self
            .config
            .redactor
            .sanitize_and_redact(trimmed_expression_label);
        let (expression_label, _) = truncate_utf8_bytes(
            &scrubbed_expression_label,
            MAX_SCHEDULE_EXPRESSION_LABEL_BYTES,
        );

        let auto_generate_id = input.id.is_none();
        let mut explicit_id = input.id;
        for _attempt in 0..16u32 {
            let id = match explicit_id.take() {
                Some(explicit) => explicit,
                None => self.generate_schedule_id(input.origin, now)?,
            };
            let record = ScheduledPromptRecord {
                id,
                session_id: input.session_id,
                status: ScheduleStatus::Active,
                origin: input.origin,
                delivery_mode: input.delivery_mode,
                label: cleaned_label.clone(),
                prompt: cleaned_prompt.clone(),
                trigger: input.trigger.clone(),
                expression_label: expression_label.clone(),
                max_iterations: input.max_iterations,
                run_count: 0,
                missed_runs_coalesced: 0,
                created_at_unix_ms: now,
                updated_at_unix_ms: now,
                next_fire_at_unix_ms,
                last_fired_at_unix_ms: None,
                last_error: None,
            };
            match self
                .store
                .insert_with_session_limit(record.clone(), self.config.max_schedules_per_session)
            {
                Ok(()) => {
                    self.bump_mutation();
                    return Ok(record);
                }
                Err(AsyncJobsError::AlreadyExists(_)) if auto_generate_id => {}
                Err(err) => return Err(err),
            }
        }
        Err(AsyncJobsError::CapacityExceeded(
            "failed to persist unique auto-generated schedule id".to_owned(),
        ))
    }

    /// List persisted schedules for `session_id` (optionally including completed/cancelled rows).
    pub fn list(
        &self,
        session_id: SessionId,
        include_inactive: bool,
    ) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        self.store.list_for_session(session_id, include_inactive)
    }

    /// Look up a single schedule by [`ScheduleId`] scoped to `session_id`.
    pub fn get(
        &self,
        session_id: SessionId,
        id: &ScheduleId,
    ) -> Result<Option<ScheduledPromptRecord>, AsyncJobsError> {
        Ok(self
            .store
            .get(id)?
            .filter(|record| record.session_id == session_id))
    }

    /// Pause an `Active` schedule (resolved by exact ID or unambiguous prefix within `session_id`).
    pub fn pause(
        &self,
        session_id: SessionId,
        target: &str,
    ) -> Result<Option<ScheduledPromptRecord>, AsyncJobsError> {
        let Some(mut record) = self.resolve_live_target(session_id, target)? else {
            return Ok(None);
        };
        if record.status != ScheduleStatus::Active {
            return Ok(None);
        }
        record.status = ScheduleStatus::Paused;
        record.next_fire_at_unix_ms = None;
        record.updated_at_unix_ms = self.now_unix_ms();
        self.store.update(record.clone())?;
        self.bump_mutation();
        Ok(Some(record))
    }

    /// Resume a `Paused` schedule.
    ///
    /// Recurring triggers compute their next occurrence strictly after `now`; paused one-shot
    /// triggers preserve their future fire time or fire immediately once if their original fire
    /// time passed while paused.
    pub fn resume(
        &self,
        session_id: SessionId,
        target: &str,
    ) -> Result<Option<ScheduledPromptRecord>, AsyncJobsError> {
        let Some(mut record) = self.resolve_live_target(session_id, target)? else {
            return Ok(None);
        };
        if record.status != ScheduleStatus::Paused {
            return Ok(None);
        }
        let now = self.now_unix_ms();
        let next_fire = match &record.trigger {
            TriggerKind::OneShot { fire_at_unix_ms } => Some((*fire_at_unix_ms).max(now)),
            TriggerKind::RateLimitReset {
                reset_at_unix_ms,
                grace_ms,
                ..
            } => reset_at_unix_ms.map(|ts| ts.saturating_add(*grace_ms).max(now)),
            TriggerKind::Interval { .. } | TriggerKind::Cron { .. } => {
                record.trigger.next_recurrence_after_unix_ms(now)?
            }
        };
        record.status = ScheduleStatus::Active;
        record.next_fire_at_unix_ms = next_fire;
        record.updated_at_unix_ms = now;
        self.store.update(record.clone())?;
        self.bump_mutation();
        Ok(Some(record))
    }

    /// Cancel a live schedule by exact ID or unambiguous prefix within `session_id`.
    pub fn cancel(
        &self,
        session_id: SessionId,
        target: &str,
    ) -> Result<Option<ScheduledPromptRecord>, AsyncJobsError> {
        let Some(mut record) = self.resolve_live_target(session_id, target)? else {
            return Ok(None);
        };
        record.status = ScheduleStatus::Cancelled;
        record.next_fire_at_unix_ms = None;
        record.updated_at_unix_ms = self.now_unix_ms();
        self.store.update(record.clone())?;
        self.bump_mutation();
        Ok(Some(record))
    }

    /// Cancel every live schedule owned by `session_id`; returns how many were cancelled.
    pub fn cancel_all(&self, session_id: SessionId) -> Result<usize, AsyncJobsError> {
        let live = self.store.list_for_session(session_id, false)?;
        let now = self.now_unix_ms();
        let count = live.len();
        for mut record in live {
            record.status = ScheduleStatus::Cancelled;
            record.next_fire_at_unix_ms = None;
            record.updated_at_unix_ms = now;
            self.store.update(record)?;
        }
        if count > 0 {
            self.bump_mutation();
        }
        Ok(count)
    }

    /// Arm or update active [`TriggerKind::RateLimitReset`] schedules matching `provider_key`
    /// once a provider rate-limit reset timestamp becomes known.
    ///
    /// Schedules whose `provider_key` is `None` match any provider notification; schedules with a
    /// specific `provider_key` match only that exact key.
    pub fn notify_rate_limit_reset(
        &self,
        session_id: SessionId,
        provider_key: Option<&str>,
        reset_at_unix_ms: u64,
    ) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        let live = self.store.list_for_session(session_id, false)?;
        let now = self.now_unix_ms();
        let mut armed = Vec::new();
        for mut record in live {
            if record.status != ScheduleStatus::Active {
                continue;
            }
            if let TriggerKind::RateLimitReset {
                provider_key: ref record_key,
                reset_at_unix_ms: ref mut stored_reset,
                grace_ms,
            } = record.trigger
            {
                let matches_provider = match (record_key.as_deref(), provider_key) {
                    (None, _) => true,
                    (Some(expected), Some(actual)) => expected == actual,
                    (Some(_), None) => false,
                };
                if !matches_provider {
                    continue;
                }
                let fire_at = reset_at_unix_ms.checked_add(grace_ms).ok_or(
                    AsyncJobsError::NumericOverflow {
                        field: "next_fire_at_unix_ms",
                    },
                )?;
                *stored_reset = Some(reset_at_unix_ms);
                record.next_fire_at_unix_ms = Some(fire_at);
                record.updated_at_unix_ms = now;
                self.store.update(record.clone())?;
                armed.push(record);
            }
        }
        if !armed.is_empty() {
            self.bump_mutation();
        }
        Ok(armed)
    }

    /// Perform restart missed-run coalescing for `session_id` according to `config.missed_run_policy`.
    ///
    /// Fails closed with [`AsyncJobsError::Disabled`] when `config.enabled` is `false` without
    /// modifying persisted schedules.
    pub fn recover_on_startup(
        &self,
        session_id: SessionId,
    ) -> Result<CoalesceReport, AsyncJobsError> {
        if !self.config.enabled {
            return Err(AsyncJobsError::Disabled(
                "scheduled prompts are disabled".to_owned(),
            ));
        }
        let now = self.now_unix_ms();
        let report = self
            .store
            .coalesce_missed(session_id, now, self.config.missed_run_policy)?;
        if report.schedules_affected > 0 {
            self.bump_mutation();
        }
        Ok(report)
    }

    /// Return the earliest due timestamp among `Active` schedules for `session_id`.
    pub fn next_fire_at(&self, session_id: SessionId) -> Result<Option<u64>, AsyncJobsError> {
        self.store.next_fire_at(session_id)
    }

    /// Atomically claim and deliver all due schedules for `session_id` at the current clock time.
    ///
    /// Every due schedule is advanced and persisted **before** `host.deliver(...)` is called so a
    /// crash during delivery never causes duplicate execution. If `host.deliver(...)` returns
    /// [`DeliveryOutcome::Busy`], that schedule and any remaining claimed schedules in this pass
    /// are rolled back atomically via `restore_unclaimed`.
    pub async fn poll_due(
        &self,
        session_id: SessionId,
        host: &dyn ScheduleDeliveryHost,
    ) -> Result<PollDueReport, AsyncJobsError> {
        if !self.config.enabled {
            return Ok(PollDueReport::default());
        }
        let now = self.now_unix_ms();
        let claimed = self.store.claim_due(session_id, now)?;
        if claimed.is_empty() {
            return Ok(PollDueReport::default());
        }

        let mut report = PollDueReport::default();
        let mut busy_at_index: Option<usize> = None;
        let mut first_storage_error: Option<AsyncJobsError> = None;

        for (index, item) in claimed.iter().enumerate() {
            report.extra_missed_slots_coalesced = report
                .extra_missed_slots_coalesced
                .saturating_add(item.extra_missed_slots);
            let prompt_text = build_scheduled_prompt_text(&item.claimed);
            match host.deliver(&item.claimed, prompt_text).await {
                Ok(DeliveryOutcome::Delivered) => {
                    report.delivered.push(item.claimed.id.clone());
                }
                Ok(DeliveryOutcome::Busy) => {
                    busy_at_index = Some(index);
                    break;
                }
                Err(error) => {
                    let scrubbed = self.config.redactor.sanitize_and_redact(&error.to_string());
                    let (bounded_err, _) = truncate_utf8_bytes(&scrubbed, MAX_SCHEDULE_ERROR_BYTES);
                    match self.store.record_delivery_error(
                        &item.claimed.id,
                        &bounded_err,
                        self.now_unix_ms(),
                    ) {
                        Ok(()) | Err(AsyncJobsError::NotFound(_)) => {}
                        Err(storage_error) => {
                            let _recorded = first_storage_error.get_or_insert(storage_error);
                        }
                    }
                    report.failed.push(item.claimed.id.clone());
                }
            }
        }

        if let Some(start_idx) = busy_at_index {
            if let Some(unsent) = claimed.get(start_idx..) {
                let rollback_now = self.now_unix_ms();
                for item in unsent {
                    if self
                        .store
                        .restore_claimed_if_unchanged(item, rollback_now)?
                    {
                        report.deferred_busy.push(item.previous.id.clone());
                    }
                }
            }
        }

        if !report.delivered.is_empty() || !report.failed.is_empty() {
            self.bump_observer_mutation();
        }
        if let Some(storage_error) = first_storage_error {
            return Err(storage_error);
        }
        Ok(report)
    }

    /// Run an event-driven timer loop for `session_id` until `cancel` triggers.
    ///
    /// Fails closed with [`AsyncJobsError::Disabled`] when `config.enabled` is `false` without
    /// modifying persisted schedules or entering the timer loop. When enabled, performs startup
    /// missed-run coalescing immediately, then alternates between polling due schedules and
    /// sleeping until either the next scheduled fire time, a mutation notification, or cooperative
    /// cancellation.
    pub async fn run_until_cancelled(
        &self,
        session_id: SessionId,
        host: Arc<dyn ScheduleDeliveryHost>,
        mut cancel: JobCancellationToken,
    ) -> Result<(), AsyncJobsError> {
        if !self.config.enabled {
            return Err(AsyncJobsError::Disabled(
                "scheduled prompts are disabled".to_owned(),
            ));
        }
        let _coalesced = self.recover_on_startup(session_id)?;
        let mut control_mutations = self.control_tx.subscribe();

        loop {
            if cancel.is_cancelled() {
                return Ok(());
            }
            let report = self.poll_due(session_id, host.as_ref()).await?;
            // Mark control mutations seen before computing `next_fire_at` so schedule edits
            // arriving afterwards wake `select!`, while `poll_due`'s own delivery or busy
            // rollback never triggers a redundant poll or bypasses `busy_retry_ms`.
            let _seen = *control_mutations.borrow_and_update();
            let now = self.now_unix_ms();
            let sleep_ms = if report.deferred_busy.is_empty() {
                self.next_fire_at(session_id)?
                    .map(|due| due.saturating_sub(now).min(MAX_SLEEP_SLICE_MS))
            } else {
                Some(self.config.busy_retry_ms)
            };

            let sleep_fut = async {
                match sleep_ms {
                    Some(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::pin!(sleep_fut);

            if report.deferred_busy.is_empty() {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Ok(()),
                    () = &mut sleep_fut => {}
                    changed = control_mutations.changed() => {
                        if changed.is_err() {
                            return Ok(());
                        }
                    }
                }
            } else {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Ok(()),
                    () = &mut sleep_fut => {}
                }
            }
        }
    }

    /// Convenience helper resolving a live schedule by exact ID or unambiguous prefix.
    fn resolve_live_target(
        &self,
        session_id: SessionId,
        raw_target: &str,
    ) -> Result<Option<ScheduledPromptRecord>, AsyncJobsError> {
        let wanted = raw_target.trim().trim_start_matches('#');
        if wanted.is_empty() {
            return Ok(None);
        }
        let live = self.store.list_for_session(session_id, false)?;
        if let Some(exact) = live.iter().find(|rec| rec.id.as_str() == wanted) {
            return Ok(Some(exact.clone()));
        }
        let mut prefix_matches = live
            .into_iter()
            .filter(|rec| rec.id.as_str().starts_with(wanted));
        let first = prefix_matches.next();
        if prefix_matches.next().is_some() {
            // Ambiguous prefix: fail closed without guessing.
            return Ok(None);
        }
        Ok(first)
    }

    fn generate_schedule_id(
        &self,
        origin: ScheduleOrigin,
        now_unix_ms: u64,
    ) -> Result<ScheduleId, AsyncJobsError> {
        let prefix = match origin {
            ScheduleOrigin::Heartbeat => "hb",
            ScheduleOrigin::Schedule => "sched",
        };
        for _attempt in 0..1_000u32 {
            let seq = self.next_id_seq.fetch_add(1, Ordering::AcqRel);
            let candidate = ScheduleId::new(format!("{prefix}-{now_unix_ms}-{seq}"))?;
            if self.store.get(&candidate)?.is_none() {
                return Ok(candidate);
            }
        }
        Err(AsyncJobsError::CapacityExceeded(
            "failed to allocate unique schedule id".to_owned(),
        ))
    }

    fn bump_mutation(&self) {
        self.bump_observer_mutation();
        let next_control = self
            .control_seq
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1);
        let _previous = self.control_tx.send_replace(next_control);
    }

    fn bump_observer_mutation(&self) {
        let next = self
            .mutation_seq
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1);
        let _previous = self.mutation_tx.send_replace(next);
    }
}
