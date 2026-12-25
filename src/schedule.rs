//! Crash-safe persistent scheduler domain types, triggers, iteration caps, and rate-limit
//! reset helpers (`P1-24`).

pub mod commands;
pub mod engine;
pub mod store;

use std::{fmt, num::NonZeroU32};

use oms_contracts::SessionId;
use serde::{Deserialize, Deserializer, Serialize};

pub use self::{
    commands::{
        HeartbeatSlashCommand, HeartbeatsManageCommand, ScheduleSlashCommand, ScheduleWhenError,
        build_scheduled_prompt_text, format_schedule_list, format_schedule_record,
        format_schedule_status_line, parse_heartbeat_command, parse_heartbeat_trigger,
        parse_heartbeats_manage_command, parse_schedule_command, resolve_schedule_when,
    },
    engine::{
        DEFAULT_BUSY_RETRY_MS, DEFAULT_MAX_SCHEDULES_PER_SESSION, DeliveryOutcome,
        MAX_CONFIGURED_SCHEDULES_PER_SESSION, ScheduleDeliveryHost, Scheduler, SchedulerConfig,
    },
    store::{
        InMemoryScheduleStore, JsonScheduleStore, MAX_SCHEDULE_STORE_BYTES, ScheduleStore,
        SqliteScheduleStore,
    },
};
use crate::{
    cron::{CronExpression, UtcDateTime},
    error::AsyncJobsError,
    ids::ScheduleId,
    redaction::scrub_generic_secret_patterns,
};

/// Minimum allowed recurring interval in milliseconds (10 seconds).
pub const MIN_INTERVAL_MS: u64 = 10_000;
/// Maximum allowed recurring interval in milliseconds (366 days, `CS-37`).
pub const MAX_INTERVAL_MS: u64 = 366 * 86_400 * 1_000;
/// Default grace delay added after a provider rate-limit reset timestamp (30 seconds).
pub const DEFAULT_RATE_LIMIT_RESET_GRACE_MS: u64 = 30_000;
/// Maximum configurable rate-limit grace delay (1 hour, `CS-37`).
pub const MAX_RATE_LIMIT_RESET_GRACE_MS: u64 = 3_600_000;
/// Maximum permitted [`MaxIterations`] value (`CS-37`).
pub const MAX_ALLOWED_ITERATIONS: u32 = 100_000;
/// Maximum UTF-8 bytes permitted in a scheduled prompt body (`CS-37`).
pub const MAX_SCHEDULE_PROMPT_BYTES: usize = 16 * 1024;
/// Maximum UTF-8 bytes permitted in a schedule label (`CS-37`).
pub const MAX_SCHEDULE_LABEL_BYTES: usize = 128;
/// Maximum UTF-8 bytes permitted in a schedule expression display label (`CS-37`).
pub const MAX_SCHEDULE_EXPRESSION_LABEL_BYTES: usize = 256;
/// Maximum UTF-8 bytes permitted in a provider key (`CS-37`).
pub const MAX_PROVIDER_KEY_BYTES: usize = 128;
/// Maximum UTF-8 bytes permitted in a stored delivery error message (`CS-37`).
pub const MAX_SCHEDULE_ERROR_BYTES: usize = 1_024;
/// Upper bound on coalesced missed-run counting per single claim (`CS-37`).
pub const MAX_MISSED_COUNT_PER_CLAIM: u64 = 10_000;

/// Trigger rule controlling when a scheduled prompt fires.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TriggerKind {
    /// Fire once at an absolute UTC timestamp (Unix ms).
    OneShot { fire_at_unix_ms: u64 },
    /// Fire repeatedly on a fixed millisecond interval (`MIN_INTERVAL_MS..=MAX_INTERVAL_MS`).
    Interval { interval_ms: u64 },
    /// Fire repeatedly according to a validated 5-field UTC cron expression.
    Cron { expression: String },
    /// Fire once after a provider's rate-limit window resets (plus `grace_ms`).
    RateLimitReset {
        /// Optional provider/credential scope key (e.g. `"anthropic/active"`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_key: Option<String>,
        /// Known rate-limit reset timestamp (Unix ms), or `None` while awaiting notification.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reset_at_unix_ms: Option<u64>,
        /// Safety buffer (ms) added after `reset_at_unix_ms` (default 30s).
        #[serde(default = "default_rate_limit_grace_ms")]
        grace_ms: u64,
    },
}

const fn default_rate_limit_grace_ms() -> u64 {
    DEFAULT_RATE_LIMIT_RESET_GRACE_MS
}

impl TriggerKind {
    /// Validate trigger invariants fail-closed (`CS-34`, `CS-37`).
    pub fn validate(&self) -> Result<(), AsyncJobsError> {
        match self {
            Self::OneShot { fire_at_unix_ms } => {
                if *fire_at_unix_ms == 0 {
                    return Err(AsyncJobsError::InvalidArgument(
                        "one-shot fire_at_unix_ms must be non-zero".to_owned(),
                    ));
                }
                let _valid_dt = UtcDateTime::from_unix_ms(*fire_at_unix_ms)?;
                Ok(())
            }
            Self::Interval { interval_ms } => {
                if *interval_ms < MIN_INTERVAL_MS || *interval_ms > MAX_INTERVAL_MS {
                    return Err(AsyncJobsError::InvalidArgument(format!(
                        "recurring interval {interval_ms}ms must be in {MIN_INTERVAL_MS}..={MAX_INTERVAL_MS}"
                    )));
                }
                Ok(())
            }
            Self::Cron { expression } => {
                let _parsed = CronExpression::parse(expression)?;
                Ok(())
            }
            Self::RateLimitReset {
                provider_key,
                grace_ms,
                ..
            } => {
                if *grace_ms > MAX_RATE_LIMIT_RESET_GRACE_MS {
                    return Err(AsyncJobsError::InvalidArgument(format!(
                        "rate-limit grace_ms {grace_ms} exceeds max {MAX_RATE_LIMIT_RESET_GRACE_MS}"
                    )));
                }
                if let Some(key) = provider_key {
                    if key.trim().is_empty() || key.len() > MAX_PROVIDER_KEY_BYTES {
                        return Err(AsyncJobsError::InvalidArgument(format!(
                            "provider_key length must be in 1..={MAX_PROVIDER_KEY_BYTES}"
                        )));
                    }
                    if key.bytes().any(|byte| byte < 0x20 || byte == 0x7F) {
                        return Err(AsyncJobsError::InvalidArgument(
                            "provider_key must not contain control characters".to_owned(),
                        ));
                    }
                }
                Ok(())
            }
        }
    }

    /// Compute the initial `next_fire_at_unix_ms` when creating this trigger at `now_unix_ms`.
    pub fn initial_fire_at_unix_ms(&self, now_unix_ms: u64) -> Result<Option<u64>, AsyncJobsError> {
        self.validate()?;
        match self {
            Self::OneShot { fire_at_unix_ms } => Ok(Some(*fire_at_unix_ms)),
            Self::Interval { interval_ms } => now_unix_ms
                .checked_add(*interval_ms)
                .map(Some)
                .ok_or(AsyncJobsError::NumericOverflow {
                    field: "next_fire_at_unix_ms",
                }),
            Self::Cron { expression } => {
                let parsed = CronExpression::parse(expression)?;
                parsed.next_fire_after_unix_ms(now_unix_ms).map(Some)
            }
            Self::RateLimitReset {
                reset_at_unix_ms,
                grace_ms,
                ..
            } => match reset_at_unix_ms {
                Some(reset_at) => reset_at.checked_add(*grace_ms).map(Some).ok_or(
                    AsyncJobsError::NumericOverflow {
                        field: "next_fire_at_unix_ms",
                    },
                ),
                None => Ok(None),
            },
        }
    }

    /// Compute the next recurrence strictly after `after_unix_ms`, or `None` for non-recurring
    /// triggers (`OneShot`, `RateLimitReset`).
    pub fn next_recurrence_after_unix_ms(
        &self,
        after_unix_ms: u64,
    ) -> Result<Option<u64>, AsyncJobsError> {
        self.validate()?;
        match self {
            Self::OneShot { .. } | Self::RateLimitReset { .. } => Ok(None),
            Self::Interval { interval_ms } => after_unix_ms
                .checked_add(*interval_ms)
                .map(Some)
                .ok_or(AsyncJobsError::NumericOverflow {
                    field: "next_fire_at_unix_ms",
                }),
            Self::Cron { expression } => {
                let parsed = CronExpression::parse(expression)?;
                parsed.next_fire_after_unix_ms(after_unix_ms).map(Some)
            }
        }
    }

    /// Count how many extra scheduled slots were missed strictly after `due_unix_ms` up to and
    /// including `now_unix_ms` (bounded by [`MAX_MISSED_COUNT_PER_CLAIM`]).
    pub fn count_extra_missed_slots(
        &self,
        due_unix_ms: u64,
        now_unix_ms: u64,
    ) -> Result<u64, AsyncJobsError> {
        if now_unix_ms <= due_unix_ms {
            return Ok(0);
        }
        match self {
            Self::OneShot { .. } | Self::RateLimitReset { .. } => Ok(0),
            Self::Interval { interval_ms } => {
                let elapsed = now_unix_ms.saturating_sub(due_unix_ms);
                let missed = elapsed.checked_div(*interval_ms).unwrap_or(0);
                Ok(missed.min(MAX_MISSED_COUNT_PER_CLAIM))
            }
            Self::Cron { expression } => {
                let parsed = CronExpression::parse(expression)?;
                parsed.count_occurrences_in_window(
                    due_unix_ms,
                    now_unix_ms,
                    MAX_MISSED_COUNT_PER_CLAIM,
                )
            }
        }
    }

    /// Returns `true` if this trigger can fire more than once.
    pub const fn is_recurring(&self) -> bool {
        matches!(self, Self::Interval { .. } | Self::Cron { .. })
    }
}

/// Bounded positive cap on total executions of a scheduled prompt (`CS-37`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct MaxIterations(NonZeroU32);

impl MaxIterations {
    /// Construct and validate a [`MaxIterations`] in `1..=MAX_ALLOWED_ITERATIONS`.
    pub fn new(limit: u32) -> Result<Self, AsyncJobsError> {
        let Some(non_zero) = NonZeroU32::new(limit) else {
            return Err(AsyncJobsError::InvalidArgument(
                "max_iterations must be at least 1".to_owned(),
            ));
        };
        if limit > MAX_ALLOWED_ITERATIONS {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "max_iterations {limit} exceeds max {MAX_ALLOWED_ITERATIONS}"
            )));
        }
        Ok(Self(non_zero))
    }

    /// Return the underlying positive integer cap.
    pub const fn get(self) -> u32 {
        self.0.get()
    }
}

impl<'de> Deserialize<'de> for MaxIterations {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = u32::deserialize(deserializer)?;
        Self::new(raw).map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for MaxIterations {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// Lifecycle state of a persisted scheduled prompt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleStatus {
    Active,
    Paused,
    Completed,
    Cancelled,
}

impl ScheduleStatus {
    /// Compact lowercase representation used in SQLite and formatting.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Parse from canonical lowercase representation fail-closed (`CS-34`).
    pub fn parse_str(raw: &str) -> Result<Self, AsyncJobsError> {
        match raw {
            "active" => Ok(Self::Active),
            "paused" => Ok(Self::Paused),
            "completed" => Ok(Self::Completed),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(AsyncJobsError::Storage(format!(
                "corrupt schedule status `{other}`"
            ))),
        }
    }

    /// Returns `true` if this schedule is still live (`Active` or `Paused`).
    pub const fn is_live(self) -> bool {
        matches!(self, Self::Active | Self::Paused)
    }
}

impl fmt::Display for ScheduleStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Which command surface created the schedule.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleOrigin {
    /// `/heartbeat`: delivered inside an automated heartbeat wrapper.
    #[default]
    Heartbeat,
    /// `/schedule`: delivered verbatim as the user's own scheduled prompt.
    Schedule,
}

impl ScheduleOrigin {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Heartbeat => "heartbeat",
            Self::Schedule => "schedule",
        }
    }

    pub fn parse_str(raw: &str) -> Result<Self, AsyncJobsError> {
        match raw {
            "heartbeat" => Ok(Self::Heartbeat),
            "schedule" => Ok(Self::Schedule),
            other => Err(AsyncJobsError::Storage(format!(
                "corrupt schedule origin `{other}`"
            ))),
        }
    }
}

/// How a fired prompt is injected into the owning session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleDeliveryMode {
    /// Queue behind any currently active turn.
    #[default]
    FollowUp,
    /// Interrupt / steer the currently active turn.
    Steer,
}

impl ScheduleDeliveryMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FollowUp => "follow_up",
            Self::Steer => "steer",
        }
    }

    pub fn parse_str(raw: &str) -> Result<Self, AsyncJobsError> {
        match raw {
            "follow_up" => Ok(Self::FollowUp),
            "steer" => Ok(Self::Steer),
            other => Err(AsyncJobsError::Storage(format!(
                "corrupt schedule delivery_mode `{other}`"
            ))),
        }
    }
}

impl fmt::Display for ScheduleDeliveryMode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Restart policy when active schedules missed one or more fire slots while offline.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissedRunPolicy {
    /// Collapse any number of missed occurrences into a single immediate late fire (next run
    /// computed strictly from `now`), preventing replay storms.
    #[default]
    CoalesceSingleLateFire,
    /// Skip all overdue recurring slots and advance `next_fire_at_unix_ms` strictly past `now`
    /// without firing; overdue one-shot schedules expire to `Completed`.
    SkipMissedToNextFuture,
}

/// Durable persisted scheduled prompt or heartbeat record.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduledPromptRecord {
    pub id: ScheduleId,
    pub session_id: SessionId,
    pub status: ScheduleStatus,
    pub origin: ScheduleOrigin,
    pub delivery_mode: ScheduleDeliveryMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub prompt: String,
    pub trigger: TriggerKind,
    pub expression_label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_iterations: Option<MaxIterations>,
    pub run_count: u64,
    #[serde(default)]
    pub missed_runs_coalesced: u64,
    pub created_at_unix_ms: u64,
    pub updated_at_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_fire_at_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_fired_at_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

impl fmt::Debug for ScheduledPromptRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ScheduledPromptRecord")
            .field("id", &self.id)
            .field("session_id", &self.session_id)
            .field("status", &self.status)
            .field("origin", &self.origin)
            .field("delivery_mode", &self.delivery_mode)
            .field("trigger", &self.trigger)
            .field("max_iterations", &self.max_iterations)
            .field("run_count", &self.run_count)
            .field("missed_runs_coalesced", &self.missed_runs_coalesced)
            .field("next_fire_at_unix_ms", &self.next_fire_at_unix_ms)
            .field(
                "prompt_preview",
                &scrub_generic_secret_patterns(&self.prompt),
            )
            .finish_non_exhaustive()
    }
}

/// Input parameters for creating a new persisted schedule.
#[derive(Debug, Clone)]
pub struct CreateScheduleInput {
    pub session_id: SessionId,
    /// Optional explicit [`ScheduleId`]; auto-generated when omitted.
    pub id: Option<ScheduleId>,
    pub origin: ScheduleOrigin,
    pub delivery_mode: ScheduleDeliveryMode,
    pub label: Option<String>,
    pub prompt: String,
    pub trigger: TriggerKind,
    pub expression_label: String,
    pub max_iterations: Option<MaxIterations>,
}

/// Pair of `(previous, claimed)` snapshots returned atomically by [`ScheduleStore::claim_due`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedSchedule {
    /// Snapshot immediately prior to claim (used to roll back if the delivery host is `Busy`).
    pub previous: ScheduledPromptRecord,
    /// Persisted post-claim snapshot (already advanced and saved durably before delivery).
    pub claimed: ScheduledPromptRecord,
    /// Number of additional missed slots collapsed into this single late claim.
    pub extra_missed_slots: u64,
}

/// Summary of restart missed-run coalescing across a session's active schedules.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoalesceReport {
    /// Number of active schedules whose missed runs were coalesced or skipped.
    pub schedules_affected: usize,
    /// Total missed slots collapsed across all affected schedules.
    pub total_missed_slots_coalesced: u64,
    /// Number of overdue schedules left ready to fire once immediately (`CoalesceSingleLateFire`).
    pub pending_late_fires: usize,
    /// Number of overdue schedules skipped ahead or expired (`SkipMissedToNextFuture`).
    pub skipped_or_expired: usize,
}

/// Provider usage-limit window snapshot used to compute rate-limit reset timestamps.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct UsageWindowSnapshot {
    /// Epoch ms when this usage window resets.
    pub resets_at_unix_ms: u64,
    /// `true` if this usage window is currently exhausted (or used fraction `>= 1.0`).
    pub exhausted: bool,
}

/// Resolve the target rate-limit reset timestamp (Unix ms) from active blocks and usage windows.
///
/// Exhausted windows and explicit provider `blocked_until` timestamps must all clear (so the
/// latest future timestamp among them wins); if nothing is currently exhausted, the soonest
/// future usage-window reset is returned.
pub fn resolve_rate_limit_reset_at(
    now_unix_ms: u64,
    blocked_until_unix_ms: &[u64],
    windows: &[UsageWindowSnapshot],
) -> Option<u64> {
    let mut latest_block: Option<u64> = None;
    for &until in blocked_until_unix_ms {
        if until > now_unix_ms {
            latest_block = Some(latest_block.map_or(until, |prev| prev.max(until)));
        }
    }

    let mut soonest_window: Option<u64> = None;
    for window in windows {
        if window.resets_at_unix_ms <= now_unix_ms {
            continue;
        }
        if window.exhausted {
            latest_block = Some(latest_block.map_or(window.resets_at_unix_ms, |prev| {
                prev.max(window.resets_at_unix_ms)
            }));
        } else {
            soonest_window = Some(soonest_window.map_or(window.resets_at_unix_ms, |prev| {
                prev.min(window.resets_at_unix_ms)
            }));
        }
    }

    latest_block.or(soonest_window)
}
