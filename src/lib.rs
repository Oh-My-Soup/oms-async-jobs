//! `oms-async-jobs` — Cross-turn async job manager, unified `wait` ladder, live job widgets,
//! and crash-safe cron/interval/rate-limit scheduler for OMS v2 (`P1-24`, RFC-0001 §4.3–§4.4).
//!
//! # Security & Engineering Guarantees
//! - `#![forbid(unsafe_code)]` (`CS-15`, `CS-64`).
//! - **Bounded Resources (`CS-37`)**: Every output ring buffer, job registry, evicted-job ring,
//!   tail-cursor table, cron search horizon, and schedule store enforces explicit memory and
//!   iteration limits.
//! - **Fail-Closed Validation (`CS-34`)**: Strict typed identifiers (`JobId`, `JobOwnerId`,
//!   `ScheduleId`, `JobGeneration`), strict status transition checks, session/owner isolation,
//!   and fail-closed cron/schema/storage validation.
//! - **Crash-Safe Scheduling**: `ScheduleStore::claim_due` atomically advances and persists
//!   schedules (via SQLite WAL `BEGIN IMMEDIATE` transactions or private `0600` atomic JSON
//!   temp-file + `sync_all` + rename) *before* prompt delivery, coalescing missed offline slots
//!   on restart so downtime never causes a replay storm.
//! - **Secret Hygiene (`CS-54`, `CS-55`, `R19`)**: Terminal escape sequences (CSI/OSC/APC/bidi)
//!   and credential patterns are scrubbed before storage, HUD projection, tool output, or `Debug`
//!   formatting.

#![forbid(unsafe_code)]
#![warn(clippy::arithmetic_side_effects)]

pub mod cron;
pub mod error;
pub mod ids;
pub mod jobs;
pub mod redaction;
pub mod ring_buffer;
pub mod schedule;
pub mod wait_tool;
pub mod widgets;

use std::sync::Arc;

pub use cron::{
    CronExpression, MAX_CALENDAR_YEAR, MAX_CRON_EXPRESSION_LEN, MAX_CRON_LIST_ITEMS,
    MAX_CRON_SEARCH_STEPS, MAX_CRON_SEARCH_YEARS, MIN_CALENDAR_YEAR, UtcDateTime, days_in_month,
    format_unix_ms_rfc3339, is_leap_year, next_utc_clock_occurrence_ms, parse_rfc3339_utc_ms,
};
pub use error::AsyncJobsError;
pub use ids::{
    JobGeneration, JobId, JobOwnerId, MAX_IDENTIFIER_LEN, ScheduleId, derive_bash_job_slug,
    derive_text_slug, sanitize_job_slug,
};
pub use jobs::{
    AsyncJobManager, AsyncJobManagerConfig, AutoBackgroundConfig, CancelOutcome,
    DEFAULT_AUTO_BACKGROUND_THRESHOLD_MS, DEFAULT_AUTO_BACKGROUND_TIMEOUT_BUFFER_MS,
    DEFAULT_CONSUMED_EVICTION_MS, DEFAULT_MAX_EVICTED_RECORDS, DEFAULT_MAX_RETAINED_JOBS,
    DEFAULT_MAX_RUNNING_JOBS, DEFAULT_RETENTION_MS, EvictedJobRecord, EvictionReason,
    ForegroundOutcome, JobCancellationSource, JobCancellationToken, JobFilter, JobKind, JobOutcome,
    JobPlacement, JobRunContext, JobSnapshot, JobSpec, JobStatus, JobsCommand, JobsCommandReport,
    JobsKillTarget, MAX_AUTO_BACKGROUND_THRESHOLD_MS, MAX_CONFIGURED_EVICTED_RECORDS,
    MAX_CONFIGURED_RETAINED_JOBS, MAX_CONFIGURED_RUNNING_JOBS, MAX_JOB_ERROR_BYTES,
    MAX_JOB_INTENT_BYTES, MAX_JOB_LABEL_BYTES, MAX_JOB_RESULT_BYTES, execute_jobs_command,
    format_duration_compact, parse_jobs_command, race_job_settlement, render_jobs_report,
    resolve_auto_background_wait_ms,
};
use oms_contracts::{ContractSlot, TrustClass};
use oms_sdk::{RpcToolServer, default_handshake_info};
use oms_wire::{WireLimits, proto::HandshakeInfo};
pub use redaction::{
    MAX_REDACTED_LITERALS, MIN_REDACTED_LITERAL_BYTES, REDACTED_MARKER, SecretRedactor,
    scrub_generic_secret_patterns, truncate_utf8_bytes,
};
pub use ring_buffer::{
    BoundedOutputRingBuffer, DEFAULT_RING_BUFFER_BYTES, DEFAULT_RING_BUFFER_LINES,
    DEFAULT_SINGLE_LINE_BYTES, MAX_CURSORS_PER_READER, MAX_RING_BUFFER_BYTES,
    MAX_RING_BUFFER_LINES, MAX_SINGLE_LINE_BYTES, MAX_TAIL_READERS, OutputBufferStats, OutputLine,
    OutputLinesPage, RingBufferConfig, TailCursorTracker,
};
pub use schedule::{
    ClaimedSchedule, CoalesceReport, CreateScheduleInput, DEFAULT_BUSY_RETRY_MS,
    DEFAULT_MAX_SCHEDULES_PER_SESSION, DEFAULT_RATE_LIMIT_RESET_GRACE_MS, DeliveryOutcome,
    HeartbeatSlashCommand, HeartbeatsManageCommand, InMemoryScheduleStore, JsonScheduleStore,
    MAX_ALLOWED_ITERATIONS, MAX_CONFIGURED_SCHEDULES_PER_SESSION, MAX_INTERVAL_MS,
    MAX_MISSED_COUNT_PER_CLAIM, MAX_PROVIDER_KEY_BYTES, MAX_RATE_LIMIT_RESET_GRACE_MS,
    MAX_SCHEDULE_ERROR_BYTES, MAX_SCHEDULE_EXPRESSION_LABEL_BYTES, MAX_SCHEDULE_LABEL_BYTES,
    MAX_SCHEDULE_PROMPT_BYTES, MAX_SCHEDULE_STORE_BYTES, MIN_INTERVAL_MS, MaxIterations,
    MissedRunPolicy, ScheduleDeliveryHost, ScheduleDeliveryMode, ScheduleOrigin,
    ScheduleSlashCommand, ScheduleStatus, ScheduleStore, ScheduleWhenError, ScheduledPromptRecord,
    Scheduler, SchedulerConfig, SqliteScheduleStore, TriggerKind, UsageWindowSnapshot,
    build_scheduled_prompt_text, format_schedule_list, format_schedule_record,
    format_schedule_status_line, parse_heartbeat_command, parse_heartbeat_trigger,
    parse_heartbeats_manage_command, parse_schedule_command, resolve_rate_limit_reset_at,
    resolve_schedule_when,
};
pub use wait_tool::{
    DEFAULT_IDLE_LADDER_STEPS_MS, DEFAULT_LADDER_RESET_MS, DEFAULT_SETTLE_COALESCE_MS,
    DEFAULT_TAIL_LINES_PER_JOB, JobElapsedTail, MAX_WAIT_JOB_IDS, MAX_WAIT_TIMEOUT_MS,
    WAIT_TOOL_ID, WaitIdleLadderConfig, WaitInput, WaitMode, WaitOutcome, WaitTool, WaitToolConfig,
    WaitToolDetails, wait_input_schema_json,
};
pub use widgets::{
    DEFAULT_JOB_LINES_SHOWN, JobLine, JobLinesHudSnapshot, JobWidgetBarItem, JobWidgetBetter,
    JobWidgetBlock, JobWidgetGridItem, JobWidgetHeadline, JobWidgetMark, JobWidgetSnapshot,
    JobWidgetStatItem, JobWidgetState, JobWidgetTone, JobWidgetTrend, JobWidgetView,
    MAX_HUD_TEXT_BYTES, MAX_JOB_LINES_SHOWN, MAX_WIDGET_BLOCK_ITEMS, MAX_WIDGET_BLOCKS,
    MAX_WIDGET_SPARK_POINTS, format_widget_number, format_widget_trend, project_job_lines_hud,
};

/// Canonical OMS module identifier advertised in `oms-module.toml` and RPC `Hello`.
pub const MODULE_ID: &str = "oms/async-jobs";

/// Canonical OMS publisher identifier advertised in `oms-module.toml`.
pub const PUBLISHER_ID: &str = "oms-dev";

/// Semantic package version of `oms-async-jobs`.
pub const MODULE_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Embedded `oms-module.toml` manifest for this module.
pub fn module_manifest_toml() -> &'static str {
    include_str!("../oms-module.toml")
}

/// Build the RPC [`HandshakeInfo`] advertised by `oms-async-jobs`.
pub fn handshake_info(limits: &WireLimits) -> HandshakeInfo {
    default_handshake_info(
        MODULE_ID,
        MODULE_VERSION,
        TrustClass::ConfinedNative,
        &[ContractSlot::Tool],
        limits,
    )
}

/// Build a ready-to-serve [`RpcToolServer`] hosting [`WaitTool`].
pub fn build_rpc_server(wait_tool: Arc<WaitTool>) -> RpcToolServer {
    let limits = WireLimits::default();
    RpcToolServer::new(handshake_info(&limits))
        .with_limits(limits)
        .with_tool(wait_tool)
}

#[cfg(test)]
mod manifest_tests {
    use oms_contracts::{CapabilitySpec, ModuleManifest, ModuleTransport};

    use super::*;

    #[test]
    fn embedded_module_manifest_parses_and_is_host_compatible() {
        let manifest = ModuleManifest::from_toml_str(module_manifest_toml()).unwrap();
        manifest.check_host_compatibility().unwrap();
        assert_eq!(manifest.module_id.as_str(), MODULE_ID);
        assert_eq!(manifest.publisher_id.as_str(), PUBLISHER_ID);
        assert_eq!(manifest.trust_class, TrustClass::ConfinedNative);
        assert_eq!(manifest.transport, ModuleTransport::NativeRpcStdio);
        assert!(manifest.entrypoint.is_some());

        let limits = WireLimits::default();
        let info = handshake_info(&limits);
        assert_eq!(info.module_id, MODULE_ID);

        let caps = &manifest.interfaces[0].capabilities;
        assert!(caps.contains(&CapabilitySpec::SessionRead {
            session_scope: None
        }));
    }
}
