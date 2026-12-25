//! Auto-backgrounding threshold calculation and foreground settlement racing (`P1-24`).

use std::{future::Future, time::Duration};

use serde::{Deserialize, Serialize};

use crate::{
    error::AsyncJobsError,
    jobs::{JobCancellationToken, JobOutcome, JobSnapshot},
};

/// Default foreground auto-backgrounding threshold (60 seconds).
pub const DEFAULT_AUTO_BACKGROUND_THRESHOLD_MS: u64 = 60_000;
/// Hard upper bound on configurable auto-backgrounding threshold (24 hours, `CS-37`).
pub const MAX_AUTO_BACKGROUND_THRESHOLD_MS: u64 = 24 * 60 * 60 * 1_000;
/// Default safety margin subtracted from a caller's own timeout so a promoted job still has time to run.
pub const DEFAULT_AUTO_BACKGROUND_TIMEOUT_BUFFER_MS: u64 = 1_000;

/// Configuration for automatic foreground-to-background job promotion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoBackgroundConfig {
    /// Foreground wait window in milliseconds before promoting a still-running job to background.
    ///
    /// A value of `0` promotes immediately to background.
    pub threshold_ms: u64,
    /// Safety buffer reserved below a caller's explicit timeout.
    pub timeout_buffer_ms: u64,
}

impl Default for AutoBackgroundConfig {
    fn default() -> Self {
        Self {
            threshold_ms: DEFAULT_AUTO_BACKGROUND_THRESHOLD_MS,
            timeout_buffer_ms: DEFAULT_AUTO_BACKGROUND_TIMEOUT_BUFFER_MS,
        }
    }
}

impl AutoBackgroundConfig {
    /// Create a configuration with a custom foreground threshold (in milliseconds).
    pub const fn with_threshold_ms(threshold_ms: u64) -> Self {
        Self {
            threshold_ms,
            timeout_buffer_ms: DEFAULT_AUTO_BACKGROUND_TIMEOUT_BUFFER_MS,
        }
    }

    /// Validate configured bounds fail-closed (`CS-34`, `CS-37`).
    pub fn validate(self) -> Result<Self, AsyncJobsError> {
        if self.threshold_ms > MAX_AUTO_BACKGROUND_THRESHOLD_MS {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "auto_background threshold_ms {} exceeds max {MAX_AUTO_BACKGROUND_THRESHOLD_MS}",
                self.threshold_ms
            )));
        }
        if self.timeout_buffer_ms > MAX_AUTO_BACKGROUND_THRESHOLD_MS {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "auto_background timeout_buffer_ms {} exceeds max {MAX_AUTO_BACKGROUND_THRESHOLD_MS}",
                self.timeout_buffer_ms
            )));
        }
        Ok(self)
    }
}

/// Compute the effective foreground wait window before promoting a job to the background.
///
/// Bounded by `timeout_ms.saturating_sub(config.timeout_buffer_ms)` when the caller supplies a
/// finite command timeout so a newly promoted job retains time to finish. Returns `0` when
/// immediate backgrounding is configured.
pub fn resolve_auto_background_wait_ms(
    config: AutoBackgroundConfig,
    timeout_ms: Option<u64>,
) -> u64 {
    match timeout_ms {
        None => config.threshold_ms,
        Some(limit) => config
            .threshold_ms
            .min(limit.saturating_sub(config.timeout_buffer_ms)),
    }
}

/// Result of racing a newly spawned job against the auto-background threshold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForegroundOutcome {
    /// The job finished within the foreground window and was not promoted to background.
    Settled {
        snapshot: JobSnapshot,
        outcome: JobOutcome,
    },
    /// The foreground window elapsed (or was `0`); the job is now running in the background.
    Backgrounded {
        snapshot: JobSnapshot,
        foreground_window_spent: bool,
    },
    /// External cancellation arrived before settlement or promotion.
    Cancelled { snapshot: JobSnapshot },
}

/// Low-level settlement race outcome before manager promotion bookkeeping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettlementRaceResult<T> {
    Settled(T),
    ImmediateBackground,
    ThresholdElapsed,
    Cancelled,
}

/// Race a job settlement future against `threshold_ms` and an optional cancellation token.
pub async fn race_job_settlement<T, F>(
    settlement: F,
    threshold_ms: Option<u64>,
    mut cancel: Option<JobCancellationToken>,
) -> SettlementRaceResult<T>
where
    F: Future<Output = T>,
{
    if cancel
        .as_ref()
        .is_some_and(JobCancellationToken::is_cancelled)
    {
        return SettlementRaceResult::Cancelled;
    }
    if threshold_ms == Some(0) {
        return SettlementRaceResult::ImmediateBackground;
    }

    tokio::pin!(settlement);

    let sleep_future = async {
        match threshold_ms {
            Some(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(sleep_future);

    let cancel_future = async {
        match cancel.as_mut() {
            Some(token) => token.cancelled().await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(cancel_future);

    tokio::select! {
        biased;
        () = &mut cancel_future => SettlementRaceResult::Cancelled,
        output = &mut settlement => SettlementRaceResult::Settled(output),
        () = &mut sleep_future => SettlementRaceResult::ThresholdElapsed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_auto_background_wait_respects_threshold_and_timeout_buffer() {
        let cfg = AutoBackgroundConfig::default();
        assert_eq!(resolve_auto_background_wait_ms(cfg, None), 60_000);
        assert_eq!(resolve_auto_background_wait_ms(cfg, Some(120_000)), 60_000);
        assert_eq!(resolve_auto_background_wait_ms(cfg, Some(15_000)), 14_000);
        assert_eq!(resolve_auto_background_wait_ms(cfg, Some(500)), 0);

        let immediate = AutoBackgroundConfig::with_threshold_ms(0);
        assert_eq!(resolve_auto_background_wait_ms(immediate, Some(30_000)), 0);
    }
}
