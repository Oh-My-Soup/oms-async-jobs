//! Error definitions for `oms-async-jobs`.

use oms_sdk::SdkError;
use thiserror::Error;

/// Unified error type returned by `oms-async-jobs` operations.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AsyncJobsError {
    /// Identifier failed validation (empty, too long, illegal characters, or traversal).
    #[error("invalid identifier for `{field}`: {reason}")]
    InvalidIdentifier { field: &'static str, reason: String },

    /// Monotonic identifier or counter overflowed without wrapping (`CS-36`).
    #[error("numeric overflow for `{field}`")]
    NumericOverflow { field: &'static str },

    /// Caller supplied malformed arguments, invalid command syntax, or out-of-range bounds.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Cron expression failed lexical, range, step, or calendar validation.
    #[error("invalid cron expression `{expression}`: {reason}")]
    InvalidCronExpression { expression: String, reason: String },

    /// Cron expression did not match any timestamp within the bounded search horizon (`CS-37`).
    #[error("cron expression `{expression}` did not match within {horizon_years} years")]
    CronNoMatchWithinHorizon {
        expression: String,
        horizon_years: u32,
    },

    /// Requested job or schedule was not found (or not visible to this session/owner).
    #[error("not found: {0}")]
    NotFound(String),

    /// Duplicate job or schedule identifier already exists.
    #[error("already exists: {0}")]
    AlreadyExists(String),

    /// Capacity or resource bound was reached (`CS-37`).
    #[error("capacity exceeded: {0}")]
    CapacityExceeded(String),

    /// Attempted an illegal job or schedule lifecycle state transition (`CS-34`).
    #[error("invalid state transition: {0}")]
    InvalidTransition(String),

    /// Scheduled prompt execution or feature is disabled by policy.
    #[error("disabled: {0}")]
    Disabled(String),

    /// Operation was cancelled via cooperative cancellation signal.
    #[error("cancelled: {0}")]
    Cancelled(String),

    /// Durable storage (SQLite or atomic JSON) failed or detected tampering/corruption.
    #[error("storage error: {0}")]
    Storage(String),
}

impl From<AsyncJobsError> for SdkError {
    fn from(error: AsyncJobsError) -> Self {
        match error {
            AsyncJobsError::InvalidIdentifier { .. }
            | AsyncJobsError::InvalidArgument(_)
            | AsyncJobsError::InvalidCronExpression { .. }
            | AsyncJobsError::CronNoMatchWithinHorizon { .. }
            | AsyncJobsError::AlreadyExists(_)
            | AsyncJobsError::InvalidTransition(_) => Self::InvalidArgument(error.to_string()),
            AsyncJobsError::NotFound(message) => Self::NotFound(message),
            AsyncJobsError::Disabled(message) => Self::CapabilityDenied(message),
            AsyncJobsError::Cancelled(message) => Self::Cancelled(message),
            AsyncJobsError::NumericOverflow { .. }
            | AsyncJobsError::CapacityExceeded(_)
            | AsyncJobsError::Storage(_) => Self::Internal(error.to_string()),
        }
    }
}
