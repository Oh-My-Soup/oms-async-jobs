//! Typed identifiers and deterministic job slug derivation (`CS-27`, `CS-34`, `CS-36`).

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize};

use crate::error::AsyncJobsError;

/// Maximum byte length of a [`JobId`], [`JobOwnerId`], or [`ScheduleId`].
pub const MAX_IDENTIFIER_LEN: usize = 128;

const MAX_SLUG_TOKENS: usize = 2;
const MAX_SLUG_TOKEN_LEN: usize = 16;

const SHELL_PREAMBLE: &[&str] = &[
    "cd", "pushd", "popd", "export", "unset", "set", "shopt", "ulimit", "umask", "source", ".",
    "true", ":",
];

const SHELL_WRAPPERS: &[&str] = &[
    "env", "timeout", "nice", "ionice", "stdbuf", "sudo", "nohup", "setsid", "time", "command",
    "exec",
];

const RUN_SKIP_COMMANDS: &[&str] = &["cargo", "npm", "pnpm", "yarn", "bun", "uv", "deno", "just"];

const TITLE_STOP_WORDS: &[&str] = &[
    "a", "an", "the", "of", "in", "on", "to", "for", "and", "or", "with", "from", "by", "at", "is",
    "be",
];

fn validate_slug_id(field: &'static str, raw: &str) -> Result<(), AsyncJobsError> {
    if raw.is_empty() {
        return Err(AsyncJobsError::InvalidIdentifier {
            field,
            reason: "must not be empty".to_owned(),
        });
    }
    if raw.len() > MAX_IDENTIFIER_LEN {
        return Err(AsyncJobsError::InvalidIdentifier {
            field,
            reason: format!("length {} exceeds max {MAX_IDENTIFIER_LEN}", raw.len()),
        });
    }
    if raw.starts_with('-') || raw.starts_with('.') {
        return Err(AsyncJobsError::InvalidIdentifier {
            field,
            reason: "must not begin with `-` or `.`".to_owned(),
        });
    }
    if raw.contains("..") {
        return Err(AsyncJobsError::InvalidIdentifier {
            field,
            reason: "must not contain `..`".to_owned(),
        });
    }
    if !raw
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(AsyncJobsError::InvalidIdentifier {
            field,
            reason: "must contain only ASCII alphanumeric characters, `-`, `_`, or `.`".to_owned(),
        });
    }
    Ok(())
}

/// Validated typed identifier for an async background job (`CS-27`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct JobId(String);

impl JobId {
    /// Validate and construct a [`JobId`].
    pub fn new(value: impl Into<String>) -> Result<Self, AsyncJobsError> {
        let raw = value.into();
        validate_slug_id("job_id", &raw)?;
        Ok(Self(raw))
    }

    /// Borrow the underlying identifier text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for JobId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for JobId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::new(raw).map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for JobId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Validated typed identifier for the agent or caller owning a job (`CS-27`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct JobOwnerId(String);

impl JobOwnerId {
    /// Validate and construct a [`JobOwnerId`].
    pub fn new(value: impl Into<String>) -> Result<Self, AsyncJobsError> {
        let raw = value.into();
        if raw.is_empty() {
            return Err(AsyncJobsError::InvalidIdentifier {
                field: "owner_id",
                reason: "must not be empty".to_owned(),
            });
        }
        if raw.len() > MAX_IDENTIFIER_LEN {
            return Err(AsyncJobsError::InvalidIdentifier {
                field: "owner_id",
                reason: format!("length {} exceeds max {MAX_IDENTIFIER_LEN}", raw.len()),
            });
        }
        if raw.trim() != raw {
            return Err(AsyncJobsError::InvalidIdentifier {
                field: "owner_id",
                reason: "must not have leading or trailing whitespace".to_owned(),
            });
        }
        if raw.bytes().any(|byte| byte < 0x20 || byte == 0x7F) {
            return Err(AsyncJobsError::InvalidIdentifier {
                field: "owner_id",
                reason: "must not contain ASCII control characters or NUL".to_owned(),
            });
        }
        Ok(Self(raw))
    }

    /// Borrow the underlying owner identifier.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for JobOwnerId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for JobOwnerId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::new(raw).map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for JobOwnerId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Validated typed identifier for a persisted scheduled prompt or heartbeat (`CS-27`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct ScheduleId(String);

impl ScheduleId {
    /// Validate and construct a [`ScheduleId`].
    pub fn new(value: impl Into<String>) -> Result<Self, AsyncJobsError> {
        let raw = value.into();
        validate_slug_id("schedule_id", &raw)?;
        Ok(Self(raw))
    }

    /// Borrow the underlying schedule identifier.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for ScheduleId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for ScheduleId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::new(raw).map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for ScheduleId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Monotonic non-wrapping generation counter for registered jobs (`CS-36`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JobGeneration(u64);

impl JobGeneration {
    /// First non-zero job generation (`1`).
    pub const fn initial() -> Self {
        Self(1)
    }

    /// Construct from a raw `u64` value (must be non-zero for live jobs).
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Return the underlying raw `u64`.
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Advance to the next generation without wrapping (`CS-36`).
    pub fn checked_next(self) -> Result<Self, AsyncJobsError> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or(AsyncJobsError::NumericOverflow {
                field: "job_generation",
            })
    }
}

impl fmt::Display for JobGeneration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "gen:{}", self.0)
    }
}

/// Derive a 1-to-2 token lowercase kebab slug from a shell command (e.g. `cargo-test`).
pub fn derive_bash_job_slug(command: &str) -> String {
    let mut tokens: Vec<&str> = Vec::new();
    for segment in command.split(['\n', ';', '|', '&']) {
        let parts: Vec<&str> = segment.split_whitespace().collect();
        if parts.is_empty() {
            continue;
        }
        let mut cursor = 0usize;
        while let Some(token) = parts.get(cursor).copied() {
            if is_env_assignment(token) {
                cursor = cursor.saturating_add(1);
                continue;
            }
            let base = basename_stem(token);
            if SHELL_PREAMBLE.contains(&base) {
                cursor = parts.len();
                break;
            }
            if SHELL_WRAPPERS.contains(&base) {
                cursor = cursor.saturating_add(1);
                while let Some(arg) = parts.get(cursor).copied() {
                    if arg.starts_with('-') || is_env_assignment(arg) {
                        cursor = cursor.saturating_add(1);
                    } else {
                        break;
                    }
                }
                continue;
            }
            break;
        }
        if let Some(rest) = parts.get(cursor..) {
            if !rest.is_empty() {
                tokens.extend_from_slice(rest);
                break;
            }
        }
    }

    let Some(first_raw) = tokens.first().copied() else {
        return "bash".to_owned();
    };
    let primary_parts = split_slug_tokens(basename_stem(first_raw));
    let Some(primary) = primary_parts.first() else {
        return "sh".to_owned();
    };
    if let Some(second_from_primary) = primary_parts.get(1) {
        return format!("{primary}-{second_from_primary}");
    }

    let mut skipped_run = false;
    for raw_arg in tokens.iter().skip(1).copied() {
        if raw_arg.starts_with('-') || raw_arg.starts_with('+') {
            continue;
        }
        if !skipped_run && raw_arg == "run" && RUN_SKIP_COMMANDS.contains(&primary.as_str()) {
            skipped_run = true;
            continue;
        }
        if raw_arg.contains("://") || raw_arg.contains('=') {
            break;
        }
        let source = basename_stem(raw_arg);
        if let Some(candidate) = split_slug_tokens(source).into_iter().next() {
            if !candidate.bytes().all(|byte| byte.is_ascii_digit()) && candidate != *primary {
                return format!("{primary}-{candidate}");
            }
        }
        break;
    }

    primary.clone()
}

/// Derive a 1-to-2 token lowercase kebab slug from short human text or a job label.
pub fn derive_text_slug(text: &str) -> String {
    let raw = split_slug_tokens(text);
    let filtered: Vec<String> = raw
        .iter()
        .filter(|word| !TITLE_STOP_WORDS.contains(&word.as_str()))
        .cloned()
        .collect();
    let words = if filtered.is_empty() { raw } else { filtered };
    let mut chosen: Vec<String> = Vec::with_capacity(MAX_SLUG_TOKENS);
    for word in words {
        if chosen.contains(&word) {
            continue;
        }
        chosen.push(word);
        if chosen.len() == MAX_SLUG_TOKENS {
            break;
        }
    }
    chosen.join("-")
}

/// Normalize a caller-supplied slug hint into a bounded lowercase kebab slug.
pub fn sanitize_job_slug(slug: &str) -> Option<String> {
    let parts: Vec<String> = split_slug_tokens(slug)
        .into_iter()
        .take(MAX_SLUG_TOKENS)
        .collect();
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("-"))
    }
}

fn is_env_assignment(token: &str) -> bool {
    let Some((name, _value)) = token.split_once('=') else {
        return false;
    };
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn basename_stem(raw: &str) -> &str {
    let trimmed = raw.trim_end_matches('/');
    let base = trimmed.rsplit('/').next().unwrap_or(trimmed);
    let base = base.rsplit('\\').next().unwrap_or(base);
    match base.rsplit_once('.') {
        Some((stem, _ext)) if !stem.is_empty() => stem,
        _ => base,
    }
}

fn split_slug_tokens(text: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() {
            if current.len() < MAX_SLUG_TOKEN_LEN {
                current.push(ch.to_ascii_lowercase());
            }
        } else if !current.is_empty() {
            tokens.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_identifiers_reject_empty_traversal_leading_dash_and_oversized_inputs() {
        assert!(JobId::new("").is_err());
        assert!(JobId::new("-flag").is_err());
        assert!(JobId::new(".hidden").is_err());
        assert!(JobId::new("a..b").is_err());
        assert!(JobId::new("dir/file").is_err());
        assert!(JobId::new("a".repeat(MAX_IDENTIFIER_LEN + 1)).is_err());
        assert_eq!(JobId::new("cargo-test-2").unwrap().as_str(), "cargo-test-2");

        assert!(ScheduleId::new("").is_err());
        assert!(ScheduleId::new("--cancel").is_err());
        assert_eq!(ScheduleId::new("hb-1").unwrap().as_str(), "hb-1");

        assert!(JobOwnerId::new(" lead ").is_err());
        assert!(JobOwnerId::new("bad\0owner").is_err());
        assert_eq!(JobOwnerId::new("Main").unwrap().as_str(), "Main");
    }

    #[test]
    fn bash_job_slug_unwraps_preamble_and_wrappers() {
        assert_eq!(
            derive_bash_job_slug("cd /tmp && RUST_LOG=info env cargo test --workspace"),
            "cargo-test"
        );
        assert_eq!(
            derive_bash_job_slug("npm run build -- --watch"),
            "npm-build"
        );
        assert_eq!(
            derive_text_slug("Run the integration tests"),
            "run-integration"
        );
    }
}
