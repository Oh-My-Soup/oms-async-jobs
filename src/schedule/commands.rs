//! `/schedule`, `/heartbeat`, and `/heartbeats` command parsers, prompt wrappers, and formatters.

use serde::{Deserialize, Serialize};

use crate::{
    cron::{
        CronExpression, format_unix_ms_rfc3339, next_utc_clock_occurrence_ms, parse_rfc3339_utc_ms,
    },
    error::AsyncJobsError,
    jobs::command::format_duration_compact,
    redaction::truncate_utf8_bytes,
    schedule::{
        DEFAULT_RATE_LIMIT_RESET_GRACE_MS, MAX_INTERVAL_MS, MIN_INTERVAL_MS, MaxIterations,
        ScheduleDeliveryMode, ScheduleOrigin, ScheduleStatus, ScheduledPromptRecord, TriggerKind,
    },
};

const ONE_SECOND_MS: u64 = 1_000;
const ONE_MINUTE_MS: u64 = 60_000;
const ONE_HOUR_MS: u64 = 3_600_000;
const ONE_DAY_MS: u64 = 86_400_000;

/// Parsed `/schedule` slash command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ScheduleSlashCommand {
    /// `/schedule` or `/schedule list`
    List,
    /// `/schedule cancel <id|all>`
    Cancel { target: String },
    /// `/schedule pause <id|all>`
    Pause { target: String },
    /// `/schedule resume <id|all>`
    Resume { target: String },
    /// `/schedule <when> <prompt>`
    Add { when: String, prompt: String },
}

/// Parsed `/heartbeat` slash command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum HeartbeatSlashCommand {
    /// `/heartbeat` or `/heartbeat status`
    Status,
    /// `/heartbeat <schedule> <prompt> [--steer|--follow-up] [--max-iterations N]`
    Set {
        schedule_text: String,
        prompt: String,
        delivery_mode: Option<ScheduleDeliveryMode>,
        max_iterations: Option<MaxIterations>,
    },
}

/// Parsed `/heartbeats` management command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum HeartbeatsManageCommand {
    List,
    Pause { target: String },
    Resume { target: String },
    Cancel { target: String },
}

/// Error returned when resolving `/schedule <when>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleWhenError {
    /// Syntax or range error in the `<when>` token.
    Invalid(String),
    /// Caller requested `reset`/`limit`, but no future provider rate-limit reset is known.
    UnknownReset(String),
}

/// Parse `/schedule [list | cancel <id|all> | pause <id|all> | resume <id|all> | <when> <prompt>]`.
pub fn parse_schedule_command(args: &str) -> Result<ScheduleSlashCommand, AsyncJobsError> {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        return Ok(ScheduleSlashCommand::List);
    }
    let (head, rest) = split_first_token(trimmed);
    if head.eq_ignore_ascii_case("list") {
        if !rest.is_empty() {
            return Err(AsyncJobsError::InvalidArgument(
                "usage: /schedule [list | cancel <id|all> | pause <id|all> | resume <id|all> | <when> <prompt>]"
                    .to_owned(),
            ));
        }
        return Ok(ScheduleSlashCommand::List);
    }
    if head.eq_ignore_ascii_case("cancel") {
        if rest.is_empty() {
            return Err(AsyncJobsError::InvalidArgument(
                "usage: /schedule cancel <id|all>".to_owned(),
            ));
        }
        return Ok(ScheduleSlashCommand::Cancel {
            target: rest.to_owned(),
        });
    }
    if head.eq_ignore_ascii_case("pause") {
        if rest.is_empty() {
            return Err(AsyncJobsError::InvalidArgument(
                "usage: /schedule pause <id|all>".to_owned(),
            ));
        }
        return Ok(ScheduleSlashCommand::Pause {
            target: rest.to_owned(),
        });
    }
    if head.eq_ignore_ascii_case("resume") {
        if rest.is_empty() {
            return Err(AsyncJobsError::InvalidArgument(
                "usage: /schedule resume <id|all>".to_owned(),
            ));
        }
        return Ok(ScheduleSlashCommand::Resume {
            target: rest.to_owned(),
        });
    }
    if rest.is_empty() {
        return Err(AsyncJobsError::InvalidArgument(
            "usage: /schedule <2h30m|14:05|reset|RFC3339> <prompt>".to_owned(),
        ));
    }
    Ok(ScheduleSlashCommand::Add {
        when: head.to_owned(),
        prompt: rest.to_owned(),
    })
}

/// Resolve `/schedule`'s `<when>` into a concrete [`TriggerKind`].
///
/// Accepts:
/// - `reset` / `limit` -> [`TriggerKind::RateLimitReset`] using `rate_limit_reset_unix_ms` + grace
/// - Compound duration (`2h30m`, `45m`, `1d`, `90s`) -> [`TriggerKind::OneShot`]
/// - UTC clock time (`14:05`, `9pm`, `7:30am`) -> [`TriggerKind::OneShot`] at next occurrence
/// - Explicit RFC-3339 UTC timestamp (`2026-12-26T09:00:00Z`) -> [`TriggerKind::OneShot`]
pub fn resolve_schedule_when(
    when: &str,
    now_unix_ms: u64,
    rate_limit_reset_unix_ms: Option<u64>,
    provider_key: Option<String>,
) -> Result<TriggerKind, ScheduleWhenError> {
    let token = when.trim();
    if token.is_empty() {
        return Err(ScheduleWhenError::Invalid(
            "schedule time cannot be empty".to_owned(),
        ));
    }
    if token.eq_ignore_ascii_case("reset") || token.eq_ignore_ascii_case("limit") {
        let Some(reset_at) = rate_limit_reset_unix_ms.filter(|&ts| ts > now_unix_ms) else {
            return Err(ScheduleWhenError::UnknownReset(
                "no future provider rate-limit reset time is known; specify a duration (e.g. 2h30m) or UTC clock time (e.g. 14:05)"
                    .to_owned(),
            ));
        };
        return Ok(TriggerKind::RateLimitReset {
            provider_key,
            reset_at_unix_ms: Some(reset_at),
            grace_ms: DEFAULT_RATE_LIMIT_RESET_GRACE_MS,
        });
    }

    if let Some(duration_ms) = parse_compound_duration_ms(token) {
        if duration_ms == 0 {
            return Err(ScheduleWhenError::Invalid(
                "duration must be greater than zero".to_owned(),
            ));
        }
        let fire_at = now_unix_ms.checked_add(duration_ms).ok_or_else(|| {
            ScheduleWhenError::Invalid("duration overflows timestamp range".to_owned())
        })?;
        return Ok(TriggerKind::OneShot {
            fire_at_unix_ms: fire_at,
        });
    }

    if let Some((hour, minute)) = parse_clock_time(token)? {
        let fire_at = next_utc_clock_occurrence_ms(now_unix_ms, hour, minute)
            .map_err(|error| ScheduleWhenError::Invalid(error.to_string()))?;
        return Ok(TriggerKind::OneShot {
            fire_at_unix_ms: fire_at,
        });
    }

    if token.contains('T') || token.contains('t') {
        let ts = parse_rfc3339_utc_ms(token)
            .map_err(|error| ScheduleWhenError::Invalid(error.to_string()))?;
        if ts <= now_unix_ms {
            return Err(ScheduleWhenError::Invalid(
                "scheduled timestamp must be in the future".to_owned(),
            ));
        }
        return Ok(TriggerKind::OneShot {
            fire_at_unix_ms: ts,
        });
    }

    Err(ScheduleWhenError::Invalid(format!(
        "unknown schedule time `{token}`; use a duration (2h30m), UTC clock time (14:05), RFC-3339 timestamp, or `reset`"
    )))
}

/// Parse `/heartbeat` arguments:
/// - `""` or `"status"` -> `Status`
/// - `<schedule> <prompt> [--steer|--follow-up|--deliver <mode>] [--max-iterations <N>]` -> `Set`
pub fn parse_heartbeat_command(args: &str) -> Result<HeartbeatSlashCommand, AsyncJobsError> {
    let (cleaned_rest, delivery_mode, max_iterations) = extract_heartbeat_flags(args.trim())?;
    if cleaned_rest.is_empty() || cleaned_rest.eq_ignore_ascii_case("status") {
        return Ok(HeartbeatSlashCommand::Status);
    }

    let (schedule_text, prompt_raw) = consume_leading_heartbeat_schedule(&cleaned_rest)?;
    let prompt = strip_matching_quotes(prompt_raw.trim()).trim().to_owned();
    if prompt.is_empty() {
        return Err(AsyncJobsError::InvalidArgument(
            "usage: /heartbeat <interval|cron|in N|at ISO|reset> <prompt> [--steer|--follow-up] [--max-iterations N]"
                .to_owned(),
        ));
    }
    Ok(HeartbeatSlashCommand::Set {
        schedule_text,
        prompt,
        delivery_mode,
        max_iterations,
    })
}

/// Parse `/heartbeats [list|pause|resume|cancel] [id|all]`.
pub fn parse_heartbeats_manage_command(
    args: &str,
) -> Result<HeartbeatsManageCommand, AsyncJobsError> {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        return Ok(HeartbeatsManageCommand::List);
    }
    let (verb, rest) = split_first_token(trimmed);
    if verb.eq_ignore_ascii_case("list") {
        if !rest.is_empty() {
            return Err(AsyncJobsError::InvalidArgument(
                "usage: /heartbeats [list|pause|resume|cancel] [id|all]".to_owned(),
            ));
        }
        return Ok(HeartbeatsManageCommand::List);
    }
    if rest.is_empty() {
        return Err(AsyncJobsError::InvalidArgument(format!(
            "usage: /heartbeats {verb} <id|all>"
        )));
    }
    if verb.eq_ignore_ascii_case("pause") {
        return Ok(HeartbeatsManageCommand::Pause {
            target: rest.to_owned(),
        });
    }
    if verb.eq_ignore_ascii_case("resume") {
        return Ok(HeartbeatsManageCommand::Resume {
            target: rest.to_owned(),
        });
    }
    if verb.eq_ignore_ascii_case("cancel") {
        return Ok(HeartbeatsManageCommand::Cancel {
            target: rest.to_owned(),
        });
    }
    Err(AsyncJobsError::InvalidArgument(
        "usage: /heartbeats [list|pause|resume|cancel] [id|all]".to_owned(),
    ))
}

/// Parse a heartbeat schedule string into `(TriggerKind, normalized_expression_label)`.
///
/// Accepts `in N <unit>`, `at <RFC3339>`, `every N <unit>`, `each N <unit>`, `reset`,
/// `@hourly`/`@daily`/`@weekly`/`@monthly`/`@yearly`, and 5-field cron expressions.
pub fn parse_heartbeat_trigger(
    schedule_text: &str,
    now_unix_ms: u64,
    rate_limit_reset_unix_ms: Option<u64>,
    provider_key: Option<String>,
) -> Result<(TriggerKind, String), AsyncJobsError> {
    let text = strip_matching_quotes(schedule_text.trim()).trim();
    if text.is_empty() {
        return Err(AsyncJobsError::InvalidArgument(
            "schedule expression cannot be empty".to_owned(),
        ));
    }

    if text.eq_ignore_ascii_case("reset") || text.eq_ignore_ascii_case("limit") {
        let trigger = TriggerKind::RateLimitReset {
            provider_key,
            reset_at_unix_ms: rate_limit_reset_unix_ms.filter(|&ts| ts > now_unix_ms),
            grace_ms: DEFAULT_RATE_LIMIT_RESET_GRACE_MS,
        };
        trigger.validate()?;
        return Ok((trigger, "reset".to_owned()));
    }

    let lower = text.to_ascii_lowercase();
    if let Some(rest) = lower.strip_prefix("in ") {
        let duration_ms = parse_single_amount_unit(rest.trim())?;
        if duration_ms == 0 {
            return Err(AsyncJobsError::InvalidArgument(
                "one-shot duration must be greater than zero".to_owned(),
            ));
        }
        let fire_at =
            now_unix_ms
                .checked_add(duration_ms)
                .ok_or(AsyncJobsError::NumericOverflow {
                    field: "fire_at_unix_ms",
                })?;
        return Ok((
            TriggerKind::OneShot {
                fire_at_unix_ms: fire_at,
            },
            text.to_owned(),
        ));
    }

    if let Some(rest) = lower
        .strip_prefix("every ")
        .or_else(|| lower.strip_prefix("each "))
    {
        let interval_ms = parse_single_amount_unit(rest.trim())?;
        if !(MIN_INTERVAL_MS..=MAX_INTERVAL_MS).contains(&interval_ms) {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "recurring interval must be between {} and {}",
                format_duration_compact(MIN_INTERVAL_MS),
                format_duration_compact(MAX_INTERVAL_MS)
            )));
        }
        return Ok((TriggerKind::Interval { interval_ms }, text.to_owned()));
    }

    if lower.starts_with("at ") {
        let iso_str = text.get(3..).unwrap_or("").trim();
        let ts = parse_rfc3339_utc_ms(iso_str)?;
        if ts <= now_unix_ms {
            return Err(AsyncJobsError::InvalidArgument(
                "one-shot `at <timestamp>` must be in the future".to_owned(),
            ));
        }
        return Ok((
            TriggerKind::OneShot {
                fire_at_unix_ms: ts,
            },
            text.to_owned(),
        ));
    }

    let cron = CronExpression::parse(text)?;
    let normalized = cron.as_str().to_owned();
    Ok((
        TriggerKind::Cron {
            expression: normalized.clone(),
        },
        normalized,
    ))
}

/// Build the delivered prompt text for a claimed [`ScheduledPromptRecord`].
///
/// `/schedule` prompts go verbatim as the user's words; `/heartbeat` prompts are wrapped so the
/// model clearly knows the turn was machine-triggered.
pub fn build_scheduled_prompt_text(record: &ScheduledPromptRecord) -> String {
    if record.origin == ScheduleOrigin::Schedule {
        return record.prompt.clone();
    }
    let name = record.label.as_deref().unwrap_or(record.id.as_str());
    format!(
        "[Scheduled prompt \"{name}\" ({}) fired (run #{}). This is an automated heartbeat, not a live user message; there may be nobody watching. Act on the instruction below, then end your turn.]\n{}",
        record.expression_label, record.run_count, record.prompt
    )
}

/// Format a single-line summary for `/heartbeat` and `/heartbeats list`.
pub fn format_schedule_record(record: &ScheduledPromptRecord) -> String {
    let next = record
        .next_fire_at_unix_ms
        .and_then(|ts| format_unix_ms_rfc3339(ts).ok())
        .unwrap_or_else(|| "-".to_owned());
    let last = record
        .last_fired_at_unix_ms
        .and_then(|ts| format_unix_ms_rfc3339(ts).ok())
        .unwrap_or_else(|| "-".to_owned());
    let single_line_prompt = record
        .prompt
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let (preview, _) = truncate_utf8_bytes(&single_line_prompt, 60);
    let label_part = record
        .label
        .as_deref()
        .map_or_default(|label| format!(" \"{label}\""));
    let cap_part = record
        .max_iterations
        .map_or_default(|limit| format!("/{limit}"));
    let error_part = record
        .last_error
        .as_deref()
        .map_or_default(|err| format!(" error={err}"));
    format!(
        "{} {}{label_part} [{}, {}] next={next} last={last} runs={}{cap_part} — {preview}{error_part}",
        record.id, record.status, record.expression_label, record.delivery_mode, record.run_count
    )
}

/// Format a multi-line listing of scheduled prompts.
pub fn format_schedule_list(records: &[ScheduledPromptRecord], now_unix_ms: u64) -> String {
    if records.is_empty() {
        return "No scheduled prompts. Create one with /schedule <2h30m|14:05|reset> <prompt> or /heartbeat <interval|cron> <prompt>."
            .to_owned();
    }
    let mut rows = Vec::with_capacity(records.len().saturating_add(2));
    for record in records {
        let when = match (record.status, record.next_fire_at_unix_ms) {
            (ScheduleStatus::Active, Some(due)) => {
                let remaining = due.saturating_sub(now_unix_ms);
                let utc = format_unix_ms_rfc3339(due).unwrap_or_else(|_| due.to_string());
                if remaining > 0 {
                    format!("{utc} (in {})", format_duration_compact(remaining))
                } else {
                    format!("{utc} (due now)")
                }
            }
            (ScheduleStatus::Active, None) => "awaiting trigger".to_owned(),
            (other, _) => other.as_str().to_owned(),
        };
        let recurring = if record.trigger.is_recurring() {
            format!(" [{}]", record.expression_label)
        } else {
            String::new()
        };
        let preview_raw = record
            .prompt
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let (preview, _) = truncate_utf8_bytes(&preview_raw, 80);
        rows.push(format!("{}  {when}{recurring}  {preview}", record.id));
    }
    rows.push(String::new());
    rows.push(
        "Cancel one with /schedule cancel <id>, or all with /schedule cancel all.".to_owned(),
    );
    rows.join("\n")
}

/// Format a compact single-line status indicator for the TUI status bar.
pub fn format_schedule_status_line(
    records: &[ScheduledPromptRecord],
    now_unix_ms: u64,
) -> Option<String> {
    let mut active_count = 0usize;
    let mut earliest_due: Option<u64> = None;
    for record in records {
        if record.status != ScheduleStatus::Active {
            continue;
        }
        let Some(due) = record.next_fire_at_unix_ms else {
            continue;
        };
        active_count = active_count.saturating_add(1);
        earliest_due = Some(earliest_due.map_or(due, |prev| prev.min(due)));
    }
    let due = earliest_due?;
    let when = if due > now_unix_ms {
        format!(
            "in {}",
            format_duration_compact(due.saturating_sub(now_unix_ms))
        )
    } else {
        "due".to_owned()
    };
    if active_count == 1 {
        Some(format!("scheduled ({when})"))
    } else {
        Some(format!("{active_count} scheduled · next {when}"))
    }
}

fn split_first_token(text: &str) -> (&str, &str) {
    match text.find(char::is_whitespace) {
        Some(pos) => (
            text.get(..pos).unwrap_or(""),
            text.get(pos..).unwrap_or("").trim(),
        ),
        None => (text, ""),
    }
}

fn strip_matching_quotes(value: &str) -> &str {
    let bytes = value.as_bytes();
    if bytes.len() >= 2 {
        if let (Some(&first), Some(&last)) = (bytes.first(), bytes.last()) {
            if (first == b'"' && last == b'"') || (first == b'\'' && last == b'\'') {
                if let Some(inner) = value.get(1..value.len().saturating_sub(1)) {
                    if !inner.as_bytes().contains(&first) {
                        return inner;
                    }
                }
            }
        }
    }
    value
}

fn parse_compound_duration_ms(token: &str) -> Option<u64> {
    if token.is_empty() {
        return None;
    }
    let mut cursor = 0usize;
    let bytes = token.as_bytes();
    let mut total_ms = 0u64;
    let mut matched_any = false;
    while cursor < bytes.len() {
        let num_start = cursor;
        while bytes.get(cursor).is_some_and(u8::is_ascii_digit) {
            cursor = cursor.saturating_add(1);
        }
        if cursor == num_start {
            return None;
        }
        let amount = token.get(num_start..cursor)?.parse::<u64>().ok()?;
        let unit_start = cursor;
        while bytes.get(cursor).is_some_and(u8::is_ascii_alphabetic) {
            cursor = cursor.saturating_add(1);
        }
        if cursor == unit_start {
            return None;
        }
        let unit = token.get(unit_start..cursor)?;
        let unit_ms = unit_to_ms(unit)?;
        let part_ms = amount.checked_mul(unit_ms)?;
        total_ms = total_ms.checked_add(part_ms)?;
        matched_any = true;
    }
    matched_any.then_some(total_ms)
}

fn parse_single_amount_unit(text: &str) -> Result<u64, AsyncJobsError> {
    let trimmed = text.trim();
    let digits_len = trimmed.bytes().take_while(u8::is_ascii_digit).count();
    if digits_len == 0 {
        return Err(AsyncJobsError::InvalidArgument(format!(
            "expected numeric duration in `{text}`"
        )));
    }
    let amount = trimmed
        .get(..digits_len)
        .unwrap_or("")
        .parse::<u64>()
        .map_err(|_err| AsyncJobsError::InvalidArgument(format!("invalid duration `{text}`")))?;
    let unit = trimmed.get(digits_len..).unwrap_or("").trim();
    let unit_ms = unit_to_ms(unit).ok_or_else(|| {
        AsyncJobsError::InvalidArgument(format!("unsupported duration unit `{unit}` in `{text}`"))
    })?;
    amount
        .checked_mul(unit_ms)
        .ok_or(AsyncJobsError::NumericOverflow {
            field: "duration_ms",
        })
}

fn unit_to_ms(unit: &str) -> Option<u64> {
    match unit.to_ascii_lowercase().as_str() {
        "s" | "sec" | "secs" | "second" | "seconds" => Some(ONE_SECOND_MS),
        "m" | "min" | "mins" | "minute" | "minutes" => Some(ONE_MINUTE_MS),
        "h" | "hr" | "hrs" | "hour" | "hours" => Some(ONE_HOUR_MS),
        "d" | "day" | "days" => Some(ONE_DAY_MS),
        _ => None,
    }
}

fn parse_clock_time(token: &str) -> Result<Option<(u8, u8)>, ScheduleWhenError> {
    let lower = token.to_ascii_lowercase();
    let (core, meridiem) = if let Some(prefix) = lower.strip_suffix("am") {
        (prefix.trim(), Some(false))
    } else if let Some(prefix) = lower.strip_suffix("pm") {
        (prefix.trim(), Some(true))
    } else {
        (lower.as_str(), None)
    };

    if !core.contains(':') && meridiem.is_none() {
        return Ok(None);
    }

    let (hour_raw, minute_raw) = match core.split_once(':') {
        Some((hour_part, min_part)) => (hour_part, Some(min_part)),
        None => (core, None),
    };
    if hour_raw.is_empty()
        || hour_raw.len() > 2
        || !hour_raw.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Ok(None);
    }
    let mut hour = hour_raw
        .parse::<u8>()
        .map_err(|_err| ScheduleWhenError::Invalid(format!("invalid clock hour `{token}`")))?;
    let minute = match minute_raw {
        Some(min_str) => {
            if min_str.len() != 2 || !min_str.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(ScheduleWhenError::Invalid(format!(
                    "`{token}` is not a valid clock time"
                )));
            }
            min_str.parse::<u8>().map_err(|_err| {
                ScheduleWhenError::Invalid(format!("`{token}` is not a valid clock time"))
            })?
        }
        None => 0,
    };

    if let Some(is_pm) = meridiem {
        if !(1..=12).contains(&hour) {
            return Err(ScheduleWhenError::Invalid(format!(
                "`{token}` is not a valid 12-hour clock time"
            )));
        }
        hour = (hour % 12).saturating_add(if is_pm { 12 } else { 0 });
    }
    if hour > 23 || minute > 59 {
        return Err(ScheduleWhenError::Invalid(format!(
            "`{token}` is not a valid clock time"
        )));
    }
    Ok(Some((hour, minute)))
}

fn extract_heartbeat_flags(
    text: &str,
) -> Result<(String, Option<ScheduleDeliveryMode>, Option<MaxIterations>), AsyncJobsError> {
    let mut delivery_mode = None;
    let mut max_iterations = None;
    let mut kept_tokens: Vec<String> = Vec::new();
    let tokens = split_shell_like_tokens(text);
    let mut idx = 0usize;

    while let Some(token) = tokens.get(idx) {
        if token.eq_ignore_ascii_case("--steer") {
            delivery_mode = Some(ScheduleDeliveryMode::Steer);
            idx = idx.saturating_add(1);
            continue;
        }
        if token.eq_ignore_ascii_case("--follow-up") || token.eq_ignore_ascii_case("--follow_up") {
            delivery_mode = Some(ScheduleDeliveryMode::FollowUp);
            idx = idx.saturating_add(1);
            continue;
        }
        if let Some(val) = token.strip_prefix("--deliver=") {
            delivery_mode = Some(parse_delivery_flag_value(val)?);
            idx = idx.saturating_add(1);
            continue;
        }
        if token.eq_ignore_ascii_case("--deliver") {
            let next_val = tokens.get(idx.saturating_add(1)).ok_or_else(|| {
                AsyncJobsError::InvalidArgument(
                    "--deliver requires `steer` or `follow-up`".to_owned(),
                )
            })?;
            delivery_mode = Some(parse_delivery_flag_value(next_val)?);
            idx = idx.saturating_add(2);
            continue;
        }
        if let Some(val) = token.strip_prefix("--max-iterations=") {
            max_iterations = Some(parse_max_iterations_flag_value(val)?);
            idx = idx.saturating_add(1);
            continue;
        }
        if token.eq_ignore_ascii_case("--max-iterations") {
            let next_val = tokens.get(idx.saturating_add(1)).ok_or_else(|| {
                AsyncJobsError::InvalidArgument(
                    "--max-iterations requires a positive integer".to_owned(),
                )
            })?;
            max_iterations = Some(parse_max_iterations_flag_value(next_val)?);
            idx = idx.saturating_add(2);
            continue;
        }
        kept_tokens.push(token.clone());
        idx = idx.saturating_add(1);
    }

    Ok((kept_tokens.join(" "), delivery_mode, max_iterations))
}

fn split_shell_like_tokens(text: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;

    for ch in text.chars() {
        if let Some(open_quote) = quote {
            current.push(ch);
            if ch == open_quote {
                quote = None;
            }
            continue;
        }
        if ch == '"' || ch == '\'' {
            quote = Some(ch);
            current.push(ch);
            continue;
        }
        if ch.is_whitespace() {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
            continue;
        }
        current.push(ch);
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

fn parse_delivery_flag_value(raw: &str) -> Result<ScheduleDeliveryMode, AsyncJobsError> {
    let normalized = raw.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "steer" => Ok(ScheduleDeliveryMode::Steer),
        "follow_up" => Ok(ScheduleDeliveryMode::FollowUp),
        _ => Err(AsyncJobsError::InvalidArgument(
            "delivery mode must be `steer` or `follow-up`".to_owned(),
        )),
    }
}

fn parse_max_iterations_flag_value(raw: &str) -> Result<MaxIterations, AsyncJobsError> {
    let parsed = raw.trim().parse::<u32>().map_err(|_err| {
        AsyncJobsError::InvalidArgument(format!("invalid --max-iterations value `{raw}`"))
    })?;
    MaxIterations::new(parsed)
}

fn consume_leading_heartbeat_schedule(text: &str) -> Result<(String, String), AsyncJobsError> {
    let trimmed = text.trim();
    // Quoted schedule expression, e.g. `"0 9 * * 1" check CI`
    if let Some(quote) = trimmed.chars().next().filter(|&ch| ch == '"' || ch == '\'') {
        let rest_after_open = trimmed.get(1..).unwrap_or("");
        if let Some(close_pos) = rest_after_open.find(quote) {
            let sched = rest_after_open.get(..close_pos).unwrap_or("").trim();
            let prompt = rest_after_open
                .get(close_pos.saturating_add(1)..)
                .unwrap_or("")
                .trim();
            return Ok((sched.to_owned(), prompt.to_owned()));
        }
    }

    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let Some(&first) = tokens.first() else {
        return Err(AsyncJobsError::InvalidArgument(
            "missing heartbeat schedule".to_owned(),
        ));
    };

    if first.eq_ignore_ascii_case("every")
        || first.eq_ignore_ascii_case("each")
        || first.eq_ignore_ascii_case("in")
    {
        if tokens.len() >= 3 {
            if let Some(&second) = tokens.get(1) {
                // Could be `every 5m <prompt>` OR `every 5 minutes <prompt>`.
                if parse_single_amount_unit(second).is_ok() {
                    let prompt = tokens.get(2..).unwrap_or(&[]).join(" ");
                    return Ok((format!("{first} {second}"), prompt));
                }
                if tokens.len() >= 4 {
                    if let Some(&third) = tokens.get(2) {
                        let combined = format!("{second} {third}");
                        if parse_single_amount_unit(&combined).is_ok() {
                            let prompt = tokens.get(3..).unwrap_or(&[]).join(" ");
                            return Ok((format!("{first} {combined}"), prompt));
                        }
                    }
                }
            }
        }
        return Err(AsyncJobsError::InvalidArgument(
            "expected `<every|in> <duration> <prompt>`".to_owned(),
        ));
    }

    if first.eq_ignore_ascii_case("at") {
        if tokens.len() >= 3 {
            if let Some(&second) = tokens.get(1) {
                let prompt = tokens.get(2..).unwrap_or(&[]).join(" ");
                return Ok((format!("at {second}"), prompt));
            }
        }
        return Err(AsyncJobsError::InvalidArgument(
            "expected `at <RFC3339-timestamp> <prompt>`".to_owned(),
        ));
    }

    if first.eq_ignore_ascii_case("reset")
        || first.eq_ignore_ascii_case("limit")
        || first.starts_with('@')
    {
        let prompt = tokens.get(1..).unwrap_or(&[]).join(" ");
        return Ok((first.to_owned(), prompt));
    }

    // Bare duration shorthand: `5m check status` -> `every 5m`
    if parse_single_amount_unit(first).is_ok() {
        let prompt = tokens.get(1..).unwrap_or(&[]).join(" ");
        return Ok((format!("every {first}"), prompt));
    }

    // Bare 5-field cron prefix: `0 9 * * 1 check status`
    if tokens.len() >= 6 {
        let candidate = tokens.get(..5).unwrap_or(&[]).join(" ");
        if CronExpression::parse(&candidate).is_ok() {
            let prompt = tokens.get(5..).unwrap_or(&[]).join(" ");
            return Ok((candidate, prompt));
        }
    }

    Err(AsyncJobsError::InvalidArgument(
        "unrecognized heartbeat schedule; use `every 5m`, `in 10m`, `at <ISO>`, `@hourly`, `reset`, or 5-field cron"
            .to_owned(),
    ))
}
