//! Pure-Rust 5-field UTC cron expression parser and bounded next-fire evaluator
//! (`P1-24`, `CS-15`, `CS-36`, `CS-37`).
//!
//! Supports standard 5-field expressions (`minute hour day_of_month month day_of_week`),
//! macro aliases (`@hourly`, `@daily`, `@midnight`, `@weekly`, `@monthly`, `@yearly`,
//! `@annually`), wildcards (`*`), ranges (`a-b`), steps (`*/s`, `a-b/s`, `a/s`), comma lists,
//! named 3-letter months (`JAN`..`DEC`) and weekdays (`SUN`..`SAT`), Sunday as both `0` and `7`,
//! POSIX DOM/DOW union semantics when both are restricted, and leap-day evaluation across
//! century boundaries using bounded jump search (never minute-by-minute spinning).

mod calendar;

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub use self::calendar::{
    MAX_CALENDAR_YEAR, MIN_CALENDAR_YEAR, UtcDateTime, days_in_month, format_unix_ms_rfc3339,
    is_leap_year, next_utc_clock_occurrence_ms, parse_rfc3339_utc_ms,
};
use self::calendar::{days_from_civil, weekday_from_epoch_days};
use crate::error::AsyncJobsError;

/// Maximum input byte length for a cron expression (`CS-37`).
pub const MAX_CRON_EXPRESSION_LEN: usize = 256;
/// Maximum comma-separated list entries allowed in a single cron field (`CS-37`).
pub const MAX_CRON_LIST_ITEMS: usize = 64;
/// Bounded calendar year horizon searched by [`CronExpression::next_fire_after_unix_ms`] (`CS-37`).
///
/// 40 years covers every Gregorian leap-day and weekday alignment cycle, including crossing a
/// non-leap century year such as `2096 -> 2104` (8-year leap-day gap).
pub const MAX_CRON_SEARCH_YEARS: u32 = 40;
/// Hard iteration cap inside [`CronExpression::next_fire_after_unix_ms`] (`CS-37`).
pub const MAX_CRON_SEARCH_STEPS: usize = 10_000;

const MS_PER_MINUTE: u64 = 60_000;

const MONTH_NAMES: &[(&str, u8)] = &[
    ("JAN", 1),
    ("FEB", 2),
    ("MAR", 3),
    ("APR", 4),
    ("MAY", 5),
    ("JUN", 6),
    ("JUL", 7),
    ("AUG", 8),
    ("SEP", 9),
    ("OCT", 10),
    ("NOV", 11),
    ("DEC", 12),
];

const WEEKDAY_NAMES: &[(&str, u8)] = &[
    ("SUN", 0),
    ("MON", 1),
    ("TUE", 2),
    ("WED", 3),
    ("THU", 4),
    ("FRI", 5),
    ("SAT", 6),
];

/// Pure-Rust validated 5-field UTC cron expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronExpression {
    raw: String,
    minutes: u64,
    hours: u32,
    days_of_month: u32,
    months: u16,
    days_of_week: u8,
    day_of_month_restricted: bool,
    weekday_restricted: bool,
}

impl Serialize for CronExpression {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.raw)
    }
}

impl<'de> Deserialize<'de> for CronExpression {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for CronExpression {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.raw)
    }
}

impl CronExpression {
    /// Parse and validate a 5-field cron expression or standard macro alias (`@hourly`, etc.).
    pub fn parse(input: &str) -> Result<Self, AsyncJobsError> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            return Err(AsyncJobsError::InvalidCronExpression {
                expression: String::new(),
                reason: "cron expression must not be empty".to_owned(),
            });
        }
        if trimmed.len() > MAX_CRON_EXPRESSION_LEN {
            return Err(AsyncJobsError::InvalidCronExpression {
                expression: trimmed.chars().take(64).collect(),
                reason: format!(
                    "expression length {} exceeds max {MAX_CRON_EXPRESSION_LEN}",
                    trimmed.len()
                ),
            });
        }
        if trimmed
            .bytes()
            .any(|byte| byte < 0x20 && !matches!(byte, b' ' | b'\t') || byte == 0x7F)
        {
            return Err(AsyncJobsError::InvalidCronExpression {
                expression: "<control-chars>".to_owned(),
                reason: "cron expression must not contain control characters".to_owned(),
            });
        }

        let expanded = expand_cron_alias(trimmed);
        let fields: Vec<&str> = expanded.split_whitespace().collect();
        if fields.len() != 5 {
            return Err(AsyncJobsError::InvalidCronExpression {
                expression: trimmed.to_owned(),
                reason: format!(
                    "expected exactly 5 fields (minute hour day month weekday), got {}",
                    fields.len()
                ),
            });
        }

        let minute_field = fields.first().copied().unwrap_or("");
        let hour_field = fields.get(1).copied().unwrap_or("");
        let day_of_month_field = fields.get(2).copied().unwrap_or("");
        let month_field = fields.get(3).copied().unwrap_or("");
        let weekday_field = fields.get(4).copied().unwrap_or("");

        let minutes = parse_field_mask(trimmed, minute_field, 0, 59, &[], false)?;
        let hours_mask = parse_field_mask(trimmed, hour_field, 0, 23, &[], false)?;
        let day_of_month_mask = parse_field_mask(trimmed, day_of_month_field, 1, 31, &[], false)?;
        let months_mask = parse_field_mask(trimmed, month_field, 1, 12, MONTH_NAMES, false)?;
        let weekday_mask = parse_field_mask(trimmed, weekday_field, 0, 7, WEEKDAY_NAMES, true)?;

        let hours = u32::try_from(hours_mask).unwrap_or(0);
        let days_of_month = u32::try_from(day_of_month_mask).unwrap_or(0);
        let months = u16::try_from(months_mask).unwrap_or(0);
        let days_of_week = u8::try_from(weekday_mask).unwrap_or(0);

        let day_of_month_restricted = day_of_month_field != "*";
        let weekday_restricted = weekday_field != "*";

        // Fail closed on impossible calendar dates (e.g. Feb 30/31 or Apr 31) when weekday is
        // unrestricted. Feb 29 IS valid because leap years occur.
        if day_of_month_restricted
            && !weekday_restricted
            && !has_possible_calendar_day(months, days_of_month)
        {
            return Err(AsyncJobsError::InvalidCronExpression {
                expression: trimmed.to_owned(),
                reason: "selected day-of-month never occurs in any selected month".to_owned(),
            });
        }

        Ok(Self {
            raw: expanded.to_owned(),
            minutes,
            hours,
            days_of_month,
            months,
            days_of_week,
            day_of_month_restricted,
            weekday_restricted,
        })
    }

    /// Borrow the normalized 5-field cron expression string.
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// Returns `true` if `dt` (ignoring seconds) matches all 5 cron fields.
    pub fn matches(&self, dt: &UtcDateTime) -> bool {
        self.minute_matches(dt.minute)
            && self.hour_matches(dt.hour)
            && self.month_matches(dt.month)
            && self.day_matches(dt.day, dt.weekday)
    }

    /// Compute the earliest UTC timestamp (Unix ms, aligned to `:00` seconds) strictly after
    /// `after_unix_ms` that matches this expression.
    pub fn next_fire_after_unix_ms(&self, after_unix_ms: u64) -> Result<u64, AsyncJobsError> {
        let start_minute_ms = (after_unix_ms / MS_PER_MINUTE)
            .checked_add(1)
            .and_then(|mins| mins.checked_mul(MS_PER_MINUTE))
            .ok_or(AsyncJobsError::NumericOverflow { field: "unix_ms" })?;

        let start_dt = UtcDateTime::from_unix_ms(start_minute_ms)?;
        let horizon_year = start_dt
            .year
            .saturating_add(i32::try_from(MAX_CRON_SEARCH_YEARS).unwrap_or(40))
            .min(MAX_CALENDAR_YEAR);

        let mut year = start_dt.year;
        let mut month = start_dt.month;
        let mut day = start_dt.day;
        let mut hour = start_dt.hour;
        let mut minute = start_dt.minute;

        for _step in 0..MAX_CRON_SEARCH_STEPS {
            if year > horizon_year {
                return Err(AsyncJobsError::CronNoMatchWithinHorizon {
                    expression: self.raw.clone(),
                    horizon_years: MAX_CRON_SEARCH_YEARS,
                });
            }

            if !self.month_matches(month) {
                if let Some(next_month) = self.next_matching_month(month) {
                    month = next_month;
                    day = 1;
                    hour = 0;
                    minute = 0;
                } else {
                    year = year
                        .checked_add(1)
                        .ok_or(AsyncJobsError::NumericOverflow { field: "year" })?;
                    month = self.first_matching_month().unwrap_or(1);
                    day = 1;
                    hour = 0;
                    minute = 0;
                }
                continue;
            }

            let max_day = days_in_month(year, month);
            if day > max_day {
                advance_to_next_month(&mut year, &mut month, &mut day, &mut hour, &mut minute)?;
                continue;
            }

            let epoch_days = days_from_civil(year, month, day)?;
            let weekday = weekday_from_epoch_days(epoch_days);
            if !self.day_matches(day, weekday) {
                match self.next_matching_day_in_month(year, month, day) {
                    Some(next_day) => {
                        day = next_day;
                        hour = 0;
                        minute = 0;
                    }
                    None => {
                        advance_to_next_month(
                            &mut year,
                            &mut month,
                            &mut day,
                            &mut hour,
                            &mut minute,
                        )?;
                    }
                }
                continue;
            }

            if !self.hour_matches(hour) {
                match self.next_matching_hour(hour) {
                    Some(next_hour) => {
                        hour = next_hour;
                        minute = 0;
                    }
                    None => {
                        advance_to_next_day(
                            &mut year,
                            &mut month,
                            &mut day,
                            &mut hour,
                            &mut minute,
                        )?;
                    }
                }
                continue;
            }

            if !self.minute_matches(minute) {
                match self.next_matching_minute(minute) {
                    Some(next_minute) => {
                        minute = next_minute;
                    }
                    None => {
                        advance_to_next_hour(
                            &mut year,
                            &mut month,
                            &mut day,
                            &mut hour,
                            &mut minute,
                        )?;
                    }
                }
                continue;
            }

            let matched = UtcDateTime::from_components(year, month, day, hour, minute, 0)?;
            return matched.to_unix_ms();
        }

        Err(AsyncJobsError::CronNoMatchWithinHorizon {
            expression: self.raw.clone(),
            horizon_years: MAX_CRON_SEARCH_YEARS,
        })
    }

    /// Count matching occurrences in `(start_exclusive_unix_ms, end_inclusive_unix_ms]`,
    /// bounded at `max_count` (`CS-37`).
    pub fn count_occurrences_in_window(
        &self,
        start_exclusive_unix_ms: u64,
        end_inclusive_unix_ms: u64,
        max_count: u64,
    ) -> Result<u64, AsyncJobsError> {
        if end_inclusive_unix_ms <= start_exclusive_unix_ms || max_count == 0 {
            return Ok(0);
        }
        let mut cursor = start_exclusive_unix_ms;
        let mut count = 0u64;
        while count < max_count {
            let next = match self.next_fire_after_unix_ms(cursor) {
                Ok(ts) => ts,
                Err(AsyncJobsError::CronNoMatchWithinHorizon { .. }) => break,
                Err(other) => return Err(other),
            };
            if next > end_inclusive_unix_ms {
                break;
            }
            count = count.saturating_add(1);
            cursor = next;
        }
        Ok(count)
    }

    const fn minute_matches(&self, minute: u8) -> bool {
        minute < 60 && ((self.minutes >> minute) & 1) != 0
    }

    const fn hour_matches(&self, hour: u8) -> bool {
        hour < 24 && ((self.hours >> hour) & 1) != 0
    }

    const fn month_matches(&self, month: u8) -> bool {
        month >= 1 && month <= 12 && ((self.months >> month) & 1) != 0
    }

    const fn dom_matches(&self, day: u8) -> bool {
        day >= 1 && day <= 31 && ((self.days_of_month >> day) & 1) != 0
    }

    const fn dow_matches(&self, weekday: u8) -> bool {
        weekday < 7 && ((self.days_of_week >> weekday) & 1) != 0
    }

    const fn day_matches(&self, day: u8, weekday: u8) -> bool {
        if self.day_of_month_restricted && self.weekday_restricted {
            self.dom_matches(day) || self.dow_matches(weekday)
        } else {
            self.dom_matches(day) && self.dow_matches(weekday)
        }
    }

    fn first_matching_month(&self) -> Option<u8> {
        (1u8..=12u8).find(|&month| self.month_matches(month))
    }

    fn next_matching_month(&self, current: u8) -> Option<u8> {
        let start = current.saturating_add(1);
        (start..=12u8).find(|&month| self.month_matches(month))
    }

    fn next_matching_day_in_month(&self, year: i32, month: u8, current: u8) -> Option<u8> {
        let max_day = days_in_month(year, month);
        let start = current.saturating_add(1);
        if start > max_day {
            return None;
        }
        let base_days = days_from_civil(year, month, start).ok()?;
        for offset in 0..=(max_day.saturating_sub(start)) {
            let candidate_day = start.saturating_add(offset);
            let weekday = weekday_from_epoch_days(base_days.saturating_add(i64::from(offset)));
            if self.day_matches(candidate_day, weekday) {
                return Some(candidate_day);
            }
        }
        None
    }

    fn next_matching_hour(&self, current: u8) -> Option<u8> {
        let start = current.saturating_add(1);
        (start..=23u8).find(|&hour| self.hour_matches(hour))
    }

    fn next_matching_minute(&self, current: u8) -> Option<u8> {
        let start = current.saturating_add(1);
        (start..=59u8).find(|&minute| self.minute_matches(minute))
    }
}

fn advance_to_next_month(
    year: &mut i32,
    month: &mut u8,
    day: &mut u8,
    hour: &mut u8,
    minute: &mut u8,
) -> Result<(), AsyncJobsError> {
    if *month >= 12 {
        *year = year
            .checked_add(1)
            .ok_or(AsyncJobsError::NumericOverflow { field: "year" })?;
        *month = 1;
    } else {
        *month = month.saturating_add(1);
    }
    *day = 1;
    *hour = 0;
    *minute = 0;
    Ok(())
}

fn advance_to_next_day(
    year: &mut i32,
    month: &mut u8,
    day: &mut u8,
    hour: &mut u8,
    minute: &mut u8,
) -> Result<(), AsyncJobsError> {
    let max_day = days_in_month(*year, *month);
    if *day >= max_day {
        advance_to_next_month(year, month, day, hour, minute)?;
    } else {
        *day = day.saturating_add(1);
        *hour = 0;
        *minute = 0;
    }
    Ok(())
}

fn advance_to_next_hour(
    year: &mut i32,
    month: &mut u8,
    day: &mut u8,
    hour: &mut u8,
    minute: &mut u8,
) -> Result<(), AsyncJobsError> {
    if *hour >= 23 {
        advance_to_next_day(year, month, day, hour, minute)?;
    } else {
        *hour = hour.saturating_add(1);
        *minute = 0;
    }
    Ok(())
}

fn expand_cron_alias(input: &str) -> &str {
    if input.eq_ignore_ascii_case("@yearly") || input.eq_ignore_ascii_case("@annually") {
        "0 0 1 1 *"
    } else if input.eq_ignore_ascii_case("@monthly") {
        "0 0 1 * *"
    } else if input.eq_ignore_ascii_case("@weekly") {
        "0 0 * * 0"
    } else if input.eq_ignore_ascii_case("@daily") || input.eq_ignore_ascii_case("@midnight") {
        "0 0 * * *"
    } else if input.eq_ignore_ascii_case("@hourly") {
        "0 * * * *"
    } else {
        input
    }
}

fn parse_field_mask(
    full_expr: &str,
    field: &str,
    min: u8,
    max: u8,
    names: &[(&str, u8)],
    wrap_seven_to_zero: bool,
) -> Result<u64, AsyncJobsError> {
    if field.is_empty() {
        return Err(AsyncJobsError::InvalidCronExpression {
            expression: full_expr.to_owned(),
            reason: "empty cron field".to_owned(),
        });
    }
    let parts: Vec<&str> = field.split(',').collect();
    if parts.len() > MAX_CRON_LIST_ITEMS {
        return Err(AsyncJobsError::InvalidCronExpression {
            expression: full_expr.to_owned(),
            reason: format!(
                "field `{field}` has {} list items (max {MAX_CRON_LIST_ITEMS})",
                parts.len()
            ),
        });
    }

    let mut mask = 0u64;
    for item in parts {
        if item.is_empty() {
            return Err(AsyncJobsError::InvalidCronExpression {
                expression: full_expr.to_owned(),
                reason: format!("empty list entry in field `{field}`"),
            });
        }
        let mut slash_iter = item.split('/');
        let base_part = slash_iter.next().unwrap_or("");
        let step_part = slash_iter.next();
        if slash_iter.next().is_some() {
            return Err(AsyncJobsError::InvalidCronExpression {
                expression: full_expr.to_owned(),
                reason: format!("too many `/` separators in `{item}`"),
            });
        }

        let step = match step_part {
            None => 1u8,
            Some(raw_step) => {
                let parsed_step = parse_strict_u8(raw_step).ok_or_else(|| {
                    AsyncJobsError::InvalidCronExpression {
                        expression: full_expr.to_owned(),
                        reason: format!("invalid step `{raw_step}` in `{item}`"),
                    }
                })?;
                if parsed_step == 0 || parsed_step > max {
                    return Err(AsyncJobsError::InvalidCronExpression {
                        expression: full_expr.to_owned(),
                        reason: format!("step `{parsed_step}` out of range 1..={max} in `{item}`"),
                    });
                }
                parsed_step
            }
        };

        let (range_start, range_end) = if base_part == "*" {
            let wildcard_end = if wrap_seven_to_zero { 6 } else { max };
            (min, wildcard_end)
        } else if base_part.contains('-') {
            let mut dash_iter = base_part.split('-');
            let start_raw = dash_iter.next().unwrap_or("");
            let end_raw = dash_iter.next().unwrap_or("");
            if dash_iter.next().is_some() || start_raw.is_empty() || end_raw.is_empty() {
                return Err(AsyncJobsError::InvalidCronExpression {
                    expression: full_expr.to_owned(),
                    reason: format!("malformed range `{base_part}`"),
                });
            }
            let start_val = parse_atom(full_expr, start_raw, min, max, names)?;
            let end_val = parse_atom(full_expr, end_raw, min, max, names)?;
            if start_val > end_val {
                return Err(AsyncJobsError::InvalidCronExpression {
                    expression: full_expr.to_owned(),
                    reason: format!("inverted range `{base_part}` ({start_val} > {end_val})"),
                });
            }
            (start_val, end_val)
        } else {
            let single_val = parse_atom(full_expr, base_part, min, max, names)?;
            if step_part.is_some() {
                let stepped_end = if wrap_seven_to_zero && single_val <= 6 {
                    6
                } else {
                    max
                };
                (single_val, stepped_end)
            } else {
                (single_val, single_val)
            }
        };

        let mut value = range_start;
        while value <= range_end {
            let bit = if wrap_seven_to_zero && value == 7 {
                0
            } else {
                value
            };
            mask |= 1u64 << bit;
            let Some(next) = value.checked_add(step) else {
                break;
            };
            value = next;
        }
    }

    if mask == 0 {
        return Err(AsyncJobsError::InvalidCronExpression {
            expression: full_expr.to_owned(),
            reason: format!("field `{field}` matched no values"),
        });
    }
    Ok(mask)
}

fn parse_atom(
    full_expr: &str,
    raw: &str,
    min: u8,
    max: u8,
    names: &[(&str, u8)],
) -> Result<u8, AsyncJobsError> {
    if let Some(num) = parse_strict_u8(raw) {
        if num < min || num > max {
            return Err(AsyncJobsError::InvalidCronExpression {
                expression: full_expr.to_owned(),
                reason: format!("value `{num}` out of range {min}..={max}"),
            });
        }
        return Ok(num);
    }
    for &(name, value) in names {
        if raw.eq_ignore_ascii_case(name) {
            return Ok(value);
        }
    }
    Err(AsyncJobsError::InvalidCronExpression {
        expression: full_expr.to_owned(),
        reason: format!("invalid token `{raw}` (expected {min}..={max})"),
    })
}

fn has_possible_calendar_day(months_mask: u16, dom_mask: u32) -> bool {
    for month in 1u8..=12u8 {
        if ((months_mask >> month) & 1) == 0 {
            continue;
        }
        let max_day = days_in_month(2024, month);
        for day in 1u8..=max_day {
            if ((dom_mask >> day) & 1) != 0 {
                return true;
            }
        }
    }
    false
}

fn parse_strict_u8(raw: &str) -> Option<u8> {
    if raw.is_empty() || raw.len() > 3 || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u8>().ok()
}
