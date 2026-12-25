//! Pure-Rust UTC Gregorian calendar arithmetic and RFC-3339 timestamp parsing (`CS-15`, `CS-36`).

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::error::AsyncJobsError;

/// Minimum supported Gregorian year (`1970`, Unix epoch).
pub const MIN_CALENDAR_YEAR: i32 = 1970;
/// Maximum supported Gregorian year (`9999`).
pub const MAX_CALENDAR_YEAR: i32 = 9999;

const MS_PER_SECOND: u64 = 1_000;
const SECONDS_PER_MINUTE: u64 = 60;
const SECONDS_PER_HOUR: u64 = 3_600;
const SECONDS_PER_DAY: u64 = 86_400;
const MS_PER_DAY: u64 = 86_400_000;

/// Pure-Rust UTC Gregorian date-time breakdown (1-second resolution).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct UtcDateTime {
    pub year: i32,
    pub month: u8,
    pub day: u8,
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
    /// `0 = Sunday`, `1 = Monday`, ..., `6 = Saturday`.
    pub weekday: u8,
}

impl UtcDateTime {
    /// Construct and validate a [`UtcDateTime`] from calendar components.
    pub fn from_components(
        year: i32,
        month: u8,
        day: u8,
        hour: u8,
        minute: u8,
        second: u8,
    ) -> Result<Self, AsyncJobsError> {
        if !(MIN_CALENDAR_YEAR..=MAX_CALENDAR_YEAR).contains(&year) {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "year {year} out of supported range {MIN_CALENDAR_YEAR}..={MAX_CALENDAR_YEAR}"
            )));
        }
        if !(1..=12).contains(&month) {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "month {month} out of range 1..=12"
            )));
        }
        let max_day = days_in_month(year, month);
        if day == 0 || day > max_day {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "day {day} is invalid for {year:04}-{month:02} (max {max_day})"
            )));
        }
        if hour > 23 || minute > 59 || second > 59 {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "time {hour:02}:{minute:02}:{second:02} is out of range"
            )));
        }
        let epoch_days = days_from_civil(year, month, day)?;
        let weekday = weekday_from_epoch_days(epoch_days);
        Ok(Self {
            year,
            month,
            day,
            hour,
            minute,
            second,
            weekday,
        })
    }

    /// Convert Unix epoch milliseconds into a [`UtcDateTime`].
    pub fn from_unix_ms(unix_ms: u64) -> Result<Self, AsyncJobsError> {
        let total_secs = unix_ms / MS_PER_SECOND;
        let epoch_days = total_secs / SECONDS_PER_DAY;
        let rem_secs = total_secs % SECONDS_PER_DAY;
        let signed_days = i64::try_from(epoch_days).map_err(|_err| {
            AsyncJobsError::InvalidArgument(format!("unix_ms {unix_ms} exceeds calendar range"))
        })?;
        let (year, month, day) = civil_from_days(signed_days)?;
        if !(MIN_CALENDAR_YEAR..=MAX_CALENDAR_YEAR).contains(&year) {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "timestamp year {year} out of supported range {MIN_CALENDAR_YEAR}..={MAX_CALENDAR_YEAR}"
            )));
        }
        let hour = u8::try_from(rem_secs / SECONDS_PER_HOUR).unwrap_or(0);
        let minute = u8::try_from((rem_secs % SECONDS_PER_HOUR) / SECONDS_PER_MINUTE).unwrap_or(0);
        let second = u8::try_from(rem_secs % SECONDS_PER_MINUTE).unwrap_or(0);
        let weekday = weekday_from_epoch_days(signed_days);
        Ok(Self {
            year,
            month,
            day,
            hour,
            minute,
            second,
            weekday,
        })
    }

    /// Convert this [`UtcDateTime`] into Unix epoch milliseconds.
    pub fn to_unix_ms(&self) -> Result<u64, AsyncJobsError> {
        let signed_days = days_from_civil(self.year, self.month, self.day)?;
        let epoch_days = u64::try_from(signed_days).map_err(|_err| {
            AsyncJobsError::InvalidArgument("date precedes Unix epoch 1970-01-01".to_owned())
        })?;
        let day_secs = epoch_days
            .checked_mul(SECONDS_PER_DAY)
            .ok_or(AsyncJobsError::NumericOverflow { field: "unix_secs" })?;
        let time_secs = u64::from(self.hour)
            .checked_mul(SECONDS_PER_HOUR)
            .and_then(|secs| {
                secs.checked_add(u64::from(self.minute).checked_mul(SECONDS_PER_MINUTE)?)
            })
            .and_then(|secs| secs.checked_add(u64::from(self.second)))
            .ok_or(AsyncJobsError::NumericOverflow { field: "unix_secs" })?;
        let total_secs = day_secs
            .checked_add(time_secs)
            .ok_or(AsyncJobsError::NumericOverflow { field: "unix_secs" })?;
        total_secs
            .checked_mul(MS_PER_SECOND)
            .ok_or(AsyncJobsError::NumericOverflow { field: "unix_ms" })
    }

    /// Format as canonical RFC-3339 UTC timestamp (`YYYY-MM-DDTHH:MM:SSZ`).
    pub fn format_rfc3339(&self) -> String {
        format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
            self.year, self.month, self.day, self.hour, self.minute, self.second
        )
    }
}

impl fmt::Display for UtcDateTime {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.format_rfc3339())
    }
}

/// Returns `true` if `year` is a Gregorian leap year.
pub const fn is_leap_year(year: i32) -> bool {
    let rem_4 = year.rem_euclid(4);
    let rem_100 = year.rem_euclid(100);
    let rem_400 = year.rem_euclid(400);
    (rem_4 == 0 && rem_100 != 0) || rem_400 == 0
}

/// Return the number of calendar days in `(year, month)` (`month` in `1..=12`).
pub const fn days_in_month(year: i32, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Parse an RFC-3339 / ISO-8601 UTC (or explicit `+HH:MM` / `-HH:MM` offset) timestamp into
/// Unix epoch milliseconds.
pub fn parse_rfc3339_utc_ms(raw: &str) -> Result<u64, AsyncJobsError> {
    let text = raw.trim();
    if text.len() < 16 || text.len() > 64 {
        return Err(AsyncJobsError::InvalidArgument(format!(
            "invalid ISO-8601 timestamp `{text}`"
        )));
    }
    let sep = text.as_bytes().get(10).copied();
    if !matches!(sep, Some(b'T' | b't' | b' ')) {
        return Err(AsyncJobsError::InvalidArgument(format!(
            "expected date/time separator in `{text}`"
        )));
    }
    let date_part = text.get(..10).unwrap_or("");
    let time_and_tz = text.get(11..).unwrap_or("");

    let (year_str, rest_date) = date_part
        .split_once('-')
        .ok_or_else(|| AsyncJobsError::InvalidArgument(format!("invalid date in `{text}`")))?;
    let (month_str, day_str) = rest_date
        .split_once('-')
        .ok_or_else(|| AsyncJobsError::InvalidArgument(format!("invalid date in `{text}`")))?;
    if year_str.len() != 4 || month_str.len() != 2 || day_str.len() != 2 {
        return Err(AsyncJobsError::InvalidArgument(format!(
            "date must use YYYY-MM-DD format in `{text}`"
        )));
    }
    let year = parse_ascii_u32(year_str)
        .and_then(|val| i32::try_from(val).ok())
        .ok_or_else(|| AsyncJobsError::InvalidArgument(format!("invalid year in `{text}`")))?;
    let month = parse_ascii_u8(month_str)
        .ok_or_else(|| AsyncJobsError::InvalidArgument(format!("invalid month in `{text}`")))?;
    let day = parse_ascii_u8(day_str)
        .ok_or_else(|| AsyncJobsError::InvalidArgument(format!("invalid day in `{text}`")))?;

    let (time_part, tz_offset_secs): (&str, i64) =
        if let Some(stripped) = time_and_tz.strip_suffix(['Z', 'z']) {
            (stripped, 0)
        } else if let Some(pos) = time_and_tz.rfind(['+', '-']) {
            let head = time_and_tz.get(..pos).unwrap_or("");
            let tz_raw = time_and_tz.get(pos..).unwrap_or("");
            let offset = parse_tz_offset_secs(tz_raw, text)?;
            (head, offset)
        } else {
            (time_and_tz, 0)
        };

    let (hms_part, frac_ms) = match time_part.split_once('.') {
        Some((hms, frac)) => (hms, parse_fractional_ms(frac, text)?),
        None => (time_part, 0u64),
    };

    let hms_tokens: Vec<&str> = hms_part.split(':').collect();
    if hms_tokens.len() != 2 && hms_tokens.len() != 3 {
        return Err(AsyncJobsError::InvalidArgument(format!(
            "invalid time component in `{text}`"
        )));
    }
    let hour = parse_fixed_2digit_u8(hms_tokens.first().copied().unwrap_or(""), text)?;
    let minute = parse_fixed_2digit_u8(hms_tokens.get(1).copied().unwrap_or(""), text)?;
    let second = match hms_tokens.get(2).copied() {
        Some(sec_str) => parse_fixed_2digit_u8(sec_str, text)?,
        None => 0,
    };

    let dt = UtcDateTime::from_components(year, month, day, hour, minute, second)?;
    let base_ms = dt.to_unix_ms()?;
    let base_with_frac = base_ms
        .checked_add(frac_ms)
        .ok_or(AsyncJobsError::NumericOverflow { field: "unix_ms" })?;

    let offset_ms_i64 = tz_offset_secs
        .checked_mul(1_000)
        .ok_or(AsyncJobsError::NumericOverflow { field: "tz_offset" })?;
    let adjusted = if offset_ms_i64 >= 0 {
        let sub = u64::try_from(offset_ms_i64).unwrap_or(0);
        base_with_frac.checked_sub(sub).ok_or_else(|| {
            AsyncJobsError::InvalidArgument(format!("timestamp `{text}` precedes Unix epoch"))
        })?
    } else {
        let add = offset_ms_i64.unsigned_abs();
        base_with_frac
            .checked_add(add)
            .ok_or(AsyncJobsError::NumericOverflow { field: "unix_ms" })?
    };
    Ok(adjusted)
}

/// Format Unix epoch milliseconds as canonical RFC-3339 UTC string.
pub fn format_unix_ms_rfc3339(unix_ms: u64) -> Result<String, AsyncJobsError> {
    UtcDateTime::from_unix_ms(unix_ms).map(|dt| dt.format_rfc3339())
}

/// Compute the next UTC clock occurrence of `hour:minute:00` strictly after `now_unix_ms`.
pub fn next_utc_clock_occurrence_ms(
    now_unix_ms: u64,
    hour: u8,
    minute: u8,
) -> Result<u64, AsyncJobsError> {
    let now_dt = UtcDateTime::from_unix_ms(now_unix_ms)?;
    let today_candidate =
        UtcDateTime::from_components(now_dt.year, now_dt.month, now_dt.day, hour, minute, 0)?
            .to_unix_ms()?;
    if today_candidate > now_unix_ms {
        return Ok(today_candidate);
    }
    today_candidate
        .checked_add(MS_PER_DAY)
        .ok_or(AsyncJobsError::NumericOverflow { field: "unix_ms" })
}

/// Howard Hinnant's civil-to-days algorithm (days since `1970-01-01`).
pub(crate) fn days_from_civil(year: i32, month: u8, day: u8) -> Result<i64, AsyncJobsError> {
    let year_i64 = i64::from(year);
    let adj_year = if month <= 2 {
        year_i64
            .checked_sub(1)
            .ok_or(AsyncJobsError::NumericOverflow { field: "year" })?
    } else {
        year_i64
    };
    let era = if adj_year >= 0 {
        adj_year / 400
    } else {
        adj_year
            .checked_sub(399)
            .ok_or(AsyncJobsError::NumericOverflow { field: "era" })?
            / 400
    };
    let yoe = adj_year
        .checked_sub(
            era.checked_mul(400)
                .ok_or(AsyncJobsError::NumericOverflow { field: "era" })?,
        )
        .ok_or(AsyncJobsError::NumericOverflow { field: "yoe" })?;
    let adj_month = if month > 2 {
        i64::from(month).saturating_sub(3)
    } else {
        i64::from(month).saturating_add(9)
    };
    let doy = (adj_month.saturating_mul(153).saturating_add(2) / 5)
        .saturating_add(i64::from(day))
        .saturating_sub(1);
    let doe = yoe
        .saturating_mul(365)
        .saturating_add(yoe / 4)
        .saturating_sub(yoe / 100)
        .saturating_add(doy);
    era.checked_mul(146_097)
        .and_then(|val| val.checked_add(doe))
        .and_then(|val| val.checked_sub(719_468))
        .ok_or(AsyncJobsError::NumericOverflow {
            field: "epoch_days",
        })
}

/// Howard Hinnant's days-to-civil algorithm (inverse of `days_from_civil`).
pub(crate) fn civil_from_days(days_since_epoch: i64) -> Result<(i32, u8, u8), AsyncJobsError> {
    let shifted = days_since_epoch
        .checked_add(719_468)
        .ok_or(AsyncJobsError::NumericOverflow {
            field: "epoch_days",
        })?;
    let era = if shifted >= 0 {
        shifted / 146_097
    } else {
        shifted
            .checked_sub(146_096)
            .ok_or(AsyncJobsError::NumericOverflow { field: "era" })?
            / 146_097
    };
    let doe = shifted.saturating_sub(era.saturating_mul(146_097));
    let yoe = (doe
        .saturating_sub(doe / 1_460)
        .saturating_add(doe / 36_524)
        .saturating_sub(doe / 146_096))
        / 365;
    let base_year = yoe.saturating_add(era.saturating_mul(400));
    let doy = doe.saturating_sub(
        yoe.saturating_mul(365)
            .saturating_add(yoe / 4)
            .saturating_sub(yoe / 100),
    );
    let mp = (doy.saturating_mul(5).saturating_add(2)) / 153;
    let day_i64 = doy
        .saturating_sub(mp.saturating_mul(153).saturating_add(2) / 5)
        .saturating_add(1);
    let month_i64 = if mp < 10 {
        mp.saturating_add(3)
    } else {
        mp.saturating_sub(9)
    };
    let year_i64 = if month_i64 <= 2 {
        base_year.saturating_add(1)
    } else {
        base_year
    };
    let year = i32::try_from(year_i64)
        .map_err(|_err| AsyncJobsError::NumericOverflow { field: "year" })?;
    let month = u8::try_from(month_i64)
        .map_err(|_err| AsyncJobsError::NumericOverflow { field: "month" })?;
    let day =
        u8::try_from(day_i64).map_err(|_err| AsyncJobsError::NumericOverflow { field: "day" })?;
    Ok((year, month, day))
}

pub(crate) const fn weekday_from_epoch_days(days_since_epoch: i64) -> u8 {
    // 1970-01-01 was Thursday (4).
    let rem = days_since_epoch.saturating_add(4).rem_euclid(7);
    match rem {
        0 => 0,
        1 => 1,
        2 => 2,
        3 => 3,
        4 => 4,
        5 => 5,
        _ => 6,
    }
}

fn parse_ascii_u8(raw: &str) -> Option<u8> {
    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u8>().ok()
}

fn parse_ascii_u32(raw: &str) -> Option<u32> {
    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u32>().ok()
}

fn parse_fixed_2digit_u8(raw: &str, full: &str) -> Result<u8, AsyncJobsError> {
    if raw.len() != 2 {
        return Err(AsyncJobsError::InvalidArgument(format!(
            "expected 2-digit time field in `{full}`"
        )));
    }
    parse_ascii_u8(raw)
        .ok_or_else(|| AsyncJobsError::InvalidArgument(format!("invalid digits in `{full}`")))
}

fn parse_fractional_ms(frac: &str, full: &str) -> Result<u64, AsyncJobsError> {
    if frac.is_empty() || frac.len() > 9 || !frac.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(AsyncJobsError::InvalidArgument(format!(
            "invalid fractional seconds in `{full}`"
        )));
    }
    let mut digits = [0u8; 3];
    for (idx, slot) in digits.iter_mut().enumerate() {
        if let Some(&byte) = frac.as_bytes().get(idx) {
            *slot = byte.saturating_sub(b'0');
        }
    }
    Ok(u64::from(digits[0])
        .saturating_mul(100)
        .saturating_add(u64::from(digits[1]).saturating_mul(10))
        .saturating_add(u64::from(digits[2])))
}

fn parse_tz_offset_secs(tz: &str, full: &str) -> Result<i64, AsyncJobsError> {
    let sign: i64 = match tz.as_bytes().first().copied() {
        Some(b'+') => 1,
        Some(b'-') => -1,
        _ => {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "invalid timezone offset in `{full}`"
            )));
        }
    };
    let body = tz.get(1..).unwrap_or("");
    let (hh_str, mm_str) = body.split_once(':').ok_or_else(|| {
        AsyncJobsError::InvalidArgument(format!("invalid timezone offset `{tz}` in `{full}`"))
    })?;
    let hours = parse_fixed_2digit_u8(hh_str, full)?;
    let minutes = parse_fixed_2digit_u8(mm_str, full)?;
    if hours > 23 || minutes > 59 {
        return Err(AsyncJobsError::InvalidArgument(format!(
            "timezone offset out of range in `{full}`"
        )));
    }
    let magnitude = i64::from(hours)
        .saturating_mul(3_600)
        .saturating_add(i64::from(minutes).saturating_mul(60));
    Ok(sign.saturating_mul(magnitude))
}
