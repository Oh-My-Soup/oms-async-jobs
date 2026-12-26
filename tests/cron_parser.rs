//! Integration tests for Gregorian calendar arithmetic, RFC-3339 timestamps, and
//! [`oms_async_jobs::CronExpression`] parsing and bounded next-fire evaluation.

use oms_async_jobs::{
    CronExpression, MAX_CRON_EXPRESSION_LEN, UtcDateTime, days_in_month, format_unix_ms_rfc3339,
    is_leap_year, parse_rfc3339_utc_ms,
};

fn ts(rfc3339: &str) -> u64 {
    parse_rfc3339_utc_ms(rfc3339).unwrap()
}

fn next_rfc3339(expr: &str, after: &str) -> String {
    let cron = CronExpression::parse(expr).unwrap();
    let next_ms = cron.next_fire_after_unix_ms(ts(after)).unwrap();
    format_unix_ms_rfc3339(next_ms).unwrap()
}

#[test]
fn gregorian_calendar_leap_year_and_rfc3339_roundtrip_edge_cases() {
    assert!(is_leap_year(2000));
    assert!(is_leap_year(2024));
    assert!(is_leap_year(2028));
    assert!(!is_leap_year(1900));
    assert!(!is_leap_year(2025));
    assert!(!is_leap_year(2100));
    assert!(is_leap_year(2400));

    assert_eq!(days_in_month(2024, 2), 29);
    assert_eq!(days_in_month(2025, 2), 28);
    assert_eq!(days_in_month(2100, 2), 28);

    // Known epoch & weekday invariants.
    let epoch = UtcDateTime::from_unix_ms(0).unwrap();
    assert_eq!(epoch.format_rfc3339(), "1970-01-01T00:00:00Z");
    assert_eq!(epoch.weekday, 4); // Thursday

    let leap_2024 = UtcDateTime::from_unix_ms(ts("2024-02-29T12:34:56Z")).unwrap();
    assert_eq!(leap_2024.weekday, 4); // Thursday
    assert_eq!(leap_2024.format_rfc3339(), "2024-02-29T12:34:56Z");

    // Timezone offset normalization.
    assert_eq!(
        format_unix_ms_rfc3339(ts("2026-06-15T10:30:00+02:00")).unwrap(),
        "2026-06-15T08:30:00Z"
    );
    assert_eq!(
        format_unix_ms_rfc3339(ts("2026-06-15T22:30:00-03:00")).unwrap(),
        "2026-06-16T01:30:00Z"
    );

    // Invalid calendar dates fail closed.
    assert!(parse_rfc3339_utc_ms("2025-02-29T00:00:00Z").is_err());
    assert!(parse_rfc3339_utc_ms("2100-02-29T00:00:00Z").is_err());
    assert!(parse_rfc3339_utc_ms("2026-04-31T00:00:00Z").is_err());
}

#[test]
fn cron_leap_day_jumps_across_regular_and_century_non_leap_years() {
    // 2025 -> 2028-02-29
    assert_eq!(
        next_rfc3339("0 0 29 2 *", "2025-01-01T00:00:00Z"),
        "2028-02-29T00:00:00Z"
    );
    // Exact leap-day match must advance strictly to the NEXT leap year.
    assert_eq!(
        next_rfc3339("0 0 29 2 *", "2024-02-29T00:00:00Z"),
        "2028-02-29T00:00:00Z"
    );
    // Non-leap century year 2100 must be skipped (8-year leap-day gap: 2096 -> 2104)!
    assert_eq!(
        next_rfc3339("0 0 29 2 *", "2096-03-01T00:00:00Z"),
        "2104-02-29T00:00:00Z"
    );
    // 31st of month skips 28/29/30-day months cleanly.
    assert_eq!(
        next_rfc3339("0 0 31 * *", "2026-01-31T00:00:00Z"),
        "2026-03-31T00:00:00Z"
    );
    assert_eq!(
        next_rfc3339("0 0 31 * *", "2026-03-31T00:00:00Z"),
        "2026-05-31T00:00:00Z"
    );
}

#[test]
fn cron_step_range_list_names_sunday_seven_and_aliases_evaluate_accurately() {
    // Wildcard step.
    assert_eq!(
        next_rfc3339("*/15 * * * *", "2026-05-10T12:14:59Z"),
        "2026-05-10T12:15:00Z"
    );
    assert_eq!(
        next_rfc3339("*/15 * * * *", "2026-05-10T12:15:00Z"),
        "2026-05-10T12:30:00Z"
    );
    // Range with step.
    assert_eq!(
        next_rfc3339("10-40/10 9-17/2 * * *", "2026-05-10T09:20:00Z"),
        "2026-05-10T09:30:00Z"
    );
    assert_eq!(
        next_rfc3339("10-40/10 9-17/2 * * *", "2026-05-10T09:40:00Z"),
        "2026-05-10T11:10:00Z"
    );
    // Vixie start/step (`5/20` => 5, 25, 45).
    assert_eq!(
        next_rfc3339("5/20 * * * *", "2026-05-10T10:05:00Z"),
        "2026-05-10T10:25:00Z"
    );
    assert_eq!(
        next_rfc3339("5/20 * * * *", "2026-05-10T10:45:00Z"),
        "2026-05-10T11:05:00Z"
    );
    // Lists, named months, named weekdays, and Sunday as both 0 and 7 (including 5-7 Fri..Sun).
    assert_eq!(
        next_rfc3339("0 9 * JAN,DEC 5-7", "2026-12-25T08:00:00Z"),
        "2026-12-25T09:00:00Z" // Friday Dec 25
    );
    assert_eq!(
        next_rfc3339("0 9 * DEC 7", "2026-12-25T09:00:00Z"),
        "2026-12-27T09:00:00Z" // Sunday Dec 27
    );
    assert_eq!(
        next_rfc3339("30 8 * * MON-FRI", "2026-12-25T08:30:00Z"),
        "2026-12-28T08:30:00Z" // Monday Dec 28
    );

    // Macro aliases.
    assert_eq!(
        next_rfc3339("@hourly", "2026-12-25T08:15:00Z"),
        "2026-12-25T09:00:00Z"
    );
    assert_eq!(
        next_rfc3339("@daily", "2026-12-25T08:15:00Z"),
        "2026-12-26T00:00:00Z"
    );
    assert_eq!(
        next_rfc3339("@weekly", "2026-12-25T08:15:00Z"),
        "2026-12-27T00:00:00Z"
    );
    assert_eq!(
        next_rfc3339("@monthly", "2026-12-25T08:15:00Z"),
        "2027-01-01T00:00:00Z"
    );
    assert_eq!(
        next_rfc3339("@yearly", "2026-12-25T08:15:00Z"),
        "2027-01-01T00:00:00Z"
    );
}

#[test]
fn cron_posix_dom_and_dow_union_matches_either_when_both_are_restricted() {
    // 2026-12-25 is Friday; 2026-12-28 is Monday; 2027-01-15 is Friday.
    // Expression restricts BOTH dom (15) and dow (1 = Monday): must match Dec 28 (Monday)
    // before Jan 15 (15th).
    assert_eq!(
        next_rfc3339("0 9 15 * 1", "2026-12-25T00:00:00Z"),
        "2026-12-28T09:00:00Z"
    );
    // And after Monday Jan 11, next match is Friday Jan 15 (15th)!
    assert_eq!(
        next_rfc3339("0 9 15 * 1", "2027-01-11T09:00:00Z"),
        "2027-01-15T09:00:00Z"
    );
}

#[test]
fn cron_parser_rejects_invalid_syntax_steps_ranges_and_impossible_dates_fail_closed() {
    let invalid_cases = [
        "",
        "   ",
        "* * * *",
        "* * * * * *",
        "60 * * * *",
        "* 24 * * *",
        "* * 0 * *",
        "* * 32 * *",
        "* * * 0 *",
        "* * * 13 *",
        "* * * * 8",
        "*/0 * * * *",
        "1-5/0 * * * *",
        "*/60 * * * *",
        "1/2/3 * * * *",
        "10-5 * * * *",
        "-5 * * * *",
        "5- * * * *",
        ",5 * * * *",
        "5, * * * *",
        "1,,2 * * * *",
        "abc * * * *",
        "0 0 30 2 *",
        "0 0 31 2 *",
        "0 0 31 4,6,9,11 *",
        "0 0 * * *\0",
    ];
    for case in invalid_cases {
        assert!(
            CronExpression::parse(case).is_err(),
            "expected invalid cron expression to be rejected: {case:?}"
        );
    }

    let oversized = format!("{} * * * *", "1,".repeat(MAX_CRON_EXPRESSION_LEN));
    assert!(CronExpression::parse(&oversized).is_err());
}

#[test]
fn cron_expression_serde_roundtrips_as_string_and_rejects_invalid_or_map_payloads() {
    let cases = [
        ("*/15 9-17 * * MON-FRI", "*/15 9-17 * * MON-FRI"),
        ("0 0 29 2 *", "0 0 29 2 *"),
        ("0 9 15 * 1", "0 9 15 * 1"),
        ("@daily", "0 0 * * *"),
        ("@hourly", "0 * * * *"),
    ];

    let reference_ms = ts("2026-05-10T12:00:00Z");
    for (input, expected_serialized) in cases {
        let parsed = CronExpression::parse(input).unwrap();
        let value = serde_json::to_value(&parsed).unwrap();
        assert_eq!(
            value,
            serde_json::Value::String(expected_serialized.to_owned()),
            "CronExpression must serialize as its normalized string, never as an internal struct map"
        );

        let json_text = serde_json::to_string(&parsed).unwrap();
        let decoded: CronExpression = serde_json::from_str(&json_text).unwrap();
        assert_eq!(decoded, parsed);
        assert_eq!(
            decoded.next_fire_after_unix_ms(reference_ms).unwrap(),
            parsed.next_fire_after_unix_ms(reference_ms).unwrap()
        );
    }

    assert!(serde_json::from_str::<CronExpression>("\"60 * * * *\"").is_err());
    assert!(serde_json::from_str::<CronExpression>("{\"raw\":\"* * * * *\"}").is_err());
    assert!(serde_json::from_str::<CronExpression>("42").is_err());
}
