# oms-async-jobs

Opt-in cross-turn async job manager, unified `wait` tool with progressive idle backoff ladder, live job widgets for TUI `JobLines` HUD, and crash-safe persistent cron/interval/rate-limit scheduler (`[P1-24]`) for [OMS](https://github.com/Oh-My-Soup/oms-next).

## Capabilities

### Cross-Turn `AsyncJobManager`, `/jobs` & `JobWidgetSnapshot`
- **Auto-Backgrounding (`AutoBackgroundConfig`)**: Runs foreground jobs up to a configurable threshold (default `60s`, respecting caller timeouts minus a safety buffer) and automatically promotes long-running jobs into cross-turn background jobs without losing output or cancellation state.
- **Typed Identities & Strict Lifecycle**: Validated `JobId`, `JobOwnerId`, and non-wrapping `JobGeneration` (`CS-27`, `CS-36`) with fail-closed `Running -> Completed | Failed | Cancelled` state transitions, cooperative `JobCancellationToken`s, and session/owner scope isolation.
- **Bounded Output Ring Buffer (`BoundedOutputRingBuffer`)**: Enforces explicit byte, line, and single-line limits (`CS-37`), preserves 1-based monotonic line numbers across evictions, folds `\r` progress overwrites, detects binary streams, strips terminal escape sequences (`CSI`/`OSC`/`APC`/bidi), and redacts secrets before storage.
- **`/jobs` Command & `JobLines` HUD (`widgets`)**: Parses and renders `/jobs`, `/jobs full`, `/jobs inspect <id>`, and `/jobs kill <id|all>` without raw ANSI escapes, and projects `JobWidgetSnapshot` + `JobLinesHudSnapshot` (`project_job_lines_hud`) for TUI `JobLines` rendering (prioritizing run-holding jobs and computing `+N more` overflow cleanly).

### Unified `WaitTool` (`oms-sdk::Tool`)
- **Specific or Any-Job Waiting**: Supports waiting on explicit `job_ids` or any active job in the caller's session (`WaitMode::Any` and `WaitMode::All`), surfacing undelivered terminal results immediately and honoring `earlier_settled` batch ordering.
- **Progressive Idle Backoff Ladder (`WaitIdleLadderConfig`)**: Escalates idle wake windows progressively (default `5s -> 15s -> 60s -> 4m`), skips the short floor once a job has spent its foreground auto-background window, resets automatically after real progress or idle gaps, and enforces a hard bounded max-wait timeout (`MAX_WAIT_TIMEOUT_MS = 30m`).
- **Incremental Output Tails & Cooperative Cancellation**: Tracks per-reader `(JobId, JobGeneration)` cursors so consecutive idle wakes show only unseen lines, and exits promptly with `SdkError::Cancelled` on caller cancellation without killing the underlying background jobs.

### Crash-Safe `Scheduler` (`/schedule`, `/heartbeat`, Cron/Interval/Rate-Limit Triggers)
- **Pure-Rust 5-Field Cron Engine (`CronExpression`)**: Zero-unsafe parser and bounded calendar-jump next-fire evaluator supporting minute/hour/dom/month/dow, wildcards, ranges, steps (`*/s`, `a-b/s`, `a/s`), comma lists, named months/weekdays, Sunday as `0` or `7`, macro aliases (`@hourly`, `@daily`, `@weekly`, `@monthly`, `@yearly`), POSIX DOM/DOW union rules, and leap days (`Feb 29`) across century boundaries (`2096 -> 2104`) with zero external date/cron crates.
- **Four Trigger Kinds (`TriggerKind`)**: `OneShot`, `Interval`, `Cron`, and `RateLimitReset` (with `resolve_rate_limit_reset_at` and dynamic `notify_rate_limit_reset` arming), plus `MaxIterations` caps, `pause`/`resume`/`cancel`/`cancel_all`, and `/schedule` + `/heartbeat` + `/heartbeats` command parsing.
- **Atomic Durable Stores (`ScheduleStore`)**:
  - `SqliteScheduleStore`: Private (`0600` on Unix / owner-only ACL on Windows) SQLite WAL database (`synchronous = FULL`, `BEGIN IMMEDIATE` claim transactions, symlink rejection on DB + `-wal`/`-shm`/`-journal` sidecars, clean handle drop on `Drop`).
  - `JsonScheduleStore`: Private atomic JSON file store combining `oms-platform-fs-safe::ConfinedRoot` bounded symlink-free reads with `oms-platform-user::private::replace_file` (`0600` temp file, `sync_all`, handle drop before rename, atomic replace).
  - `InMemoryScheduleStore`: Thread-safe ephemeral store for non-persistent sessions and tests.
- **Crash Safety & Missed-Run Coalescing**: `claim_due` advances and durably persists `next_fire_at_unix_ms` and `run_count` **before** delivering prompts, rolling back only on `DeliveryOutcome::Busy`. On restart, `MissedRunPolicy::CoalesceSingleLateFire` collapses offline missed runs into at most one late fire (never a replay storm), while `MissedRunPolicy::SkipMissedToNextFuture` skips overdue slots cleanly.

## RFC-0001 / RFC-0002 Security Model

- `#![forbid(unsafe_code)]` across the entire crate (`CS-15`, `CS-64`).
- Session-scoped capability enforcement (`CapabilitySpec::SessionRead`) on `WaitTool` (`RFC-0001 R13`, `CS-34`).
- Strict fail-closed validation on identifiers, JSON schemas (`deny_unknown_fields`), cron syntax, impossible calendar dates, storage corruption, and symlinks (`CS-27`, `CS-34`).
- Checked and saturating arithmetic throughout (`CS-36`, `#![warn(clippy::arithmetic_side_effects)]`).
- Explicit bounds on ring buffers, job registries, eviction tombstones, tail cursors, widget blocks, cron search horizons, and stored schedules (`CS-37`).
- Automatic terminal-control stripping (`oms_sdk::sanitize_terminal_text`) and secret redaction (`SecretRedactor`, redacted `Debug`) across job output, labels, widgets, errors, and persisted schedules (`CS-54`, `CS-55`, `R19`).

## Development

Requires Rust `1.100.1` with `oms-contracts` and `oms-platform` checked out alongside this repository.

```bash
cargo test --all-features
```

## License

[MIT](LICENSE)
