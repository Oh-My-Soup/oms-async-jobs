//! Integration tests for crash-safe [`oms_async_jobs::Scheduler`] persistence (SQLite WAL,
//! atomic JSON, and in-memory stores), missed-run coalescing, rate-limit resets, and slash
//! command parsing/formatting.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use oms_async_jobs::{
    AsyncJobsError, ClaimedSchedule, CoalesceReport, CreateScheduleInput,
    DEFAULT_RATE_LIMIT_RESET_GRACE_MS, DeliveryOutcome, HeartbeatSlashCommand,
    HeartbeatsManageCommand, InMemoryScheduleStore, JobCancellationSource, JsonScheduleStore,
    MAX_SCHEDULE_EXPRESSION_LABEL_BYTES, MaxIterations, MissedRunPolicy, ScheduleDeliveryHost,
    ScheduleDeliveryMode, ScheduleId, ScheduleOrigin, ScheduleSlashCommand, ScheduleStatus,
    ScheduleStore, ScheduledPromptRecord, Scheduler, SchedulerConfig, SecretRedactor,
    SqliteScheduleStore, TriggerKind, UsageWindowSnapshot, build_scheduled_prompt_text,
    format_schedule_list, format_schedule_record, format_schedule_status_line,
    parse_heartbeat_command, parse_heartbeat_trigger, parse_heartbeats_manage_command,
    parse_rfc3339_utc_ms, parse_schedule_command, resolve_rate_limit_reset_at,
    resolve_schedule_when,
};
use oms_contracts::SessionId;
use oms_sdk::{Clock, FixedClock};
use tempfile::TempDir;

#[derive(Default)]
struct RecordingHost {
    delivered: Mutex<Vec<(String, String)>>,
    busy: AtomicBool,
    fail_once: AtomicBool,
}

impl RecordingHost {
    fn count(&self) -> usize {
        self.delivered.lock().unwrap().len()
    }

    fn entries(&self) -> Vec<(String, String)> {
        self.delivered.lock().unwrap().clone()
    }
}

#[async_trait]
impl ScheduleDeliveryHost for RecordingHost {
    async fn deliver(
        &self,
        record: &ScheduledPromptRecord,
        prompt_text: String,
    ) -> Result<DeliveryOutcome, AsyncJobsError> {
        if self.busy.load(Ordering::Acquire) {
            return Ok(DeliveryOutcome::Busy);
        }
        if self.fail_once.swap(false, Ordering::AcqRel) {
            return Err(AsyncJobsError::Storage(
                "delivery failed with token=sk-secretvalue123456".to_owned(),
            ));
        }
        self.delivered
            .lock()
            .unwrap()
            .push((record.id.as_str().to_owned(), prompt_text));
        Ok(DeliveryOutcome::Delivered)
    }
}

#[tokio::test]
async fn sqlite_store_persists_across_restart_coalesces_missed_runs_and_drops_handles_before_cleanup()
 {
    let base_dir = TempDir::new().unwrap();
    let owned_dir = base_dir.path().join("sqlite-drop-check");
    let db_path = owned_dir.join("schedules.sqlite3");
    let session = SessionId::initial();
    let start_ms = parse_rfc3339_utc_ms("2026-05-01T00:00:00Z").unwrap();

    // Process 1: create an interval schedule (every 60s) and a cron schedule (every 15m).
    {
        let clock = Arc::new(FixedClock::new(start_ms));
        let store: Arc<dyn ScheduleStore> = Arc::new(SqliteScheduleStore::open(&db_path).unwrap());
        let scheduler = Scheduler::with_clock(store, SchedulerConfig::default(), clock).unwrap();

        scheduler
            .create(CreateScheduleInput {
                session_id: session,
                id: None,
                origin: ScheduleOrigin::Heartbeat,
                delivery_mode: ScheduleDeliveryMode::FollowUp,
                label: Some("health check".to_owned()),
                prompt: "Check build health".to_owned(),
                trigger: TriggerKind::Interval {
                    interval_ms: 60_000,
                },
                expression_label: "every 1m".to_owned(),
                max_iterations: None,
            })
            .unwrap();

        scheduler
            .create(CreateScheduleInput {
                session_id: session,
                id: None,
                origin: ScheduleOrigin::Heartbeat,
                delivery_mode: ScheduleDeliveryMode::Steer,
                label: Some("quarter hour".to_owned()),
                prompt: "Summarize CI".to_owned(),
                trigger: TriggerKind::Cron {
                    expression: "*/15 * * * *".to_owned(),
                },
                expression_label: "*/15 * * * *".to_owned(),
                max_iterations: None,
            })
            .unwrap();
    }

    // Process 2: restart 2 hours later (120 missed 1m slots and 8 missed 15m cron slots!).
    let restart_ms = parse_rfc3339_utc_ms("2026-05-01T02:00:00Z").unwrap();
    {
        let clock = Arc::new(FixedClock::new(restart_ms));
        let store: Arc<dyn ScheduleStore> = Arc::new(SqliteScheduleStore::open(&db_path).unwrap());
        let scheduler =
            Scheduler::with_clock(store, SchedulerConfig::default(), clock.clone()).unwrap();
        let host = RecordingHost::default();

        let coalesce = scheduler.recover_on_startup(session).unwrap();
        assert_eq!(coalesce.schedules_affected, 2);
        assert_eq!(coalesce.pending_late_fires, 2);
        assert!(coalesce.total_missed_slots_coalesced >= 120);

        // Poll delivers each schedule EXACTLY ONCE (never a replay storm!).
        let poll = scheduler.poll_due(session, &host).await.unwrap();
        assert_eq!(poll.delivered.len(), 2);
        assert_eq!(host.count(), 2);

        // Immediate second poll delivers ZERO because next_fire_at advanced strictly past restart_ms.
        let second_poll = scheduler.poll_due(session, &host).await.unwrap();
        assert_eq!(second_poll.delivered.len(), 0);
        assert_eq!(host.count(), 2);

        let listed = scheduler.list(session, false).unwrap();
        assert_eq!(listed.len(), 2);
        for rec in &listed {
            assert_eq!(rec.run_count, 1);
            assert!(rec.next_fire_at_unix_ms.unwrap() > restart_ms);
        }

        // Explicitly drop scheduler + store handles before directory removal (Windows CI safety).
        drop(scheduler);
    }

    std::fs::remove_dir_all(&owned_dir).unwrap();
    assert!(!owned_dir.exists());
}

#[tokio::test]
async fn json_store_atomic_persistence_crash_safe_claim_busy_rollback_and_skip_policy() {
    let dir = TempDir::new().unwrap();
    let json_path = dir.path().join("scheduled-prompts.json");
    let session = SessionId::initial();
    let start_ms = parse_rfc3339_utc_ms("2026-06-01T08:00:00Z").unwrap();
    let clock = Arc::new(FixedClock::new(start_ms));

    let store: Arc<dyn ScheduleStore> = Arc::new(JsonScheduleStore::open(&json_path).unwrap());
    let scheduler = Scheduler::with_clock(
        store,
        SchedulerConfig {
            redactor: SecretRedactor::new().with_literal("my-secret-prompt-token"),
            ..SchedulerConfig::default()
        },
        clock.clone(),
    )
    .unwrap();

    let created = scheduler
        .create(CreateScheduleInput {
            session_id: session,
            id: None,
            origin: ScheduleOrigin::Schedule,
            delivery_mode: ScheduleDeliveryMode::FollowUp,
            label: None,
            prompt: "Deploy with my-secret-prompt-token".to_owned(),
            trigger: TriggerKind::Interval {
                interval_ms: 30_000,
            },
            expression_label: "every 30s".to_owned(),
            max_iterations: Some(MaxIterations::new(2).unwrap()),
        })
        .unwrap();
    assert!(!created.prompt.contains("my-secret-prompt-token"));
    assert!(!format!("{created:?}").contains("my-secret-prompt-token"));

    // Advance to first due time; host is Busy -> claim rolls back unfired!
    clock.advance_ms(30_000);
    let host = RecordingHost::default();
    host.busy.store(true, Ordering::Release);
    let busy_report = scheduler.poll_due(session, &host).await.unwrap();
    assert_eq!(busy_report.delivered.len(), 0);
    assert_eq!(busy_report.deferred_busy, vec![created.id.clone()]);
    assert_eq!(
        scheduler
            .get(session, &created.id)
            .unwrap()
            .unwrap()
            .run_count,
        0
    );

    // Host recovers, but fails once -> claim is STILL persisted (no duplicate retry!) and last_error is redacted.
    host.busy.store(false, Ordering::Release);
    host.fail_once.store(true, Ordering::Release);
    let err_report = scheduler.poll_due(session, &host).await.unwrap();
    assert_eq!(err_report.failed, vec![created.id.clone()]);
    let after_err = scheduler.get(session, &created.id).unwrap().unwrap();
    assert_eq!(after_err.run_count, 1);
    assert!(after_err.last_error.as_deref().is_some());
    assert!(
        !after_err
            .last_error
            .as_deref()
            .unwrap()
            .contains("sk-secretvalue123456")
    );

    // Reload from disk into a new Scheduler instance and fire iteration 2/2 -> transitions to Completed!
    drop(scheduler);
    clock.advance_ms(30_000);
    let reloaded_store: Arc<dyn ScheduleStore> =
        Arc::new(JsonScheduleStore::open(&json_path).unwrap());
    let reloaded =
        Scheduler::with_clock(reloaded_store, SchedulerConfig::default(), clock.clone()).unwrap();
    let final_poll = reloaded.poll_due(session, &host).await.unwrap();
    assert_eq!(final_poll.delivered, vec![created.id.clone()]);
    let completed = reloaded.get(session, &created.id).unwrap().unwrap();
    assert_eq!(completed.status, ScheduleStatus::Completed);
    assert_eq!(completed.run_count, 2);
    assert_eq!(completed.next_fire_at_unix_ms, None);

    // Verify SkipMissedToNextFuture skips overdue recurring runs without firing late.
    let recurring = reloaded
        .create(CreateScheduleInput {
            session_id: session,
            id: None,
            origin: ScheduleOrigin::Heartbeat,
            delivery_mode: ScheduleDeliveryMode::FollowUp,
            label: Some("skip test".to_owned()),
            prompt: "Ping".to_owned(),
            trigger: TriggerKind::Interval {
                interval_ms: 60_000,
            },
            expression_label: "every 1m".to_owned(),
            max_iterations: None,
        })
        .unwrap();
    clock.advance_ms(10 * 60_000);
    let skip_store: Arc<dyn ScheduleStore> = Arc::new(JsonScheduleStore::open(&json_path).unwrap());
    let skip_scheduler = Scheduler::with_clock(
        skip_store,
        SchedulerConfig {
            missed_run_policy: MissedRunPolicy::SkipMissedToNextFuture,
            ..SchedulerConfig::default()
        },
        clock.clone(),
    )
    .unwrap();
    let skipped = skip_scheduler.recover_on_startup(session).unwrap();
    assert_eq!(skipped.schedules_affected, 1);
    assert_eq!(skipped.skipped_or_expired, 1);
    assert_eq!(skipped.pending_late_fires, 0);
    assert_eq!(
        skip_scheduler
            .poll_due(session, &host)
            .await
            .unwrap()
            .delivered
            .len(),
        0
    );
    let skipped_rec = skip_scheduler.get(session, &recurring.id).unwrap().unwrap();
    assert!(skipped_rec.next_fire_at_unix_ms.unwrap() > clock.now_unix_ms());
    assert!(skipped_rec.missed_runs_coalesced >= 10);
}

#[tokio::test]
async fn rate_limit_reset_trigger_pause_resume_cancel_and_session_isolation() {
    let start_ms = parse_rfc3339_utc_ms("2026-07-01T12:00:00Z").unwrap();
    let clock = Arc::new(FixedClock::new(start_ms));
    let store: Arc<dyn ScheduleStore> = Arc::new(InMemoryScheduleStore::new());
    let scheduler =
        Scheduler::with_clock(store, SchedulerConfig::default(), clock.clone()).unwrap();
    let session_a = SessionId::initial();
    let session_b = session_a.checked_next().unwrap();

    // Resolve rate-limit reset preferring latest exhausted window / explicit block.
    let resolved_reset = resolve_rate_limit_reset_at(
        start_ms,
        &[start_ms + 120_000],
        &[
            UsageWindowSnapshot {
                resets_at_unix_ms: start_ms + 300_000,
                exhausted: true,
            },
            UsageWindowSnapshot {
                resets_at_unix_ms: start_ms + 60_000,
                exhausted: false,
            },
        ],
    );
    assert_eq!(resolved_reset, Some(start_ms + 300_000));

    // Create a RateLimitReset schedule initially unarmed, then arm via notify_rate_limit_reset.
    let rl_sched = scheduler
        .create(CreateScheduleInput {
            session_id: session_a,
            id: None,
            origin: ScheduleOrigin::Schedule,
            delivery_mode: ScheduleDeliveryMode::FollowUp,
            label: None,
            prompt: "Resume refactoring".to_owned(),
            trigger: TriggerKind::RateLimitReset {
                provider_key: Some("anthropic/active".to_owned()),
                reset_at_unix_ms: None,
                grace_ms: DEFAULT_RATE_LIMIT_RESET_GRACE_MS,
            },
            expression_label: "reset".to_owned(),
            max_iterations: None,
        })
        .unwrap();
    assert_eq!(rl_sched.next_fire_at_unix_ms, None);

    // Notification for a different provider does not arm it.
    assert_eq!(
        scheduler
            .notify_rate_limit_reset(session_a, Some("openai/active"), start_ms + 100_000)
            .unwrap()
            .len(),
        0
    );
    let armed = scheduler
        .notify_rate_limit_reset(session_a, Some("anthropic/active"), start_ms + 100_000)
        .unwrap();
    assert_eq!(armed.len(), 1);
    assert_eq!(
        armed[0].next_fire_at_unix_ms,
        Some(start_ms + 100_000 + DEFAULT_RATE_LIMIT_RESET_GRACE_MS)
    );

    // Session B cannot pause or cancel Session A's schedule.
    assert!(
        scheduler
            .pause(session_b, rl_sched.id.as_str())
            .unwrap()
            .is_none()
    );
    assert!(
        scheduler
            .cancel(session_b, rl_sched.id.as_str())
            .unwrap()
            .is_none()
    );

    // Pause clears next_fire_at; resume restores it and fires once when due.
    let paused = scheduler
        .pause(session_a, rl_sched.id.as_str())
        .unwrap()
        .unwrap();
    assert_eq!(paused.status, ScheduleStatus::Paused);
    assert_eq!(paused.next_fire_at_unix_ms, None);

    clock.advance_ms(200_000);
    let resumed = scheduler
        .resume(session_a, rl_sched.id.as_str())
        .unwrap()
        .unwrap();
    assert_eq!(resumed.status, ScheduleStatus::Active);
    assert_eq!(resumed.next_fire_at_unix_ms, Some(clock.now_unix_ms()));

    let host = RecordingHost::default();
    let poll = scheduler.poll_due(session_a, &host).await.unwrap();
    assert_eq!(poll.delivered, vec![rl_sched.id.clone()]);
    // Schedule origin delivers verbatim prompt (not wrapped as heartbeat).
    assert_eq!(host.entries()[0].1, "Resume refactoring");
    assert_eq!(
        scheduler
            .get(session_a, &rl_sched.id)
            .unwrap()
            .unwrap()
            .status,
        ScheduleStatus::Completed
    );
}

#[tokio::test]
async fn scheduler_async_loop_fires_due_schedule_and_stops_cleanly_on_cancellation() {
    let now_ms = parse_rfc3339_utc_ms("2026-08-01T00:00:00Z").unwrap();
    let clock = Arc::new(FixedClock::new(now_ms));
    let store: Arc<dyn ScheduleStore> = Arc::new(SqliteScheduleStore::open_in_memory().unwrap());
    let scheduler =
        Arc::new(Scheduler::with_clock(store, SchedulerConfig::default(), clock.clone()).unwrap());
    let session = SessionId::initial();
    let host = Arc::new(RecordingHost::default());
    let (cancel_src, cancel_token) = JobCancellationSource::new();

    scheduler
        .create(CreateScheduleInput {
            session_id: session,
            id: None,
            origin: ScheduleOrigin::Heartbeat,
            delivery_mode: ScheduleDeliveryMode::FollowUp,
            label: Some("boot check".to_owned()),
            prompt: "Run status probe".to_owned(),
            trigger: TriggerKind::OneShot {
                fire_at_unix_ms: now_ms,
            },
            expression_label: "in 0s".to_owned(),
            max_iterations: None,
        })
        .unwrap();

    let sched_clone = Arc::clone(&scheduler);
    let host_clone = Arc::clone(&host);
    let loop_handle = tokio::spawn(async move {
        sched_clone
            .run_until_cancelled(session, host_clone, cancel_token)
            .await
            .unwrap();
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while host.count() == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for scheduled prompt delivery"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    cancel_src.cancel(Some("shutdown".to_owned()));
    tokio::time::timeout(Duration::from_secs(5), loop_handle)
        .await
        .expect("scheduler loop did not exit promptly on cancellation")
        .unwrap();

    let entries = host.entries();
    assert_eq!(entries.len(), 1);
    assert!(entries[0].1.contains("automated heartbeat"));
    assert!(entries[0].1.contains("Run status probe"));
}

#[test]
fn slash_command_parsers_and_formatters_cover_schedule_and_heartbeat_grammars() {
    let now_ms = parse_rfc3339_utc_ms("2026-09-01T10:00:00Z").unwrap();

    assert_eq!(
        parse_schedule_command("").unwrap(),
        ScheduleSlashCommand::List
    );
    assert_eq!(
        parse_schedule_command("cancel all").unwrap(),
        ScheduleSlashCommand::Cancel {
            target: "all".to_owned()
        }
    );
    assert_eq!(
        parse_schedule_command("2h30m run full suite").unwrap(),
        ScheduleSlashCommand::Add {
            when: "2h30m".to_owned(),
            prompt: "run full suite".to_owned(),
        }
    );

    let dur = resolve_schedule_when("2h30m", now_ms, None, None).unwrap();
    assert_eq!(
        dur,
        TriggerKind::OneShot {
            fire_at_unix_ms: now_ms + 9_000_000
        }
    );
    let clk = resolve_schedule_when("14:05", now_ms, None, None).unwrap();
    assert_eq!(
        clk,
        TriggerKind::OneShot {
            fire_at_unix_ms: parse_rfc3339_utc_ms("2026-09-01T14:05:00Z").unwrap()
        }
    );
    let reset_trig = resolve_schedule_when("reset", now_ms, Some(now_ms + 60_000), None).unwrap();
    assert!(matches!(reset_trig, TriggerKind::RateLimitReset { .. }));
    assert!(resolve_schedule_when("reset", now_ms, None, None).is_err());

    let hb_cmd =
        parse_heartbeat_command("\"0 9 * * 1\" Check weekly digest --steer --max-iterations 4")
            .unwrap();
    assert_eq!(
        hb_cmd,
        HeartbeatSlashCommand::Set {
            schedule_text: "0 9 * * 1".to_owned(),
            prompt: "Check weekly digest".to_owned(),
            delivery_mode: Some(ScheduleDeliveryMode::Steer),
            max_iterations: Some(MaxIterations::new(4).unwrap()),
        }
    );
    // Preserve multiple distinct quoted substrings in a heartbeat prompt.
    let quoted_hb = parse_heartbeat_command("every 5m \"Check\" and \"verify\"").unwrap();
    assert_eq!(
        quoted_hb,
        HeartbeatSlashCommand::Set {
            schedule_text: "every 5m".to_owned(),
            prompt: "\"Check\" and \"verify\"".to_owned(),
            delivery_mode: None,
            max_iterations: None,
        }
    );

    let (trigger, expr) = parse_heartbeat_trigger("every 5m", now_ms, None, None).unwrap();
    assert_eq!(
        trigger,
        TriggerKind::Interval {
            interval_ms: 300_000
        }
    );
    assert_eq!(expr, "every 5m");

    assert_eq!(
        parse_heartbeats_manage_command("pause all").unwrap(),
        HeartbeatsManageCommand::Pause {
            target: "all".to_owned()
        }
    );

    let store = Arc::new(InMemoryScheduleStore::new());
    let scheduler = Scheduler::with_clock(
        store,
        SchedulerConfig::default(),
        Arc::new(FixedClock::new(now_ms)),
    )
    .unwrap();
    let rec = scheduler
        .create(CreateScheduleInput {
            session_id: SessionId::initial(),
            id: None,
            origin: ScheduleOrigin::Heartbeat,
            delivery_mode: ScheduleDeliveryMode::FollowUp,
            label: Some("digest".to_owned()),
            prompt: "Summarize PRs".to_owned(),
            trigger,
            expression_label: expr,
            max_iterations: Some(MaxIterations::new(3).unwrap()),
        })
        .unwrap();

    assert!(build_scheduled_prompt_text(&rec).contains("automated heartbeat"));
    assert!(format_schedule_record(&rec).contains("runs=0/3"));
    assert!(format_schedule_list(std::slice::from_ref(&rec), now_ms).contains("Summarize PRs"));
    assert!(
        format_schedule_status_line(std::slice::from_ref(&rec), now_ms)
            .unwrap()
            .contains("scheduled")
    );
}

#[test]
fn json_store_fails_closed_on_corrupt_payload_and_symlinks() {
    let dir = TempDir::new().unwrap();
    let corrupt_path = dir.path().join("corrupt.json");
    std::fs::write(&corrupt_path, b"{ not valid json").unwrap();
    assert!(JsonScheduleStore::open(&corrupt_path).is_err());

    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let target = dir.path().join("real.json");
        std::fs::write(&target, b"{\"schema_version\":1,\"schedules\":[]}").unwrap();
        let link = dir.path().join("link.json");
        symlink(&target, &link).unwrap();
        assert!(JsonScheduleStore::open(&link).is_err());

        let db_target = dir.path().join("real.sqlite");
        std::fs::write(&db_target, b"").unwrap();
        let db_link = dir.path().join("link.sqlite");
        symlink(&db_target, &db_link).unwrap();
        assert!(SqliteScheduleStore::open(&db_link).is_err());

        // World-writable directory fails owner-only check on SqliteScheduleStore::open.
        let world_dir = dir.path().join("world-writable");
        std::fs::create_dir(&world_dir).unwrap();
        std::fs::set_permissions(&world_dir, std::fs::Permissions::from_mode(0o777)).unwrap();
        assert!(SqliteScheduleStore::open(world_dir.join("schedules.sqlite3")).is_err());
    }
}

#[test]
fn scheduler_and_json_store_enforce_expression_label_bounds_nonzero_session_and_unique_ids() {
    let dir = TempDir::new().unwrap();
    let now_ms = parse_rfc3339_utc_ms("2026-10-01T00:00:00Z").unwrap();
    let clock = Arc::new(FixedClock::new(now_ms));
    let store: Arc<dyn ScheduleStore> = Arc::new(InMemoryScheduleStore::new());
    let scheduler = Scheduler::with_clock(store, SchedulerConfig::default(), clock).unwrap();

    // Oversized expression_label fails closed on Scheduler::create.
    let oversized_err = scheduler
        .create(CreateScheduleInput {
            session_id: SessionId::initial(),
            id: None,
            origin: ScheduleOrigin::Heartbeat,
            delivery_mode: ScheduleDeliveryMode::FollowUp,
            label: None,
            prompt: "ping".to_owned(),
            trigger: TriggerKind::Interval {
                interval_ms: 60_000,
            },
            expression_label: "x".repeat(MAX_SCHEDULE_EXPRESSION_LABEL_BYTES + 1),
            max_iterations: None,
        })
        .unwrap_err();
    assert!(matches!(oversized_err, AsyncJobsError::InvalidArgument(_)));

    // Tampered JSON containing SessionId(0) fails closed.
    let zero_sid_path = dir.path().join("zero-session.json");
    let zero_sid_json = r#"{
        "schema_version": 1,
        "schedules": [{
            "id": "hb-zero",
            "session_id": 0,
            "status": "active",
            "origin": "heartbeat",
            "delivery_mode": "follow_up",
            "prompt": "ping",
            "trigger": { "kind": "interval", "interval_ms": 60000 },
            "expression_label": "every 1m",
            "run_count": 0,
            "missed_runs_coalesced": 0,
            "created_at_unix_ms": 1700000000000,
            "updated_at_unix_ms": 1700000000000,
            "next_fire_at_unix_ms": 1700000060000
        }]
    }"#;
    std::fs::write(&zero_sid_path, zero_sid_json).unwrap();
    assert!(matches!(
        JsonScheduleStore::open(&zero_sid_path),
        Err(AsyncJobsError::Storage(_))
    ));

    // Tampered JSON containing duplicate ScheduleIds fails closed.
    let dup_id_path = dir.path().join("dup-ids.json");
    let dup_id_json = r#"{
        "schema_version": 1,
        "schedules": [
            {
                "id": "hb-dup",
                "session_id": 1,
                "status": "active",
                "origin": "heartbeat",
                "delivery_mode": "follow_up",
                "prompt": "first",
                "trigger": { "kind": "interval", "interval_ms": 60000 },
                "expression_label": "every 1m",
                "run_count": 0,
                "missed_runs_coalesced": 0,
                "created_at_unix_ms": 1700000000000,
                "updated_at_unix_ms": 1700000000000,
                "next_fire_at_unix_ms": 1700000060000
            },
            {
                "id": "hb-dup",
                "session_id": 1,
                "status": "active",
                "origin": "heartbeat",
                "delivery_mode": "follow_up",
                "prompt": "second",
                "trigger": { "kind": "interval", "interval_ms": 60000 },
                "expression_label": "every 1m",
                "run_count": 0,
                "missed_runs_coalesced": 0,
                "created_at_unix_ms": 1700000000001,
                "updated_at_unix_ms": 1700000000001,
                "next_fire_at_unix_ms": 1700000060001
            }
        ]
    }"#;
    std::fs::write(&dup_id_path, dup_id_json).unwrap();
    assert!(matches!(
        JsonScheduleStore::open(&dup_id_path),
        Err(AsyncJobsError::Storage(_))
    ));
}

struct FailingErrorRecordStore {
    inner: InMemoryScheduleStore,
}

impl ScheduleStore for FailingErrorRecordStore {
    fn load_all(&self) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        self.inner.load_all()
    }

    fn list_for_session(
        &self,
        session_id: SessionId,
        include_inactive: bool,
    ) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        self.inner.list_for_session(session_id, include_inactive)
    }

    fn get(&self, id: &ScheduleId) -> Result<Option<ScheduledPromptRecord>, AsyncJobsError> {
        self.inner.get(id)
    }

    fn insert(&self, record: ScheduledPromptRecord) -> Result<(), AsyncJobsError> {
        self.inner.insert(record)
    }

    fn update(&self, record: ScheduledPromptRecord) -> Result<(), AsyncJobsError> {
        self.inner.update(record)
    }

    fn claim_due(
        &self,
        session_id: SessionId,
        now_unix_ms: u64,
    ) -> Result<Vec<ClaimedSchedule>, AsyncJobsError> {
        self.inner.claim_due(session_id, now_unix_ms)
    }

    fn restore_unclaimed(
        &self,
        previous: &ScheduledPromptRecord,
        now_unix_ms: u64,
    ) -> Result<bool, AsyncJobsError> {
        self.inner.restore_unclaimed(previous, now_unix_ms)
    }

    fn record_delivery_error(
        &self,
        _id: &ScheduleId,
        _error_message: &str,
        _now_unix_ms: u64,
    ) -> Result<(), AsyncJobsError> {
        Err(AsyncJobsError::Storage(
            "simulated disk write failure".to_owned(),
        ))
    }

    fn next_fire_at(&self, session_id: SessionId) -> Result<Option<u64>, AsyncJobsError> {
        self.inner.next_fire_at(session_id)
    }

    fn coalesce_missed(
        &self,
        session_id: SessionId,
        now_unix_ms: u64,
        policy: MissedRunPolicy,
    ) -> Result<CoalesceReport, AsyncJobsError> {
        self.inner.coalesce_missed(session_id, now_unix_ms, policy)
    }
}

#[tokio::test]
async fn scheduler_poll_due_surfaces_record_delivery_error_storage_failure_after_finishing_claims()
{
    let now_ms = parse_rfc3339_utc_ms("2026-11-01T00:00:00Z").unwrap();
    let clock = Arc::new(FixedClock::new(now_ms));
    let store: Arc<dyn ScheduleStore> = Arc::new(FailingErrorRecordStore {
        inner: InMemoryScheduleStore::new(),
    });
    let scheduler = Scheduler::with_clock(store, SchedulerConfig::default(), clock).unwrap();
    let session = SessionId::initial();

    scheduler
        .create(CreateScheduleInput {
            session_id: session,
            id: Some(ScheduleId::new("due-first").unwrap()),
            origin: ScheduleOrigin::Schedule,
            delivery_mode: ScheduleDeliveryMode::FollowUp,
            label: None,
            prompt: "first prompt".to_owned(),
            trigger: TriggerKind::OneShot {
                fire_at_unix_ms: now_ms,
            },
            expression_label: "now".to_owned(),
            max_iterations: None,
        })
        .unwrap();
    scheduler
        .create(CreateScheduleInput {
            session_id: session,
            id: Some(ScheduleId::new("due-second").unwrap()),
            origin: ScheduleOrigin::Schedule,
            delivery_mode: ScheduleDeliveryMode::FollowUp,
            label: None,
            prompt: "second prompt".to_owned(),
            trigger: TriggerKind::OneShot {
                fire_at_unix_ms: now_ms,
            },
            expression_label: "now".to_owned(),
            max_iterations: None,
        })
        .unwrap();

    let host = RecordingHost::default();
    host.fail_once.store(true, Ordering::Release);
    let err = scheduler.poll_due(session, &host).await.unwrap_err();
    assert!(matches!(err, AsyncJobsError::Storage(_)));
    // Second already-claimed prompt was still delivered before surfacing the storage write failure.
    assert_eq!(host.count(), 1);
}

struct CountingScheduleStore {
    inner: SqliteScheduleStore,
    claim_due_calls: AtomicUsize,
    restore_calls: AtomicUsize,
    next_fire_at_calls: AtomicUsize,
    coalesce_calls: AtomicUsize,
}

impl CountingScheduleStore {
    fn open_in_memory() -> Self {
        Self {
            inner: SqliteScheduleStore::open_in_memory().unwrap(),
            claim_due_calls: AtomicUsize::new(0),
            restore_calls: AtomicUsize::new(0),
            next_fire_at_calls: AtomicUsize::new(0),
            coalesce_calls: AtomicUsize::new(0),
        }
    }

    fn claim_calls(&self) -> usize {
        self.claim_due_calls.load(Ordering::Acquire)
    }

    fn restore_calls(&self) -> usize {
        self.restore_calls.load(Ordering::Acquire)
    }

    fn next_fire_calls(&self) -> usize {
        self.next_fire_at_calls.load(Ordering::Acquire)
    }

    fn coalesce_calls(&self) -> usize {
        self.coalesce_calls.load(Ordering::Acquire)
    }
}

impl ScheduleStore for CountingScheduleStore {
    fn load_all(&self) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        self.inner.load_all()
    }

    fn list_for_session(
        &self,
        session_id: SessionId,
        include_inactive: bool,
    ) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        self.inner.list_for_session(session_id, include_inactive)
    }

    fn get(&self, id: &ScheduleId) -> Result<Option<ScheduledPromptRecord>, AsyncJobsError> {
        self.inner.get(id)
    }

    fn insert(&self, record: ScheduledPromptRecord) -> Result<(), AsyncJobsError> {
        self.inner.insert(record)
    }

    fn update(&self, record: ScheduledPromptRecord) -> Result<(), AsyncJobsError> {
        self.inner.update(record)
    }

    fn claim_due(
        &self,
        session_id: SessionId,
        now_unix_ms: u64,
    ) -> Result<Vec<ClaimedSchedule>, AsyncJobsError> {
        self.claim_due_calls.fetch_add(1, Ordering::AcqRel);
        self.inner.claim_due(session_id, now_unix_ms)
    }

    fn restore_unclaimed(
        &self,
        previous: &ScheduledPromptRecord,
        now_unix_ms: u64,
    ) -> Result<bool, AsyncJobsError> {
        self.restore_calls.fetch_add(1, Ordering::AcqRel);
        self.inner.restore_unclaimed(previous, now_unix_ms)
    }

    fn record_delivery_error(
        &self,
        id: &ScheduleId,
        error_message: &str,
        now_unix_ms: u64,
    ) -> Result<(), AsyncJobsError> {
        self.inner
            .record_delivery_error(id, error_message, now_unix_ms)
    }

    fn next_fire_at(&self, session_id: SessionId) -> Result<Option<u64>, AsyncJobsError> {
        self.next_fire_at_calls.fetch_add(1, Ordering::AcqRel);
        self.inner.next_fire_at(session_id)
    }

    fn coalesce_missed(
        &self,
        session_id: SessionId,
        now_unix_ms: u64,
        policy: MissedRunPolicy,
    ) -> Result<CoalesceReport, AsyncJobsError> {
        self.coalesce_calls.fetch_add(1, Ordering::AcqRel);
        self.inner.coalesce_missed(session_id, now_unix_ms, policy)
    }
}

#[tokio::test(start_paused = true)]
async fn scheduler_async_loop_honors_busy_retry_backoff_and_avoids_redundant_delivery_polls() {
    let now_ms = parse_rfc3339_utc_ms("2026-12-01T00:00:00Z").unwrap();
    let clock = Arc::new(FixedClock::new(now_ms));
    let counting_store = Arc::new(CountingScheduleStore::open_in_memory());
    let store: Arc<dyn ScheduleStore> = Arc::clone(&counting_store) as Arc<dyn ScheduleStore>;
    let scheduler = Arc::new(
        Scheduler::with_clock(
            store,
            SchedulerConfig {
                busy_retry_ms: 80,
                ..SchedulerConfig::default()
            },
            clock,
        )
        .unwrap(),
    );
    let session = SessionId::initial();
    let host = Arc::new(RecordingHost::default());
    host.busy.store(true, Ordering::Release);

    let mut observer_mutations = scheduler.subscribe_mutations();

    scheduler
        .create(CreateScheduleInput {
            session_id: session,
            id: Some(ScheduleId::new("busy-backoff-job").unwrap()),
            origin: ScheduleOrigin::Schedule,
            delivery_mode: ScheduleDeliveryMode::FollowUp,
            label: None,
            prompt: "Run while busy then recover".to_owned(),
            trigger: TriggerKind::OneShot {
                fire_at_unix_ms: now_ms,
            },
            expression_label: "now".to_owned(),
            max_iterations: None,
        })
        .unwrap();
    let _seen_create = *observer_mutations.borrow_and_update();

    let (cancel_src, cancel_token) = JobCancellationSource::new();
    let sched_clone = Arc::clone(&scheduler);
    let host_clone = Arc::clone(&host);
    let loop_handle = tokio::spawn(async move {
        sched_clone
            .run_until_cancelled(session, host_clone, cancel_token)
            .await
            .unwrap();
    });

    // Under deterministic paused virtual time with busy_retry_ms = 80ms, advancing 200ms fires
    // claims at t=0ms, t=80ms, and t=160ms (exactly 3 bounded retries; never a 0ms spin loop).
    tokio::time::sleep(Duration::from_millis(200)).await;
    let claims_while_busy = counting_store.claim_calls();
    let restores_while_busy = counting_store.restore_calls();
    assert_eq!(
        claims_while_busy, 3,
        "expected deterministic busy backoff retries at 0ms/80ms/160ms, got {claims_while_busy}"
    );
    assert_eq!(restores_while_busy, claims_while_busy);
    assert_eq!(host.count(), 0);

    // Clear any startup recovery mutation before clearing Busy so `observer_mutations.changed()`
    // below strictly proves that delivery itself emitted a mutation notification at t=240ms.
    let _seen_before_delivery = *observer_mutations.borrow_and_update();
    host.busy.store(false, Ordering::Release);
    tokio::time::timeout(Duration::from_secs(1), observer_mutations.changed())
        .await
        .expect("observer did not receive delivery mutation")
        .unwrap();
    assert_eq!(host.count(), 1);

    // No redundant poll cycle may occur after delivery while idle.
    let claims_at_delivery = counting_store.claim_calls();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        counting_store.claim_calls(),
        claims_at_delivery,
        "poll_due self-mutation must not trigger a redundant poll cycle after delivery"
    );

    // Creating a new due schedule while idle still wakes run_until_cancelled promptly.
    scheduler
        .create(CreateScheduleInput {
            session_id: session,
            id: Some(ScheduleId::new("idle-wakeup-job").unwrap()),
            origin: ScheduleOrigin::Schedule,
            delivery_mode: ScheduleDeliveryMode::FollowUp,
            label: None,
            prompt: "Wake idle scheduler".to_owned(),
            trigger: TriggerKind::OneShot {
                fire_at_unix_ms: now_ms,
            },
            expression_label: "now".to_owned(),
            max_iterations: None,
        })
        .unwrap();
    let second_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while host.count() < 2 {
        assert!(
            tokio::time::Instant::now() < second_deadline,
            "idle scheduler loop did not wake promptly on new schedule creation"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    cancel_src.cancel(Some("shutdown".to_owned()));
    tokio::time::timeout(Duration::from_secs(5), loop_handle)
        .await
        .expect("scheduler loop did not exit promptly on cancellation")
        .unwrap();
}

#[tokio::test]
async fn disabled_scheduler_run_until_cancelled_fails_closed_without_mutating_store_or_spinning() {
    let created_ms = parse_rfc3339_utc_ms("2026-12-01T00:00:00Z").unwrap();
    let later_ms = parse_rfc3339_utc_ms("2026-12-01T01:00:00Z").unwrap();
    let counting_store = Arc::new(CountingScheduleStore::open_in_memory());
    let store: Arc<dyn ScheduleStore> = Arc::clone(&counting_store) as Arc<dyn ScheduleStore>;
    let session = SessionId::initial();

    // Seed an active recurring schedule while enabled, then move clock forward so it is overdue.
    let enabled_scheduler = Scheduler::with_clock(
        Arc::clone(&store),
        SchedulerConfig::default(),
        Arc::new(FixedClock::new(created_ms)),
    )
    .unwrap();
    let created = enabled_scheduler
        .create(CreateScheduleInput {
            session_id: session,
            id: Some(ScheduleId::new("overdue-before-disable").unwrap()),
            origin: ScheduleOrigin::Heartbeat,
            delivery_mode: ScheduleDeliveryMode::FollowUp,
            label: Some("pre-existing heartbeat".to_owned()),
            prompt: "Check health".to_owned(),
            trigger: TriggerKind::Interval {
                interval_ms: 60_000,
            },
            expression_label: "every 1m".to_owned(),
            max_iterations: None,
        })
        .unwrap();

    // Reopen scheduler with enabled = false at a later timestamp where the schedule is overdue.
    let disabled_scheduler = Scheduler::with_clock(
        Arc::clone(&store),
        SchedulerConfig {
            enabled: false,
            ..SchedulerConfig::default()
        },
        Arc::new(FixedClock::new(later_ms)),
    )
    .unwrap();
    let host = Arc::new(RecordingHost::default());
    let (_cancel_src, cancel_token) = JobCancellationSource::new();

    let result = tokio::time::timeout(
        Duration::from_secs(2),
        disabled_scheduler.run_until_cancelled(
            session,
            Arc::clone(&host) as Arc<dyn ScheduleDeliveryHost>,
            cancel_token,
        ),
    )
    .await
    .expect("disabled run_until_cancelled must fail closed immediately instead of spinning");
    assert!(matches!(result, Err(AsyncJobsError::Disabled(_))));

    // Direct recover_on_startup also fails closed without mutating persisted state.
    assert!(matches!(
        disabled_scheduler.recover_on_startup(session),
        Err(AsyncJobsError::Disabled(_))
    ));

    // Zero coalescing, claiming, or next_fire_at hammering occurred, and persisted row is intact.
    assert_eq!(counting_store.coalesce_calls(), 0);
    assert_eq!(counting_store.claim_calls(), 0);
    assert_eq!(counting_store.next_fire_calls(), 0);
    assert_eq!(host.count(), 0);
    let persisted = disabled_scheduler
        .get(session, &created.id)
        .unwrap()
        .unwrap();
    assert_eq!(persisted, created);
}

#[test]
fn scheduler_persists_redacted_prefixed_env_and_database_url_secrets() {
    let dir = TempDir::new().unwrap();
    let json_path = dir.path().join("redacted-schedules.json");
    let now_ms = parse_rfc3339_utc_ms("2026-12-02T00:00:00Z").unwrap();
    let clock = Arc::new(FixedClock::new(now_ms));
    let store: Arc<dyn ScheduleStore> = Arc::new(JsonScheduleStore::open(&json_path).unwrap());
    let scheduler = Scheduler::with_clock(store, SchedulerConfig::default(), clock).unwrap();

    let created = scheduler
        .create(CreateScheduleInput {
            session_id: SessionId::initial(),
            id: None,
            origin: ScheduleOrigin::Schedule,
            delivery_mode: ScheduleDeliveryMode::FollowUp,
            label: Some("X-Auth-Token: hdrsecret99".to_owned()),
            prompt: "DB_PASSWORD=pgsecret99 OPENAI_API_KEY=custom-openai-99 psql postgres://admin:dburlpass99@db.internal:5432/app".to_owned(),
            trigger: TriggerKind::OneShot {
                fire_at_unix_ms: now_ms + 60_000,
            },
            expression_label: "in 1m".to_owned(),
            max_iterations: None,
        })
        .unwrap();

    let raw_on_disk = std::fs::read_to_string(&json_path).unwrap();
    for secret in [
        "hdrsecret99",
        "pgsecret99",
        "custom-openai-99",
        "dburlpass99",
    ] {
        assert!(!created.prompt.contains(secret));
        assert!(!created.label.as_deref().unwrap_or("").contains(secret));
        assert!(!raw_on_disk.contains(secret));
    }
    assert!(raw_on_disk.contains("postgres://admin:[REDACTED]@db.internal:5432/app"));
}

#[tokio::test]
async fn scheduler_busy_rollback_uses_cas_to_avoid_resurrecting_completed_or_updated_rows() {
    struct GatedBusyHost {
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
        first_call: AtomicBool,
    }

    #[async_trait]
    impl ScheduleDeliveryHost for GatedBusyHost {
        async fn deliver(
            &self,
            _record: &ScheduledPromptRecord,
            _prompt_text: String,
        ) -> Result<DeliveryOutcome, AsyncJobsError> {
            if self.first_call.swap(false, Ordering::AcqRel) {
                self.entered.notify_one();
                self.release.notified().await;
                Ok(DeliveryOutcome::Busy)
            } else {
                Ok(DeliveryOutcome::Delivered)
            }
        }
    }

    let dir = TempDir::new().unwrap();
    let stores: Vec<(&str, Arc<dyn ScheduleStore>)> = vec![
        ("in_memory", Arc::new(InMemoryScheduleStore::new())),
        (
            "json",
            Arc::new(JsonScheduleStore::open(dir.path().join("cas.json")).unwrap()),
        ),
        (
            "sqlite",
            Arc::new(SqliteScheduleStore::open(dir.path().join("cas.sqlite3")).unwrap()),
        ),
    ];

    for (label, store) in stores {
        let base_ms = parse_rfc3339_utc_ms("2026-12-03T00:00:00Z").unwrap();
        let clock = Arc::new(FixedClock::new(base_ms));
        let scheduler = Arc::new(
            Scheduler::with_clock(
                Arc::clone(&store),
                SchedulerConfig::default(),
                Arc::clone(&clock) as Arc<dyn Clock>,
            )
            .unwrap(),
        );
        let session = SessionId::initial();

        // Case 1: Recurring schedule with max_iterations = 2.
        // poll #1 claims run 1 at +10s and suspends; poll #2 claims run 2 at +20s -> Completed.
        // poll #1 then returns Busy: CAS must NOT resurrect Completed back to Active!
        let rec = scheduler
            .create(CreateScheduleInput {
                session_id: session,
                id: None,
                origin: ScheduleOrigin::Schedule,
                delivery_mode: ScheduleDeliveryMode::FollowUp,
                label: Some(format!("cas-complete-{label}")),
                prompt: "check".to_owned(),
                trigger: TriggerKind::Interval {
                    interval_ms: 10_000,
                },
                expression_label: "every 10s".to_owned(),
                max_iterations: Some(MaxIterations::new(2).unwrap()),
            })
            .unwrap();

        let host = Arc::new(GatedBusyHost {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            first_call: AtomicBool::new(true),
        });
        clock.advance_ms(10_000);
        let sched_first = Arc::clone(&scheduler);
        let host_first = Arc::clone(&host);
        let poll1 =
            tokio::spawn(async move { sched_first.poll_due(session, host_first.as_ref()).await });

        host.entered.notified().await;
        // Advance clock to second due slot and run poll #2 to completion.
        clock.advance_ms(10_000);
        let poll2_report = scheduler.poll_due(session, host.as_ref()).await.unwrap();
        assert_eq!(poll2_report.delivered, vec![rec.id.clone()]);
        let after_poll2 = scheduler.get(session, &rec.id).unwrap().unwrap();
        assert_eq!(after_poll2.status, ScheduleStatus::Completed);
        assert_eq!(after_poll2.run_count, 2);

        // Release poll #1 which returns Busy -> CAS rollback must decline to overwrite Completed.
        host.release.notify_one();
        let poll1_report = poll1.await.unwrap().unwrap();
        assert!(
            poll1_report.deferred_busy.is_empty(),
            "[{label}] stale Busy rollback must not resurrect Completed schedule"
        );
        let final_rec = scheduler.get(session, &rec.id).unwrap().unwrap();
        assert_eq!(final_rec.status, ScheduleStatus::Completed);
        assert_eq!(final_rec.run_count, 2);
        assert_eq!(final_rec.next_fire_at_unix_ms, None);

        // Case 2: Concurrent pause + resume during delivery must not be clobbered by Busy rollback.
        let rec2 = scheduler
            .create(CreateScheduleInput {
                session_id: session,
                id: None,
                origin: ScheduleOrigin::Schedule,
                delivery_mode: ScheduleDeliveryMode::FollowUp,
                label: Some(format!("cas-pause-resume-{label}")),
                prompt: "check2".to_owned(),
                trigger: TriggerKind::Interval {
                    interval_ms: 10_000,
                },
                expression_label: "every 10s".to_owned(),
                max_iterations: None,
            })
            .unwrap();
        let host2 = Arc::new(GatedBusyHost {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            first_call: AtomicBool::new(true),
        });
        clock.advance_ms(10_000);
        let sched_pr = Arc::clone(&scheduler);
        let host_pr = Arc::clone(&host2);
        let poll_pr =
            tokio::spawn(async move { sched_pr.poll_due(session, host_pr.as_ref()).await });

        host2.entered.notified().await;
        clock.advance_ms(3_000);
        assert!(
            scheduler
                .pause(session, rec2.id.as_str())
                .unwrap()
                .is_some()
        );
        clock.advance_ms(2_000);
        let resumed = scheduler
            .resume(session, rec2.id.as_str())
            .unwrap()
            .unwrap();
        host2.release.notify_one();
        let pr_report = poll_pr.await.unwrap().unwrap();
        assert_eq!(pr_report.deferred_busy.len(), 0);
        let after_pr = scheduler.get(session, &rec2.id).unwrap().unwrap();
        assert_eq!(after_pr.run_count, 1);
        assert_eq!(
            after_pr.next_fire_at_unix_ms, resumed.next_fire_at_unix_ms,
            "[{label}] stale Busy rollback clobbered pause+resume"
        );

        // Case 3: Normal uncontested one-shot Busy rollback still restores Active (run_count=0).
        let oneshot = scheduler
            .create(CreateScheduleInput {
                session_id: session,
                id: None,
                origin: ScheduleOrigin::Schedule,
                delivery_mode: ScheduleDeliveryMode::FollowUp,
                label: Some(format!("cas-oneshot-busy-{label}")),
                prompt: "one-shot".to_owned(),
                trigger: TriggerKind::OneShot {
                    fire_at_unix_ms: clock.now_unix_ms() + 1_000,
                },
                expression_label: "in 1s".to_owned(),
                max_iterations: None,
            })
            .unwrap();
        clock.advance_ms(1_000);
        let busy_host = RecordingHost {
            busy: AtomicBool::new(true),
            ..RecordingHost::default()
        };
        let oneshot_report = scheduler.poll_due(session, &busy_host).await.unwrap();
        assert_eq!(oneshot_report.deferred_busy, vec![oneshot.id.clone()]);
        let restored = scheduler.get(session, &oneshot.id).unwrap().unwrap();
        assert_eq!(restored.status, ScheduleStatus::Active);
        assert_eq!(restored.run_count, 0);
    }
}

#[test]
fn scheduler_create_enforces_per_session_limit_atomically_under_concurrency() {
    let dir = TempDir::new().unwrap();
    let sqlite_path = dir.path().join("concurrent-limit.sqlite3");
    let json_path = dir.path().join("concurrent-limit.json");

    let stores: Vec<(&str, Arc<dyn ScheduleStore>)> = vec![
        ("in_memory", Arc::new(InMemoryScheduleStore::new())),
        (
            "json",
            Arc::new(JsonScheduleStore::open(&json_path).unwrap()),
        ),
        (
            "sqlite",
            Arc::new(SqliteScheduleStore::open(&sqlite_path).unwrap()),
        ),
    ];

    for (label, store) in stores {
        let now_ms = parse_rfc3339_utc_ms("2026-12-03T01:00:00Z").unwrap();
        let clock = Arc::new(FixedClock::new(now_ms));
        let scheduler = Arc::new(
            Scheduler::with_clock(
                store,
                SchedulerConfig {
                    max_schedules_per_session: 3,
                    ..SchedulerConfig::default()
                },
                clock,
            )
            .unwrap(),
        );
        let session = SessionId::initial();
        let barrier = Arc::new(std::sync::Barrier::new(10));
        let mut handles = Vec::new();
        for idx in 0..10usize {
            let sched = Arc::clone(&scheduler);
            let gate = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                gate.wait();
                sched.create(CreateScheduleInput {
                    session_id: session,
                    id: None,
                    origin: ScheduleOrigin::Schedule,
                    delivery_mode: ScheduleDeliveryMode::FollowUp,
                    label: Some(format!("worker-{idx}")),
                    prompt: format!("concurrent task {idx}"),
                    trigger: TriggerKind::OneShot {
                        fire_at_unix_ms: now_ms + 60_000,
                    },
                    expression_label: "in 1m".to_owned(),
                    max_iterations: None,
                })
            }));
        }

        let mut succeeded = 0usize;
        let mut capacity_errors = 0usize;
        for handle in handles {
            match handle.join().unwrap() {
                Ok(_) => succeeded += 1,
                Err(AsyncJobsError::CapacityExceeded(_)) => capacity_errors += 1,
                Err(other) => panic!("[{label}] unexpected error: {other}"),
            }
        }
        assert_eq!(succeeded, 3, "[{label}] expected exact session cap");
        assert_eq!(capacity_errors, 7, "[{label}] expected 7 capacity errors");
        assert_eq!(scheduler.list(session, false).unwrap().len(), 3);
    }

    // Distinct SqliteScheduleStore connections (simulating separate processes) also enforce the cap.
    let multi_path = dir.path().join("multiprocess-limit.sqlite3");
    let _init = SqliteScheduleStore::open(&multi_path).unwrap();
    let now_ms = parse_rfc3339_utc_ms("2026-12-03T02:00:00Z").unwrap();
    let session = SessionId::initial();
    let barrier = Arc::new(std::sync::Barrier::new(6));
    let mut handles = Vec::new();
    for idx in 0..6usize {
        let path = multi_path.clone();
        let gate = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let store: Arc<dyn ScheduleStore> = Arc::new(SqliteScheduleStore::open(&path).unwrap());
            let clock = Arc::new(FixedClock::new(now_ms));
            let sched = Scheduler::with_clock(
                store,
                SchedulerConfig {
                    max_schedules_per_session: 2,
                    ..SchedulerConfig::default()
                },
                clock,
            )
            .unwrap();
            gate.wait();
            sched.create(CreateScheduleInput {
                session_id: session,
                id: Some(ScheduleId::new(format!("proc-sched-{idx}")).unwrap()),
                origin: ScheduleOrigin::Schedule,
                delivery_mode: ScheduleDeliveryMode::FollowUp,
                label: None,
                prompt: format!("proc task {idx}"),
                trigger: TriggerKind::OneShot {
                    fire_at_unix_ms: now_ms + 60_000,
                },
                expression_label: "in 1m".to_owned(),
                max_iterations: None,
            })
        }));
    }
    let mut ok_count = 0usize;
    let mut cap_count = 0usize;
    for handle in handles {
        match handle.join().unwrap() {
            Ok(_) => ok_count += 1,
            Err(AsyncJobsError::CapacityExceeded(_)) => cap_count += 1,
            Err(other) => panic!("unexpected multi-connection error: {other}"),
        }
    }
    assert_eq!(ok_count, 2);
    assert_eq!(cap_count, 4);
}

#[cfg(unix)]
#[test]
fn schedule_stores_reject_symlink_ancestors_and_narrow_group_writable_parent_dirs() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = TempDir::new().unwrap();
    let real_root = dir.path().join("real-root");
    std::fs::create_dir(&real_root).unwrap();
    let sym_grandparent = dir.path().join("sym-grandparent");
    std::os::unix::fs::symlink(&real_root, &sym_grandparent).unwrap();

    // Both JSON and SQLite stores must reject ancestor symlinks without creating nested dirs.
    assert!(JsonScheduleStore::open(sym_grandparent.join("nested/schedules.json")).is_err());
    assert!(SqliteScheduleStore::open(sym_grandparent.join("nested/schedules.sqlite3")).is_err());
    assert!(
        !real_root.join("nested").exists(),
        "rejected symlink-ancestor open must not create subdirectories inside target"
    );

    // Group-writable existing parent directory (`0o775`) must have group-write stripped (`0o755`).
    let group_dir = dir.path().join("group-writable-parent");
    std::fs::create_dir(&group_dir).unwrap();
    std::fs::set_permissions(&group_dir, std::fs::Permissions::from_mode(0o775)).unwrap();
    let _json = JsonScheduleStore::open(group_dir.join("schedules.json")).unwrap();
    let mode_after_json = std::fs::symlink_metadata(&group_dir).unwrap().mode() & 0o777;
    assert_eq!(
        mode_after_json & 0o022,
        0,
        "group/other write bits must be stripped on JsonScheduleStore parent: {mode_after_json:o}"
    );

    let group_dir_sql = dir.path().join("group-writable-sqlite");
    std::fs::create_dir(&group_dir_sql).unwrap();
    std::fs::set_permissions(&group_dir_sql, std::fs::Permissions::from_mode(0o770)).unwrap();
    let _sql = SqliteScheduleStore::open(group_dir_sql.join("schedules.sqlite3")).unwrap();
    let mode_after_sql = std::fs::symlink_metadata(&group_dir_sql).unwrap().mode() & 0o777;
    assert_eq!(
        mode_after_sql & 0o022,
        0,
        "group/other write bits must be stripped on SqliteScheduleStore parent: {mode_after_sql:o}"
    );
}
