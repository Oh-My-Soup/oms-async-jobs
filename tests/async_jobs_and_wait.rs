//! Integration tests for [`oms_async_jobs::AsyncJobManager`], auto-backgrounding, `/jobs`
//! commands, HUD projection, and [`oms_async_jobs::WaitTool`].

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use oms_async_jobs::{
    AsyncJobManager, AsyncJobManagerConfig, AutoBackgroundConfig, CancelOutcome, EvictionReason,
    ForegroundOutcome, JobCancellationSource, JobFilter, JobId, JobKind, JobOutcome, JobOwnerId,
    JobPlacement, JobSpec, JobStatus, JobWidgetBlock, JobWidgetHeadline, JobWidgetState,
    JobWidgetTone, JobWidgetView, JobsCommand, JobsCommandReport, JobsKillTarget, RingBufferConfig,
    SecretRedactor, WAIT_TOOL_ID, WaitIdleLadderConfig, WaitMode, WaitOutcome, WaitTool,
    WaitToolConfig, WaitToolDetails, execute_jobs_command, parse_jobs_command, render_jobs_report,
};
use oms_contracts::{
    BranchId, CapabilitySpec, LogicalCallId, SessionId, ToolInvocation, ToolProgressUpdate, TurnId,
};
use oms_sdk::{
    CancelSignal, Clock, DenyAllHostCapProxy, EarlierSettled, FixedClock, ProgressReporter,
    ProgressSink, SdkError, Tool, ToolExecutionContext,
};
use serde_json::json;
use tokio::sync::watch;

fn make_invocation(session_id: SessionId, args: serde_json::Value) -> ToolInvocation {
    ToolInvocation {
        logical_call_id: LogicalCallId::initial(),
        tool_id: WAIT_TOOL_ID.to_owned(),
        arguments_json: args,
        session_id,
        branch_id: BranchId::initial(),
        turn_id: TurnId::initial(),
        binding: None,
        granted_capabilities: vec![CapabilitySpec::SessionRead {
            session_scope: Some(session_id),
        }],
    }
}

fn make_context(cancel: CancelSignal, earlier_settled: EarlierSettled) -> ToolExecutionContext {
    ToolExecutionContext {
        host_caps: Arc::new(DenyAllHostCapProxy::new("wait tool does not need host fs")),
        progress: ProgressReporter::noop(LogicalCallId::initial()),
        cancel,
        earlier_settled,
    }
}

#[tokio::test]
async fn fast_foreground_job_settles_without_promoting_to_background() {
    let clock = Arc::new(FixedClock::new(10_000));
    let config = AsyncJobManagerConfig {
        auto_background: AutoBackgroundConfig::with_threshold_ms(500),
        ..AsyncJobManagerConfig::default()
    };
    let manager = AsyncJobManager::with_clock(config, clock).unwrap();
    let session = SessionId::initial();
    let spec = JobSpec::new(session, JobKind::Bash, "cargo check");

    let outcome = manager
        .run_with_auto_background(spec, None, None, None, |ctx| async move {
            ctx.append_output("checking workspace\n").unwrap();
            JobOutcome::Completed {
                summary: "check succeeded".to_owned(),
                exit_code: Some(0),
            }
        })
        .await
        .unwrap();

    match outcome {
        ForegroundOutcome::Settled { snapshot, outcome } => {
            assert_eq!(snapshot.status, JobStatus::Completed);
            assert_eq!(snapshot.exit_code, Some(0));
            assert!(matches!(outcome, JobOutcome::Completed { .. }));
        }
        other => panic!("expected Settled, got {other:?}"),
    }
    assert_eq!(
        manager
            .list_jobs(Some(&JobFilter::for_session(session)))
            .len(),
        0
    );
}

#[tokio::test]
async fn slow_foreground_job_auto_backgrounds_and_continues_across_turns() {
    let clock = Arc::new(FixedClock::new(20_000));
    let config = AsyncJobManagerConfig {
        auto_background: AutoBackgroundConfig::with_threshold_ms(30),
        ..AsyncJobManagerConfig::default()
    };
    let manager = AsyncJobManager::with_clock(config, clock).unwrap();
    let session = SessionId::initial();
    let (gate_tx, mut gate_rx) = watch::channel(false);

    let spec = JobSpec::new(session, JobKind::Bash, "cargo test --workspace")
        .with_intent("Run full workspace test suite");
    let promoted = manager
        .run_with_auto_background(spec, None, None, None, move |ctx| async move {
            ctx.append_output("compiling crates...\n").unwrap();
            gate_rx.wait_for(|ready| *ready).await.unwrap();
            ctx.append_output("all 42 tests passed\n").unwrap();
            JobOutcome::Completed {
                summary: "42 tests passed".to_owned(),
                exit_code: Some(0),
            }
        })
        .await
        .unwrap();

    let job_id = match promoted {
        ForegroundOutcome::Backgrounded {
            snapshot,
            foreground_window_spent,
        } => {
            assert!(foreground_window_spent);
            assert_eq!(snapshot.status, JobStatus::Running);
            assert_eq!(snapshot.placement, JobPlacement::Background);
            snapshot.id
        }
        other => panic!("expected Backgrounded, got {other:?}"),
    };

    // Visible in /jobs while still running across turns.
    let listed = manager.running_jobs(Some(&JobFilter::for_session(session)));
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, job_id);

    // Release worker gate and wait for settlement via WaitTool.
    let wait_tool = WaitTool::new(manager.clone(), WaitToolConfig::default()).unwrap();
    let gate_release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        gate_tx.send_replace(true);
    });
    let output = wait_tool
        .execute(
            make_invocation(session, json!({ "job_ids": [job_id.as_str()] })),
            make_context(CancelSignal::never(), EarlierSettled::default()),
        )
        .await
        .unwrap();
    gate_release.await.unwrap();

    assert!(!output.is_error);
    let details: WaitToolDetails = serde_json::from_value(output.details_json).unwrap();
    assert_eq!(details.outcome, WaitOutcome::Settled);
    assert_eq!(details.settled_job_ids, vec![job_id.clone()]);
    assert_eq!(details.still_running_job_ids.len(), 0);

    let page = manager
        .read_output_lines(
            &job_id,
            1,
            10,
            false,
            Some(&JobFilter::for_session(session)),
        )
        .unwrap();
    assert_eq!(page.lines.len(), 2);
    assert_eq!(page.lines[1].text, "all 42 tests passed");
}

#[tokio::test]
async fn immediate_auto_background_threshold_backgrounds_without_spending_foreground_credit() {
    let clock = Arc::new(FixedClock::new(30_000));
    let config = AsyncJobManagerConfig {
        auto_background: AutoBackgroundConfig::with_threshold_ms(0),
        ..AsyncJobManagerConfig::default()
    };
    let manager = AsyncJobManager::with_clock(config, clock).unwrap();
    let session = SessionId::initial();
    let (gate_tx, mut gate_rx) = watch::channel(false);

    let spec = JobSpec::new(session, JobKind::Task, "Background research");
    let outcome = manager
        .run_with_auto_background(spec, None, None, None, move |_ctx| async move {
            gate_rx.wait_for(|ready| *ready).await.unwrap();
            JobOutcome::Completed {
                summary: "done".to_owned(),
                exit_code: None,
            }
        })
        .await
        .unwrap();

    match outcome {
        ForegroundOutcome::Backgrounded {
            foreground_window_spent,
            snapshot,
        } => {
            assert!(!foreground_window_spent);
            assert_eq!(snapshot.placement, JobPlacement::Background);
        }
        other => panic!("expected immediate backgrounding, got {other:?}"),
    }
    gate_tx.send_replace(true);
}

#[tokio::test]
async fn external_cancellation_during_foreground_wait_cancels_running_job() {
    let manager = AsyncJobManager::new(AsyncJobManagerConfig {
        auto_background: AutoBackgroundConfig::with_threshold_ms(5_000),
        ..AsyncJobManagerConfig::default()
    })
    .unwrap();
    let session = SessionId::initial();
    let (cancel_src, cancel_token) = JobCancellationSource::new();

    let trigger = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        cancel_src.cancel(Some("user interrupted".to_owned()));
    });

    let outcome = manager
        .run_with_auto_background(
            JobSpec::new(session, JobKind::Bash, "sleep 300"),
            None,
            None,
            Some(cancel_token),
            |ctx| async move {
                let mut token = ctx.clone_cancel_token();
                token.cancelled().await;
                JobOutcome::Cancelled {
                    reason: token.reason(),
                }
            },
        )
        .await
        .unwrap();
    trigger.await.unwrap();

    match outcome {
        ForegroundOutcome::Cancelled { snapshot } => {
            assert_eq!(snapshot.status, JobStatus::Cancelled);
        }
        other => panic!("expected Cancelled, got {other:?}"),
    }
}

#[tokio::test]
async fn wait_tool_idle_ladder_escalates_collects_incremental_tails_and_resets_after_gap_or_progress()
 {
    let clock = Arc::new(FixedClock::new(100_000));
    let manager =
        AsyncJobManager::with_clock(AsyncJobManagerConfig::default(), clock.clone()).unwrap();
    let session = SessionId::initial();
    let (snap, _cancel) = manager
        .register_external_job(JobSpec::new(session, JobKind::Bash, "long build"))
        .unwrap();
    let job_id = snap.id;

    let wait_cfg = WaitToolConfig {
        ladder: WaitIdleLadderConfig {
            steps_ms: vec![15, 30, 50],
            reset_after_gap_ms: 60_000,
            hard_max_wait_ms: 200,
        },
        owner_id: None,
        settle_coalesce_ms: 0,
        tail_lines_per_job: 5,
    };
    let wait_tool = WaitTool::new(manager.clone(), wait_cfg).unwrap();

    // First idle wait uses step 0 (15ms) and captures lines 1..=2.
    manager
        .append_output(&job_id, "step one\nstep two\n")
        .unwrap();
    let out_first = wait_tool
        .execute(
            make_invocation(session, json!({})),
            make_context(CancelSignal::never(), EarlierSettled::default()),
        )
        .await
        .unwrap();
    let details_first: WaitToolDetails = serde_json::from_value(out_first.details_json).unwrap();
    assert_eq!(details_first.outcome, WaitOutcome::IdleTimeout);
    assert_eq!(details_first.ladder_step, 0);
    assert_eq!(details_first.applied_window_ms, 15);
    assert_eq!(details_first.next_window_ms, 30);
    assert_eq!(details_first.tails.len(), 1);
    assert_eq!(details_first.tails[0].lines.len(), 2);
    assert_eq!(details_first.tails[0].lines[0].text, "step one");
    assert_eq!(details_first.tails[0].lines[1].text, "step two");

    // Second back-to-back idle wait escalates to step 1 (30ms), and sees ONLY newly added line 3.
    clock.advance_ms(5_000);
    manager.append_output(&job_id, "step three\n").unwrap();
    let out_second = wait_tool
        .execute(
            make_invocation(session, json!({})),
            make_context(CancelSignal::never(), EarlierSettled::default()),
        )
        .await
        .unwrap();
    let details_second: WaitToolDetails = serde_json::from_value(out_second.details_json).unwrap();
    assert_eq!(details_second.outcome, WaitOutcome::IdleTimeout);
    assert_eq!(details_second.ladder_step, 1);
    assert_eq!(details_second.applied_window_ms, 30);
    assert_eq!(details_second.next_window_ms, 50);
    assert_eq!(details_second.tails[0].lines.len(), 1);
    assert_eq!(details_second.tails[0].lines[0].line_number, 3);
    assert_eq!(details_second.tails[0].lines[0].text, "step three");

    // Third idle wait with explicit max_wait_ms clamps the 50ms top step down to 20ms!
    clock.advance_ms(5_000);
    let out_clamped = wait_tool
        .execute(
            make_invocation(session, json!({ "max_wait_ms": 20 })),
            make_context(CancelSignal::never(), EarlierSettled::default()),
        )
        .await
        .unwrap();
    let details_clamped: WaitToolDetails =
        serde_json::from_value(out_clamped.details_json).unwrap();
    assert_eq!(details_clamped.ladder_step, 2);
    assert_eq!(details_clamped.applied_window_ms, 20);
    assert_eq!(details_clamped.tails[0].lines.len(), 0);

    // Advancing clock beyond reset_after_gap_ms resets the ladder back to step 0!
    clock.advance_ms(65_000);
    assert_eq!(wait_tool.current_ladder_step(session), 0);
    let out_reset = wait_tool
        .execute(
            make_invocation(session, json!({})),
            make_context(CancelSignal::never(), EarlierSettled::default()),
        )
        .await
        .unwrap();
    let details_reset: WaitToolDetails = serde_json::from_value(out_reset.details_json).unwrap();
    assert_eq!(details_reset.ladder_step, 0);
    assert_eq!(details_reset.applied_window_ms, 15);

    // Completing the job wakes WaitTool immediately and resets the streak to 0.
    manager.complete_job(&job_id, "build ok", Some(0)).unwrap();
    let out_done = wait_tool
        .execute(
            make_invocation(session, json!({})),
            make_context(CancelSignal::never(), EarlierSettled::default()),
        )
        .await
        .unwrap();
    let details_done: WaitToolDetails = serde_json::from_value(out_done.details_json).unwrap();
    assert_eq!(details_done.outcome, WaitOutcome::Settled);
    assert_eq!(details_done.settled_job_ids, vec![job_id]);
    assert_eq!(wait_tool.current_ladder_step(session), 0);
}

#[tokio::test]
async fn wait_tool_skips_short_floor_when_job_already_spent_foreground_window() {
    let clock = Arc::new(FixedClock::new(200_000));
    let manager = AsyncJobManager::with_clock(AsyncJobManagerConfig::default(), clock).unwrap();
    let session = SessionId::initial();
    let (snap, _cancel) = manager
        .register_external_job(
            JobSpec::new(session, JobKind::Bash, "cargo clippy")
                .with_placement(JobPlacement::Foreground),
        )
        .unwrap();
    manager.promote_to_background(&snap.id, true).unwrap();

    let wait_tool = WaitTool::new(
        manager,
        WaitToolConfig {
            ladder: WaitIdleLadderConfig {
                steps_ms: vec![10, 25, 40],
                reset_after_gap_ms: 60_000,
                hard_max_wait_ms: 200,
            },
            settle_coalesce_ms: 0,
            ..WaitToolConfig::default()
        },
    )
    .unwrap();

    let out = wait_tool
        .execute(
            make_invocation(session, json!({ "job_ids": [snap.id.as_str()] })),
            make_context(CancelSignal::never(), EarlierSettled::default()),
        )
        .await
        .unwrap();
    let details: WaitToolDetails = serde_json::from_value(out.details_json).unwrap();
    assert_eq!(details.outcome, WaitOutcome::IdleTimeout);
    assert_eq!(details.ladder_step, 1);
    assert_eq!(details.applied_window_ms, 25);
}

#[tokio::test]
async fn wait_tool_cancellation_aborts_wait_without_cancelling_background_job() {
    let manager = AsyncJobManager::new(AsyncJobManagerConfig::default()).unwrap();
    let session = SessionId::initial();
    let (snap, job_cancel) = manager
        .register_external_job(JobSpec::new(session, JobKind::Bash, "long job"))
        .unwrap();

    let wait_tool = WaitTool::new(
        manager.clone(),
        WaitToolConfig {
            ladder: WaitIdleLadderConfig {
                steps_ms: vec![5_000],
                reset_after_gap_ms: 60_000,
                hard_max_wait_ms: 5_000,
            },
            ..WaitToolConfig::default()
        },
    )
    .unwrap();

    let (cancel_tx, cancel_signal) = CancelSignal::channel();
    let trigger = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        cancel_tx.send_replace(true);
    });

    let err = wait_tool
        .execute(
            make_invocation(session, json!({ "job_ids": [snap.id.as_str()] })),
            make_context(cancel_signal, EarlierSettled::default()),
        )
        .await
        .unwrap_err();
    trigger.await.unwrap();

    assert!(matches!(err, SdkError::Cancelled(_)));
    assert!(!job_cancel.is_cancelled());
    assert_eq!(
        manager
            .get_job(&snap.id, Some(&JobFilter::for_session(session)))
            .unwrap()
            .status,
        JobStatus::Running
    );
}

#[tokio::test]
async fn wait_tool_mode_all_waits_for_every_targeted_job_and_rejects_invalid_inputs_fail_closed() {
    let manager = AsyncJobManager::new(AsyncJobManagerConfig::default()).unwrap();
    let session_one = SessionId::initial();
    let session_two = session_one.checked_next().unwrap();

    let (job_a, _) = manager
        .register_external_job(JobSpec::new(session_one, JobKind::Task, "worker alpha"))
        .unwrap();
    let (job_b, _) = manager
        .register_external_job(JobSpec::new(session_one, JobKind::Task, "worker beta"))
        .unwrap();
    let (foreign_job, _) = manager
        .register_external_job(JobSpec::new(session_two, JobKind::Task, "foreign worker"))
        .unwrap();

    let wait_tool = WaitTool::new(
        manager.clone(),
        WaitToolConfig {
            ladder: WaitIdleLadderConfig {
                steps_ms: vec![5_000],
                reset_after_gap_ms: 60_000,
                hard_max_wait_ms: 5_000,
            },
            settle_coalesce_ms: 0,
            ..WaitToolConfig::default()
        },
    )
    .unwrap();

    // Fail-closed validation checks: empty job_ids, zero max_wait_ms, unknown field, missing cap, foreign job.
    assert!(matches!(
        wait_tool
            .execute(
                make_invocation(session_one, json!({ "job_ids": [] })),
                make_context(CancelSignal::never(), EarlierSettled::default()),
            )
            .await,
        Err(SdkError::InvalidArgument(_))
    ));
    assert!(matches!(
        wait_tool
            .execute(
                make_invocation(session_one, json!({ "max_wait_ms": 0 })),
                make_context(CancelSignal::never(), EarlierSettled::default()),
            )
            .await,
        Err(SdkError::InvalidArgument(_))
    ));
    assert!(matches!(
        wait_tool
            .execute(
                make_invocation(session_one, json!({ "unexpected": true })),
                make_context(CancelSignal::never(), EarlierSettled::default()),
            )
            .await,
        Err(SdkError::InvalidArgument(_))
    ));
    assert!(matches!(
        wait_tool
            .execute(
                make_invocation(session_one, json!({ "job_ids": [foreign_job.id.as_str()] })),
                make_context(CancelSignal::never(), EarlierSettled::default()),
            )
            .await,
        Err(SdkError::NotFound(_))
    ));
    let mut denied_inv = make_invocation(session_one, json!({}));
    denied_inv.granted_capabilities = vec![CapabilitySpec::SessionRead {
        session_scope: Some(session_two),
    }];
    assert!(matches!(
        wait_tool
            .execute(
                denied_inv,
                make_context(CancelSignal::never(), EarlierSettled::default()),
            )
            .await,
        Err(SdkError::CapabilityDenied(_))
    ));

    // Mode::All completes only after BOTH job_a and job_b settle.
    let mgr_clone = manager.clone();
    let id_a = job_a.id.clone();
    let id_b = job_b.id.clone();
    let finisher = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(15)).await;
        mgr_clone
            .complete_job(&id_a, "alpha done", Some(0))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        mgr_clone.fail_job(&id_b, "beta failed", Some(1)).unwrap();
    });

    let out = wait_tool
        .execute(
            make_invocation(
                session_one,
                json!({
                    "job_ids": [job_a.id.as_str(), job_b.id.as_str()],
                    "mode": "all"
                }),
            ),
            make_context(CancelSignal::never(), EarlierSettled::default()),
        )
        .await
        .unwrap();
    finisher.await.unwrap();

    let details: WaitToolDetails = serde_json::from_value(out.details_json).unwrap();
    assert_eq!(details.outcome, WaitOutcome::Settled);
    assert_eq!(details.mode, WaitMode::All);
    assert_eq!(details.settled_job_ids.len(), 2);
    assert_eq!(details.still_running_job_ids.len(), 0);
}

#[test]
fn jobs_manager_enforces_lifecycle_transitions_capacity_eviction_redaction_and_hud_projection() {
    let clock = Arc::new(FixedClock::new(1_000));
    let redactor = SecretRedactor::new().with_literal("top-secret-token-xyz");
    let config = AsyncJobManagerConfig {
        max_running_jobs: 2,
        max_retained_jobs: 3,
        retention_ms: 5_000,
        consumed_eviction_ms: 1_000,
        ring_buffer: RingBufferConfig {
            max_bytes: 256,
            max_lines: 8,
            max_line_bytes: 64,
        },
        redactor,
        ..AsyncJobManagerConfig::default()
    };
    let manager = AsyncJobManager::with_clock(config, clock.clone()).unwrap();
    let session = SessionId::initial();
    let owner_main = JobOwnerId::new("main").unwrap();
    let owner_sub = JobOwnerId::new("scout").unwrap();

    let (job_one, token_one) = manager
        .register_external_job(
            JobSpec::new(
                session,
                JobKind::Bash,
                "curl -H 'Authorization: Bearer top-secret-token-xyz' https://example.com",
            )
            .with_owner(owner_main.clone()),
        )
        .unwrap();
    assert!(!job_one.label.contains("top-secret-token-xyz"));

    let (job_two, _) = manager
        .register_external_job(
            JobSpec::new(session, JobKind::Eval, "benchmark model").with_owner(owner_sub.clone()),
        )
        .unwrap();

    // Capacity exceeded for third active job, but queued job succeeds.
    assert!(
        manager
            .register_external_job(JobSpec::new(session, JobKind::Bash, "third active"))
            .is_err()
    );
    let (job_queued, _) = manager
        .register_external_job(
            JobSpec::new(session, JobKind::Task, "queued follow-up")
                .with_owner(owner_main.clone())
                .with_queued(true),
        )
        .unwrap();

    // Attach a live widget with secrets + ANSI escapes and verify sanitization.
    manager
        .update_widget_view(
            &job_one.id,
            JobWidgetView {
                title: "\x1b[31mLoad test\x1b[0m".to_owned(),
                headline: Some(JobWidgetHeadline {
                    text: "186 tok/s".to_owned(),
                    label: Some("decode".to_owned()),
                    trend: None,
                }),
                stage: Some("running with sk-1234567890abcdef".to_owned()),
                blocks: vec![JobWidgetBlock::Meter {
                    label: "progress".to_owned(),
                    value_ratio: 1.5, // clamped to 1.0
                    text: "9/9".to_owned(),
                    tone: JobWidgetTone::Success,
                }],
                state: JobWidgetState::Live,
                updated_at_unix_ms: 1_500,
            },
        )
        .unwrap();

    let hud = manager.job_lines_hud_snapshot(Some(&JobFilter::for_session(session)), 2);
    assert_eq!(hud.total_running, 3);
    assert_eq!(hud.total_queued, 1);
    assert_eq!(hud.overflow_count, 1);
    let live_widget = hud.latest_live_widget.unwrap();
    assert_eq!(live_widget.job_id, job_one.id);
    assert!(!live_widget.widget.as_ref().unwrap().title.contains('\x1b'));
    assert!(
        !live_widget
            .widget
            .as_ref()
            .unwrap()
            .stage
            .as_ref()
            .unwrap()
            .contains("sk-1234567890abcdef")
    );

    // Owner-scoped /jobs kill cannot cancel another owner's job.
    let scope_main = JobFilter::for_session_and_owner(session, Some(owner_main));
    assert_eq!(
        manager
            .cancel_job(&job_two.id, Some("nope"), Some(&scope_main))
            .unwrap(),
        CancelOutcome::NotFound
    );

    // `/jobs inspect` and `/jobs kill` work and emit zero ANSI escapes.
    manager
        .append_output(&job_one.id, "line one\nsecret top-secret-token-xyz\n")
        .unwrap();
    let inspect_cmd = parse_jobs_command(&format!("inspect {}", job_one.id)).unwrap();
    let inspect_report = execute_jobs_command(&manager, inspect_cmd, Some(&scope_main)).unwrap();
    let inspect_text = render_jobs_report(&inspect_report);
    assert!(!inspect_text.contains("top-secret-token-xyz"));
    assert!(!inspect_text.contains('\x1b'));

    let kill_report = execute_jobs_command(
        &manager,
        JobsCommand::Kill {
            target: JobsKillTarget::One {
                job_id: job_one.id.clone(),
            },
        },
        Some(&scope_main),
    )
    .unwrap();
    assert!(matches!(
        kill_report,
        JobsCommandReport::Killed { ref cancelled, .. }
            if cancelled.as_slice() == std::slice::from_ref(&job_one.id)
    ));
    assert!(token_one.is_cancelled());

    // Fail-closed: cannot complete or append output after terminal cancellation.
    assert!(manager.complete_job(&job_one.id, "late", Some(0)).is_err());
    assert!(manager.append_output(&job_one.id, "late\n").is_err());

    // Consumed job evicts after consumed_eviction_ms and leaves a tombstone.
    assert_eq!(
        manager.mark_consumed(std::slice::from_ref(&job_one.id), None),
        1
    );
    clock.advance_ms(1_500);
    assert_eq!(manager.evict_expired(), 1);
    let evicted = manager.get_evicted_job(&job_one.id, None).unwrap();
    assert_eq!(evicted.status, JobStatus::Cancelled);
    assert_eq!(evicted.reason, EvictionReason::Expired);
    assert!(evicted.result_consumed);

    // Cancel remaining jobs cleanly (including exercising deadline expiry).
    let (deadline_job, deadline_token) = manager
        .register_external_job(
            JobSpec::new(session, JobKind::Bash, "deadline task")
                .with_deadline_unix_ms(clock.now_unix_ms() + 500),
        )
        .unwrap();
    assert_eq!(manager.cancel_expired_deadlines(None).unwrap().len(), 0);
    clock.advance_ms(600);
    assert_eq!(
        manager.cancel_expired_deadlines(None).unwrap(),
        vec![deadline_job.id]
    );
    assert!(deadline_token.is_cancelled());

    let _ = manager.cancel_job(&job_two.id, None, None).unwrap();
    let _ = manager.cancel_job(&job_queued.id, None, None).unwrap();
}

#[tokio::test]
async fn wait_tool_honors_earlier_settled_batch_gate_before_checking_jobs() {
    let manager = AsyncJobManager::new(AsyncJobManagerConfig::default()).unwrap();
    let session = SessionId::initial();
    let wait_tool = WaitTool::new(manager.clone(), WaitToolConfig::default()).unwrap();

    let (first_open_tx, first_open_rx) = watch::channel(0usize);
    let earlier = EarlierSettled::new(first_open_rx, 1);

    let mgr_clone = manager.clone();
    let producer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let (snap, _) = mgr_clone
            .register_external_job(JobSpec::new(session, JobKind::Bash, "earlier batch job"))
            .unwrap();
        mgr_clone
            .complete_job(&snap.id, "finished immediately", Some(0))
            .unwrap();
        first_open_tx.send_replace(1);
    });

    let output = wait_tool
        .execute(
            make_invocation(session, json!({})),
            make_context(CancelSignal::never(), earlier),
        )
        .await
        .unwrap();
    producer.await.unwrap();

    let details: WaitToolDetails = serde_json::from_value(output.details_json).unwrap();
    assert_eq!(details.outcome, WaitOutcome::Settled);
    assert_eq!(details.settled_job_ids.len(), 1);
    assert_eq!(
        details.settled_job_ids[0],
        JobId::new("earlier-batch").unwrap()
    );
}

#[tokio::test]
async fn stale_worker_generation_cannot_mutate_or_settle_re_registered_explicit_job_id() {
    let clock = Arc::new(FixedClock::new(10_000));
    let manager = AsyncJobManager::with_clock(
        AsyncJobManagerConfig {
            retention_ms: 100,
            consumed_eviction_ms: 100,
            ..AsyncJobManagerConfig::default()
        },
        clock.clone(),
    )
    .unwrap();
    let session = SessionId::initial();
    let shared_id = JobId::new("reused-worker").unwrap();
    let (proceed_tx, mut proceed_rx) = watch::channel(false);
    let (done_tx, mut done_rx) = watch::channel(false);
    let (errors_tx, errors_rx) = watch::channel((false, false, false));

    let gen_first = manager
        .spawn_background_job(
            JobSpec::new(session, JobKind::Task, "first generation").with_id(shared_id.clone()),
            move |ctx| async move {
                proceed_rx.wait_for(|ready| *ready).await.unwrap();
                let mark_err = ctx.mark_running().is_err();
                let append_err = ctx.append_output("stale gen-1 output\n").is_err();
                let widget_err = ctx
                    .set_widget_view(JobWidgetView {
                        title: "stale widget".to_owned(),
                        headline: None,
                        stage: Some("stale".to_owned()),
                        blocks: Vec::new(),
                        state: JobWidgetState::Live,
                        updated_at_unix_ms: 99_999,
                    })
                    .is_err();
                let _prev = errors_tx.send_replace((mark_err, append_err, widget_err));
                let _done = done_tx.send_replace(true);
                JobOutcome::Completed {
                    summary: "stale completion".to_owned(),
                    exit_code: Some(0),
                }
            },
        )
        .unwrap();

    // Cancel gen 1, evict it, and re-register the same explicit JobId as gen 2 (queued).
    assert_eq!(
        manager
            .cancel_job(&shared_id, Some("stop gen 1"), None)
            .unwrap(),
        CancelOutcome::Cancelled
    );
    clock.advance_ms(200);
    assert_eq!(manager.evict_expired(), 1);

    let (gen_second, _token_second) = manager
        .register_external_job(
            JobSpec::new(session, JobKind::Task, "second generation")
                .with_id(shared_id.clone())
                .with_queued(true),
        )
        .unwrap();
    assert!(gen_second.generation > gen_first.generation);

    // Let winding-down gen-1 worker run and attempt every mutation + settlement.
    let _prev = proceed_tx.send_replace(true);
    tokio::time::timeout(Duration::from_secs(5), done_rx.wait_for(|done| *done))
        .await
        .expect("stale worker did not finish winding down")
        .unwrap();
    // Give the spawned task a brief turn to run its post-work settlement call.
    tokio::task::yield_now().await;

    let (mark_err, append_err, widget_err) = *errors_rx.borrow();
    assert!(mark_err, "stale mark_running must fail closed");
    assert!(append_err, "stale append_output must fail closed");
    assert!(widget_err, "stale set_widget_view must fail closed");

    let snap_second = manager.get_job(&shared_id, None).unwrap();
    assert_eq!(snap_second.generation, gen_second.generation);
    assert_eq!(snap_second.status, JobStatus::Running);
    assert!(snap_second.queued);
    assert_eq!(snap_second.output_lines, 0);
    assert!(
        manager
            .job_widget_snapshot(&shared_id, None)
            .unwrap()
            .widget
            .is_none()
    );
}

#[tokio::test]
async fn panicking_worker_settles_failed_releases_slot_and_wakes_wait_and_auto_background() {
    let manager = AsyncJobManager::new(AsyncJobManagerConfig {
        max_running_jobs: 1,
        auto_background: AutoBackgroundConfig::with_threshold_ms(5_000),
        ..AsyncJobManagerConfig::default()
    })
    .unwrap();
    let session = SessionId::initial();

    // Case 1: Background worker panics -> WaitTool wakes immediately and slot is freed.
    let snap = manager
        .spawn_background_job(
            JobSpec::new(session, JobKind::Task, "panic bg"),
            |_ctx| async {
                panic!("simulated background worker panic");
            },
        )
        .unwrap();

    let wait_tool = WaitTool::new(
        manager.clone(),
        WaitToolConfig {
            ladder: WaitIdleLadderConfig {
                steps_ms: vec![5_000],
                reset_after_gap_ms: 60_000,
                hard_max_wait_ms: 5_000,
            },
            settle_coalesce_ms: 0,
            ..WaitToolConfig::default()
        },
    )
    .unwrap();

    let output = tokio::time::timeout(
        Duration::from_secs(5),
        wait_tool.execute(
            make_invocation(session, json!({ "job_ids": [snap.id.as_str()] })),
            make_context(CancelSignal::never(), EarlierSettled::default()),
        ),
    )
    .await
    .expect("WaitTool hung after worker panic")
    .unwrap();

    let details: WaitToolDetails = serde_json::from_value(output.details_json).unwrap();
    assert_eq!(details.outcome, WaitOutcome::Settled);
    assert_eq!(details.settled_job_ids, vec![snap.id.clone()]);
    assert_eq!(manager.available_slots(), 1);
    let failed_snap = manager.get_job(&snap.id, None).unwrap();
    assert_eq!(failed_snap.status, JobStatus::Failed);
    assert_eq!(
        failed_snap.error_summary.as_deref(),
        Some("background job worker panicked")
    );

    // Case 2: Foreground auto-background worker panics -> returns Settled(Failed) promptly and frees slot.
    let fg_outcome = tokio::time::timeout(
        Duration::from_secs(5),
        manager.run_with_auto_background(
            JobSpec::new(session, JobKind::Task, "panic fg"),
            None,
            None,
            None,
            |_ctx| async {
                panic!("simulated foreground worker panic");
            },
        ),
    )
    .await
    .expect("run_with_auto_background hung after worker panic")
    .unwrap();

    match fg_outcome {
        ForegroundOutcome::Settled { snapshot, outcome } => {
            assert_eq!(snapshot.status, JobStatus::Failed);
            assert!(matches!(outcome, JobOutcome::Failed { .. }));
        }
        other => panic!("expected ForegroundOutcome::Settled(Failed), got {other:?}"),
    }
    assert_eq!(manager.available_slots(), 1);
    assert!(
        manager
            .list_jobs(Some(&JobFilter::default().including_foreground()))
            .iter()
            .all(|item| item.placement == JobPlacement::Background)
    );
}

#[test]
fn auto_id_allocation_never_exhausts_across_over_ten_thousand_foreground_and_evicted_jobs() {
    let clock = Arc::new(FixedClock::new(1_000));
    let manager = AsyncJobManager::with_clock(
        AsyncJobManagerConfig {
            max_running_jobs: 4,
            max_retained_jobs: 8,
            max_evicted_records: 8,
            retention_ms: 10,
            consumed_eviction_ms: 10,
            ..AsyncJobManagerConfig::default()
        },
        clock.clone(),
    )
    .unwrap();
    let session = SessionId::initial();

    // Over 10,000 sequential foreground jobs with the identical slug must never exhaust auto-IDs.
    for _step in 0..10_050usize {
        let (snap, _token) = manager
            .register_external_job(
                JobSpec::new(session, JobKind::Bash, "cargo check")
                    .with_placement(JobPlacement::Foreground),
            )
            .unwrap();
        let _done = manager.complete_job(&snap.id, "ok", Some(0)).unwrap();
        let released = manager.release_foreground_job(&snap.id).unwrap();
        assert!(released.is_some());
    }
    assert_eq!(
        manager
            .list_jobs(Some(&JobFilter::default().including_foreground()))
            .len(),
        0
    );

    // Bounded evicted tombstone ring rotates cleanly across many background jobs.
    for _step in 0..200usize {
        let (snap, _token) = manager
            .register_external_job(JobSpec::new(session, JobKind::Bash, "cargo test"))
            .unwrap();
        let _done = manager.complete_job(&snap.id, "ok", Some(0)).unwrap();
        clock.advance_ms(20);
        let _evicted = manager.evict_expired();
    }
    assert!(manager.evicted_jobs(None).len() <= 8);
}

#[tokio::test]
async fn wait_tool_fails_closed_when_valid_job_ids_are_mixed_with_unknown_or_foreign_ids() {
    let clock = Arc::new(FixedClock::new(50_000));
    let manager = AsyncJobManager::with_clock(
        AsyncJobManagerConfig {
            retention_ms: 100,
            consumed_eviction_ms: 100,
            ..AsyncJobManagerConfig::default()
        },
        clock.clone(),
    )
    .unwrap();
    let session_one = SessionId::initial();
    let session_two = session_one.checked_next().unwrap();

    let (valid_job, _) = manager
        .register_external_job(JobSpec::new(session_one, JobKind::Task, "valid job"))
        .unwrap();
    let (evicted_job, _) = manager
        .register_external_job(JobSpec::new(session_one, JobKind::Task, "evicted job"))
        .unwrap();
    manager
        .complete_job(&evicted_job.id, "done", Some(0))
        .unwrap();
    clock.advance_ms(200);
    assert_eq!(manager.evict_expired(), 1);

    let (foreign_job, _) = manager
        .register_external_job(JobSpec::new(session_two, JobKind::Task, "foreign job"))
        .unwrap();
    let (fg_job, _) = manager
        .register_external_job(
            JobSpec::new(session_one, JobKind::Task, "hidden fg")
                .with_placement(JobPlacement::Foreground),
        )
        .unwrap();

    let wait_tool = WaitTool::new(manager.clone(), WaitToolConfig::default()).unwrap();

    for args in [
        json!({ "job_ids": [valid_job.id.as_str(), "does-not-exist"], "mode": "all" }),
        json!({ "job_ids": [valid_job.id.as_str(), "does-not-exist"], "mode": "any" }),
        json!({ "job_ids": [valid_job.id.as_str(), foreign_job.id.as_str()], "mode": "all" }),
        json!({ "job_ids": [evicted_job.id.as_str(), "does-not-exist"], "mode": "any" }),
        json!({ "job_ids": [valid_job.id.as_str(), fg_job.id.as_str()], "mode": "all" }),
    ] {
        let err = wait_tool
            .execute(
                make_invocation(session_one, args),
                make_context(CancelSignal::never(), EarlierSettled::default()),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, SdkError::NotFound(_)),
            "expected NotFound, got {err:?}"
        );
    }

    // Valid live + valid evicted in-scope succeeds cleanly.
    manager.complete_job(&valid_job.id, "ok", Some(0)).unwrap();
    let ok_out = wait_tool
        .execute(
            make_invocation(
                session_one,
                json!({ "job_ids": [valid_job.id.as_str(), evicted_job.id.as_str()], "mode": "all" }),
            ),
            make_context(CancelSignal::never(), EarlierSettled::default()),
        )
        .await
        .unwrap();
    let details: WaitToolDetails = serde_json::from_value(ok_out.details_json).unwrap();
    assert_eq!(details.outcome, WaitOutcome::Settled);
    assert_eq!(details.settled_job_ids, vec![valid_job.id]);
    assert_eq!(details.evicted.len(), 1);
}

#[tokio::test]
async fn foreground_cancel_releases_row_cancel_all_none_hides_foreground_and_mark_consumed_is_scoped()
 {
    let manager = AsyncJobManager::new(AsyncJobManagerConfig {
        auto_background: AutoBackgroundConfig::with_threshold_ms(5_000),
        ..AsyncJobManagerConfig::default()
    })
    .unwrap();
    let session_a = SessionId::initial();
    let session_b = session_a.checked_next().unwrap();

    // (a) Cancelled foreground job in run_with_auto_background must be released cleanly.
    let (cancel_src, cancel_tok) = JobCancellationSource::new();
    cancel_src.cancel(Some("abort fg".to_owned()));
    let outcome = manager
        .run_with_auto_background(
            JobSpec::new(session_a, JobKind::Bash, "cancelled fg"),
            None,
            None,
            Some(cancel_tok),
            |ctx| async move {
                let mut token = ctx.clone_cancel_token();
                token.cancelled().await;
                JobOutcome::Cancelled {
                    reason: token.reason(),
                }
            },
        )
        .await
        .unwrap();
    let cancelled_id = match outcome {
        ForegroundOutcome::Cancelled { snapshot } => {
            assert_eq!(snapshot.status, JobStatus::Cancelled);
            snapshot.id
        }
        other => panic!("expected Cancelled, got {other:?}"),
    };
    assert!(
        manager
            .get_job(
                &cancelled_id,
                Some(&JobFilter::default().including_foreground())
            )
            .is_none(),
        "cancelled foreground row must not linger in manager state"
    );

    // (b) cancel_all(..., None) must only cancel visible Background jobs, not hidden Foreground jobs.
    let (bg_job, _) = manager
        .register_external_job(JobSpec::new(session_a, JobKind::Task, "visible bg"))
        .unwrap();
    let (fg_job, _) = manager
        .register_external_job(
            JobSpec::new(session_a, JobKind::Task, "hidden fg")
                .with_placement(JobPlacement::Foreground),
        )
        .unwrap();
    let cancelled_ids = manager.cancel_all(Some("stop visible"), None).unwrap();
    assert_eq!(cancelled_ids, vec![bg_job.id.clone()]);
    assert_eq!(
        manager.get_job(&fg_job.id, None).unwrap().status,
        JobStatus::Running
    );
    let cancelled_fg = manager
        .cancel_all(
            Some("stop fg explicitly"),
            Some(&JobFilter::default().including_foreground()),
        )
        .unwrap();
    assert_eq!(cancelled_fg, vec![fg_job.id]);

    // (c) mark_consumed enforces JobFilter session/owner isolation.
    let filter_a = JobFilter::for_session(session_a);
    let filter_b = JobFilter::for_session(session_b);
    assert_eq!(
        manager.mark_consumed(std::slice::from_ref(&bg_job.id), Some(&filter_b)),
        0
    );
    assert!(
        !manager
            .get_job(&bg_job.id, Some(&filter_a))
            .unwrap()
            .result_consumed
    );
    assert_eq!(
        manager.mark_consumed(std::slice::from_ref(&bg_job.id), Some(&filter_a)),
        1
    );
    assert!(
        manager
            .get_job(&bg_job.id, Some(&filter_a))
            .unwrap()
            .result_consumed
    );
}

#[tokio::test]
async fn wait_tool_mode_all_without_job_ids_waits_for_running_jobs_despite_undelivered_terminal_job()
 {
    let manager = AsyncJobManager::new(AsyncJobManagerConfig::default()).unwrap();
    let session = SessionId::initial();
    let (done_job, _) = manager
        .register_external_job(JobSpec::new(session, JobKind::Task, "already done"))
        .unwrap();
    let (running_job, _) = manager
        .register_external_job(JobSpec::new(session, JobKind::Task, "still running"))
        .unwrap();
    manager
        .complete_job(&done_job.id, "done first", Some(0))
        .unwrap();

    let wait_tool = WaitTool::new(
        manager.clone(),
        WaitToolConfig {
            ladder: WaitIdleLadderConfig {
                steps_ms: vec![25, 5_000],
                reset_after_gap_ms: 60_000,
                hard_max_wait_ms: 5_000,
            },
            settle_coalesce_ms: 0,
            ..WaitToolConfig::default()
        },
    )
    .unwrap();

    // First call with mode="all" and job_ids=None must NOT return early while running_job is still active.
    let timeout_out = wait_tool
        .execute(
            make_invocation(session, json!({ "mode": "all" })),
            make_context(CancelSignal::never(), EarlierSettled::default()),
        )
        .await
        .unwrap();
    let timeout_details: WaitToolDetails =
        serde_json::from_value(timeout_out.details_json).unwrap();
    assert_eq!(timeout_details.outcome, WaitOutcome::IdleTimeout);
    assert_eq!(timeout_details.mode, WaitMode::All);
    assert_eq!(timeout_details.settled_job_ids, vec![done_job.id.clone()]);
    assert_eq!(
        timeout_details.still_running_job_ids,
        vec![running_job.id.clone()]
    );
    assert!(
        !manager
            .get_job(&done_job.id, Some(&JobFilter::for_session(session)))
            .unwrap()
            .result_consumed
    );

    // Second call with mode="all": once running_job finishes, BOTH done_job and running_job settle together.
    let mgr_clone = manager.clone();
    let running_id = running_job.id.clone();
    let finisher = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        mgr_clone
            .complete_job(&running_id, "done second", Some(0))
            .unwrap();
    });
    let settled_out = wait_tool
        .execute(
            make_invocation(session, json!({ "mode": "all" })),
            make_context(CancelSignal::never(), EarlierSettled::default()),
        )
        .await
        .unwrap();
    finisher.await.unwrap();

    let settled_details: WaitToolDetails =
        serde_json::from_value(settled_out.details_json).unwrap();
    assert_eq!(settled_details.outcome, WaitOutcome::Settled);
    assert_eq!(settled_details.mode, WaitMode::All);
    assert!(settled_details.settled_job_ids.contains(&done_job.id));
    assert!(settled_details.settled_job_ids.contains(&running_job.id));
    assert_eq!(settled_details.still_running_job_ids.len(), 0);
}

struct FailingProgressSink {
    calls: AtomicUsize,
    cancel_on_emit: bool,
}

#[async_trait]
impl ProgressSink for FailingProgressSink {
    async fn report(&self, _update: ToolProgressUpdate, _chunk: Vec<u8>) -> Result<(), SdkError> {
        self.calls.fetch_add(1, Ordering::AcqRel);
        if self.cancel_on_emit {
            Err(SdkError::Cancelled("progress cancelled".to_owned()))
        } else {
            Err(SdkError::Internal("progress sink closed".to_owned()))
        }
    }
}

#[tokio::test]
async fn wait_tool_handles_progress_sink_errors_and_propagates_progress_cancellation() {
    let manager = AsyncJobManager::new(AsyncJobManagerConfig::default()).unwrap();
    let session = SessionId::initial();
    let (job_one, _) = manager
        .register_external_job(JobSpec::new(session, JobKind::Task, "progress test one"))
        .unwrap();
    let wait_tool = WaitTool::new(
        manager.clone(),
        WaitToolConfig {
            ladder: WaitIdleLadderConfig {
                steps_ms: vec![5_000],
                reset_after_gap_ms: 60_000,
                hard_max_wait_ms: 5_000,
            },
            settle_coalesce_ms: 0,
            ..WaitToolConfig::default()
        },
    )
    .unwrap();

    // Non-cancellation sink failure disables further advisory emits without breaking wait settlement.
    let broken_sink = Arc::new(FailingProgressSink {
        calls: AtomicUsize::new(0),
        cancel_on_emit: false,
    });
    let mgr_clone = manager.clone();
    let id_clone = job_one.id.clone();
    let updater = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(15)).await;
        mgr_clone.append_output(&id_clone, "tick 1\n").unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        mgr_clone.append_output(&id_clone, "tick 2\n").unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        mgr_clone.complete_job(&id_clone, "done", Some(0)).unwrap();
    });
    let mut ctx = make_context(CancelSignal::never(), EarlierSettled::default());
    ctx.progress = ProgressReporter::new(LogicalCallId::initial(), broken_sink.clone());
    let output = wait_tool
        .execute(
            make_invocation(session, json!({ "job_ids": [job_one.id.as_str()] })),
            ctx,
        )
        .await
        .unwrap();
    updater.await.unwrap();
    let details: WaitToolDetails = serde_json::from_value(output.details_json).unwrap();
    assert_eq!(details.outcome, WaitOutcome::Settled);
    assert!(broken_sink.calls.load(Ordering::Acquire) <= 1);

    // Progress sink returning Cancelled must propagate SdkError::Cancelled.
    let (job_two, _) = manager
        .register_external_job(JobSpec::new(session, JobKind::Task, "progress test two"))
        .unwrap();
    let cancelling_sink = Arc::new(FailingProgressSink {
        calls: AtomicUsize::new(0),
        cancel_on_emit: true,
    });
    let stop_ticker = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop_ticker);
    let mgr_two = manager.clone();
    let id_two = job_two.id.clone();
    let ticker = tokio::spawn(async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !stop_flag.load(Ordering::Acquire) && tokio::time::Instant::now() < deadline {
            mgr_two
                .append_output(&id_two, "trigger progress\n")
                .unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    let mut cancel_ctx = make_context(CancelSignal::never(), EarlierSettled::default());
    cancel_ctx.progress = ProgressReporter::new(LogicalCallId::initial(), cancelling_sink);
    let err = wait_tool
        .execute(
            make_invocation(session, json!({ "job_ids": [job_two.id.as_str()] })),
            cancel_ctx,
        )
        .await
        .unwrap_err();
    stop_ticker.store(true, Ordering::Release);
    ticker.await.unwrap();
    assert!(matches!(err, SdkError::Cancelled(_)));
}
