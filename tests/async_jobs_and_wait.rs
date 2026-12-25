use std::{sync::Arc, time::Duration};

use oms_async_jobs::{
    AsyncJobManager, AsyncJobManagerConfig, AutoBackgroundConfig, CancelOutcome, EvictionReason,
    ForegroundOutcome, JobCancellationSource, JobFilter, JobId, JobKind, JobOutcome, JobOwnerId,
    JobPlacement, JobSpec, JobStatus, JobWidgetBlock, JobWidgetHeadline, JobWidgetState,
    JobWidgetTone, JobWidgetView, JobsCommand, JobsCommandReport, JobsKillTarget, RingBufferConfig,
    SecretRedactor, WAIT_TOOL_ID, WaitIdleLadderConfig, WaitMode, WaitOutcome, WaitTool,
    WaitToolConfig, WaitToolDetails, execute_jobs_command, parse_jobs_command, render_jobs_report,
};
use oms_contracts::{BranchId, CapabilitySpec, LogicalCallId, SessionId, ToolInvocation, TurnId};
use oms_sdk::{
    CancelSignal, Clock, DenyAllHostCapProxy, EarlierSettled, FixedClock, ProgressReporter,
    SdkError, Tool, ToolExecutionContext,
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
                steps_ms: vec![1_000],
                reset_after_gap_ms: 60_000,
                hard_max_wait_ms: 1_000,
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
    assert_eq!(manager.mark_consumed(std::slice::from_ref(&job_one.id)), 1);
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
