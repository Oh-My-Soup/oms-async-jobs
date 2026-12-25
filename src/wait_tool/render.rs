//! JSON schema and plain-text summary formatting for [`crate::wait_tool::WaitTool`].

use serde_json::json;

use crate::{
    jobs::{EvictionReason, command::format_duration_compact},
    wait_tool::{MAX_WAIT_JOB_IDS, MAX_WAIT_TIMEOUT_MS, WaitOutcome, WaitToolDetails},
};

/// Return the JSON Schema describing [`crate::wait_tool::WaitInput`].
pub fn wait_input_schema_json() -> serde_json::Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "job_ids": {
                "type": "array",
                "items": { "type": "string", "minLength": 1, "maxLength": 128 },
                "minItems": 1,
                "maxItems": MAX_WAIT_JOB_IDS,
                "description": "Specific async job IDs to wait on. Omit to wait on any active job in the session."
            },
            "mode": {
                "type": "string",
                "enum": ["any", "all"],
                "default": "any",
                "description": "Whether to return when any watched job finishes ('any') or only once all watched jobs settle ('all')."
            },
            "max_wait_ms": {
                "type": "integer",
                "minimum": 1,
                "maximum": MAX_WAIT_TIMEOUT_MS,
                "description": "Optional per-call upper bound (ms) on how long to block before returning an idle update."
            },
            "include_output_tail": {
                "type": "boolean",
                "default": true,
                "description": "Include incremental new output lines from running jobs on idle timeout."
            }
        }
    })
}

pub(super) fn render_wait_summary(details: &WaitToolDetails) -> String {
    match details.outcome {
        WaitOutcome::NothingToWaitFor => {
            if details.evicted.is_empty() {
                "Nothing to wait for: no running or undelivered async jobs.".to_owned()
            } else {
                let mut lines = vec!["Nothing to wait for. Recently finished:".to_owned()];
                for record in &details.evicted {
                    lines.push(format!(
                        "- {} [{}|{}] {}",
                        record.id, record.kind, record.status, record.label
                    ));
                }
                lines.join("\n")
            }
        }
        WaitOutcome::Settled => {
            let mut lines = vec![format!(
                "Settled {} job(s) ({} still running).",
                details.settled_job_ids.len(),
                details.still_running_job_ids.len()
            )];
            for snap in &details.jobs {
                lines.push(format!(
                    "- {} [{}|{}] {} ({}){}",
                    snap.job_id,
                    snap.kind,
                    snap.status,
                    snap.display_name,
                    format_duration_compact(snap.elapsed_ms),
                    if snap.tail.is_empty() {
                        String::new()
                    } else {
                        format!(" — {}", snap.tail)
                    }
                ));
            }
            for record in &details.evicted {
                lines.push(format!(
                    "- {} [{}|{}] {} (evicted: {})",
                    record.id,
                    record.kind,
                    record.status,
                    record.label,
                    eviction_reason_label(record.reason),
                ));
            }
            lines.join("\n")
        }
        WaitOutcome::IdleTimeout => {
            let mut lines = vec![format!(
                "No watched job finished after {} ({} running; next idle window {}).",
                format_duration_compact(details.applied_window_ms),
                details.still_running_job_ids.len(),
                format_duration_compact(details.next_window_ms)
            )];
            for snap in &details.jobs {
                lines.push(format!(
                    "- {} [{}|{}] {} ({})",
                    snap.job_id,
                    snap.kind,
                    snap.status,
                    snap.display_name,
                    format_duration_compact(snap.elapsed_ms),
                ));
            }
            for record in &details.evicted {
                lines.push(format!(
                    "- {} [{}|{}] {} (evicted: {})",
                    record.id,
                    record.kind,
                    record.status,
                    record.label,
                    eviction_reason_label(record.reason),
                ));
            }
            for tail in &details.tails {
                if !tail.lines.is_empty() {
                    lines.push(format!("New output for `{}`:", tail.job_id));
                    for line in &tail.lines {
                        lines.push(format!("  {:>5} | {}", line.line_number, line.text));
                    }
                }
            }
            lines.join("\n")
        }
    }
}

const fn eviction_reason_label(reason: EvictionReason) -> &'static str {
    match reason {
        EvictionReason::Expired => "expired",
        EvictionReason::Capacity => "capacity",
        EvictionReason::Cleared => "cleared",
    }
}
