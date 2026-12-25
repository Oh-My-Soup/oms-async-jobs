//! `/jobs` slash-command parser, executor, and plain-text renderer (`P1-24`).

use serde::{Deserialize, Serialize};

use crate::{
    error::AsyncJobsError,
    ids::JobId,
    jobs::{AsyncJobManager, CancelOutcome, JobFilter, JobStatus},
    ring_buffer::OutputLine,
    widgets::JobWidgetSnapshot,
};

const INSPECT_TAIL_LINES: usize = 20;
const LABEL_COMPACT_BYTES: usize = 100;

/// Target of `/jobs kill`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "target", rename_all = "snake_case")]
pub enum JobsKillTarget {
    /// Cancel a single job by [`JobId`].
    One { job_id: JobId },
    /// Cancel all running jobs within the active scope.
    All,
}

/// Parsed `/jobs` slash command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum JobsCommand {
    /// List running and recent terminal jobs (`full = true` prints untruncated labels).
    List { full: bool },
    /// Inspect a single job's details and recent output tail.
    Inspect { job_id: JobId },
    /// Cancel one job or all running jobs.
    Kill { target: JobsKillTarget },
}

/// Structured output returned by [`execute_jobs_command`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JobsCommandReport {
    /// Listing of running and recent jobs.
    List {
        full: bool,
        running: Vec<JobWidgetSnapshot>,
        recent: Vec<JobWidgetSnapshot>,
    },
    /// Detailed inspection of a single job plus its latest output lines.
    Inspect {
        job: Box<JobWidgetSnapshot>,
        tail: Vec<OutputLine>,
    },
    /// Summary of cancellation results.
    Killed {
        cancelled: Vec<JobId>,
        already_terminal: Vec<(JobId, JobStatus)>,
        not_found: Vec<JobId>,
    },
}

/// Parse `/jobs` arguments:
/// - `""` -> `List { full: false }`
/// - `"full"` -> `List { full: true }`
/// - `"inspect <id>"` / `"show <id>"` -> `Inspect { job_id }`
/// - `"kill all"` / `"kill <id>"` -> `Kill { target }`
pub fn parse_jobs_command(args: &str) -> Result<JobsCommand, AsyncJobsError> {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        return Ok(JobsCommand::List { full: false });
    }
    let mut parts = trimmed.split_whitespace();
    let verb = parts.next().unwrap_or("");
    let rest: Vec<&str> = parts.collect();

    if verb.eq_ignore_ascii_case("full") {
        if !rest.is_empty() {
            return Err(AsyncJobsError::InvalidArgument(
                "usage: /jobs [full | inspect <id> | kill <id|all>]".to_owned(),
            ));
        }
        return Ok(JobsCommand::List { full: true });
    }

    if verb.eq_ignore_ascii_case("inspect") || verb.eq_ignore_ascii_case("show") {
        if rest.len() != 1 {
            return Err(AsyncJobsError::InvalidArgument(
                "usage: /jobs inspect <id>".to_owned(),
            ));
        }
        let target = rest.first().copied().unwrap_or("").trim_start_matches('#');
        return Ok(JobsCommand::Inspect {
            job_id: JobId::new(target)?,
        });
    }

    if verb.eq_ignore_ascii_case("kill") || verb.eq_ignore_ascii_case("cancel") {
        if rest.len() != 1 {
            return Err(AsyncJobsError::InvalidArgument(
                "usage: /jobs kill <id|all>".to_owned(),
            ));
        }
        let target_raw = rest.first().copied().unwrap_or("").trim_start_matches('#');
        if target_raw.eq_ignore_ascii_case("all") {
            return Ok(JobsCommand::Kill {
                target: JobsKillTarget::All,
            });
        }
        return Ok(JobsCommand::Kill {
            target: JobsKillTarget::One {
                job_id: JobId::new(target_raw)?,
            },
        });
    }

    Err(AsyncJobsError::InvalidArgument(
        "usage: /jobs [full | inspect <id> | kill <id|all>]".to_owned(),
    ))
}

/// Execute a parsed [`JobsCommand`] against `manager` within `filter`.
pub fn execute_jobs_command(
    manager: &AsyncJobManager,
    command: JobsCommand,
    filter: Option<&JobFilter>,
) -> Result<JobsCommandReport, AsyncJobsError> {
    match command {
        JobsCommand::List { full } => {
            let snapshots = manager.job_widget_snapshots(filter);
            let mut running = Vec::new();
            let mut recent = Vec::new();
            for snap in snapshots {
                if snap.status == JobStatus::Running {
                    running.push(snap);
                } else {
                    recent.push(snap);
                }
            }
            running.sort_by_key(|snap| snap.started_at_unix_ms);
            recent.sort_by(|left, right| {
                right
                    .finished_at_unix_ms
                    .unwrap_or(right.started_at_unix_ms)
                    .cmp(&left.finished_at_unix_ms.unwrap_or(left.started_at_unix_ms))
            });
            Ok(JobsCommandReport::List {
                full,
                running,
                recent,
            })
        }
        JobsCommand::Inspect { job_id } => {
            let job = manager
                .job_widget_snapshot(&job_id, filter)
                .ok_or_else(|| AsyncJobsError::NotFound(format!("job `{job_id}` not found")))?;
            let page = manager.read_output_lines(&job_id, 1, INSPECT_TAIL_LINES, true, filter)?;
            Ok(JobsCommandReport::Inspect {
                job: Box::new(job),
                tail: page.lines,
            })
        }
        JobsCommand::Kill { target } => match target {
            JobsKillTarget::All => {
                let cancelled = manager.cancel_all(Some("cancelled via /jobs kill all"), filter)?;
                Ok(JobsCommandReport::Killed {
                    cancelled,
                    already_terminal: Vec::new(),
                    not_found: Vec::new(),
                })
            }
            JobsKillTarget::One { job_id } => {
                let outcome =
                    manager.cancel_job(&job_id, Some("cancelled via /jobs kill"), filter)?;
                let mut cancelled = Vec::new();
                let mut already_terminal = Vec::new();
                let mut not_found = Vec::new();
                match outcome {
                    CancelOutcome::Cancelled => cancelled.push(job_id),
                    CancelOutcome::AlreadyTerminal { status } => {
                        already_terminal.push((job_id, status));
                    }
                    CancelOutcome::NotFound => not_found.push(job_id),
                }
                Ok(JobsCommandReport::Killed {
                    cancelled,
                    already_terminal,
                    not_found,
                })
            }
        },
    }
}

/// Render a [`JobsCommandReport`] as clean plain text with zero terminal ANSI escapes.
pub fn render_jobs_report(report: &JobsCommandReport) -> String {
    match report {
        JobsCommandReport::List {
            full,
            running,
            recent,
        } => {
            if running.is_empty() && recent.is_empty() {
                return "No async background jobs.".to_owned();
            }
            let mut lines = Vec::new();
            if !running.is_empty() {
                lines.push(format!("Running ({}):", running.len()));
                for snap in running {
                    lines.push(format_job_row(snap, *full));
                }
            }
            if !recent.is_empty() {
                if !lines.is_empty() {
                    lines.push(String::new());
                }
                lines.push(format!("Recent ({}):", recent.len()));
                for snap in recent {
                    lines.push(format_job_row(snap, *full));
                }
            }
            lines.join("\n")
        }
        JobsCommandReport::Inspect { job, tail } => {
            let mut lines = vec![
                format!(
                    "Job {} [{}] status={} elapsed={}",
                    job.job_id,
                    job.kind,
                    job.status,
                    format_duration_compact(job.elapsed_ms)
                ),
                format!("Label: {}", job.label),
                format!(
                    "Output: {} lines ({} bytes)",
                    job.output_lines, job.output_bytes
                ),
            ];
            if !tail.is_empty() {
                lines.push("Tail:".to_owned());
                for line in tail {
                    lines.push(format!("  {:>5} | {}", line.line_number, line.text));
                }
            }
            lines.join("\n")
        }
        JobsCommandReport::Killed {
            cancelled,
            already_terminal,
            not_found,
        } => {
            let mut lines = Vec::new();
            for job_id in cancelled {
                lines.push(format!("Cancelled job `{job_id}`."));
            }
            for (job_id, status) in already_terminal {
                lines.push(format!("Job `{job_id}` is already `{status}`."));
            }
            for job_id in not_found {
                lines.push(format!("Job `{job_id}` not found."));
            }
            if lines.is_empty() {
                "No running jobs to cancel.".to_owned()
            } else {
                lines.join("\n")
            }
        }
    }
}

fn format_job_row(snap: &JobWidgetSnapshot, full: bool) -> String {
    let label = if full || snap.label.len() <= LABEL_COMPACT_BYTES {
        snap.label.as_str()
    } else {
        snap.display_name.as_str()
    };
    let state_tag = if snap.queued && snap.status == JobStatus::Running {
        "queued"
    } else {
        snap.status.as_str()
    };
    let tail_part = if snap.tail.is_empty() {
        String::new()
    } else {
        format!(" — {}", snap.tail)
    };
    format!(
        "- {} [{}|{}] {} ({}){tail_part}",
        snap.job_id,
        snap.kind,
        state_tag,
        label,
        format_duration_compact(snap.elapsed_ms),
    )
}

/// Format a millisecond duration compactly (`450ms`, `12s`, `3m15s`, `1h05m`).
pub fn format_duration_compact(duration_ms: u64) -> String {
    if duration_ms < 1_000 {
        return format!("{duration_ms}ms");
    }
    let total_secs = duration_ms / 1_000;
    if total_secs < 60 {
        return format!("{total_secs}s");
    }
    let hours = total_secs / 3_600;
    let minutes = (total_secs % 3_600) / 60;
    let seconds = total_secs % 60;
    if hours > 0 {
        if minutes > 0 {
            format!("{hours}h{minutes:02}m")
        } else {
            format!("{hours}h")
        }
    } else if seconds > 0 {
        format!("{minutes}m{seconds:02}s")
    } else {
        format!("{minutes}m")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_jobs_command_handles_list_full_inspect_kill_and_rejects_bad_syntax() {
        assert_eq!(
            parse_jobs_command("").unwrap(),
            JobsCommand::List { full: false }
        );
        assert_eq!(
            parse_jobs_command("full").unwrap(),
            JobsCommand::List { full: true }
        );
        assert_eq!(
            parse_jobs_command("inspect #cargo-test").unwrap(),
            JobsCommand::Inspect {
                job_id: JobId::new("cargo-test").unwrap()
            }
        );
        assert_eq!(
            parse_jobs_command("kill all").unwrap(),
            JobsCommand::Kill {
                target: JobsKillTarget::All
            }
        );
        assert_eq!(
            parse_jobs_command("kill cargo-test").unwrap(),
            JobsCommand::Kill {
                target: JobsKillTarget::One {
                    job_id: JobId::new("cargo-test").unwrap()
                }
            }
        );
        assert!(parse_jobs_command("kill").is_err());
        assert!(parse_jobs_command("unknown").is_err());
    }
}
