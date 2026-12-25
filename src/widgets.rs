//! Live job widgets, numeric/trend formatters, and TUI `JobLines` HUD snapshots.
//!
//! All data structures are plain JSON-serializable DTOs carrying zero raw terminal ANSI escape
//! sequences so TUI, ACP, and CLI frontends render consistently (`RFC-0001 §4.4 Slot 3 & 6`).

use serde::{Deserialize, Serialize};

use crate::{
    ids::{JobGeneration, JobId},
    jobs::{JobKind, JobStatus},
    redaction::{SecretRedactor, truncate_utf8_bytes},
};

/// Default number of job lines shown in the TUI `JobLines` HUD before collapsing into `+N more`.
pub const DEFAULT_JOB_LINES_SHOWN: usize = 2;
/// Hard upper bound on configurable visible HUD job lines (`CS-37`).
pub const MAX_JOB_LINES_SHOWN: usize = 16;
/// Maximum number of sparkline points retained in a [`JobWidgetBlock::Spark`] (`CS-37`).
pub const MAX_WIDGET_SPARK_POINTS: usize = 48;
/// Maximum number of items retained in a bars/stat/grid widget block (`CS-37`).
pub const MAX_WIDGET_BLOCK_ITEMS: usize = 32;
/// Maximum number of blocks retained in a [`JobWidgetView`] (`CS-37`).
pub const MAX_WIDGET_BLOCKS: usize = 8;
/// Maximum byte length of a HUD display name or tail preview.
pub const MAX_HUD_TEXT_BYTES: usize = 160;

const COMPACT_THRESHOLD: f64 = 10_000.0;
const COMPACT_STEPS: &[(f64, &str)] = &[
    (1_000_000_000_000.0, "T"),
    (1_000_000_000.0, "G"),
    (1_000_000.0, "M"),
    (1_000.0, "k"),
];

/// Semantic presentation tone for job widget metrics and badges.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobWidgetTone {
    #[default]
    Neutral,
    Info,
    Success,
    Warning,
    Error,
    Muted,
}

/// Lifecycle state of a job's live widget specification.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobWidgetState {
    /// Widget spec is being authored; renderer displays fallback output until ready.
    Authoring,
    /// Structured widget rules drive the view.
    Live,
    /// Model-free fallback driven by output tail and rate metrics.
    #[default]
    Fallback,
}

/// Direction considered an improvement when formatting a [`JobWidgetTrend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobWidgetBetter {
    Higher,
    Lower,
}

/// Formatted movement indicator (`▲ 15%`, `▼ 3.2 ms`) with semantic tone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobWidgetTrend {
    /// Formatted directional delta text.
    pub text: String,
    /// Semantic tone (`Success` toward `better`, `Error` away from it, `Muted` neutral).
    pub tone: JobWidgetTone,
}

/// Primary metric highlighted at a glance (e.g. `186 tok/s`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobWidgetHeadline {
    /// Formatted value with its unit.
    pub text: String,
    /// Optional short label clarifying what the headline measures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Optional directional trend indicator.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trend: Option<JobWidgetTrend>,
}

/// Horizontal reference mark on a sparkline block.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobWidgetMark {
    pub value: f64,
    pub label: String,
    #[serde(default)]
    pub tone: JobWidgetTone,
}

/// One bar entry in a [`JobWidgetBlock::Bars`] block.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobWidgetBarItem {
    pub label: String,
    pub value: f64,
    pub text: String,
    #[serde(default)]
    pub tone: JobWidgetTone,
}

/// One metric entry in a [`JobWidgetBlock::Stat`] block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobWidgetStatItem {
    pub label: String,
    pub text: String,
    #[serde(default)]
    pub tone: JobWidgetTone,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trend: Option<JobWidgetTrend>,
}

/// One status cell in a [`JobWidgetBlock::Grid`] block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobWidgetGridItem {
    pub label: String,
    pub text: String,
    #[serde(default)]
    pub tone: JobWidgetTone,
}

/// Structured visualization block inside a [`JobWidgetView`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JobWidgetBlock {
    /// Time series rendered as compact columns (oldest first, bounded to 48 points).
    Spark {
        label: String,
        values: Vec<f64>,
        min: f64,
        max: f64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        marks: Vec<JobWidgetMark>,
        last: String,
        #[serde(default)]
        tone: JobWidgetTone,
    },
    /// Keyed horizontal comparison bars against a shared maximum.
    Bars {
        label: String,
        items: Vec<JobWidgetBarItem>,
        max: f64,
    },
    /// Countable progress meter (`value_ratio` clamped into `0.0..=1.0`).
    Meter {
        label: String,
        value_ratio: f64,
        text: String,
        #[serde(default)]
        tone: JobWidgetTone,
    },
    /// Compact row of labeled scalar metrics (`p50 41 ms · errors 0`).
    Stat { items: Vec<JobWidgetStatItem> },
    /// Grid of per-shard / per-worker status cells.
    Grid {
        label: String,
        items: Vec<JobWidgetGridItem>,
    },
    /// Latest captured plain-text line or phase description.
    Text { text: String },
}

/// Plain-JSON live widget view rendered in `wait` cards, `/jobs`, and TUI `JobLines`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobWidgetView {
    /// Short name of what the widget watches.
    pub title: String,
    /// Optional primary glance headline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headline: Option<JobWidgetHeadline>,
    /// Current phase/stage or newest output summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    /// Ordered visualization blocks (bounded to [`MAX_WIDGET_BLOCKS`]).
    #[serde(default)]
    pub blocks: Vec<JobWidgetBlock>,
    /// Widget lifecycle state.
    #[serde(default)]
    pub state: JobWidgetState,
    /// Epoch ms of the latest data reflected in this view.
    pub updated_at_unix_ms: u64,
}

impl JobWidgetView {
    /// Sanitize all textual fields against terminal control injection and secrets, and enforce
    /// structural cardinality bounds (`CS-37`, `CS-55`).
    pub fn sanitize_and_bound(mut self, redactor: &SecretRedactor) -> Self {
        self.title = truncate_utf8_bytes(
            &redactor.sanitize_and_redact(&self.title),
            MAX_HUD_TEXT_BYTES,
        )
        .0;
        if let Some(headline) = &mut self.headline {
            headline.text = truncate_utf8_bytes(
                &redactor.sanitize_and_redact(&headline.text),
                MAX_HUD_TEXT_BYTES,
            )
            .0;
            headline.label = headline.label.take().map(|label| {
                truncate_utf8_bytes(&redactor.sanitize_and_redact(&label), MAX_HUD_TEXT_BYTES).0
            });
            if let Some(trend) = &mut headline.trend {
                trend.text = truncate_utf8_bytes(&redactor.sanitize_and_redact(&trend.text), 64).0;
            }
        }
        self.stage = self.stage.take().map(|stage| {
            truncate_utf8_bytes(&redactor.sanitize_and_redact(&stage), MAX_HUD_TEXT_BYTES).0
        });
        self.blocks.truncate(MAX_WIDGET_BLOCKS);
        for block in &mut self.blocks {
            sanitize_widget_block(block, redactor);
        }
        self
    }

    /// Derive a compact single-line glance string for TUI `JobLines` and status pills.
    pub fn glance_text(&self) -> Option<String> {
        if self.state != JobWidgetState::Live {
            return self.stage.clone();
        }
        if let Some(headline) = &self.headline {
            return Some(match &headline.label {
                Some(label) if !label.is_empty() => format!("{label} {}", headline.text),
                _ => headline.text.clone(),
            });
        }
        for block in &self.blocks {
            match block {
                JobWidgetBlock::Meter { label, text, .. } => {
                    return Some(if label.is_empty() {
                        text.clone()
                    } else {
                        format!("{label} {text}")
                    });
                }
                JobWidgetBlock::Stat { items } => {
                    if let Some(first) = items.first() {
                        return Some(format!("{} {}", first.label, first.text));
                    }
                }
                JobWidgetBlock::Spark { label, last, .. } => {
                    return Some(if label.is_empty() {
                        last.clone()
                    } else {
                        format!("{label} {last}")
                    });
                }
                JobWidgetBlock::Text { text } if !text.is_empty() => {
                    return Some(text.clone());
                }
                JobWidgetBlock::Bars { .. }
                | JobWidgetBlock::Grid { .. }
                | JobWidgetBlock::Text { .. } => {}
            }
        }
        self.stage.clone()
    }
}

fn sanitize_widget_block(block: &mut JobWidgetBlock, redactor: &SecretRedactor) {
    match block {
        JobWidgetBlock::Spark {
            label,
            values,
            min,
            max,
            marks,
            last,
            ..
        } => {
            *label =
                truncate_utf8_bytes(&redactor.sanitize_and_redact(label), MAX_HUD_TEXT_BYTES).0;
            *last = truncate_utf8_bytes(&redactor.sanitize_and_redact(last), 64).0;
            values.retain(|value| value.is_finite());
            if values.len() > MAX_WIDGET_SPARK_POINTS {
                let keep_from = values.len().saturating_sub(MAX_WIDGET_SPARK_POINTS);
                values.drain(..keep_from);
            }
            if !min.is_finite() {
                *min = values.iter().copied().reduce(f64::min).unwrap_or(0.0);
            }
            if !max.is_finite() {
                *max = values.iter().copied().reduce(f64::max).unwrap_or(0.0);
            }
            if *min > *max {
                std::mem::swap(min, max);
            }
            marks.retain(|mark| mark.value.is_finite());
            marks.truncate(MAX_WIDGET_BLOCK_ITEMS);
            for mark in marks {
                mark.label = truncate_utf8_bytes(&redactor.sanitize_and_redact(&mark.label), 64).0;
            }
        }
        JobWidgetBlock::Bars { label, items, max } => {
            *label =
                truncate_utf8_bytes(&redactor.sanitize_and_redact(label), MAX_HUD_TEXT_BYTES).0;
            items.truncate(MAX_WIDGET_BLOCK_ITEMS);
            for item in items.iter_mut() {
                item.label = truncate_utf8_bytes(&redactor.sanitize_and_redact(&item.label), 64).0;
                item.text = truncate_utf8_bytes(&redactor.sanitize_and_redact(&item.text), 64).0;
                if !item.value.is_finite() {
                    item.value = 0.0;
                }
            }
            if !max.is_finite() {
                *max = items.iter().map(|item| item.value).fold(0.0_f64, f64::max);
            }
        }
        JobWidgetBlock::Meter {
            label,
            value_ratio,
            text,
            ..
        } => {
            *label =
                truncate_utf8_bytes(&redactor.sanitize_and_redact(label), MAX_HUD_TEXT_BYTES).0;
            *text = truncate_utf8_bytes(&redactor.sanitize_and_redact(text), 64).0;
            *value_ratio = if value_ratio.is_finite() {
                value_ratio.clamp(0.0, 1.0)
            } else {
                0.0
            };
        }
        JobWidgetBlock::Stat { items } => {
            items.truncate(MAX_WIDGET_BLOCK_ITEMS);
            for item in items {
                item.label = truncate_utf8_bytes(&redactor.sanitize_and_redact(&item.label), 64).0;
                item.text = truncate_utf8_bytes(&redactor.sanitize_and_redact(&item.text), 64).0;
                if let Some(trend) = &mut item.trend {
                    trend.text =
                        truncate_utf8_bytes(&redactor.sanitize_and_redact(&trend.text), 64).0;
                }
            }
        }
        JobWidgetBlock::Grid { label, items } => {
            *label =
                truncate_utf8_bytes(&redactor.sanitize_and_redact(label), MAX_HUD_TEXT_BYTES).0;
            items.truncate(MAX_WIDGET_BLOCK_ITEMS);
            for item in items {
                item.label = truncate_utf8_bytes(&redactor.sanitize_and_redact(&item.label), 64).0;
                item.text = truncate_utf8_bytes(&redactor.sanitize_and_redact(&item.text), 64).0;
            }
        }
        JobWidgetBlock::Text { text } => {
            *text = truncate_utf8_bytes(&redactor.sanitize_and_redact(text), MAX_HUD_TEXT_BYTES).0;
        }
    }
}

/// Complete job + live widget snapshot exported for `/jobs`, `WaitTool`, and TUI `JobLines`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobWidgetSnapshot {
    pub job_id: JobId,
    pub generation: JobGeneration,
    pub kind: JobKind,
    pub status: JobStatus,
    /// Display name: caller intent when present, else sanitized compact label.
    pub display_name: String,
    /// Full sanitized job label (e.g. command line or task description).
    pub label: String,
    /// Single-line live activity summary: `"queued"`, widget glance, stage, or newest output line.
    pub tail: String,
    pub started_at_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_unix_ms: Option<u64>,
    pub elapsed_ms: u64,
    pub queued: bool,
    pub holds_run: bool,
    pub output_lines: u64,
    pub output_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub widget: Option<JobWidgetView>,
}

/// One compact HUD row projected for the TUI `JobLines` dock widget.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobLine {
    pub job_id: JobId,
    pub kind: JobKind,
    pub status: JobStatus,
    pub name: String,
    pub label: String,
    pub tail: String,
    pub started_at_unix_ms: u64,
    pub elapsed_ms: u64,
    pub queued: bool,
    pub holds_run: bool,
}

/// Deterministic projection for the TUI `JobLines` HUD widget.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobLinesHudSnapshot {
    /// Visible rows ordered oldest-first (at most `max_shown`).
    pub shown: Vec<JobLine>,
    /// Count of running jobs collapsed into `+N more`.
    pub overflow_count: usize,
    /// Total running background jobs (including queued jobs).
    pub total_running: usize,
    /// Subset of running jobs currently parked in a queued state.
    pub total_queued: usize,
    /// Most recently updated live widget snapshot for a compact status pill.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_live_widget: Option<JobWidgetSnapshot>,
}

/// Project running job snapshots into a deterministic [`JobLinesHudSnapshot`].
///
/// When more than `max_shown` jobs are running, jobs with `holds_run == true` take precedence,
/// breaking ties by newest `started_at_unix_ms`; the selected rows are then displayed in
/// oldest-first order so existing rows do not jump unexpectedly.
pub fn project_job_lines_hud(
    snapshots: &[JobWidgetSnapshot],
    max_shown: usize,
) -> JobLinesHudSnapshot {
    let limit = max_shown.clamp(1, MAX_JOB_LINES_SHOWN);
    let mut running: Vec<&JobWidgetSnapshot> = snapshots
        .iter()
        .filter(|snap| snap.status == JobStatus::Running)
        .collect();
    running.sort_by(|left, right| {
        left.started_at_unix_ms
            .cmp(&right.started_at_unix_ms)
            .then_with(|| left.job_id.cmp(&right.job_id))
    });

    let total_running = running.len();
    let total_queued = running.iter().filter(|snap| snap.queued).count();

    let latest_live_widget = running
        .iter()
        .filter(|snap| {
            snap.widget
                .as_ref()
                .is_some_and(|widget| widget.state == JobWidgetState::Live)
        })
        .max_by_key(|snap| {
            snap.widget
                .as_ref()
                .map_or(0, |widget| widget.updated_at_unix_ms)
        })
        .map(|snap| (*snap).clone());

    let selected: Vec<&JobWidgetSnapshot> = if running.len() <= limit {
        running
    } else {
        let mut prioritized = running.clone();
        prioritized.sort_by(|left, right| {
            right
                .holds_run
                .cmp(&left.holds_run)
                .then_with(|| right.started_at_unix_ms.cmp(&left.started_at_unix_ms))
                .then_with(|| left.job_id.cmp(&right.job_id))
        });
        let chosen_ids: Vec<&JobId> = prioritized
            .into_iter()
            .take(limit)
            .map(|snap| &snap.job_id)
            .collect();
        running
            .into_iter()
            .filter(|snap| chosen_ids.contains(&&snap.job_id))
            .collect()
    };

    let overflow_count = total_running.saturating_sub(selected.len());
    let shown = selected
        .into_iter()
        .map(|snap| JobLine {
            job_id: snap.job_id.clone(),
            kind: snap.kind,
            status: snap.status,
            name: snap.display_name.clone(),
            label: snap.label.clone(),
            tail: snap.tail.clone(),
            started_at_unix_ms: snap.started_at_unix_ms,
            elapsed_ms: snap.elapsed_ms,
            queued: snap.queued,
            holds_run: snap.holds_run,
        })
        .collect();

    JobLinesHudSnapshot {
        shown,
        overflow_count,
        total_running,
        total_queued,
        latest_live_widget,
    }
}

/// Format a numeric metric with automatic precision and SI compaction (`12.3k`, `186 tok/s`, `42%`).
pub fn format_widget_number(value: f64, unit: Option<&str>, digits: Option<usize>) -> String {
    if !value.is_finite() {
        return "—".to_owned();
    }
    let magnitude = value.abs();
    let number_text = if magnitude >= COMPACT_THRESHOLD {
        let mut formatted = None;
        for &(step, suffix) in COMPACT_STEPS {
            if magnitude >= step {
                let scaled = value / step;
                let precision = digits.unwrap_or_else(|| usize::from(scaled.abs() < 100.0));
                formatted = Some(format!("{scaled:.precision$}{suffix}"));
                break;
            }
        }
        formatted.unwrap_or_else(|| format!("{value:.0}"))
    } else if digits.is_none() && value.fract().abs() <= f64::EPSILON {
        format!("{value:.0}")
    } else {
        let precision = digits.unwrap_or(if magnitude >= 100.0 {
            0
        } else if magnitude >= 10.0 {
            1
        } else {
            2
        });
        format!("{value:.precision$}")
    };

    match unit {
        None | Some("") => number_text,
        Some("%") => format!("{number_text}%"),
        Some(other) => format!("{number_text} {other}"),
    }
}

/// Format directional movement from `first` to `last` evaluated against `better`.
///
/// Returns `None` if inputs are non-finite or unchanged.
pub fn format_widget_trend(
    first: f64,
    last: f64,
    better: JobWidgetBetter,
    unit: Option<&str>,
) -> Option<JobWidgetTrend> {
    if !first.is_finite() || !last.is_finite() {
        return None;
    }
    let delta = last - first;
    if delta.abs() <= f64::EPSILON {
        return None;
    }
    let arrow = if delta > 0.0 { "▲" } else { "▼" };
    let improved = (delta > 0.0) == (better == JobWidgetBetter::Higher);
    let tone = if improved {
        JobWidgetTone::Success
    } else {
        JobWidgetTone::Error
    };
    let text = if first.abs() <= f64::EPSILON {
        format!("{arrow} {}", format_widget_number(delta.abs(), unit, None))
    } else {
        let percent = (delta / first).abs() * 100.0;
        let precision = usize::from(percent < 10.0);
        format!("{arrow} {percent:.precision$}%")
    };
    Some(JobWidgetTrend { text, tone })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_snapshot(
        id: &str,
        started_at_unix_ms: u64,
        holds_run: bool,
        queued: bool,
        live_updated_ms: Option<u64>,
    ) -> JobWidgetSnapshot {
        let widget = live_updated_ms.map(|updated_at_unix_ms| JobWidgetView {
            title: id.to_owned(),
            headline: Some(JobWidgetHeadline {
                text: "42 tok/s".to_owned(),
                label: Some("speed".to_owned()),
                trend: None,
            }),
            stage: None,
            blocks: Vec::new(),
            state: JobWidgetState::Live,
            updated_at_unix_ms,
        });
        JobWidgetSnapshot {
            job_id: JobId::new(id).unwrap(),
            generation: JobGeneration::initial(),
            kind: JobKind::Bash,
            status: JobStatus::Running,
            display_name: id.to_owned(),
            label: id.to_owned(),
            tail: if queued {
                "queued".to_owned()
            } else {
                "running".to_owned()
            },
            started_at_unix_ms,
            finished_at_unix_ms: None,
            elapsed_ms: 1_000,
            queued,
            holds_run,
            output_lines: 3,
            output_bytes: 96,
            widget,
        }
    }

    #[test]
    fn hud_projection_prioritizes_run_holding_newest_jobs_and_preserves_oldest_first_display() {
        let snapshots = vec![
            sample_snapshot("observed-old", 100, false, false, Some(200)),
            sample_snapshot("held-first", 200, true, false, Some(500)),
            sample_snapshot("held-second", 300, true, true, None),
            sample_snapshot("held-third", 400, true, false, Some(900)),
        ];

        let hud = project_job_lines_hud(&snapshots, DEFAULT_JOB_LINES_SHOWN);
        assert_eq!(hud.total_running, 4);
        assert_eq!(hud.total_queued, 1);
        assert_eq!(hud.overflow_count, 2);
        assert_eq!(hud.shown.len(), 2);
        assert_eq!(hud.shown[0].job_id.as_str(), "held-second");
        assert_eq!(hud.shown[1].job_id.as_str(), "held-third");
        assert_eq!(
            hud.latest_live_widget
                .as_ref()
                .map(|snap| snap.job_id.as_str()),
            Some("held-third")
        );
    }

    #[test]
    fn widget_number_and_trend_formatters_handle_units_compaction_and_non_finite_values() {
        assert_eq!(
            format_widget_number(12_340.0, Some("req"), None),
            "12.3k req"
        );
        assert_eq!(format_widget_number(42.0, Some("%"), None), "42%");
        assert_eq!(format_widget_number(f64::NAN, Some("ms"), None), "—");

        let trend =
            format_widget_trend(100.0, 125.0, JobWidgetBetter::Higher, Some("tok/s")).unwrap();
        assert_eq!(trend.text, "▲ 25%");
        assert_eq!(trend.tone, JobWidgetTone::Success);

        let regression =
            format_widget_trend(10.0, 15.0, JobWidgetBetter::Lower, Some("ms")).unwrap();
        assert_eq!(regression.text, "▲ 50%");
        assert_eq!(regression.tone, JobWidgetTone::Error);
    }

    #[test]
    fn sanitize_and_bound_scrubs_non_finite_floats_and_roundtrips_json() {
        let view = JobWidgetView {
            title: "metrics".to_owned(),
            headline: None,
            stage: None,
            blocks: vec![
                JobWidgetBlock::Spark {
                    label: "latency".to_owned(),
                    values: vec![1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 2.5],
                    min: f64::NAN,
                    max: f64::INFINITY,
                    marks: vec![
                        JobWidgetMark {
                            value: f64::NAN,
                            label: "bad-nan".to_owned(),
                            tone: JobWidgetTone::Warning,
                        },
                        JobWidgetMark {
                            value: 1.5,
                            label: "target".to_owned(),
                            tone: JobWidgetTone::Success,
                        },
                        JobWidgetMark {
                            value: f64::NEG_INFINITY,
                            label: "bad-inf".to_owned(),
                            tone: JobWidgetTone::Error,
                        },
                    ],
                    last: "2.5 ms".to_owned(),
                    tone: JobWidgetTone::Info,
                },
                JobWidgetBlock::Bars {
                    label: "shards".to_owned(),
                    items: vec![
                        JobWidgetBarItem {
                            label: "shard-a".to_owned(),
                            value: f64::NAN,
                            text: "—".to_owned(),
                            tone: JobWidgetTone::Muted,
                        },
                        JobWidgetBarItem {
                            label: "shard-b".to_owned(),
                            value: f64::INFINITY,
                            text: "—".to_owned(),
                            tone: JobWidgetTone::Muted,
                        },
                        JobWidgetBarItem {
                            label: "shard-c".to_owned(),
                            value: 4.0,
                            text: "4".to_owned(),
                            tone: JobWidgetTone::Success,
                        },
                    ],
                    max: f64::NAN,
                },
                JobWidgetBlock::Meter {
                    label: "progress".to_owned(),
                    value_ratio: f64::NAN,
                    text: "0%".to_owned(),
                    tone: JobWidgetTone::Neutral,
                },
            ],
            state: JobWidgetState::Live,
            updated_at_unix_ms: 42,
        };

        let sanitized = view.sanitize_and_bound(&SecretRedactor::new());
        let encoded = serde_json::to_string(&sanitized).unwrap();
        let decoded: JobWidgetView = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, sanitized);

        match &decoded.blocks[0] {
            JobWidgetBlock::Spark {
                values,
                min,
                max,
                marks,
                ..
            } => {
                assert_eq!(values, &[1.0, 2.5]);
                assert_eq!(*min, 1.0);
                assert_eq!(*max, 2.5);
                assert_eq!(marks.len(), 1);
                assert_eq!(marks[0].value, 1.5);
            }
            other => panic!("expected Spark block, got {other:?}"),
        }
        match &decoded.blocks[1] {
            JobWidgetBlock::Bars { items, max, .. } => {
                assert_eq!(items.len(), 3);
                assert_eq!(items[0].value, 0.0);
                assert_eq!(items[1].value, 0.0);
                assert_eq!(items[2].value, 4.0);
                assert_eq!(*max, 4.0);
            }
            other => panic!("expected Bars block, got {other:?}"),
        }
        match &decoded.blocks[2] {
            JobWidgetBlock::Meter { value_ratio, .. } => assert_eq!(*value_ratio, 0.0),
            other => panic!("expected Meter block, got {other:?}"),
        }
    }
}
