//! Bounded UTF-8 output ring buffer and incremental tail cursor tracking (`CS-37`).
//!
//! Preserves 1-based monotonic line numbers across ring evictions, normalizes `\r` progress
//! overwrites, strips ANSI/OSC/APC/bidi terminal control sequences, redacts secrets, and enforces
//! strict byte and line memory caps even under unbounded single-line streams.

use std::collections::{BTreeMap, VecDeque};

use oms_sdk::is_bidi_control;
use serde::{Deserialize, Serialize};

use crate::{
    error::AsyncJobsError,
    ids::{JobGeneration, JobId},
    redaction::{SecretRedactor, advance_pem_state_in_tail, truncate_utf8_bytes},
};

/// Default retained byte budget per job output ring buffer (256 KiB).
pub const DEFAULT_RING_BUFFER_BYTES: usize = 256 * 1024;
/// Hard upper bound on configurable ring buffer byte capacity (4 MiB, `CS-37`).
pub const MAX_RING_BUFFER_BYTES: usize = 4 * 1024 * 1024;

/// Default retained line cap per job output ring buffer.
pub const DEFAULT_RING_BUFFER_LINES: usize = 2_048;
/// Hard upper bound on configurable ring buffer line capacity (`CS-37`).
pub const MAX_RING_BUFFER_LINES: usize = 16_384;

/// Default maximum bytes kept per single line before UTF-8 clipping.
pub const DEFAULT_SINGLE_LINE_BYTES: usize = 4_096;
/// Hard upper bound on configurable single-line length (`CS-37`).
pub const MAX_SINGLE_LINE_BYTES: usize = 32 * 1024;

/// Maximum number of distinct tail-cursor readers retained (`CS-37`).
pub const MAX_TAIL_READERS: usize = 64;
/// Maximum number of per-job cursors retained per reader (`CS-37`).
pub const MAX_CURSORS_PER_READER: usize = 512;

/// Configuration bounds for [`BoundedOutputRingBuffer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RingBufferConfig {
    /// Maximum retained bytes across stored lines.
    pub max_bytes: usize,
    /// Maximum retained lines in the ring.
    pub max_lines: usize,
    /// Maximum bytes kept for any single line (and buffered partial fragment).
    pub max_line_bytes: usize,
}

impl Default for RingBufferConfig {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_RING_BUFFER_BYTES,
            max_lines: DEFAULT_RING_BUFFER_LINES,
            max_line_bytes: DEFAULT_SINGLE_LINE_BYTES,
        }
    }
}

impl RingBufferConfig {
    /// Validate explicit bounds fail-closed (`CS-34`, `CS-37`).
    pub fn validate(self) -> Result<Self, AsyncJobsError> {
        if self.max_bytes == 0 || self.max_bytes > MAX_RING_BUFFER_BYTES {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "ring buffer max_bytes {} must be in 1..={MAX_RING_BUFFER_BYTES}",
                self.max_bytes
            )));
        }
        if self.max_lines == 0 || self.max_lines > MAX_RING_BUFFER_LINES {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "ring buffer max_lines {} must be in 1..={MAX_RING_BUFFER_LINES}",
                self.max_lines
            )));
        }
        if self.max_line_bytes == 0 || self.max_line_bytes > MAX_SINGLE_LINE_BYTES {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "ring buffer max_line_bytes {} must be in 1..={MAX_SINGLE_LINE_BYTES}",
                self.max_line_bytes
            )));
        }
        if self.max_line_bytes > self.max_bytes {
            return Err(AsyncJobsError::InvalidArgument(format!(
                "ring buffer max_line_bytes ({}) must not exceed max_bytes ({})",
                self.max_line_bytes, self.max_bytes
            )));
        }
        Ok(self)
    }
}

/// One sanitized, redacted output line stored in a [`BoundedOutputRingBuffer`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputLine {
    /// 1-based monotonic line number that survives eviction.
    pub line_number: u64,
    /// Sanitized, secret-redacted UTF-8 line content (without trailing newline).
    pub text: String,
    /// `true` if the original line exceeded `max_line_bytes` and was clipped.
    pub clipped: bool,
    /// Timestamp (Unix ms) when this line completed.
    pub timestamp_unix_ms: u64,
}

/// Summary counters for a job's output stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputBufferStats {
    /// 1-based line number of the oldest line currently retained (`total_lines + 1` if none kept).
    pub first_kept_line: u64,
    /// Total complete lines emitted so far (including evicted lines).
    pub total_lines: u64,
    /// Number of complete lines evicted to stay within memory caps.
    pub evicted_lines: u64,
    /// Retained UTF-8 bytes currently held in memory.
    pub retained_bytes: usize,
    /// Total raw bytes pushed into the buffer over the lifetime of the stream.
    pub total_bytes_received: u64,
    /// `true` if an unterminated trailing line fragment is pending.
    pub has_partial_line: bool,
    /// `true` if the stream has been closed via [`BoundedOutputRingBuffer::finish`].
    pub closed: bool,
    /// `true` if NUL bytes were observed in the stream.
    pub binary_detected: bool,
    /// Epoch ms when the last output chunk arrived.
    pub last_output_unix_ms: Option<u64>,
}

/// Paginated or tailed slice of lines read from a [`BoundedOutputRingBuffer`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputLinesPage {
    /// 1-based starting line number returned (or requested floor when empty).
    pub from_line: u64,
    /// Lines returned in ascending `line_number` order.
    pub lines: Vec<OutputLine>,
    /// Current stream statistics at read time.
    pub stats: OutputBufferStats,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum AnsiFilterState {
    #[default]
    Normal,
    Esc,
    Csi,
    StringSeq {
        allow_bel: bool,
        saw_esc: bool,
    },
}

#[derive(Debug, Clone, Default)]
struct PartialLineState {
    redacted_prefix: String,
    raw_tail: String,
    pem_scan_tail: String,
    clipped: bool,
    ansi_state: AnsiFilterState,
    pending_cr: bool,
    in_pem_private_key: bool,
}

impl PartialLineState {
    fn has_content(&self) -> bool {
        !self.raw_tail.is_empty() || !self.redacted_prefix.is_empty()
    }

    fn reset_for_cr(&mut self) {
        self.redacted_prefix.clear();
        self.raw_tail.clear();
        self.pem_scan_tail.clear();
        self.clipped = false;
        self.ansi_state = AnsiFilterState::Normal;
    }

    fn scan_discarded_pem_text(&mut self, text: &str) {
        for ch in text.chars() {
            self.push_discarded_pem_char(ch);
        }
    }

    fn push_discarded_pem_char(&mut self, ch: char) {
        self.pem_scan_tail.push(ch);
        if ch == '-' || self.pem_scan_tail.len() > 256 {
            advance_pem_state_in_tail(&mut self.pem_scan_tail, &mut self.in_pem_private_key);
        }
    }
}

/// Strictly bounded UTF-8 ring buffer for cross-turn async job output (`CS-37`).
#[derive(Debug, Clone)]
pub struct BoundedOutputRingBuffer {
    config: RingBufferConfig,
    lines: VecDeque<OutputLine>,
    partial: PartialLineState,
    retained_bytes: usize,
    total_bytes_received: u64,
    total_lines: u64,
    evicted_lines: u64,
    closed: bool,
    binary_detected: bool,
    last_output_unix_ms: Option<u64>,
}

impl BoundedOutputRingBuffer {
    /// Create a new empty ring buffer with validated `config`.
    pub fn new(config: RingBufferConfig) -> Result<Self, AsyncJobsError> {
        let validated = config.validate()?;
        Ok(Self {
            config: validated,
            lines: VecDeque::new(),
            partial: PartialLineState::default(),
            retained_bytes: 0,
            total_bytes_received: 0,
            total_lines: 0,
            evicted_lines: 0,
            closed: false,
            binary_detected: false,
            last_output_unix_ms: None,
        })
    }

    /// Return the configured bounds.
    pub const fn config(&self) -> RingBufferConfig {
        self.config
    }

    /// Append a UTF-8 output chunk, splitting on `\n`, handling `\r` overwrites, sanitizing
    /// terminal escape sequences, redacting secrets, and enforcing strict memory caps.
    pub fn push_chunk(&mut self, chunk: &str, now_unix_ms: u64, redactor: &SecretRedactor) {
        if self.closed || chunk.is_empty() {
            return;
        }
        self.last_output_unix_ms = Some(now_unix_ms);
        self.total_bytes_received = self
            .total_bytes_received
            .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
        if chunk.as_bytes().contains(&0) {
            self.binary_detected = true;
        }

        let mut remaining = chunk;
        while let Some(newline_pos) = remaining.find('\n') {
            let segment = remaining.get(..newline_pos).unwrap_or("");
            self.append_to_partial(segment, redactor);
            self.partial.pending_cr = false;
            self.commit_partial_line(now_unix_ms, redactor);
            let next_start = newline_pos.saturating_add(1);
            remaining = remaining.get(next_start..).unwrap_or("");
        }
        if !remaining.is_empty() {
            self.append_to_partial(remaining, redactor);
        }
    }

    /// Flush any pending partial line and close the buffer to further writes.
    pub fn finish(&mut self, now_unix_ms: u64, redactor: &SecretRedactor) {
        if self.closed {
            return;
        }
        if self.partial.has_content() {
            self.commit_partial_line(now_unix_ms, redactor);
        }
        self.closed = true;
    }

    /// Return current buffer statistics.
    pub fn stats(&self) -> OutputBufferStats {
        let first_kept_line = self.lines.front().map_or_else(
            || self.total_lines.saturating_add(1),
            |line| line.line_number,
        );
        OutputBufferStats {
            first_kept_line,
            total_lines: self.total_lines,
            evicted_lines: self.evicted_lines,
            retained_bytes: self.retained_bytes,
            total_bytes_received: self.total_bytes_received,
            has_partial_line: !self.closed && self.partial.has_content(),
            closed: self.closed,
            binary_detected: self.binary_detected,
            last_output_unix_ms: self.last_output_unix_ms,
        }
    }

    /// Read up to `max_lines` lines starting at `from_line` (1-based).
    ///
    /// When `newest` is `true`, returns the latest `max_lines` lines whose `line_number >= from_line`.
    pub fn read_lines(&self, from_line: u64, max_lines: usize, newest: bool) -> OutputLinesPage {
        let stats = self.stats();
        let effective_floor = from_line.max(stats.first_kept_line).max(1);
        if max_lines == 0 || self.binary_detected || effective_floor > stats.total_lines {
            return OutputLinesPage {
                from_line: effective_floor,
                lines: Vec::new(),
                stats,
            };
        }

        let eligible: Vec<&OutputLine> = self
            .lines
            .iter()
            .filter(|line| line.line_number >= effective_floor)
            .collect();

        let selected: Vec<OutputLine> = if newest && eligible.len() > max_lines {
            let skip_count = eligible.len().saturating_sub(max_lines);
            eligible.into_iter().skip(skip_count).cloned().collect()
        } else {
            eligible.into_iter().take(max_lines).cloned().collect()
        };

        let page_from = selected
            .first()
            .map_or(effective_floor, |line| line.line_number);
        OutputLinesPage {
            from_line: page_from,
            lines: selected,
            stats,
        }
    }

    /// Read the most recent `max_lines` retained lines.
    pub fn tail_lines(&self, max_lines: usize) -> Vec<OutputLine> {
        self.read_lines(1, max_lines, true).lines
    }

    /// Return the latest non-blank complete line (or fail-closed redacted partial preview).
    pub fn latest_non_blank_line(&self, redactor: &SecretRedactor) -> Option<String> {
        if self.binary_detected {
            return None;
        }
        for line in self.lines.iter().rev() {
            let trimmed = line.text.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
        if self.partial.has_content() {
            let mut combined = self.partial.redacted_prefix.clone();
            if !self.partial.raw_tail.is_empty() {
                let tail_preview = redactor.redact_partial_preview(
                    &self.partial.raw_tail,
                    self.partial.in_pem_private_key,
                );
                combined.push_str(&format_line_whitespace(&tail_preview));
            }
            let trimmed = combined.trim();
            if !trimmed.is_empty() {
                let (clipped, _) = truncate_utf8_bytes(trimmed, self.config.max_line_bytes);
                return Some(clipped);
            }
        }
        None
    }

    fn partial_cap(&self, redactor: &SecretRedactor) -> usize {
        self.config
            .max_line_bytes
            .saturating_mul(2)
            .max(
                self.config
                    .max_line_bytes
                    .saturating_add(redactor.max_literal_len())
                    .saturating_add(256),
            )
            .min(MAX_SINGLE_LINE_BYTES.saturating_mul(2))
    }

    fn append_to_partial(&mut self, segment: &str, redactor: &SecretRedactor) {
        let partial_cap = self.partial_cap(redactor);
        for ch in segment.chars() {
            if ch == '\r' {
                self.partial.pending_cr = true;
                continue;
            }
            if self.partial.pending_cr {
                self.partial.pending_cr = false;
                self.partial.reset_for_cr();
            }
            self.push_sanitized_char(ch, partial_cap, redactor);
        }
    }

    fn push_sanitized_char(&mut self, ch: char, partial_cap: usize, redactor: &SecretRedactor) {
        let emitted = match self.partial.ansi_state {
            AnsiFilterState::Normal => match ch {
                '\x1b' => {
                    self.partial.ansi_state = AnsiFilterState::Esc;
                    None
                }
                '\u{009B}' => {
                    self.partial.ansi_state = AnsiFilterState::Csi;
                    None
                }
                '\u{009D}' => {
                    self.partial.ansi_state = AnsiFilterState::StringSeq {
                        allow_bel: true,
                        saw_esc: false,
                    };
                    None
                }
                '\u{009F}' | '\u{0090}' | '\u{009E}' | '\u{0098}' => {
                    self.partial.ansi_state = AnsiFilterState::StringSeq {
                        allow_bel: false,
                        saw_esc: false,
                    };
                    None
                }
                '\t' => Some('\t'),
                control if is_bidi_control(control) || control.is_control() => None,
                safe => Some(safe),
            },
            AnsiFilterState::Esc => match ch {
                '[' => {
                    self.partial.ansi_state = AnsiFilterState::Csi;
                    None
                }
                ']' => {
                    self.partial.ansi_state = AnsiFilterState::StringSeq {
                        allow_bel: true,
                        saw_esc: false,
                    };
                    None
                }
                '_' | 'P' | '^' | 'X' => {
                    self.partial.ansi_state = AnsiFilterState::StringSeq {
                        allow_bel: false,
                        saw_esc: false,
                    };
                    None
                }
                ' '..='~' => {
                    self.partial.ansi_state = AnsiFilterState::Normal;
                    None
                }
                other => {
                    self.partial.ansi_state = AnsiFilterState::Normal;
                    if other == '\t' {
                        Some('\t')
                    } else if is_bidi_control(other) || other.is_control() {
                        None
                    } else {
                        Some(other)
                    }
                }
            },
            AnsiFilterState::Csi => {
                if ('@'..='~').contains(&ch) {
                    self.partial.ansi_state = AnsiFilterState::Normal;
                }
                None
            }
            AnsiFilterState::StringSeq { allow_bel, saw_esc } => {
                if saw_esc {
                    if ch == '\\' || (allow_bel && ch == '\x07') || ch == '\u{009C}' {
                        self.partial.ansi_state = AnsiFilterState::Normal;
                    } else if ch != '\x1b' {
                        self.partial.ansi_state = AnsiFilterState::StringSeq {
                            allow_bel,
                            saw_esc: false,
                        };
                    }
                } else if (allow_bel && ch == '\x07') || ch == '\u{009C}' {
                    self.partial.ansi_state = AnsiFilterState::Normal;
                } else if ch == '\x1b' {
                    self.partial.ansi_state = AnsiFilterState::StringSeq {
                        allow_bel,
                        saw_esc: true,
                    };
                }
                None
            }
        };

        let Some(safe_ch) = emitted else {
            return;
        };
        if self.partial.clipped {
            self.partial.push_discarded_pem_char(safe_ch);
            return;
        }
        self.partial.raw_tail.push(safe_ch);
        if self.partial.raw_tail.len() > partial_cap {
            self.compact_partial_line(redactor);
        }
    }

    fn compact_partial_line(&mut self, redactor: &SecretRedactor) {
        let min_tail = redactor.max_literal_len().max(64);
        let max_split = self.partial.raw_tail.len().saturating_sub(min_tail);
        if let Some(split_idx) =
            find_safe_compaction_split(&self.partial.raw_tail, max_split, redactor)
        {
            let prefix = self.partial.raw_tail.get(..split_idx).unwrap_or("");
            let redacted =
                redactor.redact_streaming_line(prefix, &mut self.partial.in_pem_private_key);
            self.partial
                .redacted_prefix
                .push_str(&format_line_whitespace(&redacted));
            self.partial.raw_tail.drain(..split_idx);
            if self.partial.redacted_prefix.len() >= self.config.max_line_bytes {
                let keep_budget = self.config.max_line_bytes.saturating_add(1);
                let (bounded, _) = truncate_utf8_bytes(&self.partial.redacted_prefix, keep_budget);
                self.partial.redacted_prefix = bounded;
                let dropped_tail = std::mem::take(&mut self.partial.raw_tail);
                self.partial.scan_discarded_pem_text(&dropped_tail);
                self.partial.clipped = true;
            }
            return;
        }

        // Single giant token exceeding `partial_cap`: redact fail-closed and lock clipped prefix,
        // while scanning the dropped tail to advance `in_pem_private_key` and retain only the
        // unmatched trailing bytes in `pem_scan_tail`.
        let redacted = redactor
            .redact_partial_preview(&self.partial.raw_tail, self.partial.in_pem_private_key);
        self.partial
            .redacted_prefix
            .push_str(&format_line_whitespace(&redacted));
        let keep_budget = self.config.max_line_bytes.saturating_add(1);
        let (bounded, _) = truncate_utf8_bytes(&self.partial.redacted_prefix, keep_budget);
        self.partial.redacted_prefix = bounded;
        let dropped_tail = std::mem::take(&mut self.partial.raw_tail);
        self.partial.scan_discarded_pem_text(&dropped_tail);
        self.partial.clipped = true;
    }

    fn commit_partial_line(&mut self, now_unix_ms: u64, redactor: &SecretRedactor) {
        let mut combined = std::mem::take(&mut self.partial.redacted_prefix);
        let raw_tail = std::mem::take(&mut self.partial.raw_tail);
        if !self.partial.pem_scan_tail.is_empty() {
            advance_pem_state_in_tail(
                &mut self.partial.pem_scan_tail,
                &mut self.partial.in_pem_private_key,
            );
            self.partial.pem_scan_tail.clear();
        }
        let was_partial_clipped = std::mem::replace(&mut self.partial.clipped, false);
        self.partial.ansi_state = AnsiFilterState::Normal;
        self.partial.pending_cr = false;

        if !raw_tail.is_empty() || combined.is_empty() {
            let redacted_tail =
                redactor.redact_streaming_line(&raw_tail, &mut self.partial.in_pem_private_key);
            combined.push_str(&format_line_whitespace(&redacted_tail));
        }

        let (text, was_line_clipped) = truncate_utf8_bytes(&combined, self.config.max_line_bytes);
        let line_bytes = text.len();

        self.total_lines = self.total_lines.saturating_add(1);
        let line_number = self.total_lines;

        while self.lines.len() >= self.config.max_lines
            || self.retained_bytes.saturating_add(line_bytes) > self.config.max_bytes
        {
            let Some(evicted) = self.lines.pop_front() else {
                break;
            };
            self.retained_bytes = self.retained_bytes.saturating_sub(evicted.text.len());
            self.evicted_lines = self.evicted_lines.saturating_add(1);
        }

        self.retained_bytes = self.retained_bytes.saturating_add(line_bytes);
        self.lines.push_back(OutputLine {
            line_number,
            text,
            clipped: was_partial_clipped || was_line_clipped,
            timestamp_unix_ms: now_unix_ms,
        });
    }
}

fn format_line_whitespace(cleaned: &str) -> String {
    cleaned.replace('\t', "    ").replace('\n', " ")
}

fn find_safe_compaction_split(
    sanitized: &str,
    max_split: usize,
    redactor: &SecretRedactor,
) -> Option<usize> {
    let safe_max = sanitized.floor_char_boundary(max_split);
    if safe_max == 0 {
        return None;
    }
    let search_slice = sanitized.get(..safe_max)?;
    for (idx, ch) in search_slice.char_indices().rev() {
        if idx == 0 || (ch != ' ' && ch != '\t') {
            continue;
        }
        let prefix = sanitized.get(..idx).unwrap_or("");
        let trimmed = prefix.trim_end_matches([' ', '\t']);
        if trimmed.is_empty() || trimmed.ends_with([':', '=']) {
            continue;
        }
        if has_unclosed_pem_marker(trimmed) {
            continue;
        }
        let last_word = trimmed.rsplit([' ', '\t']).next().unwrap_or("");
        if last_word.eq_ignore_ascii_case("bearer")
            || last_word.eq_ignore_ascii_case("basic")
            || last_word.eq_ignore_ascii_case("token")
            || last_word.eq_ignore_ascii_case("digest")
            || last_word.eq_ignore_ascii_case("apikey")
        {
            continue;
        }
        if redactor.ends_with_literal_prefix(prefix) {
            continue;
        }
        return Some(idx);
    }
    None
}

fn has_unclosed_pem_marker(prefix: &str) -> bool {
    if prefix.ends_with("-----BEGIN") || prefix.ends_with("-----END") {
        return true;
    }
    for marker in ["-----BEGIN ", "-----END "] {
        if let Some(pos) = prefix.rfind(marker) {
            let after = prefix.get(pos.saturating_add(marker.len())..).unwrap_or("");
            if !after.contains("-----") {
                return true;
            }
        }
    }
    false
}

/// Per-reader incremental output tail cursor tracker (`CS-37`).
///
/// Tracks the last consumed line number for each `(reader, job_id, generation)` tuple so
/// consecutive `wait` idle wakes only show newly produced lines.
#[derive(Debug, Default)]
pub struct TailCursorTracker {
    readers: BTreeMap<String, BTreeMap<JobId, (JobGeneration, u64)>>,
}

impl TailCursorTracker {
    /// Create an empty cursor tracker.
    pub const fn new() -> Self {
        Self {
            readers: BTreeMap::new(),
        }
    }

    /// Return the last consumed 1-based line number for `(reader_id, job_id, generation)`.
    pub fn consumed(&self, reader_id: &str, job_id: &JobId, generation: JobGeneration) -> u64 {
        self.readers
            .get(reader_id)
            .and_then(|jobs| jobs.get(job_id))
            .filter(|(stored_gen, _)| *stored_gen == generation)
            .map_or(0, |(_, line)| *line)
    }

    /// Advance the consumed line watermark monotonically for `(reader_id, job_id, generation)`.
    pub fn advance(
        &mut self,
        reader_id: &str,
        job_id: JobId,
        generation: JobGeneration,
        end_line: u64,
    ) {
        if !self.readers.contains_key(reader_id) && self.readers.len() >= MAX_TAIL_READERS {
            if let Some(oldest_reader) = self.readers.keys().next().cloned() {
                self.readers.remove(&oldest_reader);
            }
        }
        let jobs = self.readers.entry(reader_id.to_owned()).or_default();
        if !jobs.contains_key(&job_id) && jobs.len() >= MAX_CURSORS_PER_READER {
            if let Some(oldest_job) = jobs.keys().next().cloned() {
                jobs.remove(&oldest_job);
            }
        }
        match jobs.get_mut(&job_id) {
            Some((stored_gen, stored_line)) if *stored_gen == generation => {
                *stored_line = (*stored_line).max(end_line);
            }
            _ => {
                jobs.insert(job_id, (generation, end_line));
            }
        }
    }

    /// Remove cursors associated with an evicted or completed job.
    pub fn forget_job(&mut self, job_id: &JobId, generation: JobGeneration) {
        for jobs in self.readers.values_mut() {
            if jobs
                .get(job_id)
                .is_some_and(|(stored_gen, _)| *stored_gen == generation)
            {
                jobs.remove(job_id);
            }
        }
        self.readers.retain(|_, jobs| !jobs.is_empty());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_buffer_enforces_byte_and_line_bounds_while_preserving_monotonic_line_numbers() {
        let config = RingBufferConfig {
            max_bytes: 64,
            max_lines: 4,
            max_line_bytes: 32,
        };
        let redactor = SecretRedactor::new();
        let mut ring = BoundedOutputRingBuffer::new(config).unwrap();

        for idx in 1..=10u64 {
            ring.push_chunk(&format!("line-{idx:02}-payload\n"), idx * 100, &redactor);
        }
        ring.finish(2_000, &redactor);

        let stats = ring.stats();
        assert_eq!(stats.total_lines, 10);
        assert!(stats.retained_bytes <= config.max_bytes);
        assert!(stats.evicted_lines >= 6);

        let page = ring.read_lines(1, 10, false);
        assert!(page.lines.len() <= config.max_lines);
        assert_eq!(
            page.lines.first().unwrap().line_number,
            stats.first_kept_line
        );
        assert_eq!(page.lines.last().unwrap().line_number, 10);
        assert_eq!(page.lines.last().unwrap().text, "line-10-payload");
    }

    #[test]
    fn ring_buffer_handles_cr_progress_overwrites_and_bounds_newline_free_flood() {
        let config = RingBufferConfig {
            max_bytes: 128,
            max_lines: 8,
            max_line_bytes: 24,
        };
        let redactor = SecretRedactor::new();
        let mut ring = BoundedOutputRingBuffer::new(config).unwrap();

        ring.push_chunk("progress 10%\rprogress 50%\rprogress 100%\n", 10, &redactor);
        ring.push_chunk(&"x".repeat(5_000), 20, &redactor);
        ring.finish(30, &redactor);

        let page = ring.read_lines(1, 10, false);
        assert_eq!(page.lines.len(), 2);
        assert_eq!(page.lines[0].text, "progress 100%");
        assert!(page.lines[1].clipped);
        assert!(page.lines[1].text.len() <= config.max_line_bytes);
    }

    #[test]
    fn tail_cursor_tracker_isolates_generations_and_advances_monotonically() {
        let mut tracker = TailCursorTracker::new();
        let job_id = JobId::new("cargo-build").unwrap();
        let gen1 = JobGeneration::initial();
        let gen2 = gen1.checked_next().unwrap();

        assert_eq!(tracker.consumed("reader-a", &job_id, gen1), 0);
        tracker.advance("reader-a", job_id.clone(), gen1, 15);
        assert_eq!(tracker.consumed("reader-a", &job_id, gen1), 15);
        tracker.advance("reader-a", job_id.clone(), gen1, 10);
        assert_eq!(tracker.consumed("reader-a", &job_id, gen1), 15);
        assert_eq!(tracker.consumed("reader-a", &job_id, gen2), 0);
    }
}
