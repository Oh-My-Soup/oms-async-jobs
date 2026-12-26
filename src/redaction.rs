//! Zero-dependency secret redaction and terminal-safe text scrubbing (`CS-54`, `CS-55`, `R19`).
//!
//! Ensures credentials, private keys, authorization headers, URL userinfo passwords, and
//! registered literal secrets never persist in job output buffers, HUD widgets, schedules,
//! or `Debug` output.

use std::fmt;

use oms_sdk::sanitize_terminal_text;

/// Replacement sentinel substituted for detected secret values.
pub const REDACTED_MARKER: &str = "[REDACTED]";

/// Minimum byte length for registered literal secret redaction (`CS-55`).
pub const MIN_REDACTED_LITERAL_BYTES: usize = 8;

/// Maximum number of registered secret literals retained in a [`SecretRedactor`] (`CS-37`).
pub const MAX_REDACTED_LITERALS: usize = 256;

const PEM_BEGIN_PREFIX: &str = "-----BEGIN ";
const PEM_END_PREFIX: &str = "-----END ";
const PEM_DASHES: &str = "-----";

const KNOWN_TOKEN_PREFIXES: &[&str] = &[
    "github_pat_",
    "ghp_",
    "gho_",
    "ghs_",
    "ghu_",
    "glpat-",
    "xoxb-",
    "xoxp-",
    "xoxa-",
    "xoxr-",
    "sk-ant-",
    "sk-proj-",
    "sk-",
    "AKIA",
    "ASIA",
    "AIza",
];

const MAX_URL_SCHEME_LEN: usize = 32;

const SENSITIVE_KEYS: &[&str] = &[
    "secret_access_key",
    "secret-access-key",
    "api_key",
    "api-key",
    "apikey",
    "access_key",
    "access-key",
    "access_token",
    "access-token",
    "refresh_token",
    "refresh-token",
    "id_token",
    "id-token",
    "auth_token",
    "auth-token",
    "client_secret",
    "client-secret",
    "private_key",
    "private-key",
    "secret_key",
    "secret-key",
    "signing_key",
    "signing-key",
    "signing_secret",
    "signing-secret",
    "passphrase",
    "secret",
    "password",
    "passwd",
    "token",
    "authorization",
    "x-api-key",
];

/// Redacts explicitly registered secret literals and generic credential patterns.
///
/// Custom [`fmt::Debug`] never exposes stored literal values (`CS-54`).
#[derive(Clone, Default)]
pub struct SecretRedactor {
    literals: Vec<String>,
}

impl fmt::Debug for SecretRedactor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SecretRedactor")
            .field("literal_count", &self.literals.len())
            .finish()
    }
}

impl SecretRedactor {
    /// Create a redactor applying generic credential pattern scrubbing only.
    pub const fn new() -> Self {
        Self {
            literals: Vec::new(),
        }
    }

    /// Register an exact secret literal (at least [`MIN_REDACTED_LITERAL_BYTES`] bytes) to scrub.
    ///
    /// Shorter values are ignored to avoid corrupting ordinary text, and the stored set is
    /// bounded at [`MAX_REDACTED_LITERALS`] (`CS-37`). Literals are maintained longest-first so
    /// overlapping secrets are never partially leaked.
    pub fn with_literal(mut self, secret: impl Into<String>) -> Self {
        let candidate = secret.into();
        if candidate.len() >= MIN_REDACTED_LITERAL_BYTES
            && self.literals.len() < MAX_REDACTED_LITERALS
            && !self.literals.iter().any(|existing| existing == &candidate)
        {
            self.literals.push(candidate);
            self.literals
                .sort_by(|left, right| right.len().cmp(&left.len()).then_with(|| left.cmp(right)));
        }
        self
    }

    /// Return how many explicit literal rules are registered.
    pub fn literal_count(&self) -> usize {
        self.literals.len()
    }

    pub(crate) fn max_literal_len(&self) -> usize {
        self.literals.first().map_or(0, String::len)
    }

    pub(crate) fn ends_with_literal_prefix(&self, text: &str) -> bool {
        self.longest_trailing_literal_prefix_len(text) > 0
    }

    fn longest_trailing_literal_prefix_len(&self, text: &str) -> usize {
        if self.literals.is_empty() || text.is_empty() {
            return 0;
        }
        let max_check = self.max_literal_len().saturating_sub(1);
        if max_check == 0 {
            return 0;
        }
        let mut best = 0usize;
        for literal in &self.literals {
            let limit = text.len().min(literal.len().saturating_sub(1));
            for (byte_idx, _) in text.char_indices() {
                let suffix_len = text.len().saturating_sub(byte_idx);
                if suffix_len == 0 || suffix_len > limit || suffix_len <= best {
                    continue;
                }
                if let Some(suffix) = text.get(byte_idx..) {
                    if literal.starts_with(suffix) {
                        best = suffix_len;
                        break;
                    }
                }
            }
        }
        best
    }

    /// Redact a single already-sanitized streaming line while maintaining cross-line PEM private
    /// key block state (`in_pem_private_key`).
    pub(crate) fn redact_streaming_line(
        &self,
        sanitized: &str,
        in_pem_private_key: &mut bool,
    ) -> String {
        if !*in_pem_private_key && !sanitized.contains(PEM_BEGIN_PREFIX) {
            return self.redact(sanitized);
        }

        let mut output = String::with_capacity(sanitized.len());
        let mut remaining = sanitized;

        loop {
            if *in_pem_private_key {
                if let Some(end_after) = find_pem_private_key_end(remaining) {
                    output.push_str(REDACTED_MARKER);
                    *in_pem_private_key = false;
                    remaining = remaining.get(end_after..).unwrap_or("");
                    if remaining.is_empty() {
                        break;
                    }
                    continue;
                }
                output.push_str(REDACTED_MARKER);
                break;
            }

            if let Some((begin_start, body_start)) = find_pem_private_key_begin(remaining) {
                let prefix = remaining.get(..begin_start).unwrap_or("");
                if !prefix.is_empty() {
                    output.push_str(&self.redact(prefix));
                }
                let after_begin = remaining.get(body_start..).unwrap_or("");
                if let Some(end_after) = find_pem_private_key_end(after_begin) {
                    output.push_str(REDACTED_MARKER);
                    let resume = body_start.saturating_add(end_after);
                    remaining = remaining.get(resume..).unwrap_or("");
                    if remaining.is_empty() {
                        break;
                    }
                    continue;
                }
                output.push_str(REDACTED_MARKER);
                *in_pem_private_key = true;
                break;
            }

            if !remaining.is_empty() {
                output.push_str(&self.redact(remaining));
            }
            break;
        }

        output
    }

    /// Redact an unterminated partial line preview fail-closed: applies streaming PEM state,
    /// scrubs incomplete trailing URL userinfo / auth / token / assignment / PEM prefixes, and
    /// holds back any trailing suffix that matches a prefix of a registered secret literal.
    pub(crate) fn redact_partial_preview(
        &self,
        sanitized_partial: &str,
        in_pem_private_key: bool,
    ) -> String {
        let mut pem_state = in_pem_private_key;
        let mut preview = self.redact_streaming_line(sanitized_partial, &mut pem_state);
        if pem_state {
            return preview;
        }

        preview = scrub_unterminated_url_userinfo(&preview);
        preview = scrub_unterminated_trailing_secret_patterns(&preview);

        let pem_prefix_trim = trailing_pem_begin_prefix_len(&preview);
        if pem_prefix_trim > 0 {
            let keep = preview.len().saturating_sub(pem_prefix_trim);
            preview.truncate(keep);
        }

        let literal_holdback = self.longest_trailing_literal_prefix_len(&preview);
        if literal_holdback > 0 {
            let keep = preview.len().saturating_sub(literal_holdback);
            preview.truncate(keep);
        }

        preview
    }

    /// Redact all registered secret literals and generic credential patterns from `input`.
    pub fn redact(&self, input: &str) -> String {
        if self.literals.is_empty() {
            return scrub_generic_secret_patterns(input);
        }
        let mut after_literals = String::with_capacity(input.len());
        let mut index = 0usize;
        let mut active_end: Option<usize> = None;

        while index < input.len() {
            let Some(tail) = input.get(index..) else {
                break;
            };
            if let Some(matched) = self
                .literals
                .iter()
                .find(|literal| tail.starts_with(literal.as_str()))
            {
                let end = index.saturating_add(matched.len());
                active_end = Some(active_end.map_or(end, |previous| previous.max(end)));
            }
            let Some(scalar) = tail.chars().next() else {
                break;
            };
            let next_index = index.saturating_add(scalar.len_utf8());
            match active_end {
                Some(end) => {
                    if next_index >= end {
                        after_literals.push_str(REDACTED_MARKER);
                        active_end = None;
                    }
                }
                None => after_literals.push(scalar),
            }
            index = next_index;
        }
        if active_end.is_some() {
            after_literals.push_str(REDACTED_MARKER);
        }

        scrub_generic_secret_patterns(&after_literals)
    }

    /// Strip terminal control sequences (`CSI`/`OSC`/`APC`/bidi) and redact secrets from `input`.
    pub fn sanitize_and_redact(&self, input: &str) -> String {
        let sanitized = sanitize_terminal_text(input);
        self.redact(&sanitized)
    }
}

/// Scrub PEM private key blocks, `Bearer`/`Basic` auth values, URL userinfo passwords,
/// sensitive `key=value` / `key: value` assignments, and well-known API/cloud token prefixes.
pub fn scrub_generic_secret_patterns(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut index = 0usize;

    while index < bytes.len() {
        let Some(tail) = input.get(index..) else {
            break;
        };

        if let Some(consumed) = match_pem_private_key(tail) {
            output.push_str(REDACTED_MARKER);
            index = index.saturating_add(consumed);
            continue;
        }

        if let Some((prefix_len, secret_len)) =
            match_auth_scheme(tail, is_token_boundary(input, index))
        {
            if let Some(prefix) = tail.get(..prefix_len) {
                output.push_str(prefix);
            }
            output.push_str(REDACTED_MARKER);
            index = index.saturating_add(prefix_len).saturating_add(secret_len);
            continue;
        }

        if is_scheme_boundary(input, index) {
            if let Some((prefix_len, secret_len)) = match_url_userinfo(tail) {
                if let Some(prefix) = tail.get(..prefix_len) {
                    output.push_str(prefix);
                }
                output.push_str(REDACTED_MARKER);
                index = index.saturating_add(prefix_len).saturating_add(secret_len);
                continue;
            }
        }

        if is_token_boundary(input, index) {
            if let Some(token_len) = match_known_token_prefix(tail) {
                output.push_str(REDACTED_MARKER);
                index = index.saturating_add(token_len);
                continue;
            }
        }

        if is_sensitive_key_boundary(input, index) {
            if let Some((prefix_len, secret_len)) = match_sensitive_assignment(tail) {
                if let Some(prefix) = tail.get(..prefix_len) {
                    output.push_str(prefix);
                }
                output.push_str(REDACTED_MARKER);
                index = index.saturating_add(prefix_len).saturating_add(secret_len);
                continue;
            }
        }

        let Some(scalar) = tail.chars().next() else {
            break;
        };
        output.push(scalar);
        index = index.saturating_add(scalar.len_utf8());
    }

    output
}

fn is_token_boundary(input: &str, byte_index: usize) -> bool {
    if byte_index == 0 {
        return true;
    }
    let Some(before) = input.get(..byte_index) else {
        return true;
    };
    before
        .chars()
        .next_back()
        .is_none_or(|prev| !prev.is_ascii_alphanumeric() && prev != '_' && prev != '-')
}

fn is_scheme_boundary(input: &str, byte_index: usize) -> bool {
    if byte_index == 0 {
        return true;
    }
    let Some(before) = input.get(..byte_index) else {
        return true;
    };
    before
        .chars()
        .next_back()
        .is_none_or(|prev| !prev.is_ascii_alphanumeric() && !matches!(prev, '+' | '-' | '.'))
}

fn is_sensitive_key_boundary(input: &str, byte_index: usize) -> bool {
    if byte_index == 0 {
        return true;
    }
    let Some(before) = input.get(..byte_index) else {
        return true;
    };
    let Some(prev) = before.chars().next_back() else {
        return true;
    };
    if !prev.is_ascii_alphanumeric() {
        return true;
    }
    let next = input.get(byte_index..).and_then(|tail| tail.chars().next());
    prev.is_ascii_lowercase() && next.is_some_and(|ch| ch.is_ascii_uppercase())
}

fn match_pem_private_key(tail: &str) -> Option<usize> {
    let (begin_start, body_start) = find_pem_private_key_begin(tail)?;
    if begin_start != 0 {
        return None;
    }
    let remainder = tail.get(body_start..)?;
    if let Some(end_after) = find_pem_private_key_end(remainder) {
        return Some(body_start.saturating_add(end_after));
    }
    // Truncated private key block: scrub to end of input fail-closed.
    Some(tail.len())
}

pub(crate) fn advance_pem_state_in_tail(tail: &mut String, in_pem_private_key: &mut bool) {
    const MAX_PEM_SCAN_TAIL_BYTES: usize = 256;
    const KEEP_PEM_SCAN_TAIL_BYTES: usize = 128;

    loop {
        if *in_pem_private_key {
            if let Some(end_after) = find_pem_private_key_end(tail) {
                *in_pem_private_key = false;
                tail.drain(..end_after);
                continue;
            }
        } else if let Some((_, body_start)) = find_pem_private_key_begin(tail) {
            *in_pem_private_key = true;
            tail.drain(..body_start);
            continue;
        }
        break;
    }

    if tail.len() > MAX_PEM_SCAN_TAIL_BYTES {
        let drop_target = tail.len().saturating_sub(KEEP_PEM_SCAN_TAIL_BYTES);
        let safe_drop = tail.floor_char_boundary(drop_target);
        if safe_drop > 0 {
            tail.drain(..safe_drop);
        }
    }
}

fn find_pem_private_key_begin(text: &str) -> Option<(usize, usize)> {
    let mut search_from = 0usize;
    while let Some(rel) = text.get(search_from..)?.find(PEM_BEGIN_PREFIX) {
        let start = search_from.saturating_add(rel);
        let after_begin_start = start.saturating_add(PEM_BEGIN_PREFIX.len());
        let after_begin = text.get(after_begin_start..)?;
        if let Some(label_end) = after_begin.find(PEM_DASHES) {
            let label = after_begin.get(..label_end)?;
            if !label.contains('\n')
                && !label.contains('\r')
                && label.to_ascii_uppercase().contains("PRIVATE KEY")
            {
                let body_start = after_begin_start
                    .saturating_add(label_end)
                    .saturating_add(PEM_DASHES.len());
                return Some((start, body_start));
            }
        }
        search_from = after_begin_start;
    }
    None
}

fn find_pem_private_key_end(text: &str) -> Option<usize> {
    let mut search_from = 0usize;
    while let Some(rel) = text.get(search_from..)?.find(PEM_END_PREFIX) {
        let start = search_from.saturating_add(rel);
        let after_end_start = start.saturating_add(PEM_END_PREFIX.len());
        let after_end = text.get(after_end_start..)?;
        if let Some(label_end) = after_end.find(PEM_DASHES) {
            let label = after_end.get(..label_end)?;
            if !label.contains('\n')
                && !label.contains('\r')
                && label.to_ascii_uppercase().contains("PRIVATE KEY")
            {
                return Some(
                    after_end_start
                        .saturating_add(label_end)
                        .saturating_add(PEM_DASHES.len()),
                );
            }
        }
        search_from = after_end_start;
    }
    None
}

fn trailing_pem_begin_prefix_len(text: &str) -> usize {
    if let Some(idx) = text.rfind(PEM_BEGIN_PREFIX) {
        let tail = text.get(idx..).unwrap_or("");
        if !tail.contains('\n')
            && !tail
                .get(PEM_BEGIN_PREFIX.len()..)
                .is_some_and(|rest| rest.contains(PEM_DASHES))
        {
            return tail.len();
        }
    }
    for prefix_len in (5..PEM_BEGIN_PREFIX.len()).rev() {
        if let Some(prefix) = PEM_BEGIN_PREFIX.get(..prefix_len) {
            if text.ends_with(prefix) {
                return prefix_len;
            }
        }
    }
    0
}

fn scrub_unterminated_url_userinfo(text: &str) -> String {
    let Some(scheme_sep_pos) = text.rfind("://") else {
        return text.to_owned();
    };
    let authority_start = scheme_sep_pos.saturating_add(3);
    let Some(authority) = text.get(authority_start..) else {
        return text.to_owned();
    };
    let terminated = authority.bytes().any(|byte| {
        matches!(
            byte,
            b'/' | b'?'
                | b'#'
                | b'@'
                | b' '
                | b'\t'
                | b'\r'
                | b'\n'
                | b'"'
                | b'\''
                | b','
                | b';'
                | b')'
                | b']'
                | b'}'
                | b'<'
                | b'>'
        )
    });
    if terminated {
        return text.to_owned();
    }
    let Some(colon_pos) = authority.find(':') else {
        return text.to_owned();
    };
    let password = authority.get(colon_pos.saturating_add(1)..).unwrap_or("");
    if password.is_empty() || password == REDACTED_MARKER {
        return text.to_owned();
    }
    let keep_end = authority_start.saturating_add(colon_pos).saturating_add(1);
    let mut out = String::with_capacity(keep_end.saturating_add(REDACTED_MARKER.len()));
    out.push_str(text.get(..keep_end).unwrap_or(""));
    out.push_str(REDACTED_MARKER);
    out
}

fn scrub_unterminated_trailing_secret_patterns(text: &str) -> String {
    let tail_start = text
        .char_indices()
        .rev()
        .find(|&(_, ch)| ch.is_whitespace() || matches!(ch, ',' | ';' | '{' | '[' | '('))
        .map_or(0, |(idx, ch)| idx.saturating_add(ch.len_utf8()));
    let tail = text.get(tail_start..).unwrap_or("");
    let tail_quote_off = usize::from(tail.starts_with('"') || tail.starts_with('\''));
    let tail_unquoted = tail.get(tail_quote_off..).unwrap_or("");

    // Trailing short known token prefix (e.g. `sk-proj-ab` or `foo\u{00A0}sk-proj-ab`).
    for prefix in KNOWN_TOKEN_PREFIXES {
        if tail_unquoted.starts_with(prefix) && !tail_unquoted.starts_with(REDACTED_MARKER) {
            let keep = tail_start.saturating_add(tail_quote_off);
            let mut out = String::with_capacity(keep.saturating_add(REDACTED_MARKER.len()));
            out.push_str(text.get(..keep).unwrap_or(""));
            out.push_str(REDACTED_MARKER);
            return out;
        }
    }

    // Scan the trailing clause (since the last structural separator `, ; { [ ( \r \n`, preserving
    // spaces and multi-byte whitespace) for an unterminated sensitive assignment or auth scheme
    // reaching the end of `text` (e.g. `{"api_key": "abc`, `X-Api-Key: abc`, `password = abc`,
    // `Authorization: Token abc`, `Bearer\u{00A0}ab`).
    let clause_start = text
        .char_indices()
        .rev()
        .find(|&(_, ch)| matches!(ch, ',' | ';' | '{' | '[' | '(' | '\n' | '\r'))
        .map_or(0, |(idx, ch)| idx.saturating_add(ch.len_utf8()));
    let clause = text.get(clause_start..).unwrap_or("");

    for (rel_idx, _) in clause.char_indices() {
        let abs_idx = clause_start.saturating_add(rel_idx);
        let candidate = clause.get(rel_idx..).unwrap_or("");

        if is_sensitive_key_boundary(text, abs_idx) {
            if let Some(val_offset) = match_unterminated_sensitive_assignment(candidate) {
                let keep = abs_idx.saturating_add(val_offset);
                let mut out = String::with_capacity(keep.saturating_add(REDACTED_MARKER.len()));
                out.push_str(text.get(..keep).unwrap_or(""));
                out.push_str(REDACTED_MARKER);
                return out;
            }
        }

        if is_token_boundary(text, abs_idx) {
            if let Some(val_offset) = match_unterminated_auth_scheme(candidate) {
                let keep = abs_idx.saturating_add(val_offset);
                let mut out = String::with_capacity(keep.saturating_add(REDACTED_MARKER.len()));
                out.push_str(text.get(..keep).unwrap_or(""));
                out.push_str(REDACTED_MARKER);
                return out;
            }
        }
    }

    text.to_owned()
}

fn take_inline_ws_len(text: &str) -> usize {
    text.char_indices()
        .find(|&(_, ch)| !ch.is_whitespace() || ch == '\n' || ch == '\r')
        .map_or(text.len(), |(idx, _)| idx)
}

fn match_unterminated_value_at_end(val: &str) -> Option<usize> {
    if val.is_empty() || val.starts_with(REDACTED_MARKER) {
        return None;
    }
    if let Some(quote) = val.chars().next().filter(|ch| *ch == '"' || *ch == '\'') {
        let inner = val.get(1..)?;
        if inner.is_empty() || inner.starts_with(REDACTED_MARKER) || inner.contains(quote) {
            return None;
        }
        return Some(1);
    }
    if val.chars().any(char::is_whitespace) {
        return None;
    }
    Some(0)
}

fn match_unterminated_sensitive_assignment(candidate: &str) -> Option<usize> {
    const AUTH_SCHEMES: &[&str] = &[
        "Bearer",
        "Basic",
        "Token",
        "Digest",
        "ApiKey",
        "OAuth",
        "Bot",
        "SSWS",
        "Hawk",
        "AWS4-HMAC-SHA256",
    ];

    for key in SENSITIVE_KEYS {
        if !candidate
            .get(..key.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(key))
        {
            continue;
        }
        let mut cursor = key.len();
        if candidate
            .get(cursor..)
            .is_some_and(|rest| rest.starts_with('"') || rest.starts_with('\''))
        {
            cursor = cursor.saturating_add(1);
        }
        cursor = cursor.saturating_add(take_inline_ws_len(candidate.get(cursor..)?));
        if !matches!(candidate.as_bytes().get(cursor), Some(b'=' | b':')) {
            continue;
        }
        cursor = cursor.saturating_add(1);
        cursor = cursor.saturating_add(take_inline_ws_len(candidate.get(cursor..)?));

        let val_tail = candidate.get(cursor..)?;
        if val_tail.starts_with(REDACTED_MARKER) {
            return None;
        }
        for scheme in AUTH_SCHEMES {
            if val_tail
                .get(..scheme.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(scheme))
            {
                let after = val_tail.get(scheme.len()..).unwrap_or("");
                let ws_len = take_inline_ws_len(after);
                if ws_len > 0 {
                    cursor = cursor.saturating_add(scheme.len()).saturating_add(ws_len);
                    break;
                }
            }
        }
        let final_tail = candidate.get(cursor..)?;
        if let Some(quote_off) = match_unterminated_value_at_end(final_tail) {
            return Some(cursor.saturating_add(quote_off));
        }
    }
    None
}

fn match_unterminated_auth_scheme(candidate: &str) -> Option<usize> {
    for scheme in ["Bearer", "Basic"] {
        if !candidate
            .get(..scheme.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(scheme))
        {
            continue;
        }
        let after = candidate.get(scheme.len()..)?;
        let ws_len = take_inline_ws_len(after);
        if ws_len == 0 {
            continue;
        }
        let val_start = scheme.len().saturating_add(ws_len);
        let val_tail = candidate.get(val_start..)?;
        if let Some(quote_off) = match_unterminated_value_at_end(val_tail) {
            return Some(val_start.saturating_add(quote_off));
        }
    }
    None
}

fn match_auth_scheme(tail: &str, at_boundary: bool) -> Option<(usize, usize)> {
    if !at_boundary {
        return None;
    }
    for scheme in ["Bearer", "Basic"] {
        let Some(head) = tail.get(..scheme.len()) else {
            continue;
        };
        if !head.eq_ignore_ascii_case(scheme) {
            continue;
        }
        let after_scheme = tail.get(scheme.len()..)?;
        let ws_len = after_scheme
            .bytes()
            .take_while(|byte| *byte == b' ' || *byte == b'\t')
            .count();
        if ws_len == 0 {
            continue;
        }
        let value_start = scheme.len().saturating_add(ws_len);
        let value_tail = tail.get(value_start..)?;
        let secret_len = scan_secret_value(value_tail);
        if secret_len >= 6 {
            return Some((value_start, secret_len));
        }
    }
    None
}

fn match_url_userinfo(tail: &str) -> Option<(usize, usize)> {
    let bytes = tail.as_bytes();
    if !bytes.first().is_some_and(u8::is_ascii_alphabetic) {
        return None;
    }
    let scheme_len = bytes
        .iter()
        .take(MAX_URL_SCHEME_LEN)
        .take_while(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'))
        .count();
    let scheme_end = scheme_len.saturating_add(3);
    if tail.get(scheme_len..scheme_end) != Some("://") {
        return None;
    }
    let authority_tail = tail.get(scheme_end..)?;
    let authority_len = authority_tail
        .bytes()
        .take_while(|byte| {
            !matches!(
                byte,
                b'/' | b'?'
                    | b'#'
                    | b' '
                    | b'\t'
                    | b'\r'
                    | b'\n'
                    | b'"'
                    | b'\''
                    | b','
                    | b';'
                    | b')'
                    | b']'
                    | b'}'
                    | b'<'
                    | b'>'
            )
        })
        .count();
    let authority = authority_tail.get(..authority_len)?;
    let at_pos = authority.rfind('@')?;
    let userinfo = authority.get(..at_pos)?;
    let colon_pos = userinfo.find(':')?;
    let password = userinfo.get(colon_pos.saturating_add(1)..)?;
    if password.is_empty() {
        return None;
    }
    let prefix_len = scheme_end.saturating_add(colon_pos).saturating_add(1);
    Some((prefix_len, password.len()))
}

fn match_known_token_prefix(tail: &str) -> Option<usize> {
    for prefix in KNOWN_TOKEN_PREFIXES {
        if !tail.starts_with(prefix) {
            continue;
        }
        let token_len = scan_secret_value(tail);
        if token_len >= prefix.len().saturating_add(8) {
            return Some(token_len);
        }
    }
    None
}

fn match_sensitive_assignment(tail: &str) -> Option<(usize, usize)> {
    for key in SENSITIVE_KEYS {
        let Some(head) = tail.get(..key.len()) else {
            continue;
        };
        if !head.eq_ignore_ascii_case(key) {
            continue;
        }
        let after_key = tail.get(key.len()..)?;
        let mut cursor = key.len();
        // Skip optional closing quote around JSON key like `"api_key": "..."`.
        if after_key.starts_with('"') || after_key.starts_with('\'') {
            cursor = cursor.saturating_add(1);
        }
        let sep_tail = tail.get(cursor..)?;
        let pre_ws = sep_tail
            .bytes()
            .take_while(|byte| *byte == b' ' || *byte == b'\t')
            .count();
        cursor = cursor.saturating_add(pre_ws);
        let sep_byte = tail.as_bytes().get(cursor).copied()?;
        if sep_byte != b'=' && sep_byte != b':' {
            continue;
        }
        cursor = cursor.saturating_add(1);
        let post_tail = tail.get(cursor..)?;
        let post_ws = post_tail
            .bytes()
            .take_while(|byte| *byte == b' ' || *byte == b'\t')
            .count();
        cursor = cursor.saturating_add(post_ws);
        let value_tail = tail.get(cursor..)?;
        if value_tail.starts_with(REDACTED_MARKER) {
            return None;
        }
        // Preserve an optional HTTP auth scheme (`Authorization: Bearer <token>`) and redact the
        // credential token that follows instead of redacting the scheme keyword alone.
        for scheme in ["Bearer", "Basic", "Token", "Digest", "ApiKey"] {
            if let Some(scheme_head) = value_tail.get(..scheme.len()) {
                if scheme_head.eq_ignore_ascii_case(scheme) {
                    if let Some(after_scheme) = value_tail.get(scheme.len()..) {
                        let ws_len = after_scheme
                            .bytes()
                            .take_while(|byte| *byte == b' ' || *byte == b'\t')
                            .count();
                        if ws_len > 0 {
                            cursor = cursor.saturating_add(scheme.len()).saturating_add(ws_len);
                            break;
                        }
                    }
                }
            }
        }
        let value_tail = tail.get(cursor..)?;
        if value_tail.starts_with(REDACTED_MARKER) {
            return None;
        }
        let first_quote = value_tail
            .as_bytes()
            .first()
            .copied()
            .filter(|byte| *byte == b'"' || *byte == b'\'');
        let (quote_offset, secret_len) = if let Some(quote) = first_quote {
            let inner = value_tail.get(1..)?;
            let inner_len = inner
                .bytes()
                .take_while(|byte| *byte != quote && *byte != b'\n' && *byte != b'\r')
                .count();
            (1usize, inner_len)
        } else {
            (0usize, scan_assignment_value(value_tail))
        };
        if secret_len >= 4 {
            return Some((cursor.saturating_add(quote_offset), secret_len));
        }
    }
    None
}

fn scan_secret_value(value_tail: &str) -> usize {
    value_tail
        .bytes()
        .take_while(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(byte, b'_' | b'-' | b'.' | b'+' | b'/' | b'=' | b'~' | b':')
        })
        .count()
}

fn scan_assignment_value(value_tail: &str) -> usize {
    value_tail
        .bytes()
        .take_while(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'_' | b'-'
                        | b'.'
                        | b'+'
                        | b'/'
                        | b'='
                        | b'~'
                        | b':'
                        | b'!'
                        | b'@'
                        | b'#'
                        | b'$'
                        | b'%'
                        | b'^'
                        | b'*'
                )
        })
        .count()
}

/// Truncate `text` to at most `max_bytes` on a UTF-8 character boundary.
///
/// If truncation occurs and `max_bytes >= 3`, appends `"..."` while still respecting `max_bytes`.
pub fn truncate_utf8_bytes(text: &str, max_bytes: usize) -> (String, bool) {
    if text.len() <= max_bytes {
        return (text.to_owned(), false);
    }
    if max_bytes == 0 {
        return (String::new(), true);
    }
    let ellipsis = if max_bytes >= 3 { "..." } else { "" };
    let budget = max_bytes.saturating_sub(ellipsis.len());
    let mut end = 0usize;
    for (byte_idx, scalar) in text.char_indices() {
        let next = byte_idx.saturating_add(scalar.len_utf8());
        if next > budget {
            break;
        }
        end = next;
    }
    let prefix = text.get(..end).unwrap_or("");
    let mut truncated = String::with_capacity(prefix.len().saturating_add(ellipsis.len()));
    truncated.push_str(prefix);
    truncated.push_str(ellipsis);
    (truncated, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redactor_debug_hides_registered_secret_literals() {
        let redactor = SecretRedactor::new().with_literal("super-secret-value-999");
        let debug_text = format!("{redactor:?}");
        assert!(!debug_text.contains("super-secret-value-999"));
        assert!(debug_text.contains("literal_count: 1"));
    }

    #[test]
    fn redactor_scrubs_literals_auth_tokens_pem_and_url_userinfo() {
        let redactor = SecretRedactor::new().with_literal("my-custom-api-secret");
        let sample = concat!(
            "literal=my-custom-api-secret ",
            "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig ",
            "Authorization:\tBasic\tdXNlcjpwYXNzMTIzNDU= ",
            "token=ghp_1234567890abcdef123456 ",
            "url=https://alice:topsecretpass@example.com/api ",
            "-----BEGIN PRIVATE KEY-----\nMIIBVQIBADANBgkqhkiG9w0B\n-----END PRIVATE KEY-----"
        );
        let redacted = redactor.redact(sample);
        assert!(!redacted.contains("my-custom-api-secret"));
        assert!(!redacted.contains("eyJhbGciOiJIUzI1NiJ9"));
        assert!(!redacted.contains("dXNlcjpwYXNzMTIzNDU="));
        assert!(!redacted.contains("ghp_1234567890abcdef123456"));
        assert!(!redacted.contains("topsecretpass"));
        assert!(!redacted.contains("MIIBVQIBADANBgkqhkiG9w0B"));
        assert!(redacted.contains("https://alice:[REDACTED]@example.com/api"));
    }

    #[test]
    fn sanitize_and_redact_removes_ansi_and_bidi_controls() {
        let redactor = SecretRedactor::new();
        let dirty = "\x1b[31merror\x1b[0m \u{202E}api_key=sk-1234567890abcdef";
        let cleaned = redactor.sanitize_and_redact(dirty);
        assert!(!cleaned.contains('\x1b'));
        assert!(!cleaned.contains('\u{202E}'));
        assert!(!cleaned.contains("sk-1234567890abcdef"));
        assert!(cleaned.contains(REDACTED_MARKER));
    }

    #[test]
    fn redactor_scrubs_prefixed_env_and_header_secret_assignments_without_corrupting_benign_text() {
        let redactor = SecretRedactor::new();
        let sample = concat!(
            "DB_PASSWORD=mysecret123 ",
            "POSTGRES_PASSWORD=pg_secret_456 ",
            "OPENAI_API_KEY=custom-key-1234 ",
            "AWS_SECRET_KEY=aws-secret-7890 ",
            "AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG ",
            "GITHUB_TOKEN=custom1234 ",
            "X-Auth-Token: secret1234\n",
            "X-Custom-Api-Key: custom-header-9999\n",
            "Proxy-Authorization: Basic dXNlcjpwYXNzMTIzNDU=\n",
            "{\"DB_PASSWORD\": \"json-secret-1234\", \"OPENAI_API_KEY\": \"json-key-5678\"} ",
            "dbPassword=camel-secret-1234 ",
            "--api-key=cli-flag-secret-1234 ",
            "max_tokens=4096 token_count=12 password_policy=strict normal_var=hello"
        );
        let redacted = redactor.redact(sample);
        for leaked in [
            "mysecret123",
            "pg_secret_456",
            "custom-key-1234",
            "aws-secret-7890",
            "wJalrXUtnFEMI/K7MDENG",
            "custom1234",
            "secret1234",
            "custom-header-9999",
            "dXNlcjpwYXNzMTIzNDU=",
            "json-secret-1234",
            "json-key-5678",
            "camel-secret-1234",
            "cli-flag-secret-1234",
        ] {
            assert!(
                !redacted.contains(leaked),
                "expected secret `{leaked}` to be redacted from: {redacted}"
            );
        }
        assert!(redacted.contains("DB_PASSWORD=[REDACTED]"));
        assert!(redacted.contains("POSTGRES_PASSWORD=[REDACTED]"));
        assert!(redacted.contains("OPENAI_API_KEY=[REDACTED]"));
        assert!(redacted.contains("AWS_SECRET_KEY=[REDACTED]"));
        assert!(redacted.contains("AWS_SECRET_ACCESS_KEY=[REDACTED]"));
        assert!(redacted.contains("GITHUB_TOKEN=[REDACTED]"));
        assert!(redacted.contains("X-Auth-Token: [REDACTED]"));
        assert!(redacted.contains("X-Custom-Api-Key: [REDACTED]"));
        assert!(redacted.contains("Proxy-Authorization: Basic [REDACTED]"));
        assert!(redacted.contains("\"DB_PASSWORD\": \"[REDACTED]\""));
        assert!(redacted.contains("max_tokens=4096"));
        assert!(redacted.contains("token_count=12"));
        assert!(redacted.contains("password_policy=strict"));
        assert!(redacted.contains("normal_var=hello"));
    }

    #[test]
    fn redactor_scrubs_userinfo_passwords_across_non_http_uri_schemes() {
        let redactor = SecretRedactor::new();
        let sample = concat!(
            "DATABASE_URL=postgres://alice:pgpass123@db.internal:5432/prod ",
            "postgresql://bob:pgpass456@db.internal:5432/prod ",
            "redis://:redissecret789@cache.internal:6379/0 ",
            "rediss://default:redisssecret@cache.internal:6380/0 ",
            "mongodb://muser:mongosecret@mongo.internal:27017/app ",
            "mongodb+srv://muser:srvsecret@cluster0.example.net/prod ",
            "amqp://guest:rabbitsecret@mq.internal:5672/%2f ",
            "wss://wsuser:wssecret@realtime.example.com/stream ",
            "postgres://nopass@db.internal:5432/prod ",
            "https://example.com:8080/path?contact=alice@example.com ",
            "https://example.com:8080,alice@example.com"
        );
        let redacted = redactor.redact(sample);
        for leaked in [
            "pgpass123",
            "pgpass456",
            "redissecret789",
            "redisssecret",
            "mongosecret",
            "srvsecret",
            "rabbitsecret",
            "wssecret",
        ] {
            assert!(
                !redacted.contains(leaked),
                "expected URI password `{leaked}` to be redacted from: {redacted}"
            );
        }
        assert!(
            redacted.contains("DATABASE_URL=postgres://alice:[REDACTED]@db.internal:5432/prod")
        );
        assert!(redacted.contains("postgresql://bob:[REDACTED]@db.internal:5432/prod"));
        assert!(redacted.contains("redis://:[REDACTED]@cache.internal:6379/0"));
        assert!(redacted.contains("rediss://default:[REDACTED]@cache.internal:6380/0"));
        assert!(redacted.contains("mongodb://muser:[REDACTED]@mongo.internal:27017/app"));
        assert!(redacted.contains("mongodb+srv://muser:[REDACTED]@cluster0.example.net/prod"));
        assert!(redacted.contains("amqp://guest:[REDACTED]@mq.internal:5672/%2f"));
        assert!(redacted.contains("wss://wsuser:[REDACTED]@realtime.example.com/stream"));
        assert!(redacted.contains("postgres://nopass@db.internal:5432/prod"));
        assert!(redacted.contains("https://example.com:8080/path?contact=alice@example.com"));
        assert!(redacted.contains("https://example.com:8080,alice@example.com"));
    }
}
