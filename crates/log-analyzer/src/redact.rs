// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Report redaction (`--redact`): customer identifiers are replaced by
//! stable hashes so a report can be forwarded while staying correlatable
//! (same value -> same hash). Rule ids, categories, module targets and panic
//! locations (RustFS source paths, not customer data) and timestamps are left
//! intact.
//!
//! Coverage is best-effort, not a guarantee: known sensitive fields are hashed
//! whole, every other field value and every free-text surface (messages,
//! evidence, unmatched templates, provenance) is run through [`redact_text`],
//! which hashes IPv4/IPv6 literals and `key=value` / `key: value` identifiers.
//! Residual free-form tokens that are neither field-shaped nor an IP (e.g. a
//! bucket name mentioned in prose) may still remain — reviewers should treat
//! `--redact` as scrubbing identifiers, not as a proof of full anonymization.

use crate::model::LogEvent;
use regex::Regex;
use sha2::{Digest, Sha256};
use std::sync::LazyLock;

/// Field names whose values are customer identifiers and are hashed whole.
const SENSITIVE_FIELDS: &[&str] = &[
    "bucket",
    "object",
    "key",
    "prefix",
    "access_key",
    "accessKey",
    "authorization",
    "token",
    "session_token",
    "sessionToken",
    "access_token",
    "accessToken",
    "refresh_token",
    "refreshToken",
    "id_token",
    "idToken",
    "auth_token",
    "authToken",
    "security_token",
    "securityToken",
    "x_amz_security_token",
    "xAmzSecurityToken",
    "x_amz_credential",
    "xAmzCredential",
    "x_amz_signature",
    "xAmzSignature",
    "api_key",
    "apiKey",
    "x_api_key",
    "xApiKey",
    "secret_key",
    "secretKey",
    "password",
    "client_secret",
    "clientSecret",
    "host",
    "remote_addr",
    "remoteAddr",
    "remotehost",
    "endpoint",
    "peer",
    "ip",
    "path",
    "file_path",
    "filePath",
    "disk",
    "drive",
    "volume",
    "volumes",
    "url",
    "uri",
    "node",
    "user",
    "username",
    "resource",
];

static IPV4: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}(?::\d+)?\b").expect("static regex"));

/// IPv6 literals, compressed (`fe80::1`, `::1`, `2001:db8::2:1`) or full
/// 8-group. Deliberately requires a `::` or eight groups so it never matches a
/// Rust module path (`rustfs::server::http`) or a `HH:MM:SS` clock.
static IPV6: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:(?:[0-9a-f]{1,4}:){7}[0-9a-f]{1,4}|(?:[0-9a-f]{1,4}:)+:[0-9a-f]{0,4}(?::[0-9a-f]{1,4})*|::(?:[0-9a-f]{1,4})(?::[0-9a-f]{1,4})*)\b")
        .expect("static regex")
});

/// Every field-shaped identifier recognized in free text, in one left-to-right
/// pass. Longer alternatives (`x-api-key`, `secret-key`, `username`, ...) come
/// before their suffixes so a key is always matched (and classified) whole.
static KEY_IN_TEXT: LazyLock<Regex> = LazyLock::new(|| {
    let patterns = [
        "authorization",
        "x[_-]?amz[_-]?(?:security[_-]?token|credential|signature)",
        "x[_-]?api[_-]?key",
        "api[_-]?key",
        "(?:access|refresh|id|auth|session|security)[_-]?token",
        "client[_-]?secret",
        "secret[_-]?key",
        "password",
        "token",
        "endpoint",
        "resource",
        "url",
        "uri",
        "username",
        "user",
        "remote[_-]?addr",
        "remotehost",
        "file[_-]?path",
        "access[_-]?key",
        "volumes",
        "volume",
        "bucket",
        "object",
        "key",
        "prefix",
        "host",
        "peer",
        "ip",
        "path",
        "disk",
        "drive",
        "node",
    ];
    Regex::new(&format!(
        r#"(?i)\b(?P<key>{})(?P<keyquote>\\["']|["'])?(?P<sep>[ \t]*[:=][ \t]*)"#,
        patterns.join("|")
    ))
    .expect("static key regex")
});

/// Standalone credential schemes outside a recognized field (`Bearer <token>`,
/// `Basic <token>`, `ApiKey <token>`, `Digest ...`, `AWS ...`). The token or
/// parameter list itself is scanned separately so quoting, truncation and
/// idempotence stay bounded.
static STANDALONE_CREDENTIAL_PREFIX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?P<scheme>aws4-[a-z0-9-]+|bearer|basic|apikey|digest|aws)(?P<space>%20|[ \t]+)")
        .expect("static credential scheme regex")
});

/// Standalone JWT values (`header.payload[.signature]`).
static JWT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*").expect("static regex"));

/// Whether a value is already one of our `h:<16 hex>` hashes, optionally
/// followed by punctuation that surrounded the original token.
fn is_hashed_value(value: &str) -> bool {
    let value = value.trim_matches(['"', '\'']);
    let Some(rest) = value.strip_prefix("h:") else {
        return false;
    };
    let bytes = rest.as_bytes();
    if bytes.len() < 16 {
        return false;
    }
    let (hex, tail) = bytes.split_at(16);
    hex.iter().all(|byte| byte.is_ascii_hexdigit()) && tail.iter().all(|byte| byte.is_ascii_punctuation())
}

/// Unquoted standalone bearer values must look token-like rather than like an
/// English word following the word "bearer" in prose.
fn looks_like_bearer_token(token: &str) -> bool {
    if token.len() < 8 {
        return false;
    }
    let has_digit = token.bytes().any(|byte| byte.is_ascii_digit());
    let has_symbol = token
        .bytes()
        .any(|byte| matches!(byte, b'_' | b'~' | b'+' | b'/' | b'=' | b'-' | b'.' | b':' | b'%'));
    let upper_count = token.bytes().filter(|byte| byte.is_ascii_uppercase()).count();
    let lower_count = token.bytes().filter(|byte| byte.is_ascii_lowercase()).count();
    has_digit || has_symbol || (upper_count >= 2 && lower_count >= 2)
}

/// `h:` + first 16 hex chars (64 bits) of sha256 — long enough that
/// collisions across a report's identifiers stay negligible.
pub(crate) fn hash_value(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(value.as_bytes());
    let mut out = String::with_capacity(18);
    out.push_str("h:");
    for &b in &digest[..8] {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0x0f)]));
    }
    out
}

/// Normalizes a field name for case/separator-insensitive comparison:
/// `filePath`, `file_path` and `file-path` all collapse to `filepath`.
fn canonical_key(name: &str) -> String {
    name.chars()
        .filter(|ch| !matches!(ch, '_' | '-'))
        .map(|ch| ch.to_ascii_lowercase())
        .collect()
}

fn canonical_key_eq(left: &str, right: &str) -> bool {
    let mut left = left
        .chars()
        .filter(|ch| !matches!(ch, '_' | '-'))
        .map(|ch| ch.to_ascii_lowercase());
    let mut right = right
        .chars()
        .filter(|ch| !matches!(ch, '_' | '-'))
        .map(|ch| ch.to_ascii_lowercase());
    loop {
        match (left.next(), right.next()) {
            (None, None) => return true,
            (Some(a), Some(b)) if a == b => {}
            _ => return false,
        }
    }
}

/// Non-sensitive structural log fields: they terminate an empty sensitive
/// value (`token= status=403`) and end an S3 auth parameter list instead of
/// being hashed into it.
fn is_structural_field(name: &str) -> bool {
    const STRUCTURAL_FIELDS: &[&str] = &[
        "status",
        "status_code",
        "code",
        "err",
        "error",
        "msg",
        "message",
        "level",
        "target",
        "timestamp",
        "time",
        "method",
        "retry",
        "attempt",
        "duration",
        "duration_ms",
        "latency",
        "latency_ms",
        "elapsed",
        "elapsed_ms",
        "bytes",
        "size",
        "count",
        "trace_id",
        "span_id",
        "request_id",
        "id",
        "reason",
        "state",
        "result",
        "ok",
        "success",
        "operation",
        "op",
        "detail",
        "component",
        "module",
        "service",
        "version",
        "pid",
        "thread",
        "event",
        "line",
        "line_number",
        "route",
        "query",
    ];
    STRUCTURAL_FIELDS.iter().any(|field| canonical_key_eq(name, field))
}

fn is_known_auth_param(name: &str) -> bool {
    const AUTH_PARAMS: &[&str] = &[
        "credential",
        "signedheaders",
        "signature",
        "date",
        "expires",
        "algorithm",
        "service",
        "region",
    ];
    AUTH_PARAMS.iter().any(|param| canonical_key_eq(name, param))
}

fn is_auth_param_terminator(name: &str) -> bool {
    is_structural_field(name) && !is_known_auth_param(name)
}

/// A narrow subset of structural fields that may follow an empty sensitive
/// value (`token= status=403`). Generic words such as `id`, `code`, `op` or
/// `service` are too easy to confuse with credential/endpoint prefixes
/// (`token=id=secret`, `password: op:hunter2`), so they never bridge.
fn is_bridge_structural_field(name: &str) -> bool {
    const BRIDGE_FIELDS: &[&str] = &[
        "status",
        "status_code",
        "err",
        "error",
        "level",
        "retry",
        "attempt",
        "duration",
        "duration_ms",
        "latency",
        "latency_ms",
        "elapsed",
        "elapsed_ms",
        "bytes",
        "size",
        "count",
        "ok",
        "success",
        "pid",
        "line",
        "line_number",
        "timestamp",
        "time",
    ];
    BRIDGE_FIELDS.iter().any(|field| canonical_key_eq(name, field))
}

/// Structural field values safe to expose next to an empty credential:
/// numeric counters/codes (`status=403`) or simple alphabetic enum words
/// (`err=denied`, `level=info`). Mixed/delimited values such as
/// `id=my-opaque-secret-token` stay hashed with the credential.
fn is_safe_bridge_value(value: &str) -> bool {
    let token_end = scan_simple_token(value);
    if token_end == 0 {
        return value.is_empty() || value.starts_with(['\r', '\n']);
    }
    let token = &value[..token_end];
    token.bytes().all(|byte| byte.is_ascii_digit()) || token.bytes().all(|byte| byte.is_ascii_lowercase())
}

fn line_end(input: &str) -> usize {
    input.find(['\r', '\n']).unwrap_or(input.len())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum QuoteStyle {
    Double,
    Single,
    EscapedDouble,
    EscapedSingle,
}

impl QuoteStyle {
    fn opening(self) -> &'static str {
        match self {
            Self::Double => "\"",
            Self::Single => "'",
            Self::EscapedDouble => "\\\"",
            Self::EscapedSingle => "\\'",
        }
    }

    fn quote_char(self) -> char {
        match self {
            Self::Double | Self::EscapedDouble => '"',
            Self::Single | Self::EscapedSingle => '\'',
        }
    }

    fn is_escaped(self) -> bool {
        matches!(self, Self::EscapedDouble | Self::EscapedSingle)
    }
}

fn quote_style_at(input: &str) -> Option<QuoteStyle> {
    [
        QuoteStyle::EscapedDouble,
        QuoteStyle::EscapedSingle,
        QuoteStyle::Double,
        QuoteStyle::Single,
    ]
    .into_iter()
    .find(|&style| input.starts_with(style.opening()))
}

/// Scans a quoted token at the start of `input` and returns its byte length
/// including both delimiters. Stops at CR/LF: an unterminated quote never
/// crosses a line boundary.
///
/// Escaped delimiters (`\"...\"`) are JSON-in-JSON: the raw text carries one
/// extra escape level. Decode escapes at the outer level and track escapes at
/// the inner string level, so `\"pa\\\"ssword123\"` keeps the inner escaped
/// quote in the token instead of terminating at it.
fn scan_quoted(input: &str, style: QuoteStyle) -> Option<usize> {
    let opening = style.opening();
    if !input.starts_with(opening) {
        return None;
    }
    let quote = style.quote_char();
    let mut idx = opening.len();
    if style.is_escaped() {
        let mut inner_escape = false;
        while idx < input.len() {
            let ch = input[idx..].chars().next()?;
            if ch == '\r' || ch == '\n' {
                return None;
            }
            let ch_len = ch.len_utf8();
            if ch == '\\' {
                let next_idx = idx + 1;
                let next_ch = input.get(next_idx..)?.chars().next()?;
                if next_ch == '\r' || next_ch == '\n' {
                    return None;
                }
                let next_len = next_ch.len_utf8();
                if inner_escape {
                    inner_escape = false;
                } else if next_ch == '\\' {
                    inner_escape = true;
                } else if next_ch == quote {
                    return Some(next_idx + next_len);
                }
                idx = next_idx + next_len;
                continue;
            }
            if inner_escape {
                inner_escape = false;
            }
            idx += ch_len;
        }
        return None;
    }
    while idx < input.len() {
        let ch = input[idx..].chars().next()?;
        if ch == '\r' || ch == '\n' {
            return None;
        }
        let ch_len = ch.len_utf8();
        if ch == '\\' {
            let next_idx = idx + 1;
            let next_ch = input.get(next_idx..)?.chars().next()?;
            if next_ch == '\r' || next_ch == '\n' {
                return None;
            }
            idx = next_idx + next_ch.len_utf8();
            continue;
        }
        if ch == quote {
            return Some(idx + ch_len);
        }
        idx += ch_len;
    }
    None
}

fn quoted_inner(input: &str, style: QuoteStyle, len: usize) -> Option<&str> {
    let opening_len = style.opening().len();
    let end = len.checked_sub(opening_len)?;
    input.get(opening_len..end)
}

fn leading_quoted(input: &str) -> Option<(usize, &str)> {
    let style = quote_style_at(input)?;
    let len = scan_quoted(input, style)?;
    let inner = quoted_inner(input, style, len)?;
    Some((len, inner))
}

/// Balanced `[ ... ]` / `{ ... }` scan, bounded to one line. Returns `None`
/// for unbalanced values or values spanning a newline so the caller can hash
/// the rest of the line without rescanning to EOF for every key.
fn scan_structured(input: &str) -> Option<usize> {
    let first = input.chars().next()?;
    let expected = match first {
        '[' => ']',
        '{' => '}',
        _ => return None,
    };
    let mut stack = vec![expected];
    let mut idx = first.len_utf8();
    while idx < input.len() {
        let ch = input[idx..].chars().next()?;
        if ch == '\r' || ch == '\n' {
            return None;
        }
        if let Some(style) = quote_style_at(&input[idx..]) {
            let len = scan_quoted(&input[idx..], style)?;
            idx += len;
            continue;
        }
        let len = ch.len_utf8();
        match ch {
            '[' => {
                stack.push(']');
                idx += len;
            }
            '{' => {
                stack.push('}');
                idx += len;
            }
            ']' | '}' => {
                if stack.pop() != Some(ch) {
                    return None;
                }
                idx += len;
                if stack.is_empty() {
                    return Some(idx);
                }
            }
            '\\' => {
                let next_idx = idx + 1;
                let next_ch = input.get(next_idx..)?.chars().next()?;
                if next_ch == '\r' || next_ch == '\n' {
                    return None;
                }
                idx = next_idx + next_ch.len_utf8();
            }
            _ => idx += len,
        }
    }
    None
}

/// Scans a balanced `(...)` starting after an opening `(` (depth starts at 1).
/// Quotes are skipped so `)` inside a quoted value does not close the wrapper.
fn scan_balanced_paren(input: &str) -> Option<usize> {
    let mut idx = 0;
    let mut depth = 1usize;
    while idx < input.len() {
        let ch = input[idx..].chars().next()?;
        if ch == '\r' || ch == '\n' {
            return None;
        }
        if let Some(style) = quote_style_at(&input[idx..]) {
            let len = scan_quoted(&input[idx..], style)?;
            idx += len;
            continue;
        }
        let len = ch.len_utf8();
        match ch {
            '\\' => {
                let next_idx = idx + 1;
                let next_ch = input.get(next_idx..)?.chars().next()?;
                if next_ch == '\r' || next_ch == '\n' {
                    return None;
                }
                idx = next_idx + next_ch.len_utf8();
            }
            '(' => {
                depth += 1;
                idx += len;
            }
            ')' => {
                depth -= 1;
                idx += len;
                if depth == 0 {
                    return Some(idx);
                }
            }
            _ => idx += len,
        }
    }
    None
}

/// Whether an escaped quote at `idx` (`\"` or `\'`) ends the surrounding
/// token (followed by a delimiter or end) rather than appearing inside a
/// malformed value such as `password=abc\"secret`.
fn escaped_quote_is_closing(input: &str, idx: usize) -> bool {
    match input.get(idx + 2..).and_then(|rest| rest.chars().next()) {
        None => true,
        Some(ch) => ch.is_whitespace() || matches!(ch, ',' | ';' | ')' | ']' | '}' | '[' | '{' | '&' | '#' | '<' | '>'),
    }
}

/// An unquoted field/credential value ends at whitespace or a list/query
/// delimiter, but keeps balanced `()`, `[]`, `{}` groups, interior/trailing
/// `:` and `=`, and backslash sequences such as `\u0026` inside the value.
/// Interior whitespace is consumed while a group is open; newlines always end
/// the value so malformed input cannot swallow later lines.
fn scan_plain_unquoted(input: &str) -> usize {
    let mut idx = 0;
    let mut stack: Vec<char> = Vec::new();
    while idx < input.len() {
        let ch = match input[idx..].chars().next() {
            Some(ch) => ch,
            None => break,
        };
        if ch == '\r' || ch == '\n' {
            break;
        }
        let len = ch.len_utf8();
        if ch == '\\' {
            let next = input.get(idx + 1..).and_then(|rest| rest.chars().next());
            if matches!(next, Some('"') | Some('\'')) {
                if stack.is_empty() && escaped_quote_is_closing(input, idx) {
                    break;
                }
                if let Some(next_ch) = next {
                    idx += 1 + next_ch.len_utf8();
                    continue;
                }
            }
            idx += 1;
            continue;
        }
        if let Some(expected) = stack.last().copied() {
            if let Some(style) = quote_style_at(&input[idx..])
                && let Some(len) = scan_quoted(&input[idx..], style)
            {
                idx += len;
                continue;
            }
            match ch {
                '(' => stack.push(')'),
                '[' => stack.push(']'),
                '{' => stack.push('}'),
                ')' | ']' | '}' if ch == expected => {
                    stack.pop();
                }
                _ => {}
            }
            idx += len;
            continue;
        }
        if ch.is_whitespace() {
            break;
        }
        if matches!(ch, ',' | ';' | ')' | ']' | '}' | '"' | '\'' | '&' | '#' | '<' | '>') {
            break;
        }
        match ch {
            '(' => stack.push(')'),
            '[' => stack.push(']'),
            '{' => stack.push('}'),
            _ => {}
        }
        idx += len;
    }
    idx
}

/// URL values consume query delimiters (`&`, `#`, `=`, `;`, `,`, `[`, `]`,
/// `)`), including escaped `\u0026` separators, and stop at whitespace or a
/// surrounding quote/brace delimiter.
fn scan_url_unquoted(input: &str) -> usize {
    let mut idx = 0;
    while idx < input.len() {
        let ch = match input[idx..].chars().next() {
            Some(ch) => ch,
            None => break,
        };
        if ch.is_whitespace() || matches!(ch, '"' | '\'' | '}' | '<' | '>') {
            break;
        }
        if ch == '\\' {
            let escaped_quote = input[idx..].starts_with("\\\"") || input[idx..].starts_with("\\'");
            if escaped_quote && escaped_quote_is_closing(input, idx) {
                break;
            }
            if escaped_quote {
                idx += 2;
                continue;
            }
            idx += 1;
            continue;
        }
        idx += ch.len_utf8();
    }
    idx
}

/// A short unquoted token (S3 SigV2 credential, malformed SigV4 fallback):
/// stops at whitespace and surrounding delimiters, keeping `:` `/` `+` `=`.
fn scan_simple_token(input: &str) -> usize {
    let mut idx = 0;
    while idx < input.len() {
        let ch = match input[idx..].chars().next() {
            Some(ch) => ch,
            None => break,
        };
        if ch.is_whitespace() || matches!(ch, ',' | ';' | '}' | '&' | '"' | '\'' | ')' | ']' | '<' | '>' | '#' | '\\') {
            break;
        }
        idx += ch.len_utf8();
    }
    idx
}

/// Parses a leading `key:` / `key=` assignment (optionally quoted) and
/// returns its key, separator, and the value slice after the separator.
fn leading_key_assignment(input: &str) -> Option<(&str, char, &str)> {
    if let Some((len, inner)) = leading_quoted(input) {
        let rest = &input[len..];
        let sep = rest.chars().next()?;
        if !matches!(sep, ':' | '=') {
            return None;
        }
        return Some((inner, sep, &rest[sep.len_utf8()..]));
    }
    let bytes = input.as_bytes();
    let mut idx = 0;
    while idx < bytes.len() && (bytes[idx].is_ascii_alphanumeric() || matches!(bytes[idx], b'_' | b'-')) {
        idx += 1;
    }
    if idx == 0 {
        return None;
    }
    let sep = input[idx..].chars().next()?;
    if !matches!(sep, ':' | '=') {
        return None;
    }
    Some((&input[..idx], sep, &input[idx + sep.len_utf8()..]))
}

/// Empty-value bridging: the current sensitive key has no value and `input`
/// starts the next log field. Sensitive next fields are always safe to defer
/// to the next key match; structural fields must use `key=value` logfmt after
/// real separator whitespace and carry a simple non-secret value so arbitrary
/// `word:` prefixes (URLs, `op:hunter2`) stay hashed with the credential.
fn starts_with_key_assignment(input: &str, outer_separated: bool) -> bool {
    let Some((key, sep, value)) = leading_key_assignment(input) else {
        return false;
    };
    if is_sensitive_field(key) {
        return true;
    }
    outer_separated && sep == '=' && is_bridge_structural_field(key) && is_safe_bridge_value(value)
}

fn scheme_at_start<'a>(input: &'a str, schemes: &[&str]) -> Option<(&'a str, &'a str)> {
    for scheme in schemes {
        if let Some(head) = input.get(..scheme.len())
            && head.eq_ignore_ascii_case(scheme)
        {
            let rest = &input[scheme.len()..];
            if rest.starts_with(' ') || rest.starts_with('\t') {
                let spaces = rest.len() - rest.trim_start_matches([' ', '\t']).len();
                return Some((head, &rest[..spaces]));
            }
        }
    }
    None
}

fn parse_auth_param(input: &str) -> Option<(usize, usize)> {
    let bytes = input.as_bytes();
    let mut idx = 0;
    while idx < bytes.len() && (bytes[idx].is_ascii_alphanumeric() || matches!(bytes[idx], b'_' | b'-')) {
        idx += 1;
    }
    if idx == 0 || bytes.get(idx) != Some(&b'=') {
        return None;
    }
    let name_end = idx;
    idx += 1;
    if idx < bytes.len()
        && let Some(style) = quote_style_at(&input[idx..])
    {
        let rest = &input[idx..];
        let len = match scan_quoted(rest, style) {
            Some(len) => len,
            None => line_end(rest),
        };
        return Some((name_end, idx + len));
    }
    while idx < input.len() {
        let ch = match input[idx..].chars().next() {
            Some(ch) => ch,
            None => break,
        };
        if ch.is_whitespace() || matches!(ch, ',' | '}' | '&' | ')' | ']' | '<' | '>' | '#') {
            break;
        }
        if matches!(ch, '"' | '\'') {
            let closing = match input.get(idx + 1..).and_then(|rest| rest.chars().next()) {
                None => true,
                Some(next) => next.is_whitespace() || matches!(next, ',' | '}' | '&' | ')' | ']' | '<' | '>' | '#'),
            };
            if closing {
                break;
            }
        }
        idx += ch.len_utf8();
    }
    Some((name_end, idx))
}

/// Scans a SigV4 Authorization parameter list, hashing the whole list while
/// stopping before trailing log fields. Empty parameter values (`Credential=`)
/// are part of the list; structural fields such as `status`/`err` end it.
fn scan_auth_params(input: &str) -> usize {
    let mut params_end = 0;
    let mut cursor = 0;
    while let Some(rest) = input.get(cursor..) {
        let Some((name_end, token_end)) = parse_auth_param(rest) else {
            break;
        };
        if is_auth_param_terminator(&rest[..name_end]) {
            break;
        }
        params_end = cursor + token_end;
        cursor += token_end;
        let after = match input.get(cursor..) {
            Some(after) => after,
            None => break,
        };
        let space_len = after.len() - after.trim_start_matches([' ', '\t']).len();
        let after_space = &after[space_len..];
        if after_space.starts_with(',') {
            let mut next = space_len + 1;
            while let Some(ch) = input.get(cursor + next..).and_then(|rest| rest.chars().next()) {
                if ch == ' ' || ch == '\t' {
                    next += ch.len_utf8();
                } else {
                    break;
                }
            }
            if let Some(next_rest) = input.get(cursor + next..)
                && let Some((next_name_end, _)) = parse_auth_param(next_rest)
                && !is_auth_param_terminator(&next_rest[..next_name_end])
            {
                cursor += next;
                continue;
            }
            break;
        }
        if space_len > 0
            && let Some(after_rest) = after.get(space_len..)
            && let Some((next_name_end, _)) = parse_auth_param(after_rest)
            && !is_auth_param_terminator(&after_rest[..next_name_end])
        {
            cursor += space_len;
            continue;
        }
        break;
    }
    params_end
}

/// Parses an encoded auth parameter name and its `=`. Returns the name end and
/// the offset of the value start.
fn encoded_param_name(input: &str) -> Option<(usize, usize)> {
    let bytes = input.as_bytes();
    let mut idx = 0;
    while idx < bytes.len() && (bytes[idx].is_ascii_alphanumeric() || matches!(bytes[idx], b'_' | b'-')) {
        idx += 1;
    }
    if idx == 0 || bytes.get(idx) != Some(&b'=') {
        return None;
    }
    Some((idx, idx + 1))
}

/// Offset from a leading comma to the next non-structural auth parameter name,
/// or `None` when the comma is not an auth-parameter separator.
fn encoded_comma_next_param_offset(rest: &str) -> Option<usize> {
    if !rest.starts_with(',') {
        return None;
    }
    let mut next = 1;
    while let Some(ch) = rest.get(next..).and_then(|tail| tail.chars().next()) {
        if ch == ' ' || ch == '\t' {
            next += ch.len_utf8();
        } else {
            break;
        }
    }
    let after = rest.get(next..)?;
    let (name_end, _) = encoded_param_name(after)?;
    if is_auth_param_terminator(&after[..name_end]) {
        return None;
    }
    Some(next)
}

/// A quote ends an encoded parameter value only at a delimiter boundary; a
/// comma continues the auth list only when another non-structural parameter
/// follows, so quoted comma-containing values stay whole while JSON closing
/// quotes and commas remain structural delimiters.
fn encoded_quote_is_closing(input: &str, after_quote: usize) -> bool {
    let Some(rest) = input.get(after_quote..) else {
        return true;
    };
    match rest.chars().next() {
        None => true,
        Some(ch) if ch.is_whitespace() => true,
        Some('}' | '&' | ')' | ']' | '<' | '>' | '#' | '\\') => true,
        Some(',') => encoded_comma_next_param_offset(rest).is_none(),
        Some(_) => false,
    }
}

/// Scans an unquoted encoded auth parameter value, keeping quoted/escaped
/// segments that are part of the value while stopping at real delimiters.
fn scan_encoded_unquoted_value(input: &str) -> usize {
    let mut idx = 0;
    while idx < input.len() {
        let Some(ch) = input[idx..].chars().next() else {
            break;
        };
        if ch == '\r' || ch == '\n' {
            break;
        }
        if ch.is_whitespace() || matches!(ch, '}' | '&' | ')' | ']' | '<' | '>' | '#' | ',') {
            break;
        }
        if ch == '"' || ch == '\'' {
            let after = idx + ch.len_utf8();
            if encoded_quote_is_closing(input, after) {
                break;
            }
            idx = after;
            continue;
        }
        if ch == '\\' {
            let next = input.get(idx + 1..).and_then(|rest| rest.chars().next());
            match next {
                Some(next_ch) if next_ch == '"' || next_ch == '\'' => {
                    let after = idx + 1 + next_ch.len_utf8();
                    if encoded_quote_is_closing(input, after) {
                        break;
                    }
                    idx = after;
                }
                Some(next_ch) if next_ch == '\r' || next_ch == '\n' => break,
                Some(next_ch) => idx += 1 + next_ch.len_utf8(),
                None => idx += 1,
            }
            continue;
        }
        idx += ch.len_utf8();
    }
    idx
}

/// Parses one encoded auth parameter (`Name=value`, value optionally quoted or
/// escaped-quoted) and returns `(name_end, token_end)` relative to `input`.
fn scan_encoded_auth_param(input: &str) -> Option<(usize, usize)> {
    let (name_end, value_start) = encoded_param_name(input)?;
    let value = input.get(value_start..)?;
    let mut value_len = if let Some(style) = quote_style_at(value) {
        match scan_quoted(value, style) {
            Some(len) => len,
            None => line_end(value),
        }
    } else {
        scan_encoded_unquoted_value(value)
    };
    if let Some(tail) = value.get(value_len..)
        && let Some(next_ch) = tail.chars().next()
        && !next_ch.is_whitespace()
        && !matches!(next_ch, '\r' | '\n' | ',' | '}' | '&' | ')' | ']' | '<' | '>' | '#' | '"' | '\'' | '\\')
    {
        value_len += scan_encoded_unquoted_value(tail);
    }
    Some((name_end, value_start + value_len))
}

/// Scans the `%20`-encoded SigV4 parameter list from `start`; raw commas are
/// accepted only before another non-structural auth parameter, and semicolons
/// inside parameter values (e.g. `SignedHeaders=host;x-amz-date`) stay.
fn encoded_auth_params_end(encoded_rest: &str, start: usize) -> usize {
    let mut pos = start;
    let mut params_end = start;
    let mut first = true;
    while let Some(rest) = encoded_rest.get(pos..) {
        if rest.is_empty() {
            break;
        }
        if rest.starts_with(',') {
            let Some(next) = encoded_comma_next_param_offset(rest) else {
                break;
            };
            let Some(next_rest) = encoded_rest.get(pos + next..) else {
                break;
            };
            let Some((name_end, token_end)) = scan_encoded_auth_param(next_rest) else {
                break;
            };
            if is_auth_param_terminator(&next_rest[..name_end]) {
                break;
            }
            pos += next + token_end;
            params_end = pos;
            first = false;
            continue;
        }
        if rest.starts_with([' ', '\t']) {
            let mut next = 0;
            while let Some(ch) = rest.get(next..).and_then(|tail| tail.chars().next()) {
                if ch == ' ' || ch == '\t' {
                    next += ch.len_utf8();
                } else {
                    break;
                }
            }
            let Some(after) = rest.get(next..) else {
                break;
            };
            if after.starts_with(',') {
                let Some(comma_next) = encoded_comma_next_param_offset(after) else {
                    break;
                };
                let Some(next_rest) = after.get(comma_next..) else {
                    break;
                };
                let Some((name_end, token_end)) = scan_encoded_auth_param(next_rest) else {
                    break;
                };
                if is_auth_param_terminator(&next_rest[..name_end]) {
                    break;
                }
                pos += next + comma_next + token_end;
                params_end = pos;
                first = false;
                continue;
            }
            let Some((name_end, _)) = encoded_param_name(after) else {
                break;
            };
            if is_auth_param_terminator(&after[..name_end]) {
                break;
            }
            let Some((_, token_end)) = scan_encoded_auth_param(after) else {
                break;
            };
            pos += next + token_end;
            params_end = pos;
            first = false;
            continue;
        }
        if !first {
            break;
        }
        if let Some((name_end, token_end)) = scan_encoded_auth_param(rest) {
            if is_auth_param_terminator(&rest[..name_end]) {
                break;
            }
            pos += token_end;
            params_end = pos;
            first = false;
            continue;
        }
        // A leading quote is handled by the caller's quoted-parameter branch.
        if quote_style_at(rest).is_some() {
            break;
        }
        let token_len = scan_encoded_unquoted_value(rest);
        if token_len == 0 {
            break;
        }
        pos += token_len;
        params_end = pos;
        first = false;
    }
    params_end
}

fn redact_s3_authorization(input: &str) -> Option<(usize, String)> {
    let bytes = input.as_bytes();
    if input
        .as_bytes()
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"aws4-"))
    {
        let mut scheme_end = 5;
        while scheme_end < bytes.len() && (bytes[scheme_end].is_ascii_alphanumeric() || bytes[scheme_end] == b'-') {
            scheme_end += 1;
        }
        let scheme = &input[..scheme_end];
        let rest = &input[scheme_end..];
        if let Some(encoded_rest) = rest.strip_prefix("%20") {
            let params_end = encoded_auth_params_end(encoded_rest, 0);
            if params_end == 0 {
                if let Some(style) = quote_style_at(encoded_rest) {
                    let (consumed, rendered) = render_quoted_value(ValueKind::Credential, encoded_rest, style)?;
                    let end = encoded_auth_params_end(encoded_rest, consumed);
                    let suffix = encoded_rest.get(consumed..end).unwrap_or("");
                    if !suffix.is_empty() && !suffix.bytes().all(|byte| byte.is_ascii_punctuation()) {
                        let consumed = scheme_end + 3 + end;
                        return Some((consumed, format!("{scheme}%20{}", hash_value(&encoded_rest[..end]))));
                    }
                    let consumed = scheme_end + 3 + consumed;
                    return Some((consumed, format!("{scheme}%20{rendered}")));
                }
                return None;
            }
            let params = &encoded_rest[..params_end];
            let consumed = scheme_end + 3 + params_end;
            if is_hashed_value(params) {
                return Some((consumed, input[..consumed].to_owned()));
            }
            return Some((consumed, format!("{scheme}%20{}", hash_value(params))));
        }
        if rest.starts_with(' ') || rest.starts_with('\t') {
            let spaces = rest.len() - rest.trim_start_matches([' ', '\t']).len();
            let params_start = scheme_end + spaces;
            let params_input = &input[params_start..];
            let params_end = scan_auth_params(params_input);
            if params_end > 0 {
                let mut end = params_end;
                let after = &params_input[end..];
                let fuse_len = fused_value_tail(ValueKind::Credential, after);
                if fuse_len > 0 && !after[..fuse_len].bytes().all(|byte| byte.is_ascii_punctuation()) {
                    end += fuse_len;
                }
                let params = &params_input[..end];
                let consumed = params_start + end;
                if is_hashed_value(params) {
                    return Some((consumed, input[..consumed].to_owned()));
                }
                return Some((consumed, format!("{scheme}{}{}", &input[scheme_end..params_start], hash_value(params))));
            }
            if params_input.is_empty() || params_input.starts_with(['\r', '\n']) {
                return Some((params_start, input[..params_start].to_owned()));
            }
            if let Some(style) = quote_style_at(params_input) {
                let (consumed, rendered) = render_quoted_value(ValueKind::Credential, params_input, style)?;
                let consumed = params_start + consumed;
                return Some((consumed, format!("{scheme}{}{}", &input[scheme_end..params_start], rendered)));
            }
            let token_len = scan_simple_token(params_input);
            if token_len == 0 {
                return None;
            }
            let token = &params_input[..token_len];
            let consumed = params_start + token_len;
            if is_hashed_value(token) {
                return Some((consumed, input[..consumed].to_owned()));
            }
            return Some((consumed, format!("{scheme}{}{}", &input[scheme_end..params_start], hash_value(token))));
        }
        return None;
    }
    if input
        .as_bytes()
        .get(..3)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"aws"))
    {
        let rest = &input[3..];
        if rest.starts_with(' ') || rest.starts_with('\t') || rest.starts_with("%20") {
            let spaces = if rest.starts_with("%20") {
                3
            } else {
                rest.len() - rest.trim_start_matches([' ', '\t']).len()
            };
            let token_start = 3 + spaces;
            let token_input = &input[token_start..];
            if token_input.is_empty() || token_input.starts_with(['\r', '\n']) {
                return Some((token_start, input[..token_start].to_owned()));
            }
            if let Some(style) = quote_style_at(token_input) {
                let (consumed, rendered) = render_quoted_value(ValueKind::Credential, token_input, style)?;
                let consumed = token_start + consumed;
                return Some((consumed, format!("{}{}{}", &input[..3], &input[3..token_start], rendered)));
            }
            let token_len = scan_simple_token(token_input);
            if token_len == 0 {
                return None;
            }
            let token = &token_input[..token_len];
            let consumed = token_start + token_len;
            if is_hashed_value(token) {
                return Some((consumed, input[..consumed].to_owned()));
            }
            return Some((consumed, format!("{}{}{}", &input[..3], &input[3..token_start], hash_value(token))));
        }
    }
    None
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ValueKind {
    Url,
    Field,
    Credential,
}

const HTTP_SCHEMES: &[&str] = &[
    "bearer",
    "basic",
    "token",
    "apikey",
    "api-key",
    "digest",
    "hmac",
    "oauth",
    "ntlm",
    "negotiate",
    "hawk",
];

/// Length of the immediately following text that the next redaction pass's
/// value scanner would absorb into a rendered hash token.
fn fused_value_tail(kind: ValueKind, after: &str) -> usize {
    if after.is_empty() || after.starts_with(['\r', '\n']) {
        return 0;
    }
    match kind {
        ValueKind::Url => scan_url_unquoted(after),
        ValueKind::Field | ValueKind::Credential => scan_plain_unquoted(after),
    }
}

fn fused_tail_needs_redaction(fuse: &str) -> bool {
    !fuse.is_empty() && !fuse.bytes().all(|byte| byte.is_ascii_punctuation())
}

fn is_complex_terminator(kind: ValueKind, ch: char) -> bool {
    if ch.is_whitespace() {
        return true;
    }
    match kind {
        ValueKind::Url => matches!(ch, '"' | '\'' | '}' | '<' | '>'),
        ValueKind::Field | ValueKind::Credential => {
            matches!(ch, ',' | ';' | ')' | ']' | '}' | '"' | '\'' | '&' | '#' | '<' | '>')
        }
    }
}

fn render_plain_value(kind: ValueKind, input: &str) -> Option<(usize, String)> {
    let consumed = if kind == ValueKind::Url {
        scan_url_unquoted(input)
    } else {
        scan_plain_unquoted(input)
    };
    if consumed == 0 {
        return None;
    }
    let raw = &input[..consumed];
    if is_hashed_value(raw) {
        return Some((consumed, raw.to_owned()));
    }
    Some((consumed, hash_value(raw)))
}

/// Length of the leading credential region before trailing log fields or
/// structural delimiters. Spaces/quoted tokens stay inside the region; a
/// separated sensitive or structural `key=value` assignment ends it so the
/// caller can preserve `status=403`/`err=denied` while hashing the credential.
fn credential_region_end(input: &str) -> usize {
    let mut idx = 0;
    let mut last_end = 0;
    let mut separated = false;
    while idx < input.len() {
        let rest = &input[idx..];
        let Some(ch) = rest.chars().next() else {
            break;
        };
        if ch == '\r' || ch == '\n' {
            break;
        }
        if ch == ' ' || ch == '\t' {
            separated = true;
            idx += ch.len_utf8();
            continue;
        }
        if matches!(ch, ',' | ';' | ')' | ']' | '}' | '&' | '#' | '<' | '>') {
            break;
        }
        if last_end > 0
            && ch == '\\'
            && rest.as_bytes().get(1).is_some_and(|next| matches!(next, b'"' | b'\''))
            && escaped_quote_is_closing(rest, 0)
        {
            break;
        }
        if last_end > 0 && starts_with_key_assignment(rest, true) {
            break;
        }
        let token_len = if let Some(style) = quote_style_at(rest) {
            match scan_quoted(rest, style) {
                Some(len) => len,
                None if last_end > 0 && !separated => break,
                None => line_end(rest),
            }
        } else {
            scan_plain_unquoted(rest)
        };
        if token_len == 0 {
            break;
        }
        idx += token_len;
        last_end = idx;
        separated = false;
    }
    last_end
}

fn render_quoted_value(kind: ValueKind, input: &str, style: QuoteStyle) -> Option<(usize, String)> {
    let opening = style.opening();
    if let Some(len) = scan_quoted(input, style) {
        let inner = quoted_inner(input, style, len)?;
        let after = &input[len..];
        let fuse_len = fused_value_tail(kind, after);
        let fuse = &after[..fuse_len];
        if fused_tail_needs_redaction(fuse) {
            if kind == ValueKind::Url && (fuse.starts_with('&') || fuse.starts_with('#')) {
                let rendered = if is_hashed_value(inner) {
                    inner.to_owned()
                } else {
                    hash_value(inner)
                };
                return Some((len, format!("{opening}{rendered}{opening}")));
            }
            let combined = format!("{inner}{fuse}");
            return Some((len + fuse_len, hash_value(&combined)));
        }
        if is_hashed_value(inner) {
            return Some((len, input[..len].to_owned()));
        }
        return Some((len, hash_value(inner)));
    }
    let end = line_end(input);
    if end == 0 {
        return None;
    }
    let inner = input.get(opening.len()..end).unwrap_or("");
    let rendered = if is_hashed_value(inner) {
        inner.trim_matches(['"', '\'']).to_owned()
    } else {
        hash_value(inner)
    };
    Some((end, rendered))
}

fn render_some_value(kind: ValueKind, input: &str, after_some: &str) -> Option<(usize, String)> {
    let open_len = "Some(".len();
    let Some(close_offset) = scan_balanced_paren(after_some) else {
        let end = line_end(input);
        if end == 0 {
            return None;
        }
        let raw = &input[..end];
        if is_hashed_value(raw) {
            return Some((end, raw.to_owned()));
        }
        return Some((end, hash_value(raw)));
    };
    let consumed = open_len + close_offset;
    let inner_raw = after_some.get(..close_offset - 1)?;
    let inner_trim = inner_raw.trim();
    let after = input.get(consumed..)?;
    let fuse_len = fused_value_tail(kind, after);
    let fuse = &after[..fuse_len];
    let fuse_needs_redaction = fused_tail_needs_redaction(fuse);
    let mut base: Option<&str> = None;
    let mut preserve_hash = false;
    if let Some(style) = quote_style_at(inner_trim)
        && let Some(len) = scan_quoted(inner_trim, style)
        && len == inner_trim.len()
        && let Some(token) = quoted_inner(inner_trim, style, len)
    {
        if is_hashed_value(token) {
            preserve_hash = true;
        }
        base = Some(token);
    }
    if base.is_none() {
        if is_hashed_value(inner_trim) {
            preserve_hash = true;
        }
        base = Some(inner_trim);
    }
    let base = base?;
    if preserve_hash && !fuse_needs_redaction {
        return Some((consumed, input[..consumed].to_owned()));
    }
    if preserve_hash && kind == ValueKind::Url && (after.starts_with('&') || after.starts_with('#')) {
        return Some((consumed, input[..consumed].to_owned()));
    }
    if fuse_needs_redaction {
        let combined = format!("{base}{fuse}");
        let rendered = if is_hashed_value(&combined) {
            combined
        } else {
            hash_value(&combined)
        };
        return Some((consumed + fuse_len, format!("Some({rendered})")));
    }
    if preserve_hash {
        return Some((consumed, input[..consumed].to_owned()));
    }
    Some((consumed, format!("Some({})", hash_value(base))))
}

fn is_digest_param_name(name: &str) -> bool {
    const DIGEST_PARAMS: &[&str] = &[
        "username",
        "realm",
        "nonce",
        "uri",
        "response",
        "algorithm",
        "opaque",
        "qop",
        "nc",
        "cnonce",
        "userhash",
        "charset",
        "stale",
        "domain",
    ];
    DIGEST_PARAMS.iter().any(|param| canonical_key_eq(name, param))
}

fn auth_param_value_quoted(input: &str, name_end: usize) -> bool {
    let Some(value) = input.get(name_end + 1..) else {
        return false;
    };
    let Some(style) = quote_style_at(value) else {
        return false;
    };
    scan_quoted(value, style).is_some()
}

fn render_digest_params(input: &str) -> Option<(usize, String)> {
    let mut cursor = 0;
    let mut params_end = 0;
    while let Some(rest) = input.get(cursor..) {
        let Some((name_end, token_end)) = parse_auth_param(rest) else {
            break;
        };
        let name = &rest[..name_end];
        if is_auth_param_terminator(name) || (!is_digest_param_name(name) && !auth_param_value_quoted(rest, name_end)) {
            break;
        }
        params_end = cursor + token_end;
        cursor += token_end;
        let after = match input.get(cursor..) {
            Some(after) => after,
            None => break,
        };
        let space_len = after.len() - after.trim_start_matches([' ', '\t']).len();
        let after_space = &after[space_len..];
        if after_space.starts_with(',') {
            let mut next = space_len + 1;
            while let Some(ch) = input.get(cursor + next..).and_then(|rest| rest.chars().next()) {
                if ch == ' ' || ch == '\t' {
                    next += ch.len_utf8();
                } else {
                    break;
                }
            }
            if let Some(next_rest) = input.get(cursor + next..)
                && let Some((next_name_end, _)) = parse_auth_param(next_rest)
            {
                let next_name = &next_rest[..next_name_end];
                if !is_auth_param_terminator(next_name)
                    && (is_digest_param_name(next_name) || auth_param_value_quoted(next_rest, next_name_end))
                {
                    cursor += next;
                    continue;
                }
            }
            break;
        }
        if space_len > 0
            && let Some(after_rest) = after.get(space_len..)
            && let Some((next_name_end, _)) = parse_auth_param(after_rest)
            && is_digest_param_name(&after_rest[..next_name_end])
        {
            cursor += space_len;
            continue;
        }
        break;
    }
    if params_end == 0 {
        return None;
    }
    let mut end = params_end;
    let after = input.get(end..).unwrap_or("");
    let fuse_len = fused_value_tail(ValueKind::Credential, after);
    if fuse_len > 0 && !after[..fuse_len].bytes().all(|byte| byte.is_ascii_punctuation()) {
        end += fuse_len;
    }
    let params = &input[..end];
    if is_hashed_value(params) {
        return Some((end, params.to_owned()));
    }
    Some((end, hash_value(params)))
}

fn render_scheme_value(scheme: &str, spaces: &str, input: &str) -> Option<(usize, String)> {
    let after_scheme = scheme.len() + spaces.len();
    let rest = &input[after_scheme..];
    let prefix = &input[..after_scheme];
    if rest.is_empty() || rest.starts_with(['\r', '\n']) {
        return Some((after_scheme, prefix.to_owned()));
    }
    let is_digest = scheme.eq_ignore_ascii_case("digest");
    if is_digest && let Some((consumed, rendered)) = render_digest_params(rest) {
        return Some((after_scheme + consumed, format!("{prefix}{rendered}")));
    }
    if starts_with_key_assignment(rest, true) {
        return Some((after_scheme, prefix.to_owned()));
    }
    if let Some(style) = quote_style_at(rest) {
        let (consumed, rendered) = render_quoted_value(ValueKind::Credential, rest, style)?;
        return Some((after_scheme + consumed, format!("{prefix}{rendered}")));
    }
    if is_digest {
        let consumed = credential_region_end(rest);
        if consumed > 0 {
            let raw = &rest[..consumed];
            if is_hashed_value(raw) {
                return Some((after_scheme + consumed, format!("{prefix}{raw}")));
            }
            return Some((after_scheme + consumed, format!("{prefix}{}", hash_value(raw))));
        }
        return Some((after_scheme, prefix.to_owned()));
    }
    if let Some((consumed, rendered)) = render_plain_value(ValueKind::Credential, rest) {
        return Some((after_scheme + consumed, format!("{prefix}{rendered}")));
    }
    Some((after_scheme, prefix.to_owned()))
}

fn render_credential_value(input: &str) -> Option<(usize, String)> {
    if let Some(result) = redact_s3_authorization(input) {
        return Some(result);
    }
    if let Some((scheme, spaces)) = scheme_at_start(input, HTTP_SCHEMES) {
        return render_scheme_value(scheme, spaces, input);
    }
    let consumed = credential_region_end(input);
    if consumed > 0 {
        let raw = &input[..consumed];
        if is_hashed_value(raw) {
            return Some((consumed, raw.to_owned()));
        }
        return Some((consumed, hash_value(raw)));
    }
    None
}

fn render_value(kind: ValueKind, input: &str) -> Option<(usize, String)> {
    if input.is_empty() || input.starts_with(['\r', '\n']) {
        return None;
    }
    if let Some(style) = quote_style_at(input) {
        return render_quoted_value(kind, input, style);
    }
    if input.starts_with('[') || input.starts_with('{') {
        if let Some(len) = scan_structured(input) {
            let after = &input[len..];
            let boundary = match after.chars().next() {
                None => true,
                Some(ch) => is_complex_terminator(kind, ch),
            };
            if boundary {
                let raw = &input[..len];
                if is_hashed_value(raw) {
                    return Some((len, raw.to_owned()));
                }
                return Some((len, hash_value(raw)));
            }
        } else {
            let end = line_end(input);
            if end == 0 {
                return None;
            }
            let raw = &input[..end];
            return Some((end, hash_value(raw)));
        }
    }
    if let Some(after_some) = input.strip_prefix("Some(")
        && let Some(result) = render_some_value(kind, input, after_some)
    {
        return Some(result);
    }
    if kind == ValueKind::Credential
        && let Some(result) = render_credential_value(input)
    {
        return Some(result);
    }
    render_plain_value(kind, input)
}

fn classify_key(key: &str) -> Option<ValueKind> {
    let canonical = canonical_key(key);
    match canonical.as_str() {
        "url" | "endpoint" | "resource" | "uri" => Some(ValueKind::Url),
        "authorization" | "xamzsecuritytoken" | "xamzcredential" | "xamzsignature" | "xapikey" | "apikey" | "accesstoken"
        | "refreshtoken" | "idtoken" | "authtoken" | "sessiontoken" | "securitytoken" | "token" | "secretkey" | "password"
        | "clientsecret" => Some(ValueKind::Credential),
        "bucket" | "object" | "key" | "prefix" | "accesskey" | "host" | "remoteaddr" | "remotehost" | "peer" | "ip" | "path"
        | "filepath" | "disk" | "drive" | "volume" | "volumes" | "node" | "user" | "username" => Some(ValueKind::Field),
        _ => None,
    }
}

fn has_key_boundary(text: &str, key_start: usize) -> bool {
    match text[..key_start].chars().next_back() {
        None => true,
        Some(ch) => !matches!(ch, '-' | '_') && !ch.is_ascii_alphanumeric(),
    }
}

fn redact_key_fields(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    while cursor < text.len() {
        let Some(caps) = KEY_IN_TEXT.captures(&text[cursor..]) else {
            out.push_str(&text[cursor..]);
            break;
        };
        let Some(matched) = caps.get(0) else {
            out.push_str(&text[cursor..]);
            break;
        };
        let Some(key_match) = caps.name("key") else {
            out.push_str(&text[cursor..]);
            break;
        };
        let start = cursor + matched.start();
        let end = cursor + matched.end();
        let key_start = cursor + key_match.start();
        if !has_key_boundary(text, key_start) {
            out.push_str(&text[cursor..end]);
            cursor = end;
            continue;
        }
        out.push_str(&text[cursor..start]);
        let key_str = key_match.as_str();
        let kind = classify_key(key_str).unwrap_or(ValueKind::Field);
        let rest = &text[end..];
        let value_separated = matched.as_str().ends_with([' ', '\t']);
        if rest.is_empty() || rest.starts_with(['\n', '\r']) || starts_with_key_assignment(rest, value_separated) {
            out.push_str(matched.as_str());
            cursor = end;
            continue;
        }
        if let Some((consumed, rendered)) = render_value(kind, rest) {
            out.push_str(matched.as_str());
            out.push_str(&rendered);
            cursor = end + consumed;
        } else {
            out.push_str(matched.as_str());
            cursor = end;
        }
    }
    out
}

fn render_standalone_token(input: &str) -> Option<(usize, String)> {
    if input.is_empty() || input.starts_with(['\r', '\n']) {
        return None;
    }
    if starts_with_key_assignment(input, true) {
        return None;
    }
    if let Some(style) = quote_style_at(input) {
        if let Some(len) = scan_quoted(input, style) {
            if let Some(inner) = quoted_inner(input, style, len)
                && inner.is_empty()
            {
                return None;
            }
        } else {
            let end = line_end(input);
            if let Some(inner) = input.get(style.opening().len()..end)
                && inner.is_empty()
            {
                return None;
            }
        }
        return render_quoted_value(ValueKind::Credential, input, style);
    }
    let mut token_end = 0;
    for (idx, ch) in input.char_indices() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '~' | '+' | '/' | '=' | ':' | '%' | '-') {
            token_end = idx + ch.len_utf8();
        } else {
            break;
        }
    }
    if token_end == 0 {
        return None;
    }
    let raw = &input[..token_end];
    if is_hashed_value(raw) {
        return Some((token_end, raw.to_owned()));
    }
    let core = raw.trim_end_matches(['.', ',', ';', ':', '!', '?', ')', ']', '}']);
    let tail = &raw[core.len()..];
    if !looks_like_bearer_token(core) {
        return None;
    }
    Some((token_end, format!("{}{tail}", hash_value(core))))
}

fn render_standalone_credential(candidate: &str, scheme: &str, spaces: &str, rest: &str) -> Option<(usize, String)> {
    let is_aws4 = scheme.get(..5).is_some_and(|prefix| prefix.eq_ignore_ascii_case("aws4-"));
    if is_aws4 || scheme.eq_ignore_ascii_case("aws") {
        let credential_like = if is_aws4 {
            if quote_style_at(rest).is_some() || rest.starts_with("h:") {
                true
            } else {
                let token_len = scan_simple_token(rest);
                let token = rest.get(..token_len).unwrap_or("");
                (token.contains('=') && !starts_with_key_assignment(rest, true)) || scan_auth_params(rest) > 0
            }
        } else {
            let token_len = scan_simple_token(rest);
            let token = rest.get(..token_len).unwrap_or("");
            let sigv2 = token.find(':').is_some_and(|colon| {
                colon > 0 && colon + 1 < token.len() && token[..colon].bytes().all(|byte| byte.is_ascii_alphanumeric())
            });
            quote_style_at(rest).is_some() || sigv2 || is_hashed_value(token)
        };
        if !credential_like {
            return None;
        }
        return redact_s3_authorization(candidate);
    }
    if scheme.eq_ignore_ascii_case("digest") {
        let credential_like = render_digest_params(rest).is_some() || quote_style_at(rest).is_some() || rest.starts_with("h:");
        if !credential_like {
            return None;
        }
        return render_scheme_value(scheme, spaces, candidate);
    }
    let (consumed, rendered) = render_standalone_token(rest)?;
    let prefix_len = scheme.len() + spaces.len();
    Some((prefix_len + consumed, format!("{scheme}{spaces}{rendered}")))
}

fn redact_standalone_credentials(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    while cursor < text.len() {
        let Some(caps) = STANDALONE_CREDENTIAL_PREFIX.captures(&text[cursor..]) else {
            out.push_str(&text[cursor..]);
            break;
        };
        let Some(matched) = caps.get(0) else {
            out.push_str(&text[cursor..]);
            break;
        };
        let Some(scheme_match) = caps.name("scheme") else {
            out.push_str(&text[cursor..]);
            break;
        };
        let Some(space_match) = caps.name("space") else {
            out.push_str(&text[cursor..]);
            break;
        };
        let start = cursor + matched.start();
        let end = cursor + matched.end();
        out.push_str(&text[cursor..start]);
        let candidate = &text[start..];
        let rest = &text[end..];
        if let Some((consumed, rendered)) =
            render_standalone_credential(candidate, scheme_match.as_str(), space_match.as_str(), rest)
        {
            out.push_str(&rendered);
            cursor = start + consumed;
        } else {
            out.push_str(matched.as_str());
            cursor = end;
        }
    }
    out
}

fn is_hash_fusion_boundary(ch: char) -> bool {
    ch.is_whitespace()
        || matches!(
            ch,
            ',' | ';' | ':' | '=' | '/' | ')' | ']' | '}' | '(' | '[' | '{' | '"' | '\'' | '&' | '#' | '<' | '>' | '\\'
        )
}

/// Replaces regex matches with hashes, absorbing immediately adjacent token
/// characters. A late JWT/IP pass must not leave `h:<hash>` fused with token
/// text that an earlier credential pass would treat differently on the next
/// idempotence call.
fn redact_regex_matches(text: &str, pattern: &Regex) -> String {
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    for matched in pattern.find_iter(text) {
        if matched.start() < cursor {
            continue;
        }
        let mut start = matched.start();
        if start > cursor {
            for (idx, ch) in text[cursor..start].char_indices().rev() {
                if is_hash_fusion_boundary(ch) {
                    break;
                }
                start = cursor + idx;
            }
        }
        out.push_str(&text[cursor..start]);
        let mut end = matched.end();
        let suffix = &text[end..];
        let run_len = fused_value_tail(ValueKind::Credential, suffix);
        if run_len > 0 && !suffix[..run_len].bytes().all(|byte| byte.is_ascii_punctuation()) {
            end += run_len;
        }
        out.push_str(&hash_value(&text[start..end]));
        cursor = end;
    }
    out.push_str(&text[cursor..]);
    out
}

pub(crate) fn redact_text(text: &str) -> String {
    // One left-to-right key pass handles URL, credential and field keys with
    // longest-match classification, so later passes cannot clobber key names
    // or schemes (`api-key: Bearer ...`) and each byte is scanned boundedly.
    let text = redact_key_fields(text);
    let text = redact_standalone_credentials(&text);
    let text = redact_regex_matches(&text, &JWT);
    let text = redact_regex_matches(&text, &IPV4);
    redact_regex_matches(&text, &IPV6)
}

/// Redacts customer provenance (`/home/acme/bundle/node1/rustfs.log`,
/// `support.zip!node1/rustfs.log`): the leaf name is diagnostic and kept, the
/// directory/archive prefix (which carries hostnames / org names) is hashed.
pub(crate) fn redact_provenance(provenance: &str) -> String {
    match provenance.rfind(['/', '!']) {
        Some(i) => format!("{}{}", hash_value(&provenance[..i]), &provenance[i..]),
        None => provenance.to_string(),
    }
}

/// Redacts a captured event in place: message + every field + provenance. Node
/// labels are hashed at ingestion time (see `Analyzer::observe`) so the whole
/// report — summary, timelines, samples — stays correlatable under one hash.
pub(crate) fn redact_event(event: &mut LogEvent) {
    event.message = redact_text(&event.message);
    for (name, value) in event.fields.iter_mut() {
        let sensitive = is_sensitive_field(name);
        redact_json_value(value, sensitive);
    }
    event.source.file = std::sync::Arc::from(redact_provenance(&event.source.file).as_str());
}

fn redact_json_value(value: &mut serde_json::Value, sensitive: bool) {
    if sensitive {
        let rendered = match &*value {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        *value = serde_json::Value::String(hash_value(&rendered));
        return;
    }
    match value {
        serde_json::Value::String(s) => {
            let redacted = redact_text(s);
            if redacted != *s {
                *s = redacted;
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                redact_json_value(item, false);
            }
        }
        serde_json::Value::Object(map) => {
            for (name, child) in map.iter_mut() {
                let sensitive = is_sensitive_field(name);
                redact_json_value(child, sensitive);
            }
        }
        _ => {}
    }
}

pub(crate) fn is_sensitive_field(name: &str) -> bool {
    SENSITIVE_FIELDS.iter().any(|field| canonical_key_eq(name, field))
}

/// Hashes a single value if `field` is sensitive, otherwise scrubs identifiers
/// out of it with [`redact_text`]. Used for evidence rendering.
pub(crate) fn redact_evidence_value(field: &str, value: &str) -> String {
    if is_sensitive_field(field) {
        hash_value(value)
    } else {
        redact_text(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashing_is_stable_and_prefixed() {
        let a = hash_value("media-bucket");
        let b = hash_value("media-bucket");
        assert_eq!(a, b);
        assert!(a.starts_with("h:"));
        assert_eq!(a.len(), 18);
        assert_ne!(a, hash_value("other-bucket"));
    }

    #[test]
    fn ipv4_addresses_are_hashed_in_text() {
        let out = redact_text("peer 10.0.0.12:9000 unreachable, retry 10.0.0.12:9000");
        assert!(!out.contains("10.0.0.12"));
        // Same address hashes identically both times.
        let h = hash_value("10.0.0.12:9000");
        assert_eq!(out.matches(&h).count(), 2);
    }

    #[test]
    fn ipv6_addresses_are_hashed_but_paths_and_clocks_are_not() {
        let out = redact_text("peer fe80::1 and 2001:db8::2:1 down");
        assert!(!out.contains("fe80::1"), "got {out}");
        assert!(!out.contains("2001:db8::2:1"), "got {out}");
        assert_eq!(redact_text("fe80::1").matches(&hash_value("fe80::1")).count(), 1);
        // Rust module paths and wall-clock times must survive untouched.
        assert_eq!(redact_text("target rustfs::server::http ok"), "target rustfs::server::http ok");
        assert_eq!(redact_text("finished at 12:34:56 today"), "finished at 12:34:56 today");
        // Bracketed IPv6 with port: the address is scrubbed.
        assert!(!redact_text("dial [2001:db8::1]:9000").contains("2001:db8"));
    }

    #[test]
    fn field_shaped_identifiers_in_message_text_are_hashed() {
        let out = redact_text("authenticate_request: signature mismatch access_key=AK123");
        assert!(!out.contains("AK123"), "got {out}");
        assert_eq!(
            out,
            format!("authenticate_request: signature mismatch access_key={}", hash_value("AK123"))
        );

        let out = redact_text("reduce_read_quorum_errs: not found, bucket: media, object: private/a.bin");
        assert!(!out.contains("media"), "got {out}");
        assert!(!out.contains("private/a.bin"), "got {out}");
        assert!(out.contains(&format!("bucket: {}", hash_value("media"))), "got {out}");
        assert!(out.contains(&format!("object: {}", hash_value("private/a.bin"))), "got {out}");

        // Quoted values hash their inner content, matching the structured-field hash.
        let out = redact_text(r#"lifecycle skip path="/rustfs/data/disk1""#);
        assert!(out.contains(&format!("path={}", hash_value("/rustfs/data/disk1"))), "got {out}");

        // A field-shaped IP hashes the whole value exactly like the structured field would.
        let out = redact_text("dial failed endpoint=10.0.0.12:9000");
        assert_eq!(out, format!("dial failed endpoint={}", hash_value("10.0.0.12:9000")));

        // peer / disk are now field-shaped too.
        assert!(!redact_text("marked offline peer=node-3.corp:9000").contains("node-3.corp"));
        assert!(!redact_text("io error disk=/data/rustfs/disk1").contains("/data/rustfs/disk1"));
    }

    #[test]
    fn provenance_keeps_the_leaf_and_hashes_the_prefix() {
        let out = redact_provenance("/home/acme-corp/bundle/prod-node-01/rustfs.log");
        assert!(out.ends_with("/rustfs.log"), "got {out}");
        assert!(!out.contains("acme-corp"), "got {out}");
        assert!(!out.contains("prod-node-01"), "got {out}");

        let out = redact_provenance("support.zip!node1/rustfs.log");
        assert!(out.ends_with("/rustfs.log"), "got {out}");
        assert!(!out.contains("node1"), "got {out}");

        // A bare filename has no sensitive prefix to hash.
        assert_eq!(redact_provenance("rustfs.log"), "rustfs.log");
    }

    #[test]
    fn redact_event_hashes_sensitive_fields_and_scrubs_the_rest() {
        use crate::model::{EventKind, SourceRef};
        use std::sync::Arc;
        let mut ev = LogEvent {
            timestamp: None,
            level: None,
            target: Some("rustfs::rpc::peer".to_string()),
            message: "dial fe80::9 failed".to_string(),
            fields: serde_json::Map::new(),
            source: SourceRef {
                file: Arc::from("acme-bundle/node1/rustfs.log"),
                line: 7,
            },
            node: Some(Arc::from("node1")),
            kind: EventKind::Json,
        };
        ev.fields.insert("bucket".into(), serde_json::Value::String("media".into()));
        ev.fields
            .insert("peer".into(), serde_json::Value::String("10.0.0.7:9000".into()));
        ev.fields
            .insert("client_ip".into(), serde_json::Value::String("203.0.113.9".into()));
        ev.fields.insert("line_number".into(), serde_json::Value::from(780));
        ev.fields
            .insert("reason".into(), serde_json::Value::String("faulty_disk".into()));

        redact_event(&mut ev);

        assert!(!ev.message.contains("fe80::9"));
        assert_eq!(ev.fields["bucket"], serde_json::Value::String(hash_value("media")));
        assert_eq!(ev.fields["peer"], serde_json::Value::String(hash_value("10.0.0.7:9000")));
        // Non-listed field with an embedded IP is still scrubbed via redact_text.
        assert!(!ev.fields["client_ip"].as_str().expect("str").contains("203.0.113.9"));
        // Structural fields keep their type/value.
        assert_eq!(ev.fields["line_number"], serde_json::Value::from(780));
        assert_eq!(ev.fields["reason"], serde_json::Value::String("faulty_disk".into()));
        // Provenance leaf kept, prefix hashed.
        assert!(ev.source.file.ends_with("/rustfs.log"));
        assert!(!ev.source.file.contains("node1"));
    }

    #[test]
    fn credential_fields_and_bearer_jwt_values_are_hashed() {
        for field in [
            "authorization",
            "token",
            "session_token",
            "session-token",
            "secret_key",
            "secret-key",
            "password",
            "client_secret",
            "client-secret",
        ] {
            assert!(is_sensitive_field(field), "{field} must be treated as sensitive");
            assert!(is_sensitive_field(&field.to_ascii_uppercase()), "{field} must match case-insensitively");
        }

        let out = redact_text("authorization: Bearer super-secret-token");
        assert!(!out.contains("super-secret-token"), "got {out}");
        assert!(out.contains(&format!("Bearer {}", hash_value("super-secret-token"))), "got {out}");

        let out = redact_text("Authorization: Basic dXNlcjpwYXNz");
        assert!(!out.contains("dXNlcjpwYXNz"), "got {out}");

        let out = redact_text("token=top-secret-value&password=hunter2#frag");
        assert!(!out.contains("top-secret-value"), "got {out}");
        assert!(!out.contains("hunter2"), "got {out}");
        assert!(out.contains(&format!("token={}", hash_value("top-secret-value"))), "got {out}");
        assert!(out.contains(&format!("password={}", hash_value("hunter2"))), "got {out}");
        assert!(out.ends_with("#frag"), "query delimiters must survive: {out}");

        let out = redact_text("calling with Bearer abc12345");
        assert!(!out.contains("abc12345"), "got {out}");
        assert!(out.contains(&hash_value("abc12345")), "got {out}");

        let out = redact_text(r#"standalone Bearer "super-secret-token""#);
        assert!(!out.contains("super-secret-token"), "got {out}");
        assert!(out.contains(&hash_value("super-secret-token")), "got {out}");

        assert_eq!(redact_text("invalid bearer token"), "invalid bearer token");
        assert_eq!(redact_text("missing Bearer header"), "missing Bearer header");

        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1c2VyIn0.signature-value";
        let out = redact_text(&format!("credential {jwt} presented"));
        assert!(!out.contains(jwt), "got {out}");
        assert!(out.contains(&hash_value(jwt)), "got {out}");
    }

    #[test]
    fn quoted_json_credentials_and_s3_authorization_are_redacted() {
        let bundle = r#"{"password": "hunter2", "authorization": "Basic dXNlcjpwYXNz", "note": "Bearer super-secret-token"}"#;
        let out = redact_text(bundle);
        assert!(!out.contains("hunter2"), "got {out}");
        assert!(!out.contains("dXNlcjpwYXNz"), "got {out}");
        assert!(!out.contains("super-secret-token"), "got {out}");
        assert!(out.contains(&hash_value("hunter2")), "got {out}");
        assert!(out.contains(&hash_value("Basic dXNlcjpwYXNz")), "got {out}");
        assert!(out.contains("\"password\""), "quoted key must survive: {out}");
        assert!(out.contains("\"authorization\""), "quoted key must survive: {out}");

        let sigv4 = redact_text(
            "Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE, SignedHeaders=host;x-amz-date, Signature=deadbeefcafe",
        );
        assert!(!sigv4.contains("AKIAIOSFODNN7EXAMPLE"), "got {sigv4}");
        assert!(!sigv4.contains("deadbeefcafe"), "got {sigv4}");
        assert!(sigv4.starts_with("Authorization: AWS4-HMAC-SHA256 h:"), "got {sigv4}");

        let sigv2 = redact_text("Authorization: AWS AKIAIOSFODNN7EXAMPLE:sigvalue");
        assert!(!sigv2.contains("AKIAIOSFODNN7EXAMPLE"), "got {sigv2}");
        assert!(!sigv2.contains("sigvalue"), "got {sigv2}");
        assert!(sigv2.starts_with("Authorization: AWS h:"), "got {sigv2}");

        let json_auth =
            redact_text(r#"{"authorization":"AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE, Signature=deadbeef"}"#);
        assert!(!json_auth.contains("AKIAIOSFODNN7EXAMPLE"), "got {json_auth}");
        assert!(!json_auth.contains("deadbeef"), "got {json_auth}");
    }

    #[test]
    fn credential_hashing_is_hyphen_aware_and_idempotent() {
        for name in ["secret-key", "session-token", "client-secret", "access-key"] {
            assert!(is_sensitive_field(name), "{name} must be treated as sensitive");
        }

        let out = redact_text("secret-key=foo");
        let once = hash_value("foo");
        assert_eq!(out, format!("secret-key={once}"), "got {out}");
        assert!(!out.contains(&hash_value(&once)), "hash must not be re-hashed: {out}");
        assert_eq!(redact_text(&out), out, "redaction must be idempotent");

        let out = redact_text("authorization: Bearer \"secret\".");
        assert_eq!(out, format!("authorization: Bearer {}.", hash_value("secret")));
    }

    #[test]
    fn redact_event_hashes_credential_fields() {
        use crate::model::{EventKind, SourceRef};
        use std::sync::Arc;
        let mut ev = LogEvent {
            timestamp: None,
            level: None,
            target: Some("rustfs::auth".to_string()),
            message: "request failed".to_string(),
            fields: serde_json::Map::new(),
            source: SourceRef {
                file: Arc::from("rustfs.log"),
                line: 1,
            },
            node: None,
            kind: EventKind::Json,
        };
        for (name, value) in [
            ("authorization", "Bearer secret-token"),
            ("session_token", "session-secret"),
            ("secret_key", "key-secret"),
            ("password", "pass-secret"),
            ("client_secret", "client-secret"),
            ("secret-key", "hyphen-secret"),
        ] {
            ev.fields.insert(name.into(), serde_json::Value::String(value.into()));
        }
        redact_event(&mut ev);
        for (name, value) in [
            ("authorization", "secret-token"),
            ("session_token", "session-secret"),
            ("secret_key", "key-secret"),
            ("password", "pass-secret"),
            ("client_secret", "client-secret"),
            ("secret-key", "hyphen-secret"),
        ] {
            let rendered = ev.fields[name].as_str().expect("hashed string");
            assert!(!rendered.contains(value), "{name} leaked {value}: {rendered}");
            assert!(rendered.starts_with("h:"), "{name} was not hashed: {rendered}");
        }
    }

    #[test]
    fn redact_event_recursively_redacts_nested_json() {
        use crate::model::{EventKind, SourceRef};
        use std::sync::Arc;
        let mut ev = LogEvent {
            timestamp: None,
            level: None,
            target: Some("rustfs::auth".to_string()),
            message: "request failed".to_string(),
            fields: serde_json::Map::new(),
            source: SourceRef {
                file: Arc::from("rustfs.log"),
                line: 1,
            },
            node: None,
            kind: EventKind::Json,
        };
        ev.fields.insert(
            "span".into(),
            serde_json::json!({
                "password": "nested-secret",
                "authorization": "Bearer nested-token",
                "nested": {"token": "deep-secret", "keep": "visible"},
                "items": [{"client_secret": "array-secret"}, "Bearer standalone-secret-token", 7]
            }),
        );
        redact_event(&mut ev);
        let span = ev.fields["span"].as_object().expect("nested object must remain an object");
        assert_eq!(span["password"], serde_json::Value::String(hash_value("nested-secret")));
        assert_eq!(span["authorization"], serde_json::Value::String(hash_value("Bearer nested-token")));
        let nested = span["nested"].as_object().expect("deep object must remain an object");
        assert_eq!(nested["token"], serde_json::Value::String(hash_value("deep-secret")));
        assert_eq!(nested["keep"], serde_json::Value::String("visible".into()));
        let items = span["items"].as_array().expect("array must remain an array");
        assert_eq!(items[0]["client_secret"], serde_json::Value::String(hash_value("array-secret")));
        let redacted = items[1].as_str().expect("string item must remain a string");
        assert!(!redacted.contains("standalone-secret-token"), "got {redacted}");
        assert_eq!(items[2], serde_json::json!(7));
        let rendered = serde_json::to_string(&ev.fields).expect("serialize redacted fields");
        for secret in [
            "nested-secret",
            "nested-token",
            "deep-secret",
            "array-secret",
            "standalone-secret-token",
        ] {
            assert!(!rendered.contains(secret), "nested redaction leaked {secret}: {rendered}");
        }
    }

    #[test]
    fn presigned_url_fields_are_hashed_whole() {
        let url = "https://bucket.example/obj?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20261221%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=deadbeefcafe#frag";
        for prefix in ["url", "endpoint", "resource"] {
            let out = redact_text(&format!("{prefix}={url} status=403"));
            assert!(!out.contains("AKIAIOSFODNN7EXAMPLE"), "{prefix} leaked credential: {out}");
            assert!(!out.contains("deadbeefcafe"), "{prefix} leaked signature: {out}");
            assert!(!out.contains("X-Amz-Credential"), "{prefix} leaked query param: {out}");
            assert!(!out.contains("frag"), "{prefix} leaked fragment: {out}");
            assert!(out.contains("status=403"), "{prefix} consumed trailing log field: {out}");
            assert_eq!(redact_text(&out), out, "{prefix} redaction must be idempotent");
        }
    }

    #[test]
    fn s3_authorization_variants_redact_only_auth_params() {
        for (input, expected_prefix) in [
            (
                r#"Authorization: AWS4-ECDSA-P256-SHA256 Credential="AKIAIOSFODNN7EXAMPLE/20261221/us-east-1/s3/aws4_request", SignedHeaders="host;x-amz-date", Signature="deadbeefcafe" err=retry status=403"#,
                "Authorization: AWS4-ECDSA-P256-SHA256 h:",
            ),
            (
                "Authorization: AWS4-HMAC-SHA256-PAYLOAD Credential=AKIAIOSFODNN7EXAMPLE/scope, SignedHeaders=host, Signature=deadbeefcafe err=retry",
                "Authorization: AWS4-HMAC-SHA256-PAYLOAD h:",
            ),
            (
                "Authorization: AWS4-HMAC-SHA256%20Credential=AKIAIOSFODNN7EXAMPLE%2Fscope%2CSignature%3Ddeadbeefcafe err=retry status=403",
                "Authorization: AWS4-HMAC-SHA256%20h:",
            ),
            (
                "Authorization: AWS AKIAIOSFODNN7EXAMPLE:sigvalue err=retry status=403",
                "Authorization: AWS h:",
            ),
        ] {
            let out = redact_text(input);
            assert!(!out.contains("AKIAIOSFODNN7EXAMPLE"), "leaked credential: {out}");
            assert!(!out.contains("deadbeefcafe"), "leaked signature: {out}");
            assert!(!out.contains("sigvalue"), "leaked sigv2 token: {out}");
            assert!(out.starts_with(expected_prefix), "unexpected scheme output: {out}");
            assert!(out.contains("err=retry"), "trailing log fields were swallowed: {out}");
            assert_eq!(redact_text(&out), out, "S3 redaction must be idempotent");
        }

        let multiline = "Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE\nstatus=403";
        let out = redact_text(multiline);
        assert!(!out.contains("AKIAIOSFODNN7EXAMPLE"), "leaked credential: {out}");
        assert!(out.contains("\nstatus=403"), "auth redaction crossed newline: {out}");
    }

    #[test]
    fn bearer_prose_stays_intact_and_requires_token_shape() {
        for prose in [
            "missing bearer authentication",
            "invalid bearer credentials",
            "bearer validation failed",
            "bearer expired.",
            "missing Bearer header",
        ] {
            assert_eq!(redact_text(prose), prose, "prose was corrupted: {prose}");
        }
        assert_eq!(redact_text("bearer\nabc12345"), "bearer\nabc12345");

        for token in ["abc12345", "AbCdEfGh", "super-secret-token", "opaque_token"] {
            let out = redact_text(&format!("calling with Bearer {token}"));
            assert!(!out.contains(token), "token leaked: {out}");
            assert!(out.contains(&hash_value(token)), "token not hashed: {out}");
        }
        let quoted = redact_text(r#"standalone Bearer "super-secret-token""#);
        assert!(quoted.contains(&hash_value("super-secret-token")), "got {quoted}");
        assert!(!quoted.contains("super-secret-token"), "got {quoted}");
    }

    #[test]
    fn escaped_quotes_single_quotes_and_structured_values_are_redacted() {
        let json_escaped = redact_text(r#"{"password": "pa\"ssword123"}"#);
        assert!(!json_escaped.contains("ssword123"), "got {json_escaped}");
        assert!(json_escaped.contains(&hash_value("pa\\\"ssword123")), "got {json_escaped}");
        assert_eq!(redact_text(&json_escaped), json_escaped);

        let escaped_map = redact_text(r#"\"password\":\"hunter2\""#);
        assert!(!escaped_map.contains("hunter2"), "got {escaped_map}");
        assert!(escaped_map.contains(&hash_value("hunter2")), "got {escaped_map}");
        assert_eq!(redact_text(&escaped_map), escaped_map);

        let single_map = redact_text("{'password': 'hunter2'}");
        assert!(!single_map.contains("hunter2"), "got {single_map}");
        assert!(single_map.contains(&hash_value("hunter2")), "got {single_map}");
        assert_eq!(redact_text(&single_map), single_map);

        let array_value = redact_text(r#"{"authorization": ["Bearer tok1", "Bearer tok2"]}"#);
        for secret in ["tok1", "tok2", "Bearer"] {
            assert!(!array_value.contains(secret), "array value leaked {secret}: {array_value}");
        }
        assert_eq!(redact_text(&array_value), array_value);
    }

    #[test]
    fn empty_field_values_do_not_consume_the_next_key() {
        let out = redact_text("password:\nsecret_key: \"secret\"");
        assert!(!out.contains("\"secret\""), "got {out}");
        assert!(out.contains(&format!("password:\nsecret_key: {}", hash_value("secret"))), "got {out}");
        assert_eq!(redact_text(&out), out);

        let out = redact_text("token= authorization: Basic dXNlcjpwYXNz");
        assert!(!out.contains("dXNlcjpwYXNz"), "got {out}");
        assert!(
            out.contains(&format!("token= authorization: Basic {}", hash_value("dXNlcjpwYXNz"))),
            "got {out}"
        );
        assert_eq!(redact_text(&out), out);

        let out = redact_text("password: token=secret");
        assert!(!out.contains("secret"), "got {out}");
        assert!(out.contains(&format!("token={}", hash_value("secret"))), "got {out}");
        assert_eq!(redact_text(&out), out);
    }

    #[test]
    fn s3_oauth_and_api_credential_keys_are_redacted() {
        for field in [
            "x_amz_security_token",
            "x-amz-security-token",
            "xAmzSecurityToken",
            "x_amz_credential",
            "x-amz-credential",
            "xAmzCredential",
            "x_amz_signature",
            "x-amz-signature",
            "xAmzSignature",
            "access_token",
            "accessToken",
            "refresh_token",
            "refreshToken",
            "id_token",
            "idToken",
            "auth_token",
            "authToken",
            "api_key",
            "apiKey",
            "x_api_key",
            "x-api-key",
            "xApiKey",
        ] {
            assert!(is_sensitive_field(field), "{field} must be treated as sensitive");
        }

        let query =
            "X-Amz-Security-Token=session-secret&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2Fscope&X-Amz-Signature=deadbeefcafe";
        let out = redact_text(query);
        for secret in ["session-secret", "AKIAIOSFODNN7EXAMPLE", "deadbeefcafe"] {
            assert!(!out.contains(secret), "query leaked {secret}: {out}");
        }
        assert_eq!(redact_text(&out), out);

        let headers = redact_text(r#"{"headers": {"x-amz-security-token": "session-secret", "x-api-key": "api-secret"}}"#);
        assert!(!headers.contains("session-secret"), "got {headers}");
        assert!(!headers.contains("api-secret"), "got {headers}");
        assert!(headers.contains(&hash_value("session-secret")), "got {headers}");
        assert!(headers.contains(&hash_value("api-secret")), "got {headers}");
        assert_eq!(redact_text(&headers), headers);

        let oauth = redact_text(
            r#"{"access_token":"access-secret","refresh_token":"refresh-secret","id_token":"id-secret","auth_token":"auth-secret"}"#,
        );
        for secret in ["access-secret", "refresh-secret", "id-secret", "auth-secret"] {
            assert!(!oauth.contains(secret), "oauth leaked {secret}: {oauth}");
        }
        assert_eq!(redact_text(&oauth), oauth);
    }

    #[test]
    fn review_regressions_cover_escaped_quotes_unquoted_urls_and_s3_auth() {
        // Escaped JSON quotes must not greedily consume the following field.
        let escaped = redact_text(r#"\"password\":\"hunter2\",\"status\":\"403\""#);
        assert!(!escaped.contains("hunter2"), "got {escaped}");
        assert!(escaped.contains(&hash_value("hunter2")), "got {escaped}");
        assert!(escaped.contains(r#"\"status\":\"403\""#), "following field was swallowed: {escaped}");
        assert_eq!(redact_text(&escaped), escaped);
        let single_escaped = redact_text(r#"\'password\':\'hunter2\'"#);
        assert!(!single_escaped.contains("hunter2"), "got {single_escaped}");
        assert!(single_escaped.contains(&hash_value("hunter2")), "got {single_escaped}");
        assert_eq!(redact_text(&single_escaped), single_escaped);

        // Unquoted values keep trailing `:`, interior `=`, bracketed chunks, and escaped `\u0026` queries.
        let colon = redact_text("access_key=AKIAIOSFODNN7EXAMPLE: signature mismatch");
        assert!(!colon.contains("AKIAIOSFODNN7EXAMPLE"), "got {colon}");
        assert_eq!(redact_text(&colon), colon);
        for (input, secret, expected_value) in [
            ("password=my=secret123", "secret123", "my=secret123"),
            ("password=abc[123]", "abc[123]", "abc[123]"),
        ] {
            let out = redact_text(input);
            assert!(!out.contains(secret), "leaked {secret}: {out}");
            assert!(out.contains(&hash_value(expected_value)), "got {out}");
            assert_eq!(redact_text(&out), out);
        }
        let escaped_amp = "url=https://bucket.example/obj?X-Amz-Credential=AKIAIOSFODNN7EXAMPLE\\u0026X-Amz-Signature=deadbeef";
        let out = redact_text(escaped_amp);
        assert!(!out.contains("AKIAIOSFODNN7EXAMPLE"), "got {out}");
        assert!(!out.contains("deadbeef"), "got {out}");
        assert_eq!(redact_text(&out), out);

        let bearer_colon = redact_text("Authorization: Bearer super-secret: expired");
        assert!(!bearer_colon.contains("super-secret"), "got {bearer_colon}");
        assert!(bearer_colon.contains("Bearer h:"), "scheme was lost: {bearer_colon}");
        assert_eq!(redact_text(&bearer_colon), bearer_colon);
        let bearer_eq = redact_text("Authorization: Bearer v1=secret");
        assert!(!bearer_eq.contains("v1=secret"), "got {bearer_eq}");
        assert!(bearer_eq.contains("Bearer h:"), "scheme was lost: {bearer_eq}");
        assert_eq!(redact_text(&bearer_eq), bearer_eq);
        let bearer_quoted_colon = redact_text(r#"authorization: Bearer "foo": bar"#);
        assert_eq!(redact_text(&bearer_quoted_colon), bearer_quoted_colon, "non-idempotent");

        // URL values include Base64 padding, semicolons, commas, parens, IPv6 brackets, and `uri` fields.
        let url = "https://bucket.example/obj?X-Amz-Signature=abc==&X-Amz-SignedHeaders=host;x-amz-date";
        let out = redact_text(&format!("url={url} status=403"));
        assert!(!out.contains("abc=="), "got {out}");
        assert!(!out.contains("x-amz-date"), "got {out}");
        assert!(out.contains("status=403"), "trailing field lost: {out}");
        assert_eq!(redact_text(&out), out);
        let complex_url = "https://[2001:db8::1]:9000/a,b)";
        let out = redact_text(&format!("url={complex_url}"));
        assert!(out.contains(&hash_value(complex_url)), "url was truncated: {out}");
        assert!(is_sensitive_field("uri"));
        let out = redact_text(r#"{"uri":"https://bucket.example/object"}"#);
        assert!(!out.contains("bucket.example"), "got {out}");
        assert!(!out.contains("object"), "got {out}");

        // S3 auth parameter lists include encoded semicolons/commas, escaped quotes, and non-whitelisted params,
        // while preserving trailing log fields and closing braces/query delimiters.
        for input in [
            "Authorization: AWS4-HMAC-SHA256%20Credential=AKIAIOSFODNN7EXAMPLE,SignedHeaders=host;x-amz-date%2CSignature=deadbeefcafe err=retry status=403",
            r#"Authorization: AWS4-HMAC-SHA256 Credential=\"AKIAIOSFODNN7EXAMPLE\", Signature=\"deadbeefcafe\" err=retry status=403"#,
            "Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE, Date=20261221T101500Z, Extra=1",
        ] {
            let out = redact_text(input);
            assert!(!out.contains("AKIAIOSFODNN7EXAMPLE"), "leaked credential: {out}");
            assert!(!out.contains("deadbeefcafe"), "leaked signature: {out}");
            assert!(!out.contains("20261221T101500Z"), "leaked Date param: {out}");
            assert!(!out.contains("Extra=1"), "leaked Extra param: {out}");
            assert_eq!(redact_text(&out), out, "idempotence for {input}");
        }
        let braced = redact_text("{authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE, Signature=deadbeefcafe}");
        assert!(!braced.contains("AKIAIOSFODNN7EXAMPLE"), "got {braced}");
        assert!(braced.ends_with('}'), "closing brace swallowed: {braced}");
        assert_eq!(redact_text(&braced), braced);
        let queried =
            redact_text("authorization=AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE, Signature=deadbeefcafe&status=403");
        assert!(!queried.contains("AKIAIOSFODNN7EXAMPLE"), "got {queried}");
        assert!(queried.ends_with("&status=403"), "status param swallowed: {queried}");
        assert_eq!(redact_text(&queried), queried);
        let queried_encoded =
            redact_text("authorization=AWS4-HMAC-SHA256%20Credential=AKIAIOSFODNN7EXAMPLE%2CSignature%3Ddeadbeefcafe&status=403");
        assert!(!queried_encoded.contains("AKIAIOSFODNN7EXAMPLE"), "got {queried_encoded}");
        assert!(queried_encoded.ends_with("&status=403"), "status param swallowed: {queried_encoded}");
        assert_eq!(redact_text(&queried_encoded), queried_encoded);

        // Empty values do not bridge into the next key or scheme; Debug Some wrappers and structured strings work.
        let bridged = redact_text(r#"token= "password": "hunter2""#);
        assert!(!bridged.contains("hunter2"), "got {bridged}");
        assert!(bridged.contains(&hash_value("hunter2")), "got {bridged}");
        assert_eq!(redact_text(&bridged), bridged);
        let bridged = redact_text("endpoint= authorization=Basic dXNlcjpwYXNz");
        assert!(!bridged.contains("dXNlcjpwYXNz"), "got {bridged}");
        assert!(bridged.contains(&hash_value("dXNlcjpwYXNz")), "got {bridged}");
        assert_eq!(redact_text(&bridged), bridged);
        let debug = redact_text(r#"access_key: Some("AKIAIOSFODNN7EXAMPLE")"#);
        assert!(!debug.contains("AKIAIOSFODNN7EXAMPLE"), "got {debug}");
        assert!(debug.contains("Some(h:"), "wrapper lost: {debug}");
        assert_eq!(redact_text(&debug), debug);
        let structured = redact_text(r#"{"password": ["a]b", "secret2"]}"#);
        assert!(!structured.contains("a]b"), "got {structured}");
        assert!(!structured.contains("secret2"), "got {structured}");
        assert_eq!(redact_text(&structured), structured);
        let bearer_escaped = redact_text(r#"standalone Bearer \"super-secret-token\""#);
        assert!(!bearer_escaped.contains("super-secret-token"), "got {bearer_escaped}");
        assert!(bearer_escaped.contains(&hash_value("super-secret-token")), "got {bearer_escaped}");
        assert_eq!(redact_text(&bearer_escaped), bearer_escaped);
        let bearer_percent = redact_text("Bearer abc%20secret");
        assert!(!bearer_percent.contains("abc%20secret"), "got {bearer_percent}");
        assert_eq!(redact_text(&bearer_percent), bearer_percent);

        let quoted_url = redact_text(r#"url="https://bucket.example/obj?x=1"&status=403"#);
        assert!(!quoted_url.contains("bucket.example"), "got {quoted_url}");
        assert!(quoted_url.ends_with("&status=403"), "trailing query lost: {quoted_url}");
        assert_eq!(redact_text(&quoted_url), quoted_url);
        assert_eq!(redact_text("authorization: Bearer "), "authorization: Bearer ");
        let unicode = redact_text("authorization: ééééé");
        assert!(!unicode.contains('é'), "got {unicode}");
        assert!(unicode.contains(&hash_value("ééééé")), "got {unicode}");
    }

    fn redact_idempotent(input: &str) -> String {
        let once = redact_text(input);
        assert_eq!(redact_text(&once), once, "redaction must be idempotent for {input:?}");
        once
    }

    #[test]
    fn prefixed_and_truncated_values_never_leak_plaintext() {
        let out = redact_idempotent("url=[2001:db8::1]:9000/private#frag");
        for secret in ["2001:db8", ":9000", "private", "frag"] {
            assert!(!out.contains(secret), "leaked {secret}: {out}");
        }
        assert!(out.contains(&hash_value("[2001:db8::1]:9000/private#frag")), "got {out}");

        let out = redact_idempotent("password=[abc]secret123");
        assert!(!out.contains("abc"), "got {out}");
        assert!(!out.contains("secret123"), "got {out}");
        assert!(out.contains(&hash_value("[abc]secret123")), "got {out}");

        for (input, secret) in [
            ("password=[secret123", "secret123"),
            ("password={secret123", "secret123"),
            (r#"password={"a": "secret123""#, "secret123"),
            (r#"password="secret123"#, "secret123"),
            ("password='secret123", "secret123"),
            (r#"password=\"secret123"#, "secret123"),
            (r#"password=abc\"secret123"#, "secret123"),
            (r#"url=abc\"secret123?sig=x"#, "secret123"),
        ] {
            let out = redact_idempotent(input);
            assert!(!out.contains(secret), "leaked {secret} for {input}: {out}");
        }
        assert_eq!(redact_text(r#"password="secret123"#), format!("password={}", hash_value("secret123")));
        let out = redact_idempotent(r#"password=abc\"secret123"#);
        assert!(out.contains(&hash_value(r#"abc\"secret123"#)), "got {out}");
        let out = redact_idempotent(r#"url=abc\"secret123?sig=x"#);
        assert!(out.contains(&hash_value(r#"abc\"secret123?sig=x"#)), "got {out}");

        for (input, scheme, secret) in [
            (r#"Bearer "secret"#, "Bearer ", "secret"),
            (r#"Authorization: Bearer "secret"#, "Authorization: Bearer ", "secret"),
            (r#"Authorization: Basic "dXNlcjpwYXNz"#, "Authorization: Basic ", "dXNlcjpwYXNz"),
        ] {
            let out = redact_idempotent(input);
            assert!(!out.contains(secret), "leaked {secret} for {input}: {out}");
            assert!(out.starts_with(scheme), "scheme lost for {input}: {out}");
        }
        assert_eq!(redact_text(r#"Bearer "secret"#), format!("Bearer {}", hash_value("secret")));

        // Unterminated quotes stop at newlines instead of swallowing later lines.
        let multiline = redact_idempotent("password=\"open\nsecret_key=\"other\"");
        assert!(!multiline.contains("open"), "got {multiline}");
        assert!(!multiline.contains("other"), "got {multiline}");
        assert!(multiline.contains(&format!("secret_key={}", hash_value("other"))), "got {multiline}");
        let status = redact_idempotent("password=\"secret123\nstatus=403");
        assert!(!status.contains("secret123"), "got {status}");
        assert!(status.contains("\nstatus=403"), "got {status}");
        let crlf = redact_idempotent("password=\"secret123\r\nstatus=403");
        assert!(!crlf.contains("secret123"), "got {crlf}");
        assert!(crlf.contains("\r\nstatus=403"), "got {crlf}");
        let structured = redact_idempotent("password=[my secret123\nstatus=403");
        assert!(!structured.contains("secret123"), "got {structured}");
        assert!(structured.contains("\nstatus=403"), "got {structured}");
        let bearer = redact_idempotent("Bearer \"secret\nstatus=403");
        assert!(!bearer.contains("secret"), "got {bearer}");
        assert!(bearer.contains("\nstatus=403"), "got {bearer}");
    }

    #[test]
    fn hashed_prefix_values_are_redacted_as_a_whole() {
        for (input, expected_hash_input, secret) in [
            ("password=h:0123456789abcdef-real-secret", "h:0123456789abcdef-real-secret", "real-secret"),
            ("password=h:0123456789abcdef:secret", "h:0123456789abcdef:secret", ":secret"),
            ("url=h:0123456789abcdef/private?sig=x", "h:0123456789abcdef/private?sig=x", "private"),
            (
                "Authorization: AWS4-HMAC-SHA256 h:0123456789abcdef-real-secret",
                "h:0123456789abcdef-real-secret",
                "real-secret",
            ),
            ("Authorization: AWS h:0123456789abcdef:sig", "h:0123456789abcdef:sig", ":sig"),
            ("Bearer h:0123456789abcdef-real-secret", "h:0123456789abcdef-real-secret", "real-secret"),
        ] {
            let out = redact_idempotent(input);
            assert!(!out.contains(secret), "leaked {secret} for {input}: {out}");
            assert!(out.contains(&hash_value(expected_hash_input)), "got {out}");
        }
        for input in [
            "password=h:0123456789abcdef",
            "url=h:0123456789abcdef",
            "Authorization: AWS4-HMAC-SHA256 h:0123456789abcdef",
            "Authorization: AWS h:0123456789abcdef",
            "Bearer h:0123456789abcdef",
        ] {
            assert_eq!(redact_text(input), input);
        }
        let punct = redact_idempotent("password=h:0123456789abcdef, status=403");
        assert!(punct.contains("status=403"), "got {punct}");
    }

    #[test]
    fn json_in_json_escaped_quotes_do_not_terminate_early() {
        let direct = redact_idempotent(r#""password":"pa\"ssword123""#);
        assert!(!direct.contains("ssword123"), "got {direct}");
        assert!(direct.contains(&hash_value(r#"pa\"ssword123"#)), "got {direct}");

        let nested = redact_idempotent(r#"\"password\":\"pa\\\"ssword123\",\"status\":\"403\""#);
        assert!(!nested.contains("ssword123"), "got {nested}");
        assert!(nested.contains(r#"\"status\":\"403\""#), "following field lost: {nested}");
        assert!(nested.contains("h:"), "got {nested}");

        let braced = redact_idempotent(r#"{\"password\":\"pa\\\"ssword123\",\"status\":\"403\"}"#);
        assert!(!braced.contains("ssword123"), "got {braced}");
        assert!(braced.contains(r#"\"status\":\"403\""#), "following field lost: {braced}");
        assert!(braced.ends_with('}'), "closing brace lost: {braced}");

        let bearer = redact_idempotent(r#"standalone Bearer "pa\"ssword123""#);
        assert!(!bearer.contains("ssword123"), "got {bearer}");
        assert!(bearer.contains(&hash_value(r#"pa\"ssword123"#)), "got {bearer}");

        let bearer_escaped = redact_idempotent(r#"standalone Bearer \"pa\\\"ssword123\""#);
        assert!(!bearer_escaped.contains("ssword123"), "got {bearer_escaped}");
        assert!(bearer_escaped.contains("Bearer h:"), "got {bearer_escaped}");

        let single = redact_idempotent(r#"\'password\':\'pa\\\'ssword123\'"#);
        assert!(!single.contains("ssword123"), "got {single}");

        let unquoted = redact_idempotent(r#"\"password\":hunter2\",\"status\":\"403\""#);
        assert!(!unquoted.contains("hunter2"), "got {unquoted}");
        assert!(unquoted.contains(&hash_value("hunter2")), "got {unquoted}");
        assert!(unquoted.contains(r#"\"status\":\"403\""#), "following field lost: {unquoted}");
    }

    #[test]
    fn s3_and_http_authorization_edges_preserve_structure() {
        let encoded_quote = redact_idempotent(
            r#"Authorization: AWS4-HMAC-SHA256%20Credential=AKIAIOSFODNN7EXAMPLE%2CSignature%3Ddeadbeefcafe" status=403"#,
        );
        assert!(!encoded_quote.contains("AKIAIOSFODNN7EXAMPLE"), "got {encoded_quote}");
        assert!(!encoded_quote.contains("deadbeefcafe"), "got {encoded_quote}");
        assert!(encoded_quote.contains('"'), "closing quote lost: {encoded_quote}");
        assert!(encoded_quote.contains("status=403"), "trailing field lost: {encoded_quote}");

        let escaped_json = redact_idempotent(
            r#"{\"authorization\":\"AWS4-HMAC-SHA256%20Credential=AKIAIOSFODNN7EXAMPLE%2CSignature%3Ddeadbeefcafe\",\"status\":\"403\"}"#,
        );
        assert!(!escaped_json.contains("AKIAIOSFODNN7EXAMPLE"), "got {escaped_json}");
        assert!(!escaped_json.contains("deadbeefcafe"), "got {escaped_json}");
        assert!(escaped_json.contains(r#"\"status\":\"403\""#), "JSON field lost: {escaped_json}");
        assert!(escaped_json.ends_with('}'), "closing brace lost: {escaped_json}");

        let encoded_trailing = redact_idempotent(
            "Authorization: AWS4-HMAC-SHA256%20Credential=AKIAIOSFODNN7EXAMPLE%2CSignature%3Ddeadbeefcafe, status=403, err=denied",
        );
        assert!(!encoded_trailing.contains("AKIAIOSFODNN7EXAMPLE"), "got {encoded_trailing}");
        assert!(!encoded_trailing.contains("deadbeefcafe"), "got {encoded_trailing}");
        assert!(encoded_trailing.contains("status=403"), "trailing field lost: {encoded_trailing}");
        assert!(encoded_trailing.contains("err=denied"), "trailing field lost: {encoded_trailing}");

        for input in [
            "Authorization: AWS4-HMAC-SHA256 Credential=, Signature=deadbeef",
            "Authorization: AWS4-HMAC-SHA256 Credential=, Signature=deadbeef status=403",
            "Authorization: AWS4-HMAC-SHA256 Credential=,Signature=",
        ] {
            let out = redact_idempotent(input);
            assert!(!out.contains("deadbeef"), "leaked signature for {input}: {out}");
            assert!(!out.contains("Signature="), "leaked parameter name for {input}: {out}");
            assert!(out.starts_with("Authorization: AWS4-HMAC-SHA256 h:"), "got {out}");
        }
        let empty_status = redact_idempotent("Authorization: AWS4-HMAC-SHA256 Credential=, Signature=deadbeef status=403");
        assert!(empty_status.contains("status=403"), "got {empty_status}");

        let comma_trailing = redact_idempotent(
            "Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE, Signature=deadbeefcafe, status=403, err=denied",
        );
        assert!(!comma_trailing.contains("AKIAIOSFODNN7EXAMPLE"), "got {comma_trailing}");
        assert!(!comma_trailing.contains("deadbeefcafe"), "got {comma_trailing}");
        assert!(
            comma_trailing.contains("status=403, err=denied"),
            "trailing fields lost: {comma_trailing}"
        );
        let comma_case = redact_idempotent(
            "Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE, Signature=deadbeefcafe, Err=denied",
        );
        assert!(comma_case.contains("Err=denied"), "trailing field lost: {comma_case}");
        let service_param = redact_idempotent(
            "Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE, Service=s3, Signature=deadbeefcafe",
        );
        assert!(!service_param.contains("AKIAIOSFODNN7EXAMPLE"), "got {service_param}");
        assert!(!service_param.contains("deadbeefcafe"), "got {service_param}");
        assert!(service_param.starts_with("Authorization: AWS4-HMAC-SHA256 h:"), "got {service_param}");
        let malformed_quote = redact_idempotent(r#"Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE"secret123"#);
        assert!(!malformed_quote.contains("AKIAIOSFODNN7EXAMPLE"), "got {malformed_quote}");
        assert!(!malformed_quote.contains("secret123"), "got {malformed_quote}");

        for input in [
            r#"Authorization: AWS "AKIAIOSFODNN7EXAMPLE:sigvalue" err=retry"#,
            r#"Authorization: AWS \"AKIAIOSFODNN7EXAMPLE:sigvalue\" err=retry"#,
        ] {
            let out = redact_idempotent(input);
            assert!(!out.contains("AKIAIOSFODNN7EXAMPLE"), "got {out}");
            assert!(!out.contains("sigvalue"), "got {out}");
            assert!(out.starts_with("Authorization: AWS h:"), "got {out}");
            assert!(out.contains("err=retry"), "trailing field lost: {out}");
        }
        let sigv2_open = redact_idempotent(r#"Authorization: AWS "AKIAIOSFODNN7EXAMPLE:sigvalue"#);
        assert!(!sigv2_open.contains("AKIAIOSFODNN7EXAMPLE"), "got {sigv2_open}");
        assert!(!sigv2_open.contains("sigvalue"), "got {sigv2_open}");

        for input in [
            "Authorization: ApiKey api-secret-123 err=retry",
            r#"Authorization: ApiKey "api-secret-123" err=retry"#,
        ] {
            let out = redact_idempotent(input);
            assert!(!out.contains("api-secret-123"), "got {out}");
            assert!(out.starts_with("Authorization: ApiKey h:"), "got {out}");
            assert!(out.contains("err=retry"), "trailing field lost: {out}");
        }

        for input in [
            r#"Authorization: Digest username="alice", realm="RustFS", nonce="abc", uri="/bucket/key", response="deadbeefcafe" status=403"#,
            r#"Authorization: Digest username="a,b", response="deadbeefcafe""#,
        ] {
            let out = redact_idempotent(input);
            assert!(!out.contains("deadbeefcafe"), "got {out}");
            assert!(!out.contains("alice"), "got {out}");
            assert!(!out.contains("/bucket/key"), "got {out}");
            assert!(out.starts_with("Authorization: Digest h:"), "got {out}");
            if input.contains("status=403") {
                assert!(out.contains("status=403"), "trailing field lost: {out}");
            }
        }
        let digest_trailing =
            redact_idempotent(r#"Authorization: Digest username="alice", response="deadbeefcafe", status=403, err=denied"#);
        assert!(!digest_trailing.contains("deadbeefcafe"), "got {digest_trailing}");
        assert!(digest_trailing.contains("status=403"), "got {digest_trailing}");
        assert!(digest_trailing.contains("err=denied"), "got {digest_trailing}");

        let custom = redact_idempotent("Authorization: CustomScheme secret-token status=403");
        assert!(!custom.contains("secret-token"), "got {custom}");
    }

    #[test]
    fn standalone_schemes_redact_tokens_and_preserve_prose() {
        for (input, scheme, secret) in [
            (r#"Basic "dXNlcjpwYXNz"#, "Basic ", "dXNlcjpwYXNz"),
            (r#"Basic "dXNlcjpwYXNz""#, "Basic ", "dXNlcjpwYXNz"),
            ("Basic dXNlcjpwYXNz", "Basic ", "dXNlcjpwYXNz"),
            ("ApiKey api-secret-123", "ApiKey ", "api-secret-123"),
            (r#"ApiKey "api-secret-123""#, "ApiKey ", "api-secret-123"),
            (r#"AWS "AKIAIOSFODNN7EXAMPLE:sigvalue" err=retry"#, "AWS ", "AKIAIOSFODNN7EXAMPLE"),
            ("AWS AKIAIOSFODNN7EXAMPLE:sigvalue", "AWS ", "AKIAIOSFODNN7EXAMPLE"),
            (
                "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE, Signature=deadbeefcafe status=403",
                "AWS4-HMAC-SHA256 ",
                "AKIAIOSFODNN7EXAMPLE",
            ),
            (
                r#"AWS4-HMAC-SHA256%20Credential=AKIAIOSFODNN7EXAMPLE%2CSignature%3Ddeadbeefcafe" status=403"#,
                "AWS4-HMAC-SHA256%20",
                "AKIAIOSFODNN7EXAMPLE",
            ),
            (
                r#"Digest username="alice", response="deadbeefcafe" status=403"#,
                "Digest ",
                "deadbeefcafe",
            ),
        ] {
            let out = redact_idempotent(input);
            assert!(!out.contains(secret), "leaked {secret} for {input}: {out}");
            assert!(out.starts_with(scheme), "scheme lost for {input}: {out}");
        }
        assert_eq!(redact_text(r#"Basic "dXNlcjpwYXNz"#), format!("Basic {}", hash_value("dXNlcjpwYXNz")));
        assert_eq!(redact_text(r#"Basic "dXNlcjpwYXNz""#), format!("Basic {}", hash_value("dXNlcjpwYXNz")));
        assert_eq!(
            redact_text("AWS AKIAIOSFODNN7EXAMPLE:sigvalue"),
            format!("AWS {}", hash_value("AKIAIOSFODNN7EXAMPLE:sigvalue"))
        );
        let aws_quoted = redact_idempotent(r#"AWS "AKIAIOSFODNN7EXAMPLE:sigvalue" err=retry"#);
        assert!(aws_quoted.contains("err=retry"), "trailing field lost: {aws_quoted}");
        let digest = redact_idempotent(r#"Digest username="alice", response="deadbeefcafe" status=403"#);
        assert!(!digest.contains("alice"), "got {digest}");
        assert!(digest.contains("status=403"), "trailing field lost: {digest}");

        for prose in [
            "basic authentication failed",
            "basic auth",
            "digest algorithm computed",
            "AWS region us-east-1",
            "Using AWS S3 storage",
            "apiKey missing",
        ] {
            assert_eq!(redact_text(prose), prose, "prose was corrupted");
        }
        let field_ip = redact_idempotent("status=10.0.0.1");
        assert!(field_ip.starts_with("status=h:"), "structural field name lost: {field_ip}");
        let fused = redact_idempotent("Digest 2::_:*XZ+a");
        assert!(fused.starts_with("Digest h:"), "got {fused}");
        assert!(!fused.contains("_:*"), "got {fused}");
    }

    #[test]
    fn single_key_pass_avoids_clobbering_and_unbounded_rescans() {
        for (input, expected) in [
            (
                "api-key: Bearer foo-secret-123",
                format!("api-key: Bearer {}", hash_value("foo-secret-123")),
            ),
            (
                "x-api-key: Basic dXNlcjpwYXNz",
                format!("x-api-key: Basic {}", hash_value("dXNlcjpwYXNz")),
            ),
            (
                "secret-key: Bearer foo-secret-123",
                format!("secret-key: Bearer {}", hash_value("foo-secret-123")),
            ),
        ] {
            let out = redact_idempotent(input);
            assert_eq!(out, expected);
            assert!(!out.contains(&hash_value(&hash_value("foo-secret-123"))), "double hashed: {out}");
        }

        let bearer_colon = redact_idempotent(r#"Bearer "foo":bar"#);
        assert!(!bearer_colon.contains("foo"), "got {bearer_colon}");
        assert!(!bearer_colon.contains("bar"), "got {bearer_colon}");
        let auth_bearer_colon = redact_idempotent(r#"authorization: Bearer "foo":bar"#);
        assert!(!auth_bearer_colon.contains("foo"), "got {auth_bearer_colon}");
        assert!(!auth_bearer_colon.contains("bar"), "got {auth_bearer_colon}");

        let repeated_bracket = "key=[ ".repeat(500);
        let out = redact_idempotent(&repeated_bracket);
        assert_eq!(out.matches("key=").count(), 1, "scanner did not consume unclosed value at once: {out}");
        assert!(out.len() < 64, "unclosed bracket input was not consumed as one value: {out}");

        let repeated_some = "key=Some( ".repeat(500);
        let out = redact_idempotent(&repeated_some);
        assert_eq!(out.matches("key=").count(), 1, "scanner did not consume unclosed wrapper at once: {out}");
        assert!(out.len() < 64, "unclosed Some input was not consumed as one value: {out}");

        for (input, secret) in [
            (r#"access_key: Some(Secret("AKIAIOSFODNN7EXAMPLE"))"#, "AKIAIOSFODNN7EXAMPLE"),
            (r#"access_key: Some(Secret(\"AKIAIOSFODNN7EXAMPLE\"))"#, "AKIAIOSFODNN7EXAMPLE"),
            (r#"password: Some(Some("nested-secret"))"#, "nested-secret"),
            (r#"password: Some(Secret("a b secret"))"#, "secret"),
            (r#"password: Some("secret"#, "secret"),
        ] {
            let out = redact_idempotent(input);
            assert!(!out.contains(secret), "leaked {secret} for {input}: {out}");
        }
        let nested_some = redact_idempotent(r#"access_key: Some(Secret("AKIAIOSFODNN7EXAMPLE"))"#);
        assert!(nested_some.contains("Some(h:"), "wrapper lost: {nested_some}");

        for unchanged in [
            "token= status=403",
            "token= status=403, err=denied",
            "password: err=bad level=info",
        ] {
            assert_eq!(redact_text(unchanged), unchanged);
            assert_eq!(redact_text(unchanged), redact_text(&redact_text(unchanged)));
        }
        let bridged = redact_idempotent("token= status=403 password=secret");
        assert!(bridged.contains("status=403"), "non-sensitive field lost: {bridged}");
        assert!(!bridged.contains("password=secret"), "got {bridged}");
        assert!(bridged.contains(&format!("password={}", hash_value("secret"))), "got {bridged}");

        for field in ["filePath", "remoteAddr", "file_path", "remote_addr", "FILE-PATH"] {
            assert!(is_sensitive_field(field), "{field} must be recognized as sensitive");
        }
        let camel = redact_idempotent("filePath=/var/secret remoteAddr=10.0.0.5:9000");
        assert!(!camel.contains("/var/secret"), "got {camel}");
        assert!(!camel.contains("10.0.0.5"), "got {camel}");

        use crate::model::{EventKind, SourceRef};
        use std::sync::Arc;
        let mut ev = LogEvent {
            timestamp: None,
            level: None,
            target: Some("rustfs::auth".to_string()),
            message: "request failed".to_string(),
            fields: serde_json::Map::new(),
            source: SourceRef {
                file: Arc::from("rustfs.log"),
                line: 1,
            },
            node: None,
            kind: EventKind::Json,
        };
        ev.fields
            .insert("filePath".into(), serde_json::Value::String("/var/secret".into()));
        ev.fields
            .insert("remoteAddr".into(), serde_json::Value::String("10.0.0.5:9000".into()));
        ev.fields
            .insert("meta".into(), serde_json::json!({"filePath": "/nested/secret", "remoteAddr": "10.0.0.6"}));
        redact_event(&mut ev);
        let rendered = serde_json::to_string(&ev.fields).expect("serialize redacted fields");
        for secret in ["/var/secret", "10.0.0.5", "/nested/secret", "10.0.0.6"] {
            assert!(!rendered.contains(secret), "leaked {secret}: {rendered}");
        }
        assert_eq!(ev.fields["filePath"], serde_json::Value::String(hash_value("/var/secret")));
        assert_eq!(ev.fields["remoteAddr"], serde_json::Value::String(hash_value("10.0.0.5:9000")));
        assert_eq!(ev.fields["meta"]["filePath"], serde_json::Value::String(hash_value("/nested/secret")));
    }

    #[test]
    fn empty_value_bridging_does_not_trust_arbitrary_field_prefixes() {
        for (input, value, secret, trailing) in [
            ("api_key=code:sk_live_987654321", "code:sk_live_987654321", "sk_live_987654321", None),
            (
                "api_key= code:sk_live_987654321 status=403",
                "code:sk_live_987654321",
                "sk_live_987654321",
                Some("status=403"),
            ),
            (
                "token=id=my-opaque-secret-token",
                "id=my-opaque-secret-token",
                "my-opaque-secret-token",
                None,
            ),
            (
                "token= id=my-opaque-secret-token",
                "id=my-opaque-secret-token",
                "my-opaque-secret-token",
                None,
            ),
            ("password: op:hunter2", "op:hunter2", "hunter2", None),
            ("password: op: hunter2", "op: hunter2", "hunter2", None),
            (
                "api_key=code:sk_live_987654321 trailing-secret",
                "code:sk_live_987654321 trailing-secret",
                "trailing-secret",
                None,
            ),
            (
                "authorization: id:secret-token-123 status=403 err=denied",
                "id:secret-token-123",
                "secret-token-123",
                Some("status=403 err=denied"),
            ),
            ("endpoint=service:9000/private/key", "service:9000/private/key", "9000/private/key", None),
            ("host=service:9000", "service:9000", "service:9000", None),
            ("token= code=sk_live_987654321", "code=sk_live_987654321", "sk_live_987654321", None),
            ("password: service=9000/private", "service=9000/private", "9000/private", None),
            ("token= status=hunter2", "status=hunter2", "hunter2", None),
            ("token= status=SECRET", "status=SECRET", "SECRET", None),
            ("password: msg=top-secret-token", "msg=top-secret-token", "top-secret-token", None),
        ] {
            let out = redact_idempotent(input);
            assert!(!out.contains(secret), "leaked {secret} for {input}: {out}");
            assert!(out.contains(&hash_value(value)), "expected hashed value {value} for {input}: {out}");
            if let Some(trailing) = trailing {
                assert!(out.contains(trailing), "trailing field {trailing} lost for {input}: {out}");
            }
        }

        for unchanged in [
            "token= status=403",
            "password: err=bad level=info",
            "token= status=403, err=denied",
        ] {
            assert_eq!(redact_idempotent(unchanged), unchanged, "safe bridging regressed");
        }
        let bridged = redact_idempotent("token= status=403 password=secret-value");
        assert!(bridged.contains("status=403"), "got {bridged}");
        assert!(bridged.contains(&format!("password={}", hash_value("secret-value"))), "got {bridged}");
        assert!(!bridged.contains("secret-value"), "got {bridged}");
    }

    #[test]
    fn encoded_sigv4_quoted_and_escaped_values_are_redacted_without_leaks() {
        for (input, trailing) in [
            (
                r#"Authorization: AWS4-HMAC-SHA256%20Credential="AKIAIOSFODNN7EXAMPLE",Signature="deadbeef""#,
                None,
            ),
            (
                r#"Authorization: AWS4-HMAC-SHA256%20Credential=\"AKIAIOSFODNN7EXAMPLE\",Signature=\"deadbeef\""#,
                None,
            ),
            (
                r#"Authorization: AWS4-HMAC-SHA256%20Credential="AKIAIOSFODNN7EXAMPLE",Signature="deadbeef" status=403"#,
                Some("status=403"),
            ),
            (
                r#"Authorization: AWS4-HMAC-SHA256%20Credential="AKIAIOSFODNN7EXAMPLE" Signature="deadbeef" status=403"#,
                Some("status=403"),
            ),
            (
                r#"Authorization: AWS4-HMAC-SHA256%20Credential=\"AKIAIOSFODNN7EXAMPLE\",Signature=\"deadbeef\" err=retry status=403"#,
                Some("err=retry status=403"),
            ),
            (
                r#"AWS4-HMAC-SHA256%20Credential="AKIAIOSFODNN7EXAMPLE",Signature="deadbeef" status=403"#,
                Some("status=403"),
            ),
            (r#"AWS4-HMAC-SHA256%20Credential=\"AKIAIOSFODNN7EXAMPLE\",Signature=\"deadbeef\""#, None),
            (
                r#"{authorization: AWS4-HMAC-SHA256%20Credential="AKIAIOSFODNN7EXAMPLE",Signature="deadbeef"} status=403"#,
                Some("} status=403"),
            ),
        ] {
            let out = redact_idempotent(input);
            for secret in ["AKIAIOSFODNN7EXAMPLE", "deadbeef"] {
                assert!(!out.contains(secret), "leaked {secret} for {input}: {out}");
            }
            assert!(out.contains("h:"), "no hash rendered for {input}: {out}");
            if let Some(trailing) = trailing {
                assert!(out.contains(trailing), "trailing delimiter/field {trailing} lost for {input}: {out}");
            }
        }

        for (input, trailing) in [
            (
                "Authorization: AWS4-HMAC-SHA256%20Credential=AKIAIOSFODNN7EXAMPLE%2CSignature%3Ddeadbeefcafe, status=403, err=denied",
                ", status=403, err=denied",
            ),
            (
                r#"Authorization: AWS4-HMAC-SHA256%20Credential=AKIAIOSFODNN7EXAMPLE%2CSignature%3Ddeadbeefcafe\" err=retry"#,
                r#"\" err=retry"#,
            ),
            (
                r#"payload=AWS4-HMAC-SHA256%20Credential=AKIAIOSFODNN7EXAMPLE%2CSignature%3Ddeadbeefcafe\" err=retry"#,
                r#"\" err=retry"#,
            ),
            (
                r#"{"authorization":"AWS4-HMAC-SHA256%20Credential=AKIAIOSFODNN7EXAMPLE%2CSignature%3Ddeadbeefcafe","status":"403"}"#,
                "\"status\":\"403\"}",
            ),
        ] {
            let out = redact_idempotent(input);
            assert!(!out.contains("AKIAIOSFODNN7EXAMPLE"), "leaked credential for {input}: {out}");
            assert!(!out.contains("deadbeefcafe"), "leaked signature for {input}: {out}");
            assert!(out.contains(trailing), "JSON delimiter/field {trailing} lost for {input}: {out}");
        }
    }

    #[test]
    fn standalone_scheme_scanners_stay_linear_on_repeated_inputs() {
        for repeated in [
            "aws4-x , ",
            "aws4-x ( ",
            "aws4-x [ ",
            "aws4-x { ",
            "digest ( ",
            "digest [ ",
            "digest { ",
        ] {
            let input = repeated.repeat(20_000);
            let out = redact_text(&input);
            assert_eq!(out, input, "unexpected rewrite for {repeated:?}");
            assert_eq!(redact_text(&out), out, "not idempotent for {repeated:?}");
        }
    }

    #[test]
    fn authorization_fallbacks_preserve_trailing_fields_and_delimiters() {
        let out = redact_idempotent("authorization=raw-token-123 status=403 err=denied");
        assert!(!out.contains("raw-token-123"), "got {out}");
        assert!(out.contains(&format!("authorization={}", hash_value("raw-token-123"))), "got {out}");
        assert!(out.ends_with(" status=403 err=denied"), "trailing fields lost: {out}");

        let out = redact_idempotent("authorization=raw-token-123 } status=403");
        assert!(!out.contains("raw-token-123"), "got {out}");
        assert!(out.ends_with(" } status=403"), "closing delimiter lost: {out}");

        let out = redact_idempotent("authorization=raw-token-123 status=hunter2");
        assert!(!out.contains("raw-token-123"), "got {out}");
        assert!(!out.contains("hunter2"), "secret-bearing field value leaked: {out}");

        let out = redact_idempotent("authorization=raw-token-123 token=secret-token-456 status=403");
        assert!(!out.contains("raw-token-123"), "got {out}");
        assert!(!out.contains("secret-token-456"), "got {out}");
        assert!(out.contains(&format!("token={}", hash_value("secret-token-456"))), "got {out}");
        assert!(out.ends_with(" status=403"), "trailing field lost: {out}");

        let custom = redact_idempotent("Authorization: CustomScheme secret-token status=403");
        assert!(!custom.contains("secret-token"), "got {custom}");
        assert!(custom.ends_with(" status=403"), "trailing field lost: {custom}");

        for unchanged in [
            "authorization: Bearer , status=403",
            "{authorization: Bearer } status=403",
            "Authorization: Digest , status=403",
            "authorization: Bearer , err=denied",
            "Authorization: Digest } status=403",
        ] {
            assert_eq!(redact_idempotent(unchanged), unchanged, "empty-scheme delimiter rewrite corrupted input");
        }
    }

    #[test]
    fn standalone_aws4_and_digest_need_valid_scheme_context() {
        for unchanged in [
            "using aws4-hmac-sha256 signing\nstatus=200",
            "using aws4-hmac-sha256 signing status=200",
            "aws4-hmac-sha256 signing",
            "sha256 digest status=403",
            "sha256 digest status=\"403\"",
            "using digest err=bad level=info",
            "sha256 digest status=403 err=denied",
        ] {
            assert_eq!(redact_idempotent(unchanged), unchanged, "prose or structural fields corrupted");
        }

        let same_line =
            redact_idempotent("using aws4-hmac-sha256 Credential=AKIAIOSFODNN7EXAMPLE, Signature=deadbeef status=200");
        assert!(!same_line.contains("AKIAIOSFODNN7EXAMPLE"), "got {same_line}");
        assert!(!same_line.contains("deadbeef"), "got {same_line}");
        assert!(same_line.contains("status=200"), "structural field lost: {same_line}");

        let digest = redact_idempotent("sha256 digest username=\"alice\", response=\"deadbeefcafe\" status=403");
        assert!(!digest.contains("alice"), "got {digest}");
        assert!(!digest.contains("deadbeefcafe"), "got {digest}");
        assert!(digest.contains("status=403"), "structural field lost: {digest}");
    }
}
