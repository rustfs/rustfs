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
    "remotehost",
    "endpoint",
    "peer",
    "ip",
    "path",
    "file_path",
    "disk",
    "drive",
    "volume",
    "volumes",
    "url",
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

/// URL-valued fields consume query `&`, `#`, and `=` characters as part of one
/// value so presigned URLs are hashed whole rather than leaking query params.
static URL_FIELD_IN_TEXT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r##"(?i)\b(?P<key>url|endpoint|resource|uri)(?P<keyquote>\\["']|["'])?(?P<sep>[ \t]*[:=][ \t]*)(?:(?P<structured>\[(?:[^\[\]\\\r\n]|\\.|\[(?:[^\[\]\\\r\n]|\\.)*\])*\]|\{(?:[^{}\\\r\n]|\\.|\{(?:[^{}\\\r\n]|\\.)*\})*\})|(?P<quoted>\\"(?:\\.|[^"\\\r\n])*\\"|"(?:\\.|[^"\\\r\n])*"|'(?:\\.|[^'\\\r\n])*')|(?P<unquoted>[^\s,;)\]}"':=\[\{]+(?:[:=]+[^\s,;)\]}"':=\[\{]+)*)(?P<delim>[\s,;)\]}"']|$))"##,
    )
    .expect("static regex")
});

/// The same identifiers when they are embedded in message text rather than
/// structured fields: `access_key=AK123`, `bucket: media, object: a/b.bin`,
/// `path="/rustfs/data"`. The value ends at whitespace, `&`, `#`, or a
/// list/close delimiter unless quoted. Keep the alternation in sync with
/// [`SENSITIVE_FIELDS`].
static FIELD_IN_TEXT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r##"(?i)\b(?P<key>bucket|object|key|prefix|access[_-]?key|host|remote_addr|remotehost|endpoint|peer|ip|path|file_path|disk|drive|volume|volumes|url|node|user|username|resource)(?P<keyquote>\\["']|["'])?(?P<sep>[ \t]*[:=][ \t]*)(?:(?P<structured>\[(?:[^\[\]\\\r\n]|\\.|\[(?:[^\[\]\\\r\n]|\\.)*\])*\]|\{(?:[^{}\\\r\n]|\\.|\{(?:[^{}\\\r\n]|\\.)*\})*\})|(?P<quoted>\\"(?:\\.|[^"\\\r\n])*\\"|"(?:\\.|[^"\\\r\n])*"|'(?:\\.|[^'\\\r\n])*')|(?P<unquoted>[^\s,;)\]}"'&#:=\[\{]+(?::+[^\s,;)\]}"'&#:=\[\{]+)*)(?P<delim>[\s,;)\]}"'&#]|$))"##,
    )
    .expect("static regex")
});

/// Credential-bearing fields, including optional auth schemes, escaped or
/// quoted JSON keys/values, structured array/object values, and query-string
/// delimiters. Only the credential value is hashed; the scheme and delimiters
/// remain readable.
static CREDENTIAL_FIELD_IN_TEXT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r##"(?i)\b(?P<key>authorization|x[_-]?amz[_-]?(?:security[_-]?token|credential|signature)|x[_-]?api[_-]?key|api[_-]?key|(?:access|refresh|id|auth|session|security)[_-]?token|token|secret[_-]?key|password|client[_-]?secret)(?P<keyquote>\\["']|["'])?(?P<sep>[ \t]*[:=][ \t]*)(?:(?P<scheme>(?:bearer|basic|token|aws4-[a-z0-9-]+|aws)[ \t]+|aws4-[a-z0-9-]+%20))?(?:(?P<structured>\[(?:[^\[\]\\\r\n]|\\.|\[(?:[^\[\]\\\r\n]|\\.)*\])*\]|\{(?:[^{}\\\r\n]|\\.|\{(?:[^{}\\\r\n]|\\.)*\})*\})|(?P<quoted>\\"(?:\\.|[^"\\\r\n])*\\"|"(?:\\.|[^"\\\r\n])*"|'(?:\\.|[^'\\\r\n])*'|\\'(?:\\.|[^'\\\r\n])*\\')|(?P<unquoted>[^\s,;)\]}"'&#:=\[\{]+(?::+[^\s,;)\]}"'&#:=\[\{]+)*(?:=+)?)(?P<delim>[\s,;)\]}"'&#]|$))"##,
    )
    .expect("static regex")
});

/// S3 SigV4/SigV2 `Authorization` headers carry credentials after the scheme;
/// hash only the known S3 auth parameter list so trailing unrelated log fields
/// (`err=... status=403`) survive and newlines are never crossed. Supports
/// AWS4-HMAC/ECDSA variants, payload variants, URL-encoded values, quoted
/// parameter values, and SigV2 `AWS <credential>`.
static S3_AUTH_FIELD_IN_TEXT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r##"(?i)\b(?P<key>authorization)(?P<keyquote>\\["']|["'])?(?P<sep>[ \t]*[:=][ \t]*)(?:(?P<v4>aws4-[a-z0-9-]+)(?P<sp>[ \t]+)(?P<params>(?:(?:credential|signedheaders|signature)=(?:"(?:\\.|[^"\\\r\n])*"|'(?:\\.|[^'\\\r\n])*'|[^\s,"']+))(?:(?:[ \t]*,[ \t]*|[ \t]+)(?:(?:credential|signedheaders|signature)=(?:"(?:\\.|[^"\\\r\n])*"|'(?:\\.|[^'\\\r\n])*'|[^\s,"']+)))*)|(?P<v4enc>aws4-[a-z0-9-]+)(?P<enc>%20)(?P<encparams>[^\s,;"']+)|(?P<v2>aws)(?P<v2sp>[ \t]+)(?P<v2params>[^\s,;"']+))"##,
    )
    .expect("static regex")
});

/// Standalone `Bearer <token>` values outside a recognized credential field.
/// Quoted tokens are always redacted. Unquoted tokens stay on the same line
/// and must look token-like (digit, symbol, or mixed case), so ordinary prose
/// such as `invalid bearer token` and `missing bearer authentication` stays intact.
static BEARER_TOKEN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r##"(?i)\b(?P<scheme>bearer)(?P<space>[ \t]+)(?:(?P<quoted>"(?:\\.|[^"\\\r\n])*"|'(?:\\.|[^'\\\r\n])*')|(?P<unquoted>[A-Za-z0-9._~+/=:-]+))"##,
    )
    .expect("static regex")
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

/// Strip matching outer quotes, including JSON-escaped quotes (`\"...\"`),
/// from a captured value before hashing its inner content.
fn strip_redaction_quotes(value: &str) -> &str {
    for (open, close) in [("\\\"", "\\\""), ("\\'", "\\'"), ("\"", "\""), ("'", "'")] {
        if let Some(inner) = value.strip_prefix(open).and_then(|rest| rest.strip_suffix(close)) {
            return inner;
        }
    }
    value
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
        .any(|byte| matches!(byte, b'_' | b'~' | b'+' | b'/' | b'=' | b'-' | b'.' | b':'));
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

fn replace_field_value(caps: &regex::Captures<'_>) -> String {
    let raw = caps
        .name("structured")
        .or_else(|| caps.name("quoted"))
        .or_else(|| caps.name("unquoted"))
        .map_or("", |matched| matched.as_str());
    let value = strip_redaction_quotes(raw);
    if is_hashed_value(value) {
        return caps[0].to_string();
    }
    let key = caps.name("key").map_or("", |matched| matched.as_str());
    let keyquote = caps.name("keyquote").map_or("", |matched| matched.as_str());
    let sep = caps.name("sep").map_or("", |matched| matched.as_str());
    let delim = caps.name("delim").map_or("", |matched| matched.as_str());
    format!("{key}{keyquote}{sep}{}{delim}", hash_value(value))
}

pub(crate) fn redact_text(text: &str) -> String {
    // S3 SigV4/SigV2 Authorization headers carry credentials after the scheme;
    // redact only the known auth parameter list before the generic passes.
    let text = S3_AUTH_FIELD_IN_TEXT.replace_all(text, |caps: &regex::Captures<'_>| {
        let (scheme, between, params) = if let Some(v4) = caps.name("v4") {
            (
                v4.as_str(),
                caps.name("sp").map_or("", |matched| matched.as_str()),
                caps.name("params").map_or("", |matched| matched.as_str()),
            )
        } else if let Some(v4enc) = caps.name("v4enc") {
            (
                v4enc.as_str(),
                caps.name("enc").map_or("", |matched| matched.as_str()),
                caps.name("encparams").map_or("", |matched| matched.as_str()),
            )
        } else {
            (
                caps.name("v2").map_or("", |matched| matched.as_str()),
                caps.name("v2sp").map_or("", |matched| matched.as_str()),
                caps.name("v2params").map_or("", |matched| matched.as_str()),
            )
        };
        if is_hashed_value(params) {
            return caps[0].to_string();
        }
        let key = caps.name("key").map_or("", |matched| matched.as_str());
        let keyquote = caps.name("keyquote").map_or("", |matched| matched.as_str());
        let sep = caps.name("sep").map_or("", |matched| matched.as_str());
        format!("{key}{keyquote}{sep}{scheme}{between}{}", hash_value(params))
    });
    // URL-valued fields must keep &, #, and = inside one value so presigned
    // query parameters cannot leak past the first delimiter.
    let text = URL_FIELD_IN_TEXT.replace_all(&text, |caps: &regex::Captures<'_>| replace_field_value(caps));
    // Credential-shaped fields next so `authorization: Bearer <token>` keeps
    // its scheme and hashes the whole token exactly once.
    let text = CREDENTIAL_FIELD_IN_TEXT.replace_all(&text, |caps: &regex::Captures<'_>| {
        let raw = caps
            .name("structured")
            .or_else(|| caps.name("quoted"))
            .or_else(|| caps.name("unquoted"))
            .map_or("", |matched| matched.as_str());
        let value = strip_redaction_quotes(raw);
        if value.is_empty() || is_hashed_value(value) {
            return caps[0].to_string();
        }
        let key = caps.name("key").map_or("", |matched| matched.as_str());
        let keyquote = caps.name("keyquote").map_or("", |matched| matched.as_str());
        let sep = caps.name("sep").map_or("", |matched| matched.as_str());
        let scheme = caps.name("scheme").map_or("", |matched| matched.as_str());
        let delim = caps.name("delim").map_or("", |matched| matched.as_str());
        format!("{key}{keyquote}{sep}{scheme}{}{delim}", hash_value(value))
    });
    let text = BEARER_TOKEN.replace_all(&text, |caps: &regex::Captures<'_>| {
        let scheme = caps.name("scheme").map_or("", |matched| matched.as_str());
        let space = caps.name("space").map_or("", |matched| matched.as_str());
        if let Some(quoted) = caps.name("quoted") {
            let token = strip_redaction_quotes(quoted.as_str());
            if token.is_empty() || is_hashed_value(token) {
                return caps[0].to_string();
            }
            return format!("{scheme}{space}{}", hash_value(token));
        }
        let raw = caps.name("unquoted").map_or("", |matched| matched.as_str());
        if is_hashed_value(raw) {
            return caps[0].to_string();
        }
        let core = raw.trim_end_matches(['.', ',', ';', ':', '!', '?', ')', ']', '}']);
        let tail = &raw[core.len()..];
        if !looks_like_bearer_token(core) {
            return caps[0].to_string();
        }
        format!("{scheme}{space}{}{tail}", hash_value(core))
    });
    let text = JWT.replace_all(&text, |caps: &regex::Captures<'_>| hash_value(&caps[0]));
    // Field-shaped identifiers (so `endpoint=1.2.3.4:9000` hashes the whole
    // value exactly like the structured field would), then bare IPs.
    let text = FIELD_IN_TEXT.replace_all(&text, |caps: &regex::Captures<'_>| replace_field_value(caps));
    let text = IPV4.replace_all(&text, |caps: &regex::Captures<'_>| hash_value(&caps[0]));
    IPV6.replace_all(&text, |caps: &regex::Captures<'_>| hash_value(&caps[0]))
        .into_owned()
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
    let normalized = name.replace('-', "_");
    SENSITIVE_FIELDS
        .iter()
        .any(|field| field.eq_ignore_ascii_case(name) || field.eq_ignore_ascii_case(&normalized))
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
}
