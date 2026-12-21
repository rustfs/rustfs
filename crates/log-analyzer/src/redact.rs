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

/// The same identifiers when they are embedded in message text rather than
/// structured fields: `access_key=AK123`, `bucket: media, object: a/b.bin`,
/// `path="/rustfs/data"`. The value ends at whitespace, `&`, `#`, or a
/// list/close delimiter unless quoted. Keep the alternation in sync with
/// [`SENSITIVE_FIELDS`].
static FIELD_IN_TEXT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)\b(bucket|object|key|prefix|access[_-]?key|host|remote_addr|remotehost|endpoint|peer|ip|path|file_path|disk|drive|volume|volumes|url|node|user|username|resource)("?)(\s*[:=]\s*)("[^"]*"|'[^']*'|[^\s,;)\]}"'&#]+)"#,
    )
    .expect("static regex")
});

/// Credential-bearing fields, including an optional auth scheme such as
/// `authorization: Bearer <token>`, quoted JSON keys, and query-string
/// delimiters, hash only the credential value so the scheme remains readable
/// while the secret never reaches the report.
static CREDENTIAL_FIELD_IN_TEXT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)\b(authorization|token|session[_-]?token|secret[_-]?key|password|client[_-]?secret)("?)(\s*[:=]\s*)(?:(bearer|basic|token)\s+)?("[^"]*"|'[^']*'|[^\s,;)\]}"'&#]+)"#,
    )
    .expect("static regex")
});

/// S3 SigV4/SigV2 `Authorization` headers carry credentials after the scheme;
/// hash the whole header value (for headers present on a log line) so
/// `Credential=` / `Signature=` never survive.
static S3_AUTH_FIELD_IN_TEXT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)\b(authorization)("?)(\s*[:=]\s*)(aws4-hmac-sha256|aws)(\s+)([^\r\n"]+)"#).expect("static regex")
});

/// Standalone `Bearer <token>` values outside a recognized credential field.
/// Quoted tokens are always redacted; unquoted tokens need at least eight
/// characters so ordinary prose such as `invalid bearer token` stays intact.
static BEARER_TOKEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?i)\b(bearer)(\s+)("[^"]*"|'[^']*'|[A-Za-z0-9._~+/=:-]{8,})"#).expect("static regex"));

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

pub(crate) fn redact_text(text: &str) -> String {
    // S3 SigV4/SigV2 Authorization headers carry credentials after the scheme;
    // redact the whole header value before the generic credential pass.
    let text = S3_AUTH_FIELD_IN_TEXT.replace_all(text, |caps: &regex::Captures<'_>| {
        let value = caps[6].trim_matches(['"', '\'']).trim();
        if is_hashed_value(value) {
            return caps[0].to_string();
        }
        format!("{}{}{}{}{}{}", &caps[1], &caps[2], &caps[3], &caps[4], &caps[5], hash_value(value))
    });
    // Credential-shaped fields next so `authorization: Bearer <token>` keeps
    // its scheme and hashes the whole token exactly once.
    let text = CREDENTIAL_FIELD_IN_TEXT.replace_all(&text, |caps: &regex::Captures<'_>| {
        let value = caps[5].trim_matches(['"', '\'']);
        let key = &caps[1];
        let quoted = caps[5].starts_with(['"', '\'']);
        if key.eq_ignore_ascii_case("authorization")
            && !quoted
            && (value.eq_ignore_ascii_case("aws") || value.to_ascii_uppercase().starts_with("AWS4-"))
        {
            // Already handled by S3_AUTH_FIELD_IN_TEXT; leave its scheme token.
            return caps[0].to_string();
        }
        if is_hashed_value(value) {
            return caps[0].to_string();
        }
        let scheme = caps
            .get(4)
            .map(|matched| format!("{} ", matched.as_str()))
            .unwrap_or_default();
        format!("{}{}{}{}{}", &caps[1], &caps[2], &caps[3], scheme, hash_value(value))
    });
    let text = BEARER_TOKEN.replace_all(&text, |caps: &regex::Captures<'_>| {
        let token = caps[3].trim_matches(['"', '\'']);
        if is_hashed_value(token) {
            return caps[0].to_string();
        }
        format!("{}{}{}", &caps[1], &caps[2], hash_value(token))
    });
    let text = JWT.replace_all(&text, |caps: &regex::Captures<'_>| hash_value(&caps[0]));
    // Field-shaped identifiers (so `endpoint=1.2.3.4:9000` hashes the whole
    // value exactly like the structured field would), then bare IPs.
    let text = FIELD_IN_TEXT.replace_all(&text, |caps: &regex::Captures<'_>| {
        let value = caps[4].trim_matches(['"', '\'']);
        if is_hashed_value(value) {
            return caps[0].to_string();
        }
        format!("{}{}{}{}", &caps[1], &caps[2], &caps[3], hash_value(value))
    });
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
}
