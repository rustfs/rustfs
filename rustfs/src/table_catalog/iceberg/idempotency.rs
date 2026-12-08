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

use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::table_catalog::{TableCatalogStoreError, TableCatalogStoreResult};

pub(crate) const ICEBERG_REST_IDEMPOTENCY_KEY_LIFETIME_ISO8601: &str = "PT30M";
pub(crate) const ICEBERG_REST_IDEMPOTENCY_KEY_LIFETIME_SECONDS: i64 = 30 * 60;

/// Validates an Apache Iceberg REST `Idempotency-Key` HTTP header value.
///
/// Per the Iceberg REST OpenAPI specification (`Idempotency-Key` parameter), the
/// key must be a canonical 36-character hyphenated UUID (any UUID version,
/// case-insensitive hex, normalized to lowercase).
pub(crate) fn parse_iceberg_rest_idempotency_key(raw: &str) -> TableCatalogStoreResult<String> {
    if raw.len() != 36 {
        return Err(TableCatalogStoreError::Invalid(
            "Idempotency-Key must be a canonical 36-character UUID".to_string(),
        ));
    }
    let parsed = Uuid::try_parse(raw)
        .map_err(|_| TableCatalogStoreError::Invalid("Idempotency-Key must be a canonical 36-character UUID".to_string()))?;
    let canonical = parsed.hyphenated().to_string();
    if !raw.eq_ignore_ascii_case(&canonical) {
        return Err(TableCatalogStoreError::Invalid(
            "Idempotency-Key must be a canonical 36-character UUID".to_string(),
        ));
    }
    Ok(canonical)
}

/// Validates that a REST idempotency principal scope is a canonical 64-character
/// lowercase hexadecimal SHA-256 digest.
pub(crate) fn validate_rest_idempotency_principal_scope(scope: &str) -> TableCatalogStoreResult<()> {
    if !is_sha256_lowercase_hex(scope) {
        return Err(TableCatalogStoreError::Invalid(
            "REST idempotency principal_scope must be a 64-character lowercase hex SHA-256".to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn is_sha256_lowercase_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Computes an opaque, deterministic 64-character SHA-256 hex digest over the
/// authenticated caller's security-relevant principal identity so receipts and
/// per-key locks are strictly isolated per principal without persisting raw
/// access keys, session tokens, or claims in catalog storage.
pub(crate) fn compute_rest_idempotency_principal_scope(
    owner: bool,
    access_key: &str,
    parent_user: &str,
    sorted_groups: &[&str],
    claims: Option<&serde_json::Value>,
) -> String {
    let mut hasher = Sha256::new();
    update_length_prefixed_str(&mut hasher, "iceberg-rest-principal-v1");
    hasher.update([u8::from(owner)]);
    update_length_prefixed_str(&mut hasher, access_key);
    update_length_prefixed_str(&mut hasher, parent_user);
    hasher.update((sorted_groups.len() as u64).to_be_bytes());
    for group in sorted_groups {
        update_length_prefixed_str(&mut hasher, group);
    }
    let normalized_claims = claims.and_then(strip_volatile_principal_claim_fields);
    match normalized_claims.as_ref() {
        None => hasher.update([0u8]),
        Some(value) => {
            hasher.update([1u8]);
            let mut canonical_json = Vec::new();
            append_canonical_json_value(value, &mut canonical_json);
            update_length_prefixed_bytes(&mut hasher, &canonical_json);
        }
    }
    finalize_sha256_hex(hasher)
}

fn strip_volatile_principal_claim_fields(claims: &serde_json::Value) -> Option<serde_json::Value> {
    match claims {
        serde_json::Value::Null => None,
        serde_json::Value::Object(map) => {
            let filtered = map
                .iter()
                .filter(|(key, _)| !matches!(key.as_str(), "exp" | "iat" | "nbf" | "jti"))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<serde_json::Map<String, serde_json::Value>>();
            (!filtered.is_empty()).then_some(serde_json::Value::Object(filtered))
        }
        other => Some(other.clone()),
    }
}

/// Computes a deterministic SHA-256 request fingerprint for an Iceberg REST
/// mutation so retries by the same principal with identical semantics replay
/// while key reuse across distinct operations, warehouses, targets, queries, or
/// payloads fails closed.
pub(crate) fn compute_rest_idempotency_fingerprint(
    warehouse: &str,
    principal_scope: &str,
    method: &str,
    canonical_operation_path: &str,
    canonical_query: &str,
    body: Option<&serde_json::Value>,
) -> String {
    let mut hasher = Sha256::new();
    update_length_prefixed_str(&mut hasher, "iceberg-rest-idempotency-v2");
    update_length_prefixed_str(&mut hasher, warehouse);
    update_length_prefixed_str(&mut hasher, principal_scope);
    update_length_prefixed_str(&mut hasher, method);
    update_length_prefixed_str(&mut hasher, canonical_operation_path);
    update_length_prefixed_str(&mut hasher, canonical_query);
    match body {
        None => hasher.update([0u8]),
        Some(value) => {
            hasher.update([1u8]);
            let mut canonical_json = Vec::new();
            append_canonical_json_value(value, &mut canonical_json);
            update_length_prefixed_bytes(&mut hasher, &canonical_json);
        }
    }
    finalize_sha256_hex(hasher)
}

fn finalize_sha256_hex(hasher: Sha256) -> String {
    let digest = hasher.finalize();
    let mut hex_digest = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex_digest, "{byte:02x}");
    }
    hex_digest
}

fn update_length_prefixed_str(hasher: &mut Sha256, value: &str) {
    update_length_prefixed_bytes(hasher, value.as_bytes());
}

fn update_length_prefixed_bytes(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn append_canonical_json_value(value: &serde_json::Value, out: &mut Vec<u8>) {
    match value {
        serde_json::Value::Null => out.extend_from_slice(b"null"),
        serde_json::Value::Bool(true) => out.extend_from_slice(b"true"),
        serde_json::Value::Bool(false) => out.extend_from_slice(b"false"),
        serde_json::Value::Number(number) => out.extend_from_slice(number.to_string().as_bytes()),
        serde_json::Value::String(text) => {
            let encoded = serde_json::to_vec(text).expect("JSON string serialization cannot fail");
            out.extend_from_slice(&encoded);
        }
        serde_json::Value::Array(items) => {
            out.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                append_canonical_json_value(item, out);
            }
            out.push(b']');
        }
        serde_json::Value::Object(map) => {
            let mut entries = map.iter().collect::<Vec<_>>();
            entries.sort_unstable_by_key(|(left, _)| *left);
            out.push(b'{');
            for (index, (key, item)) in entries.into_iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                let encoded_key = serde_json::to_vec(key).expect("JSON key serialization cannot fail");
                out.extend_from_slice(&encoded_key);
                out.push(b':');
                append_canonical_json_value(item, out);
            }
            out.push(b'}');
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn parse_iceberg_rest_idempotency_key_accepts_canonical_v4_and_v7_uuids() {
        let v4_upper = "550E8400-E29B-41D4-A716-446655440000";
        assert_eq!(
            parse_iceberg_rest_idempotency_key(v4_upper).expect("valid uppercase v4 UUID"),
            "550e8400-e29b-41d4-a716-446655440000"
        );

        let v7 = "018f3e32-7c94-7a6b-9f10-3a2b4c5d6e7f";
        assert_eq!(
            parse_iceberg_rest_idempotency_key(v7).expect("valid v7 UUID"),
            "018f3e32-7c94-7a6b-9f10-3a2b4c5d6e7f"
        );
    }

    #[test]
    fn parse_iceberg_rest_idempotency_key_rejects_non_canonical_uuid_forms() {
        for invalid in [
            "",
            "request-a",
            "550e8400e29b41d4a716446655440000",
            "{550e8400-e29b-41d4-a716-446655440000}",
            "urn:uuid:550e8400-e29b-41d4-a716-446655440000",
            " 550e8400-e29b-41d4-a716-446655440000",
            "550e8400-e29b-41d4-a716-446655440000 ",
            "550e8400-e29b-41d4-a716-44665544000z",
        ] {
            assert!(
                parse_iceberg_rest_idempotency_key(invalid).is_err(),
                "expected {invalid:?} to be rejected"
            );
        }
    }

    #[test]
    fn rest_idempotency_fingerprint_normalizes_json_key_order_and_distinguishes_inputs() {
        let scope_a = compute_rest_idempotency_principal_scope(false, "ak-alice", "alice", &["analysts"], None);
        let scope_b = compute_rest_idempotency_principal_scope(false, "ak-bob", "bob", &["analysts"], None);
        assert_ne!(scope_a, scope_b);
        validate_rest_idempotency_principal_scope(&scope_a).expect("principal scope must be valid sha256 hex");
        assert!(validate_rest_idempotency_principal_scope("").is_err());
        assert!(validate_rest_idempotency_principal_scope(&"A".repeat(64)).is_err());

        let body_a = json!({
            "name": "orders",
            "properties": { "b": "2", "a": "1" },
            "schema": { "type": "struct", "fields": [{ "id": 1, "name": "id", "required": true, "type": "long" }] }
        });
        let body_b = json!({
            "schema": { "fields": [{ "type": "long", "required": true, "name": "id", "id": 1 }], "type": "struct" },
            "properties": { "a": "1", "b": "2" },
            "name": "orders"
        });
        let fp_a = compute_rest_idempotency_fingerprint("wh-a", &scope_a, "POST", "/namespaces/ns/tables", "", Some(&body_a));
        let fp_b = compute_rest_idempotency_fingerprint("wh-a", &scope_a, "POST", "/namespaces/ns/tables", "", Some(&body_b));
        assert_eq!(fp_a, fp_b);

        let different_principal =
            compute_rest_idempotency_fingerprint("wh-a", &scope_b, "POST", "/namespaces/ns/tables", "", Some(&body_a));
        assert_ne!(fp_a, different_principal);

        let different_warehouse =
            compute_rest_idempotency_fingerprint("wh-b", &scope_a, "POST", "/namespaces/ns/tables", "", Some(&body_a));
        assert_ne!(fp_a, different_warehouse);

        let different_query = compute_rest_idempotency_fingerprint(
            "wh-a",
            &scope_a,
            "DELETE",
            "/namespaces/ns/tables/orders",
            "purgeRequested=true",
            None,
        );
        let default_query = compute_rest_idempotency_fingerprint(
            "wh-a",
            &scope_a,
            "DELETE",
            "/namespaces/ns/tables/orders",
            "purgeRequested=false",
            None,
        );
        assert_ne!(different_query, default_query);
    }

    #[test]
    fn rest_idempotency_principal_scope_ignores_volatile_jwt_timestamps_and_distinguishes_policies() {
        let claims_1 = json!({
            "sub": "alice",
            "sessionPolicy": "{\"Version\":\"2012-10-17\",\"Statement\":[]}",
            "exp": 1700000100,
            "iat": 1700000000,
            "nbf": 1700000000,
            "jti": "nonce-1"
        });
        let claims_2 = json!({
            "jti": "nonce-2",
            "exp": 1700009999,
            "sessionPolicy": "{\"Version\":\"2012-10-17\",\"Statement\":[]}",
            "sub": "alice"
        });
        let s1 = compute_rest_idempotency_principal_scope(false, "sts-ak-1", "alice", &["eng"], Some(&claims_1));
        let s2 = compute_rest_idempotency_principal_scope(false, "sts-ak-1", "alice", &["eng"], Some(&claims_2));
        assert_eq!(s1, s2, "volatile JWT timestamps/nonces must not perturb principal scope");

        let claims_different_policy = json!({
            "sub": "alice",
            "sessionPolicy": "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Deny\"}]}"
        });
        let s3 = compute_rest_idempotency_principal_scope(false, "sts-ak-1", "alice", &["eng"], Some(&claims_different_policy));
        assert_ne!(s1, s3, "distinct inline session policies must produce distinct principal scopes");

        let volatile_only = json!({ "exp": 1700000100, "jti": "nonce-only" });
        assert_eq!(
            compute_rest_idempotency_principal_scope(false, "ak-1", "", &[], Some(&volatile_only)),
            compute_rest_idempotency_principal_scope(false, "ak-1", "", &[], None),
            "empty post-filter claims must normalize identically to None"
        );
    }
}
