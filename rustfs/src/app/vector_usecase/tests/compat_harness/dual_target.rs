// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Dual-target (`RustFsLocal` vs `AwsLive`) runner abstraction, expectation profile,
//! response normalizer, and independent pagination traversal comparator.

use super::{Fixture, SdkServer, SigV4Credentials, SigV4WireClient, WireOutcome, build_sdk_client, cleanup_iam};
use aws_sdk_s3vectors::Client;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum TargetKind {
    RustFsLocal,
    AwsLive {
        account_id: Option<String>,
        endpoint_override: Option<String>,
    },
}

impl TargetKind {
    pub(crate) fn label(&self) -> &'static str {
        match self {
            Self::RustFsLocal => "rustfs_local",
            Self::AwsLive { .. } => "aws_live",
        }
    }

    pub(crate) fn is_rustfs(&self) -> bool {
        matches!(self, Self::RustFsLocal)
    }
}

/// Optional live AWS target configuration loaded from environment variables.
///
/// Enable live AWS execution in `cargo test` by setting:
/// - `RUSTFS_S3VECTORS_COMPAT_LIVE_AWS=1`
/// - `RUSTFS_S3VECTORS_COMPAT_AWS_REGION` (or `AWS_REGION`, defaults to `us-east-1`)
/// - `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (plus optional `AWS_SESSION_TOKEN`)
/// - Optional: `RUSTFS_S3VECTORS_COMPAT_AWS_ENDPOINT_URL`
/// - Optional: `RUSTFS_S3VECTORS_COMPAT_AWS_ACCOUNT_ID`
/// - Optional: `RUSTFS_S3VECTORS_COMPAT_AWS_KMS_KEY_ARN`
/// - Optional: `RUSTFS_S3VECTORS_COMPAT_AWS_QUERY_ONLY_ACCESS_KEY_ID` / `_SECRET_ACCESS_KEY` / `_SESSION_TOKEN`
#[derive(Clone, Debug)]
pub(crate) struct LiveAwsEnvConfig {
    pub(crate) region: String,
    pub(crate) endpoint_url: String,
    pub(crate) account_id: Option<String>,
    pub(crate) credentials: SigV4Credentials,
    pub(crate) query_only_credentials: Option<SigV4Credentials>,
    pub(crate) kms_key_arn: Option<String>,
}

impl LiveAwsEnvConfig {
    pub(crate) fn from_env() -> Option<Self> {
        let enabled = std::env::var("RUSTFS_S3VECTORS_COMPAT_LIVE_AWS")
            .ok()
            .is_some_and(|val| matches!(val.as_str(), "1" | "true" | "TRUE" | "yes"));
        if !enabled {
            return None;
        }
        let region = std::env::var("RUSTFS_S3VECTORS_COMPAT_AWS_REGION")
            .or_else(|_| std::env::var("AWS_REGION"))
            .unwrap_or_else(|_| "us-east-1".to_owned());
        let access_key = std::env::var("AWS_ACCESS_KEY_ID").expect("AWS_ACCESS_KEY_ID required when LIVE_AWS=1");
        let secret_key = std::env::var("AWS_SECRET_ACCESS_KEY").expect("AWS_SECRET_ACCESS_KEY required when LIVE_AWS=1");
        let session_token = std::env::var("AWS_SESSION_TOKEN").ok().filter(|s| !s.is_empty());
        let endpoint_url = std::env::var("RUSTFS_S3VECTORS_COMPAT_AWS_ENDPOINT_URL")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("https://s3vectors.{region}.api.aws"));
        let account_id = std::env::var("RUSTFS_S3VECTORS_COMPAT_AWS_ACCOUNT_ID")
            .ok()
            .filter(|s| !s.is_empty());
        let kms_key_arn = std::env::var("RUSTFS_S3VECTORS_COMPAT_AWS_KMS_KEY_ARN")
            .ok()
            .filter(|s| !s.is_empty());
        let query_only_credentials = match (
            std::env::var("RUSTFS_S3VECTORS_COMPAT_AWS_QUERY_ONLY_ACCESS_KEY_ID").ok(),
            std::env::var("RUSTFS_S3VECTORS_COMPAT_AWS_QUERY_ONLY_SECRET_ACCESS_KEY").ok(),
        ) {
            (Some(ak), Some(sk)) if !ak.is_empty() && !sk.is_empty() => Some(SigV4Credentials {
                access_key: ak,
                secret_key: sk,
                session_token: std::env::var("RUSTFS_S3VECTORS_COMPAT_AWS_QUERY_ONLY_SESSION_TOKEN")
                    .ok()
                    .filter(|s| !s.is_empty()),
            }),
            _ => None,
        };
        Some(Self {
            region,
            endpoint_url,
            account_id,
            credentials: SigV4Credentials {
                access_key,
                secret_key,
                session_token,
            },
            query_only_credentials,
            kms_key_arn,
        })
    }
}

pub(crate) struct LocalBacking {
    pub(crate) fixture: Fixture,
    pub(crate) server: SdkServer,
}

/// Unified target handle capable of executing identical SDK and SigV4 requests against RustFS or AWS.
pub(crate) struct CompatTarget {
    pub(crate) kind: TargetKind,
    pub(crate) region: String,
    pub(crate) sdk: Client,
    pub(crate) wire: SigV4WireClient,
    pub(crate) local: Option<LocalBacking>,
    pub(crate) live_aws: Option<LiveAwsEnvConfig>,
}

impl CompatTarget {
    pub(crate) async fn new_rustfs_local() -> Self {
        let fixture = Fixture::new().await;
        let server = SdkServer::new(&fixture).await;
        let region = server.region.clone();
        let sdk = server.client.clone();
        let wire = server.wire_client(&fixture.credentials);
        Self {
            kind: TargetKind::RustFsLocal,
            region,
            sdk,
            wire,
            local: Some(LocalBacking { fixture, server }),
            live_aws: None,
        }
    }

    pub(crate) fn from_live_aws_env() -> Option<Self> {
        let cfg = LiveAwsEnvConfig::from_env()?;
        let sdk = build_sdk_client(Some(&cfg.endpoint_url), &cfg.region, &cfg.credentials);
        let wire = SigV4WireClient::new(cfg.endpoint_url.clone(), cfg.region.clone(), cfg.credentials.clone(), false);
        Some(Self {
            kind: TargetKind::AwsLive {
                account_id: cfg.account_id.clone(),
                endpoint_override: Some(cfg.endpoint_url.clone()),
            },
            region: cfg.region.clone(),
            sdk,
            wire,
            local: None,
            live_aws: Some(cfg),
        })
    }

    pub(crate) async fn shutdown(mut self) {
        let local = self.local.take();
        drop(self);
        if let Some(local) = local {
            local.server.finish().await;
            cleanup_iam(&local.fixture).await;
        }
    }

    /// Best-effort cleanup of a bucket whose indexes were just deleted:
    /// - On `AwsLive` (and post-PR-03 RustFS), `DeleteVectorBucket` returns `200 OK`.
    /// - On `main@f72154c32` `RustFsLocal` prior to PR 03, physical Catalog deletion history
    ///   returns `409 ConflictException` until background GC runs (`sdk_acceptance.rs:687`).
    pub(crate) async fn cleanup_retired_index_bucket(&self, bucket_name: &str) {
        let out = self
            .wire
            .call("DeleteVectorBucket", json!({ "vectorBucketName": bucket_name }))
            .await;
        if self.kind.is_rustfs() {
            assert!(
                matches!(out.status, http::StatusCode::OK | http::StatusCode::CONFLICT),
                "unexpected status cleaning up local bucket {bucket_name}: {} {:?}",
                out.status,
                out.json
            );
        } else {
            assert_eq!(
                out.status,
                http::StatusCode::OK,
                "live AWS bucket {bucket_name} cleanup failed: {:?}",
                out.json
            );
        }
    }

    pub(crate) fn live_query_only_wire(&self) -> Option<SigV4WireClient> {
        let cfg = self.live_aws.as_ref()?;
        let creds = cfg.query_only_credentials.as_ref()?;
        Some(SigV4WireClient::new(cfg.endpoint_url.clone(), cfg.region.clone(), creds.clone(), false))
    }

    pub(crate) fn live_kms_key_arn(&self) -> Option<&str> {
        self.live_aws.as_ref().and_then(|cfg| cfg.kms_key_arn.as_deref())
    }

    /// Validates a bucket ARN according to the target's documented ARN rule (Issue #3557 line 9).
    pub(crate) fn assert_bucket_arn(&self, actual_arn: &str, bucket_name: &str) {
        match &self.kind {
            TargetKind::RustFsLocal => {
                let expected = format!("arn:aws:s3vectors:{}::bucket/{bucket_name}", self.region);
                assert_eq!(actual_arn, expected, "RustFS public bucket ARN must hide internal storage IDs");
            }
            TargetKind::AwsLive { account_id, .. } => {
                if let Some(acct) = account_id {
                    let expected = format!("arn:aws:s3vectors:{}:{acct}:bucket/{bucket_name}", self.region);
                    assert_eq!(actual_arn, expected);
                } else {
                    let pattern = format!(
                        r"\Aarn:aws[-a-z0-9]*:s3vectors:{}:[0-9]{{12}}:bucket/{}\z",
                        regex::escape(&self.region),
                        regex::escape(bucket_name)
                    );
                    let re = Regex::new(&pattern).unwrap();
                    assert!(re.is_match(actual_arn), "unexpected AWS bucket ARN: {actual_arn}");
                }
            }
        }
    }

    /// Validates an index ARN according to the target's documented ARN rule.
    pub(crate) fn assert_index_arn(&self, actual_arn: &str, bucket_name: &str, index_name: &str) {
        match &self.kind {
            TargetKind::RustFsLocal => {
                let expected = format!("arn:aws:s3vectors:{}::bucket/{bucket_name}/index/{index_name}", self.region);
                assert_eq!(actual_arn, expected, "RustFS public index ARN must hide internal table IDs");
            }
            TargetKind::AwsLive { account_id, .. } => {
                if let Some(acct) = account_id {
                    let expected = format!("arn:aws:s3vectors:{}:{acct}:bucket/{bucket_name}/index/{index_name}", self.region);
                    assert_eq!(actual_arn, expected);
                } else {
                    let pattern = format!(
                        r"\Aarn:aws[-a-z0-9]*:s3vectors:{}:[0-9]{{12}}:bucket/{}/index/{}\z",
                        regex::escape(&self.region),
                        regex::escape(bucket_name),
                        regex::escape(index_name)
                    );
                    let re = Regex::new(&pattern).unwrap();
                    assert!(re.is_match(actual_arn), "unexpected AWS index ARN: {actual_arn}");
                }
            }
        }
    }

    /// Validates the default encryption configuration when `encryptionConfiguration` was omitted on bucket creation.
    ///
    /// Issue #3557 line 9: RustFS preserves unencrypted (`None`) when omitted and index inherits bucket encryption;
    /// AWS defaults omitted bucket encryption to `AES256`, which child indexes also inherit.
    pub(crate) fn assert_omitted_encryption_wire(&self, encryption_field: Option<&Value>) {
        match &self.kind {
            TargetKind::RustFsLocal => {
                assert!(
                    encryption_field.is_none(),
                    "RustFS omits encryptionConfiguration when bucket/index is unencrypted, got {encryption_field:?}"
                );
            }
            TargetKind::AwsLive { .. } => {
                assert_eq!(
                    encryption_field,
                    Some(&json!({ "sseType": "AES256" })),
                    "AWS defaults omitted bucket/index encryptionConfiguration to AES256"
                );
            }
        }
    }

    /// Advances or polls full-text search index building until all configured fields report `"ACTIVE"`.
    pub(crate) async fn drive_text_build_to_active(&self, index_arn: &str) {
        if let Some(local) = &self.local {
            for _ in 0..32 {
                let outcome = self.wire.call("GetIndex", json!({ "indexArn": index_arn })).await;
                assert_eq!(outcome.status, http::StatusCode::OK, "GetIndex during build: {:?}", outcome.json);
                let configs = outcome.json["index"]["metadataConfiguration"]["textSearchConfigurations"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                if configs.iter().all(|c| c["status"] == "ACTIVE") {
                    return;
                }
                local.fixture.text_build_batch(index_arn).await;
            }
            panic!("local text build did not reach ACTIVE within 32 batches for {index_arn}");
        } else {
            for _ in 0..60 {
                let outcome = self.wire.call("GetIndex", json!({ "indexArn": index_arn })).await;
                assert_eq!(outcome.status, http::StatusCode::OK);
                let configs = outcome.json["index"]["metadataConfiguration"]["textSearchConfigurations"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                if configs.iter().all(|c| c["status"] == "ACTIVE") {
                    return;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            panic!("AWS text build did not reach ACTIVE within 60s for {index_arn}");
        }
    }
}

/// Canonicalizes an S3 Vectors ARN's account segment (`""` on RustFS vs 12-digit account ID on AWS)
/// to `<ACCOUNT>` so dual-target wire payloads can be compared structurally.
pub(crate) fn canonicalize_arn_account(arn: &str) -> String {
    static ARN_RE: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
        Regex::new(r"\Aarn:aws[-a-z0-9]*:s3vectors:([a-z0-9-]+):([0-9]{12})?:bucket/(.+)\z").unwrap()
    });
    if let Some(caps) = ARN_RE.captures(arn) {
        format!("arn:aws:s3vectors:{}:<ACCOUNT>:bucket/{}", &caps[1], &caps[3])
    } else {
        arn.to_owned()
    }
}

/// Normalizes volatile fields (timestamps, opaque pagination tokens, ARN account segments, and
/// documented default-encryption omission vs `AES256`) for side-by-side RustFS vs AWS comparison.
pub(crate) fn normalize_wire_response_for_comparison(value: &Value, unify_default_encryption: bool) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                if k == "creationTime" {
                    let ts = v.as_f64().expect("creationTime must be a finite JSON number");
                    assert!(ts.is_finite() && ts > 0.0, "invalid creationTime {ts}");
                    out.insert(k.clone(), Value::String("<TIMESTAMP>".to_owned()));
                } else if k == "nextToken" {
                    let tok = v.as_str().expect("nextToken must be a string");
                    assert!(!tok.is_empty(), "nextToken cannot be empty");
                    out.insert(k.clone(), Value::String("<NEXT_TOKEN>".to_owned()));
                } else if matches!(k.as_str(), "vectorBucketArn" | "indexArn" | "resourceArn") {
                    let s = v.as_str().expect("ARN field must be a string");
                    out.insert(k.clone(), Value::String(canonicalize_arn_account(s)));
                } else if k == "policy" && v.is_string() {
                    if let Ok(parsed_policy) = serde_json::from_str::<Value>(v.as_str().unwrap()) {
                        out.insert(
                            k.clone(),
                            normalize_wire_response_for_comparison(&parsed_policy, unify_default_encryption),
                        );
                    } else {
                        out.insert(k.clone(), v.clone());
                    }
                } else if k == "Resource" && v.is_string() {
                    out.insert(k.clone(), Value::String(canonicalize_arn_account(v.as_str().unwrap())));
                } else if k == "encryptionConfiguration" && unify_default_encryption && v == &json!({ "sseType": "AES256" }) {
                    continue;
                } else if matches!(k.as_str(), "distance" | "score" | "fused" | "vectorDistance") && v.is_number() {
                    let rounded = (v.as_f64().unwrap() * 1_000_000.0).round() / 1_000_000.0;
                    out.insert(k.clone(), json!(rounded));
                } else {
                    out.insert(k.clone(), normalize_wire_response_for_comparison(v, unify_default_encryption));
                }
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| normalize_wire_response_for_comparison(item, unify_default_encryption))
                .collect(),
        ),
        other => other.clone(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PageSummary {
    pub(crate) page_index: usize,
    pub(crate) item_count: usize,
    pub(crate) first_key: Option<String>,
    pub(crate) last_key: Option<String>,
    pub(crate) wire_body_bytes: usize,
    pub(crate) has_next_token: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct PaginatedTraversal {
    pub(crate) pages: Vec<PageSummary>,
    pub(crate) items: Vec<Value>,
}

/// Traverses all pages of a paginated S3 Vectors operation using ONLY tokens issued by `wire`
/// (strictly per-service token isolation) and collects per-page metadata plus all returned items.
pub(crate) async fn traverse_paginated_wire(
    wire: &SigV4WireClient,
    operation: &str,
    base_input: Value,
    items_field: &str,
    key_field: &str,
) -> PaginatedTraversal {
    let mut pages = Vec::new();
    let mut items = Vec::new();
    let mut next_token: Option<String> = None;
    let mut page_index = 0_usize;

    loop {
        let mut request = base_input.clone();
        if let Some(token) = &next_token {
            request
                .as_object_mut()
                .expect("JSON object request")
                .insert("nextToken".to_owned(), Value::String(token.clone()));
        }
        let WireOutcome {
            status,
            raw_body,
            json: body,
            ..
        } = wire.call(operation, request).await;
        assert_eq!(status, http::StatusCode::OK, "{operation} page {page_index} failed: {body}");
        let page_items = body[items_field]
            .as_array()
            .unwrap_or_else(|| panic!("{operation} missing array field {items_field}: {body}"));
        let first_key = page_items
            .first()
            .and_then(|v| v.get(key_field))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let last_key = page_items
            .last()
            .and_then(|v| v.get(key_field))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let returned_token = body.get("nextToken").and_then(Value::as_str).map(str::to_owned);
        pages.push(PageSummary {
            page_index,
            item_count: page_items.len(),
            first_key,
            last_key,
            wire_body_bytes: raw_body.len(),
            has_next_token: returned_token.is_some(),
        });
        items.extend(page_items.iter().cloned());
        page_index += 1;
        assert!(page_index <= 10_000, "{operation} pagination did not terminate");
        match returned_token {
            Some(tok) => next_token = Some(tok),
            None => break,
        }
    }

    PaginatedTraversal { pages, items }
}

#[test]
fn dual_target_normalizer_canonicalizes_rustfs_and_aws_scope_differences() {
    assert_eq!(TargetKind::RustFsLocal.label(), "rustfs_local");
    let aws_kind = TargetKind::AwsLive {
        account_id: Some("123456789012".to_owned()),
        endpoint_override: None,
    };
    assert_eq!(aws_kind.label(), "aws_live");

    let rustfs_bucket = json!({
        "vectorBucket": {
            "vectorBucketName": "demo-bkt",
            "vectorBucketArn": "arn:aws:s3vectors:us-east-1::bucket/demo-bkt",
            "creationTime": 1_750_000_000.125,
            "defaultIndexMode": "ENHANCED"
        }
    });
    let aws_bucket = json!({
        "vectorBucket": {
            "vectorBucketName": "demo-bkt",
            "vectorBucketArn": "arn:aws:s3vectors:us-east-1:123456789012:bucket/demo-bkt",
            "creationTime": 1_750_000_999.5,
            "defaultIndexMode": "ENHANCED",
            "encryptionConfiguration": { "sseType": "AES256" }
        }
    });
    assert_eq!(
        normalize_wire_response_for_comparison(&rustfs_bucket, true),
        normalize_wire_response_for_comparison(&aws_bucket, true)
    );
}
