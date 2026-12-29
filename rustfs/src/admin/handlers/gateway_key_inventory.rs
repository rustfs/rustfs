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

//! Pre-migration key inventory for the switch to the RustFS S3 gateway (rustfs/gateway#754).
//!
//! The gateway refuses some object keys on every operation that names one, reads and deletes
//! included, so an object stored under such a key today would be unreachable through the gateway
//! after the switch. This read-only endpoint lists every stored key the gateway would refuse, so
//! an operator can copy those objects to a safe key through the current stack before switching.
//!
//! The rules mirror the gateway's single key normalisation (`rustfs/gateway`,
//! `crates/types/src/scalar/naming.rs`: the residual-encoding check, then `floor_check_key`), for a
//! client that percent-encodes the stored key exactly once. A `.` or `..` segment and a `//` run are
//! absent from the report because this store refuses them on every write
//! (`is_valid_object_prefix`), so no stored key can carry one.

use crate::admin::auth::{
    AdminRequestOrigin, AdminResourceScope, action_credentials_from_envelope, authenticate_envelope_credentials,
    authenticate_envelope_credentials_with_context, validate_admin_request_with_bucket_object,
};
use crate::admin::handlers::owned_admin_json_response;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{current_object_store_handle, object_store_from_envelope};
use crate::admin::storage_api::contract::bucket::{BucketOperations as _, BucketOptions};
use crate::admin::storage_api::contract::list::ListOperations as _;
use crate::admin::storage_api::runtime_sources::ECStore;
use crate::admin::storage_api::s3::{self, S3ErrorCode, S3Result};
use crate::admin::utils::owned_json_response;
use crate::error::ApiError;
use crate::server::ADMIN_PREFIX;
use http::StatusCode;
use hyper::Method;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::s3_error;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

pub const GATEWAY_KEY_INVENTORY_ROUTE_SUFFIX: &str = "/v3/gateway-key-inventory";

/// The gateway's key length limit, in UTF-8 bytes.
const GATEWAY_MAX_KEY_BYTES: usize = 1024;
const LIST_PAGE_KEYS: i32 = 1000;
const DEFAULT_MAX_FINDINGS: usize = 1000;
const MAX_FINDINGS_LIMIT: usize = 10_000;

/// Why the gateway would refuse a stored key. One variant per gateway rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GatewayKeyRefusal {
    /// A literal `%2F`, `%5C` or `%2E%2E`, which the gateway refuses after its single decode.
    EncodedSeparator,
    /// An empty key.
    Empty,
    /// Longer than 1024 UTF-8 bytes.
    TooLong,
    /// A NUL byte.
    Nul,
    /// A C0 control, DEL or C1 control.
    ControlCharacter,
    /// A leading `//` or `\`, or a drive root such as `C:/` or `c:\`.
    AbsoluteOrUnc,
    /// A `..` segment delimited by `/` or `\`.
    TraversalSegment,
}

impl GatewayKeyRefusal {
    /// Stable report label.
    pub const fn slug(self) -> &'static str {
        match self {
            Self::EncodedSeparator => "encoded_separator",
            Self::Empty => "empty",
            Self::TooLong => "too_long",
            Self::Nul => "nul",
            Self::ControlCharacter => "control_character",
            Self::AbsoluteOrUnc => "absolute_or_unc",
            Self::TraversalSegment => "traversal_segment",
        }
    }
}

/// The rule under which the gateway would refuse `key`, first rule first, or `None` when the
/// gateway reaches it.
pub fn gateway_key_refusal(key: &str) -> Option<GatewayKeyRefusal> {
    let lower = key.to_ascii_lowercase();
    if lower.contains("%2f") || lower.contains("%5c") || lower.contains("%2e%2e") {
        return Some(GatewayKeyRefusal::EncodedSeparator);
    }
    if key.is_empty() {
        return Some(GatewayKeyRefusal::Empty);
    }
    if key.len() > GATEWAY_MAX_KEY_BYTES {
        return Some(GatewayKeyRefusal::TooLong);
    }
    if key.contains('\0') {
        return Some(GatewayKeyRefusal::Nul);
    }
    if key.chars().any(char::is_control) {
        return Some(GatewayKeyRefusal::ControlCharacter);
    }
    if key.starts_with("//") || key.starts_with('\\') || is_drive_rooted(key) {
        return Some(GatewayKeyRefusal::AbsoluteOrUnc);
    }
    if key.split(['/', '\\']).any(|segment| segment == "..") {
        return Some(GatewayKeyRefusal::TraversalSegment);
    }
    None
}

fn is_drive_rooted(key: &str) -> bool {
    let bytes = key.as_bytes();
    bytes.len() >= 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && (bytes[2] == b'/' || bytes[2] == b'\\')
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct GatewayKeyFinding {
    pub bucket: String,
    pub key: String,
    pub rule: &'static str,
}

#[derive(Debug, Serialize)]
pub struct GatewayKeyInventoryReport {
    pub buckets_scanned: usize,
    /// Distinct keys seen; the versions of one key count once.
    pub keys_scanned: u64,
    pub refused_keys: u64,
    pub by_rule: BTreeMap<&'static str, u64>,
    pub findings: Vec<GatewayKeyFinding>,
    /// True when more keys are refused than `findings` lists; the counts stay complete.
    pub findings_truncated: bool,
    #[serde(skip)]
    max_findings: usize,
    #[serde(skip)]
    last: Option<(String, String)>,
}

impl GatewayKeyInventoryReport {
    pub fn new(max_findings: usize) -> Self {
        Self {
            buckets_scanned: 0,
            keys_scanned: 0,
            refused_keys: 0,
            by_rule: BTreeMap::new(),
            findings: Vec::new(),
            findings_truncated: false,
            max_findings,
            last: None,
        }
    }

    pub fn begin_bucket(&mut self) {
        self.buckets_scanned += 1;
        self.last = None;
    }

    /// Records one listed entry. A version listing returns every version of a key back to back,
    /// so an entry repeating the previous key is the same key and is not counted again.
    pub fn record(&mut self, bucket: &str, key: &str) {
        if self.last.as_ref().is_some_and(|(b, k)| b == bucket && k == key) {
            return;
        }
        self.last = Some((bucket.to_owned(), key.to_owned()));
        self.keys_scanned += 1;
        let Some(rule) = gateway_key_refusal(key) else {
            return;
        };
        self.refused_keys += 1;
        *self.by_rule.entry(rule.slug()).or_default() += 1;
        if self.findings.len() < self.max_findings {
            self.findings.push(GatewayKeyFinding {
                bucket: bucket.to_owned(),
                key: key.to_owned(),
                rule: rule.slug(),
            });
        } else {
            self.findings_truncated = true;
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct InventoryQuery {
    bucket: Option<String>,
    max_findings: usize,
}

fn parse_inventory_query(query: Option<&str>) -> S3Result<InventoryQuery> {
    let mut bucket = None;
    let mut max_findings = None;
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        match key.as_ref() {
            "bucket" => {
                crate::storage::ecstore_bucket::utils::check_valid_bucket_name_strict(&value)
                    .map_err(|_| s3::error(S3ErrorCode::InvalidArgument, "invalid bucket name"))?;
                bucket = Some(value.into_owned());
            }
            "max-findings" => {
                max_findings = Some(
                    value
                        .parse::<usize>()
                        .map_err(|_| s3::error(S3ErrorCode::InvalidArgument, "max-findings must be a positive integer"))?,
                );
            }
            other => return Err(s3::error(S3ErrorCode::InvalidArgument, format!("unknown query parameter: {other}"))),
        }
    }
    Ok(InventoryQuery {
        bucket,
        max_findings: max_findings.unwrap_or(DEFAULT_MAX_FINDINGS).clamp(1, MAX_FINDINGS_LIMIT),
    })
}

pub fn register_gateway_key_inventory_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}{GATEWAY_KEY_INVENTORY_ROUTE_SUFFIX}").as_str(),
        AdminOperation(&GatewayKeyInventoryHandler {}),
    )?;
    Ok(())
}

fn gateway_key_inventory_gate_actions() -> Vec<Action> {
    vec![Action::AdminAction(AdminAction::InspectDataAction)]
}

pub struct GatewayKeyInventoryHandler {}

#[async_trait::async_trait]
impl Operation for GatewayKeyInventoryHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let input_cred = req
            .credentials()
            .ok_or_else(|| s3::error(S3ErrorCode::InvalidRequest, "get cred failed"))?;
        let (cred, owner) = authenticate_envelope_credentials(input_cred).await?;
        let query = parse_inventory_query(req.uri().query())?;
        let report = inventory(query, req.headers(), &cred, owner, req.envelope().into(), || {
            current_object_store_handle().ok_or_else(|| s3::error(S3ErrorCode::InternalError, "object store not initialized"))
        })
        .await?;
        owned_admin_json_response(req.uri().path(), &cred.secret_key, StatusCode::OK, &report)
    }
}

fn v5_inventory_query(query: Option<&str>) -> S3Result<InventoryQuery> {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct Selectors {
        bucket: Option<String>,
        max_findings: Option<String>,
    }

    let selectors: Selectors = super::pagination_v5::parse_query(query)?;
    if let Some(bucket) = &selectors.bucket {
        crate::storage::ecstore_bucket::utils::check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidArgument))?;
    }
    let max_findings = match selectors.max_findings {
        Some(raw) => raw
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=MAX_FINDINGS_LIMIT).contains(n) && raw.bytes().all(|b| b.is_ascii_digit()))
            .ok_or_else(|| s3_error!(InvalidArgument))?,
        None => DEFAULT_MAX_FINDINGS,
    };
    Ok(InventoryQuery {
        bucket: selectors.bucket,
        max_findings,
    })
}

pub(super) struct GetGatewayKeyInventoryV5Handler;

#[async_trait::async_trait]
impl Operation for GetGatewayKeyInventoryV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::GET {
            return Err(s3_error!(MethodNotAllowed));
        }
        if !req.body_is_known_empty() {
            return Err(s3_error!(InvalidArgument));
        }
        let query = v5_inventory_query(req.uri().query())?;
        let input_cred = req
            .credentials()
            .ok_or_else(|| s3_error!(InvalidRequest, "get cred failed"))?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let generation = store.topology_generation();
        let (cred, owner) = authenticate_envelope_credentials_with_context(input_cred, req.envelope()).await?;
        let report = rustfs_iam::sys::with_scoped_root_credentials(
            action_credentials_from_envelope(req.envelope()),
            inventory(
                query,
                req.headers(),
                &cred,
                owner,
                AdminRequestOrigin::with_server_context(req.envelope()),
                || Ok(store.clone()),
            ),
        )
        .await?;
        if generation != store.topology_generation()
            || !object_store_from_envelope(req.envelope()).is_some_and(|active| Arc::ptr_eq(&store, &active))
        {
            return Err(s3_error!(ServiceUnavailable));
        }
        owned_json_response(StatusCode::OK, &inventory_view(&report))
    }
}

fn inventory_view(report: &GatewayKeyInventoryReport) -> Value {
    let keys: Vec<_> = report
        .findings
        .iter()
        .map(|finding| {
            json!({
                "name": format!("buckets/{}/objects/{}", urlencoding::encode(&finding.bucket), urlencoding::encode(&finding.key)),
                "rule": finding.rule,
            })
        })
        .collect();
    json!({
        "name": "gatewayKeyInventory",
        "keys": keys,
        "bucketsScanned": report.buckets_scanned.to_string(),
        "keysScanned": report.keys_scanned.to_string(),
        "refusedKeys": report.refused_keys.to_string(),
        "keysTruncated": report.findings_truncated,
    })
}

async fn inventory(
    query: InventoryQuery,
    headers: &http::HeaderMap,
    cred: &rustfs_credentials::Credentials,
    owner: bool,
    origin: AdminRequestOrigin<'_>,
    resolve_store: impl FnOnce() -> S3Result<Arc<ECStore>>,
) -> S3Result<GatewayKeyInventoryReport> {
    let actions = gateway_key_inventory_gate_actions();

    let (store, buckets) = match query.bucket {
        Some(bucket) => {
            validate_admin_request_with_bucket_object(
                headers,
                cred,
                owner,
                false,
                actions.clone(),
                origin,
                AdminResourceScope::bucket(&bucket),
            )
            .await?;
            if crate::admin::storage_api::bucket::metadata::BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket) {
                return Err(s3::error(
                    S3ErrorCode::InvalidRequest,
                    "vector storage buckets are excluded from S3 gateway key inventory",
                ));
            }
            let store = resolve_store()?;
            (store, vec![bucket])
        }
        None => {
            validate_admin_request_with_bucket_object(
                headers,
                cred,
                owner,
                false,
                actions.clone(),
                origin,
                AdminResourceScope::bucket_object("", ""),
            )
            .await?;
            let store = resolve_store()?;
            let buckets: Vec<String> = store
                .list_bucket(&BucketOptions::default())
                .await
                .map_err(ApiError::from)?
                .into_iter()
                .map(|bucket| bucket.name)
                .filter(|name| {
                    !crate::admin::storage_api::bucket::metadata::BucketMetadata::is_canonical_vector_storage_bucket_id(name)
                })
                .collect();
            for bucket in &buckets {
                validate_admin_request_with_bucket_object(
                    headers,
                    cred,
                    owner,
                    false,
                    actions.clone(),
                    origin,
                    AdminResourceScope::bucket(bucket),
                )
                .await?;
            }
            (store, buckets)
        }
    };

    let mut report = GatewayKeyInventoryReport::new(query.max_findings);
    for bucket in buckets {
        report.begin_bucket();
        let mut last_authorized_key: Option<String> = None;
        let (mut marker, mut version_marker) = (None, None);
        loop {
            let page = store
                .clone()
                .list_object_versions(&bucket, "", marker, version_marker, None, LIST_PAGE_KEYS)
                .await
                .map_err(ApiError::from)?;
            for object in &page.objects {
                if last_authorized_key.as_deref() != Some(object.name.as_str()) {
                    validate_admin_request_with_bucket_object(
                        headers,
                        cred,
                        owner,
                        true,
                        actions.clone(),
                        origin,
                        AdminResourceScope::bucket_object(&bucket, &object.name),
                    )
                    .await?;
                    last_authorized_key = Some(object.name.clone());
                }
                report.record(&bucket, &object.name);
            }
            if !page.is_truncated || (page.next_marker.is_none() && page.next_version_idmarker.is_none()) {
                break;
            }
            marker = page.next_marker;
            version_marker = page.next_version_idmarker;
        }
    }

    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderMap;
    use rustfs_s3_types::Body;

    #[test]
    fn keys_the_gateway_reaches_are_not_reported() {
        let long = "k".repeat(GATEWAY_MAX_KEY_BYTES);
        for key in [
            "photos/2026/a.jpg",
            "a/./b",
            "a//b",
            "/leading",
            "dir/",
            "100%done",
            "%25",
            "a\\b",
            "C:x",
            "...",
            "a..b",
            "é/ü",
            long.as_str(),
        ] {
            assert_eq!(gateway_key_refusal(key), None, "{key:?}");
        }
    }

    #[test]
    fn each_gateway_rule_is_reported_by_name() {
        let too_long = "k".repeat(GATEWAY_MAX_KEY_BYTES + 1);
        let cases = [
            ("a%2Fb", GatewayKeyRefusal::EncodedSeparator),
            ("a%5cb", GatewayKeyRefusal::EncodedSeparator),
            ("%2E%2e/x", GatewayKeyRefusal::EncodedSeparator),
            ("", GatewayKeyRefusal::Empty),
            (too_long.as_str(), GatewayKeyRefusal::TooLong),
            ("a\0b", GatewayKeyRefusal::Nul),
            ("a\tb", GatewayKeyRefusal::ControlCharacter),
            ("a\u{7f}", GatewayKeyRefusal::ControlCharacter),
            ("a\u{85}b", GatewayKeyRefusal::ControlCharacter),
            ("//server/share", GatewayKeyRefusal::AbsoluteOrUnc),
            ("\\lead", GatewayKeyRefusal::AbsoluteOrUnc),
            ("C:/x", GatewayKeyRefusal::AbsoluteOrUnc),
            ("c:\\x", GatewayKeyRefusal::AbsoluteOrUnc),
            ("..", GatewayKeyRefusal::TraversalSegment),
            ("a/../b", GatewayKeyRefusal::TraversalSegment),
            ("a\\..\\b", GatewayKeyRefusal::TraversalSegment),
            ("a/..", GatewayKeyRefusal::TraversalSegment),
        ];
        for (key, rule) in cases {
            assert_eq!(gateway_key_refusal(key), Some(rule), "{key:?}");
        }
    }

    #[test]
    fn versions_of_one_key_count_once_and_counts_outlive_the_findings_cap() {
        let mut report = GatewayKeyInventoryReport::new(1);
        report.begin_bucket();
        for key in ["ok", "a\tb", "a\tb", "C:/x", "fine"] {
            report.record("b1", key);
        }
        report.begin_bucket();
        report.record("b2", "a\tb");

        assert_eq!(report.buckets_scanned, 2);
        assert_eq!(report.keys_scanned, 5);
        assert_eq!(report.refused_keys, 3);
        assert_eq!(report.by_rule.get("control_character"), Some(&2));
        assert_eq!(report.by_rule.get("absolute_or_unc"), Some(&1));
        assert_eq!(
            report.findings,
            [GatewayKeyFinding {
                bucket: "b1".to_owned(),
                key: "a\tb".to_owned(),
                rule: "control_character",
            }]
        );
        assert!(report.findings_truncated);

        let encoded = serde_json::to_value(&report).expect("report serializes");
        assert_eq!(encoded["by_rule"]["control_character"], 2);
        assert_eq!(encoded["findings"][0]["key"], "a\tb");
        assert!(encoded.get("max_findings").is_none());
    }

    #[test]
    fn v5_inventory_preserves_literal_object_names_and_counts_only_refused_keys_once() {
        let mut report = GatewayKeyInventoryReport::new(1);
        report.begin_bucket();
        for key in ["readable", "a%2Fb/+ 雪", "a%2Fb/+ 雪", "C:/blocked"] {
            report.record("photos", key);
        }
        assert_eq!(
            inventory_view(&report),
            json!({
                "name": "gatewayKeyInventory",
                "keys": [{"name": "buckets/photos/objects/a%252Fb%2F%2B%20%E9%9B%AA", "rule": GatewayKeyRefusal::EncodedSeparator.slug()}],
                "bucketsScanned": "1", "keysScanned": "3", "refusedKeys": "2", "keysTruncated": true,
            })
        );
    }

    #[test]
    fn v5_inventory_rejects_invalid_or_ambiguous_selectors() {
        assert_eq!(
            v5_inventory_query(None).unwrap(),
            InventoryQuery {
                bucket: None,
                max_findings: DEFAULT_MAX_FINDINGS
            }
        );
        assert_eq!(
            v5_inventory_query(Some("maxFindings=10000&bucket=photos")).unwrap(),
            InventoryQuery {
                bucket: Some("photos".into()),
                max_findings: MAX_FINDINGS_LIMIT
            }
        );
        for raw in [
            "bucket=",
            "bucket=ab",
            "bucket=photos&bucket=photos",
            "bucket=photos&%62ucket=other",
            "bucket=photos%2Fkey",
            "bucket=photos&unknown=1",
            "bucket=%FF",
            "maxFindings=1&maxFindings=2",
            "maxFindings=",
            "maxFindings=0",
            "maxFindings=10001",
            "maxFindings=%2B1",
            "maxFindings=1.0",
            "max-findings=2",
        ] {
            assert_eq!(v5_inventory_query(Some(raw)).unwrap_err().code(), &S3ErrorCode::InvalidArgument, "{raw}");
        }
    }

    proptest::proptest! {
        #[test]
        fn v5_inventory_never_broadens_invalid_limits(input in ".{0,64}") {
            let query = format!("bucket=photos&maxFindings={}", urlencoding::encode(&input));
            let limit = input.parse::<usize>().ok()
                .filter(|n| (1..=MAX_FINDINGS_LIMIT).contains(n) && input.bytes().all(|b| b.is_ascii_digit()));
            let expected = limit.map(|max_findings| InventoryQuery { bucket: Some("photos".into()), max_findings });
            proptest::prop_assert_eq!(v5_inventory_query(Some(&query)).ok(), expected);
        }
    }

    #[tokio::test]
    async fn v5_inventory_does_not_accept_legacy_queries_bodies_or_missing_credentials() {
        let path = "/rustfs/admin/v5/gatewayKeyInventory";
        use crate::admin::operation::test_support::TestRequest;
        for (request, expected) in [
            (
                TestRequest::new(Method::GET, format!("{path}?max-findings=1")),
                S3ErrorCode::InvalidArgument,
            ),
            (
                TestRequest::new(Method::GET, format!("{path}?bucket=photos")),
                S3ErrorCode::InvalidRequest,
            ),
            (TestRequest::new(Method::GET, path).body(b"{}".to_vec()), S3ErrorCode::InvalidArgument),
            (TestRequest::new(Method::POST, path), S3ErrorCode::MethodNotAllowed),
            (TestRequest::new(Method::GET, path), S3ErrorCode::InvalidRequest),
        ] {
            let error = GetGatewayKeyInventoryV5Handler
                .call(request.build(), Params::new())
                .await
                .expect_err("inventory requires signed GET");
            assert_eq!(error.code(), &expected);
        }
    }

    #[test]
    fn query_defaults_clamps_and_refuses_unknown_parameters() {
        assert_eq!(
            parse_inventory_query(None).expect("empty query"),
            InventoryQuery {
                bucket: None,
                max_findings: DEFAULT_MAX_FINDINGS,
            }
        );
        let parsed = parse_inventory_query(Some("bucket=photos&max-findings=0")).expect("valid query");
        assert_eq!(parsed.bucket.as_deref(), Some("photos"));
        assert_eq!(parsed.max_findings, 1, "zero must clamp up, not mean unlimited");
        assert_eq!(
            parse_inventory_query(Some("max-findings=99999999"))
                .expect("valid")
                .max_findings,
            MAX_FINDINGS_LIMIT
        );
        assert!(parse_inventory_query(Some("max-findings=-1")).is_err());
        assert!(parse_inventory_query(Some("bucket=Bad_Name")).is_err());
        assert!(parse_inventory_query(Some("prefix=x")).is_err());
    }

    #[test]
    fn query_errors_keep_their_s3_code_status_and_message() {
        let cases = [
            ("bucket=Bad_Name", "invalid bucket name"),
            ("max-findings=-1", "max-findings must be a positive integer"),
            ("prefix=x", "unknown query parameter: prefix"),
        ];
        for (query, message) in cases {
            let err = parse_inventory_query(Some(query)).expect_err(query);
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "{query}");
            assert_eq!(err.status_code(), Some(StatusCode::BAD_REQUEST), "{query}");
            assert_eq!(err.message(), Some(message), "{query}");
        }

        let err = s3::error(S3ErrorCode::InternalError, "object store not initialized");
        assert_eq!(err.code(), &S3ErrorCode::InternalError);
        assert_eq!(err.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
        assert_eq!(err.message(), Some("object store not initialized"));
    }

    #[tokio::test]
    async fn a_request_without_credentials_is_refused_before_any_listing() {
        let req = crate::admin::operation::test_support::TestRequest::new(Method::GET, "/rustfs/admin/v3/gateway-key-inventory")
            .headers(HeaderMap::new())
            .extensions(http::Extensions::new())
            .body(Body::from(String::new()))
            .build();

        let err = GatewayKeyInventoryHandler {}
            .call(req, Params::new())
            .await
            .expect_err("a request without credentials must be refused");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    }

    #[test]
    fn ghsa_6277_gateway_key_inventory_scopes_gate_to_target() {
        let production = include_str!("gateway_key_inventory.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");
        assert!(production.contains("authenticate_envelope_credentials("));
        assert!(production.contains("gateway_key_inventory_gate_actions()"));
        assert!(production.contains("validate_admin_request_with_bucket_object("));
        assert!(production.contains("AdminResourceScope::bucket(&bucket)"));
        assert!(production.contains("AdminResourceScope::bucket_object(\"\", \"\")"));
        assert!(production.contains("AdminResourceScope::bucket(bucket)"));
        assert!(production.contains("AdminResourceScope::bucket_object(&bucket, &object.name)"));
        assert!(!production.contains("authorize_admin_envelope("));
    }

    #[test]
    fn ghsa_cq6h_gateway_key_inventory_scopes_inspect_data_to_bucket() {
        let production = include_str!("gateway_key_inventory.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");
        assert!(production.contains("validate_admin_request_with_bucket_object("));
        assert!(production.contains("AdminResourceScope::bucket(&bucket)"));
        assert!(production.contains("AdminResourceScope::bucket(bucket)"));
    }
}

#[cfg(all(test, not(feature = "license")))]
mod ghsa_6277_tests {
    use super::*;
    use crate::admin::runtime_sources::AppContext;
    use crate::runtime_sources::with_test_global_app_context;
    use http::HeaderMap;
    use rustfs_iam::store::{Store as _, UserType, object::IAM_CONFIG_PREFIX};
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;
    use rustfs_s3_types::Body;
    use std::sync::Arc;

    const INVENTORY_ROUTE: &str = "/rustfs/admin/v3/gateway-key-inventory";

    fn inventory_request(uri: &str, user: &str, secret: &str) -> AdminRequest {
        crate::admin::operation::test_support::TestRequest::new(
            Method::GET,
            uri.parse::<http::Uri>().expect("valid inventory route"),
        )
        .headers(HeaderMap::new())
        .extensions(http::Extensions::new())
        .body(Body::from(String::new()))
        .credentials(user, secret, None)
        .build()
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ghsa_6277_gateway_key_inventory_denies_restricted_bucket_and_unfiltered_scan() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("GATEWAYINVENTORYROOT".to_string()),
            Some("gatewayInventoryRootSecret123".to_string()),
        );
        let temp = tempfile::tempdir().expect("gateway inventory test root");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(temp.path())
            .disk_count(1)
            .build()
            .await;
        env.make_bucket("restricted", false).await;
        env.make_bucket("allowed", false).await;
        env.make_bucket("shared", false).await;
        env.put_object_bytes("allowed", "clean/report.txt", b"ok".to_vec()).await;
        env.put_object_bytes("shared", "secret/bad%2Fkey", b"restricted-key".to_vec())
            .await;
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
            .await
            .expect("build test IAM");

        let deny_user = "inventory-deny";
        let deny_secret = "inventoryDenySecret123";
        let deny_policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:InspectData"],"Resource":["*"]},{"Effect":"Deny","Action":["admin:InspectData"],"Resource":["arn:aws:s3:::restricted/*","arn:aws:s3:::shared/secret/*"]}]}"#,
        )
        .expect("inventory deny policy parses");
        iam.set_policy("inventory-deny-policy", deny_policy)
            .await
            .expect("store deny policy");
        iam.create_user(
            deny_user,
            &AddOrUpdateUserReq {
                secret_key: deny_secret.to_string(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create deny user");
        iam.policy_db_set(deny_user, UserType::Reg, false, "inventory-deny-policy")
            .await
            .expect("attach deny policy");

        let scoped_user = "inventory-scoped";
        let scoped_secret = "inventoryScopedSecret123";
        let scoped_policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:InspectData"],"Resource":["arn:aws:s3:::allowed/*"]}]}"#,
        )
        .expect("inventory scoped policy parses");
        iam.set_policy("inventory-scoped-policy", scoped_policy)
            .await
            .expect("store scoped policy");
        iam.create_user(
            scoped_user,
            &AddOrUpdateUserReq {
                secret_key: scoped_secret.to_string(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create scoped user");
        iam.policy_db_set(scoped_user, UserType::Reg, false, "inventory-scoped-policy")
            .await
            .expect("attach scoped policy");

        let allow_user = "inventory-allow";
        let allow_secret = "inventoryAllowSecret123";
        let allow_policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:InspectData"],"Resource":["*"]}]}"#,
        )
        .expect("inventory allow policy parses");
        iam.set_policy("inventory-allow-policy", allow_policy)
            .await
            .expect("store allow policy");
        iam.create_user(
            allow_user,
            &AddOrUpdateUserReq {
                secret_key: allow_secret.to_string(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create allow user");
        iam.policy_db_set(allow_user, UserType::Reg, false, "inventory-allow-policy")
            .await
            .expect("attach allow policy");

        let context = Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));

        with_test_global_app_context(context, async {
            let restricted = format!("{INVENTORY_ROUTE}?bucket=restricted");
            let shared = format!("{INVENTORY_ROUTE}?bucket=shared");
            let allowed = format!("{INVENTORY_ROUTE}?bucket=allowed");
            let error = GatewayKeyInventoryHandler {}
                .call(inventory_request(&restricted, deny_user, deny_secret), Params::new())
                .await
                .expect_err("filtered restricted bucket must be denied");
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
            let error = GatewayKeyInventoryHandler {}
                .call(inventory_request(&shared, deny_user, deny_secret), Params::new())
                .await
                .expect_err("bucket containing keys under a denied prefix must fail closed");
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
            let error = GatewayKeyInventoryHandler {}
                .call(inventory_request(INVENTORY_ROUTE, deny_user, deny_secret), Params::new())
                .await
                .expect_err("unfiltered scan including a restricted bucket must fail closed");
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
            let response = GatewayKeyInventoryHandler {}
                .call(inventory_request(&allowed, deny_user, deny_secret), Params::new())
                .await
                .expect("non-denied bucket remains accessible");
            assert_eq!(response.into_parts().0, StatusCode::OK);

            let response = GatewayKeyInventoryHandler {}
                .call(inventory_request(&allowed, scoped_user, scoped_secret), Params::new())
                .await
                .expect("bucket wildcard allow may scan its allowed bucket");
            assert_eq!(response.into_parts().0, StatusCode::OK);
            let error = GatewayKeyInventoryHandler {}
                .call(inventory_request(INVENTORY_ROUTE, scoped_user, scoped_secret), Params::new())
                .await
                .expect_err("bucket-only allow must not run a cluster-wide unfiltered scan");
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied);

            let response = GatewayKeyInventoryHandler {}
                .call(inventory_request(&restricted, allow_user, allow_secret), Params::new())
                .await
                .expect("broad allow may scan restricted bucket");
            assert_eq!(response.into_parts().0, StatusCode::OK);

            let v5 = "/rustfs/admin/v5/gatewayKeyInventory";
            let allowed = format!("{v5}?bucket=allowed&maxFindings=1");
            let response = GetGatewayKeyInventoryV5Handler
                .call(inventory_request(&allowed, scoped_user, scoped_secret), Params::new())
                .await
                .expect("bucket-scoped V5 reads do not require cluster-wide access");
            assert_eq!(response.into_parts().0, StatusCode::OK);
            for bucket in ["restricted", "shared"] {
                let path = format!("{v5}?bucket={bucket}&maxFindings=1");
                let error = GetGatewayKeyInventoryV5Handler
                    .call(inventory_request(&path, deny_user, deny_secret), Params::new())
                    .await
                    .expect_err("a findings cap must not bypass any bucket or key authorization");
                assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
            }
            for (user, secret) in [(deny_user, deny_secret), (scoped_user, scoped_secret)] {
                let error = GetGatewayKeyInventoryV5Handler
                    .call(inventory_request(v5, user, secret), Params::new())
                    .await
                    .expect_err("V5 also requires permission to scan every bucket");
                assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
            }
            let response = GetGatewayKeyInventoryV5Handler
                .call(inventory_request(v5, allow_user, allow_secret), Params::new())
                .await
                .expect("broad allow may scan all buckets through V5");
            assert_eq!(response.into_parts().0, StatusCode::OK);
        })
        .await;
    }
}
