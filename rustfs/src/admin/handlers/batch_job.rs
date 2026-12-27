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

//! MinIO-compatible batch-job admin endpoints.
//!
//! RustFS does not (yet) ship a batch-job execution engine: there is no job
//! scheduler, queue, or background worker that can run `replicate`, `keyrotate`,
//! or `expire` batch jobs. These handlers therefore implement the MinIO request,
//! response, and error *semantics* only, so that MinIO-compatible admin clients
//! (mc admin batch, madmin) receive deliberate, stable answers instead of a
//! routing 404 or a silently faked success:
//!
//! * `POST /v3/start-job` parses the job definition, validates the declared job
//!   type, and returns a deliberate `NotImplemented` compatibility error because
//!   RustFS has no backend that can execute the job. Unknown job types are
//!   rejected with `InvalidRequest`. No job is ever accepted or persisted, so no
//!   execution or success is ever faked.
//! * `GET /v3/list-jobs` returns an empty job list — no batch job can be running
//!   because none can be started.
//! * `GET /v3/status-job`, `GET /v3/describe-job`, and `DELETE /v3/cancel-job`
//!   validate their `jobId` query parameter and return a `NoSuchJob`-style error,
//!   since no job with that id can exist.
//!
//! When RustFS grows a real batch-job engine, these handlers should be rewired to
//! it; the request parsing and response shapes here are intended to stay stable.

use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context, authorize_admin_envelope,
    authorize_authenticated_admin_envelope_with_context_and_scope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::utils::{extract_query_params, owned_json_response, read_compatible_admin_body};
use crate::server::ADMIN_PREFIX;
use futures::future::BoxFuture;
use http::Uri;
use hyper::{Method, StatusCode};
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_credentials::Credentials;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::Serialize;
use tracing::warn;

/// Job types recognised by the MinIO batch-job admin API.
///
/// RustFS cannot execute any of these today; the enum exists so that
/// `start-job` can distinguish "known job type, unsupported backend"
/// (`NotImplemented`) from "unknown job type" (`InvalidRequest`).
const KNOWN_JOB_TYPES: &[&str] = &["replicate", "keyrotate", "expire"];

fn validate_batch_job_admin_request(req: &AdminRequest, action: AdminAction) -> BoxFuture<'_, S3Result<Credentials>> {
    Box::pin(async move { authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(action)]).await })
}

/// Best-effort detection of the declared job type from a MinIO batch-job
/// definition body.
///
/// MinIO batch jobs are YAML documents whose top-level key names the job type,
/// e.g. `replicate:`, `keyrotate:`, or `expire:`. RustFS has no YAML dependency
/// and rejects every job anyway, so instead of pulling in a full parser we look
/// for the first recognised top-level job-type key. Returns `Some(job_type)`
/// when a known key is found, `None` otherwise.
fn detect_job_type(body: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(body).ok()?;
    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        // A top-level mapping key looks like `replicate:` with no leading indentation.
        if raw_line.starts_with(char::is_whitespace) {
            continue;
        }
        let Some((key, _)) = line.split_once(':') else {
            continue;
        };
        let key = key.trim().trim_matches('"').to_ascii_lowercase();
        if KNOWN_JOB_TYPES.contains(&key.as_str()) {
            return Some(key);
        }
    }
    None
}

/// Collect S3 bucket names referenced by a batch-job definition. The handler
/// rejects every job today, but authorization must still be scoped to the
/// buckets the caller named so a bucket-scoped policy cannot cover another
/// bucket's job.
fn detect_job_buckets(body: &[u8]) -> Vec<String> {
    let mut buckets = Vec::new();
    if let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) {
        collect_json_buckets(&value, &mut buckets);
        return buckets;
    }
    let Ok(text) = std::str::from_utf8(body) else {
        return buckets;
    };
    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.split(" #").next().unwrap_or(line).trim();
        for mut segment in line.split(['{', '}', '[', ']', ',']) {
            segment = segment.trim();
            while let Some(rest) = segment.strip_prefix('-') {
                if rest.starts_with(char::is_whitespace) || rest.starts_with(['"', '\'']) {
                    segment = rest.trim_start();
                } else {
                    break;
                }
            }
            let Some((key, value)) = segment.split_once(':') else {
                continue;
            };
            if key.trim().trim_matches(['"', '\'']) != "bucket" {
                continue;
            }
            let value = value.trim();
            let value = value
                .strip_prefix('"')
                .and_then(|v| v.strip_suffix('"'))
                .or_else(|| value.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')))
                .unwrap_or(value);
            push_unique_bucket(&mut buckets, value);
        }
    }
    buckets
}

fn collect_json_buckets(value: &serde_json::Value, buckets: &mut Vec<String>) {
    match value {
        serde_json::Value::Object(map) => {
            for (key, value) in map {
                if key == "bucket" {
                    if let Some(bucket) = value.as_str() {
                        push_unique_bucket(buckets, bucket);
                    }
                } else {
                    collect_json_buckets(value, buckets);
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                collect_json_buckets(item, buckets);
            }
        }
        _ => {}
    }
}

fn push_unique_bucket(buckets: &mut Vec<String>, bucket: &str) {
    if !bucket.is_empty() && !buckets.iter().any(|existing| existing == bucket) {
        buckets.push(bucket.to_string());
    }
}

#[derive(Debug, Serialize)]
struct ListBatchJobsResult {
    jobs: Vec<serde_json::Value>,
}

pub fn register_batch_job_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/start-job").as_str(),
        AdminOperation(&StartBatchJobHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/list-jobs").as_str(),
        AdminOperation(&ListBatchJobsHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/status-job").as_str(),
        AdminOperation(&StatusBatchJobHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/describe-job").as_str(),
        AdminOperation(&DescribeBatchJobHandler {}),
    )?;

    r.insert(
        Method::DELETE,
        format!("{}{}", ADMIN_PREFIX, "/v3/cancel-job").as_str(),
        AdminOperation(&CancelBatchJobHandler {}),
    )?;

    Ok(())
}

/// `POST /v3/start-job`
///
/// Parses and validates the submitted job definition, then returns a deliberate
/// `NotImplemented` compatibility error: RustFS has no batch-job engine to run
/// the job. Unknown job types are rejected with `InvalidRequest`. No job is
/// accepted, persisted, or reported as started.
pub struct StartBatchJobHandler {}

#[async_trait::async_trait]
impl Operation for StartBatchJobHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let input_cred = req
            .credentials()
            .ok_or_else(|| s3_error!(InvalidRequest, "get cred failed"))?;
        let (cred, owner) = authenticate_envelope_credentials_with_context(input_cred, req.envelope()).await?;

        let body =
            read_compatible_admin_body(req.take_body(), MAX_ADMIN_REQUEST_BODY_SIZE, req.uri().path(), &cred.secret_key).await?;

        let actions = vec![Action::AdminAction(AdminAction::StartBatchJobAction)];
        let buckets = detect_job_buckets(&body);
        for bucket in buckets.iter().map(String::as_str).chain(buckets.is_empty().then_some("")) {
            authorize_authenticated_admin_envelope_with_context_and_scope(
                req.envelope(),
                &cred,
                owner,
                actions.clone(),
                AdminResourceScope::bucket(bucket),
            )
            .await?;
        }

        if body.trim_ascii().is_empty() {
            return Err(s3_error!(InvalidRequest, "batch job definition is required"));
        }

        match detect_job_type(&body) {
            Some(job_type) => {
                warn!(
                    job_type = %job_type,
                    "batch job start requested but RustFS has no batch-job execution backend"
                );
                // Known job type, but no backend can run it: honest compatibility error.
                Err(S3Error::with_message(
                    S3ErrorCode::NotImplemented,
                    format!("batch job type '{job_type}' is not supported: RustFS has no batch-job execution backend"),
                ))
            }
            None => Err(s3_error!(
                InvalidRequest,
                "unable to determine batch job type from definition; expected one of: replicate, keyrotate, expire"
            )),
        }
    }
}

/// `GET /v3/list-jobs`
///
/// No batch job can be running (none can be started), so this always returns an
/// empty job list. The optional `jobType` filter is validated for compatibility.
pub struct ListBatchJobsHandler {}

#[async_trait::async_trait]
impl Operation for ListBatchJobsHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_batch_job_admin_request(&req, AdminAction::ListBatchJobsAction).await?;

        let queries = extract_query_params(req.uri());
        if let Some(job_type) = queries.get("jobType").filter(|v| !v.is_empty()) {
            let job_type = job_type.to_ascii_lowercase();
            if !KNOWN_JOB_TYPES.contains(&job_type.as_str()) {
                return Err(s3_error!(InvalidRequest, "invalid jobType filter: {job_type}"));
            }
        }

        owned_json_response(StatusCode::OK, &ListBatchJobsResult { jobs: Vec::new() })
    }
}

/// `GET /v3/status-job`
///
/// No job can exist, so a well-formed `jobId` always yields a `NoSuchJob`-style
/// error rather than a fabricated status.
pub struct StatusBatchJobHandler {}

#[async_trait::async_trait]
impl Operation for StatusBatchJobHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_batch_job_admin_request(&req, AdminAction::DescribeBatchJobAction).await?;
        let job_id = require_job_id(req.uri())?;
        Err(no_such_job(&job_id))
    }
}

/// `GET /v3/describe-job`
///
/// No job can exist, so a well-formed `jobId` always yields a `NoSuchJob`-style
/// error rather than a fabricated definition.
pub struct DescribeBatchJobHandler {}

#[async_trait::async_trait]
impl Operation for DescribeBatchJobHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_batch_job_admin_request(&req, AdminAction::DescribeBatchJobAction).await?;
        let job_id = require_job_id(req.uri())?;
        Err(no_such_job(&job_id))
    }
}

/// `DELETE /v3/cancel-job`
///
/// No job can exist, so a well-formed `jobId` always yields a `NoSuchJob`-style
/// error rather than a fabricated cancellation.
pub struct CancelBatchJobHandler {}

#[async_trait::async_trait]
impl Operation for CancelBatchJobHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_batch_job_admin_request(&req, AdminAction::CancelBatchJobAction).await?;
        let job_id = require_job_id(req.uri())?;
        Err(no_such_job(&job_id))
    }
}

fn require_job_id(uri: &Uri) -> S3Result<String> {
    let queries = extract_query_params(uri);
    match queries.get("jobId").filter(|v| !v.is_empty()) {
        Some(job_id) => Ok(job_id.clone()),
        None => Err(s3_error!(InvalidRequest, "jobId is required")),
    }
}

fn no_such_job(job_id: &str) -> S3Error {
    S3Error::with_message(S3ErrorCode::NoSuchKey, format!("no such batch job: {job_id}"))
}

#[cfg(test)]
mod tests {
    use super::{detect_job_type, require_job_id};
    use http::Uri;

    #[test]
    fn detect_job_type_recognises_top_level_replicate_key() {
        let body = b"replicate:\n  apiVersion: v1\n  source:\n    bucket: src\n";
        assert_eq!(detect_job_type(body), Some("replicate".to_string()));
    }

    #[test]
    fn detect_job_type_recognises_keyrotate_and_expire() {
        assert_eq!(detect_job_type(b"keyrotate:\n  foo: bar\n"), Some("keyrotate".to_string()));
        assert_eq!(detect_job_type(b"expire:\n  foo: bar\n"), Some("expire".to_string()));
    }

    #[test]
    fn detect_job_type_skips_comments_and_blank_lines() {
        let body = b"# a comment\n\nreplicate:\n  foo: bar\n";
        assert_eq!(detect_job_type(body), Some("replicate".to_string()));
    }

    #[test]
    fn detect_job_type_ignores_indented_keys() {
        // An indented `replicate:` is a nested field, not the top-level job type.
        let body = b"something:\n  replicate: true\n";
        assert_eq!(detect_job_type(body), None);
    }

    #[test]
    fn detect_job_type_returns_none_for_unknown_type() {
        assert_eq!(detect_job_type(b"transmogrify:\n  foo: bar\n"), None);
    }

    #[test]
    fn detect_job_buckets_collects_quoted_and_nested_bucket_fields() {
        let body =
            b"replicate:\n  source:\n    bucket: src\n  target:\n    - bucket: \"dst\" # comment\n    - { bucket: 'dst-flow' }\n";
        assert_eq!(super::detect_job_buckets(body), ["src", "dst", "dst-flow"]);
        assert!(super::detect_job_buckets(b"keyrotate:\n  apiVersion: v1\n").is_empty());
        let json = br#"{"replicate":{"source":{"bucket":"src"},"target":[{"bucket":"dst"}]}}"#;
        assert_eq!(super::detect_job_buckets(json), ["src", "dst"]);
    }

    proptest::proptest! {
        #[test]
        fn detect_job_buckets_tolerates_arbitrary_input(text in ".{0,256}") {
            let buckets = super::detect_job_buckets(text.as_bytes());
            proptest::prop_assert!(buckets.iter().all(|bucket| !bucket.is_empty()));
        }
    }

    #[test]
    fn ghsa_cq6h_start_batch_job_authorizes_each_declared_bucket() {
        let production = include_str!("batch_job.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");
        assert!(production.contains("let buckets = detect_job_buckets(&body);"));
        assert!(production.contains("authorize_authenticated_admin_envelope_with_context_and_scope("));
        assert!(production.contains("AdminResourceScope::bucket(bucket)"));
    }

    /// `jobId` reaches the handler percent-decoded — the shared query parser
    /// is covered in `crate::admin::utils`; this pins the endpoint's own use
    /// of it, including the rejection of a missing or empty id.
    #[test]
    fn require_job_id_decodes_and_rejects_missing_and_empty() {
        let encoded: Uri = "/rustfs/admin/v3/status-job?jobId=abc%2F123"
            .parse()
            .expect("uri should parse");
        assert_eq!(require_job_id(&encoded).expect("job id"), "abc/123");

        let missing: Uri = "/rustfs/admin/v3/status-job".parse().expect("uri should parse");
        assert!(require_job_id(&missing).is_err());

        let empty: Uri = "/rustfs/admin/v3/status-job?jobId=".parse().expect("uri should parse");
        assert!(require_job_id(&empty).is_err());

        let present: Uri = "/rustfs/admin/v3/status-job?jobId=job-1".parse().expect("uri should parse");
        assert_eq!(require_job_id(&present).expect("job id"), "job-1");
    }
}
