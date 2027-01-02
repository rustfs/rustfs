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

use crate::common::{
    RustFSTestEnvironment, admin_ok, awscurl_post_sts_form_urlencoded, build_test_s3_config, init_logging, local_http_client,
    parse_assume_role_credentials, replication_fast_env, rustfs_binary_path, signed_request, signed_request_with_client,
    signed_request_with_session_token,
};
use crate::fake_s3_target::{
    FAKE_ACCESS_KEY, FAKE_SECRET_KEY, FakeS3Target, FaultAction as FakeTargetFault, Operation as FakeTargetOperation,
    RequestRecord,
};
use crate::kms::common::{
    SSE_C_KEY_MISMATCH_MESSAGE, SSE_C_MISSING_PARAMETERS_MESSAGE, assert_s3_error, create_key_with_specific_id,
    sse_customer_key_md5_base64,
};
use crate::storage_api::replication_extension::BucketTargetSys;
use aws_sdk_s3::Client;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::operation::list_object_versions::ListObjectVersionsOutput;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketVersioningStatus, CompletedMultipartUpload, CompletedPart, Delete, DeleteMarkerEntry, ObjectIdentifier, ObjectVersion,
    ServerSideEncryption, VersioningConfiguration,
};
use base64_simd::STANDARD as BASE64_STANDARD;
use bytes::Bytes;
use flate2::read::GzDecoder;
use futures::{Stream, StreamExt};
use http::header::CONTENT_ENCODING;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use local_ip_address::local_ip;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{KeyValue, any_value::Value as AnyValue};
use opentelemetry_proto::tonic::metrics::v1::{Metric, metric, number_data_point};
use prost::Message;
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose,
    SanType, generate_simple_self_signed,
};
use reqwest::StatusCode;
use rustfs_madmin::{
    AddServiceAccountReq, ListServiceAccountsResp, PeerInfo, PeerSite, ReplicateAddStatus, ReplicateEditStatus,
    ReplicateRemoveStatus, SRRemoveReq, SRResyncOpStatus, SRStatusInfo, SiteReplicationInfo, SyncStatus,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::error::Error;
use std::io::Read;
use std::net::IpAddr;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use time::{Duration as TimeDuration, OffsetDateTime};
use tokio::fs;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;
use tokio::task::JoinSet;
use tokio::time::{Duration, sleep, timeout};

pub(crate) mod site_endpoints;

const X_AMZ_REPLICATION_STATUS: http::HeaderName = http::HeaderName::from_static("x-amz-replication-status");
const X_AMZ_TAGGING: http::HeaderName = http::HeaderName::from_static("x-amz-tagging");
type TestResult = Result<(), Box<dyn Error + Send + Sync>>;
type BacklogMetricPoints = Arc<Mutex<BTreeMap<String, BTreeMap<String, (u64, f64)>>>>;

/// A replication source server validates the remote target endpoint, and the e2e
/// target runs on loopback (127.0.0.1), which RustFS's SSRF egress guard rejects by
/// default. This suite opts its source servers into the loopback allowance explicitly
/// so the shared harness (`RustFSTestEnvironment` / the cluster harness) stays
/// fail-closed and every other e2e scenario keeps exercising the production SSRF policy.
pub(crate) const LOOPBACK_REPLICATION_TARGET_ENV: &[(&str, &str)] = &[("RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET", "true")];

/// Short data-scanner cycle for the failure-recovery tests (backlog#1147 repl-5).
///
/// When a replication target is unreachable, `replicate_object` marks the source
/// object's status FAILED in `xl.meta` (it is NOT queued to the on-disk MRF
/// overflow file, which only backstops worker-queue saturation). The mechanism
/// that re-drives those persisted PENDING/FAILED objects — including after a
/// source restart — is the data scanner's replication heal pass
/// (`heal_replication` -> `queue_replication_heal`). The scanner cycle floors at
/// 1s, so this pins it to the floor to keep convergence within seconds. Combine
/// with [`replication_fast_env`] (health-check / MRF-flush / resync polling) so
/// every recovery loop runs at its minimum interval and each scenario finishes
/// well under the two-minute budget.
///
/// `RUSTFS_DATA_USAGE_UPDATE_DIR_CYCLES=1` matters for changes to
/// already-scanned objects (e.g. a delete marker stacked on a replicated key):
/// existing compacted folders are hash-sharded across that many cycles before
/// being rescanned (default 16, `scanner_folder.rs`), so on a long-lived source
/// a failed delete-marker replication may otherwise wait 16 scan cycles before
/// the heal pass revisits it. New keys are unaffected (new folders are always
/// scanned), which is why only restart-free recovery of EXISTING keys needs it.
const FAST_SCANNER_ENV: &[(&str, &str)] = &[
    ("RUSTFS_SCANNER_CYCLE", "1"),
    ("RUSTFS_SCANNER_START_DELAY_SECS", "1"),
    ("RUSTFS_DATA_USAGE_UPDATE_DIR_CYCLES", "1"),
];

const REPL17_KMS_KEY_ID: &str = "repl17-local-key";
const REPL17_SSEC_KEY: &str = "01234567890123456789012345678901";
const REPLICATION_FAILED_EVENT: &str = "s3:Replication:OperationFailedReplication";
const REPLICATION_EVENT_MAX_BUFFER_BYTES: usize = 1024 * 1024;
const OTLP_METRICS_BODY_LIMIT: u64 = 4 * 1024 * 1024;
const BUCKET_LABEL: &str = "bucket";
const TOTAL_FAILED_COUNT_METRIC: &str = "rustfs_bucket_replication_total_failed_count";
const CURRENT_BACKLOG_COUNT_METRIC: &str = "rustfs_bucket_replication_current_backlog_count";
const CURRENT_BACKLOG_BYTES_METRIC: &str = "rustfs_bucket_replication_current_backlog_bytes";
const MRF_PENDING_COUNT_METRIC: &str = "rustfs_bucket_replication_mrf_pending_count";
const MRF_PENDING_BYTES_METRIC: &str = "rustfs_bucket_replication_mrf_pending_bytes";

struct ReplicationBacklogMetricCollector {
    endpoint: String,
    values: BacklogMetricPoints,
    task: JoinHandle<()>,
}

impl ReplicationBacklogMetricCollector {
    async fn start() -> Result<Self, Box<dyn Error + Send + Sync>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}/v1/metrics", listener.local_addr()?);
        let values = Arc::new(Mutex::new(BTreeMap::new()));
        let task_values = values.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let values = task_values.clone();
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(stream),
                            service_fn(move |request| handle_backlog_metric_export(request, values.clone())),
                        )
                        .await;
                });
            }
        });

        Ok(Self { endpoint, values, task })
    }

    fn root_endpoint(&self) -> &str {
        self.endpoint.trim_end_matches("/v1/metrics")
    }

    async fn bucket_metric_value(&self, metric: &str, bucket: &str) -> f64 {
        self.values
            .lock()
            .await
            .get(metric)
            .and_then(|buckets| buckets.get(bucket))
            .map(|(_, value)| *value)
            .unwrap_or_default()
    }

    async fn wait_for_bucket_metric(
        &self,
        metric: &str,
        bucket: &str,
        expected: impl Fn(f64) -> bool,
        description: &str,
    ) -> Result<f64, Box<dyn Error + Send + Sync>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let value = self.bucket_metric_value(metric, bucket).await;
            if expected(value) {
                return Ok(value);
            }
            if tokio::time::Instant::now() >= deadline {
                let snapshot = self.values.lock().await.clone();
                return Err(format!("timed out waiting for {metric} on bucket {bucket} to satisfy {description}; last={value}, snapshot={snapshot:?}").into());
            }
            sleep(Duration::from_millis(200)).await;
        }
    }
}

impl Drop for ReplicationBacklogMetricCollector {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle_backlog_metric_export(
    request: Request<Incoming>,
    values: BacklogMetricPoints,
) -> Result<Response<Full<Bytes>>, Infallible> {
    if request.uri().path() != "/v1/metrics" {
        return Ok(empty_http_response(StatusCode::NOT_FOUND));
    }

    let gzip = request
        .headers()
        .get(CONTENT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("gzip"));
    let Ok(collected) = request.into_body().collect().await else {
        return Ok(empty_http_response(StatusCode::BAD_REQUEST));
    };
    let body = collected.to_bytes();
    if body.len() as u64 > OTLP_METRICS_BODY_LIMIT {
        return Ok(empty_http_response(StatusCode::PAYLOAD_TOO_LARGE));
    }
    let payload = if gzip {
        let mut decoder = GzDecoder::new(body.as_ref());
        let mut decoded = Vec::new();
        if decoder
            .by_ref()
            .take(OTLP_METRICS_BODY_LIMIT + 1)
            .read_to_end(&mut decoded)
            .is_err()
            || decoded.len() as u64 > OTLP_METRICS_BODY_LIMIT
        {
            return Ok(empty_http_response(StatusCode::BAD_REQUEST));
        }
        decoded
    } else {
        body.to_vec()
    };

    match ExportMetricsServiceRequest::decode(payload.as_slice()) {
        Ok(export) => {
            let mut values = values.lock().await;
            record_backlog_metrics(&export, &mut values);
            Ok(empty_http_response(StatusCode::OK))
        }
        Err(_) => Ok(empty_http_response(StatusCode::BAD_REQUEST)),
    }
}

fn empty_http_response(status: StatusCode) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .body(Full::new(Bytes::new()))
        .expect("static HTTP response is valid")
}

fn record_backlog_metrics(export: &ExportMetricsServiceRequest, values: &mut BTreeMap<String, BTreeMap<String, (u64, f64)>>) {
    for resource_metrics in &export.resource_metrics {
        for scope_metrics in &resource_metrics.scope_metrics {
            for metric in &scope_metrics.metrics {
                record_backlog_metric(metric, values);
            }
        }
    }
}

fn record_backlog_metric(metric: &Metric, values: &mut BTreeMap<String, BTreeMap<String, (u64, f64)>>) {
    if ![
        TOTAL_FAILED_COUNT_METRIC,
        CURRENT_BACKLOG_COUNT_METRIC,
        CURRENT_BACKLOG_BYTES_METRIC,
        MRF_PENDING_COUNT_METRIC,
        MRF_PENDING_BYTES_METRIC,
    ]
    .contains(&metric.name.as_str())
    {
        return;
    }

    let points = match &metric.data {
        Some(metric::Data::Gauge(gauge)) => gauge.data_points.as_slice(),
        Some(metric::Data::Sum(sum)) => sum.data_points.as_slice(),
        _ => return,
    };
    for point in points {
        let Some(bucket) = attribute_string(&point.attributes, BUCKET_LABEL) else {
            continue;
        };
        let Some(value) = number_point_value(point.value.as_ref()) else {
            continue;
        };
        values
            .entry(metric.name.clone())
            .or_default()
            .entry(bucket.to_string())
            .and_modify(|current| {
                if point.time_unix_nano >= current.0 {
                    *current = (point.time_unix_nano, value);
                }
            })
            .or_insert((point.time_unix_nano, value));
    }
}

fn number_point_value(value: Option<&number_data_point::Value>) -> Option<f64> {
    match value? {
        number_data_point::Value::AsDouble(value) => Some(*value),
        number_data_point::Value::AsInt(value) => Some(*value as f64),
    }
}

fn attribute_string<'a>(attributes: &'a [KeyValue], wanted_key: &str) -> Option<&'a str> {
    attributes.iter().find_map(|attribute| {
        if attribute.key != wanted_key {
            return None;
        }
        match attribute.value.as_ref()?.value.as_ref()? {
            AnyValue::StringValue(value) => Some(value.as_str()),
            _ => None,
        }
    })
}

struct SlowReplicationTargetGuard {
    task: Option<JoinHandle<()>>,
}

impl SlowReplicationTargetGuard {
    async fn bind(address: &str, response_delay: Duration) -> Result<Self, Box<dyn Error + Send + Sync>> {
        let listener = TcpListener::bind(address).await?;
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(stream),
                            service_fn(move |_request| async move {
                                sleep(response_delay).await;
                                Ok::<_, Infallible>(empty_http_response(StatusCode::SERVICE_UNAVAILABLE))
                            }),
                        )
                        .await;
                });
            }
        });
        Ok(Self { task: Some(task) })
    }

    async fn stop(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for SlowReplicationTargetGuard {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

// Mirrors madmin-go `ResyncTargetsInfo`/`ResyncTarget` json tags — the same
// shape `mc replicate resync status` decodes.
#[derive(Debug, Clone, serde::Deserialize)]
pub(crate) struct ReplicationResetStatusResponse {
    #[serde(rename = "target", default)]
    pub(crate) targets: Vec<ReplicationResetStatusTarget>,
}

#[derive(Debug, Clone, serde::Deserialize)]
pub(crate) struct ReplicationResetStatusTarget {
    #[serde(rename = "arn", default)]
    pub(crate) arn: String,
    #[serde(rename = "resetid", default)]
    pub(crate) reset_id: String,
    #[serde(rename = "resyncStatus", default)]
    pub(crate) status: String,
    #[serde(rename = "replicationCount", default)]
    pub(crate) replicated_count: i64,
    #[serde(rename = "object", default)]
    pub(crate) object: String,
}

pub(crate) struct ReplicationTargetOptions<'a> {
    pub(crate) endpoint: &'a str,
    pub(crate) access_key: &'a str,
    pub(crate) secret_key: &'a str,
    pub(crate) target_bucket: &'a str,
    pub(crate) secure: bool,
    pub(crate) skip_tls_verify: bool,
    pub(crate) ca_cert_pem: Option<&'a str>,
}

async fn set_replication_target(
    source_env: &RustFSTestEnvironment,
    source_bucket: &str,
    target_env: &RustFSTestEnvironment,
    target_bucket: &str,
) -> Result<String, Box<dyn Error + Send + Sync>> {
    let ca_cert_pem = target_env.tls_certificate_pem();
    set_replication_target_with_options(
        source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target_env.address,
            access_key: &target_env.access_key,
            secret_key: &target_env.secret_key,
            target_bucket,
            secure: ca_cert_pem.is_some(),
            skip_tls_verify: false,
            ca_cert_pem,
        },
    )
    .await
}

pub(crate) async fn set_replication_target_with_options(
    source_env: &RustFSTestEnvironment,
    source_bucket: &str,
    options: ReplicationTargetOptions<'_>,
) -> Result<String, Box<dyn Error + Send + Sync>> {
    let scheme = if options.secure { "https" } else { "http" };
    let mut body = serde_json::json!({
        "source": { "provider": "S3", "endpoint": format!("{scheme}://{}", options.endpoint), "bucket": options.target_bucket },
        "credentials": { "accessKey": options.access_key, "secretKey": options.secret_key },
        "options": { "skipTlsVerify": options.skip_tls_verify }
    });
    if let Some(pem) = options.ca_cert_pem {
        body["options"]["caCertPem"] = serde_json::json!(pem);
    }
    let response = source_env
        .signed_s3_request(
            http::Method::POST,
            &target_collection_url(source_env, source_bucket)?,
            Some(body.to_string()),
            Some("application/json"),
            &http::HeaderMap::new(),
        )
        .await?;
    if response.status() != StatusCode::OK {
        return Err(format!("create replication target failed: {}", response.status()).into());
    }
    let target: serde_json::Value = response.json().await?;
    let arn = target["arn"]
        .as_str()
        .filter(|arn| arn.starts_with("arn:"))
        .ok_or("missing replication target ARN")?;
    if target["name"] != format!("buckets/{source_bucket}/replicationTargets/{arn}") {
        return Err("replication target identity mismatch".into());
    }
    Ok(arn.to_owned())
}

fn target_collection_url(env: &RustFSTestEnvironment, bucket: &str) -> Result<String, Box<dyn Error + Send + Sync>> {
    Ok(format!(
        "{}/rustfs/admin/v5/buckets/{}/replicationTargets",
        env.management_url()?,
        urlencoding::encode(bucket)
    ))
}

async fn replication_targets(
    env: &RustFSTestEnvironment,
    bucket: &str,
) -> Result<Vec<serde_json::Value>, Box<dyn Error + Send + Sync>> {
    let base = target_collection_url(env, bucket)?;
    let client = env.http_client_builder().build()?;
    let mut targets = Vec::new();
    let mut url = base.clone();
    let mut seen = std::collections::HashSet::new();
    loop {
        let response =
            signed_request_with_client(&client, http::Method::GET, &url, &env.access_key, &env.secret_key, None, None).await?;
        let page: serde_json::Value = response.error_for_status()?.json().await?;
        targets.extend(
            page["replicationTargets"]
                .as_array()
                .ok_or("missing replication target list")?
                .iter()
                .cloned(),
        );
        let Some(token) = page["nextPageToken"].as_str().filter(|token| !token.is_empty()) else {
            return Ok(targets);
        };
        if !seen.insert(token.to_owned()) {
            return Err("repeated replication target page token".into());
        }
        url = format!("{base}?pageToken={}", urlencoding::encode(token));
    }
}

async fn delete_replication_target(
    env: &RustFSTestEnvironment,
    bucket: &str,
    arn: &str,
) -> Result<reqwest::Response, Box<dyn Error + Send + Sync>> {
    let targets = replication_targets(env, bucket).await?;
    let etag = targets
        .iter()
        .find(|t| t["arn"] == arn)
        .and_then(|t| t["etag"].as_str())
        .filter(|etag| !etag.is_empty())
        .ok_or("missing target revision")?;
    let url = format!(
        "{}/{}?etag={}",
        target_collection_url(env, bucket)?,
        urlencoding::encode(arn),
        urlencoding::encode(etag)
    );
    signed_request_with_client(
        &env.http_client_builder().build()?,
        http::Method::DELETE,
        &url,
        &env.access_key,
        &env.secret_key,
        None,
        None,
    )
    .await
}

// Upgrade fixtures and V3 wire-error cases deliberately exercise the historical endpoint.
async fn set_legacy_replication_target(
    source_env: &RustFSTestEnvironment,
    source_bucket: &str,
    target_env: &RustFSTestEnvironment,
    target_bucket: &str,
) -> Result<String, Box<dyn Error + Send + Sync>> {
    let ca_cert_pem = target_env.tls_certificate_pem();
    set_legacy_replication_target_with_options(
        source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target_env.address,
            access_key: &target_env.access_key,
            secret_key: &target_env.secret_key,
            target_bucket,
            secure: ca_cert_pem.is_some(),
            skip_tls_verify: false,
            ca_cert_pem,
        },
    )
    .await
}

pub(crate) async fn set_legacy_replication_target_with_options(
    source_env: &RustFSTestEnvironment,
    source_bucket: &str,
    options: ReplicationTargetOptions<'_>,
) -> Result<String, Box<dyn Error + Send + Sync>> {
    let mut body = serde_json::json!({
        "endpoint": options.endpoint,
        "credentials": {
            "accessKey": options.access_key,
            "secretKey": options.secret_key
        },
        "targetbucket": options.target_bucket,
        "secure": options.secure,
        "skipTlsVerify": options.skip_tls_verify,
        "type": "replication"
    });
    if let Some(ca_cert_pem) = options.ca_cert_pem {
        body["caCertPem"] = serde_json::Value::String(ca_cert_pem.to_string());
    }
    let url = format!(
        "{}/rustfs/admin/v3/set-remote-target?bucket={}",
        source_env.admin_url(),
        urlencoding::encode(source_bucket)
    );
    let response = signed_request_with_client(
        &source_env.http_client_builder().build()?,
        http::Method::PUT,
        &url,
        &source_env.access_key,
        &source_env.secret_key,
        Some(body.to_string().into_bytes()),
        Some("application/json"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("set remote target failed: {status} {body}").into());
    }

    let body = response.bytes().await?;
    let arn: String = serde_json::from_slice(&body)?;
    Ok(arn)
}

pub(crate) async fn send_set_replication_target_request(
    source_env: &RustFSTestEnvironment,
    source_bucket: &str,
    update: bool,
    body: serde_json::Value,
) -> Result<reqwest::Response, Box<dyn Error + Send + Sync>> {
    let mut url = format!(
        "{}/rustfs/admin/v3/set-remote-target?bucket={}",
        source_env.admin_url(),
        urlencoding::encode(source_bucket)
    );
    if update {
        url.push_str("&update=true");
    }
    signed_request(
        http::Method::PUT,
        &url,
        &source_env.access_key,
        &source_env.secret_key,
        Some(body.to_string().into_bytes()),
        Some("application/json"),
    )
    .await
}

pub(crate) async fn put_bucket_replication(
    env: &RustFSTestEnvironment,
    bucket: &str,
    target_arn: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    put_bucket_replication_with_delete_statuses(env, bucket, target_arn, "Enabled", None).await
}

pub(crate) async fn put_bucket_replication_with_delete_statuses(
    env: &RustFSTestEnvironment,
    bucket: &str,
    target_arn: &str,
    delete_marker_status: &str,
    version_delete_status: Option<&str>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    put_bucket_replication_with_statuses(env, bucket, target_arn, delete_marker_status, version_delete_status, "Enabled").await
}

async fn put_bucket_replication_with_statuses(
    env: &RustFSTestEnvironment,
    bucket: &str,
    target_arn: &str,
    delete_marker_status: &str,
    version_delete_status: Option<&str>,
    existing_object_status: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let delete_replication = version_delete_status
        .map(|status| format!("<DeleteReplication><Status>{status}</Status></DeleteReplication>"))
        .unwrap_or_default();
    let body = format!(
        r#"<ReplicationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Role></Role>
  <Rule>
    <ID>rule-1</ID>
    <Priority>1</Priority>
    <Status>Enabled</Status>
    <DeleteMarkerReplication>
      <Status>{delete_marker_status}</Status>
    </DeleteMarkerReplication>
    {delete_replication}
    <ExistingObjectReplication>
      <Status>{existing_object_status}</Status>
    </ExistingObjectReplication>
    <Destination>
      <Bucket>{target_arn}</Bucket>
    </Destination>
  </Rule>
</ReplicationConfiguration>"#
    );
    let url = format!("{}/{bucket}?replication", env.url);
    let response = signed_request_with_client(
        &env.http_client_builder().build()?,
        http::Method::PUT,
        &url,
        &env.access_key,
        &env.secret_key,
        Some(body.into_bytes()),
        Some("application/xml"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("put bucket replication failed: {status} {body}").into());
    }

    Ok(())
}

async fn put_bucket_replication_rules(
    env: &RustFSTestEnvironment,
    bucket: &str,
    target_arns: &[&str],
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let rules: Vec<(&str, &str)> = target_arns.iter().map(|arn| (*arn, "Enabled")).collect();
    put_bucket_replication_rules_with_status(env, bucket, &rules).await
}

/// One rule per `(target ARN, rule status)`, in priority order.
async fn put_bucket_replication_rules_with_status(
    env: &RustFSTestEnvironment,
    bucket: &str,
    target_rules: &[(&str, &str)],
) -> Result<(), Box<dyn Error + Send + Sync>> {
    put_bucket_replication_target_rules(env, bucket, target_rules, false).await
}

/// One rule per `(target ARN, rule status)`, each replicating delete markers
/// and, with `version_deletes`, permanent version deletes.
async fn put_bucket_replication_target_rules(
    env: &RustFSTestEnvironment,
    bucket: &str,
    target_rules: &[(&str, &str)],
    version_deletes: bool,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let delete_replication = if version_deletes {
        "<DeleteReplication><Status>Enabled</Status></DeleteReplication>"
    } else {
        ""
    };
    let mut rules = String::new();
    for (idx, (target_arn, rule_status)) in target_rules.iter().enumerate() {
        rules.push_str(&format!(
            r#"
  <Rule>
    <ID>rule-{}</ID>
    <Priority>{}</Priority>
    <Status>{}</Status>
    <DeleteMarkerReplication>
      <Status>Enabled</Status>
    </DeleteMarkerReplication>
    {}
    <ExistingObjectReplication>
      <Status>Enabled</Status>
    </ExistingObjectReplication>
    <Destination>
      <Bucket>{}</Bucket>
    </Destination>
  </Rule>"#,
            idx + 1,
            idx + 1,
            rule_status,
            delete_replication,
            target_arn
        ));
    }

    let body = format!(
        r#"<ReplicationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Role></Role>{rules}
</ReplicationConfiguration>"#
    );
    let url = format!("{}/{bucket}?replication", env.url);
    let response = signed_request(
        http::Method::PUT,
        &url,
        &env.access_key,
        &env.secret_key,
        Some(body.into_bytes()),
        Some("application/xml"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("put bucket replication with multiple rules failed: {status} {body}").into());
    }

    Ok(())
}

pub(crate) async fn delete_bucket_replication(
    env: &RustFSTestEnvironment,
    bucket: &str,
) -> Result<reqwest::Response, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/{bucket}?replication", env.url);
    signed_request(http::Method::DELETE, &url, &env.access_key, &env.secret_key, None, None).await
}

async fn get_bucket_replication(
    env: &RustFSTestEnvironment,
    bucket: &str,
) -> Result<reqwest::Response, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/{bucket}?replication", env.url);
    signed_request(http::Method::GET, &url, &env.access_key, &env.secret_key, None, None).await
}

pub(crate) async fn enable_bucket_versioning(
    env: &RustFSTestEnvironment,
    bucket: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    set_bucket_versioning(env, bucket, BucketVersioningStatus::Enabled).await
}

async fn set_bucket_versioning(
    env: &RustFSTestEnvironment,
    bucket: &str,
    status: BucketVersioningStatus,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let client = env.create_s3_client();
    client
        .put_bucket_versioning()
        .bucket(bucket)
        .versioning_configuration(VersioningConfiguration::builder().status(status).build())
        .send()
        .await?;
    Ok(())
}

fn insecure_https_client() -> Result<reqwest::Client, Box<dyn Error + Send + Sync>> {
    Ok(reqwest::Client::builder()
        .no_proxy()
        .danger_accept_invalid_certs(true)
        .build()?)
}

fn trusted_https_client(ca_cert_pem: &str) -> Result<reqwest::Client, Box<dyn Error + Send + Sync>> {
    let ca_cert = reqwest::Certificate::from_pem(ca_cert_pem.as_bytes())?;
    Ok(reqwest::Client::builder().no_proxy().add_root_certificate(ca_cert).build()?)
}

async fn new_replication_source_env() -> Result<RustFSTestEnvironment, Box<dyn Error + Send + Sync>> {
    // Reuse the shared harness's portable temp-dir/port setup. This previously built
    // a bespoke `/private/tmp/...` path, which only exists on macOS and is unwritable
    // on the Linux CI runner, so the HTTPS-target tests failed before starting RustFS.
    RustFSTestEnvironment::new_with_management().await
}

async fn start_legacy_replication_source() -> Result<RustFSTestEnvironment, Box<dyn Error + Send + Sync>> {
    // Legacy join must use the TLS settings in PeerSite, not an independent management CA.
    let mut env = RustFSTestEnvironment::new().await?;
    let address = env.allocate_management_address().await?;
    let mut legacy = LOOPBACK_REPLICATION_TARGET_ENV.to_vec();
    legacy.push(("RUSTFS_CONSOLE_ADDRESS", address.as_str()));
    legacy.push(("RUSTFS_ADMIN_LEGACY_ON_S3", "true"));
    env.start_rustfs_server_with_env(vec![], &legacy).await?;
    Ok(env)
}

async fn new_replication_https_target_env() -> Result<RustFSTestEnvironment, Box<dyn Error + Send + Sync>> {
    let mut env = RustFSTestEnvironment::new().await?;
    let public_ip = local_ip().map_err(|err| std::io::Error::other(format!("resolve local IP failed: {err}")))?;
    let port = env
        .address
        .rsplit(':')
        .next()
        .ok_or_else(|| std::io::Error::other("target env address missing port"))?
        .to_string();
    env.address = format!("0.0.0.0:{port}");
    env.url = format!("https://{public_ip}:{port}");
    Ok(env)
}

async fn generate_self_signed_tls_material(tls_dir: &Path, additional_san: &str) -> Result<(), Box<dyn Error + Send + Sync>> {
    fs::create_dir_all(tls_dir).await?;
    let cert = generate_simple_self_signed(vec!["localhost".to_string(), "127.0.0.1".to_string(), additional_san.to_string()])?;
    fs::write(tls_dir.join("rustfs_cert.pem"), cert.cert.pem()).await?;
    fs::write(tls_dir.join("rustfs_key.pem"), cert.signing_key.serialize_pem()).await?;
    Ok(())
}

fn test_certificate_params(common_name: &str) -> CertificateParams {
    let mut params = CertificateParams::default();
    let issued_at = OffsetDateTime::now_utc() - TimeDuration::minutes(5);
    params.not_before = issued_at;
    params.not_after = issued_at + TimeDuration::days(1);
    params.distinguished_name.push(DnType::CountryName, "US");
    params.distinguished_name.push(DnType::OrganizationName, "RustFS");
    params.distinguished_name.push(DnType::CommonName, common_name);
    params
}

async fn generate_private_ca_tls_material(tls_dir: &Path, additional_san: &str) -> Result<String, Box<dyn Error + Send + Sync>> {
    fs::create_dir_all(tls_dir).await?;

    let ca_key = KeyPair::generate()?;
    let mut ca_params = test_certificate_params("RustFS Replication Test CA");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let ca = CertifiedIssuer::self_signed(ca_params, ca_key)?;

    let server_key = KeyPair::generate()?;
    let mut server_params = test_certificate_params("localhost");
    server_params.is_ca = IsCa::ExplicitNoCa;
    server_params.key_usages = vec![KeyUsagePurpose::DigitalSignature, KeyUsagePurpose::KeyEncipherment];
    server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    server_params
        .subject_alt_names
        .push(SanType::DnsName("localhost".try_into()?));
    server_params
        .subject_alt_names
        .push(SanType::IpAddress("127.0.0.1".parse::<IpAddr>()?));
    match additional_san.parse::<IpAddr>() {
        Ok(ip) => server_params.subject_alt_names.push(SanType::IpAddress(ip)),
        Err(_) => server_params
            .subject_alt_names
            .push(SanType::DnsName(additional_san.try_into()?)),
    }

    let server_cert = server_params.signed_by(&server_key, &ca)?;
    let ca_cert_pem = ca.pem();
    fs::write(tls_dir.join("rustfs_cert.pem"), server_cert.pem()).await?;
    fs::write(tls_dir.join("rustfs_key.pem"), server_key.serialize_pem()).await?;
    fs::write(tls_dir.join("ca.crt"), &ca_cert_pem).await?;

    Ok(ca_cert_pem)
}

async fn start_https_rustfs_server(env: &mut RustFSTestEnvironment, tls_dir: &Path) -> Result<(), Box<dyn Error + Send + Sync>> {
    let binary_path = rustfs_binary_path();
    let process = Command::new(&binary_path)
        .env("RUST_LOG", "rustfs=info,rustfs_notify=debug")
        .env("RUSTFS_TLS_PATH", tls_dir)
        .env("RUSTFS_ADMIN_LEGACY_ON_S3", "true")
        .env("RUSTFS_CONSOLE_ENABLE", "false")
        .env("RUSTFS_CONSOLE_ADDRESS", env.allocate_management_address().await?)
        .env("RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET", "true")
        .args([
            "--address",
            &env.address,
            "--access-key",
            &env.access_key,
            "--secret-key",
            &env.secret_key,
            &env.temp_dir,
        ])
        .spawn()?;
    env.process = Some(process);
    Ok(())
}

async fn wait_for_https_server_ready(
    client: &reqwest::Client,
    env: &RustFSTestEnvironment,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let url = format!("{}/", env.url);

    for _ in 0..60 {
        match signed_request_with_client(client, http::Method::GET, &url, &env.access_key, &env.secret_key, None, None).await {
            Ok(response) if response.status().is_success() => return Ok(()),
            Ok(_) | Err(_) => sleep(Duration::from_millis(500)).await,
        }
    }

    Err("RustFS HTTPS server failed to become ready within 30 seconds".into())
}

fn assert_untrusted_site_peer_rejected(error: &str, target_url: &str) {
    let error_lower = error.to_ascii_lowercase();
    let certificate_error =
        error.contains("400 Bad Request") && (error_lower.contains("tls") || error_lower.contains("certificate"));
    let https_connect_error =
        error.contains("500 Internal Server Error") && error_lower.contains("failed (connect)") && error.contains(target_url);

    assert!(certificate_error || https_connect_error, "unexpected untrusted HTTPS peer error: {error}");
}

async fn ensure_https_bucket_exists(
    client: &reqwest::Client,
    env: &RustFSTestEnvironment,
    bucket: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let bucket_url = format!("{}/{bucket}/", env.url);
    let response =
        signed_request_with_client(client, http::Method::HEAD, &bucket_url, &env.access_key, &env.secret_key, None, None).await?;

    if response.status() == StatusCode::OK {
        return Ok(());
    }

    let response = signed_request_with_client(
        client,
        http::Method::PUT,
        &bucket_url,
        &env.access_key,
        &env.secret_key,
        Some(Vec::new()),
        None,
    )
    .await?;
    match response.status() {
        StatusCode::OK | StatusCode::CONFLICT => Ok(()),
        status => Err(format!("unexpected HTTPS bucket setup status: {status}").into()),
    }
}

async fn enable_bucket_versioning_over_https(
    client: &reqwest::Client,
    env: &RustFSTestEnvironment,
    bucket: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let body = r#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#;
    let url = format!("{}/{bucket}?versioning", env.url);
    let response = signed_request_with_client(
        client,
        http::Method::PUT,
        &url,
        &env.access_key,
        &env.secret_key,
        Some(body.as_bytes().to_vec()),
        Some("application/xml"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("enable HTTPS bucket versioning failed: {status} {body}").into());
    }

    Ok(())
}

async fn wait_for_replicated_object_over_https(
    client: &reqwest::Client,
    env: &RustFSTestEnvironment,
    bucket: &str,
    key: &str,
    expected_body: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let url = format!("{}/{bucket}/{key}", env.url);

    loop {
        let response =
            signed_request_with_client(client, http::Method::GET, &url, &env.access_key, &env.secret_key, None, None).await?;

        match response.status() {
            StatusCode::OK => {
                let body = response.text().await?;
                if body == expected_body {
                    return Ok(());
                }
                return Err(format!("replicated HTTPS object body mismatch: expected {expected_body}, got {body}").into());
            }
            StatusCode::NOT_FOUND if tokio::time::Instant::now() < deadline => {
                sleep(Duration::from_secs(1)).await;
            }
            status if tokio::time::Instant::now() < deadline => {
                let body = response.text().await.unwrap_or_default();
                if body.contains("NoSuchKey") || body.contains("NoSuchBucket") || body.contains("NotFound") {
                    sleep(Duration::from_secs(1)).await;
                    continue;
                }
                return Err(format!("unexpected HTTPS replication read status: {status} {body}").into());
            }
            status => {
                let body = response.text().await.unwrap_or_default();
                return Err(format!("HTTPS replicated object was not readable in time: {status} {body}").into());
            }
        }
    }
}

fn create_user_s3_client(env: &RustFSTestEnvironment, access_key: &str, secret_key: &str) -> Client {
    env.create_s3_client_with_credentials(access_key, secret_key)
}

// These compatibility cases publish IAM after enabling site replication.
// V5 explicitly rejects IAM publication on an active site replication group.
async fn seed_federated_iam(
    env: &RustFSTestEnvironment,
    policy_name: &str,
    policy: &serde_json::Value,
    username: &str,
    secret: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    admin_ok(
        env,
        http::Method::PUT,
        &format!("/rustfs/admin/v3/add-canned-policy?name={policy_name}"),
        Some(policy.to_string()),
    )
    .await?;
    admin_ok(
        env,
        http::Method::PUT,
        &format!("/rustfs/admin/v3/add-user?accessKey={username}"),
        Some(serde_json::json!({"secretKey":secret,"status":"enabled"}).to_string()),
    )
    .await?;
    Ok(())
}

async fn admin_update_group_members(
    env: &RustFSTestEnvironment,
    group_name: &str,
    members: &[&str],
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/update-group-members", env.admin_url());
    let body = serde_json::json!({
        "group": group_name,
        "members": members,
        "isRemove": false,
        "groupStatus": "enabled"
    });
    let response = signed_request(
        http::Method::PUT,
        &url,
        &env.access_key,
        &env.secret_key,
        Some(body.to_string().into_bytes()),
        Some("application/json"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("update group members failed: {status} {body}").into());
    }

    Ok(())
}

async fn admin_attach_policy_to_group(
    env: &RustFSTestEnvironment,
    policy_name: &str,
    group_name: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let url = format!(
        "{}/rustfs/admin/v3/set-user-or-group-policy?policyName={}&userOrGroup={}&isGroup=true",
        env.admin_url(),
        policy_name,
        group_name
    );
    let response = signed_request(http::Method::PUT, &url, &env.access_key, &env.secret_key, Some(Vec::new()), None).await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("attach policy to group failed: {status} {body}").into());
    }

    Ok(())
}

async fn wait_for_replicated_object(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
    expected_body: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);

    loop {
        match client.get_object().bucket(bucket).key(key).send().await {
            Ok(output) => {
                let body = output.body.collect().await?.into_bytes();
                let body = String::from_utf8(body.to_vec())?;
                if body == expected_body {
                    return Ok(());
                }
                return Err(format!("replicated object body mismatch: expected {expected_body}, got {body}").into());
            }
            Err(_err) if tokio::time::Instant::now() < deadline => {
                sleep(Duration::from_secs(1)).await;
                continue;
            }
            Err(err) => return Err(err.into()),
        }
    }
}

async fn wait_for_replicated_sha256(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
    expected_sha256: [u8; 32],
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);

    loop {
        match client.get_object().bucket(bucket).key(key).send().await {
            Ok(output) => {
                let body = output.body.collect().await?.into_bytes();
                let actual_sha256: [u8; 32] = Sha256::digest(&body).into();
                if actual_sha256 == expected_sha256 {
                    return Ok(());
                }
                return Err(
                    format!("replicated object SHA-256 mismatch: expected {expected_sha256:?}, got {actual_sha256:?}").into(),
                );
            }
            Err(_err) if tokio::time::Instant::now() < deadline => {
                sleep(Duration::from_secs(1)).await;
                continue;
            }
            Err(err) => return Err(err.into()),
        }
    }
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ReplicatedVersion {
    key: String,
    version_id: String,
    delete_marker: bool,
    is_latest: bool,
    last_modified: (i64, u32),
    e_tag: Option<String>,
}

async fn list_replication_state(client: &Client, bucket: &str) -> Result<Vec<ReplicatedVersion>, Box<dyn Error + Send + Sync>> {
    let mut state = Vec::new();
    let mut key_marker = None;
    let mut version_id_marker = None;

    loop {
        let output = client
            .list_object_versions()
            .bucket(bucket)
            .set_key_marker(key_marker)
            .set_version_id_marker(version_id_marker)
            .send()
            .await?;

        for version in output.versions() {
            let last_modified = version.last_modified().ok_or("listed object version omitted LastModified")?;
            state.push(ReplicatedVersion {
                key: version.key().ok_or("listed object version omitted key")?.to_string(),
                version_id: version
                    .version_id()
                    .ok_or("listed object version omitted version ID")?
                    .to_string(),
                delete_marker: false,
                is_latest: version.is_latest().unwrap_or(false),
                last_modified: (last_modified.secs(), last_modified.subsec_nanos()),
                e_tag: Some(version.e_tag().ok_or("listed object version omitted ETag")?.to_string()),
            });
        }
        for marker in output.delete_markers() {
            let last_modified = marker.last_modified().ok_or("listed delete marker omitted LastModified")?;
            state.push(ReplicatedVersion {
                key: marker.key().ok_or("listed delete marker omitted key")?.to_string(),
                version_id: marker
                    .version_id()
                    .ok_or("listed delete marker omitted version ID")?
                    .to_string(),
                delete_marker: true,
                is_latest: marker.is_latest().unwrap_or(false),
                last_modified: (last_modified.secs(), last_modified.subsec_nanos()),
                e_tag: None,
            });
        }

        if output.is_truncated() != Some(true) {
            break;
        }
        key_marker = Some(
            output
                .next_key_marker()
                .ok_or("truncated version listing omitted next key marker")?
                .to_string(),
        );
        version_id_marker = output.next_version_id_marker().map(str::to_string);
    }

    state.sort();
    Ok(state)
}

async fn assert_replication_converged(
    source_client: &Client,
    source_bucket: &str,
    target_client: &Client,
    target_bucket: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut consecutive_matches = 0;

    loop {
        let source = list_replication_state(source_client, source_bucket).await?;
        let target = list_replication_state(target_client, target_bucket).await?;
        if source == target {
            consecutive_matches += 1;
            if consecutive_matches == 2 {
                return Ok(());
            }
        } else {
            consecutive_matches = 0;
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("replication did not converge in time; source={source:?}, target={target:?}").into());
        }
        sleep(Duration::from_millis(250)).await;
    }
}

async fn wait_for_replication_state<F>(
    client: &Client,
    bucket: &str,
    description: &str,
    predicate: F,
) -> Result<Vec<ReplicatedVersion>, Box<dyn Error + Send + Sync>>
where
    F: Fn(&[ReplicatedVersion]) -> bool,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let state = list_replication_state(client, bucket).await?;
        if predicate(&state) {
            return Ok(state);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("{description}; last target state: {state:?}").into());
        }
        sleep(Duration::from_millis(250)).await;
    }
}

async fn assert_replication_key_absent(
    client: &Client,
    bucket: &str,
    key: &str,
    observation: Duration,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + observation;
    loop {
        let state = list_replication_state(client, bucket).await?;
        assert!(
            state.iter().all(|entry| entry.key != key),
            "unexpected replicated key {bucket}/{key}: {state:?}"
        );
        if tokio::time::Instant::now() >= deadline {
            return Ok(());
        }
        sleep(Duration::from_millis(250)).await;
    }
}

async fn get_version_body(
    client: &Client,
    bucket: &str,
    key: &str,
    version_id: &str,
) -> Result<Vec<u8>, Box<dyn Error + Send + Sync>> {
    Ok(client
        .get_object()
        .bucket(bucket)
        .key(key)
        .version_id(version_id)
        .send()
        .await?
        .body
        .collect()
        .await?
        .into_bytes()
        .to_vec())
}

/// Poll the source object until it reports a not-yet-replicated status.
///
/// A source object with a reachable replication config carries an
/// `x-amz-replication-status` header (surfaced by the SDK as
/// `replication_status()`). While the target is down it must read `PENDING` or
/// `FAILED`; it can never be `COMPLETED`. Used by the failure-recovery tests to
/// prove the outage was actually observed before recovery is driven.
async fn wait_for_source_replication_pending_or_failed(
    client: &Client,
    bucket: &str,
    key: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let head = client.head_object().bucket(bucket).key(key).send().await?;
        match head.replication_status().map(|status| status.as_str()) {
            Some("PENDING") | Some("FAILED") => return Ok(()),
            other => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(format!("source object {key} never reported PENDING/FAILED; last status={other:?}").into());
                }
                sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

async fn wait_for_source_replication_status(client: &Client, bucket: &str, key: &str, expected: &str, ssec: bool) -> TestResult {
    let customer_key = BASE64_STANDARD.encode_to_string(REPL17_SSEC_KEY);
    let customer_key_md5 = sse_customer_key_md5_base64(REPL17_SSEC_KEY);
    let wait = async {
        loop {
            let request = client.head_object().bucket(bucket).key(key);
            let head = if ssec {
                request
                    .sse_customer_algorithm("AES256")
                    .sse_customer_key(&customer_key)
                    .sse_customer_key_md5(&customer_key_md5)
                    .send()
                    .await?
            } else {
                request.send().await?
            };
            if head.replication_status().map(|status| status.as_str()) == Some(expected) {
                return Ok(());
            }
            sleep(Duration::from_millis(200)).await;
        }
    };

    match timeout(Duration::from_secs(30), wait).await {
        Ok(result) => result,
        Err(_) => Err(format!("source object {key} did not reach replication status {expected} within 30 seconds").into()),
    }
}

async fn wait_for_replication_failure_event_stream<S, E>(stream: S, expected_key: &str, max_wait: Duration) -> TestResult
where
    S: Stream<Item = Result<Bytes, E>>,
    E: Error + Send + Sync + 'static,
{
    let wait = async {
        futures::pin_mut!(stream);
        let mut pending = Vec::new();
        loop {
            let Some(chunk) = stream.next().await else {
                return Err("replication failure event stream ended before the expected event".into());
            };
            let chunk = chunk.map_err(|err| -> Box<dyn Error + Send + Sync> { Box::new(err) })?;
            if chunk.is_empty() {
                continue;
            }
            if pending.len().saturating_add(chunk.len()) > REPLICATION_EVENT_MAX_BUFFER_BYTES {
                return Err("replication failure event buffer exceeded 1 MiB".into());
            }
            pending.extend_from_slice(&chunk);

            while let Some(newline) = pending.iter().position(|byte| *byte == b'\n') {
                let line = pending.drain(..=newline).collect::<Vec<_>>();
                let payload = std::str::from_utf8(&line)?.trim();
                if payload.is_empty() {
                    continue;
                }
                let envelope: serde_json::Value = serde_json::from_str(payload)?;
                let Some(records) = envelope["Records"].as_array() else {
                    continue;
                };
                for record in records {
                    let Some(object_key) = record["s3"]["object"]["key"].as_str() else {
                        continue;
                    };
                    let form_decoded_key = object_key.replace('+', " ");
                    let object_key = urlencoding::decode(&form_decoded_key)
                        .map(|decoded| decoded.into_owned())
                        .unwrap_or_else(|_| object_key.to_string());
                    if object_key == expected_key && record["eventName"].as_str() == Some(REPLICATION_FAILED_EVENT) {
                        return Ok(());
                    }
                }
            }
        }
    };

    match timeout(max_wait, wait).await {
        Ok(result) => result,
        Err(_) => Err(format!("replication failure event for {expected_key} was not received within {max_wait:?}").into()),
    }
}

fn target_history_contains_key(output: &ListObjectVersionsOutput, key: &str) -> bool {
    output.versions().iter().any(|version| version.key() == Some(key))
        || output.delete_markers().iter().any(|marker| marker.key() == Some(key))
}

async fn assert_failed_replication_stays_absent_for(
    source_client: &Client,
    source_bucket: &str,
    target_client: &Client,
    target_bucket: &str,
    key: &str,
    ssec: bool,
    duration: Duration,
) -> TestResult {
    let customer_key = BASE64_STANDARD.encode_to_string(REPL17_SSEC_KEY);
    let customer_key_md5 = sse_customer_key_md5_base64(REPL17_SSEC_KEY);
    let wait = async {
        let deadline = tokio::time::Instant::now() + duration;
        loop {
            let source_request = source_client.head_object().bucket(source_bucket).key(key);
            let source = if ssec {
                source_request
                    .sse_customer_algorithm("AES256")
                    .sse_customer_key(&customer_key)
                    .sse_customer_key_md5(&customer_key_md5)
                    .send()
                    .await?
            } else {
                source_request.send().await?
            };
            if source.replication_status().map(|status| status.as_str()) != Some("FAILED") {
                return Err(format!("source replication status for {source_bucket}/{key} did not remain FAILED").into());
            }

            let output = target_client
                .list_object_versions()
                .bucket(target_bucket)
                .prefix(key)
                .send()
                .await?;
            if target_history_contains_key(&output, key) {
                return Err(format!("failed replication created target history for {target_bucket}/{key}").into());
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(());
            }
            sleep(Duration::from_millis(250)).await;
        }
    };

    match timeout(duration + Duration::from_secs(5), wait).await {
        Ok(result) => result,
        Err(_) => Err(format!("timed out while checking failed replication stability for {target_bucket}/{key}").into()),
    }
}

async fn build_sse_replication_pair(
    label: &str,
    source_kms: bool,
    target_kms: bool,
) -> Result<(RustFSTestEnvironment, RustFSTestEnvironment, String, String), Box<dyn Error + Send + Sync>> {
    let source_env = RustFSTestEnvironment::new_with_management().await?;
    let target_env = RustFSTestEnvironment::new_with_management().await?;
    configure_sse_replication_pair(label, source_env, target_env, source_kms, target_kms).await
}

async fn new_https_replication_env() -> Result<RustFSTestEnvironment, Box<dyn Error + Send + Sync>> {
    RustFSTestEnvironment::new_https().await?.with_management().await
}

async fn build_ssec_replication_pair(
    label: &str,
) -> Result<(RustFSTestEnvironment, RustFSTestEnvironment, String, String), Box<dyn Error + Send + Sync>> {
    let source_env = new_https_replication_env().await?;
    let target_env = new_https_replication_env().await?;
    configure_sse_replication_pair(label, source_env, target_env, false, false).await
}

async fn configure_sse_replication_pair(
    label: &str,
    mut source_env: RustFSTestEnvironment,
    mut target_env: RustFSTestEnvironment,
    source_kms: bool,
    target_kms: bool,
) -> Result<(RustFSTestEnvironment, RustFSTestEnvironment, String, String), Box<dyn Error + Send + Sync>> {
    let source_kms_key_dir = format!("{}/kms-keys", source_env.temp_dir);
    let target_kms_key_dir = format!("{}/kms-keys", target_env.temp_dir);
    if source_kms {
        fs::create_dir_all(&source_kms_key_dir).await?;
        create_key_with_specific_id(&source_kms_key_dir, REPL17_KMS_KEY_ID).await?;
    }
    // The two sites share a key id but never key material: each side generates
    // its own key, which is exactly the independent-KMS topology managed-SSE
    // replication must survive (target re-encrypts with its own envelope).
    if target_kms {
        fs::create_dir_all(&target_kms_key_dir).await?;
        create_key_with_specific_id(&target_kms_key_dir, REPL17_KMS_KEY_ID).await?;
    }

    let mut source_process_env = replication_fast_env();
    source_process_env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_process_env.extend_from_slice(FAST_SCANNER_ENV);
    source_process_env.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    if source_kms {
        source_process_env.extend_from_slice(&[
            ("RUSTFS_KMS_ENABLE", "true"),
            ("RUSTFS_KMS_BACKEND", "local"),
            ("RUSTFS_KMS_KEY_DIR", source_kms_key_dir.as_str()),
            ("RUSTFS_KMS_DEFAULT_KEY_ID", REPL17_KMS_KEY_ID),
            ("RUSTFS_KMS_ALLOW_INSECURE_DEV_DEFAULTS", "true"),
            // Per-key KMS authorization is on so this contract is pinned in the
            // configuration replication ships with: the replication worker
            // carries no request identity and must stay exempt.
            ("RUSTFS_KMS_ENFORCE_SSE_KEY_POLICY", "true"),
        ]);
    }
    source_env.start_rustfs_server_with_env(vec![], &source_process_env).await?;

    let mut target_process_env = vec![("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")];
    if target_kms {
        target_process_env.extend_from_slice(&[
            ("RUSTFS_KMS_ENABLE", "true"),
            ("RUSTFS_KMS_BACKEND", "local"),
            ("RUSTFS_KMS_KEY_DIR", target_kms_key_dir.as_str()),
            ("RUSTFS_KMS_DEFAULT_KEY_ID", REPL17_KMS_KEY_ID),
            ("RUSTFS_KMS_ALLOW_INSECURE_DEV_DEFAULTS", "true"),
            ("RUSTFS_KMS_ENFORCE_SSE_KEY_POLICY", "true"),
        ]);
    }
    target_env
        .start_rustfs_server_without_cleanup_with_env(&target_process_env)
        .await?;

    let source_bucket = format!("repl17-{label}-src");
    let target_bucket = format!("repl17-{label}-dst");
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    source_client.create_bucket().bucket(&source_bucket).send().await?;
    target_client.create_bucket().bucket(&target_bucket).send().await?;
    enable_bucket_versioning(&source_env, &source_bucket).await?;
    enable_bucket_versioning(&target_env, &target_bucket).await?;
    let target_arn = set_replication_target(&source_env, &source_bucket, &target_env, &target_bucket).await?;
    put_bucket_replication(&source_env, &source_bucket, &target_arn).await?;

    Ok((source_env, target_env, source_bucket, target_bucket))
}

async fn assert_managed_sse_replicates_and_reencrypts(label: &str, kms: bool) -> TestResult {
    let (source_env, target_env, source_bucket, target_bucket) = build_sse_replication_pair(label, true, true).await?;
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let key = format!("{label}-contract.txt");
    let body = format!("repl-17 {label} payload").into_bytes();

    let encryption = if kms {
        ServerSideEncryption::AwsKms
    } else {
        ServerSideEncryption::Aes256
    };
    let request = source_client
        .put_object()
        .bucket(&source_bucket)
        .key(&key)
        .body(ByteStream::from(body.clone()))
        .server_side_encryption(encryption.clone());
    let request = if kms {
        request.ssekms_key_id(REPL17_KMS_KEY_ID)
    } else {
        request
    };
    request.send().await?;

    let source = source_client.get_object().bucket(&source_bucket).key(&key).send().await?;
    assert_eq!(source.server_side_encryption(), Some(&encryption));
    let source_etag = source.e_tag().map(str::to_string);
    assert_eq!(source.body.collect().await?.into_bytes().as_ref(), body.as_slice());

    wait_for_source_replication_status(&source_client, &source_bucket, &key, "COMPLETED", false).await?;

    // The target sits on an independent KMS (same key id, different material),
    // so a successful plain GET proves the replica's envelope belongs to the
    // target's KMS: a forwarded source envelope could never unwrap here.
    let replica = target_client.get_object().bucket(&target_bucket).key(&key).send().await?;
    assert_eq!(replica.server_side_encryption(), Some(&encryption));
    let replica_version_id = replica.version_id().map(str::to_string);
    let replica_etag = replica.e_tag().map(str::to_string);
    assert_eq!(replica.body.collect().await?.into_bytes().as_ref(), body.as_slice());

    // The replica must keep the source ETag; otherwise every replication HEAD
    // comparison sees a mismatch and re-replicates the object forever.
    assert_eq!(replica_etag, source_etag, "replica ETag must match the source ETag");

    // Spanning several fast-scanner cycles, the replica must stay the same
    // version: a second version appearing here means the ETag comparison did
    // not converge and the scanner is re-driving the object.
    sleep(Duration::from_secs(5)).await;
    let versions = target_client
        .list_object_versions()
        .bucket(&target_bucket)
        .prefix(&key)
        .send()
        .await?;
    let replica_versions: Vec<_> = versions.versions().iter().filter(|v| v.key() == Some(key.as_str())).collect();
    assert_eq!(replica_versions.len(), 1, "replica must not accumulate versions from re-replication");
    assert_eq!(
        replica_versions[0].version_id().map(str::to_string),
        replica_version_id,
        "replica version must stay stable across scanner cycles"
    );

    Ok(())
}

async fn wait_for_source_delete_marker_replication_failed(
    env: &RustFSTestEnvironment,
    bucket: &str,
    key: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let url = format!(
        "{}/rustfs/admin/v3/replication/diff?bucket={}&prefix={}",
        env.admin_url(),
        urlencoding::encode(bucket),
        urlencoding::encode(key)
    );

    loop {
        let response = signed_request(http::Method::POST, &url, &env.access_key, &env.secret_key, None, None).await?;
        if response.status() != StatusCode::OK {
            return Err(format!("replication diff failed with status {}", response.status()).into());
        }
        // The default diff response is a madmin-style stream of bare DiffInfo
        // JSON documents (one per line) with no envelope; assert the envelope
        // is gone so an aggregate-shaped regression fails loudly here.
        let body = response.text().await?;
        let entries = body
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(serde_json::from_str::<serde_json::Value>)
            .collect::<Result<Vec<_>, _>>()?;
        for entry in &entries {
            if entry.get("Entries").is_some() {
                return Err(format!("replication diff must stream bare DiffInfo documents, got envelope: {entry}").into());
            }
        }
        let failed = entries.iter().any(|entry| {
            entry["object"].as_str() == Some(key)
                && entry["deletemarker"].as_bool() == Some(true)
                && entry["rStatus"].as_str() == Some("FAILED")
        });
        if failed {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("source delete marker {key} never reported FAILED; last diff={body}").into());
        }
        sleep(Duration::from_millis(200)).await;
    }
}

/// Return the `LastModified` of the (single) delete marker for `key`, if present.
async fn delete_marker_last_modified(
    client: &Client,
    bucket: &str,
    key: &str,
) -> Result<Option<aws_sdk_s3::primitives::DateTime>, Box<dyn Error + Send + Sync>> {
    let output = client.list_object_versions().bucket(bucket).prefix(key).send().await?;
    Ok(output
        .delete_markers()
        .iter()
        .filter(|marker| marker.key() == Some(key))
        .find_map(|marker| marker.last_modified().cloned()))
}

/// Poll the target until a delete marker for `key` appears, returning its mtime.
async fn wait_for_target_delete_marker(
    client: &Client,
    bucket: &str,
    key: &str,
) -> Result<aws_sdk_s3::primitives::DateTime, Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(mtime) = delete_marker_last_modified(client, bucket, key).await? {
            return Ok(mtime);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("target never received a delete marker for {key}").into());
        }
        sleep(Duration::from_millis(250)).await;
    }
}

async fn run_replication_check(
    env: &RustFSTestEnvironment,
    bucket: &str,
) -> Result<reqwest::Response, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/{bucket}?replication-check", env.url);
    signed_request(http::Method::GET, &url, &env.access_key, &env.secret_key, None, None).await
}

async fn remove_replication_target(
    env: &RustFSTestEnvironment,
    bucket: &str,
    arn: &str,
) -> Result<reqwest::Response, Box<dyn Error + Send + Sync>> {
    let url = format!(
        "{}/rustfs/admin/v3/remove-remote-target?bucket={}&arn={}",
        env.admin_url(),
        urlencoding::encode(bucket),
        urlencoding::encode(arn)
    );
    signed_request(http::Method::DELETE, &url, &env.access_key, &env.secret_key, None, None).await
}

async fn remove_replication_target_request(
    env: &RustFSTestEnvironment,
    bucket: Option<&str>,
    arn: Option<&str>,
) -> Result<reqwest::Response, Box<dyn Error + Send + Sync>> {
    let mut url = format!("{}/rustfs/admin/v3/remove-remote-target", env.admin_url());
    let mut separator = '?';

    if let Some(bucket) = bucket {
        url.push(separator);
        separator = '&';
        url.push_str("bucket=");
        url.push_str(&urlencoding::encode(bucket));
    }

    if let Some(arn) = arn {
        url.push(separator);
        url.push_str("arn=");
        url.push_str(&urlencoding::encode(arn));
    }

    signed_request(http::Method::DELETE, &url, &env.access_key, &env.secret_key, None, None).await
}

async fn add_service_account(
    env: &RustFSTestEnvironment,
    signer_access_key: &str,
    signer_secret_key: &str,
    req: &AddServiceAccountReq,
) -> Result<(String, String), Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/add-service-account", env.admin_url());
    let response = signed_request(
        http::Method::PUT,
        &url,
        signer_access_key,
        signer_secret_key,
        Some(serde_json::to_vec(req)?),
        Some("application/json"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("add service account failed: {status} {body}").into());
    }

    let body = response.bytes().await?;
    let parsed: serde_json::Value = serde_json::from_slice(&body)?;
    let credentials = parsed
        .get("credentials")
        .ok_or("add service account response missing credentials")?;
    let access_key = credentials
        .get("accessKey")
        .and_then(|value| value.as_str())
        .ok_or("add service account response missing access key")?
        .to_string();
    let secret_key = credentials
        .get("secretKey")
        .and_then(|value| value.as_str())
        .ok_or("add service account response missing secret key")?
        .to_string();

    Ok((access_key, secret_key))
}

async fn add_service_account_with_session_token(
    env: &RustFSTestEnvironment,
    signer_access_key: &str,
    signer_secret_key: &str,
    session_token: &str,
    req: &AddServiceAccountReq,
) -> Result<(String, String), Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/add-service-account", env.admin_url());
    let response = signed_request_with_session_token(
        http::Method::PUT,
        &url,
        signer_access_key,
        signer_secret_key,
        session_token,
        Some(serde_json::to_vec(req)?),
        Some("application/json"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("add service account with session token failed: {status} {body}").into());
    }

    let body = response.bytes().await?;
    let parsed: serde_json::Value = serde_json::from_slice(&body)?;
    let credentials = parsed
        .get("credentials")
        .ok_or("add service account response missing credentials")?;
    let access_key = credentials
        .get("accessKey")
        .and_then(|value| value.as_str())
        .ok_or("add service account response missing access key")?
        .to_string();
    let secret_key = credentials
        .get("secretKey")
        .and_then(|value| value.as_str())
        .ok_or("add service account response missing secret key")?
        .to_string();

    Ok((access_key, secret_key))
}

async fn list_service_accounts(
    env: &RustFSTestEnvironment,
    signer_access_key: &str,
    signer_secret_key: &str,
    user: Option<&str>,
) -> Result<ListServiceAccountsResp, Box<dyn Error + Send + Sync>> {
    let mut url = format!("{}/rustfs/admin/v3/list-service-accounts", env.admin_url());
    if let Some(user) = user {
        url.push_str("?user=");
        url.push_str(&urlencoding::encode(user));
    }

    let response = signed_request(http::Method::GET, &url, signer_access_key, signer_secret_key, None, None).await?;
    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("list service accounts failed: {status} {body}").into());
    }

    Ok(response.json().await?)
}

async fn get_account_info(
    env: &RustFSTestEnvironment,
    signer_access_key: &str,
    signer_secret_key: &str,
) -> Result<serde_json::Value, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/accountinfo", env.admin_url());
    let response = signed_request(http::Method::GET, &url, signer_access_key, signer_secret_key, None, None).await?;
    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("account info failed: {status} {body}").into());
    }

    Ok(response.json().await?)
}

async fn wait_for_service_accounts(
    env: &RustFSTestEnvironment,
    signer_access_key: &str,
    signer_secret_key: &str,
    user: Option<&str>,
    expected: &[&str],
) -> Result<ListServiceAccountsResp, Box<dyn Error + Send + Sync>> {
    for _ in 0..20 {
        let resp = list_service_accounts(env, signer_access_key, signer_secret_key, user).await?;
        let access_keys: Vec<&str> = resp.accounts.iter().map(|account| account.access_key.as_str()).collect();
        if expected
            .iter()
            .all(|expected_key| access_keys.iter().any(|actual| actual == expected_key))
        {
            return Ok(resp);
        }
        sleep(Duration::from_millis(250)).await;
    }

    Err(format!("service accounts did not reach expected keys {expected:?} on {}", env.address).into())
}

async fn wait_for_object_on_target(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
) -> Result<Vec<u8>, Box<dyn Error + Send + Sync>> {
    for _ in 0..40 {
        match client.get_object().bucket(bucket).key(key).send().await {
            Ok(output) => {
                let body = output.body.collect().await?.into_bytes().to_vec();
                return Ok(body);
            }
            Err(err) => {
                if matches!(err.code(), Some("NoSuchKey" | "NotFound" | "NoSuchVersion")) {
                    sleep(Duration::from_millis(250)).await;
                    continue;
                }
                return Err(err.into());
            }
        }
    }

    Err(format!("object {bucket}/{key} was not replicated in time").into())
}

async fn wait_for_bucket_on_target(client: &aws_sdk_s3::Client, bucket: &str) -> Result<(), Box<dyn Error + Send + Sync>> {
    for _ in 0..40 {
        match client.head_bucket().bucket(bucket).send().await {
            Ok(_) => return Ok(()),
            Err(err) => {
                if matches!(err.code(), Some("NotFound" | "NoSuchBucket")) {
                    sleep(Duration::from_millis(250)).await;
                    continue;
                }
                return Err(err.into());
            }
        }
    }

    Err(format!("bucket {bucket} was not replicated to the target site in time").into())
}

async fn wait_for_user_get_object(client: &Client, bucket: &str, key: &str) -> Result<Vec<u8>, Box<dyn Error + Send + Sync>> {
    let mut last_error = None;
    for _ in 0..40 {
        match client.get_object().bucket(bucket).key(key).send().await {
            Ok(output) => {
                let body = output.body.collect().await?.into_bytes().to_vec();
                return Ok(body);
            }
            Err(err) => {
                last_error = Some(err.to_string());
                sleep(Duration::from_millis(250)).await;
            }
        }
    }

    Err(format!(
        "user could not read replicated object {bucket}/{key} in time; last error: {}",
        last_error.unwrap_or_else(|| "unknown".to_string())
    )
    .into())
}

async fn list_replication_targets_request(
    env: &RustFSTestEnvironment,
    bucket: Option<&str>,
) -> Result<reqwest::Response, Box<dyn Error + Send + Sync>> {
    let mut url = format!("{}/rustfs/admin/v3/list-remote-targets", env.admin_url());
    if let Some(bucket) = bucket {
        url.push_str("?bucket=");
        url.push_str(&urlencoding::encode(bucket));
    }
    signed_request(http::Method::GET, &url, &env.access_key, &env.secret_key, None, None).await
}

async fn wait_for_remote_target_arn(env: &RustFSTestEnvironment, bucket: &str) -> Result<String, Box<dyn Error + Send + Sync>> {
    for _ in 0..40 {
        if let Ok(targets) = replication_targets(env, bucket).await
            && let Some(arn) = targets
                .first()
                .and_then(|target| target.get("arn"))
                .and_then(|arn| arn.as_str())
                .filter(|arn| !arn.is_empty())
        {
            return Ok(arn.to_string());
        }
        sleep(Duration::from_millis(250)).await;
    }

    Err(format!("site replication did not configure a remote target for bucket {bucket} in time").into())
}

async fn wait_for_remote_target_health_check(
    env: &RustFSTestEnvironment,
    bucket: &str,
    arn: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    for _ in 0..40 {
        if let Ok(targets) = replication_targets(env, bucket).await
            && targets.iter().any(|target| {
                target.get("arn").and_then(|value| value.as_str()) == Some(arn)
                    && target.get("lastOnline").is_some_and(|value| !value.is_null())
            })
        {
            return Ok(());
        }
        sleep(Duration::from_millis(250)).await;
    }

    Err(format!("replication target {arn} did not complete a successful health check in time").into())
}

async fn legacy_tls_site_replication_add(
    env: &RustFSTestEnvironment,
    sites: &[PeerSite],
) -> Result<ReplicateAddStatus, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/site-replication/add?replicateILMExpiry=false", env.admin_url());
    let response = signed_request(
        http::Method::PUT,
        &url,
        &env.access_key,
        &env.secret_key,
        Some(serde_json::to_vec(sites)?),
        Some("application/json"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("site replication add failed: {status} {body}").into());
    }

    Ok(serde_json::from_slice(&response.bytes().await?)?)
}

async fn site_replication_info(env: &RustFSTestEnvironment) -> Result<SiteReplicationInfo, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/site-replication/info", env.admin_url());
    let response = signed_request(http::Method::GET, &url, &env.access_key, &env.secret_key, None, None).await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("site replication info failed: {status} {body}").into());
    }

    Ok(serde_json::from_slice(&response.bytes().await?)?)
}

async fn site_replication_rotate_svc_acct(
    env: &RustFSTestEnvironment,
) -> Result<ReplicateEditStatus, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/site-replication/rotate-svc-acct", env.admin_url());
    let response = signed_request(http::Method::POST, &url, &env.access_key, &env.secret_key, None, None).await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("site replication rotate-svc-acct failed: {status} {body}").into());
    }

    Ok(serde_json::from_slice(&response.bytes().await?)?)
}

async fn site_replication_resync_op(
    env: &RustFSTestEnvironment,
    operation: &str,
    peer: &PeerInfo,
) -> Result<SRResyncOpStatus, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/site-replication/resync/op?operation={operation}", env.admin_url());
    let response = signed_request(
        http::Method::PUT,
        &url,
        &env.access_key,
        &env.secret_key,
        Some(serde_json::to_vec(peer)?),
        Some("application/json"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("site replication resync {operation} failed: {status} {body}").into());
    }

    Ok(serde_json::from_slice(&response.bytes().await?)?)
}

async fn site_replication_edit(
    env: &RustFSTestEnvironment,
    query: &str,
    peer: &PeerInfo,
) -> Result<ReplicateEditStatus, Box<dyn Error + Send + Sync>> {
    let url = if query.is_empty() {
        format!("{}/rustfs/admin/v3/site-replication/edit", env.admin_url())
    } else {
        format!("{}/rustfs/admin/v3/site-replication/edit?{query}", env.admin_url())
    };
    let response = signed_request(
        http::Method::PUT,
        &url,
        &env.access_key,
        &env.secret_key,
        Some(serde_json::to_vec(peer)?),
        Some("application/json"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("site replication edit failed: {status} {body}").into());
    }

    Ok(serde_json::from_slice(&response.bytes().await?)?)
}

async fn site_replication_status(env: &RustFSTestEnvironment, query: &str) -> Result<SRStatusInfo, Box<dyn Error + Send + Sync>> {
    let url = if query.is_empty() {
        format!("{}/rustfs/admin/v3/site-replication/status", env.admin_url())
    } else {
        format!("{}/rustfs/admin/v3/site-replication/status?{query}", env.admin_url())
    };
    let response = signed_request(http::Method::GET, &url, &env.access_key, &env.secret_key, None, None).await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("site replication status failed: {status} {body}").into());
    }

    Ok(serde_json::from_slice(&response.bytes().await?)?)
}

fn proxy_error_response(error: impl std::fmt::Display) -> Response<Full<bytes::Bytes>> {
    Response::builder()
        .status(reqwest::StatusCode::BAD_GATEWAY)
        .body(Full::new(bytes::Bytes::from(error.to_string())))
        .expect("static proxy response must be valid")
}

#[derive(Clone)]
struct ReplicationResponseHoldRuntime {
    armed: Arc<AtomicBool>,
    backend_committed: watch::Sender<bool>,
    release: watch::Receiver<bool>,
}

impl ReplicationResponseHoldRuntime {
    fn try_claim(&self) -> bool {
        self.armed
            .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

struct ReplicationResponseHold {
    armed: Arc<AtomicBool>,
    backend_committed_signal: watch::Sender<bool>,
    backend_committed: watch::Receiver<bool>,
    release: watch::Sender<bool>,
}

impl ReplicationResponseHold {
    fn arm(&mut self) -> Result<(), Box<dyn Error + Send + Sync>> {
        if self.armed.load(Ordering::Acquire) {
            return Err("replication response hold was already armed".into());
        }
        self.backend_committed_signal
            .send(false)
            .map_err(|_| "replication response hold closed before rearming")?;
        self.release
            .send(false)
            .map_err(|_| "replication response hold closed before rearming")?;
        self.armed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| "replication response hold was already armed")?;
        Ok(())
    }

    async fn wait_for_backend_commit(&mut self) -> Result<(), Box<dyn Error + Send + Sync>> {
        let wait = async {
            while !*self.backend_committed.borrow() {
                self.backend_committed
                    .changed()
                    .await
                    .map_err(|_| "replication response hold closed before the backend committed")?;
            }
            Ok::<(), Box<dyn Error + Send + Sync>>(())
        };
        timeout(Duration::from_secs(60), wait)
            .await
            .map_err(|_| "timed out waiting for the replication backend to commit")?
    }

    fn release(&self) -> Result<(), Box<dyn Error + Send + Sync>> {
        self.release
            .send(true)
            .map_err(|_| "replication response hold closed before release")?;
        Ok(())
    }
}

fn replication_response_hold() -> (ReplicationResponseHoldRuntime, ReplicationResponseHold) {
    let armed = Arc::new(AtomicBool::new(false));
    let (backend_committed, backend_committed_rx) = watch::channel(false);
    let (release, release_rx) = watch::channel(false);
    (
        ReplicationResponseHoldRuntime {
            armed: armed.clone(),
            backend_committed: backend_committed.clone(),
            release: release_rx,
        },
        ReplicationResponseHold {
            armed,
            backend_committed_signal: backend_committed,
            backend_committed: backend_committed_rx,
            release,
        },
    )
}

#[derive(Clone)]
struct ReplicationProxyGate {
    enabled: watch::Receiver<bool>,
    blocked_admin_commit_path: Option<&'static str>,
}

async fn forward_replication_proxy_request(
    request: Request<Incoming>,
    backend_url: &str,
    client: &reqwest::Client,
    request_count: &AtomicU64,
    mut gate: ReplicationProxyGate,
    mut held_tagging: watch::Receiver<Option<String>>,
    mut response_hold: ReplicationResponseHoldRuntime,
) -> Response<Full<bytes::Bytes>> {
    let (parts, body) = request.into_parts();
    let is_replication = parts
        .headers
        .get(X_AMZ_REPLICATION_STATUS)
        .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"REPLICA"));
    if is_replication {
        request_count.fetch_add(1, Ordering::Relaxed);
        while !*gate.enabled.borrow() {
            if gate.enabled.changed().await.is_err() {
                return proxy_error_response("replication gate closed");
            }
        }
        // Content-keyed hold: park only the replication request whose
        // `x-amz-tagging` matches the held value, letting every other delivery
        // through, so a test can make one specific (stale) delivery the last
        // write the backend sees.
        if let Some(tagging) = parts.headers.get(X_AMZ_TAGGING).and_then(|value| value.to_str().ok()) {
            while held_tagging.borrow().as_deref() == Some(tagging) {
                if held_tagging.changed().await.is_err() {
                    return proxy_error_response("replication tag hold closed");
                }
            }
        }
    }
    let hold_response = is_replication && parts.method == http::Method::PUT && response_hold.try_claim();

    let Some(path_and_query) = parts.uri.path_and_query() else {
        return proxy_error_response("request URI omitted path");
    };
    let body = match body.collect().await {
        Ok(body) => body.to_bytes(),
        Err(error) => return proxy_error_response(error),
    };
    if gate.blocked_admin_commit_path == Some(parts.uri.path())
        && !*gate.enabled.borrow()
        && serde_json::from_slice::<serde_json::Value>(&body).is_ok_and(|payload| payload["phase"] == "commit")
    {
        return proxy_error_response("admin commit blocked by replication gate");
    }
    let mut forwarded = client.request(parts.method, format!("{backend_url}{path_and_query}"));
    for (name, value) in &parts.headers {
        forwarded = forwarded.header(name, value);
    }
    let response = match forwarded.body(body).send().await {
        Ok(response) => response,
        Err(error) => return proxy_error_response(error),
    };
    let status = response.status();
    let headers = response.headers().clone();
    let body = match response.bytes().await {
        Ok(body) => body,
        Err(error) => return proxy_error_response(error),
    };
    if hold_response && status.is_success() {
        if response_hold.backend_committed.send(true).is_err() {
            return proxy_error_response("replication response hold closed after the backend committed");
        }
        while !*response_hold.release.borrow() {
            if response_hold.release.changed().await.is_err() {
                return proxy_error_response("replication response hold closed before release");
            }
        }
    }
    let mut proxied = Response::builder().status(status);
    for (name, value) in &headers {
        proxied = proxied.header(name, value);
    }
    proxied.body(Full::new(body)).expect("upstream response must be valid")
}

async fn start_replication_counting_proxy(
    backend_url: &str,
    tasks: &mut JoinSet<()>,
) -> Result<(String, Arc<AtomicU64>, watch::Sender<bool>), Box<dyn Error + Send + Sync>> {
    let (proxy_url, request_count, replication_enabled, _held_tagging, _response_hold) =
        start_replication_counting_proxy_with_tag_hold(backend_url, tasks, None).await?;
    Ok((proxy_url, request_count, replication_enabled))
}

/// [`start_replication_counting_proxy`] plus a content-keyed hold: while the
/// returned `watch::Sender<Option<String>>` holds `Some(tagging)`, replication
/// requests whose `x-amz-tagging` equals `tagging` are parked (and still
/// counted); all other traffic flows. Send `None` to release them.
/// An optional admin commit path rejects its commit phase while the replication gate is closed.
async fn start_replication_counting_proxy_with_tag_hold(
    backend_url: &str,
    tasks: &mut JoinSet<()>,
    blocked_admin_commit_path: Option<&'static str>,
) -> Result<
    (
        String,
        Arc<AtomicU64>,
        watch::Sender<bool>,
        watch::Sender<Option<String>>,
        ReplicationResponseHold,
    ),
    Box<dyn Error + Send + Sync>,
> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let proxy_url = format!("http://{}", listener.local_addr()?);
    let backend_url = backend_url.to_string();
    let request_count = Arc::new(AtomicU64::new(0));
    let task_request_count = request_count.clone();
    let (replication_enabled, task_replication_enabled) = watch::channel(true);
    let gate = ReplicationProxyGate {
        enabled: task_replication_enabled,
        blocked_admin_commit_path,
    };
    let (held_tagging, task_held_tagging) = watch::channel(None);
    let (response_hold_runtime, response_hold) = replication_response_hold();
    tasks.spawn(async move {
        let client = local_http_client();
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    let backend_url = backend_url.clone();
                    let client = client.clone();
                    let request_count = task_request_count.clone();
                    let gate = gate.clone();
                    let held_tagging = task_held_tagging.clone();
                    let response_hold = response_hold_runtime.clone();
                    connections.spawn(async move {
                        let service = service_fn(move |request| {
                            let backend_url = backend_url.clone();
                            let client = client.clone();
                            let request_count = request_count.clone();
                            let gate = gate.clone();
                            let held_tagging = held_tagging.clone();
                            let response_hold = response_hold.clone();
                            async move {
                                Ok::<_, Infallible>(
                                    forward_replication_proxy_request(
                                        request,
                                        &backend_url,
                                        &client,
                                        &request_count,
                                        gate,
                                        held_tagging,
                                        response_hold,
                                    )
                                    .await,
                                )
                            }
                        });
                        let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), service).await;
                    });
                }
                _ = connections.join_next(), if !connections.is_empty() => {}
            }
        }
    });
    Ok((proxy_url, request_count, replication_enabled, held_tagging, response_hold))
}

async fn site_replication_remove(
    env: &RustFSTestEnvironment,
    req: &SRRemoveReq,
) -> Result<ReplicateRemoveStatus, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/site-replication/remove", env.admin_url());
    let response = signed_request(
        http::Method::PUT,
        &url,
        &env.access_key,
        &env.secret_key,
        Some(serde_json::to_vec(req)?),
        Some("application/json"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("site replication remove failed: {status} {body}").into());
    }

    Ok(serde_json::from_slice(&response.bytes().await?)?)
}

async fn decommission_site_v2(
    env: &RustFSTestEnvironment,
    request: &rustfs_madmin::SRRemoveV2Req,
) -> Result<rustfs_madmin::SRRemoveV2Status, Box<dyn Error + Send + Sync>> {
    let response = signed_request(
        http::Method::PUT,
        &format!("{}/rustfs/admin/v3/site-replication/remove-v2", env.admin_url()),
        &env.access_key,
        &env.secret_key,
        Some(serde_json::to_vec(request)?),
        Some("application/json"),
    )
    .await?;
    if response.status() != StatusCode::OK {
        return Err(format!("decommission failed: {} {}", response.status(), response.text().await?).into());
    }
    Ok(response.json().await?)
}

#[tokio::test]
async fn test_site_decommission_dead_peer_recovers_pending_remove_and_bucket_delete() -> Result<(), Box<dyn Error + Send + Sync>>
{
    init_logging();
    let mut source = RustFSTestEnvironment::new_with_management().await?;
    let mut target = RustFSTestEnvironment::new_with_management().await?;
    let mut env = replication_fast_env();
    env.extend_from_slice(FAST_SCANNER_ENV);
    env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source.start_rustfs_server_with_env(vec![], &env).await?;
    target.start_rustfs_server_without_cleanup_with_env(&env).await?;
    site_endpoints::join_single_nodes(&[("survivor", &source), ("retired", &target)]).await?;
    let source_client = source.create_s3_client();
    let target_client = target.create_s3_client();
    let bucket = "decommission-pending-delete";
    source_client.create_bucket().bucket(bucket).send().await?;
    wait_for_bucket_on_target(&target_client, bucket).await?;
    let version = source_client
        .put_object()
        .bucket(bucket)
        .key("data")
        .body(ByteStream::from_static(b"decommission data survives until purge"))
        .send()
        .await?
        .version_id
        .ok_or("site bucket must be versioned")?;
    wait_for_object_on_target(&target_client, bucket, "data").await?;
    target.stop_server();
    source_client
        .delete_object()
        .bucket(bucket)
        .key("data")
        .version_id(&version)
        .send()
        .await?;
    let blocked = source_client
        .delete_bucket()
        .bucket(bucket)
        .send()
        .await
        .expect_err("pending version must block delete");
    assert_eq!(blocked.code(), Some("BucketNotEmpty"));
    let legacy = site_replication_remove(
        &source,
        &SRRemoveReq {
            site_names: vec!["retired".to_string()],
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(legacy.status, "Partial");
    assert!(site_replication_info(&source).await?.pending_operation.is_some());
    let mut request = rustfs_madmin::SRRemoveV2Req {
        mode: "dry-run".to_string(),
        sites: vec!["retired".to_string()],
        ..Default::default()
    };
    let preview = decommission_site_v2(&source, &request).await?;
    assert_eq!(preview.status, "planned");
    request.mode = "execute".to_string();
    request.operation_id = Some(preview.operation_id.clone());
    request.preflight_token = Some(preview.preflight_token);
    let removed = decommission_site_v2(&source, &request).await?;
    assert_eq!(removed.status, "success", "{removed:?}");
    assert_site_replication_bucket_detached(&source, bucket).await?;
    assert!(site_replication_info(&source).await?.pending_operation.is_none());
    source.restart_server_preserving_data(vec![], &env).await?;
    let replay = decommission_site_v2(&source, &request).await?;
    assert_eq!(replay.status, "success");
    assert_eq!(replay.operation_id, removed.operation_id);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        match source_client.delete_bucket().bucket(bucket).send().await {
            Ok(_) => break,
            Err(err) if err.code() == Some("BucketNotEmpty") && tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Err(err) => return Err(err.into()),
        }
    }
    assert!(source_client.head_bucket().bucket(bucket).send().await.is_err());
    Ok(())
}

#[tokio::test]
async fn test_site_decommission_preserves_two_live_sites_and_bidirectional_replication()
-> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();
    let mut a = RustFSTestEnvironment::new_with_management().await?;
    let mut b = RustFSTestEnvironment::new_with_management().await?;
    let mut c = RustFSTestEnvironment::new_with_management().await?;
    let mut env = replication_fast_env();
    env.extend_from_slice(FAST_SCANNER_ENV);
    env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    a.start_rustfs_server_with_env(vec![], &env).await?;
    b.start_rustfs_server_without_cleanup_with_env(&env).await?;
    c.start_rustfs_server_without_cleanup_with_env(&env).await?;
    let mut proxy_tasks = JoinSet::new();
    let (c_proxy, _, _) = start_replication_counting_proxy(&c.url, &mut proxy_tasks).await?;
    let (c_management, _, allow_peer_removal, _, _) = start_replication_counting_proxy_with_tag_hold(
        &c.management_url()?,
        &mut proxy_tasks,
        Some("/minio/admin/v3/site-replication/peer/remove-v2"),
    )
    .await?;
    site_endpoints::join_single_nodes(&[("a", &a), ("b", &b), ("c", &c)]).await?;
    let info = wait_for_site_replication_enabled(&a, 3).await?;
    let retired_id = info
        .sites
        .iter()
        .find(|peer| peer.name == "b")
        .ok_or("site b is missing")?
        .deployment_id
        .clone();
    let mut survivor = info
        .sites
        .into_iter()
        .find(|peer| peer.name == "c")
        .ok_or("site c is missing")?;
    let survivor_id = survivor.deployment_id.clone();
    survivor.endpoint = c_proxy;
    site_endpoints::register_move(&[&a, &b, &c], &c, &survivor, c_management).await?;
    let edited = site_replication_edit(&a, "", &survivor).await?;
    assert!(edited.success, "{edited:?}");
    let ca = a.create_s3_client();
    let cb = b.create_s3_client();
    let cc = c.create_s3_client();
    let bucket = "decommission-preserve-live-peers";
    let operator_bucket = "decommission-operator-target";
    cc.create_bucket().bucket(operator_bucket).send().await?;
    enable_bucket_versioning(&c, operator_bucket).await?;
    ca.create_bucket().bucket(bucket).send().await?;
    wait_for_bucket_on_target(&cb, bucket).await?;
    wait_for_bucket_on_target(&cc, bucket).await?;
    let operator_arn = set_replication_target(&a, bucket, &c, operator_bucket).await?;
    put_bucket_replication(&a, bucket, &operator_arn).await?;
    ca.put_object()
        .bucket(bucket)
        .key("baseline")
        .body(ByteStream::from_static(b"baseline"))
        .send()
        .await?;
    wait_for_object_on_target(&cc, bucket, "baseline").await?;
    wait_for_object_on_target(&cc, operator_bucket, "baseline").await?;
    let retired_rule_id = format!("site-repl-{retired_id}");
    let retired_arn = ca
        .get_bucket_replication()
        .bucket(bucket)
        .send()
        .await?
        .replication_configuration
        .ok_or("source bucket replication is missing")?
        .rules
        .into_iter()
        .find(|rule| rule.id.as_deref() == Some(retired_rule_id.as_str()))
        .and_then(|rule| rule.destination)
        .ok_or("site b replication rule is missing")?
        .bucket;
    b.stop_server();
    let preview_request = rustfs_madmin::SRRemoveV2Req {
        mode: "dry-run".to_string(),
        sites: vec!["b".to_string()],
        ..Default::default()
    };
    let preview = decommission_site_v2(&a, &preview_request).await?;
    let request = rustfs_madmin::SRRemoveV2Req {
        mode: "execute".to_string(),
        operation_id: Some(preview.operation_id.clone()),
        preflight_token: Some(preview.preflight_token),
        ..preview_request.clone()
    };
    allow_peer_removal.send(false)?;
    let partial = decommission_site_v2(&a, &request).await?;
    assert_eq!(partial.status, "Partial", "{partial:?}");
    assert!(partial.local_cleanup_complete, "{partial:?}");
    assert_eq!(partial.pending_peers, [survivor_id]);
    assert!(partial.errors.iter().any(|error| error.contains("admin commit blocked")), "{partial:?}");
    let prepared = site_replication_info(&c)
        .await?
        .pending_operation
        .ok_or("site c must have prepared")?;
    assert_eq!(prepared.id, preview.operation_id);
    a.restart_server_preserving_data(vec![], &env).await?;
    let restored = decommission_site_v2(&a, &preview_request).await?;
    assert_eq!(restored.operation_id, preview.operation_id);
    assert_eq!(restored.status, "Partial", "{restored:?}");
    assert!(restored.local_cleanup_complete, "{restored:?}");
    assert_eq!(restored.pending_peers, partial.pending_peers);
    allow_peer_removal.send(true)?;
    let result = decommission_site_v2(&a, &request).await?;
    assert_eq!(result.status, "success", "{result:?}");
    let ia = site_replication_info(&a).await?;
    let ic = site_replication_info(&c).await?;
    assert!(ia.enabled && ic.enabled);
    assert!(ia.pending_operation.is_none() && ic.pending_operation.is_none());
    assert_eq!(
        ia.sites
            .iter()
            .map(|peer| peer.deployment_id.clone())
            .collect::<std::collections::BTreeSet<_>>(),
        ic.sites.iter().map(|peer| peer.deployment_id.clone()).collect()
    );
    assert!(!ia.sites.iter().any(|peer| peer.name == "b"));
    let targets: Vec<serde_json::Value> = list_replication_targets_request(&a, Some(bucket))
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert!(
        targets
            .iter()
            .any(|target| target["arn"] == operator_arn && target["targetbucket"] == operator_bucket),
        "operator target {operator_arn} must survive decommission"
    );
    assert!(
        !targets.iter().any(|target| target["arn"] == retired_arn),
        "retired site target {retired_arn} must be removed"
    );
    ca.put_object()
        .bucket(bucket)
        .key("a-to-c")
        .body(ByteStream::from_static(b"a to c survives"))
        .send()
        .await?;
    assert_eq!(wait_for_object_on_target(&cc, bucket, "a-to-c").await?, b"a to c survives");
    assert_eq!(wait_for_object_on_target(&cc, operator_bucket, "a-to-c").await?, b"a to c survives");
    cc.put_object()
        .bucket(bucket)
        .key("c-to-a")
        .body(ByteStream::from_static(b"c to a survives"))
        .send()
        .await?;
    assert_eq!(wait_for_object_on_target(&ca, bucket, "c-to-a").await?, b"c to a survives");
    c.restart_server_preserving_data(vec![], &env).await?;
    assert!(site_replication_info(&c).await?.pending_operation.is_none());
    assert_eq!(decommission_site_v2(&a, &request).await?.status, "success");
    Ok(())
}

async fn site_replication_state_edit(
    env: &RustFSTestEnvironment,
    body: &rustfs_madmin::SRStateEditReq,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/site-replication/state/edit", env.admin_url());
    let response = signed_request(
        http::Method::PUT,
        &url,
        &env.access_key,
        &env.secret_key,
        Some(serde_json::to_vec(body)?),
        Some("application/json"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("site replication state edit failed: {status} {body}").into());
    }

    Ok(())
}

/// Start a bucket-level replication resync (`PUT ?replication-reset`) and
/// return the target `(arn, reset_id)`, asserting the response carries the
/// madmin `ResyncTargetsInfo` shape (`target[0].arn` / `target[0].resetid`)
/// that `mc replicate resync start` decodes.
pub(crate) async fn start_bucket_replication_reset(
    env: &RustFSTestEnvironment,
    bucket: &str,
) -> Result<(String, String), Box<dyn Error + Send + Sync>> {
    let url = format!("{}/{bucket}?replication-reset", env.url);
    let response = signed_request_with_client(
        &env.http_client_builder().build()?,
        http::Method::PUT,
        &url,
        &env.access_key,
        &env.secret_key,
        None,
        None,
    )
    .await?;
    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("replication reset start failed: {status} {body}").into());
    }
    let payload: serde_json::Value = response.json().await?;
    let arn = payload["target"][0]["arn"].as_str().unwrap_or_default().to_string();
    let reset_id = payload["target"][0]["resetid"].as_str().unwrap_or_default().to_string();
    if arn.is_empty() || reset_id.is_empty() {
        return Err(format!("replication reset response missing madmin target[0].arn/resetid: {payload}").into());
    }
    Ok((arn, reset_id))
}

pub(crate) async fn get_replication_reset_status(
    env: &RustFSTestEnvironment,
    bucket: &str,
    arn: &str,
) -> Result<ReplicationResetStatusResponse, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/{bucket}?replication-reset-status&arn={}", env.url, urlencoding::encode(arn));
    let response = signed_request_with_client(
        &env.http_client_builder().build()?,
        http::Method::GET,
        &url,
        &env.access_key,
        &env.secret_key,
        None,
        None,
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("replication reset status failed: {status} {body}").into());
    }

    Ok(serde_json::from_slice(&response.bytes().await?)?)
}

async fn wait_for_site_replication_enabled(
    env: &RustFSTestEnvironment,
    expected_sites: usize,
) -> Result<SiteReplicationInfo, Box<dyn Error + Send + Sync>> {
    for _ in 0..40 {
        let info = site_replication_info(env).await?;
        if info.enabled
            && info.sites.len() == expected_sites
            && info.sites.iter().all(|peer| peer.sync_state == SyncStatus::Enable)
        {
            return Ok(info);
        }
        sleep(Duration::from_millis(250)).await;
    }

    Err(format!("site replication did not reach {expected_sites} sites on {}", env.address).into())
}

async fn wait_for_site_replication_disabled(
    env: &RustFSTestEnvironment,
) -> Result<SiteReplicationInfo, Box<dyn Error + Send + Sync>> {
    wait_for_site_replication_info(env, |info| !info.enabled && info.sites.is_empty()).await
}

async fn assert_site_replication_bucket_detached(
    env: &RustFSTestEnvironment,
    bucket: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let targets = replication_targets(env, bucket).await?;
    if !targets.is_empty() {
        return Err(format!("site removal left remote targets for {bucket}: {targets:?}").into());
    }

    let replication_response = get_bucket_replication(env, bucket).await?;
    if replication_response.status() != StatusCode::NOT_FOUND {
        let status = replication_response.status();
        let body = replication_response.text().await.unwrap_or_default();
        return Err(format!("site removal left replication config for {bucket}: {status} {body}").into());
    }

    Ok(())
}

async fn wait_for_site_replication_info<F>(
    env: &RustFSTestEnvironment,
    predicate: F,
) -> Result<SiteReplicationInfo, Box<dyn Error + Send + Sync>>
where
    F: Fn(&SiteReplicationInfo) -> bool,
{
    // 30s to match wait_for_replication_state: the three-node site tests run
    // several full rustfs processes on one runner, so peer-state propagation
    // can take well over 10s under CI load.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let info = site_replication_info(env).await?;
        if predicate(&info) {
            return Ok(info);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("site replication info did not reach expected state on {}", env.address).into());
        }
        sleep(Duration::from_millis(250)).await;
    }
}

async fn wait_for_site_replication_status<F>(
    env: &RustFSTestEnvironment,
    query: &str,
    predicate: F,
) -> Result<SRStatusInfo, Box<dyn Error + Send + Sync>>
where
    F: Fn(&SRStatusInfo) -> bool,
{
    // Same 30s ceiling as wait_for_site_replication_info: the status probes
    // fan out to every peer, so they see the same multi-process CI load.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let status = site_replication_status(env, query).await?;
        if predicate(&status) {
            return Ok(status);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("site replication status did not reach expected state on {}", env.address).into());
        }
        sleep(Duration::from_millis(250)).await;
    }
}

async fn wait_for_replication_reset_target<F>(
    env: &RustFSTestEnvironment,
    bucket: &str,
    arn: &str,
    predicate: F,
) -> Result<ReplicationResetStatusTarget, Box<dyn Error + Send + Sync>>
where
    F: Fn(&ReplicationResetStatusTarget) -> bool,
{
    let mut last_seen = None;
    for _ in 0..40 {
        let status = get_replication_reset_status(env, bucket, arn).await?;
        if let Some(target) = status.targets.into_iter().find(|target| target.arn == arn) {
            if predicate(&target) {
                return Ok(target);
            }
            last_seen = Some(target);
        }
        sleep(Duration::from_millis(250)).await;
    }

    Err(format!(
        "replication reset target {arn} for bucket {bucket} did not reach expected state; last seen: {:?}",
        last_seen
    )
    .into())
}

async fn build_replication_pair(
    enable_target_versioning: bool,
) -> Result<(RustFSTestEnvironment, RustFSTestEnvironment, String), Box<dyn Error + Send + Sync>> {
    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-check-src";
    let target_bucket = "replication-check-dst";

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;

    enable_bucket_versioning(&source_env, source_bucket).await?;
    if enable_target_versioning {
        enable_bucket_versioning(&target_env, target_bucket).await?;
    }

    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    Ok((source_env, target_env, source_bucket.to_string()))
}

/// P0-6: CopyObject creates a new object on the destination key, so it must be
/// scheduled for bucket replication exactly like PutObject (MinIO
/// CopyObjectHandler parity). Before the fix the copy path never consulted the
/// replication config: the destination object stayed local forever (its status
/// metadata was inherited wholesale from the source, so the scanner heal pass
/// skipped it too — no PENDING/FAILED marker meant nothing to re-drive).
#[tokio::test]
async fn test_copy_object_replicates_to_target() -> TestResult {
    init_logging();

    let (source_env, target_env, source_bucket) = build_replication_pair(true).await?;
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let target_bucket = "replication-check-dst";

    let src_key = "copy-repl-source.txt";
    let dst_key = "copy-repl-destination.txt";
    let payload = b"copy object replication payload".to_vec();

    source_client
        .put_object()
        .bucket(&source_bucket)
        .key(src_key)
        .body(ByteStream::from(payload.clone()))
        .send()
        .await?;
    assert_eq!(wait_for_object_on_target(&target_client, target_bucket, src_key).await?, payload);
    // Wait for the source object's terminal COMPLETED status so the copy below
    // starts from metadata that carries a stale terminal replication state; the
    // copy must not inherit it (MinIO filterReplicationStatusMetadata parity)
    // and must drive its own PENDING -> COMPLETED cycle.
    wait_for_source_replication_status(&source_client, &source_bucket, src_key, "COMPLETED", false).await?;

    source_client
        .copy_object()
        .bucket(&source_bucket)
        .key(dst_key)
        .copy_source(format!("{source_bucket}/{src_key}"))
        .send()
        .await?;

    assert_eq!(
        wait_for_object_on_target(&target_client, target_bucket, dst_key).await?,
        payload,
        "CopyObject destination must replicate to the remote target"
    );
    wait_for_source_replication_status(&source_client, &source_bucket, dst_key, "COMPLETED", false).await?;

    Ok(())
}

/// P0-6 companion: snowball auto-extract writes each archive member as an
/// independent object; every member must replicate to the remote target like a
/// regular PUT (MinIO PutObjectExtract parity).
#[tokio::test]
async fn test_snowball_extract_replicates_members_to_target() -> TestResult {
    init_logging();

    let (source_env, target_env, source_bucket) = build_replication_pair(true).await?;
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let target_bucket = "replication-check-dst";

    let members: [(&str, &[u8]); 2] = [
        ("snowball/member-one.txt", b"first member payload"),
        ("snowball/member-two.txt", b"second member payload"),
    ];

    let mut builder = tokio_tar::Builder::new(std::io::Cursor::new(Vec::new()));
    for (path, data) in members {
        let mut header = tokio_tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append_data(&mut header, path, std::io::Cursor::new(data)).await?;
    }
    let archive = builder.into_inner().await?.into_inner();

    source_client
        .put_object()
        .bucket(&source_bucket)
        .key("members.tar")
        .metadata("Snowball-Auto-Extract", "true")
        .body(ByteStream::from(archive))
        .send()
        .await?;

    for (key, data) in members {
        assert_eq!(
            wait_for_object_on_target(&target_client, target_bucket, key).await?,
            data,
            "snowball-extracted member {key} must replicate to the remote target"
        );
        wait_for_source_replication_status(&source_client, &source_bucket, key, "COMPLETED", false).await?;
    }

    Ok(())
}

#[tokio::test]
async fn test_replication_check_succeeds_with_remote_target() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let (source_env, target_env, source_bucket) = build_replication_pair(true).await?;
    let response = run_replication_check(&source_env, &source_bucket).await?;

    assert_eq!(response.status(), StatusCode::OK);
    let payload: serde_json::Value = response.json().await?;
    assert_eq!(payload["Status"], "OK", "{payload}");
    assert_eq!(payload["ActiveMutation"], true);
    assert_eq!(payload["Targets"].as_array().map(Vec::len), Some(1));
    assert_eq!(payload["Targets"][0]["Status"], "OK", "{payload}");
    assert_eq!(payload["Targets"][0]["Phases"]["Put"]["Status"], "OK", "{payload}");
    // A RustFS target adopts the source version id, so the P1-19
    // version-identity probe passes.
    assert_eq!(payload["Targets"][0]["Phases"]["VersionFidelity"]["Status"], "OK", "{payload}");
    // A RustFS target preserves the SSE-C passthrough transport headers and
    // echoes the customer algorithm on the replication-check HEAD (N2).
    assert_eq!(payload["Targets"][0]["Phases"]["SsecPassthrough"]["Status"], "OK", "{payload}");
    assert_eq!(payload["Targets"][0]["Phases"]["DeleteMarker"]["Status"], "OK", "{payload}");
    assert_eq!(payload["Targets"][0]["Phases"]["VersionDelete"]["Status"], "OK", "{payload}");
    assert_eq!(payload["Targets"][0]["Phases"]["Cleanup"]["Status"], "OK", "{payload}");

    let target_client = target_env.create_s3_client();
    let versions = target_client
        .list_object_versions()
        .bucket("replication-check-dst")
        .prefix(".rustfs.sys/replication-check/")
        .send()
        .await?;
    assert!(
        versions.versions().is_empty() && versions.delete_markers().is_empty(),
        "successful check must remove every probe version and delete marker"
    );

    Ok(())
}

#[tokio::test]
async fn test_replication_check_reloads_target_without_region_after_restart() -> TestResult {
    init_logging();

    // The signed set-remote-target request omits region, as madmin does.
    let (mut source, _target, bucket) = build_replication_pair(true).await?;
    let before = fetch_single_target(&source, &bucket).await?;
    assert_eq!(before["region"], "");
    let arn = before["arn"].as_str().ok_or("missing target ARN")?;

    let mut env = replication_fast_env();
    env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source.restart_server_preserving_data(vec![], &env).await?;
    wait_for_remote_target_health_check(&source, &bucket, arn).await?;
    let reloaded = fetch_single_target(&source, &bucket).await?;
    assert_eq!(reloaded["arn"], arn);
    assert_eq!(reloaded["region"], "");

    let response = run_replication_check(&source, &bucket).await?;
    assert_eq!(response.status(), StatusCode::OK);
    let payload: serde_json::Value = response.json().await?;
    assert_eq!(payload["Status"], "OK", "{payload}");
    assert_eq!(payload["Targets"][0]["Phases"]["Put"]["Status"], "OK", "{payload}");
    Ok(())
}

#[tokio::test]
async fn test_set_remote_target_rejects_unlocked_target_for_locked_source() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-target-lock-src";
    let target_bucket = "replication-target-lock-dst";

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client
        .create_bucket()
        .bucket(source_bucket)
        .object_lock_enabled_for_bucket(true)
        .send()
        .await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;

    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let err = set_legacy_replication_target(&source_env, source_bucket, &target_env, target_bucket)
        .await
        .expect_err("a target bucket without Object Lock must be refused for a locked source bucket");
    let err = err.to_string();

    assert!(err.contains("400 Bad Request"), "unexpected set remote target error: {err}");
    assert!(
        err.contains("ReplicationDestinationMissingLockError"),
        "unexpected set remote target error: {err}"
    );

    Ok(())
}

/// Registration refuses an unlocked target, but the target bucket can still
/// lose Object Lock afterwards (deleted and recreated without it). The
/// replication check must report that instead of trusting the registration.
#[tokio::test]
async fn test_replication_check_rejects_target_that_lost_object_lock() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-check-lock-src";
    let target_bucket = "replication-check-lock-dst";

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client
        .create_bucket()
        .bucket(source_bucket)
        .object_lock_enabled_for_bucket(true)
        .send()
        .await?;
    target_client
        .create_bucket()
        .bucket(target_bucket)
        .object_lock_enabled_for_bucket(true)
        .send()
        .await?;

    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    target_client.delete_bucket().bucket(target_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let response = run_replication_check(&source_env, source_bucket).await?;
    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::OK);
    let payload: serde_json::Value = serde_json::from_str(&body)?;
    assert_eq!(payload["Status"], "FAILED", "unexpected response: {body}");
    assert_eq!(payload["Targets"][0]["Status"], "FAILED", "unexpected response: {body}");
    assert_eq!(
        payload["Targets"][0]["Phases"]["ObjectLock"]["Status"], "FAILED",
        "unexpected response: {body}"
    );
    assert!(
        payload["Targets"][0]["Phases"]["ObjectLock"]["Error"]
            .as_str()
            .unwrap_or_default()
            .contains("object lock"),
        "unexpected response: {body}"
    );
    assert_eq!(payload["Targets"][0]["Phases"]["Put"]["Status"], "SKIPPED", "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_set_remote_target_rejects_unversioned_source_bucket() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-check-unversioned-src";
    let target_bucket = "replication-check-unversioned-dst";

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;

    enable_bucket_versioning(&target_env, target_bucket).await?;

    let err = set_legacy_replication_target(&source_env, source_bucket, &target_env, target_bucket)
        .await
        .expect_err("unversioned source bucket should be rejected during remote target setup");
    let err = err.to_string();

    assert!(err.contains("400 Bad Request"), "unexpected set remote target error: {err}");
    assert!(err.contains("InvalidRequest"), "unexpected set remote target error: {err}");
    assert!(
        err.to_ascii_lowercase().contains("not versioned"),
        "unexpected set remote target error: {err}"
    );

    Ok(())
}

#[tokio::test]
async fn test_replication_check_rejects_unversioned_source_bucket() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let bucket = "replication-check-source-unversioned";
    let client = env.create_s3_client();
    client.create_bucket().bucket(bucket).send().await?;

    let response = run_replication_check(&env, bucket).await?;
    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("InvalidRequest"), "unexpected response: {body}");
    assert!(body.to_ascii_lowercase().contains("versioning"), "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_replication_check_rejects_missing_replication_config() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let bucket = "replication-check-missing-config";
    let client = env.create_s3_client();
    client.create_bucket().bucket(bucket).send().await?;
    enable_bucket_versioning(&env, bucket).await?;

    let response = run_replication_check(&env, bucket).await?;
    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(body.contains("ReplicationConfigurationNotFoundError"), "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_replication_check_rejects_invalid_bucket() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let response = run_replication_check(&env, "replication-check-no-such-bucket").await?;
    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(body.contains("NoSuchBucket"), "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_set_remote_target_rejects_same_bucket_on_same_deployment() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let bucket = "replication-check-same-target";
    let client = env.create_s3_client();
    client.create_bucket().bucket(bucket).send().await?;
    enable_bucket_versioning(&env, bucket).await?;

    let body = serde_json::json!({
        "endpoint": env.address,
        "credentials": {
            "accessKey": env.access_key,
            "secretKey": env.secret_key
        },
        "targetbucket": bucket,
        "secure": false,
        "type": "replication"
    });
    let url = format!(
        "{}/rustfs/admin/v3/set-remote-target?bucket={}",
        env.admin_url(),
        urlencoding::encode(bucket)
    );
    let response = signed_request(
        http::Method::PUT,
        &url,
        &env.access_key,
        &env.secret_key,
        Some(body.to_string().into_bytes()),
        Some("application/json"),
    )
    .await?;

    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("IncorrectEndpoint"), "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_set_remote_target_rejects_unversioned_target_bucket() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-check-src";
    let target_bucket = "replication-check-dst";

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;

    let err = set_legacy_replication_target(&source_env, source_bucket, &target_env, target_bucket)
        .await
        .expect_err("unversioned target bucket should be rejected during remote target setup");
    assert!(
        err.to_string().contains("Remote target bucket not versioned"),
        "unversioned destination must not be misreported as the source: {err}"
    );

    Ok(())
}

#[tokio::test]
async fn test_set_remote_target_update_requires_arn() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-update-needs-arn-src";
    let target_bucket = "replication-update-needs-arn-dst";

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;

    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let response = send_set_replication_target_request(
        &source_env,
        source_bucket,
        true,
        serde_json::json!({
            "endpoint": target_env.address,
            "credentials": {
                "accessKey": target_env.access_key,
                "secretKey": target_env.secret_key
            },
            "targetbucket": target_bucket,
            "secure": false,
            "type": "replication"
        }),
    )
    .await?;

    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("InvalidRequest"), "unexpected response: {body}");
    assert!(body.to_ascii_lowercase().contains("arn is required"), "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_set_remote_target_update_rejects_missing_target() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-update-missing-target-src";
    let target_bucket = "replication-update-missing-target-dst";

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;

    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let response = send_set_replication_target_request(
        &source_env,
        source_bucket,
        true,
        serde_json::json!({
            "endpoint": target_env.address,
            "credentials": {
                "accessKey": target_env.access_key,
                "secretKey": target_env.secret_key
            },
            "targetbucket": target_bucket,
            "secure": false,
            "type": "replication",
            "arn": "arn:aws:s3:us-east-1:123456789012:replication::missing-target"
        }),
    )
    .await?;

    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("InvalidRequest"), "unexpected response: {body}");
    assert!(body.to_ascii_lowercase().contains("target not found"), "unexpected response: {body}");

    Ok(())
}

pub(crate) async fn send_set_replication_target_update_request(
    source_env: &RustFSTestEnvironment,
    source_bucket: &str,
    ops: &[&str],
    body: serde_json::Value,
) -> Result<reqwest::Response, Box<dyn Error + Send + Sync>> {
    let mut url = format!(
        "{}/rustfs/admin/v3/set-remote-target?bucket={}&update=true",
        source_env.admin_url(),
        urlencoding::encode(source_bucket)
    );
    for op in ops {
        url.push_str(&format!("&{op}=true"));
    }
    signed_request(
        http::Method::PUT,
        &url,
        &source_env.access_key,
        &source_env.secret_key,
        Some(body.to_string().into_bytes()),
        Some("application/json"),
    )
    .await
}

async fn fetch_single_target(
    env: &RustFSTestEnvironment,
    bucket: &str,
) -> Result<serde_json::Value, Box<dyn Error + Send + Sync>> {
    let response = list_replication_targets_request(env, Some(bucket)).await?;
    assert_eq!(response.status(), StatusCode::OK);
    let mut targets: Vec<serde_json::Value> = response.json().await?;
    assert_eq!(targets.len(), 1, "expected exactly one remote target");
    Ok(targets.remove(0))
}

#[tokio::test]
async fn test_set_remote_target_partial_update_preserves_credentials() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-partial-update-src";
    let target_bucket = "replication-partial-update-dst";

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;

    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;

    // A sync-only update whose body omits credentials entirely must succeed and
    // leave the stored connection settings untouched.
    let response = send_set_replication_target_update_request(
        &source_env,
        source_bucket,
        &["sync"],
        serde_json::json!({
            "arn": arn,
            "type": "replication",
            "replicationSync": true
        }),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::OK, "sync-only update failed: {}", response.text().await?);

    let target = fetch_single_target(&source_env, source_bucket).await?;
    assert_eq!(target["replicationSync"], serde_json::json!(true));
    assert_eq!(target["endpoint"], serde_json::json!(target_env.address));
    assert_eq!(target["credentials"]["accessKey"], serde_json::json!(target_env.access_key));

    // An update naming no field groups is a no-op: a body carrying a different
    // endpoint and credentials must not leak into the stored target.
    let response = send_set_replication_target_update_request(
        &source_env,
        source_bucket,
        &[],
        serde_json::json!({
            "arn": arn,
            "type": "replication",
            "endpoint": "203.0.113.1:9000",
            "credentials": { "accessKey": "other-access", "secretKey": "other-secret" },
            "targetbucket": "elsewhere",
            "secure": false,
            "replicationSync": false
        }),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::OK, "no-op update failed: {}", response.text().await?);

    let target = fetch_single_target(&source_env, source_bucket).await?;
    assert_eq!(
        target["replicationSync"],
        serde_json::json!(true),
        "no-op update must not change sync mode"
    );
    assert_eq!(
        target["endpoint"],
        serde_json::json!(target_env.address),
        "no-op update must not change endpoint"
    );
    assert_eq!(
        target["credentials"]["accessKey"],
        serde_json::json!(target_env.access_key),
        "no-op update must not change credentials"
    );

    Ok(())
}

#[tokio::test]
async fn test_set_remote_target_rejects_invalid_target_url() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let bucket = "replication-invalid-target-url-src";
    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(bucket).send().await?;
    enable_bucket_versioning(&source_env, bucket).await?;

    let response = send_set_replication_target_request(
        &source_env,
        bucket,
        false,
        serde_json::json!({
            "endpoint": "://invalid-target-url",
            "credentials": {
                "accessKey": "replication",
                "secretKey": "replication"
            },
            "targetbucket": "target-bucket",
            "secure": false,
            "type": "replication"
        }),
    )
    .await?;

    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("InvalidRequest"), "unexpected response: {body}");
    assert!(body.to_ascii_lowercase().contains("invalid target url"), "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_set_remote_target_rejects_self_signed_https_target_without_skip_tls_verify()
-> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = new_replication_source_env()
        .await
        .map_err(|err| std::io::Error::other(format!("create source env failed: {err}")))?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await
        .map_err(|err| std::io::Error::other(format!("start source HTTP server failed: {err}")))?;

    let mut target_env = new_replication_https_target_env()
        .await
        .map_err(|err| std::io::Error::other(format!("create target env failed: {err}")))?;
    let tls_dir = std::path::PathBuf::from(&target_env.temp_dir).join("tls");
    let target_host = target_env
        .url
        .trim_start_matches("https://")
        .split(':')
        .next()
        .ok_or_else(|| std::io::Error::other("target HTTPS URL missing host"))?
        .to_string();
    generate_self_signed_tls_material(&tls_dir, &target_host)
        .await
        .map_err(|err| std::io::Error::other(format!("generate self-signed TLS material failed: {err}")))?;
    start_https_rustfs_server(&mut target_env, &tls_dir)
        .await
        .map_err(|err| std::io::Error::other(format!("start target HTTPS server failed: {err}")))?;
    let https_client =
        insecure_https_client().map_err(|err| std::io::Error::other(format!("build HTTPS client failed: {err}")))?;
    wait_for_https_server_ready(&https_client, &target_env)
        .await
        .map_err(|err| std::io::Error::other(format!("wait for target HTTPS server ready failed: {err}")))?;

    let source_bucket = "replication-self-signed-src";
    let target_bucket = "replication-self-signed-dst";

    let source_client = source_env.create_s3_client();
    source_client
        .create_bucket()
        .bucket(source_bucket)
        .send()
        .await
        .map_err(|err| std::io::Error::other(format!("create source bucket failed: {err}")))?;
    enable_bucket_versioning(&source_env, source_bucket)
        .await
        .map_err(|err| std::io::Error::other(format!("enable source bucket versioning failed: {err}")))?;

    ensure_https_bucket_exists(&https_client, &target_env, target_bucket)
        .await
        .map_err(|err| std::io::Error::other(format!("create target HTTPS bucket failed: {err}")))?;
    enable_bucket_versioning_over_https(&https_client, &target_env, target_bucket)
        .await
        .map_err(|err| std::io::Error::other(format!("enable target HTTPS bucket versioning failed: {err}")))?;

    let err = set_legacy_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: target_env.url.trim_start_matches("https://"),
            access_key: &target_env.access_key,
            secret_key: &target_env.secret_key,
            target_bucket,
            secure: true,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await
    .expect_err("self-signed HTTPS target should fail without skipTlsVerify");
    let err = err.to_string();

    assert!(err.contains("400 Bad Request"), "unexpected HTTPS target setup error: {err}");
    assert!(err.contains("InvalidRequest"), "unexpected HTTPS target setup error: {err}");
    assert!(
        err.to_ascii_lowercase().contains("certificate") || err.to_ascii_lowercase().contains("tls"),
        "unexpected HTTPS target setup error: {err}"
    );

    Ok(())
}

#[tokio::test]
async fn test_set_remote_target_allows_self_signed_https_target_with_skip_tls_verify() -> Result<(), Box<dyn Error + Send + Sync>>
{
    init_logging();

    let mut source_env = new_replication_source_env()
        .await
        .map_err(|err| std::io::Error::other(format!("create source env failed: {err}")))?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await
        .map_err(|err| std::io::Error::other(format!("start source HTTP server failed: {err}")))?;

    let mut target_env = new_replication_https_target_env()
        .await
        .map_err(|err| std::io::Error::other(format!("create target env failed: {err}")))?;
    let tls_dir = std::path::PathBuf::from(&target_env.temp_dir).join("tls");
    let target_host = target_env
        .url
        .trim_start_matches("https://")
        .split(':')
        .next()
        .ok_or_else(|| std::io::Error::other("target HTTPS URL missing host"))?
        .to_string();
    generate_self_signed_tls_material(&tls_dir, &target_host)
        .await
        .map_err(|err| std::io::Error::other(format!("generate self-signed TLS material failed: {err}")))?;
    start_https_rustfs_server(&mut target_env, &tls_dir)
        .await
        .map_err(|err| std::io::Error::other(format!("start target HTTPS server failed: {err}")))?;
    let https_client =
        insecure_https_client().map_err(|err| std::io::Error::other(format!("build HTTPS client failed: {err}")))?;
    wait_for_https_server_ready(&https_client, &target_env)
        .await
        .map_err(|err| std::io::Error::other(format!("wait for target HTTPS server ready failed: {err}")))?;

    let source_bucket = "replication-self-signed-ok-src";
    let target_bucket = "replication-self-signed-ok-dst";
    let object_key = "self-signed-replication.txt";
    let body = "replication over self-signed https should succeed";
    let post_health_check_key = "self-signed-replication-after-health-check.txt";
    let post_health_check_body = "replication should remain available after the target health check";

    let source_client = source_env.create_s3_client();
    source_client
        .create_bucket()
        .bucket(source_bucket)
        .send()
        .await
        .map_err(|err| std::io::Error::other(format!("create source bucket failed: {err}")))?;
    enable_bucket_versioning(&source_env, source_bucket)
        .await
        .map_err(|err| std::io::Error::other(format!("enable source bucket versioning failed: {err}")))?;

    ensure_https_bucket_exists(&https_client, &target_env, target_bucket)
        .await
        .map_err(|err| std::io::Error::other(format!("create target HTTPS bucket failed: {err}")))?;
    enable_bucket_versioning_over_https(&https_client, &target_env, target_bucket)
        .await
        .map_err(|err| std::io::Error::other(format!("enable target HTTPS bucket versioning failed: {err}")))?;

    let target_arn = set_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: target_env.url.trim_start_matches("https://"),
            access_key: &target_env.access_key,
            secret_key: &target_env.secret_key,
            target_bucket,
            secure: true,
            skip_tls_verify: true,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    let response = run_replication_check(&source_env, source_bucket).await?;
    assert_eq!(response.status(), StatusCode::OK);

    source_client
        .put_object()
        .bucket(source_bucket)
        .key(object_key)
        .body(ByteStream::from(body.as_bytes().to_vec()))
        .send()
        .await?;

    wait_for_replicated_object_over_https(&https_client, &target_env, target_bucket, object_key, body).await?;

    wait_for_remote_target_health_check(&source_env, source_bucket, &target_arn).await?;
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(post_health_check_key)
        .body(ByteStream::from(post_health_check_body.as_bytes().to_vec()))
        .send()
        .await?;

    wait_for_replicated_object_over_https(
        &https_client,
        &target_env,
        target_bucket,
        post_health_check_key,
        post_health_check_body,
    )
    .await?;

    Ok(())
}

#[tokio::test]
async fn test_set_remote_target_rejects_private_ca_https_target_without_ca_cert_pem() -> Result<(), Box<dyn Error + Send + Sync>>
{
    init_logging();

    let mut source_env = new_replication_source_env()
        .await
        .map_err(|err| std::io::Error::other(format!("create source env failed: {err}")))?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await
        .map_err(|err| std::io::Error::other(format!("start source HTTP server failed: {err}")))?;

    let mut target_env = new_replication_https_target_env()
        .await
        .map_err(|err| std::io::Error::other(format!("create target env failed: {err}")))?;
    let tls_dir = std::path::PathBuf::from(&target_env.temp_dir).join("tls");
    let target_host = target_env
        .url
        .trim_start_matches("https://")
        .split(':')
        .next()
        .ok_or_else(|| std::io::Error::other("target HTTPS URL missing host"))?
        .to_string();
    let ca_cert_pem = generate_private_ca_tls_material(&tls_dir, &target_host)
        .await
        .map_err(|err| std::io::Error::other(format!("generate private CA TLS material failed: {err}")))?;
    start_https_rustfs_server(&mut target_env, &tls_dir)
        .await
        .map_err(|err| std::io::Error::other(format!("start target HTTPS server failed: {err}")))?;
    let https_client =
        trusted_https_client(&ca_cert_pem).map_err(|err| std::io::Error::other(format!("build HTTPS client failed: {err}")))?;
    wait_for_https_server_ready(&https_client, &target_env)
        .await
        .map_err(|err| std::io::Error::other(format!("wait for target HTTPS server ready failed: {err}")))?;

    let source_bucket = "replication-private-ca-src";
    let target_bucket = "replication-private-ca-dst";

    let source_client = source_env.create_s3_client();
    source_client
        .create_bucket()
        .bucket(source_bucket)
        .send()
        .await
        .map_err(|err| std::io::Error::other(format!("create source bucket failed: {err}")))?;
    enable_bucket_versioning(&source_env, source_bucket)
        .await
        .map_err(|err| std::io::Error::other(format!("enable source bucket versioning failed: {err}")))?;

    ensure_https_bucket_exists(&https_client, &target_env, target_bucket)
        .await
        .map_err(|err| std::io::Error::other(format!("create target HTTPS bucket failed: {err}")))?;
    enable_bucket_versioning_over_https(&https_client, &target_env, target_bucket)
        .await
        .map_err(|err| std::io::Error::other(format!("enable target HTTPS bucket versioning failed: {err}")))?;

    let err = set_legacy_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: target_env.url.trim_start_matches("https://"),
            access_key: &target_env.access_key,
            secret_key: &target_env.secret_key,
            target_bucket,
            secure: true,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await
    .expect_err("private CA HTTPS target should fail without caCertPem");
    let err = err.to_string();

    assert!(err.contains("400 Bad Request"), "unexpected private CA target setup error: {err}");
    assert!(err.contains("InvalidRequest"), "unexpected private CA target setup error: {err}");
    assert!(
        err.to_ascii_lowercase().contains("certificate") || err.to_ascii_lowercase().contains("tls"),
        "unexpected private CA target setup error: {err}"
    );

    Ok(())
}

#[tokio::test]
async fn test_set_remote_target_allows_private_ca_https_target_with_ca_cert_pem() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = new_replication_source_env()
        .await
        .map_err(|err| std::io::Error::other(format!("create source env failed: {err}")))?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await
        .map_err(|err| std::io::Error::other(format!("start source HTTP server failed: {err}")))?;

    let mut target_env = new_replication_https_target_env()
        .await
        .map_err(|err| std::io::Error::other(format!("create target env failed: {err}")))?;
    let tls_dir = std::path::PathBuf::from(&target_env.temp_dir).join("tls");
    let target_host = target_env
        .url
        .trim_start_matches("https://")
        .split(':')
        .next()
        .ok_or_else(|| std::io::Error::other("target HTTPS URL missing host"))?
        .to_string();
    let ca_cert_pem = generate_private_ca_tls_material(&tls_dir, &target_host)
        .await
        .map_err(|err| std::io::Error::other(format!("generate private CA TLS material failed: {err}")))?;
    start_https_rustfs_server(&mut target_env, &tls_dir)
        .await
        .map_err(|err| std::io::Error::other(format!("start target HTTPS server failed: {err}")))?;
    let https_client =
        trusted_https_client(&ca_cert_pem).map_err(|err| std::io::Error::other(format!("build HTTPS client failed: {err}")))?;
    wait_for_https_server_ready(&https_client, &target_env)
        .await
        .map_err(|err| std::io::Error::other(format!("wait for target HTTPS server ready failed: {err}")))?;

    let source_bucket = "replication-private-ca-ok-src";
    let target_bucket = "replication-private-ca-ok-dst";
    let object_key = "private-ca-replication.txt";
    let body = "replication over private ca https should succeed";

    let source_client = source_env.create_s3_client();
    source_client
        .create_bucket()
        .bucket(source_bucket)
        .send()
        .await
        .map_err(|err| std::io::Error::other(format!("create source bucket failed: {err}")))?;
    enable_bucket_versioning(&source_env, source_bucket)
        .await
        .map_err(|err| std::io::Error::other(format!("enable source bucket versioning failed: {err}")))?;

    ensure_https_bucket_exists(&https_client, &target_env, target_bucket)
        .await
        .map_err(|err| std::io::Error::other(format!("create target HTTPS bucket failed: {err}")))?;
    enable_bucket_versioning_over_https(&https_client, &target_env, target_bucket)
        .await
        .map_err(|err| std::io::Error::other(format!("enable target HTTPS bucket versioning failed: {err}")))?;

    let target_arn = set_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: target_env.url.trim_start_matches("https://"),
            access_key: &target_env.access_key,
            secret_key: &target_env.secret_key,
            target_bucket,
            secure: true,
            skip_tls_verify: false,
            ca_cert_pem: Some(&ca_cert_pem),
        },
    )
    .await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    let response = run_replication_check(&source_env, source_bucket).await?;
    assert_eq!(response.status(), StatusCode::OK);

    source_client
        .put_object()
        .bucket(source_bucket)
        .key(object_key)
        .body(ByteStream::from(body.as_bytes().to_vec()))
        .send()
        .await?;

    wait_for_replicated_object_over_https(&https_client, &target_env, target_bucket, object_key, body).await?;

    Ok(())
}

#[tokio::test]
async fn test_list_remote_targets_rejects_empty_bucket() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let response = list_replication_targets_request(&env, Some("")).await?;
    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("InvalidRequest"), "unexpected response: {body}");
    assert!(body.to_ascii_lowercase().contains("bucket is required"), "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_list_remote_targets_rejects_invalid_bucket() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let response = list_replication_targets_request(&env, Some("missing-replication-target-bucket")).await?;
    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(body.contains("NoSuchBucket"), "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_remove_remote_target_rejects_missing_target() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let bucket = "replication-remove-missing-target";
    let target_bucket = "replication-remove-missing-target-dst";

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;

    enable_bucket_versioning(&source_env, bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let arn = set_replication_target(&source_env, bucket, &target_env, target_bucket).await?;

    let first_remove = remove_replication_target(&source_env, bucket, &arn).await?;
    assert_eq!(first_remove.status(), StatusCode::NO_CONTENT);

    let response = remove_replication_target(&source_env, bucket, &arn).await?;
    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("InvalidRequest"), "unexpected response: {body}");
    assert!(body.to_ascii_lowercase().contains("not found"), "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_remove_remote_target_rejects_missing_arn() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let bucket = "replication-remove-missing-arn";
    let client = env.create_s3_client();
    client.create_bucket().bucket(bucket).send().await?;
    enable_bucket_versioning(&env, bucket).await?;

    let response = remove_replication_target_request(&env, Some(bucket), None).await?;
    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("InvalidRequest"), "unexpected response: {body}");
    assert!(body.to_ascii_lowercase().contains("arn is required"), "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_remove_remote_target_rejects_invalid_bucket() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let response = remove_replication_target_request(
        &env,
        Some("missing-replication-remove-bucket"),
        Some("arn:aws:s3:us-east-1:123456789012:replication::missing"),
    )
    .await?;
    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(body.contains("NoSuchBucket"), "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_remove_remote_target_rejects_target_used_by_replication() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let (source_env, _target_env, source_bucket) = build_replication_pair(true).await?;
    let targets_url = format!(
        "{}/rustfs/admin/v3/list-remote-targets?bucket={}",
        source_env.admin_url(),
        urlencoding::encode(&source_bucket)
    );
    let targets_response = signed_request(
        http::Method::GET,
        &targets_url,
        &source_env.access_key,
        &source_env.secret_key,
        None,
        None,
    )
    .await?;
    assert_eq!(targets_response.status(), StatusCode::OK);
    let targets: Vec<serde_json::Value> = targets_response.json().await?;
    let arn = targets
        .first()
        .and_then(|target| target.get("arn"))
        .and_then(|arn| arn.as_str())
        .ok_or("replication target arn missing")?
        .to_string();

    let response = remove_replication_target(&source_env, &source_bucket, &arn).await?;
    let status = response.status();
    let body = response.text().await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("InvalidRequest"), "unexpected response: {body}");
    assert!(body.to_ascii_lowercase().contains("removal disallowed"), "unexpected response: {body}");

    Ok(())
}

#[tokio::test]
async fn test_delete_bucket_replication_removes_remote_target() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-delete-config-src";
    let target_bucket = "replication-delete-config-dst";

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    let delete_response = delete_bucket_replication(&source_env, source_bucket).await?;
    assert!(
        delete_response.status().is_success(),
        "unexpected delete status: {}",
        delete_response.status()
    );

    let targets_response = list_replication_targets_request(&source_env, Some(source_bucket)).await?;
    assert_eq!(targets_response.status(), StatusCode::OK);
    let targets: Vec<serde_json::Value> = targets_response.json().await?;
    assert!(
        targets
            .iter()
            .all(|target| target.get("arn").and_then(|arn| arn.as_str()) != Some(target_arn.as_str())),
        "deleted replication config left stale target {target_arn}: {targets:?}"
    );

    let recreated_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &recreated_arn).await?;

    Ok(())
}

#[tokio::test]
async fn test_bucket_replication_replicates_put_object_issue_2539() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "issue-2539-src";
    let target_bucket = "issue-2539-dst";
    let object_key = "put-object.txt";
    let body = "bucket replication should copy PutObject payload";

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    source_client
        .put_object()
        .bucket(source_bucket)
        .key(object_key)
        .body(ByteStream::from(body.as_bytes().to_vec()))
        .send()
        .await?;

    wait_for_replicated_object(&target_client, target_bucket, object_key, body).await?;

    Ok(())
}

#[tokio::test]
async fn test_bucket_replication_converges_delete_marker_and_version_purge() -> TestResult {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let source_log = format!("{}/source.log", source_env.temp_dir);
    source_env.capture_log_path = Some(source_log.clone());
    let mut source_env_vars = replication_fast_env();
    source_env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_env.start_rustfs_server_with_env(vec![], &source_env_vars).await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-delete-state-src";
    let target_bucket = "replication-delete-state-dst";
    let object_key = "versioned-object.txt";
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication_with_delete_statuses(&source_env, source_bucket, &target_arn, "Enabled", Some("Enabled")).await?;

    let first_put = source_client
        .put_object()
        .bucket(source_bucket)
        .key(object_key)
        .body(ByteStream::from_static(b"versioned replication payload v1"))
        .send()
        .await?;
    let purged_version_id = first_put
        .version_id()
        .ok_or("first source PUT omitted version ID")?
        .to_string();
    let second_put = source_client
        .put_object()
        .bucket(source_bucket)
        .key(object_key)
        .body(ByteStream::from_static(b"versioned replication payload v2"))
        .send()
        .await?;
    let retained_version_id = second_put
        .version_id()
        .ok_or("second source PUT omitted version ID")?
        .to_string();
    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;

    let delete = source_client
        .delete_object()
        .bucket(source_bucket)
        .key(object_key)
        .send()
        .await?;
    let delete_marker_version_id = delete.version_id().ok_or("source DELETE omitted marker version ID")?;
    assert_eq!(delete.delete_marker(), Some(true));
    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;
    assert!(
        list_replication_state(&target_client, target_bucket)
            .await?
            .iter()
            .any(|entry| entry.delete_marker && entry.version_id == delete_marker_version_id),
        "target did not preserve the source delete-marker version ID"
    );

    let wait_for_source_writeback = || async {
        let metrics_url = format!("{}/{source_bucket}?replication-metrics", source_env.url);
        timeout(Duration::from_secs(30), async {
            loop {
                let response = signed_request(
                    http::Method::GET,
                    &metrics_url,
                    &source_env.access_key,
                    &source_env.secret_key,
                    None,
                    None,
                )
                .await?;
                let metrics: serde_json::Value = response.error_for_status()?.json().await?;
                let queued = metrics["queued"]["curr"]["count"]
                    .as_f64()
                    .ok_or("missing replication queue count")?;
                if metrics["provider_available"] == true && queued == 0.0 {
                    return Ok::<(), Box<dyn Error + Send + Sync>>(());
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await?
    };
    wait_for_source_writeback().await?;

    let purged = source_client
        .delete_objects()
        .bucket(source_bucket)
        .delete(
            Delete::builder()
                .objects(
                    ObjectIdentifier::builder()
                        .key(object_key)
                        .version_id(&purged_version_id)
                        .build()?,
                )
                .objects(
                    ObjectIdentifier::builder()
                        .key(object_key)
                        .version_id(delete_marker_version_id)
                        .build()?,
                )
                .build()?,
        )
        .send()
        .await?;
    assert!(purged.errors().is_empty(), "batch version purge failed: {:?}", purged.errors());
    assert_eq!(purged.deleted().len(), 2, "both the data version and marker must be purged");
    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;
    let target_state = list_replication_state(&target_client, target_bucket).await?;
    assert!(
        target_state.iter().all(|entry| entry.version_id != purged_version_id),
        "target retained the explicitly purged object version"
    );
    assert!(
        target_state.iter().all(|entry| entry.version_id != delete_marker_version_id),
        "target retained the explicitly purged delete marker"
    );
    assert!(
        target_state
            .iter()
            .any(|entry| !entry.delete_marker && entry.version_id == retained_version_id),
        "target removed the non-selected object version: {target_state:?}"
    );
    let retained = target_client
        .get_object()
        .bucket(target_bucket)
        .key(object_key)
        .version_id(&retained_version_id)
        .send()
        .await?;
    assert_eq!(retained.body.collect().await?.into_bytes().as_ref(), b"versioned replication payload v2");

    // Wait for the source workers to finish their final writeback, which runs
    // after the remote purge has already become visible (rustfs#9121).
    wait_for_source_writeback().await?;
    let logs = fs::read_to_string(source_log).await?;
    let writeback_failures: Vec<_> = logs
        .lines()
        .filter(|line| line.contains("apply_replication_delete_state"))
        .collect();
    assert!(
        writeback_failures.is_empty(),
        "a completed batch purge must not report a source writeback failure: {writeback_failures:?}"
    );

    Ok(())
}

/// Regression for rustfs/backlog#2340 (not Wasabi specific): a directory
/// marker (`prefix/` with a body) in a versioned bucket is stored as the null
/// version, like MinIO (`putOpts`: "for directory objects skip creating new
/// versions"), and must still replicate to completion instead of staying
/// `PENDING`.
#[tokio::test]
async fn test_bucket_replication_replicates_directory_marker_in_versioned_bucket() -> TestResult {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut source_env_vars = replication_fast_env();
    source_env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_env.start_rustfs_server_with_env(vec![], &source_env_vars).await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-dir-marker-src";
    let target_bucket = "replication-dir-marker-dst";
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;
    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    let marker_key = "dir/trailing/";
    let body = b"directory marker body";
    let put = source_client
        .put_object()
        .bucket(source_bucket)
        .key(marker_key)
        .body(ByteStream::from_static(body))
        .send()
        .await?;
    assert_eq!(
        put.version_id(),
        Some("null"),
        "a directory marker must expose its null version without leaking the internal nil UUID"
    );

    wait_for_source_replication_status(&source_client, source_bucket, marker_key, "COMPLETED", false).await?;

    let replica = target_client
        .get_object()
        .bucket(target_bucket)
        .key(marker_key)
        .send()
        .await?;
    assert_eq!(replica.body.collect().await?.into_bytes().as_ref(), body);
    let listed = target_client
        .list_object_versions()
        .bucket(target_bucket)
        .prefix(marker_key)
        .send()
        .await?;
    let marker_versions: Vec<_> = listed.versions().iter().filter(|v| v.key() == Some(marker_key)).collect();
    assert_eq!(marker_versions.len(), 1, "the marker must land exactly once: {marker_versions:?}");
    assert_eq!(
        marker_versions[0].version_id(),
        Some("null"),
        "the replica keeps the null version identity"
    );

    Ok(())
}

/// Regression for rustfs/backlog#2340 (not Wasabi specific): permanently
/// deleting a version whose payload lives in a data dir must leave the source
/// clean once the purge replicates. Managed-SSE objects are never inlined and a
/// plain object above the inline threshold takes the same layout. The version
/// retained with a pending purge used to lose its data dir, so the purge state
/// could never be applied (`VersionNotFound` on every retry) and the bucket
/// stayed `BucketNotEmpty` while `ListObjectVersions` was already empty.
#[tokio::test]
async fn test_bucket_replication_version_purge_of_non_inline_object_releases_source_bucket() -> TestResult {
    init_logging();

    let (source_env, target_env, source_bucket, target_bucket) = build_sse_replication_pair("purge-datadir", true, true).await?;
    let target_arn = wait_for_remote_target_arn(&source_env, &source_bucket).await?;
    put_bucket_replication_with_delete_statuses(&source_env, &source_bucket, &target_arn, "Enabled", Some("Enabled")).await?;
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    let sse_key = "sse-object.bin";
    let large_key = "large-object.bin";
    let sse_put = source_client
        .put_object()
        .bucket(&source_bucket)
        .key(sse_key)
        .body(ByteStream::from_static(b"encrypted source payload"))
        .server_side_encryption(ServerSideEncryption::Aes256)
        .send()
        .await?;
    let large_put = source_client
        .put_object()
        .bucket(&source_bucket)
        .key(large_key)
        .body(ByteStream::from(vec![0x5a; 2 * 1024 * 1024]))
        .send()
        .await?;
    let purged = [
        (sse_key, sse_put.version_id().ok_or("SSE PUT omitted version ID")?.to_string()),
        (large_key, large_put.version_id().ok_or("large PUT omitted version ID")?.to_string()),
    ];
    // Managed-SSE listings may omit ETags. Check the replicated version's body
    // before deleting it rather than comparing keyless listing fingerprints.
    for (key, version_id) in &purged {
        let source_body = get_version_body(&source_client, &source_bucket, key, version_id).await?;
        let expected_sha256: [u8; 32] = Sha256::digest(&source_body).into();
        wait_for_replicated_sha256(&target_client, &target_bucket, key, expected_sha256).await?;
        let target_body = get_version_body(&target_client, &target_bucket, key, version_id).await?;
        assert_eq!(target_body, source_body, "replicated version body differs for {key}/{version_id}");
    }

    for (key, version_id) in &purged {
        source_client
            .delete_object()
            .bucket(&source_bucket)
            .key(*key)
            .version_id(version_id)
            .send()
            .await?;
    }
    // The purge state is applied on the source asynchronously after the target
    // acknowledges the delete; only then does the retained version go away and
    // the bucket become deletable. A listing that is empty while DeleteBucket
    // keeps answering BucketNotEmpty is exactly the regression.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let listing = source_client.list_object_versions().bucket(&source_bucket).send().await?;
        let listed = listing.versions().len() + listing.delete_markers().len();
        match source_client.delete_bucket().bucket(&source_bucket).send().await {
            Ok(_) => break,
            Err(err) if err.code() == Some("BucketNotEmpty") => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(format!(
                        "source bucket stayed BucketNotEmpty after the version purge replicated; \
                         ListObjectVersions shows {listed} entries"
                    )
                    .into());
                }
                sleep(Duration::from_millis(500)).await;
            }
            Err(err) => return Err(err.into()),
        }
    }

    let target_state = list_replication_state(&target_client, &target_bucket).await?;
    assert!(target_state.is_empty(), "target retained an explicitly purged version: {target_state:?}");

    Ok(())
}

/// Regression for rustfs/backlog#2340 (not Wasabi specific): a single-part
/// object uploaded with `x-amz-checksum-*` must reach the target with the same
/// checksum. The outbound options keyed the stored record by algorithm name,
/// which the target client sent as `x-amz-meta-*` user metadata, so a replica
/// never carried a checksum although the source HEAD returned one.
#[tokio::test]
async fn test_bucket_replication_forwards_single_part_object_checksums() -> TestResult {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut source_env_vars = replication_fast_env();
    source_env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_env.start_rustfs_server_with_env(vec![], &source_env_vars).await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-checksum-src";
    let target_bucket = "replication-checksum-dst";
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;
    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    let body = b"123456789";
    let crc32_key = "checksum-crc32.txt";
    let sha256_key = "checksum-sha256.txt";
    let crc32_put = source_client
        .put_object()
        .bucket(source_bucket)
        .key(crc32_key)
        .body(ByteStream::from_static(body))
        .metadata("fixture", "retained")
        .tagging("fixture=retained")
        .checksum_algorithm(aws_sdk_s3::types::ChecksumAlgorithm::Crc32)
        .send()
        .await?;
    let expected_crc32 = crc32_put.checksum_crc32().ok_or("source PUT omitted CRC32")?.to_string();
    let sha256_put = source_client
        .put_object()
        .bucket(source_bucket)
        .key(sha256_key)
        .body(ByteStream::from_static(body))
        .checksum_algorithm(aws_sdk_s3::types::ChecksumAlgorithm::Sha256)
        .send()
        .await?;
    let expected_sha256 = sha256_put.checksum_sha256().ok_or("source PUT omitted SHA256")?.to_string();

    for key in [crc32_key, sha256_key] {
        wait_for_source_replication_status(&source_client, source_bucket, key, "COMPLETED", false).await?;
    }

    let replica = target_client
        .head_object()
        .bucket(target_bucket)
        .key(crc32_key)
        .checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled)
        .send()
        .await?;
    assert_eq!(replica.checksum_crc32(), Some(expected_crc32.as_str()), "replica lost the CRC32 checksum");
    assert_eq!(replica.version_id(), crc32_put.version_id());
    let metadata = replica.metadata().ok_or("first replica omitted source metadata")?;
    assert_eq!(metadata.len(), 1, "first replica copied unexpected metadata keys");
    assert_eq!(metadata.get("fixture").map(String::as_str), Some("retained"));
    let tags = target_client
        .get_object_tagging()
        .bucket(target_bucket)
        .key(crc32_key)
        .set_version_id(crc32_put.version_id().map(ToOwned::to_owned))
        .send()
        .await?;
    assert_eq!(tags.tag_set().len(), 1);
    assert_eq!((tags.tag_set()[0].key(), tags.tag_set()[0].value()), ("fixture", "retained"));
    let body_read = target_client
        .get_object()
        .bucket(target_bucket)
        .key(crc32_key)
        .set_version_id(crc32_put.version_id().map(ToOwned::to_owned))
        .send()
        .await?
        .body
        .collect()
        .await?;
    assert_eq!(body_read.into_bytes().as_ref(), body);
    let replica = target_client
        .head_object()
        .bucket(target_bucket)
        .key(sha256_key)
        .checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled)
        .send()
        .await?;
    assert_eq!(
        replica.checksum_sha256(),
        Some(expected_sha256.as_str()),
        "replica lost the SHA256 checksum"
    );
    // The bare algorithm name must not leak as user metadata either.
    assert!(
        replica
            .metadata()
            .is_none_or(|meta| !meta.keys().any(|k| k.eq_ignore_ascii_case("sha256"))),
        "replica carries the checksum as user metadata: {:?}",
        replica.metadata()
    );

    Ok(())
}

#[tokio::test]
async fn test_bucket_replication_disabled_delete_marker_does_not_propagate() -> TestResult {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut source_env_vars = replication_fast_env();
    source_env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_env.start_rustfs_server_with_env(vec![], &source_env_vars).await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-no-delete-marker-src";
    let target_bucket = "replication-no-delete-marker-dst";
    let object_key = "retained-object.txt";
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication_with_delete_statuses(&source_env, source_bucket, &target_arn, "Disabled", None).await?;

    source_client
        .put_object()
        .bucket(source_bucket)
        .key(object_key)
        .body(ByteStream::from_static(b"delete-marker replication disabled"))
        .send()
        .await?;
    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;

    let delete = source_client
        .delete_object()
        .bucket(source_bucket)
        .key(object_key)
        .send()
        .await?;
    let delete_marker_version_id = delete
        .version_id()
        .ok_or("source DELETE omitted marker version ID")?
        .to_string();

    let observation_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let target_state = list_replication_state(&target_client, target_bucket).await?;
        assert!(
            target_state.iter().all(|entry| !entry.delete_marker),
            "disabled delete-marker replication unexpectedly created a target marker: {target_state:?}"
        );
        if tokio::time::Instant::now() >= observation_deadline {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }

    let retained = target_client
        .get_object()
        .bucket(target_bucket)
        .key(object_key)
        .send()
        .await?;
    assert_eq!(
        retained.body.collect().await?.into_bytes().as_ref(),
        b"delete-marker replication disabled"
    );

    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(object_key)
        .version_id(delete_marker_version_id)
        .send()
        .await?;
    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;

    Ok(())
}

/// Bounded executable slice for backlog#1620. It deliberately uses real
/// source and target RustFS processes and leaves the full MinIO
/// interoperability profile for a runner that provisions MinIO credentials
/// and a reachable endpoint.
#[tokio::test]
async fn test_bucket_replication_acceptance_matrix_local_dual_targets() -> TestResult {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut source_env_vars = replication_fast_env();
    source_env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    // This matrix verifies request-time rule/admission behavior. Keep the
    // background existing-object scanner outside the observation window: with
    // ExistingObjectReplication enabled it may legitimately discover an
    // object after its tags change, which is a separate data-replication path
    // that PR #5696 intentionally did not alter.
    source_env_vars.push(("RUSTFS_SCANNER_START_DELAY_SECS", "300"));
    source_env.start_rustfs_server_with_env(vec![], &source_env_vars).await?;

    let mut target_env_a = RustFSTestEnvironment::new_with_management().await?;
    target_env_a
        .start_rustfs_server_without_cleanup_with_env(&source_env_vars)
        .await?;
    let mut target_env_b = RustFSTestEnvironment::new_with_management().await?;
    target_env_b
        .start_rustfs_server_without_cleanup_with_env(&source_env_vars)
        .await?;

    let source_bucket = "replication-acceptance-src";
    let target_bucket_a = "replication-acceptance-dst-a";
    let target_bucket_b = "replication-acceptance-dst-b";
    let source_client = source_env.create_s3_client();
    let target_client_a = target_env_a.create_s3_client();
    let target_client_b = target_env_b.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client_a.create_bucket().bucket(target_bucket_a).send().await?;
    target_client_b.create_bucket().bucket(target_bucket_b).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env_a, target_bucket_a).await?;
    enable_bucket_versioning(&target_env_b, target_bucket_b).await?;

    let target_a_arn = set_replication_target(&source_env, source_bucket, &target_env_a, target_bucket_a).await?;
    let target_b_arn = set_replication_target(&source_env, source_bucket, &target_env_b, target_bucket_b).await?;
    let body = format!(
        r#"<ReplicationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Role></Role>
  <Rule>
    <ID>matrix-prefix</ID>
    <Priority>110</Priority>
    <Status>Enabled</Status>
    <Filter><Prefix>prefix/</Prefix></Filter>
    <DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication>
    <DeleteReplication><Status>Enabled</Status></DeleteReplication>
    <ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication>
    <SourceSelectionCriteria><ReplicaModifications><Status>Enabled</Status></ReplicaModifications></SourceSelectionCriteria>
    <Destination><Bucket>{target_a_arn}</Bucket></Destination>
  </Rule>
  <Rule>
    <ID>matrix-both-prefix</ID>
    <Priority>120</Priority>
    <Status>Enabled</Status>
    <Filter><Prefix>both/</Prefix></Filter>
    <DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication>
    <DeleteReplication><Status>Enabled</Status></DeleteReplication>
    <ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication>
    <Destination><Bucket>{target_a_arn}</Bucket></Destination>
  </Rule>
  <Rule>
    <ID>matrix-tag</ID>
    <Priority>130</Priority>
    <Status>Enabled</Status>
    <Filter><Tag><Key>route</Key><Value>tagged</Value></Tag></Filter>
    <DeleteMarkerReplication><Status>Disabled</Status></DeleteMarkerReplication>
    <DeleteReplication><Status>Enabled</Status></DeleteReplication>
    <ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication>
    <Destination><Bucket>{target_b_arn}</Bucket></Destination>
  </Rule>
  <Rule>
    <ID>matrix-and-tags</ID>
    <Priority>135</Priority>
    <Status>Enabled</Status>
    <Filter><And><Prefix>and-tags/</Prefix><Tag><Key>env</Key><Value>prod</Value></Tag><Tag><Key>tier</Key><Value>gold</Value></Tag></And></Filter>
    <DeleteMarkerReplication><Status>Disabled</Status></DeleteMarkerReplication>
    <DeleteReplication><Status>Enabled</Status></DeleteReplication>
    <ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication>
    <Destination><Bucket>{target_b_arn}</Bucket></Destination>
  </Rule>
  <Rule>
    <ID>matrix-disabled</ID>
    <Priority>140</Priority>
    <Status>Disabled</Status>
    <Filter><Prefix>disabled/</Prefix></Filter>
    <DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication>
    <DeleteReplication><Status>Enabled</Status></DeleteReplication>
    <ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication>
    <Destination><Bucket>{target_b_arn}</Bucket></Destination>
  </Rule>
  <Rule>
    <ID>matrix-priority-high</ID>
    <Priority>200</Priority>
    <Status>Enabled</Status>
    <Filter><Prefix>priority/</Prefix></Filter>
    <DeleteMarkerReplication><Status>Disabled</Status></DeleteMarkerReplication>
    <DeleteReplication><Status>Enabled</Status></DeleteReplication>
    <ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication>
    <Destination><Bucket>{target_a_arn}</Bucket></Destination>
  </Rule>
  <Rule>
    <ID>matrix-priority-low</ID>
    <Priority>100</Priority>
    <Status>Enabled</Status>
    <Filter><Prefix>priority/</Prefix></Filter>
    <DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication>
    <DeleteReplication><Status>Enabled</Status></DeleteReplication>
    <ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication>
    <Destination><Bucket>{target_a_arn}</Bucket></Destination>
  </Rule>
</ReplicationConfiguration>"#
    );
    let url = format!("{}/{source_bucket}?replication", source_env.url);
    let response = signed_request(
        http::Method::PUT,
        &url,
        &source_env.access_key,
        &source_env.secret_key,
        Some(body.into_bytes()),
        Some("application/xml"),
    )
    .await?;

    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("put replication acceptance matrix failed: {status} {body}").into());
    }

    let saved_config = get_bucket_replication(&source_env, source_bucket).await?.text().await?;
    for expected in [
        "matrix-prefix",
        "matrix-tag",
        "matrix-disabled",
        "matrix-and-tags",
        "matrix-priority-high",
        "Priority>200",
        "<Status>Disabled</Status>",
        "<Key>route</Key>",
    ] {
        assert!(saved_config.contains(expected), "replication config omitted {expected}: {saved_config}");
    }

    let version_one = source_client
        .put_object()
        .bucket(source_bucket)
        .key("prefix/versions.txt")
        .body(ByteStream::from_static(b"version-one"))
        .send()
        .await?;
    let version_one_id = version_one
        .version_id()
        .ok_or("first matrix PUT omitted version ID")?
        .to_string();
    let version_two = source_client
        .put_object()
        .bucket(source_bucket)
        .key("prefix/versions.txt")
        .body(ByteStream::from_static(b"version-two"))
        .send()
        .await?;
    let version_two_id = version_two
        .version_id()
        .ok_or("second matrix PUT omitted version ID")?
        .to_string();
    wait_for_replication_state(&target_client_a, target_bucket_a, "prefix object did not replicate", |state| {
        state
            .iter()
            .any(|entry| entry.key == "prefix/versions.txt" && entry.version_id == version_two_id)
    })
    .await?;

    let delete_marker = source_client
        .delete_object()
        .bucket(source_bucket)
        .key("prefix/versions.txt")
        .send()
        .await?;
    let delete_marker_id = delete_marker
        .version_id()
        .ok_or("matrix DELETE omitted marker version ID")?
        .to_string();
    wait_for_replication_state(&target_client_a, target_bucket_a, "enabled delete marker did not replicate", |state| {
        state
            .iter()
            .any(|entry| entry.key == "prefix/versions.txt" && entry.delete_marker && entry.version_id == delete_marker_id)
    })
    .await?;

    source_client
        .delete_object()
        .bucket(source_bucket)
        .key("prefix/versions.txt")
        .version_id(&version_one_id)
        .send()
        .await?;
    wait_for_replication_state(&target_client_a, target_bucket_a, "enabled version purge did not replicate", |state| {
        state.iter().all(|entry| entry.version_id != version_one_id)
    })
    .await?;

    source_client
        .put_object()
        .bucket(source_bucket)
        .key("priority/object.txt")
        .body(ByteStream::from_static(b"priority winner"))
        .send()
        .await?;
    wait_for_user_get_object(&target_client_a, target_bucket_a, "priority/object.txt").await?;
    source_client
        .delete_object()
        .bucket(source_bucket)
        .key("priority/object.txt")
        .send()
        .await?;
    sleep(Duration::from_secs(3)).await;
    let priority_state = list_replication_state(&target_client_a, target_bucket_a).await?;
    assert!(
        priority_state
            .iter()
            .any(|entry| entry.key == "priority/object.txt" && !entry.delete_marker),
        "priority rule did not retain the object version: {priority_state:?}"
    );
    assert!(
        priority_state
            .iter()
            .all(|entry| !(entry.key == "priority/object.txt" && entry.delete_marker)),
        "lower-priority delete-marker rule overrode the higher-priority disabled rule: {priority_state:?}"
    );

    source_client
        .put_object()
        .bucket(source_bucket)
        .key("tagged/object.txt")
        .tagging("route=tagged")
        .body(ByteStream::from_static(b"tag filter"))
        .send()
        .await?;
    wait_for_user_get_object(&target_client_b, target_bucket_b, "tagged/object.txt").await?;
    source_client
        .put_object()
        .bucket(source_bucket)
        .key("tagged/no-match.txt")
        .body(ByteStream::from_static(b"not tagged"))
        .send()
        .await?;
    assert_replication_key_absent(&target_client_b, target_bucket_b, "tagged/no-match.txt", Duration::from_secs(3)).await?;

    // A metadata edit must not retroactively admit data that failed the tag
    // filter at PUT time. This is the PR #5696 safety boundary: the target ARN
    // has no persisted data-admission state for this version, so adding the
    // matching tag later remains metadata-only and fails closed.
    put_single_tag_current(&source_client, source_bucket, "tagged/no-match.txt", "route", "tagged").await?;
    assert_replication_key_absent(&target_client_b, target_bucket_b, "tagged/no-match.txt", Duration::from_secs(3)).await?;

    // S3 and MinIO both read `And.Tags` as AND: an object carrying only one of
    // the required tags is not admitted. Matching any single tag would push
    // data to a destination the rule never selected (backlog#2366 P1-1), and
    // the two-tag rule is the shape `mc replicate add --tags "k1=v1&k2=v2"`
    // writes, so a single-tag rule passing is not evidence for this.
    source_client
        .put_object()
        .bucket(source_bucket)
        .key("and-tags/partial.txt")
        .tagging("env=prod")
        .body(ByteStream::from_static(b"one of two tags"))
        .send()
        .await?;
    assert_replication_key_absent(&target_client_b, target_bucket_b, "and-tags/partial.txt", Duration::from_secs(3)).await?;
    source_client
        .put_object()
        .bucket(source_bucket)
        .key("and-tags/full.txt")
        .tagging("env=prod&tier=gold")
        .body(ByteStream::from_static(b"both tags"))
        .send()
        .await?;
    wait_for_user_get_object(&target_client_b, target_bucket_b, "and-tags/full.txt").await?;

    source_client
        .put_object()
        .bucket(source_bucket)
        .key("both/object.txt")
        .tagging("route=tagged")
        .body(ByteStream::from_static(b"mixed targets"))
        .send()
        .await?;
    tokio::try_join!(
        wait_for_user_get_object(&target_client_a, target_bucket_a, "both/object.txt"),
        wait_for_user_get_object(&target_client_b, target_bucket_b, "both/object.txt"),
    )?;

    source_client
        .put_object()
        .bucket(source_bucket)
        .key("disabled/object.txt")
        .body(ByteStream::from_static(b"disabled"))
        .send()
        .await?;
    assert_replication_key_absent(&target_client_a, target_bucket_a, "disabled/object.txt", Duration::from_secs(3)).await?;
    assert_replication_key_absent(&target_client_b, target_bucket_b, "disabled/object.txt", Duration::from_secs(3)).await?;

    source_client
        .delete_object()
        .bucket(source_bucket)
        .key("tagged/object.txt")
        .send()
        .await?;
    sleep(Duration::from_secs(3)).await;
    let tagged_state = list_replication_state(&target_client_b, target_bucket_b).await?;
    assert!(
        tagged_state
            .iter()
            .any(|entry| entry.key == "tagged/object.txt" && !entry.delete_marker),
        "tag rule should retain the replicated data version: {tagged_state:?}"
    );
    assert!(
        tagged_state
            .iter()
            .all(|entry| !(entry.key == "tagged/object.txt" && entry.delete_marker)),
        "tag rule with disabled delete-marker replication created a marker: {tagged_state:?}"
    );

    // AWS S3 and MinIO both reject suspending versioning on a bucket that
    // carries a replication configuration (InvalidBucketState): suspension
    // would mint null versions that versioned replication can never converge.
    let suspend_err = source_client
        .put_bucket_versioning()
        .bucket(source_bucket)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Suspended)
                .build(),
        )
        .send()
        .await
        .expect_err("suspending versioning on a replication source must be rejected");
    assert_eq!(
        suspend_err.as_service_error().and_then(|error| error.code()),
        Some("InvalidBucketState"),
        "suspension on a replication source must fail with InvalidBucketState: {suspend_err:?}"
    );

    // The rejected suspension must leave the versioning + replication state
    // fully intact: a fresh matched PUT still replicates with a real version.
    let post_reject_put = source_client
        .put_object()
        .bucket(source_bucket)
        .key("prefix/after-rejected-suspend.txt")
        .body(ByteStream::from_static(b"still replicating"))
        .send()
        .await?;
    let post_reject_version_id = post_reject_put
        .version_id()
        .ok_or("PUT after rejected suspension omitted version ID")?
        .to_string();
    wait_for_replication_state(
        &target_client_a,
        target_bucket_a,
        "replication stopped after rejected versioning suspension",
        |state| {
            state
                .iter()
                .any(|entry| entry.key == "prefix/after-rejected-suspend.txt" && entry.version_id == post_reject_version_id)
        },
    )
    .await?;

    Ok(())
}

#[tokio::test]
async fn test_single_bucket_multipart_replication_fans_out_to_multiple_targets() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    const PART_SIZE: usize = 5 * 1024 * 1024;
    const PART_COUNT: usize = 3;

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env_a = RustFSTestEnvironment::new_with_management().await?;
    target_env_a.start_rustfs_server_without_cleanup(vec![]).await?;

    let mut target_env_b = RustFSTestEnvironment::new_with_management().await?;
    target_env_b.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-multipart-fanout-src";
    let target_bucket_a = "replication-multipart-fanout-dst-a";
    let target_bucket_b = "replication-multipart-fanout-dst-b";
    let object_key = "multipart-fanout.bin";

    let source_client = source_env.create_s3_client();
    let target_client_a = target_env_a.create_s3_client();
    let target_client_b = target_env_b.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client_a.create_bucket().bucket(target_bucket_a).send().await?;
    target_client_b.create_bucket().bucket(target_bucket_b).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env_a, target_bucket_a).await?;
    enable_bucket_versioning(&target_env_b, target_bucket_b).await?;

    let target_arn_a = set_replication_target(&source_env, source_bucket, &target_env_a, target_bucket_a).await?;
    let target_arn_b = set_replication_target(&source_env, source_bucket, &target_env_b, target_bucket_b).await?;
    put_bucket_replication_rules(&source_env, source_bucket, &[target_arn_a.as_str(), target_arn_b.as_str()]).await?;

    let created = source_client
        .create_multipart_upload()
        .bucket(source_bucket)
        .key(object_key)
        .content_type("application/x-fanout")
        .metadata("app", "fanout")
        .send()
        .await?;
    let upload_id = created.upload_id().ok_or("missing multipart upload id")?.to_string();
    let mut completed_parts = Vec::with_capacity(PART_COUNT);
    let mut payload = Vec::with_capacity(PART_SIZE * PART_COUNT);

    for part_number in 1..=PART_COUNT {
        let part = vec![u8::try_from(part_number)?; PART_SIZE];
        payload.extend_from_slice(&part);
        let uploaded = source_client
            .upload_part()
            .bucket(source_bucket)
            .key(object_key)
            .upload_id(&upload_id)
            .part_number(i32::try_from(part_number)?)
            .body(ByteStream::from(part))
            .send()
            .await?;
        completed_parts.push(
            CompletedPart::builder()
                .part_number(i32::try_from(part_number)?)
                .set_e_tag(uploaded.e_tag().map(str::to_string))
                .build(),
        );
    }

    let completed = source_client
        .complete_multipart_upload()
        .bucket(source_bucket)
        .key(object_key)
        .upload_id(&upload_id)
        .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(completed_parts)).build())
        .send()
        .await?;
    let source_etag = completed.e_tag().ok_or("completed multipart upload omitted ETag")?;
    let multipart_suffix = format!("-{PART_COUNT}");
    assert!(
        source_etag.trim_matches('"').ends_with(&multipart_suffix),
        "unexpected source multipart ETag: {source_etag}"
    );

    let expected_sha256: [u8; 32] = Sha256::digest(&payload).into();
    tokio::try_join!(
        wait_for_replicated_sha256(&target_client_a, target_bucket_a, object_key, expected_sha256),
        wait_for_replicated_sha256(&target_client_b, target_bucket_b, object_key, expected_sha256),
    )?;

    let target_head_a = target_client_a
        .head_object()
        .bucket(target_bucket_a)
        .key(object_key)
        .send()
        .await?;
    // Multipart replicas carry their metadata through CreateMultipartUpload;
    // this pins the plaintext side of the multipart header fix.
    assert_eq!(target_head_a.content_type(), Some("application/x-fanout"));
    assert_eq!(target_head_a.metadata().and_then(|m| m.get("app").map(String::as_str)), Some("fanout"));
    let target_etag_a = target_head_a.e_tag().ok_or("first target omitted ETag")?.to_string();
    let target_etag_b = target_client_b
        .head_object()
        .bucket(target_bucket_b)
        .key(object_key)
        .send()
        .await?
        .e_tag()
        .ok_or("second target omitted ETag")?
        .to_string();

    assert_eq!(target_etag_a, source_etag);
    assert_eq!(target_etag_b, source_etag);

    Ok(())
}

#[tokio::test]
async fn test_repl17_failure_observation_helpers() -> TestResult {
    let expected_key = "space + percent%.txt";
    let payload = format!(
        "{{\"note\":\"é\",\"Records\":[{{\"eventName\":\"{REPLICATION_FAILED_EVENT}\",\"s3\":{{\"object\":{{\"key\":\"space+%2B+percent%25.txt\"}}}}}}]}}\n"
    );
    let utf8_split = payload.find('é').expect("multibyte fixture must be present") + 1;
    let encoded_plus_split = payload.find("%2B").expect("encoded plus must be present") + 1;
    let chunks = vec![
        Ok::<_, Infallible>(Bytes::copy_from_slice(&payload.as_bytes()[..utf8_split])),
        Ok::<_, Infallible>(Bytes::copy_from_slice(&payload.as_bytes()[utf8_split..encoded_plus_split])),
        Ok::<_, Infallible>(Bytes::copy_from_slice(&payload.as_bytes()[encoded_plus_split..])),
    ];
    wait_for_replication_failure_event_stream(futures::stream::iter(chunks), expected_key, Duration::from_millis(100)).await?;

    let ping_only = futures::stream::unfold((), |_| async {
        sleep(Duration::from_millis(5)).await;
        Some((Ok::<_, Infallible>(Bytes::from_static(b"{}\n")), ()))
    });
    let timeout_error = wait_for_replication_failure_event_stream(ping_only, expected_key, Duration::from_millis(25))
        .await
        .expect_err("ping-only event stream must hit the global deadline");
    assert!(timeout_error.to_string().contains("was not received within"));

    let mut oversized_line = vec![b'x'; REPLICATION_EVENT_MAX_BUFFER_BYTES];
    oversized_line.push(b'\n');
    let oversized = futures::stream::once(async { Ok::<_, Infallible>(Bytes::from(oversized_line)) });
    let oversized_error = wait_for_replication_failure_event_stream(oversized, expected_key, Duration::from_millis(100))
        .await
        .expect_err("oversized event lines must be rejected");
    assert!(oversized_error.to_string().contains("buffer exceeded 1 MiB"));

    let version_output = ListObjectVersionsOutput::builder()
        .versions(ObjectVersion::builder().key(expected_key).build())
        .build();
    assert!(target_history_contains_key(&version_output, expected_key));
    let marker_output = ListObjectVersionsOutput::builder()
        .delete_markers(DeleteMarkerEntry::builder().key(expected_key).build())
        .build();
    assert!(target_history_contains_key(&marker_output, expected_key));
    assert!(!target_history_contains_key(&marker_output, "other-key"));

    Ok(())
}

/// backlog#1147 repl-17 / backlog#1783: SSE-C objects replicate as ciphertext
/// passthrough — the source cannot decrypt them (no customer key server-side),
/// so the stored ciphertext and its encryption metadata travel verbatim and
/// the replica is decryptable only with the original customer key. The
/// backlog#1291 property still holds: never a silent plaintext replica.
#[tokio::test]
async fn test_bucket_replication_sse_c_contract() -> TestResult {
    init_logging();

    let (source_env, target_env, source_bucket, target_bucket) = build_ssec_replication_pair("ssec").await?;
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let key = "ssec-contract.txt";
    let body = b"repl-17 SSE-C payload";
    let customer_key = BASE64_STANDARD.encode_to_string(REPL17_SSEC_KEY);
    let customer_key_md5 = sse_customer_key_md5_base64(REPL17_SSEC_KEY);

    source_client
        .put_object()
        .bucket(&source_bucket)
        .key(key)
        .body(ByteStream::from_static(body))
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;

    let source = source_client
        .get_object()
        .bucket(&source_bucket)
        .key(key)
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;
    let source_etag = source.e_tag().map(str::to_string);
    assert_eq!(source.body.collect().await?.into_bytes().as_ref(), body);

    wait_for_source_replication_status(&source_client, &source_bucket, key, "COMPLETED", true).await?;

    // The replica is readable only with the original customer key.
    let replica = target_client
        .get_object()
        .bucket(&target_bucket)
        .key(key)
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;
    assert_eq!(replica.sse_customer_algorithm(), Some("AES256"));
    let replica_etag = replica.e_tag().map(str::to_string);
    assert_eq!(replica.body.collect().await?.into_bytes().as_ref(), body);
    assert_eq!(replica_etag, source_etag, "replica ETag must match the source ETag");

    // Without the customer key the replica must not be readable — the direct
    // detection point for a silent-plaintext replica (backlog#1291).
    let plain_read = target_client.get_object().bucket(&target_bucket).key(key).send().await;
    assert_s3_error(
        plain_read,
        400,
        "InvalidRequest",
        SSE_C_MISSING_PARAMETERS_MESSAGE,
        "SSE-C replica must not be readable without the customer key",
    );

    // A wrong customer key must fail too.
    let wrong_key = BASE64_STANDARD.encode_to_string("99999999999999999999999999999999");
    let wrong_key_md5 = sse_customer_key_md5_base64("99999999999999999999999999999999");
    let wrong_read = target_client
        .get_object()
        .bucket(&target_bucket)
        .key(key)
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&wrong_key)
        .sse_customer_key_md5(&wrong_key_md5)
        .send()
        .await;
    assert_s3_error(
        wrong_read,
        400,
        "InvalidRequest",
        SSE_C_KEY_MISMATCH_MESSAGE,
        "SSE-C replica must reject a wrong customer key",
    );

    Ok(())
}

/// backlog#1783: SSE-C multipart objects pass through as ciphertext part by
/// part — part boundaries and the encrypted-multipart marker survive so the
/// replica decrypts each part with its part-derived nonce.
#[tokio::test]
async fn test_bucket_replication_sse_c_multipart_passthrough() -> TestResult {
    init_logging();

    const PART_SIZE: usize = 5 * 1024 * 1024;
    const PART_COUNT: usize = 3;

    let (source_env, target_env, source_bucket, target_bucket) = build_ssec_replication_pair("ssec-mp").await?;
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let key = "ssec-mp-contract.bin";
    let customer_key = BASE64_STANDARD.encode_to_string(REPL17_SSEC_KEY);
    let customer_key_md5 = sse_customer_key_md5_base64(REPL17_SSEC_KEY);

    let created = source_client
        .create_multipart_upload()
        .bucket(&source_bucket)
        .key(key)
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;
    let upload_id = created.upload_id().ok_or("missing multipart upload id")?.to_string();

    let mut completed_parts = Vec::with_capacity(PART_COUNT);
    let mut payload = Vec::with_capacity(PART_SIZE * PART_COUNT);
    for part_number in 1..=PART_COUNT {
        let part = vec![u8::try_from(part_number)?; PART_SIZE];
        payload.extend_from_slice(&part);
        let uploaded = source_client
            .upload_part()
            .bucket(&source_bucket)
            .key(key)
            .upload_id(&upload_id)
            .part_number(i32::try_from(part_number)?)
            .body(ByteStream::from(part))
            .sse_customer_algorithm("AES256")
            .sse_customer_key(&customer_key)
            .sse_customer_key_md5(&customer_key_md5)
            .send()
            .await?;
        completed_parts.push(
            CompletedPart::builder()
                .part_number(i32::try_from(part_number)?)
                .set_e_tag(uploaded.e_tag().map(str::to_string))
                .build(),
        );
    }
    source_client
        .complete_multipart_upload()
        .bucket(&source_bucket)
        .key(key)
        .upload_id(&upload_id)
        .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(completed_parts)).build())
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;

    wait_for_source_replication_status(&source_client, &source_bucket, key, "COMPLETED", true).await?;

    let source_head = source_client
        .head_object()
        .bucket(&source_bucket)
        .key(key)
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;
    let replica = target_client
        .get_object()
        .bucket(&target_bucket)
        .key(key)
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;
    // The replica must carry the SSE-C marker and the source's multipart ETag
    // (its -N suffix also pins that the part structure survived).
    assert_eq!(replica.sse_customer_algorithm(), Some("AES256"));
    assert_eq!(replica.e_tag(), source_head.e_tag(), "replica must keep the source multipart ETag");
    let replica_version_id = replica.version_id().map(str::to_string);
    assert_eq!(replica.body.collect().await?.into_bytes().as_ref(), payload.as_slice());

    let plain_read = target_client.get_object().bucket(&target_bucket).key(key).send().await;
    assert_s3_error(
        plain_read,
        400,
        "InvalidRequest",
        SSE_C_MISSING_PARAMETERS_MESSAGE,
        "SSE-C multipart replica must not be readable without the customer key",
    );

    // Stability across scanner cycles: convergence must hold for passthrough.
    sleep(Duration::from_secs(5)).await;
    let versions = target_client
        .list_object_versions()
        .bucket(&target_bucket)
        .prefix(key)
        .send()
        .await?;
    let replica_versions: Vec<_> = versions.versions().iter().filter(|v| v.key() == Some(key)).collect();
    assert_eq!(replica_versions.len(), 1, "SSE-C replica must not accumulate versions");
    assert_eq!(replica_versions[0].version_id().map(str::to_string), replica_version_id);

    Ok(())
}

/// N2 (backlog#1675 P1-22): SSE-C passthrough replication to a target that
/// silently drops the `X-Rustfs-Replication-*` transport headers (MinIO-like
/// behavior, modeled by the fake target's drop mode) used to report COMPLETED
/// while the replica had irrecoverably lost its decryption material — the red
/// light this test was born failing on. Fail-closed contract now under test:
/// the first attempt PUTs, HEAD-backs the replica, finds no SSE-C evidence,
/// records the target Unsupported and reports FAILED; a second SSE-C object
/// fails without any PUT reaching the target (capability cache, proven from
/// the target journal); plaintext objects still replicate COMPLETED.
#[tokio::test]
async fn test_ssec_replication_fails_closed_when_target_drops_passthrough_headers() -> TestResult {
    init_logging();

    let (target, ca_cert_pem) = FakeS3Target::start_https().await?;
    let target_bucket = "ssec-drop-dst";
    target.create_bucket(target_bucket);
    target.drop_unlisted_replication_headers(true);

    let mut source_env = new_https_replication_env().await?;
    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    source_env.start_rustfs_server_with_env(vec![], &env_vars).await?;

    let source_bucket = "ssec-drop-src";
    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    let target_arn = set_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket,
            secure: true,
            skip_tls_verify: false,
            ca_cert_pem: Some(&ca_cert_pem),
        },
    )
    .await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    let customer_key = BASE64_STANDARD.encode_to_string(REPL17_SSEC_KEY);
    let customer_key_md5 = sse_customer_key_md5_base64(REPL17_SSEC_KEY);
    let put_ssec = |key: &'static str| {
        source_client
            .put_object()
            .bucket(source_bucket)
            .key(key)
            .body(ByteStream::from_static(b"ssec fail-closed payload"))
            .sse_customer_algorithm("AES256")
            .sse_customer_key(&customer_key)
            .sse_customer_key_md5(&customer_key_md5)
            .send()
    };

    // First SSE-C object: the audit must catch the dropped material.
    put_ssec("ssec-first.txt").await?;
    wait_for_source_replication_status(&source_client, source_bucket, "ssec-first.txt", "FAILED", true).await?;

    let requests = target.take_requests();
    let first_put = requests
        .iter()
        .find(|record| record.operation == FakeTargetOperation::PutObject && record.key.as_deref() == Some("ssec-first.txt"))
        .ok_or("the first SSE-C object must have been PUT (capability was Unknown)")?;
    assert!(
        first_put.proxy_headers.ssec_transport_present,
        "the replication PUT must have shipped the SSE-C transport headers the target then dropped"
    );
    assert!(
        requests.iter().any(|record| {
            record.operation == FakeTargetOperation::HeadObject
                && record.key.as_deref() == Some("ssec-first.txt")
                && record.sequence > first_put.sequence
                && record.proxy_headers.replication_check.as_deref() == Some("true")
        }),
        "the post-PUT HEAD-back audit must have run through the replication-check channel; journal: {requests:?}"
    );

    // Second SSE-C object: the cached Unsupported verdict fails it closed
    // before any PUT — including MRF retries of the first object.
    put_ssec("ssec-second.txt").await?;
    wait_for_source_replication_status(&source_client, source_bucket, "ssec-second.txt", "FAILED", true).await?;
    assert!(
        !target.requests().iter().any(|record| {
            record.operation == FakeTargetOperation::PutObject
                && record.key.as_deref() != Some("plain-control.txt")
                && record.proxy_headers.ssec_transport_present
        }),
        "no further SSE-C ciphertext may reach a target recorded Unsupported; journal: {:?}",
        target.requests()
    );

    // The gate is scoped to SSE-C: plaintext replication keeps working.
    source_client
        .put_object()
        .bucket(source_bucket)
        .key("plain-control.txt")
        .body(ByteStream::from_static(b"plaintext control payload"))
        .send()
        .await?;
    wait_for_source_replication_status(&source_client, source_bucket, "plain-control.txt", "COMPLETED", false).await?;
    assert!(target.has_object(target_bucket, "plain-control.txt"));

    target.shutdown().await;
    Ok(())
}

/// N2 (backlog#1675 P1-22): the admin replication-check must expose the same
/// verdict operators would otherwise only learn from failing SSE-C objects —
/// an SsecPassthrough probe phase that fails with the machine-readable
/// `BucketRemoteSsecPassthroughUnsupported` code against a header-dropping
/// target, with no probe residue left behind. The target's overall status
/// stays OK: unlike version-identity drift, dropped passthrough headers are
/// a capability limit, and a plaintext-only deployment against a MinIO-like
/// target must not turn red.
#[tokio::test]
async fn test_replication_check_flags_ssec_passthrough_dropping_target() -> TestResult {
    init_logging();

    let target = FakeS3Target::start().await?;
    let target_bucket = "ssec-check-dst";
    target.create_bucket(target_bucket);
    target.drop_unlisted_replication_headers(true);

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    source_env.start_rustfs_server_with_env(vec![], &env_vars).await?;

    let source_bucket = "ssec-check-src";
    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    let target_arn = set_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    let response = run_replication_check(&source_env, source_bucket).await?;
    assert_eq!(response.status(), StatusCode::OK);
    let payload: serde_json::Value = response.json().await?;

    assert_eq!(
        payload["Status"], "OK",
        "a capability-only SSE-C failure must not fail the check overall: {payload}"
    );
    let target_report = &payload["Targets"][0];
    assert_eq!(target_report["Status"], "OK", "{payload}");
    let ssec = &target_report["Phases"]["SsecPassthrough"];
    assert_eq!(ssec["Status"], "FAILED", "SsecPassthrough phase must fail: {payload}");
    assert_eq!(
        ssec["Code"], "BucketRemoteSsecPassthroughUnsupported",
        "the failure must carry the machine-readable code: {payload}"
    );
    // Basic replication of plaintext objects works on this target: every other
    // phase passes, so the code is the discriminator operators branch on.
    assert_eq!(target_report["Phases"]["Put"]["Status"], "OK", "{payload}");
    assert_eq!(target_report["Phases"]["VersionFidelity"]["Status"], "OK", "{payload}");
    assert_eq!(target_report["Phases"]["DeleteMarker"]["Status"], "OK", "{payload}");
    assert_eq!(target_report["Phases"]["VersionDelete"]["Status"], "OK", "{payload}");
    assert_eq!(target_report["Phases"]["Cleanup"]["Status"], "OK", "{payload}");

    // The SSE-C probe PUT must have shipped the real transport header names —
    // a mangled or missing header set would fail the phase for the wrong
    // reason and mask a working target.
    let requests = target.requests();
    assert!(
        requests
            .iter()
            .any(|record| record.operation == FakeTargetOperation::PutObject && record.proxy_headers.ssec_transport_present),
        "the SSE-C probe PUT must carry the X-Rustfs-Replication-* transport headers; journal: {requests:?}"
    );

    // No probe residue, including the SSE-C probe version.
    let probe_put = requests
        .into_iter()
        .find(|record| record.operation == FakeTargetOperation::PutObject)
        .ok_or("the probe PUT never reached the fake target")?;
    let probe_key = probe_put.key.ok_or("probe PUT journal record has no key")?;
    assert!(
        target.stored_versions(target_bucket, &probe_key).is_empty(),
        "all probe versions must be cleaned up"
    );

    target.shutdown().await;
    Ok(())
}

/// C1 (backlog#1675 P1-22): heal-path convergence for SSE-C. An SSE-C object
/// whose live replication failed during a target outage must converge through
/// the scanner/heal compensation once the target returns — passing the N2
/// HEAD-back audit against the recovered RustFS target — and the replica must
/// be readable with the customer key.
#[tokio::test]
async fn test_bucket_replication_sse_c_heals_after_target_outage() -> TestResult {
    init_logging();

    let (source_env, mut target_env, source_bucket, target_bucket) = build_ssec_replication_pair("ssec-heal").await?;
    let source_client = source_env.create_s3_client();
    let key = "ssec-heal-contract.txt";
    let body = b"repl-22 ssec heal payload".to_vec();
    let customer_key = BASE64_STANDARD.encode_to_string(REPL17_SSEC_KEY);
    let customer_key_md5 = sse_customer_key_md5_base64(REPL17_SSEC_KEY);

    // Target outage: the SSE-C write cannot replicate.
    target_env.stop_server();

    source_client
        .put_object()
        .bucket(&source_bucket)
        .key(key)
        .body(ByteStream::from(body.clone()))
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;

    // The failure is observable on the source (SSE-C HEAD needs the key).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let head = source_client
            .head_object()
            .bucket(&source_bucket)
            .key(key)
            .sse_customer_algorithm("AES256")
            .sse_customer_key(&customer_key)
            .sse_customer_key_md5(&customer_key_md5)
            .send()
            .await?;
        match head.replication_status().map(|status| status.as_str()) {
            Some("PENDING") | Some("FAILED") => break,
            other => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(format!("source SSE-C object never reported PENDING/FAILED; last status={other:?}").into());
                }
                sleep(Duration::from_millis(200)).await;
            }
        }
    }

    // Recover the target in place; the source scanner re-drives the failure.
    target_env
        .restart_server_preserving_data(vec![], &[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")])
        .await?;

    wait_for_source_replication_status(&source_client, &source_bucket, key, "COMPLETED", true).await?;

    // The healed replica is a REPLICA (status surfaces on HEAD) readable with
    // the customer key.
    let target_client = target_env.create_s3_client();
    let replica_head = target_client
        .head_object()
        .bucket(&target_bucket)
        .key(key)
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;
    assert_eq!(
        replica_head.replication_status().map(|status| status.as_str()),
        Some("REPLICA"),
        "the healed copy must carry REPLICA status"
    );
    let replica = target_client
        .get_object()
        .bucket(&target_bucket)
        .key(key)
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;
    assert_eq!(replica.sse_customer_algorithm(), Some("AES256"));
    assert_eq!(replica.body.collect().await?.into_bytes().as_ref(), body.as_slice());

    Ok(())
}

/// C1 (backlog#1675 P1-22): existing-object resync for SSE-C. An SSE-C object
/// written BEFORE any replication config must reach the RustFS target through
/// the existing-object resync (`replicate_all` transport, N2-audited), land as
/// a REPLICA, and read back with the customer key.
#[tokio::test]
async fn test_bucket_replication_sse_c_existing_object_resync() -> TestResult {
    init_logging();

    let mut source_env = new_https_replication_env().await?;
    let mut source_process_env = replication_fast_env();
    source_process_env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_process_env.extend_from_slice(FAST_SCANNER_ENV);
    source_process_env.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    source_env.start_rustfs_server_with_env(vec![], &source_process_env).await?;

    let mut target_env = new_https_replication_env().await?;
    target_env
        .start_rustfs_server_without_cleanup_with_env(&[
            ("NO_PROXY", "127.0.0.1,localhost"),
            ("HTTP_PROXY", ""),
            ("HTTPS_PROXY", ""),
        ])
        .await?;

    let source_bucket = "ssec-existing-src";
    let target_bucket = "ssec-existing-dst";
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    // The SSE-C object exists before any replication wiring.
    let key = "ssec-existing-contract.txt";
    let body = b"repl-22 ssec existing-object payload".to_vec();
    let customer_key = BASE64_STANDARD.encode_to_string(REPL17_SSEC_KEY);
    let customer_key_md5 = sse_customer_key_md5_base64(REPL17_SSEC_KEY);
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(key)
        .body(ByteStream::from(body.clone()))
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;

    // Wire replication (existing-object enabled) and drive a resync.
    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;
    let (reset_arn, reset_id) = start_bucket_replication_reset(&source_env, source_bucket).await?;
    assert_eq!(reset_arn, target_arn);
    let terminal = wait_for_replication_reset_target(&source_env, source_bucket, &target_arn, |status| {
        status.reset_id == reset_id && matches!(status.status.as_str(), "Completed" | "Failed")
    })
    .await?;
    assert_eq!(terminal.status, "Completed", "SSE-C existing-object resync must complete");
    assert!(terminal.replicated_count >= 1, "the existing SSE-C object must have been resynced");

    // The replica is a REPLICA (status surfaces on HEAD) readable with the
    // customer key.
    let replica_head = target_client
        .head_object()
        .bucket(target_bucket)
        .key(key)
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;
    assert_eq!(
        replica_head.replication_status().map(|status| status.as_str()),
        Some("REPLICA"),
        "the resynced copy must carry REPLICA status"
    );
    let replica = target_client
        .get_object()
        .bucket(target_bucket)
        .key(key)
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;
    assert_eq!(replica.sse_customer_algorithm(), Some("AES256"));
    assert_eq!(replica.body.collect().await?.into_bytes().as_ref(), body.as_slice());

    // No plaintext leak: the replica stays unreadable without the key.
    assert_s3_error(
        target_client.get_object().bucket(target_bucket).key(key).send().await,
        400,
        "InvalidRequest",
        SSE_C_MISSING_PARAMETERS_MESSAGE,
        "SSE-C resynced replica must not be readable without the customer key",
    );

    Ok(())
}

/// backlog#1147 repl-17 / backlog#1783: SSE-S3 objects replicate by decrypting
/// at the source and re-encrypting on the target with the target's own KMS.
/// The property backlog#1291 pinned — never a silent plaintext replica — still
/// holds, but the expectation flips from FAILED to a converged, decryptable
/// replica: COMPLETED status, byte-identical plain GET on the target
/// (independent KMS, so success proves target-owned envelopes), preserved
/// source ETag, and a version that stays stable across scanner cycles.
#[tokio::test]
async fn test_bucket_replication_sse_s3_contract() -> TestResult {
    init_logging();
    assert_managed_sse_replicates_and_reencrypts("sse-s3", false).await
}

/// backlog#1783: when the target site has no KMS, managed-SSE replication must
/// fail closed — replication FAILED, and no plaintext (or any) replica ever
/// materializes on the target.
#[tokio::test]
async fn test_bucket_replication_sse_s3_fails_closed_without_target_kms() -> TestResult {
    init_logging();

    let (source_env, target_env, source_bucket, target_bucket) = build_sse_replication_pair("sse-nokms", true, false).await?;
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let key = "sse-nokms-contract.txt";
    let body = b"repl-17 sse target-without-kms payload".to_vec();

    source_client
        .put_object()
        .bucket(&source_bucket)
        .key(key)
        .body(ByteStream::from(body.clone()))
        .server_side_encryption(ServerSideEncryption::Aes256)
        .send()
        .await?;

    wait_for_source_replication_status(&source_client, &source_bucket, key, "FAILED", false).await?;
    assert_failed_replication_stays_absent_for(
        &source_client,
        &source_bucket,
        &target_client,
        &target_bucket,
        key,
        false,
        Duration::from_secs(5),
    )
    .await?;

    let source = source_client.get_object().bucket(&source_bucket).key(key).send().await?;
    assert_eq!(source.server_side_encryption(), Some(&ServerSideEncryption::Aes256));
    assert_eq!(source.body.collect().await?.into_bytes().as_ref(), body.as_slice());

    Ok(())
}

/// P1-22 stage 0 → backlog#1783: the existing-object resync path re-drives
/// managed-SSE objects through the same target boundary as live replication.
/// After the live pass completes, a resync over the bucket must converge —
/// the ETag comparison sees the preserved source ETag on the replica and does
/// not rewrite it, so the replica's version stays stable through the resync.
#[tokio::test]
async fn test_bucket_replication_sse_s3_resync_converges() -> TestResult {
    init_logging();

    let (source_env, target_env, source_bucket, target_bucket) = build_sse_replication_pair("sse-resync", true, true).await?;
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let key = "sse-resync-contract.txt";
    let body = b"repl-22 sse resync payload".to_vec();

    source_client
        .put_object()
        .bucket(&source_bucket)
        .key(key)
        .body(ByteStream::from(body.clone()))
        .server_side_encryption(ServerSideEncryption::Aes256)
        .send()
        .await?;
    wait_for_source_replication_status(&source_client, &source_bucket, key, "COMPLETED", false).await?;

    let replica = target_client.get_object().bucket(&target_bucket).key(key).send().await?;
    assert_eq!(replica.server_side_encryption(), Some(&ServerSideEncryption::Aes256));
    let replica_version_id = replica.version_id().map(str::to_string);
    assert_eq!(replica.body.collect().await?.into_bytes().as_ref(), body.as_slice());

    // Resync: drive the existing-object resync path over the replicated object.
    let (target_arn, reset_id) = start_bucket_replication_reset(&source_env, &source_bucket).await?;
    let terminal = wait_for_replication_reset_target(&source_env, &source_bucket, &target_arn, |target| {
        target.reset_id == reset_id && matches!(target.status.as_str(), "Completed" | "Failed")
    })
    .await?;
    assert_eq!(terminal.reset_id, reset_id);
    assert_eq!(terminal.status, "Completed", "resync over a managed-SSE bucket must complete");

    // The resync pass must not have rewritten the converged replica.
    let versions = target_client
        .list_object_versions()
        .bucket(&target_bucket)
        .prefix(key)
        .send()
        .await?;
    let replica_versions: Vec<_> = versions.versions().iter().filter(|v| v.key() == Some(key)).collect();
    assert_eq!(replica_versions.len(), 1, "resync must not create additional replica versions");
    assert_eq!(replica_versions[0].version_id().map(str::to_string), replica_version_id);

    let source = source_client.get_object().bucket(&source_bucket).key(key).send().await?;
    assert_eq!(source.server_side_encryption(), Some(&ServerSideEncryption::Aes256));
    assert_eq!(source.body.collect().await?.into_bytes().as_ref(), body.as_slice());

    Ok(())
}

/// backlog#1147 repl-17 / backlog#1783: SSE-KMS replicates like SSE-S3 — the
/// source key id never crosses sites (only the aws:kms intent), and the target
/// re-encrypts under its own default key. The independent-KMS pair proves the
/// replica's envelope is target-owned.
#[tokio::test]
async fn test_bucket_replication_sse_kms_contract() -> TestResult {
    init_logging();
    assert_managed_sse_replicates_and_reencrypts("sse-kms", true).await
}

/// backlog#1783: managed-SSE multipart objects keep their part structure and
/// their metadata through replication. CreateMultipartUpload on the target
/// carries the full header set (SSE intent, content-type, user metadata) and
/// the completed replica preserves the source's multipart ETag.
#[tokio::test]
async fn test_bucket_replication_sse_s3_multipart_reencrypts() -> TestResult {
    init_logging();

    const PART_SIZE: usize = 5 * 1024 * 1024;
    const PART_COUNT: usize = 3;

    let (source_env, target_env, source_bucket, target_bucket) = build_sse_replication_pair("sse-mp", true, true).await?;
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let key = "sse-mp-contract.bin";

    let created = source_client
        .create_multipart_upload()
        .bucket(&source_bucket)
        .key(key)
        .content_type("application/x-repl17")
        .metadata("app", "repl17")
        .server_side_encryption(ServerSideEncryption::Aes256)
        .send()
        .await?;
    let upload_id = created.upload_id().ok_or("missing multipart upload id")?.to_string();

    let mut completed_parts = Vec::with_capacity(PART_COUNT);
    let mut payload = Vec::with_capacity(PART_SIZE * PART_COUNT);
    for part_number in 1..=PART_COUNT {
        let part = vec![u8::try_from(part_number)?; PART_SIZE];
        payload.extend_from_slice(&part);
        let uploaded = source_client
            .upload_part()
            .bucket(&source_bucket)
            .key(key)
            .upload_id(&upload_id)
            .part_number(i32::try_from(part_number)?)
            .body(ByteStream::from(part))
            .send()
            .await?;
        completed_parts.push(
            CompletedPart::builder()
                .part_number(i32::try_from(part_number)?)
                .set_e_tag(uploaded.e_tag().map(str::to_string))
                .build(),
        );
    }
    source_client
        .complete_multipart_upload()
        .bucket(&source_bucket)
        .key(key)
        .upload_id(&upload_id)
        .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(completed_parts)).build())
        .send()
        .await?;

    wait_for_source_replication_status(&source_client, &source_bucket, key, "COMPLETED", false).await?;

    let source_head = source_client.head_object().bucket(&source_bucket).key(key).send().await?;
    let replica = target_client.get_object().bucket(&target_bucket).key(key).send().await?;
    assert_eq!(replica.server_side_encryption(), Some(&ServerSideEncryption::Aes256));
    assert_eq!(replica.e_tag(), source_head.e_tag(), "replica must keep the source multipart ETag");
    assert_eq!(
        replica.last_modified(),
        source_head.last_modified(),
        "replica must keep the source mtime or the multipart HEAD comparison never converges"
    );
    assert_eq!(replica.content_type(), Some("application/x-repl17"));
    assert_eq!(replica.metadata().and_then(|m| m.get("app").map(String::as_str)), Some("repl17"));
    let replica_version_id = replica.version_id().map(str::to_string);
    assert_eq!(replica.body.collect().await?.into_bytes().as_ref(), payload.as_slice());

    // The multipart replica must also stay stable across scanner cycles: a
    // rewritten or additional version means ETag/mtime convergence failed and
    // the scanner keeps re-driving the object.
    sleep(Duration::from_secs(5)).await;
    let versions = target_client
        .list_object_versions()
        .bucket(&target_bucket)
        .prefix(key)
        .send()
        .await?;
    let replica_versions: Vec<_> = versions.versions().iter().filter(|v| v.key() == Some(key)).collect();
    assert_eq!(replica_versions.len(), 1, "multipart replica must not accumulate versions");
    assert_eq!(replica_versions[0].version_id().map(str::to_string), replica_version_id);

    Ok(())
}

/// backlog#1147 repl-5, scenario (a) — target outage + recovery (rustfs#3421 / #2071).
///
/// Kills the replication target mid-workload, asserts the source records the
/// undelivered objects as PENDING/FAILED, then recovers the target with its data
/// directory intact and asserts both sides converge with no data loss. The
/// still-running source's data scanner (short cycle via [`FAST_SCANNER_ENV`])
/// re-drives the failed objects once the target is reachable again.
#[tokio::test]
async fn test_bucket_replication_recovers_after_target_outage() -> TestResult {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut source_env_vars = replication_fast_env();
    source_env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_env_vars.extend_from_slice(FAST_SCANNER_ENV);
    source_env.start_rustfs_server_with_env(vec![], &source_env_vars).await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "repl-outage-recovery-src";
    let target_bucket = "repl-outage-recovery-dst";
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    // Baseline object replicated while the target is healthy; it must remain on
    // both sides through the outage (no loss of already-replicated data).
    source_client
        .put_object()
        .bucket(source_bucket)
        .key("before-outage.txt")
        .body(ByteStream::from_static(b"baseline written before the target outage"))
        .send()
        .await?;
    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;

    // Target outage: everything written now cannot replicate.
    target_env.stop_server();

    let outage_keys = ["during-outage-1.txt", "during-outage-2.txt"];
    for key in outage_keys {
        source_client
            .put_object()
            .bucket(source_bucket)
            .key(key)
            .body(ByteStream::from(format!("written while the target was down: {key}").into_bytes()))
            .send()
            .await?;
    }

    // The outage is observable on the source: the objects are not yet replicated.
    wait_for_source_replication_pending_or_failed(&source_client, source_bucket, outage_keys[0]).await?;

    // Recover the target in place; the source scanner re-drives the failures.
    target_env.restart_server_preserving_data(vec![], &[]).await?;

    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;

    // Explicit no-loss check: baseline + every outage write reached the target.
    let target_state = list_replication_state(&target_client, target_bucket).await?;
    for key in ["before-outage.txt"].into_iter().chain(outage_keys) {
        assert!(
            target_state.iter().any(|entry| entry.key == key && !entry.delete_marker),
            "target missing object {key} after outage recovery; state={target_state:?}"
        );
    }

    Ok(())
}

/// backlog#1610 - black-box bucket replication backlog observability.
///
/// The source exports metrics through the same OTLP path production uses. A slow
/// loopback target keeps replication workers occupied long enough for the metrics
/// runtime to publish non-zero bucket backlog gauges; after the real target
/// returns, replication must converge and the exported current/MRF pending gauges
/// must settle back to zero even though the historical failed counter remains
/// non-zero.
#[tokio::test]
async fn test_bucket_replication_backlog_metrics_observe_outage_and_recovery() -> TestResult {
    init_logging();

    let collector = ReplicationBacklogMetricCollector::start().await?;
    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let metric_root = collector.root_endpoint().to_string();
    let metric_endpoint = collector.endpoint.clone();
    let mut source_env_vars: Vec<(&str, &str)> = replication_fast_env().into_iter().collect();
    source_env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_env_vars.extend_from_slice(FAST_SCANNER_ENV);
    source_env_vars.extend_from_slice(&[
        ("RUSTFS_OBS_ENDPOINT", metric_root.as_str()),
        ("RUSTFS_OBS_METRIC_ENDPOINT", metric_endpoint.as_str()),
        ("RUSTFS_OBS_METRICS_EXPORT_ENABLED", "true"),
        ("RUSTFS_OBS_TRACES_EXPORT_ENABLED", "false"),
        ("RUSTFS_OBS_LOGS_EXPORT_ENABLED", "false"),
        ("RUSTFS_OBS_METER_INTERVAL", "1"),
        ("RUSTFS_OBS_USE_STDOUT", "false"),
        ("RUSTFS_METRICS_BUCKET_REPLICATION_BANDWIDTH_INTERVAL_SEC", "1"),
    ]);
    source_env.start_rustfs_server_with_env(vec![], &source_env_vars).await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "repl-backlog-metrics-src";
    let target_bucket = "repl-backlog-metrics-dst";
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    source_client
        .put_object()
        .bucket(source_bucket)
        .key("before-outage.txt")
        .body(ByteStream::from_static(b"baseline written before backlog metrics outage"))
        .send()
        .await?;
    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;

    target_env.stop_server();
    let slow_target = SlowReplicationTargetGuard::bind(&target_env.address, Duration::from_secs(5)).await?;

    let outage_keys = ["metrics-outage-1.txt", "metrics-outage-2.txt", "metrics-outage-3.txt"];
    for key in outage_keys {
        source_client
            .put_object()
            .bucket(source_bucket)
            .key(key)
            .body(ByteStream::from(
                format!("written while backlog metrics target was slow: {key}").into_bytes(),
            ))
            .send()
            .await?;
    }

    let current_backlog = collector
        .wait_for_bucket_metric(
            CURRENT_BACKLOG_COUNT_METRIC,
            source_bucket,
            |value| value >= 1.0,
            "be at least 1 during outage",
        )
        .await?;
    let current_bytes = collector
        .wait_for_bucket_metric(
            CURRENT_BACKLOG_BYTES_METRIC,
            source_bucket,
            |value| value > 0.0,
            "report bytes during outage",
        )
        .await?;
    assert!(
        current_bytes >= current_backlog,
        "backlog bytes should be at least the object count while queued; count={current_backlog}, bytes={current_bytes}"
    );
    let failed_count = collector
        .wait_for_bucket_metric(
            TOTAL_FAILED_COUNT_METRIC,
            source_bucket,
            |value| value >= 1.0,
            "record at least one failed replication attempt during outage",
        )
        .await?;

    slow_target.stop().await;
    target_env.restart_server_preserving_data(vec![], &[]).await?;

    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;
    for metric in [
        CURRENT_BACKLOG_COUNT_METRIC,
        CURRENT_BACKLOG_BYTES_METRIC,
        MRF_PENDING_COUNT_METRIC,
        MRF_PENDING_BYTES_METRIC,
    ] {
        collector
            .wait_for_bucket_metric(metric, source_bucket, |value| value == 0.0, "settle back to zero after recovery")
            .await?;
    }
    let final_failed_count = collector.bucket_metric_value(TOTAL_FAILED_COUNT_METRIC, source_bucket).await;
    assert!(
        final_failed_count >= failed_count,
        "historical failed counter should remain non-zero after recovery while current backlog is zero; before={failed_count}, after={final_failed_count}"
    );

    let target_state = list_replication_state(&target_client, target_bucket).await?;
    for key in ["before-outage.txt"].into_iter().chain(outage_keys) {
        assert!(
            target_state.iter().any(|entry| entry.key == key && !entry.delete_marker),
            "target missing object {key} after backlog metrics recovery; state={target_state:?}"
        );
    }

    Ok(())
}

/// backlog#1147 repl-5, scenario (b) — failure state survives a source restart
/// (mirrors backlog#858 delete-decision re-derivation and #859 no-drop).
///
/// Several object writes plus a delete of an already-replicated object all fail
/// while the target is down. The SOURCE is then restarted with the target still
/// unreachable, so replication can only resume from the per-object status
/// persisted in `xl.meta` — nothing in memory survives. Bringing the target back
/// must converge every persisted failure, including the replayed delete marker
/// (whose replication decision is re-derived from the live config).
#[tokio::test]
async fn test_bucket_replication_replays_failed_entries_after_source_restart() -> TestResult {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut source_env_vars = replication_fast_env();
    source_env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_env_vars.extend_from_slice(FAST_SCANNER_ENV);
    source_env.start_rustfs_server_with_env(vec![], &source_env_vars).await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "repl-source-restart-src";
    let target_bucket = "repl-source-restart-dst";
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication_with_delete_statuses(&source_env, source_bucket, &target_arn, "Enabled", Some("Enabled")).await?;

    // Replicate an object before the outage so its later deletion produces a
    // delete marker whose replay decision must be re-derived (backlog#858).
    let deleted_key = "deleted-during-outage.txt";
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(deleted_key)
        .body(ByteStream::from_static(b"exists on both sides before deletion"))
        .send()
        .await?;
    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;

    // Outage: two fresh objects plus a delete marker all fail to replicate.
    target_env.stop_server();

    let failed_keys = ["failed-1.txt", "failed-2.txt"];
    for key in failed_keys {
        source_client
            .put_object()
            .bucket(source_bucket)
            .key(key)
            .body(ByteStream::from(
                format!("queued for replay while the target was down: {key}").into_bytes(),
            ))
            .send()
            .await?;
    }
    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(deleted_key)
        .send()
        .await?;

    wait_for_source_replication_pending_or_failed(&source_client, source_bucket, failed_keys[0]).await?;

    // Restart the SOURCE while the target is still down: recovery must reload the
    // failure state from disk, since no in-memory queue survives the restart.
    source_env.restart_server_preserving_data(vec![], &source_env_vars).await?;

    // Bring the target back; the restarted source re-drives every persisted
    // failure to convergence.
    target_env.restart_server_preserving_data(vec![], &[]).await?;

    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;

    // No entry dropped across the restart (backlog#859) and the delete marker
    // replayed to the target (backlog#858).
    let target_state = list_replication_state(&target_client, target_bucket).await?;
    for key in failed_keys {
        assert!(
            target_state.iter().any(|entry| entry.key == key && !entry.delete_marker),
            "source-restart replay dropped object {key}; state={target_state:?}"
        );
    }
    assert!(
        target_state
            .iter()
            .any(|entry| entry.key == deleted_key && entry.delete_marker),
        "replayed delete marker for {deleted_key} did not reach the target (backlog#858); state={target_state:?}"
    );

    Ok(())
}

#[tokio::test]
async fn test_bucket_replication_restarts_accepted_deletes_with_scanner_disabled() -> TestResult {
    init_logging();
    let mut source = RustFSTestEnvironment::new_with_management().await?;
    let mut target = RustFSTestEnvironment::new_with_management().await?;
    let mut source_env = replication_fast_env();
    source_env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_env.push(("RUSTFS_SCANNER_ENABLED", "false"));
    source.start_rustfs_server_without_cleanup_with_env(&source_env).await?;
    target.start_rustfs_server_without_cleanup(vec![]).await?;
    let source_client = source.create_s3_client();
    let target_client = target.create_s3_client();
    let source_bucket = "repl-accepted-delete-src";
    let target_bucket = "repl-accepted-delete-dst";
    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source, source_bucket).await?;
    enable_bucket_versioning(&target, target_bucket).await?;
    let arn = set_replication_target(&source, source_bucket, &target, target_bucket).await?;
    put_bucket_replication_with_delete_statuses(&source, source_bucket, &arn, "Enabled", Some("Enabled")).await?;

    let marker_key = "hide.dat";
    let purge_key = "purge-version.dat";
    let marker_payload = b"retained under a delete marker";
    let survivor_payload = b"older version must survive an explicit purge";
    let marker_payload_version = source_client
        .put_object()
        .bucket(source_bucket)
        .key(marker_key)
        .body(ByteStream::from_static(marker_payload))
        .send()
        .await?
        .version_id
        .ok_or("missing marker object's version")?;
    let survivor_version = source_client
        .put_object()
        .bucket(source_bucket)
        .key(purge_key)
        .body(ByteStream::from_static(survivor_payload))
        .send()
        .await?
        .version_id
        .ok_or("missing older version")?;
    let purged_version = source_client
        .put_object()
        .bucket(source_bucket)
        .key(purge_key)
        .body(ByteStream::from_static(b"this version must be purged"))
        .send()
        .await?
        .version_id
        .ok_or("missing purge version")?;
    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;
    let before_delete = list_replication_state(&target_client, target_bucket).await?;
    assert_eq!(before_delete.len(), 3);

    target.stop_server();
    let accepted_marker = source_client
        .delete_object()
        .bucket(source_bucket)
        .key(marker_key)
        .send()
        .await?;
    assert_eq!(accepted_marker.delete_marker(), Some(true));
    let marker_id = accepted_marker
        .version_id()
        .ok_or("accepted delete omitted marker version")?
        .to_owned();
    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(purge_key)
        .version_id(&purged_version)
        .send()
        .await?;
    // Kill the source as soon as the client has the replies. Do not wait for
    // workers to report either failure or success.
    source.stop_server();

    let retry_dir = Path::new(&source.temp_dir).join(".rustfs.sys/config/replication/delete-retry-v1");
    let mut retry_entries = fs::read_dir(&retry_dir).await?;
    let mut persisted = 0;
    while let Some(entry) = retry_entries.next_entry().await? {
        if entry.path().extension().is_some_and(|extension| extension == "bin") {
            persisted += 1;
        }
    }
    assert_eq!(persisted, 2, "both accepted operations must survive a source process crash");
    target.restart_server_preserving_data(vec![], &[]).await?;
    source.restart_server_preserving_data(vec![], &source_env).await?;
    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;

    let after_restart = list_replication_state(&target_client, target_bucket).await?;
    assert_eq!(after_restart.len(), 3);
    assert_eq!(after_restart.iter().filter(|entry| entry.delete_marker).count(), 1);
    assert!(
        after_restart
            .iter()
            .any(|entry| entry.key == marker_key && entry.delete_marker && entry.version_id == marker_id)
    );
    assert!(!after_restart.iter().any(|entry| entry.version_id == purged_version));
    for (client, bucket) in [(&source_client, source_bucket), (&target_client, target_bucket)] {
        for (key, version, expected) in [
            (marker_key, &marker_payload_version, marker_payload.as_slice()),
            (purge_key, &survivor_version, survivor_payload.as_slice()),
        ] {
            let body = client
                .get_object()
                .bucket(bucket)
                .key(key)
                .version_id(version)
                .send()
                .await?
                .body
                .collect()
                .await?
                .into_bytes();
            assert_eq!(Sha256::digest(&body), Sha256::digest(expected), "{bucket}/{key} version {version}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_bucket_replication_replayed_delete_marker_preserves_source_mtime_without_source_restart() -> TestResult {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut source_env_vars = replication_fast_env();
    source_env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_env_vars.extend_from_slice(FAST_SCANNER_ENV);
    source_env.start_rustfs_server_with_env(vec![], &source_env_vars).await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "repl-dm-mtime-src";
    let target_bucket = "repl-dm-mtime-dst";
    let object_key = "delete-marker-mtime.txt";
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication_with_delete_statuses(&source_env, source_bucket, &target_arn, "Enabled", Some("Enabled")).await?;

    source_client
        .put_object()
        .bucket(source_bucket)
        .key(object_key)
        .body(ByteStream::from_static(b"object to be delete-marked during the outage"))
        .send()
        .await?;
    assert_replication_converged(&source_client, source_bucket, &target_client, target_bucket).await?;

    // Create the delete marker while the target is down so it replicates through
    // the failure-replay path rather than the immediate path. (HEAD on the key
    // now returns the delete marker, so the source status is read from the
    // version listing instead of head_object.)
    target_env.stop_server();
    let delete = source_client
        .delete_object()
        .bucket(source_bucket)
        .key(object_key)
        .send()
        .await?;
    assert_eq!(delete.delete_marker(), Some(true));

    let source_mtime = delete_marker_last_modified(&source_client, source_bucket, object_key)
        .await?
        .ok_or("source has no delete marker after DELETE")?;

    wait_for_source_delete_marker_replication_failed(&source_env, source_bucket, object_key).await?;

    // Widen the gap so a replay-time-stamping regression is unmistakable.
    sleep(Duration::from_secs(3)).await;

    target_env.restart_server_preserving_data(vec![], &[]).await?;

    let target_mtime = wait_for_target_delete_marker(&target_client, target_bucket, object_key).await?;
    assert_eq!(
        target_mtime, source_mtime,
        "replayed delete marker did not preserve the source mtime (backlog#867): source={source_mtime:?}, target={target_mtime:?}"
    );

    Ok(())
}

#[tokio::test]
async fn test_sequential_bucket_replication_succeeds_for_multiple_buckets() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    for idx in 1..=5 {
        let source_bucket = format!("replication-multi-src-{idx}");
        let target_bucket = format!("replication-multi-dst-{idx}");
        let object_key = format!("probe-{idx}.txt");
        let body = format!("payload-{idx}");

        source_client.create_bucket().bucket(&source_bucket).send().await?;
        target_client.create_bucket().bucket(&target_bucket).send().await?;
        enable_bucket_versioning(&source_env, &source_bucket).await?;
        enable_bucket_versioning(&target_env, &target_bucket).await?;

        let target_arn = set_replication_target(&source_env, &source_bucket, &target_env, &target_bucket).await?;
        put_bucket_replication(&source_env, &source_bucket, &target_arn).await?;

        source_client
            .put_object()
            .bucket(&source_bucket)
            .key(&object_key)
            .body(ByteStream::from(body.clone().into_bytes()))
            .send()
            .await?;

        wait_for_replicated_object(&target_client, &target_bucket, &object_key, &body).await?;
    }

    Ok(())
}

#[tokio::test]
async fn test_replication_recovers_after_runtime_target_cache_is_cleared() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    let source_bucket = "replication-refresh-src";
    let target_bucket = "replication-refresh-dst";
    let object_key = "probe-refresh.txt";
    let body = "payload-refresh";

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    BucketTargetSys::get().delete(source_bucket).await;

    source_client
        .put_object()
        .bucket(source_bucket)
        .key(object_key)
        .body(ByteStream::from(body.as_bytes().to_vec()))
        .send()
        .await?;

    wait_for_replicated_object(&target_client, target_bucket, object_key, body).await?;

    Ok(())
}

#[tokio::test]
async fn test_site_replication_allows_self_signed_https_with_skip_tls_verify_real_dual_node() -> TestResult {
    init_logging();

    let source_env = start_legacy_replication_source().await?;

    let mut target_env = new_replication_https_target_env().await?;
    let tls_dir = std::path::PathBuf::from(&target_env.temp_dir).join("tls");
    let target_host = target_env
        .url
        .trim_start_matches("https://")
        .split(':')
        .next()
        .ok_or_else(|| std::io::Error::other("target HTTPS URL missing host"))?
        .to_string();
    generate_self_signed_tls_material(&tls_dir, &target_host).await?;
    start_https_rustfs_server(&mut target_env, &tls_dir).await?;
    let https_client = insecure_https_client()?;
    wait_for_https_server_ready(&https_client, &target_env).await?;

    let source_site = PeerSite {
        name: "source-site".to_string(),
        endpoint: source_env.url.clone(),
        access_key: source_env.access_key.clone(),
        secret_key: source_env.secret_key.clone(),
        ..Default::default()
    };
    let target_site = PeerSite {
        name: "target-site".to_string(),
        endpoint: target_env.url.clone(),
        access_key: target_env.access_key.clone(),
        secret_key: target_env.secret_key.clone(),
        ..Default::default()
    };

    let add_error = legacy_tls_site_replication_add(&source_env, &[source_site.clone(), target_site.clone()])
        .await
        .expect_err("site replication add must reject an untrusted self-signed HTTPS peer");
    let add_error = add_error.to_string();
    assert_untrusted_site_peer_rejected(&add_error, &target_env.url);
    let disabled = wait_for_site_replication_disabled(&source_env).await?;
    assert!(!disabled.enabled && disabled.sites.is_empty());

    let add_status = legacy_tls_site_replication_add(
        &source_env,
        &[
            source_site,
            PeerSite {
                skip_tls_verify: true,
                ..target_site
            },
        ],
    )
    .await?;
    assert!(add_status.success, "unexpected site add result: {add_status:?}");
    let _source_info = wait_for_site_replication_enabled(&source_env, 2).await?;

    let source_client = source_env.create_s3_client();
    let bucket = "site-repl-self-signed-tls";
    let key = "self-signed.txt";
    let body = "site replication over self-signed https";
    source_client.create_bucket().bucket(bucket).send().await?;
    source_client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(body.as_bytes().to_vec()))
        .send()
        .await?;

    wait_for_replicated_object_over_https(&https_client, &target_env, bucket, key, body).await?;

    Ok(())
}

#[tokio::test]
async fn test_site_replication_allows_private_ca_https_with_ca_cert_pem_real_dual_node() -> TestResult {
    init_logging();

    let source_env = start_legacy_replication_source().await?;

    let mut target_env = new_replication_https_target_env().await?;
    let tls_dir = std::path::PathBuf::from(&target_env.temp_dir).join("tls");
    let target_host = target_env
        .url
        .trim_start_matches("https://")
        .split(':')
        .next()
        .ok_or_else(|| std::io::Error::other("target HTTPS URL missing host"))?
        .to_string();
    let ca_cert_pem = generate_private_ca_tls_material(&tls_dir, &target_host).await?;
    start_https_rustfs_server(&mut target_env, &tls_dir).await?;
    let https_client = trusted_https_client(&ca_cert_pem)?;
    wait_for_https_server_ready(&https_client, &target_env).await?;

    let source_site = PeerSite {
        name: "source-site".to_string(),
        endpoint: source_env.url.clone(),
        access_key: source_env.access_key.clone(),
        secret_key: source_env.secret_key.clone(),
        ..Default::default()
    };
    let target_site = PeerSite {
        name: "target-site".to_string(),
        endpoint: target_env.url.clone(),
        access_key: target_env.access_key.clone(),
        secret_key: target_env.secret_key.clone(),
        ..Default::default()
    };

    let add_error = legacy_tls_site_replication_add(&source_env, &[source_site.clone(), target_site.clone()])
        .await
        .expect_err("site replication add must reject a private CA HTTPS peer without caCertPem");
    let add_error = add_error.to_string();
    assert_untrusted_site_peer_rejected(&add_error, &target_env.url);
    let disabled = wait_for_site_replication_disabled(&source_env).await?;
    assert!(!disabled.enabled && disabled.sites.is_empty());

    let add_status = legacy_tls_site_replication_add(
        &source_env,
        &[
            source_site,
            PeerSite {
                ca_cert_pem,
                ..target_site
            },
        ],
    )
    .await?;
    assert!(add_status.success, "unexpected site add result: {add_status:?}");
    let _source_info = wait_for_site_replication_enabled(&source_env, 2).await?;

    let source_client = source_env.create_s3_client();
    let bucket = "site-repl-private-ca-tls";
    let key = "private-ca.txt";
    let body = "site replication over private ca https";
    source_client.create_bucket().bucket(bucket).send().await?;
    source_client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(body.as_bytes().to_vec()))
        .send()
        .await?;

    wait_for_replicated_object_over_https(&https_client, &target_env, bucket, key, body).await?;

    Ok(())
}

/// rustfs/backlog#2479: a site resync must count a replicated delete marker
/// as converged. The peer answers `HEAD ?versionId=<marker>` with a bodiless
/// 405, which the SDK surfaces without an error code; the resync worker used
/// to record that as `target service error` and fail the whole bucket.
#[tokio::test]
async fn test_site_replication_resync_replicates_delete_marker() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();
    let process_env = [
        ("RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET", "true"),
        ("RUSTFS_REPL_RESYNC_POLL_MAX_MS", "100"),
        ("RUST_LOG", "error"),
    ];

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env.start_rustfs_server_with_env(vec![], &process_env).await?;
    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_with_env(vec![], &process_env).await?;

    let bucket = "site-repl-resync-marker";
    let live_key = "live.bin";
    let gone_key = "gone.txt";
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(bucket).send().await?;
    enable_bucket_versioning(&source_env, bucket).await?;

    site_endpoints::join_single_nodes(&[("source-site", &source_env), ("target-site", &target_env)]).await?;

    let source_info = wait_for_site_replication_enabled(&source_env, 2).await?;
    wait_for_site_replication_enabled(&target_env, 2).await?;
    let remote_peer = source_info
        .sites
        .into_iter()
        .find(|peer| peer.endpoint == target_env.url)
        .ok_or("target peer missing from source site replication info")?;
    wait_for_bucket_on_target(&target_client, bucket).await?;
    wait_for_remote_target_arn(&source_env, bucket).await?;

    // One live object and one key whose latest version is a delete marker,
    // both converged to the peer through live replication first so the
    // resync re-drives objects the peer already holds.
    source_client
        .put_object()
        .bucket(bucket)
        .key(live_key)
        .body(ByteStream::from(vec![b'l'; 4096]))
        .send()
        .await?;
    source_client
        .put_object()
        .bucket(bucket)
        .key(gone_key)
        .body(ByteStream::from(vec![b'g'; 128]))
        .send()
        .await?;
    let delete = source_client.delete_object().bucket(bucket).key(gone_key).send().await?;
    assert_eq!(delete.delete_marker(), Some(true), "a versioned delete must create a delete marker");
    wait_for_object_on_target(&target_client, bucket, live_key).await?;
    wait_for_target_delete_marker(&target_client, bucket, gone_key).await?;

    let started = site_replication_resync_op(&source_env, "start", &remote_peer).await?;
    assert_eq!(started.status, "success", "unexpected start result: {:?}", started);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let finished = loop {
        let status = site_replication_resync_op(&source_env, "status", &remote_peer).await?;
        match status.state.as_str() {
            "completed" | "failed" => break status,
            _ if tokio::time::Instant::now() < deadline => sleep(Duration::from_millis(250)).await,
            _ => return Err(format!("site resync did not reach a terminal state in time: {status:?}").into()),
        }
    };
    let entry = finished
        .buckets
        .iter()
        .find(|entry| entry.bucket == bucket)
        .ok_or_else(|| format!("resync status lost the bucket: {finished:?}"))?;
    assert_eq!(
        (finished.state.as_str(), entry.status.as_str(), entry.failed_objects),
        ("completed", "completed", 0),
        "the delete marker must verify as replicated, not fail the bucket: {finished:?}"
    );
    assert!(
        entry.replicated_objects >= 2,
        "the live object and the delete marker both count as replicated: {entry:?}"
    );
    assert!(entry.err_detail.is_empty(), "unexpected bucket error: {entry:?}");

    Ok(())
}

/// rustfs/backlog#2489: an operator's bucket-level replication to a site that
/// later becomes a peer keeps working through the site's add, resync and
/// removal. Site replication wires its own same-name target next to the
/// operator's and never takes the operator's target over; a bucket-level
/// `replication-reset` run before the join must not make the site resync
/// report the bucket as owned by another resync.
#[tokio::test]
async fn test_site_replication_keeps_operator_bucket_target_to_peer() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();
    let process_env = [
        ("RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET", "true"),
        ("RUSTFS_REPL_RESYNC_POLL_MAX_MS", "100"),
        ("RUST_LOG", "error"),
    ];

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env.start_rustfs_server_with_env(vec![], &process_env).await?;
    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_with_env(vec![], &process_env).await?;

    let source_bucket = "site-repl-operator-src";
    let operator_target_bucket = "site-repl-operator-dst";
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    target_client.create_bucket().bucket(operator_target_bucket).send().await?;
    enable_bucket_versioning(&target_env, operator_target_bucket).await?;

    let operator_arn = set_replication_target(&source_env, source_bucket, &target_env, operator_target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &operator_arn).await?;
    let put_and_wait = |key: &'static str, fill: u8, on: Vec<&'static str>| {
        let source_client = source_client.clone();
        let target_client = target_client.clone();
        async move {
            source_client
                .put_object()
                .bucket(source_bucket)
                .key(key)
                .body(ByteStream::from(vec![fill; 4096]))
                .send()
                .await?;
            for bucket in on {
                let body = wait_for_object_on_target(&target_client, bucket, key).await?;
                if body != vec![fill; 4096] {
                    return Err(format!("{key} arrived on {bucket} with the wrong body").into());
                }
            }
            Ok::<(), Box<dyn Error + Send + Sync>>(())
        }
    };
    put_and_wait("before-add.bin", b'a', vec![operator_target_bucket]).await?;
    let (reset_arn, reset_id) = start_bucket_replication_reset(&source_env, source_bucket).await?;
    assert_eq!(reset_arn, operator_arn, "the reset must target the operator ARN");
    wait_for_replication_reset_target(&source_env, source_bucket, &operator_arn, |target| {
        target.reset_id == reset_id && matches!(target.status.as_str(), "Completed" | "Failed")
    })
    .await?;

    site_endpoints::join_single_nodes(&[("source-site", &source_env), ("target-site", &target_env)]).await?;
    let source_info = wait_for_site_replication_enabled(&source_env, 2).await?;
    wait_for_site_replication_enabled(&target_env, 2).await?;
    let remote_peer = source_info
        .sites
        .into_iter()
        .find(|peer| peer.endpoint == target_env.url)
        .ok_or("target peer missing from source site replication info")?;
    wait_for_bucket_on_target(&target_client, source_bucket).await?;

    // Both targets: the operator's (untouched) and the site's same-name one.
    let list_targets = || async {
        let targets = replication_targets(&source_env, source_bucket).await?;
        Ok::<Vec<(String, String)>, Box<dyn Error + Send + Sync>>(
            targets
                .iter()
                .map(|target| {
                    (
                        target["arn"].as_str().unwrap_or_default().to_string(),
                        target["source"]["bucket"].as_str().unwrap_or_default().to_string(),
                    )
                })
                .collect(),
        )
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let site_arn = loop {
        let targets = list_targets().await?;
        let operator_kept = targets
            .iter()
            .any(|(arn, target_bucket)| arn == &operator_arn && target_bucket == operator_target_bucket);
        let site = targets
            .iter()
            .find(|(arn, target_bucket)| arn.contains(&remote_peer.deployment_id) && target_bucket == source_bucket)
            .map(|(arn, _)| arn.clone());
        assert!(operator_kept, "site replication must not take the operator target over: {targets:?}");
        if let Some(arn) = site {
            break arn;
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("site replication never added its own target next to the operator's: {targets:?}").into());
        }
        sleep(Duration::from_millis(250)).await;
    };
    assert_ne!(site_arn, operator_arn);

    // The operator's path and the site's path both deliver.
    put_and_wait("after-add.bin", b'b', vec![operator_target_bucket, source_bucket]).await?;

    let started = site_replication_resync_op(&source_env, "start", &remote_peer).await?;
    let entry = started
        .buckets
        .iter()
        .find(|entry| entry.bucket == source_bucket)
        .ok_or_else(|| format!("start response lost the bucket: {started:?}"))?;
    assert_ne!(
        entry.status, "conflict",
        "a finished bucket-level resync must not block the site resync: {entry:?}"
    );
    assert_eq!(
        entry.target_arn, site_arn,
        "the site resync must drive the site target, not the operator's"
    );
    assert_eq!(started.status, "success", "unexpected start result: {:?}", started);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let finished = loop {
        let status = site_replication_resync_op(&source_env, "status", &remote_peer).await?;
        match status.state.as_str() {
            "completed" | "failed" => break status,
            _ if tokio::time::Instant::now() < deadline => sleep(Duration::from_millis(250)).await,
            _ => return Err(format!("site resync did not reach a terminal state in time: {status:?}").into()),
        }
    };
    let entry = finished
        .buckets
        .iter()
        .find(|entry| entry.bucket == source_bucket)
        .ok_or_else(|| format!("resync status lost the bucket: {finished:?}"))?;
    assert_eq!(
        (finished.state.as_str(), entry.status.as_str(), entry.failed_objects),
        ("completed", "completed", 0),
        "{finished:?}"
    );

    // Leaving site replication removes only the site's own target and rule.
    let removed = site_replication_remove(
        &source_env,
        &SRRemoveReq {
            remove_all: true,
            ..Default::default()
        },
    )
    .await?;
    assert!(removed.err_detail.is_empty(), "unexpected remove result: {removed:?}");
    let targets = list_targets().await?;
    assert!(
        targets
            .iter()
            .any(|(arn, target_bucket)| arn == &operator_arn && target_bucket == operator_target_bucket),
        "peer removal must keep the operator target: {targets:?}"
    );
    assert!(
        !targets.iter().any(|(arn, _)| arn == &site_arn),
        "peer removal must drop the site target: {targets:?}"
    );
    let rules = source_client
        .get_bucket_replication()
        .bucket(source_bucket)
        .send()
        .await?
        .replication_configuration
        .map(|config| config.rules)
        .unwrap_or_default();
    assert!(
        rules
            .iter()
            .any(|rule| rule.destination.as_ref().map(|d| d.bucket.as_str()) == Some(operator_arn.as_str())),
        "peer removal must keep the operator rule: {rules:?}"
    );
    put_and_wait("after-remove.bin", b'c', vec![operator_target_bucket]).await?;

    Ok(())
}

#[tokio::test]
async fn test_site_replication_resync_lifecycle_survives_real_server_restart() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();
    let resync_process_env = [
        ("RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET", "true"),
        ("RUSTFS_REPL_RESYNC_POLL_MAX_MS", "100"),
        // Verbose server logging can block startup when this focused test is run
        // through a captured test process rather than nextest.
        ("RUST_LOG", "error"),
    ];

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env.capture_log_path = Some(format!("{}/server.log", source_env.temp_dir));
    source_env.start_rustfs_server_with_env(vec![], &resync_process_env).await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.capture_log_path = Some(format!("{}/server.log", target_env.temp_dir));
    target_env
        .start_rustfs_server_without_cleanup_with_env(&resync_process_env)
        .await?;

    let source_bucket = "site-repl-resync-src";
    const RESYNC_OBJECT_COUNT: usize = 128;

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    // Seed only the joining site so its synchronous backfill must call the initiating
    // site before the add handler has persisted its final enabled state.
    target_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&target_env, source_bucket).await?;

    site_endpoints::join_single_nodes(&[("source-site", &source_env), ("target-site", &target_env)]).await?;

    let source_info = wait_for_site_replication_enabled(&source_env, 2).await?;
    let _target_info = wait_for_site_replication_enabled(&target_env, 2).await?;
    let remote_peer = source_info
        .sites
        .into_iter()
        .find(|peer| peer.endpoint == target_env.url)
        .ok_or("target peer missing from source site replication info")?;

    // Wait for the initiating site to accept the join callback and configure the
    // backfilled bucket before driving resync in the normal source-to-target direction.
    wait_for_bucket_on_target(&source_client, source_bucket).await?;
    let target_arn = wait_for_remote_target_arn(&source_env, source_bucket).await?;

    for idx in 0..RESYNC_OBJECT_COUNT {
        let size = if idx == 0 { 8 * 1024 * 1024 } else { 8 * 1024 };
        source_client
            .put_object()
            .bucket(source_bucket)
            .key(format!("resync-object-{idx:02}"))
            .body(ByteStream::from(vec![b'x'; size]))
            .send()
            .await?;
    }

    let started = site_replication_resync_op(&source_env, "start", &remote_peer).await?;
    assert_eq!(started.status, "success", "unexpected start result: {:?}", started);
    assert!(
        started.buckets.iter().any(|bucket| {
            bucket.bucket == source_bucket && matches!(bucket.status.as_str(), "started" | "running" | "completed" | "success")
        }),
        "source bucket start status missing: {:?}",
        started
    );
    assert!(!started.resync_id.is_empty(), "start response omitted the resync id: {:?}", started);
    let started_reset_id = started.resync_id.clone();

    assert!(
        matches!(started.state.as_str(), "pending" | "running"),
        "the fixture must keep the first generation active long enough to test duplicate start: {:?}",
        started
    );
    let duplicate_err = site_replication_resync_op(&source_env, "start", &remote_peer)
        .await
        .expect_err("duplicate start must be rejected while a generation is active");
    assert!(
        duplicate_err.to_string().contains("already active"),
        "unexpected duplicate start error: {duplicate_err}"
    );

    let canceled = site_replication_resync_op(&source_env, "cancel", &remote_peer).await?;
    assert_eq!(canceled.status, "success", "unexpected cancel result: {:?}", canceled);
    assert_eq!(canceled.state, "canceled");
    assert!(
        canceled
            .buckets
            .iter()
            .any(|bucket| bucket.bucket == source_bucket && matches!(bucket.status.as_str(), "canceled" | "success")),
        "source bucket cancel status missing: {:?}",
        canceled
    );
    let canceled_again = site_replication_resync_op(&source_env, "cancel", &remote_peer).await?;
    assert_eq!(canceled_again.resync_id, canceled.resync_id, "repeated cancel must be idempotent");
    assert_eq!(canceled_again.state, "canceled");

    let canceled_target =
        wait_for_replication_reset_target(&source_env, source_bucket, &target_arn, |target| target.status == "Canceled").await?;
    assert_eq!(canceled_target.reset_id, started_reset_id);

    let restarted = site_replication_resync_op(&source_env, "start", &remote_peer).await?;
    assert_eq!(restarted.status, "success", "unexpected restart result: {:?}", restarted);
    assert_ne!(restarted.resync_id, started_reset_id);
    assert!(
        matches!(restarted.state.as_str(), "pending" | "running"),
        "the second generation must be active before the process restart: {:?}",
        restarted
    );
    let restarted_reset_id = restarted.resync_id.clone();

    let partial_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let status = site_replication_resync_op(&source_env, "status", &remote_peer).await?;
        let replicated = status.replicated_objects;
        if status.resync_id == restarted_reset_id
            && replicated > 0
            && replicated < u64::try_from(RESYNC_OBJECT_COUNT).expect("test object count should fit u64")
        {
            break;
        }
        if status.state == "completed" || tokio::time::Instant::now() >= partial_deadline {
            return Err(format!("resync did not expose partial progress before restart: {status:?}").into());
        }
        sleep(Duration::from_millis(10)).await;
    }

    source_env.restart_server_preserving_data(vec![], &resync_process_env).await?;
    wait_for_site_replication_enabled(&source_env, 2).await?;

    let after_restart = site_replication_resync_op(&source_env, "status", &remote_peer).await?;
    assert_eq!(
        after_restart.resync_id, restarted_reset_id,
        "server restart changed the durable resync id"
    );
    assert_eq!(after_restart.generation, restarted.generation);
    assert_eq!(after_restart.created_at, restarted.created_at);
    assert!(
        matches!(after_restart.state.as_str(), "pending" | "running" | "completed" | "failed"),
        "unexpected recovered lifecycle state: {:?}",
        after_restart
    );
    assert!(
        after_restart.buckets.iter().any(|bucket| bucket.bucket == source_bucket),
        "durable status lost the source bucket after restart: {:?}",
        after_restart
    );
    let restart_snapshot = get_replication_reset_status(&source_env, source_bucket, &target_arn).await?;
    let restarted_target = wait_for_replication_reset_target(&source_env, source_bucket, &target_arn, |target| {
        target.reset_id == restarted_reset_id
    })
    .await
    .map_err(|err| {
        format!(
            "restart ids: start={} restart={} snapshot={:?}; {err}",
            started_reset_id, restarted_reset_id, restart_snapshot.targets
        )
    })?;
    assert_eq!(restarted_target.reset_id, restarted_reset_id);

    let completion_deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let completed = loop {
        let status = site_replication_resync_op(&source_env, "status", &remote_peer).await?;
        match status.state.as_str() {
            "completed" => break status,
            "failed" => return Err(format!("recovered resync failed: {status:?}").into()),
            _ if tokio::time::Instant::now() < completion_deadline => sleep(Duration::from_millis(500)).await,
            _ => return Err(format!("recovered resync did not complete in time: {status:?}").into()),
        }
    };
    let replicated = futures::stream::iter(0..RESYNC_OBJECT_COUNT)
        .map(|idx| {
            let target_client = target_client.clone();
            async move {
                let key = format!("resync-object-{idx:02}");
                let body = wait_for_object_on_target(&target_client, source_bucket, &key).await?;
                let expected_size = if idx == 0 { 8 * 1024 * 1024 } else { 8 * 1024 };
                if body != vec![b'x'; expected_size] {
                    return Err(format!("recovered resync object body mismatch for {key}").into());
                }
                Ok::<(), Box<dyn Error + Send + Sync>>(())
            }
        })
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await;
    for result in replicated {
        result?;
    }

    assert_eq!(
        completed.replicated_objects,
        u64::try_from(RESYNC_OBJECT_COUNT).expect("test object count should fit u64")
    );

    Ok(())
}

#[tokio::test]
async fn test_site_replication_edit_and_status_peer_state_real_three_node() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut relay_env = RustFSTestEnvironment::new_with_management().await?;
    relay_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let relay_client = relay_env.create_s3_client();
    let bucket = "site-repl-edit-endpoint";
    let baseline_key = "before-edit.txt";
    let baseline_payload = b"site replication before endpoint edit".to_vec();
    let moved_key = "after-edit.txt";
    let moved_payload = b"site replication after endpoint edit".to_vec();
    let relayed_key = "after-edit-from-relay.txt";
    let relayed_payload = b"site replication after endpoint edit from relay".to_vec();

    // The first joining receiver owns data before the third site has the
    // shared account. Initial probes and backfill must wait for every join.
    target_client.create_bucket().bucket(bucket).send().await?;
    enable_bucket_versioning(&target_env, bucket).await?;
    target_client
        .put_object()
        .bucket(bucket)
        .key(baseline_key)
        .body(ByteStream::from(baseline_payload.clone()))
        .send()
        .await?;

    site_endpoints::join_single_nodes(&[
        ("source-site", &source_env),
        ("target-site", &target_env),
        ("relay-site", &relay_env),
    ])
    .await?;

    let source_info = wait_for_site_replication_enabled(&source_env, 3).await?;
    let _target_info = wait_for_site_replication_enabled(&target_env, 3).await?;
    let _relay_info = wait_for_site_replication_enabled(&relay_env, 3).await?;
    let mut remote_peer = source_info
        .sites
        .into_iter()
        .find(|peer| peer.endpoint == target_env.url)
        .ok_or("target peer missing from source site replication info")?;

    for client in [&source_client, &relay_client] {
        wait_for_bucket_on_target(client, bucket).await?;
        let backfilled = wait_for_object_on_target(client, bucket, baseline_key).await?;
        assert_eq!(backfilled, baseline_payload);
    }

    let old_target_address = target_env.address.clone();
    // Keep the new data origin reachable for the registration probe until
    // the real server takes over the same address below.
    let mut transition = JoinSet::new();
    let (new_target_url, _, _) = start_replication_counting_proxy(&target_env.url, &mut transition).await?;
    let new_target_address = new_target_url
        .strip_prefix("http://")
        .ok_or("expected HTTP proxy")?
        .to_owned();
    remote_peer.sync_state = SyncStatus::Enable;
    remote_peer.endpoint = new_target_url.clone();
    site_endpoints::register_move(
        &[&source_env, &target_env, &relay_env],
        &target_env,
        &remote_peer,
        target_env.management_url()?,
    )
    .await?;
    let edit_status = site_replication_edit(&source_env, "", &remote_peer).await?;
    assert!(edit_status.success, "unexpected site edit result: {:?}", edit_status);

    let source_after_sync = wait_for_site_replication_info(&source_env, |info| {
        info.sites
            .iter()
            .any(|peer| peer.endpoint == new_target_url && peer.sync_state == SyncStatus::Enable)
    })
    .await?;
    let target_after_sync = wait_for_site_replication_info(&target_env, |info| {
        info.sites
            .iter()
            .any(|peer| peer.endpoint == new_target_url && peer.sync_state == SyncStatus::Enable)
    })
    .await?;
    let relay_after_sync = wait_for_site_replication_info(&relay_env, |info| {
        info.sites
            .iter()
            .any(|peer| peer.endpoint == new_target_url && peer.sync_state == SyncStatus::Enable)
    })
    .await?;
    assert!(
        source_after_sync
            .sites
            .iter()
            .any(|peer| peer.endpoint == new_target_url && peer.sync_state == SyncStatus::Enable)
    );
    assert!(
        target_after_sync
            .sites
            .iter()
            .any(|peer| peer.endpoint == new_target_url && peer.sync_state == SyncStatus::Enable)
    );
    assert!(
        relay_after_sync
            .sites
            .iter()
            .any(|peer| peer.endpoint == new_target_url && peer.sync_state == SyncStatus::Enable)
    );
    assert_eq!(relay_after_sync.sites.len(), 3);

    for (env, unchanged_endpoint) in [(&source_env, &relay_env.address), (&relay_env, &source_env.address)] {
        let mut endpoints_replaced = false;
        let mut last_targets = Vec::new();
        for _ in 0..40 {
            if let Ok(targets) = replication_targets(env, bucket).await {
                let mut endpoints = targets
                    .iter()
                    .filter_map(|target| target["source"]["endpoint"].as_str().and_then(|s| s.strip_prefix("http://")))
                    .collect::<Vec<_>>();
                endpoints.sort_unstable();
                let mut expected = vec![new_target_address.as_str(), unchanged_endpoint.as_str()];
                expected.sort_unstable();
                endpoints_replaced = endpoints == expected;
                last_targets = targets;
                if endpoints_replaced {
                    break;
                }
            }
            sleep(Duration::from_millis(250)).await;
        }
        assert!(
            endpoints_replaced,
            "site edit did not replace the bucket target endpoint on {}: {last_targets:?}",
            env.address
        );
    }

    target_env.stop_server();
    let old_endpoint_listener = tokio::net::TcpListener::bind(&old_target_address).await?;
    transition.shutdown().await;
    target_env.address = new_target_address;
    target_env.url = new_target_url.clone();
    target_env
        .start_rustfs_server_without_cleanup_with_env(LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;
    let moved_target_client = target_env.create_s3_client();

    let ilm_edit_status = site_replication_edit(&source_env, "enableILMExpiryReplication=true", &PeerInfo::default()).await?;
    assert!(ilm_edit_status.success, "unexpected ilm edit result: {:?}", ilm_edit_status);

    let source_after_ilm = wait_for_site_replication_info(&source_env, |info| {
        info.sites.len() == 3 && info.sites.iter().all(|peer| peer.replicate_ilm_expiry)
    })
    .await?;
    let target_after_ilm = wait_for_site_replication_info(&target_env, |info| {
        info.sites.len() == 3 && info.sites.iter().all(|peer| peer.replicate_ilm_expiry)
    })
    .await?;
    assert!(source_after_ilm.sites.iter().all(|peer| peer.replicate_ilm_expiry));
    assert!(target_after_ilm.sites.iter().all(|peer| peer.replicate_ilm_expiry));

    let status_query = "peer-state=true";
    let source_status = wait_for_site_replication_status(&source_env, status_query, |status| {
        status.peer_states.len() == 3
            && status
                .peer_states
                .values()
                .all(|state| state.peers.len() == 3 && state.peers.values().all(|peer| peer.replicate_ilm_expiry))
    })
    .await?;
    let target_status = wait_for_site_replication_status(&target_env, status_query, |status| {
        status.peer_states.len() == 3
            && status
                .peer_states
                .values()
                .all(|state| state.peers.len() == 3 && state.peers.values().all(|peer| peer.replicate_ilm_expiry))
    })
    .await?;

    assert_eq!(source_status.peer_states.len(), 3);
    assert_eq!(target_status.peer_states.len(), 3);
    assert!(source_status.peer_states.values().all(|state| state.peers.len() == 3));
    assert!(target_status.peer_states.values().all(|state| state.peers.len() == 3));
    assert!(
        source_status
            .peer_states
            .values()
            .all(|state| state.peers.values().all(|peer| peer.replicate_ilm_expiry))
    );
    assert!(
        target_status
            .peer_states
            .values()
            .all(|state| state.peers.values().all(|peer| peer.replicate_ilm_expiry))
    );

    source_client
        .put_object()
        .bucket(bucket)
        .key(moved_key)
        .body(ByteStream::from(moved_payload.clone()))
        .send()
        .await?;
    relay_client
        .put_object()
        .bucket(bucket)
        .key(relayed_key)
        .body(ByteStream::from(relayed_payload.clone()))
        .send()
        .await?;
    let no_old_endpoint_connection = async {
        match tokio::time::timeout(Duration::from_secs(3), old_endpoint_listener.accept()).await {
            Err(_) => Ok::<(), Box<dyn Error + Send + Sync>>(()),
            Ok(Ok((_, peer_address))) => Err(format!("source contacted the old site endpoint from {peer_address}").into()),
            Ok(Err(err)) => Err(err.into()),
        }
    };
    let (replicated_after_edit, replicated_from_relay, ()) = tokio::try_join!(
        wait_for_object_on_target(&moved_target_client, bucket, moved_key),
        wait_for_object_on_target(&moved_target_client, bucket, relayed_key),
        no_old_endpoint_connection,
    )?;
    assert_eq!(replicated_after_edit, moved_payload);
    assert_eq!(replicated_from_relay, relayed_payload);

    Ok(())
}

#[tokio::test]
async fn test_site_replication_remove_all_real_dual_node() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env
        .start_rustfs_server_without_cleanup_with_env(LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let bucket = "site-repl-remove-all";
    let baseline_key = "before-remove.txt";
    let baseline_payload = b"site replication before remove all".to_vec();
    let post_remove_key = "after-remove.txt";
    let racing_bucket = "site-repl-remove-racing-create";

    site_endpoints::join_single_nodes(&[("source-site", &source_env), ("target-site", &target_env)]).await?;

    let _source_info = wait_for_site_replication_enabled(&source_env, 2).await?;
    let _target_info = wait_for_site_replication_enabled(&target_env, 2).await?;

    source_client.create_bucket().bucket(bucket).send().await?;
    enable_bucket_versioning(&source_env, bucket).await?;
    wait_for_bucket_on_target(&target_client, bucket).await?;
    source_client
        .put_object()
        .bucket(bucket)
        .key(baseline_key)
        .body(ByteStream::from(baseline_payload.clone()))
        .send()
        .await?;
    let replicated_baseline = wait_for_object_on_target(&target_client, bucket, baseline_key).await?;
    assert_eq!(replicated_baseline, baseline_payload);

    let create_racing_bucket = source_client.create_bucket().bucket(racing_bucket).send();
    let remove_req = SRRemoveReq {
        remove_all: true,
        ..Default::default()
    };
    let remove_all = site_replication_remove(&source_env, &remove_req);
    let (create_result, remove_status) = tokio::join!(create_racing_bucket, remove_all);
    create_result?;
    let remove_status = remove_status?;
    assert!(
        !remove_status.status.is_empty() && remove_status.err_detail.is_empty(),
        "unexpected site remove result: {:?}",
        remove_status
    );

    let source_after_remove = wait_for_site_replication_disabled(&source_env).await?;
    let target_after_remove = wait_for_site_replication_disabled(&target_env).await?;

    assert!(!source_after_remove.enabled);
    assert!(source_after_remove.sites.is_empty());
    assert!(!target_after_remove.enabled);
    assert!(target_after_remove.sites.is_empty());

    source_client.head_bucket().bucket(bucket).send().await?;
    source_client.head_bucket().bucket(racing_bucket).send().await?;
    target_client.head_bucket().bucket(bucket).send().await?;
    assert_site_replication_bucket_detached(&source_env, bucket).await?;
    assert_site_replication_bucket_detached(&source_env, racing_bucket).await?;
    match target_client.head_bucket().bucket(racing_bucket).send().await {
        Ok(_) => assert_site_replication_bucket_detached(&target_env, racing_bucket).await?,
        Err(err) if matches!(err.code(), Some("NoSuchBucket" | "NotFound")) => {}
        Err(err) => return Err(err.into()),
    }
    assert_site_replication_bucket_detached(&target_env, bucket).await?;

    source_client
        .put_object()
        .bucket(bucket)
        .key(post_remove_key)
        .body(ByteStream::from_static(b"site replication must stay stopped"))
        .send()
        .await?;
    let absence_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match target_client.get_object().bucket(bucket).key(post_remove_key).send().await {
            Ok(_) => return Err("object reached the removed site replication target".into()),
            Err(err) if matches!(err.code(), Some("NoSuchKey" | "NotFound" | "NoSuchVersion")) => {
                if tokio::time::Instant::now() >= absence_deadline {
                    break;
                }
                sleep(Duration::from_millis(250)).await;
            }
            Err(err) => return Err(err.into()),
        }
    }

    Ok(())
}

#[tokio::test]
async fn test_site_replication_rotate_svc_acct_completes_and_replication_survives_real_dual_node()
-> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env
        .start_rustfs_server_without_cleanup_with_env(LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let bucket = "site-repl-rotate-svc-acct";

    site_endpoints::join_single_nodes(&[("source-site", &source_env), ("target-site", &target_env)]).await?;

    let _source_info = wait_for_site_replication_enabled(&source_env, 2).await?;
    let _target_info = wait_for_site_replication_enabled(&target_env, 2).await?;

    source_client.create_bucket().bucket(bucket).send().await?;
    enable_bucket_versioning(&source_env, bucket).await?;
    wait_for_bucket_on_target(&target_client, bucket).await?;
    let baseline_payload = b"before rotation".to_vec();
    source_client
        .put_object()
        .bucket(bucket)
        .key("before-rotate.txt")
        .body(ByteStream::from(baseline_payload.clone()))
        .send()
        .await?;
    let replicated_baseline = wait_for_object_on_target(&target_client, bucket, "before-rotate.txt").await?;
    assert_eq!(replicated_baseline, baseline_payload);

    // A single rotation call must finish the whole hand-over. Before the fix
    // the join push could only sign with the freshly installed secret, every
    // peer rejected it, the rotation stayed pending forever, and both
    // replication directions were dead until an operator retried.
    let rotate_status = site_replication_rotate_svc_acct(&source_env).await?;
    assert!(rotate_status.success, "rotation did not complete in one call: {rotate_status:?}");

    for env in [&source_env, &target_env] {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let info = site_replication_info(env).await?;
            if info.enabled && info.pending_operation.is_none() {
                break;
            }
            if std::time::Instant::now() > deadline {
                return Err(format!("rotation left {} with a pending operation: {:?}", env.url, info.pending_operation).into());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    // Replication must actually flow again in both directions with the
    // rotated service-account secret.
    let forward_payload = b"after rotation from source".to_vec();
    source_client
        .put_object()
        .bucket(bucket)
        .key("after-rotate-forward.txt")
        .body(ByteStream::from(forward_payload.clone()))
        .send()
        .await?;
    let replicated_forward = wait_for_object_on_target(&target_client, bucket, "after-rotate-forward.txt").await?;
    assert_eq!(replicated_forward, forward_payload);

    let reverse_payload = b"after rotation from target".to_vec();
    target_client
        .put_object()
        .bucket(bucket)
        .key("after-rotate-reverse.txt")
        .body(ByteStream::from(reverse_payload.clone()))
        .send()
        .await?;
    let replicated_reverse = wait_for_object_on_target(&source_client, bucket, "after-rotate-reverse.txt").await?;
    assert_eq!(replicated_reverse, reverse_payload);

    Ok(())
}

#[tokio::test]
async fn test_site_replication_state_edit_fresh_and_stale_real_dual_node() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env
        .start_rustfs_server_without_cleanup_with_env(LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    site_endpoints::join_single_nodes(&[("source-site", &source_env), ("target-site", &target_env)]).await?;

    let source_info = wait_for_site_replication_enabled(&source_env, 2).await?;
    let target_info = wait_for_site_replication_enabled(&target_env, 2).await?;
    assert!(source_info.sites.iter().all(|peer| !peer.replicate_ilm_expiry));
    assert!(target_info.sites.iter().all(|peer| !peer.replicate_ilm_expiry));

    let source_deployment_id = source_info
        .sites
        .iter()
        .find(|peer| peer.endpoint == source_env.url)
        .map(|peer| peer.deployment_id.clone())
        .ok_or("source site missing from its own replication info")?;
    let target_deployment_id = target_info
        .sites
        .iter()
        .find(|peer| peer.endpoint == target_env.url)
        .map(|peer| peer.deployment_id.clone())
        .ok_or("target site missing from its own replication info")?;
    let target_status =
        wait_for_site_replication_status(&target_env, "peer-state=true", |status| status.peer_states.len() == 2).await?;
    let current_updated_at = target_status
        .peer_states
        .get(&target_deployment_id)
        .and_then(|state| state.updated_at)
        .ok_or("missing target site replication updated_at")?;
    let source_updated_at = target_status
        .peer_states
        .get(&source_deployment_id)
        .and_then(|state| state.updated_at)
        .ok_or("missing source site replication updated_at")?;

    let mut stale_peers = BTreeMap::new();
    for peer in target_info.sites {
        let mut peer = peer;
        peer.replicate_ilm_expiry = true;
        stale_peers.insert(peer.deployment_id.clone(), peer);
    }
    site_replication_state_edit(
        &target_env,
        &rustfs_madmin::SRStateEditReq {
            peers: stale_peers,
            updated_at: Some(current_updated_at - TimeDuration::seconds(1)),
        },
    )
    .await?;

    let target_after_stale = site_replication_info(&target_env).await?;
    let source_after_stale = site_replication_info(&source_env).await?;
    assert!(target_after_stale.sites.iter().all(|peer| !peer.replicate_ilm_expiry));
    assert!(source_after_stale.sites.iter().all(|peer| !peer.replicate_ilm_expiry));

    let mut fresh_peers = BTreeMap::new();
    for peer in target_after_stale.sites {
        let mut peer = peer;
        peer.replicate_ilm_expiry = true;
        fresh_peers.insert(peer.deployment_id.clone(), peer);
    }
    let fresh_updated_at = current_updated_at + TimeDuration::seconds(1);
    site_replication_state_edit(
        &target_env,
        &rustfs_madmin::SRStateEditReq {
            peers: fresh_peers,
            updated_at: Some(fresh_updated_at),
        },
    )
    .await?;

    let target_after_fresh = wait_for_site_replication_info(&target_env, |info| {
        info.sites.len() == 2 && info.sites.iter().all(|peer| peer.replicate_ilm_expiry)
    })
    .await?;
    assert!(target_after_fresh.sites.iter().all(|peer| peer.replicate_ilm_expiry));

    // State edits apply only to the addressed site; status reports each site's own state.
    let target_status_after_fresh = wait_for_site_replication_status(&target_env, "peer-state=true", |status| {
        status.peer_states.len() == 2
            && status.peer_states.get(&target_deployment_id).is_some_and(|state| {
                state.updated_at == Some(fresh_updated_at)
                    && state.peers.len() == 2
                    && state.peers.values().all(|peer| peer.replicate_ilm_expiry)
            })
    })
    .await?;
    let source_state_after_fresh = target_status_after_fresh
        .peer_states
        .get(&source_deployment_id)
        .ok_or("missing source site replication state after target edit")?;
    assert_eq!(source_state_after_fresh.updated_at, Some(source_updated_at));
    assert_eq!(source_state_after_fresh.peers.len(), 2);
    assert!(source_state_after_fresh.peers.values().all(|peer| !peer.replicate_ilm_expiry));

    let source_after_fresh = site_replication_info(&source_env).await?;
    assert!(source_after_fresh.sites.iter().all(|peer| !peer.replicate_ilm_expiry));

    Ok(())
}

#[tokio::test]
async fn test_site_replication_replicates_object_with_bucket_versioning_real_dual_node() -> TestResult {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env
        .start_rustfs_server_without_cleanup_with_env(LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let bucket = "site-repl-versioned";
    let key = "hello.txt";
    let payload = b"site replication should replicate after enabling versioning".to_vec();

    site_endpoints::join_single_nodes(&[("source-site", &source_env), ("target-site", &target_env)]).await?;

    let _source_info = wait_for_site_replication_enabled(&source_env, 2).await?;
    let _target_info = wait_for_site_replication_enabled(&target_env, 2).await?;

    source_client.create_bucket().bucket(bucket).send().await?;
    let versioning = source_client.get_bucket_versioning().bucket(bucket).send().await?;
    assert_eq!(
        versioning.status(),
        Some(&BucketVersioningStatus::Enabled),
        "site replication did not enable source bucket versioning"
    );
    let replication_response = signed_request(
        http::Method::GET,
        &format!("{}/{bucket}?replication", source_env.url),
        &source_env.access_key,
        &source_env.secret_key,
        None,
        None,
    )
    .await?;
    let replication_status = replication_response.status();
    let replication_body = replication_response.text().await.unwrap_or_default();
    assert_eq!(
        replication_status,
        StatusCode::OK,
        "source bucket replication config missing after site replication setup: {replication_body}"
    );
    source_client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(payload.clone()))
        .send()
        .await?;

    let replicated = wait_for_object_on_target(&target_client, bucket, key).await?;
    assert_eq!(replicated, payload);

    Ok(())
}

#[tokio::test]
async fn test_site_replication_replays_bucket_created_during_peer_outage_real_dual_node() -> TestResult {
    init_logging();

    // Keep compilation outside the scenario timeout. Recovery itself waits
    // for the production 30-second lightweight retry tick.
    let _rustfs_binary = rustfs_binary_path();

    match timeout(Duration::from_secs(150), async {
        let mut site_env = replication_fast_env();
        site_env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);

        let mut site_a_env = RustFSTestEnvironment::new_with_management().await?;
        site_a_env.start_rustfs_server_with_env(vec![], &site_env).await?;

        let mut site_b_env = RustFSTestEnvironment::new_with_management().await?;
        site_b_env.start_rustfs_server_without_cleanup_with_env(&site_env).await?;

        let site_a_client = site_a_env.create_s3_client();
        let site_b_client = site_b_env.create_s3_client();
        let bucket = "site-repl-peer-outage";
        let key = "after-recovery.txt";
        let payload = b"site replication recovered the missed bucket".to_vec();

        site_endpoints::join_single_nodes(&[("outage-site-a", &site_a_env), ("outage-site-b", &site_b_env)])
        .await?;
        wait_for_site_replication_enabled(&site_a_env, 2).await?;
        wait_for_site_replication_enabled(&site_b_env, 2).await?;

        site_b_env.stop_server();
        site_a_client.create_bucket().bucket(bucket).send().await?;
        site_a_client.head_bucket().bucket(bucket).send().await?;

        let queued = site_replication_info(&site_a_env)
            .await?
            .retry_stats
            .ok_or("peer outage did not persist a site replication retry event")?;
        assert!(queued.pending + queued.failed > 0, "peer outage retry queue was unexpectedly empty");

        site_b_env.restart_server_preserving_data(vec![], &site_env).await?;
        let recovery_deadline = tokio::time::Instant::now() + Duration::from_secs(75);
        loop {
            let bucket_recovered = site_b_client.head_bucket().bucket(bucket).send().await.is_ok();
            let queue_empty = site_replication_info(&site_a_env).await?.retry_stats.is_none();
            if bucket_recovered && queue_empty {
                break;
            }
            if tokio::time::Instant::now() >= recovery_deadline {
                return Err(format!(
                    "site replication retry did not settle after peer recovery; bucket_recovered={bucket_recovered}, queue_empty={queue_empty}"
                )
                .into());
            }
            sleep(Duration::from_millis(250)).await;
        }

        site_a_client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(payload.clone()))
            .send()
            .await?;
        assert_eq!(wait_for_object_on_target(&site_b_client, bucket, key).await?, payload);

        Ok(())
    })
    .await
    {
        Ok(result) => result,
        Err(_) => Err("site replication peer-outage recovery timed out after 150 seconds".into()),
    }
}

/// Re-applying a site's own replication config must not disable the peer's reverse direction.
///
/// `PutBucketReplication` broadcasts the config to every peer — the console's replication
/// Save button, `mc replicate import`, and a bucket-metadata import all go through it. The
/// receiver used to overwrite its rules with the sender's, whose destination ARN names the
/// receiver itself. No bucket target can satisfy that ARN, so every object written on the
/// receiver was dropped with only a debug line, while `replicate status` still reported
/// "1/1 Buckets in sync" because both configs were byte-identical.
#[tokio::test]
async fn test_site_replication_config_broadcast_keeps_reverse_direction_real_dual_node() -> TestResult {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env
        .start_rustfs_server_without_cleanup_with_env(LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let bucket = "site-repl-config-broadcast";

    site_endpoints::join_single_nodes(&[("broadcast-source", &source_env), ("broadcast-target", &target_env)]).await?;
    wait_for_site_replication_enabled(&source_env, 2).await?;
    wait_for_site_replication_enabled(&target_env, 2).await?;

    source_client.create_bucket().bucket(bucket).send().await?;
    wait_for_bucket_on_target(&target_client, bucket).await?;

    // Both directions work before the broadcast.
    source_client
        .put_object()
        .bucket(bucket)
        .key("from-source.txt")
        .body(ByteStream::from_static(b"written on the initiating site"))
        .send()
        .await?;
    assert_eq!(
        wait_for_object_on_target(&target_client, bucket, "from-source.txt").await?,
        b"written on the initiating site".to_vec(),
    );
    target_client
        .put_object()
        .bucket(bucket)
        .key("from-target.txt")
        .body(ByteStream::from_static(b"written on the joined site"))
        .send()
        .await?;
    assert_eq!(
        wait_for_object_on_target(&source_client, bucket, "from-target.txt").await?,
        b"written on the joined site".to_vec(),
    );

    // Round-trip the source's own config through PutBucketReplication, exactly what the
    // console does when an operator opens the bucket's replication page and saves it.
    let source_config = source_client
        .get_bucket_replication()
        .bucket(bucket)
        .send()
        .await?
        .replication_configuration
        .ok_or("source bucket has no replication configuration")?;
    source_client
        .put_bucket_replication()
        .bucket(bucket)
        .replication_configuration(source_config)
        .send()
        .await?;

    let target_config = wait_for_site_replication_rule(&target_client, bucket).await?;
    let target_deployment_id = site_replication_info(&target_env)
        .await?
        .sites
        .iter()
        .find(|peer| peer.endpoint == target_env.url)
        .map(|peer| peer.deployment_id.clone())
        .ok_or("joined site missing from its own replication info")?;
    for rule in &target_config.rules {
        let destination = rule
            .destination
            .as_ref()
            .map(|destination| destination.bucket.as_str())
            .unwrap_or_default();
        assert!(
            !destination.contains(&target_deployment_id),
            "joined site adopted a rule pointing at itself: {destination}"
        );
    }

    target_client
        .put_object()
        .bucket(bucket)
        .key("from-target-after-broadcast.txt")
        .body(ByteStream::from_static(b"written after the config broadcast"))
        .send()
        .await?;
    assert_eq!(
        wait_for_object_on_target(&source_client, bucket, "from-target-after-broadcast.txt").await?,
        b"written after the config broadcast".to_vec(),
        "config broadcast made replication one-directional"
    );

    Ok(())
}

async fn wait_for_site_replication_rule(
    client: &aws_sdk_s3::Client,
    bucket: &str,
) -> Result<aws_sdk_s3::types::ReplicationConfiguration, Box<dyn Error + Send + Sync>> {
    for _ in 0..40 {
        if let Ok(response) = client.get_bucket_replication().bucket(bucket).send().await
            && let Some(config) = response.replication_configuration
            && !config.rules.is_empty()
        {
            return Ok(config);
        }
        sleep(Duration::from_millis(250)).await;
    }

    Err(format!("bucket {bucket} never reported a replication rule").into())
}

#[tokio::test]
async fn test_site_replication_active_active_converges_without_loops_real_dual_node() -> TestResult {
    init_logging();

    match tokio::time::timeout(Duration::from_secs(420), async {
        let mut site_env = replication_fast_env();
        site_env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);

        let mut site_a_env = RustFSTestEnvironment::new_with_management().await?;
        site_a_env.start_rustfs_server_with_env(vec![], &site_env).await?;

        let mut site_b_env = RustFSTestEnvironment::new_with_management().await?;
        site_b_env.start_rustfs_server_with_env(vec![], &site_env).await?;

        let mut proxy_tasks = JoinSet::new();
        let (site_a_proxy, site_a_replication_requests, site_a_replication_enabled) =
            start_replication_counting_proxy(&site_a_env.url, &mut proxy_tasks).await?;
        let (site_b_proxy, site_b_replication_requests, site_b_replication_enabled) =
            start_replication_counting_proxy(&site_b_env.url, &mut proxy_tasks).await?;

        let site_a_client = site_a_env.create_s3_client();
        let site_b_client = site_b_env.create_s3_client();
        let bucket = "site-repl-active-active";

        site_endpoints::join_single_nodes(&[("active-site-a", &site_a_env), ("active-site-b", &site_b_env)]).await?;

        let site_info = wait_for_site_replication_enabled(&site_a_env, 2).await?;
        wait_for_site_replication_enabled(&site_b_env, 2).await?;

        let mut site_a_peer = site_info
            .sites
            .iter()
            .find(|peer| peer.endpoint == site_a_env.url)
            .ok_or("site A peer missing from replication info")?
            .clone();
        site_a_peer.endpoint = site_a_proxy.clone();
        site_a_peer.sync_state = SyncStatus::Enable;
        site_endpoints::register_move(&[&site_a_env, &site_b_env], &site_a_env, &site_a_peer, site_a_env.management_url()?)
            .await?;
        let site_a_edit = site_replication_edit(&site_a_env, "", &site_a_peer).await?;
        assert!(site_a_edit.success, "unexpected site A endpoint edit: {site_a_edit:?}");

        let mut site_b_peer = site_info
            .sites
            .iter()
            .find(|peer| peer.endpoint == site_b_env.url)
            .ok_or("site B peer missing from replication info")?
            .clone();
        site_b_peer.endpoint = site_b_proxy.clone();
        site_b_peer.sync_state = SyncStatus::Enable;
        site_endpoints::register_move(&[&site_a_env, &site_b_env], &site_b_env, &site_b_peer, site_b_env.management_url()?)
            .await?;
        let site_b_edit = site_replication_edit(&site_a_env, "", &site_b_peer).await?;
        assert!(site_b_edit.success, "unexpected site B endpoint edit: {site_b_edit:?}");

        for env in [&site_a_env, &site_b_env] {
            wait_for_site_replication_info(env, |info| {
                info.sites.iter().any(|peer| peer.endpoint == site_a_proxy)
                    && info.sites.iter().any(|peer| peer.endpoint == site_b_proxy)
            })
            .await?;
        }

        site_a_client.create_bucket().bucket(bucket).send().await?;
        wait_for_bucket_on_target(&site_b_client, bucket).await?;

        let (site_a_put, site_b_put) = tokio::join!(
            site_a_client
                .put_object()
                .bucket(bucket)
                .key("from-a.txt")
                .body(ByteStream::from_static(b"written on site A"))
                .send(),
            site_b_client
                .put_object()
                .bucket(bucket)
                .key("from-b.txt")
                .body(ByteStream::from_static(b"written on site B"))
                .send(),
        );
        site_a_put?;
        site_b_put?;
        wait_for_replicated_object(&site_b_client, bucket, "from-a.txt", "written on site A").await?;
        wait_for_replicated_object(&site_a_client, bucket, "from-b.txt", "written on site B").await?;

        let pre_conflict_counts = (
            site_a_replication_requests.load(Ordering::Relaxed),
            site_b_replication_requests.load(Ordering::Relaxed),
        );
        assert_eq!(pre_conflict_counts, (1, 1));
        site_a_replication_enabled.send(false)?;
        site_b_replication_enabled.send(false)?;
        let site_a_conflict_version = site_a_client
            .put_object()
            .bucket(bucket)
            .key("conflict.txt")
            .body(ByteStream::from_static(b"conflict from site A"))
            .send()
            .await?
            .version_id()
            .ok_or("site A conflict PUT omitted version ID")?
            .to_string();
        sleep(Duration::from_millis(10)).await;
        let site_b_conflict_version = site_b_client
            .put_object()
            .bucket(bucket)
            .key("conflict.txt")
            .body(ByteStream::from_static(b"conflict from site B"))
            .send()
            .await?
            .version_id()
            .ok_or("site B conflict PUT omitted version ID")?
            .to_string();
        assert_ne!(site_a_conflict_version, site_b_conflict_version);
        tokio::time::timeout(Duration::from_secs(70), async {
            loop {
                let counts = (
                    site_a_replication_requests.load(Ordering::Relaxed),
                    site_b_replication_requests.load(Ordering::Relaxed),
                );
                assert!(counts.0 <= pre_conflict_counts.0 + 1 && counts.1 <= pre_conflict_counts.1 + 1);
                if counts == (pre_conflict_counts.0 + 1, pre_conflict_counts.1 + 1) {
                    break;
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| "replication requests did not reach both conflict gates")?;
        let site_a_isolated_conflict = list_replication_state(&site_a_client, bucket)
            .await?
            .into_iter()
            .filter(|version| version.key == "conflict.txt")
            .collect::<Vec<_>>();
        let site_b_isolated_conflict = list_replication_state(&site_b_client, bucket)
            .await?
            .into_iter()
            .filter(|version| version.key == "conflict.txt")
            .collect::<Vec<_>>();
        assert_eq!(site_a_isolated_conflict.len(), 1);
        assert_eq!(site_a_isolated_conflict[0].version_id, site_a_conflict_version);
        assert_eq!(site_b_isolated_conflict.len(), 1);
        assert_eq!(site_b_isolated_conflict[0].version_id, site_b_conflict_version);
        let (api_expected_winner, api_expected_body) = match site_a_isolated_conflict[0]
            .last_modified
            .cmp(&site_b_isolated_conflict[0].last_modified)
        {
            std::cmp::Ordering::Greater => (&site_a_conflict_version, b"conflict from site A".as_slice()),
            std::cmp::Ordering::Less => (&site_b_conflict_version, b"conflict from site B".as_slice()),
            std::cmp::Ordering::Equal => return Err("staggered conflict writes received equal LastModified values".into()),
        };
        site_a_replication_enabled.send(true)?;
        site_b_replication_enabled.send(true)?;
        tokio::time::timeout(
            Duration::from_secs(70),
            assert_replication_converged(&site_a_client, bucket, &site_b_client, bucket),
        )
        .await??;

        for (version_id, expected) in [
            (site_a_conflict_version.as_str(), b"conflict from site A".as_slice()),
            (site_b_conflict_version.as_str(), b"conflict from site B".as_slice()),
        ] {
            assert_eq!(get_version_body(&site_a_client, bucket, "conflict.txt", version_id).await?, expected);
            assert_eq!(get_version_body(&site_b_client, bucket, "conflict.txt", version_id).await?, expected);
        }

        // Newer LastModified wins; the writes are staggered while replication is
        // blocked so this test does not claim a tie-break for equal timestamps.
        let site_a_current = site_a_client
            .get_object()
            .bucket(bucket)
            .key("conflict.txt")
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        let site_b_current = site_b_client
            .get_object()
            .bucket(bucket)
            .key("conflict.txt")
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        assert_eq!(site_a_current, site_b_current);
        let observed_winner_version = if site_a_current.as_ref() == b"conflict from site A" {
            &site_a_conflict_version
        } else if site_a_current.as_ref() == b"conflict from site B" {
            &site_b_conflict_version
        } else {
            return Err(format!("unexpected active-active winner: {site_a_current:?}").into());
        };
        assert_eq!(site_a_current.as_ref(), api_expected_body);
        assert_eq!(observed_winner_version, api_expected_winner);

        site_a_client
            .put_object()
            .bucket(bucket)
            .key("deleted.txt")
            .body(ByteStream::from_static(b"delete me"))
            .send()
            .await?;
        site_a_client.delete_object().bucket(bucket).key("deleted.txt").send().await?;
        tokio::time::timeout(
            Duration::from_secs(70),
            assert_replication_converged(&site_a_client, bucket, &site_b_client, bucket),
        )
        .await??;
        let site_a_deleted = site_a_client
            .get_object()
            .bucket(bucket)
            .key("deleted.txt")
            .send()
            .await
            .expect_err("site A deleted object unexpectedly rebounded");
        let site_b_deleted = site_b_client
            .get_object()
            .bucket(bucket)
            .key("deleted.txt")
            .send()
            .await
            .expect_err("site B deleted object unexpectedly exists");
        assert_eq!(site_a_deleted.as_service_error().and_then(|error| error.code()), Some("NoSuchKey"));
        assert_eq!(site_b_deleted.as_service_error().and_then(|error| error.code()), Some("NoSuchKey"));

        let stable_state = list_replication_state(&site_a_client, bucket).await?;
        assert_eq!(stable_state.iter().filter(|version| version.key == "from-a.txt").count(), 1);
        assert_eq!(stable_state.iter().filter(|version| version.key == "from-b.txt").count(), 1);
        assert_eq!(stable_state.iter().filter(|version| version.key == "conflict.txt").count(), 2);
        assert_eq!(
            stable_state
                .iter()
                .filter(|version| version.key == "conflict.txt" && version.is_latest)
                .count(),
            1
        );
        assert!(
            stable_state.iter().any(|version| version.key == "conflict.txt"
                && version.version_id == *observed_winner_version
                && version.is_latest)
        );
        assert_eq!(stable_state.iter().filter(|version| version.key == "deleted.txt").count(), 2);
        assert_eq!(
            stable_state
                .iter()
                .filter(|version| version.key == "deleted.txt" && version.delete_marker)
                .count(),
            1
        );
        assert_eq!(
            stable_state
                .iter()
                .filter(|version| version.key == "deleted.txt" && !version.delete_marker)
                .count(),
            1
        );
        assert_eq!(
            stable_state
                .iter()
                .filter(|version| version.key == "deleted.txt" && version.delete_marker && version.is_latest)
                .count(),
            1
        );
        assert_eq!(
            stable_state
                .iter()
                .filter(|version| version.key == "deleted.txt" && version.is_latest)
                .count(),
            1
        );

        let baseline_counts = (
            site_a_replication_requests.load(Ordering::Relaxed),
            site_b_replication_requests.load(Ordering::Relaxed),
        );
        assert_eq!(baseline_counts, (2, 4));
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert_eq!(
            (
                site_a_replication_requests.load(Ordering::Relaxed),
                site_b_replication_requests.load(Ordering::Relaxed),
            ),
            baseline_counts
        );
        assert_eq!(list_replication_state(&site_a_client, bucket).await?, stable_state);
        assert_eq!(list_replication_state(&site_b_client, bucket).await?, stable_state);

        Ok(())
    })
    .await
    {
        Ok(result) => result,
        Err(_) => Err("active-active replication test timed out".into()),
    }
}

/// Replication status a site reports for one object version via HEAD
/// (`x-amz-replication-status`), or `None` when the header is absent.
async fn head_replication_status(
    client: &Client,
    bucket: &str,
    key: &str,
    version_id: &str,
) -> Result<Option<String>, Box<dyn Error + Send + Sync>> {
    let head = client
        .head_object()
        .bucket(bucket)
        .key(key)
        .version_id(version_id)
        .send()
        .await?;
    Ok(head.replication_status().map(|status| status.as_str().to_string()))
}

/// Poll one site until the version's replication status is one of `expected`.
async fn wait_for_version_replication_status(
    client: &Client,
    bucket: &str,
    key: &str,
    version_id: &str,
    expected: &[&str],
    site: &str,
) -> Result<String, Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let last = head_replication_status(client, bucket, key, version_id).await?;
        if let Some(status) = last.as_deref()
            && expected.contains(&status)
        {
            return Ok(status.to_string());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "{site}: {bucket}/{key}?versionId={version_id} replication status {last:?} never reached {expected:?}"
            )
            .into());
        }
        sleep(Duration::from_millis(200)).await;
    }
}

async fn put_single_tag(
    client: &Client,
    bucket: &str,
    key: &str,
    version_id: &str,
    tag_key: &str,
    tag_value: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    client
        .put_object_tagging()
        .bucket(bucket)
        .key(key)
        .version_id(version_id)
        .tagging(
            aws_sdk_s3::types::Tagging::builder()
                .tag_set(aws_sdk_s3::types::Tag::builder().key(tag_key).value(tag_value).build()?)
                .build()?,
        )
        .send()
        .await?;
    Ok(())
}

async fn put_single_tag_current(
    client: &Client,
    bucket: &str,
    key: &str,
    tag_key: &str,
    tag_value: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    client
        .put_object_tagging()
        .bucket(bucket)
        .key(key)
        .tagging(
            aws_sdk_s3::types::Tagging::builder()
                .tag_set(aws_sdk_s3::types::Tag::builder().key(tag_key).value(tag_value).build()?)
                .build()?,
        )
        .send()
        .await?;
    Ok(())
}

async fn get_single_tag(
    client: &Client,
    bucket: &str,
    key: &str,
    version_id: &str,
    tag_key: &str,
) -> Result<Option<String>, Box<dyn Error + Send + Sync>> {
    let tagging = client
        .get_object_tagging()
        .bucket(bucket)
        .key(key)
        .version_id(version_id)
        .send()
        .await?;
    Ok(tagging
        .tag_set()
        .iter()
        .find(|tag| tag.key() == tag_key)
        .map(|tag| tag.value().to_string()))
}

/// Poll one site until the version's `tag_key` equals `expected`.
async fn wait_for_single_tag(
    client: &Client,
    bucket: &str,
    key: &str,
    version_id: &str,
    tag_key: &str,
    expected: &str,
    site: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let observed = get_single_tag(client, bucket, key, version_id, tag_key).await?;
        if observed.as_deref() == Some(expected) {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "{site}: {bucket}/{key}?versionId={version_id} tag {tag_key}={observed:?} never became {expected}"
            )
            .into());
        }
        sleep(Duration::from_millis(200)).await;
    }
}

/// Poll one site until `tag_key` is absent from the selected version.
async fn wait_for_tag_absent(
    client: &Client,
    bucket: &str,
    key: &str,
    version_id: &str,
    tag_key: &str,
    site: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let observed = get_single_tag(client, bucket, key, version_id, tag_key).await?;
        if observed.is_none() {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("{site}: {bucket}/{key}?versionId={version_id} tag {tag_key} remained {observed:?}").into());
        }
        sleep(Duration::from_millis(200)).await;
    }
}

/// Tag key the dual-node LWW scenario edits on both sites.
const LWW_TAG_KEY: &str = "owner";

/// Assert the version's [`LWW_TAG_KEY`] stays `expected` on both sites for a
/// full quiet window (no late stale delivery flips it back).
async fn assert_tag_stable_on_both_sites(
    site_a_client: &Client,
    site_b_client: &Client,
    bucket: &str,
    key: &str,
    version_id: &str,
    expected: &str,
    quiet: Duration,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + quiet;
    loop {
        let on_a = get_single_tag(site_a_client, bucket, key, version_id, LWW_TAG_KEY).await?;
        let on_b = get_single_tag(site_b_client, bucket, key, version_id, LWW_TAG_KEY).await?;
        assert_eq!(on_a.as_deref(), Some(expected), "site A tag {LWW_TAG_KEY} regressed from the LWW winner");
        assert_eq!(on_b.as_deref(), Some(expected), "site B tag {LWW_TAG_KEY} regressed from the LWW winner");
        if tokio::time::Instant::now() >= deadline {
            return Ok(());
        }
        sleep(Duration::from_millis(250)).await;
    }
}

/// Wait until the counting proxy in front of a site has admitted `expected`
/// replication requests in total (requests held by a closed gate still count).
async fn wait_for_proxy_replication_requests(
    counter: &AtomicU64,
    expected: u64,
    site: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let observed = counter.load(Ordering::Relaxed);
        if observed >= expected {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("{site} proxy saw {observed} replication requests, expected at least {expected}").into());
        }
        sleep(Duration::from_millis(25)).await;
    }
}

/// rustfs/backlog#2099: metadata admission must not drop a tag edit made after
/// the target has committed the initial object but before the source persists
/// that replication as COMPLETED.
#[tokio::test]
async fn test_site_replication_tagging_during_initial_pending_window_converges() -> TestResult {
    init_logging();

    // `RustFSTestEnvironment::start_rustfs_server_with_env` resolves (and on a
    // cold checkout builds) this binary synchronously. Keep that setup outside
    // the scenario timeout so 180 seconds measures the runtime race rather
    // than compilation latency.
    let _rustfs_binary = rustfs_binary_path();

    match timeout(Duration::from_secs(180), async {
        const PAYLOAD: &str = "tagging during pending replication";
        const TAG_KEY: &str = "window";
        const TAG_VALUE: &str = "pending";
        const DELETE_PAYLOAD: &str = "tag deletion during pending replication";
        const DELETE_TAG_KEY: &str = "remove";
        const DELETE_TAG_VALUE: &str = "while-pending";

        let mut site_env = replication_fast_env();
        site_env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);

        let mut site_a_env = RustFSTestEnvironment::new_with_management().await?;
        site_a_env.start_rustfs_server_with_env(vec![], &site_env).await?;

        let mut site_b_env = RustFSTestEnvironment::new_with_management().await?;
        site_b_env.start_rustfs_server_with_env(vec![], &site_env).await?;

        let site_a_client = site_a_env.create_s3_client();
        let site_b_client = site_b_env.create_s3_client();
        let mut proxy_tasks = JoinSet::new();
        let (
            site_b_proxy,
            _site_b_replication_requests,
            _site_b_replication_enabled,
            _site_b_held_tagging,
            mut site_b_response_hold,
        ) = start_replication_counting_proxy_with_tag_hold(&site_b_env.url, &mut proxy_tasks, None).await?;

        site_endpoints::join_single_nodes(&[("pending-site-a", &site_a_env), ("pending-site-b", &site_b_env)]).await?;

        let site_info = wait_for_site_replication_enabled(&site_a_env, 2).await?;
        wait_for_site_replication_enabled(&site_b_env, 2).await?;
        let mut site_b_peer = site_info
            .sites
            .iter()
            .find(|peer| peer.endpoint == site_b_env.url.as_str())
            .ok_or("site B peer missing from replication info")?
            .clone();
        site_b_peer.endpoint = site_b_proxy.clone();
        site_b_peer.sync_state = SyncStatus::Enable;
        site_endpoints::register_move(&[&site_a_env, &site_b_env], &site_b_env, &site_b_peer, site_b_env.management_url()?)
            .await?;
        let edit = site_replication_edit(&site_a_env, "", &site_b_peer).await?;
        assert!(edit.success, "unexpected site B endpoint edit: {edit:?}");
        for env in [&site_a_env, &site_b_env] {
            wait_for_site_replication_info(env, |info| info.sites.iter().any(|peer| peer.endpoint == site_b_proxy)).await?;
        }

        let bucket = "site-repl-tag-pending";
        let key = "pending-window.txt";
        site_a_client.create_bucket().bucket(bucket).send().await?;
        wait_for_bucket_on_target(&site_b_client, bucket).await?;

        site_b_response_hold.arm()?;
        let put_task = {
            let client = site_a_client.clone();
            let bucket = bucket.to_string();
            let key = key.to_string();
            tokio::spawn(async move {
                client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .body(ByteStream::from_static(PAYLOAD.as_bytes()))
                    .send()
                    .await
            })
        };

        // The proxy reads B's complete successful response before parking it,
        // so B's GET proves the object is committed while A's worker is still
        // unable to persist COMPLETED.
        site_b_response_hold.wait_for_backend_commit().await?;
        wait_for_replicated_object(&site_b_client, bucket, key, PAYLOAD).await?;
        let source_head = site_a_client.head_object().bucket(bucket).key(key).send().await?;
        let version_id = source_head
            .version_id()
            .ok_or("source HEAD omitted the pending version ID")?
            .to_string();
        assert_eq!(
            source_head.replication_status().map(|status| status.as_str()),
            Some("PENDING"),
            "source must still report PENDING while the initial replication response is held"
        );

        let tag_task = {
            let client = site_a_client.clone();
            let bucket = bucket.to_string();
            let key = key.to_string();
            // The original real-machine failure used the current-version S3
            // API (no versionId). The delete phase below deliberately keeps an
            // explicit versionId so both request shapes stay covered.
            tokio::spawn(async move { put_single_tag_current(&client, &bucket, &key, TAG_KEY, TAG_VALUE).await })
        };
        wait_for_single_tag(&site_a_client, bucket, key, &version_id, TAG_KEY, TAG_VALUE, "site A").await?;
        assert_eq!(
            head_replication_status(&site_a_client, bucket, key, &version_id)
                .await?
                .as_deref(),
            Some("PENDING"),
            "tag update must be authored before the initial replication reaches COMPLETED"
        );

        site_b_response_hold.release()?;
        let put_output = timeout(Duration::from_secs(60), put_task)
            .await
            .map_err(|_| "source PutObject remained blocked after releasing the replication response")???;
        timeout(Duration::from_secs(60), tag_task)
            .await
            .map_err(|_| "PutObjectTagging remained blocked after releasing the replication response")???;
        assert_eq!(put_output.version_id(), Some(version_id.as_str()));

        wait_for_single_tag(&site_b_client, bucket, key, &version_id, TAG_KEY, TAG_VALUE, "site B").await?;
        wait_for_version_replication_status(&site_a_client, bucket, key, &version_id, &["COMPLETED"], "site A").await?;
        wait_for_version_replication_status(&site_b_client, bucket, key, &version_id, &["REPLICA"], "site B").await?;

        let source_state = list_replication_state(&site_a_client, bucket).await?;
        let target_state = list_replication_state(&site_b_client, bucket).await?;
        assert_eq!(source_state, target_state, "tag replication must not fork the object version");
        assert_eq!(source_state.len(), 1, "tag replication must leave exactly one object version");
        assert_eq!(source_state[0].key, key);
        assert_eq!(source_state[0].version_id, version_id);

        // Re-arm the same response barrier for an initially tagged object.
        // Deleting its tag while A is still PENDING proves the same admission
        // rule covers DeleteObjectTagging rather than only the original PUT
        // symptom.
        let delete_key = "pending-delete-window.txt";
        site_b_response_hold.arm()?;
        let delete_put_task = {
            let client = site_a_client.clone();
            let bucket = bucket.to_string();
            let key = delete_key.to_string();
            tokio::spawn(async move {
                client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .tagging(format!("{DELETE_TAG_KEY}={DELETE_TAG_VALUE}"))
                    .body(ByteStream::from_static(DELETE_PAYLOAD.as_bytes()))
                    .send()
                    .await
            })
        };

        site_b_response_hold.wait_for_backend_commit().await?;
        wait_for_replicated_object(&site_b_client, bucket, delete_key, DELETE_PAYLOAD).await?;
        let delete_source_head = site_a_client.head_object().bucket(bucket).key(delete_key).send().await?;
        let delete_version_id = delete_source_head
            .version_id()
            .ok_or("source HEAD omitted the pending tagged version ID")?
            .to_string();
        assert_eq!(
            delete_source_head.replication_status().map(|status| status.as_str()),
            Some("PENDING"),
            "source tagged object must remain PENDING while its initial response is held"
        );
        wait_for_single_tag(
            &site_b_client,
            bucket,
            delete_key,
            &delete_version_id,
            DELETE_TAG_KEY,
            DELETE_TAG_VALUE,
            "site B",
        )
        .await?;

        let delete_tag_task = {
            let client = site_a_client.clone();
            let bucket = bucket.to_string();
            let key = delete_key.to_string();
            let version_id = delete_version_id.clone();
            tokio::spawn(async move {
                client
                    .delete_object_tagging()
                    .bucket(bucket)
                    .key(key)
                    .version_id(version_id)
                    .send()
                    .await
            })
        };
        wait_for_tag_absent(&site_a_client, bucket, delete_key, &delete_version_id, DELETE_TAG_KEY, "site A").await?;
        assert_eq!(
            head_replication_status(&site_a_client, bucket, delete_key, &delete_version_id)
                .await?
                .as_deref(),
            Some("PENDING"),
            "tag deletion must be authored before the initial replication reaches COMPLETED"
        );

        site_b_response_hold.release()?;
        let delete_put_output = timeout(Duration::from_secs(60), delete_put_task)
            .await
            .map_err(|_| "source tagged PutObject remained blocked after releasing the replication response")???;
        timeout(Duration::from_secs(60), delete_tag_task)
            .await
            .map_err(|_| "DeleteObjectTagging remained blocked after releasing the replication response")???;
        assert_eq!(delete_put_output.version_id(), Some(delete_version_id.as_str()));

        wait_for_tag_absent(&site_b_client, bucket, delete_key, &delete_version_id, DELETE_TAG_KEY, "site B").await?;
        wait_for_version_replication_status(&site_a_client, bucket, delete_key, &delete_version_id, &["COMPLETED"], "site A")
            .await?;
        wait_for_version_replication_status(&site_b_client, bucket, delete_key, &delete_version_id, &["REPLICA"], "site B")
            .await?;

        let source_state = list_replication_state(&site_a_client, bucket).await?;
        let target_state = list_replication_state(&site_b_client, bucket).await?;
        assert_eq!(source_state, target_state, "tag deletion must not fork the object version");
        assert_eq!(source_state.len(), 2, "pending-window scenarios must leave exactly two object versions");
        assert!(
            source_state
                .iter()
                .any(|entry| entry.key == delete_key && entry.version_id == delete_version_id),
            "tag deletion must preserve the original version identity"
        );

        proxy_tasks.abort_all();
        Ok(())
    })
    .await
    {
        Ok(result) => result,
        Err(_) => Err("pending-window site-replication tagging test timed out".into()),
    }
}

/// rustfs/backlog#1953 (audit A4/P1-6): receiver-side LWW for replicated
/// metadata categories, exercised end to end over the real dual-node
/// active-active site-replication control plane — sender, worker, status
/// bookkeeping and persisted failure recovery all participate (the single-server
/// `replication_lww_receiver_test` only injects authorized replication PUTs).
///
/// Scenario on one versioned object:
/// 1. reciprocal tag edits in real order (A then B) converge both sites on the
///    newer tag and leave the author COMPLETED / the receiver REPLICA;
/// 2. out-of-order delivery: A's edit is held at B's inbound proxy while B
///    authors a newer edit that reaches A first; releasing the stale delivery
///    must NOT roll B back — both sites settle on B's value and stay there
///    through a quiet window, with no FAILED/PENDING status left behind;
/// 3. persisted retry: B is stopped, A's delivery reaches FAILED, A restarts,
///    then B returns and the scanner-replayed edit converges both sites forward.
/// Durable metadata-MRF serialization/reconstruction is covered separately by
/// `metadata_mrf_roundtrip_preserves_tags_and_admitted_targets`.
#[tokio::test]
async fn test_site_replication_tagging_lww_converges_active_active_real_dual_node() -> TestResult {
    init_logging();

    match tokio::time::timeout(Duration::from_secs(420), async {
        // The scanner is fast for the final persisted-failure recovery phase.
        // Step 2 finishes and proves a quiet stable winner before that phase,
        // so a later scanner pass cannot mask its stale-delivery assertion.
        let mut site_env = replication_fast_env();
        site_env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
        site_env.extend_from_slice(FAST_SCANNER_ENV);

        let mut site_a_env = RustFSTestEnvironment::new_with_management().await?;
        site_a_env.start_rustfs_server_with_env(vec![], &site_env).await?;

        let mut site_b_env = RustFSTestEnvironment::new_with_management().await?;
        site_b_env.start_rustfs_server_with_env(vec![], &site_env).await?;

        let mut proxy_tasks = JoinSet::new();
        let (site_a_proxy, site_a_replication_requests, _site_a_replication_enabled, site_a_held_tagging, _site_a_response_hold) =
            start_replication_counting_proxy_with_tag_hold(&site_a_env.url, &mut proxy_tasks, None).await?;
        let (site_b_proxy, site_b_replication_requests, _site_b_replication_enabled, site_b_held_tagging, _site_b_response_hold) =
            start_replication_counting_proxy_with_tag_hold(&site_b_env.url, &mut proxy_tasks, None).await?;

        let site_a_client = site_a_env.create_s3_client();
        let site_b_client = site_b_env.create_s3_client();
        let bucket = "site-repl-tag-lww";
        let key = "lww.txt";

        site_endpoints::join_single_nodes(&[("lww-site-a", &site_a_env), ("lww-site-b", &site_b_env)]).await?;

        let site_info = wait_for_site_replication_enabled(&site_a_env, 2).await?;
        wait_for_site_replication_enabled(&site_b_env, 2).await?;

        // Route both directions through the counting proxies so inbound
        // replication to B can be held (out-of-order delivery) and observed.
        for (env, proxy_url, label) in [(&site_a_env, &site_a_proxy, "A"), (&site_b_env, &site_b_proxy, "B")] {
            let mut peer = site_info
                .sites
                .iter()
                .find(|peer| peer.endpoint == env.url)
                .ok_or_else(|| format!("site {label} peer missing from replication info"))?
                .clone();
            peer.endpoint = proxy_url.clone();
            peer.sync_state = SyncStatus::Enable;
            site_endpoints::register_move(&[&site_a_env, &site_b_env], env, &peer, env.management_url()?).await?;
            let edit = site_replication_edit(&site_a_env, "", &peer).await?;
            assert!(edit.success, "unexpected site {label} endpoint edit: {edit:?}");
        }
        for env in [&site_a_env, &site_b_env] {
            wait_for_site_replication_info(env, |info| {
                info.sites.iter().any(|peer| peer.endpoint == site_a_proxy)
                    && info.sites.iter().any(|peer| peer.endpoint == site_b_proxy)
            })
            .await?;
        }

        site_a_client.create_bucket().bucket(bucket).send().await?;
        wait_for_bucket_on_target(&site_b_client, bucket).await?;

        let version_id = site_a_client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from_static(b"tag lww payload"))
            .send()
            .await?
            .version_id()
            .ok_or("site A PUT omitted version ID")?
            .to_string();
        wait_for_replicated_object(&site_b_client, bucket, key, "tag lww payload").await?;
        wait_for_version_replication_status(&site_a_client, bucket, key, &version_id, &["COMPLETED"], "site A").await?;
        wait_for_version_replication_status(&site_b_client, bucket, key, &version_id, &["REPLICA"], "site B").await?;
        wait_for_proxy_replication_requests(&site_b_replication_requests, 1, "site B").await?;

        // --- 1. reciprocal edits in real order: A then B ----------------------
        put_single_tag(&site_a_client, bucket, key, &version_id, LWW_TAG_KEY, "a1").await?;
        wait_for_single_tag(&site_b_client, bucket, key, &version_id, LWW_TAG_KEY, "a1", "site B").await?;
        wait_for_version_replication_status(&site_a_client, bucket, key, &version_id, &["COMPLETED"], "site A").await?;
        wait_for_version_replication_status(&site_b_client, bucket, key, &version_id, &["REPLICA"], "site B").await?;
        wait_for_proxy_replication_requests(&site_b_replication_requests, 2, "site B").await?;

        put_single_tag(&site_b_client, bucket, key, &version_id, LWW_TAG_KEY, "b1").await?;
        wait_for_single_tag(&site_a_client, bucket, key, &version_id, LWW_TAG_KEY, "b1", "site A").await?;
        wait_for_version_replication_status(&site_b_client, bucket, key, &version_id, &["COMPLETED"], "site B").await?;
        wait_for_version_replication_status(&site_a_client, bucket, key, &version_id, &["REPLICA"], "site A").await?;
        assert_tag_stable_on_both_sites(&site_a_client, &site_b_client, bucket, key, &version_id, "b1", Duration::from_secs(3))
            .await?;

        // --- 2. concurrent edits, stale delivery last ------------------------
        // Both sites edit the same version while each other's delivery is
        // parked at the peer's inbound proxy (content-keyed: only the
        // `owner=a2` / `owner=b2` replication PUTs wait, everything else
        // flows). B's edit is the newer one. Releasing A's stale `a2` first
        // makes it the last write B sees while A itself still holds `a2`, so
        // nothing A could re-deliver carries the winner: only receiver-side
        // LWW on B can keep `b2`. Releasing `b2` afterwards converges A.
        site_b_held_tagging.send(Some("owner=a2".to_string()))?;
        site_a_held_tagging.send(Some("owner=b2".to_string()))?;
        let a2_parked_at = site_b_replication_requests.load(Ordering::Relaxed) + 1;
        let b2_parked_at = site_a_replication_requests.load(Ordering::Relaxed) + 1;
        put_single_tag(&site_a_client, bucket, key, &version_id, LWW_TAG_KEY, "a2").await?;
        wait_for_proxy_replication_requests(&site_b_replication_requests, a2_parked_at, "site B").await?;
        sleep(Duration::from_millis(50)).await;
        put_single_tag(&site_b_client, bucket, key, &version_id, LWW_TAG_KEY, "b2").await?;
        wait_for_proxy_replication_requests(&site_a_replication_requests, b2_parked_at, "site A").await?;
        assert_eq!(
            get_single_tag(&site_a_client, bucket, key, &version_id, LWW_TAG_KEY)
                .await?
                .as_deref(),
            Some("a2")
        );
        assert_eq!(
            get_single_tag(&site_b_client, bucket, key, &version_id, LWW_TAG_KEY)
                .await?
                .as_deref(),
            Some("b2")
        );

        // Release the stale a2 delivery onto B: the newer local b2 must
        // survive, and the delivery itself must still succeed (A reaches
        // COMPLETED instead of looping through MRF with the stale value).
        site_b_held_tagging.send(None)?;
        wait_for_version_replication_status(&site_a_client, bucket, key, &version_id, &["COMPLETED"], "site A").await?;
        let stale_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            assert_eq!(
                get_single_tag(&site_b_client, bucket, key, &version_id, LWW_TAG_KEY)
                    .await?
                    .as_deref(),
                Some("b2"),
                "a stale inbound delivery rolled back site B's newer tag (receiver-side LWW regression)"
            );
            if tokio::time::Instant::now() >= stale_deadline {
                break;
            }
            sleep(Duration::from_millis(250)).await;
        }

        // Release b2 onto A: the newer edit wins there and both sites settle.
        // B's own version may legitimately read REPLICA here: the stale inbound
        // a2 write re-labelled it as a replica write (keeping B's tags); what
        // must not remain is PENDING/FAILED.
        site_a_held_tagging.send(None)?;
        wait_for_single_tag(&site_a_client, bucket, key, &version_id, LWW_TAG_KEY, "b2", "site A").await?;
        wait_for_version_replication_status(&site_b_client, bucket, key, &version_id, &["COMPLETED", "REPLICA"], "site B")
            .await?;
        assert_tag_stable_on_both_sites(&site_a_client, &site_b_client, bucket, key, &version_id, "b2", Duration::from_secs(4))
            .await?;
        for (client, site) in [(&site_a_client, "site A"), (&site_b_client, "site B")] {
            let status = head_replication_status(client, bucket, key, &version_id).await?;
            assert!(
                matches!(status.as_deref(), Some("COMPLETED" | "REPLICA")),
                "{site} must not be left PENDING/FAILED after the concurrent edits: {status:?}"
            );
        }

        // --- 3. persisted FAILED state survives a source restart ------------
        site_b_env.stop_server();
        put_single_tag(&site_a_client, bucket, key, &version_id, LWW_TAG_KEY, "a3").await?;
        wait_for_version_replication_status(&site_a_client, bucket, key, &version_id, &["FAILED"], "site A").await?;
        site_a_env.restart_server_preserving_data(vec![], &site_env).await?;
        wait_for_site_replication_enabled(&site_a_env, 2).await?;
        site_b_env.restart_server_preserving_data(vec![], &site_env).await?;
        wait_for_site_replication_enabled(&site_b_env, 2).await?;

        wait_for_single_tag(&site_b_client, bucket, key, &version_id, LWW_TAG_KEY, "a3", "site B").await?;
        wait_for_version_replication_status(&site_a_client, bucket, key, &version_id, &["COMPLETED"], "site A").await?;
        wait_for_version_replication_status(&site_b_client, bucket, key, &version_id, &["REPLICA"], "site B").await?;
        assert_tag_stable_on_both_sites(&site_a_client, &site_b_client, bucket, key, &version_id, "a3", Duration::from_secs(3))
            .await?;

        // The object itself never forked: one version on each side.
        tokio::time::timeout(
            Duration::from_secs(70),
            assert_replication_converged(&site_a_client, bucket, &site_b_client, bucket),
        )
        .await??;
        let state = list_replication_state(&site_a_client, bucket).await?;
        assert_eq!(state.len(), 1, "tag edits must not create new object versions: {state:?}");
        assert_eq!(state[0].version_id, version_id);

        proxy_tasks.abort_all();
        Ok(())
    })
    .await
    {
        Ok(result) => result,
        Err(_) => Err("site replication tagging LWW test timed out".into()),
    }
}
#[tokio::test]
async fn test_site_replication_replicates_policy_backed_user_access_real_dual_node() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env
        .start_rustfs_server_without_cleanup_with_env(LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let bucket = "site-repl-policy-user";
    let key = "seed.txt";
    let payload = b"site replication policy-backed user access".to_vec();
    let policy_name = "site-repl-readonly";
    let username = "site-repl-user";
    let secret_key = "site-repl-user-secret-key-123456";

    site_endpoints::join_single_nodes(&[("source-site", &source_env), ("target-site", &target_env)]).await?;

    let _source_info = wait_for_site_replication_enabled(&source_env, 2).await?;
    let _target_info = wait_for_site_replication_enabled(&target_env, 2).await?;

    source_client.create_bucket().bucket(bucket).send().await?;
    enable_bucket_versioning(&source_env, bucket).await?;
    source_client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(payload.clone()))
        .send()
        .await?;

    let replicated = wait_for_object_on_target(&target_client, bucket, key).await?;
    assert_eq!(replicated, payload);

    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": ["s3:GetObject"],
                "Resource": [format!("arn:aws:s3:::{bucket}/*")]
            },
            {
                "Effect": "Allow",
                "Action": ["s3:GetBucketLocation", "s3:ListBucket"],
                "Resource": [format!("arn:aws:s3:::{bucket}")]
            }
        ]
    });
    seed_federated_iam(&source_env, policy_name, &policy, username, secret_key).await?;
    admin_ok(
        &source_env,
        http::Method::PUT,
        &format!("/rustfs/admin/v3/set-user-or-group-policy?policyName={policy_name}&userOrGroup={username}&isGroup=false"),
        None,
    )
    .await?;

    let target_user_client = create_user_s3_client(&target_env, username, secret_key);
    let fetched = wait_for_user_get_object(&target_user_client, bucket, key).await?;
    assert_eq!(fetched, payload);

    Ok(())
}

#[tokio::test]
async fn test_site_replication_replicates_group_policy_backed_access_real_dual_node() -> Result<(), Box<dyn Error + Send + Sync>>
{
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env
        .start_rustfs_server_without_cleanup_with_env(LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    let bucket = "site-repl-policy-group";
    let key = "seed.txt";
    let payload = b"site replication group-policy-backed user access".to_vec();
    let policy_name = "site-repl-group-readonly";
    let group_name = "site-repl-group";
    let username = "site-repl-group-user";
    let secret_key = "site-repl-group-user-secret-key-12";

    site_endpoints::join_single_nodes(&[("source-site", &source_env), ("target-site", &target_env)]).await?;

    let _source_info = wait_for_site_replication_enabled(&source_env, 2).await?;
    let _target_info = wait_for_site_replication_enabled(&target_env, 2).await?;

    source_client.create_bucket().bucket(bucket).send().await?;
    enable_bucket_versioning(&source_env, bucket).await?;
    source_client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(payload.clone()))
        .send()
        .await?;

    let replicated = wait_for_object_on_target(&target_client, bucket, key).await?;
    assert_eq!(replicated, payload);

    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": ["s3:GetObject"],
                "Resource": [format!("arn:aws:s3:::{bucket}/*")]
            },
            {
                "Effect": "Allow",
                "Action": ["s3:GetBucketLocation", "s3:ListBucket"],
                "Resource": [format!("arn:aws:s3:::{bucket}")]
            }
        ]
    });
    seed_federated_iam(&source_env, policy_name, &policy, username, secret_key).await?;
    admin_update_group_members(&source_env, group_name, &[username]).await?;
    admin_attach_policy_to_group(&source_env, policy_name, group_name).await?;

    let target_user_client = create_user_s3_client(&target_env, username, secret_key);
    let fetched = wait_for_user_get_object(&target_user_client, bucket, key).await?;
    assert_eq!(fetched, payload);

    Ok(())
}

#[tokio::test]
async fn test_service_account_policy_from_accountinfo_round_trips_real_single_node() -> TestResult {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let account_info = get_account_info(&env, &env.access_key, &env.secret_key).await?;
    let policy_str = account_info
        .get("policy")
        .and_then(|value| value.as_str())
        .ok_or("account info policy should be a JSON string")?;

    let policy: serde_json::Value = serde_json::from_str(policy_str)?;
    let statements = policy
        .get("Statement")
        .and_then(|value| value.as_array())
        .ok_or("account info policy should include Statement array")?;

    assert!(!statements.is_empty(), "account info policy Statement should not be empty: {policy}");

    let req = AddServiceAccountReq {
        policy: Some(policy),
        target_user: None,
        access_key: "svcacct-info-sample".to_string(),
        secret_key: "svcacct-info-sample-secret-key-123456".to_string(),
        name: Some("svcacct-info-sample".to_string()),
        description: Some("service account created from accountinfo sample policy".to_string()),
        expiration: None,
        comment: None,
    };

    let created = add_service_account(&env, &env.access_key, &env.secret_key, &req).await?;
    assert_eq!(created.0, "svcacct-info-sample");

    let listed =
        wait_for_service_accounts(&env, &env.access_key, &env.secret_key, Some(&env.access_key), &["svcacct-info-sample"])
            .await?;
    assert!(
        listed
            .accounts
            .iter()
            .any(|account| account.access_key == "svcacct-info-sample"),
        "created service account should be listed for parent user: {:?}",
        listed.accounts
    );

    Ok(())
}

#[tokio::test]
async fn test_site_replication_replicates_multiple_service_accounts_real_dual_node() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env
        .start_rustfs_server_without_cleanup_with_env(LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    site_endpoints::join_single_nodes(&[("source-site", &source_env), ("target-site", &target_env)]).await?;

    let _source_info = wait_for_site_replication_enabled(&source_env, 2).await?;
    let _target_info = wait_for_site_replication_enabled(&target_env, 2).await?;

    let first_req = AddServiceAccountReq {
        policy: None,
        target_user: None,
        access_key: "svc-alpha".to_string(),
        secret_key: "svc-alpha-secret-key-1234567890abcdef".to_string(),
        name: Some("svc-alpha".to_string()),
        description: Some("first replicated service account".to_string()),
        expiration: None,
        comment: None,
    };
    let first = add_service_account(&source_env, &source_env.access_key, &source_env.secret_key, &first_req).await?;

    let target_after_first = wait_for_service_accounts(
        &target_env,
        &target_env.access_key,
        &target_env.secret_key,
        Some(&source_env.access_key),
        &["svc-alpha"],
    )
    .await?;
    assert!(
        target_after_first
            .accounts
            .iter()
            .any(|account| account.access_key == "svc-alpha"),
        "target accounts missing svc-alpha: {:?}",
        target_after_first.accounts
    );

    let second_req = AddServiceAccountReq {
        policy: None,
        target_user: None,
        access_key: "svc-beta".to_string(),
        secret_key: "svc-beta-secret-key-1234567890abcdef1".to_string(),
        name: Some("svc-beta".to_string()),
        description: Some("second replicated service account".to_string()),
        expiration: None,
        comment: None,
    };
    let _second = add_service_account(&source_env, &first.0, &first.1, &second_req).await?;

    let target_after_second = wait_for_service_accounts(
        &target_env,
        &target_env.access_key,
        &target_env.secret_key,
        Some(&source_env.access_key),
        &["svc-alpha", "svc-beta"],
    )
    .await?;
    assert!(
        target_after_second
            .accounts
            .iter()
            .any(|account| account.access_key == "svc-beta"),
        "target accounts missing svc-beta: {:?}",
        target_after_second.accounts
    );

    Ok(())
}

#[tokio::test]
async fn test_site_replication_replicates_service_accounts_created_from_sts_session_real_dual_node() -> TestResult {
    init_logging();

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env
        .start_rustfs_server_without_cleanup_with_env(LOOPBACK_REPLICATION_TARGET_ENV)
        .await?;

    site_endpoints::join_single_nodes(&[("source-site", &source_env), ("target-site", &target_env)]).await?;

    let _source_info = wait_for_site_replication_enabled(&source_env, 2).await?;
    let _target_info = wait_for_site_replication_enabled(&target_env, 2).await?;

    let assume_role_body = "Action=AssumeRole&Version=2011-06-15&DurationSeconds=3600";
    let sts_xml = awscurl_post_sts_form_urlencoded(
        &format!("{}/", source_env.url.trim_end_matches('/')),
        assume_role_body,
        &source_env.access_key,
        &source_env.secret_key,
    )
    .await?;
    let (sts_access_key, sts_secret_key, sts_session_token) = parse_assume_role_credentials(&sts_xml)?;

    let first_req = AddServiceAccountReq {
        policy: None,
        target_user: None,
        access_key: "svc-sts-alpha".to_string(),
        secret_key: "svc-sts-alpha-secret-key-1234567890".to_string(),
        name: Some("svc-sts-alpha".to_string()),
        description: Some("sts-created replicated service account".to_string()),
        expiration: None,
        comment: None,
    };
    let first =
        add_service_account_with_session_token(&source_env, &sts_access_key, &sts_secret_key, &sts_session_token, &first_req)
            .await?;

    let target_after_first = wait_for_service_accounts(
        &target_env,
        &target_env.access_key,
        &target_env.secret_key,
        Some(&source_env.access_key),
        &["svc-sts-alpha"],
    )
    .await?;
    assert!(
        target_after_first
            .accounts
            .iter()
            .any(|account| account.access_key == "svc-sts-alpha"),
        "target accounts missing svc-sts-alpha: {:?}",
        target_after_first.accounts
    );

    let second_req = AddServiceAccountReq {
        policy: None,
        target_user: None,
        access_key: "svc-sts-beta".to_string(),
        secret_key: "svc-sts-beta-secret-key-1234567890a".to_string(),
        name: Some("svc-sts-beta".to_string()),
        description: Some("second replicated service account from sts-created ak".to_string()),
        expiration: None,
        comment: None,
    };
    let _second = add_service_account(&source_env, &first.0, &first.1, &second_req).await?;

    let target_after_second = wait_for_service_accounts(
        &target_env,
        &target_env.access_key,
        &target_env.secret_key,
        Some(&source_env.access_key),
        &["svc-sts-alpha", "svc-sts-beta"],
    )
    .await?;
    assert!(
        target_after_second
            .accounts
            .iter()
            .any(|account| account.access_key == "svc-sts-beta"),
        "target accounts missing svc-sts-beta: {:?}",
        target_after_second.accounts
    );

    Ok(())
}

/// Poll the fake target journal until `operation` arrives for `key`, then
/// return the `versionId` query value the request carried.
async fn wait_for_target_request_version_id(
    target: &FakeS3Target,
    operation: FakeTargetOperation,
    key: &str,
) -> Result<Option<String>, Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(record) = target
            .requests()
            .into_iter()
            .find(|record| record.operation == operation && record.key.as_deref() == Some(key))
        {
            return Ok(record.version_id);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("fake target never received {operation:?} for {key}; journal: {:?}", target.requests()).into());
        }
        sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
async fn test_bucket_resync_restart_revisits_objects_before_out_of_order_checkpoint() -> TestResult {
    init_logging();

    const OBJECT_COUNT: usize = 128;
    let target = FakeS3Target::start().await?;
    let target_bucket = "resync-checkpoint-dst";
    target.create_bucket(target_bucket);

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut process_env = replication_fast_env();
    process_env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    process_env.extend_from_slice(&[
        ("NO_PROXY", "127.0.0.1,localhost"),
        ("HTTP_PROXY", ""),
        ("HTTPS_PROXY", ""),
        ("RUST_LOG", "error"),
    ]);
    source_env.start_rustfs_server_with_env(vec![], &process_env).await?;

    let source_bucket = "resync-checkpoint-src";
    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    let target_arn = set_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    let mut versions = Vec::with_capacity(OBJECT_COUNT);
    for idx in 0..OBJECT_COUNT {
        let key = format!("checkpoint-{idx:03}");
        let payload = format!("checkpoint payload {idx}").into_bytes();
        let response = source_client
            .put_object()
            .bucket(source_bucket)
            .key(&key)
            .body(ByteStream::from(payload.clone()))
            .send()
            .await?;
        versions.push((key, response.version_id().ok_or("source PUT omitted version ID")?.to_owned(), payload));
    }
    wait_for_source_replication_status(&source_client, source_bucket, "checkpoint-127", "COMPLETED", false).await?;
    let initial_replication_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let replicated = versions
            .iter()
            .filter(|(key, _, _)| target.has_object(target_bucket, key))
            .count();
        if replicated >= OBJECT_COUNT {
            break;
        }
        if tokio::time::Instant::now() >= initial_replication_deadline {
            return Err(format!("initial replication only stored {replicated}/{OBJECT_COUNT} objects").into());
        }
        sleep(Duration::from_millis(100)).await;
    }
    target.clear_bucket_objects(target_bucket);
    target.take_requests();
    target.inject_for_key(
        FakeTargetOperation::PutObject,
        "checkpoint-000",
        FakeTargetFault::Delay(Duration::from_secs(30)),
        100,
    );

    let (reset_arn, reset_id) = start_bucket_replication_reset(&source_env, source_bucket).await?;
    assert_eq!(reset_arn, target_arn);
    let partial = wait_for_replication_reset_target(&source_env, source_bucket, &target_arn, |status| {
        status.reset_id == reset_id
            && status.replicated_count > 0
            && status.replicated_count < i64::try_from(OBJECT_COUNT).expect("test object count should fit i64")
            && status.object.as_str() > "checkpoint-000"
    })
    .await
    .map_err(|err| format!("{err}; target journal: {:?}", target.requests()))?;
    assert!(target.requests().iter().any(|request| {
        request.operation == FakeTargetOperation::PutObject
            && request.key.as_deref() == Some("checkpoint-000")
            && request.fault == Some(FakeTargetFault::Delay(Duration::from_secs(30)))
    }));
    assert!(!target.has_object(target_bucket, "checkpoint-000"));
    source_env.stop_server();
    target.clear_faults();

    source_env.start_rustfs_server_without_cleanup_with_env(&process_env).await?;
    let completed = wait_for_replication_reset_target(&source_env, source_bucket, &target_arn, |status| {
        status.reset_id == reset_id && status.status == "Completed"
    })
    .await?;
    assert!(
        target.has_object(target_bucket, "checkpoint-000"),
        "restart skipped unfinished object checkpoint-000 before the last reported key {}",
        partial.object
    );

    let target_client = Client::from_conf(build_test_s3_config(
        target.endpoint(),
        FAKE_ACCESS_KEY,
        FAKE_SECRET_KEY,
        None,
        "resync-checkpoint-test",
    ));
    for (key, version_id, expected) in versions {
        assert_eq!(target.stored_versions(target_bucket, &key), [(version_id.clone(), false)], "{key}");
        assert_eq!(
            get_version_body(&target_client, target_bucket, &key, &version_id).await?,
            expected,
            "{key}"
        );
    }
    assert_eq!(
        completed.replicated_count,
        i64::try_from(OBJECT_COUNT).expect("test object count should fit i64")
    );

    target.shutdown().await;
    Ok(())
}

/// P0-5: MinIO derives the replicated version exclusively from the `versionId`
/// query parameter (`putOptsFromReq`); the internal x-*-source-version-id
/// headers do not exist there. Without the query, a MinIO target mints fresh
/// version ids and RustFS -> MinIO replication drifts. PutObject and
/// CreateMultipartUpload (the version is decided at initiate time) must both
/// carry the source version as `?versionId=`.
#[tokio::test]
async fn test_replication_put_and_create_multipart_carry_source_version_id_query() -> TestResult {
    init_logging();

    let target = FakeS3Target::start().await?;
    let target_bucket = "versionid-query-dst";
    target.create_bucket(target_bucket);

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut source_process_env = replication_fast_env();
    source_process_env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_process_env.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    source_env.start_rustfs_server_with_env(vec![], &source_process_env).await?;

    let source_bucket = "versionid-query-src";
    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;

    let target_arn = set_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    // Small object -> replicated through a single PutObject.
    let put = source_client
        .put_object()
        .bucket(source_bucket)
        .key("small.txt")
        .body(ByteStream::from_static(b"versionid query payload"))
        .send()
        .await?;
    let put_source_version = put
        .version_id()
        .ok_or("versioned source PUT must return a version id")?
        .to_string();
    let recorded = wait_for_target_request_version_id(&target, FakeTargetOperation::PutObject, "small.txt").await?;
    assert_eq!(
        recorded.as_deref(),
        Some(put_source_version.as_str()),
        "replication PutObject must carry the source version in the versionId query"
    );

    // Multipart source object -> replicated through CreateMultipartUpload;
    // the target version is fixed at initiate time.
    let create = source_client
        .create_multipart_upload()
        .bucket(source_bucket)
        .key("large.bin")
        .send()
        .await?;
    let upload_id = create
        .upload_id()
        .ok_or("multipart initiate must return an upload id")?
        .to_string();
    let mut completed_parts = Vec::new();
    for (part_number, body) in [(1, vec![b'a'; 5 * 1024 * 1024]), (2, vec![b'b'; 1024])] {
        let uploaded = source_client
            .upload_part()
            .bucket(source_bucket)
            .key("large.bin")
            .upload_id(&upload_id)
            .part_number(part_number)
            .body(ByteStream::from(body))
            .send()
            .await?;
        completed_parts.push(
            CompletedPart::builder()
                .part_number(part_number)
                .e_tag(uploaded.e_tag().unwrap_or_default())
                .build(),
        );
    }
    let complete = source_client
        .complete_multipart_upload()
        .bucket(source_bucket)
        .key("large.bin")
        .upload_id(&upload_id)
        .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(completed_parts)).build())
        .send()
        .await?;
    let multipart_source_version = complete
        .version_id()
        .ok_or("versioned multipart completion must return a version id")?
        .to_string();
    let recorded = wait_for_target_request_version_id(&target, FakeTargetOperation::CreateMultipartUpload, "large.bin").await?;
    assert_eq!(
        recorded.as_deref(),
        Some(multipart_source_version.as_str()),
        "replication CreateMultipartUpload must carry the source version in the versionId query"
    );

    target.shutdown().await;
    Ok(())
}

/// P1-20: inbound replicas never cascade. An object replicated A->B carries
/// x-amz-replication-status=REPLICA on B; `must_replicate` returns an empty
/// decision for replicas, so even an ExistingObjectReplication=Enabled rule
/// configured on B AFTER the replica landed (making it an "existing object"
/// for that rule) must never push it onward — while B's own native objects
/// flow to the onward bucket, proving B's outbound replication and scanner
/// are live.
#[tokio::test]
async fn test_scanner_never_cascades_inbound_replicas() -> TestResult {
    init_logging();

    let mut env_a = RustFSTestEnvironment::new_with_management().await?;
    let mut env_a_vars = replication_fast_env();
    env_a_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_a.start_rustfs_server_with_env(vec![], &env_a_vars).await?;

    // B becomes a replication source itself, driven by its scanner.
    let mut env_b = RustFSTestEnvironment::new_with_management().await?;
    let mut env_b_vars = replication_fast_env();
    env_b_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_b_vars.extend_from_slice(FAST_SCANNER_ENV);
    env_b.start_rustfs_server_with_env(vec![], &env_b_vars).await?;

    let bucket_a = "cascade-a-src";
    let bucket_b = "cascade-b-mid";
    let bucket_c = "cascade-a-third";
    let client_a = env_a.create_s3_client();
    let client_b = env_b.create_s3_client();
    client_a.create_bucket().bucket(bucket_a).send().await?;
    client_b.create_bucket().bucket(bucket_b).send().await?;
    client_a.create_bucket().bucket(bucket_c).send().await?;
    enable_bucket_versioning(&env_a, bucket_a).await?;
    enable_bucket_versioning(&env_b, bucket_b).await?;
    enable_bucket_versioning(&env_a, bucket_c).await?;

    // A -> B first: the replica lands on B before B has any outbound rule.
    let arn_ab = set_replication_target(&env_a, bucket_a, &env_b, bucket_b).await?;
    put_bucket_replication(&env_a, bucket_a, &arn_ab).await?;

    let replica_key = "replica-object.txt";
    let replica_payload = "replica payload";
    client_a
        .put_object()
        .bucket(bucket_a)
        .key(replica_key)
        .body(ByteStream::from_static(replica_payload.as_bytes()))
        .send()
        .await?;
    wait_for_replicated_object(&client_b, bucket_b, replica_key, replica_payload).await?;

    // Precondition for the anti-cascade contract: the inbound copy must carry
    // REPLICA status on B. If this fails, the break is in inbound status
    // stamping, not in the scanner guard.
    let inbound = client_b.head_object().bucket(bucket_b).key(replica_key).send().await?;
    assert_eq!(
        inbound.replication_status().map(|status| status.as_str()),
        Some("REPLICA"),
        "inbound replica must be stamped REPLICA on the target"
    );

    // Now wire B's outbound rule; the replica is an "existing object" for it.
    let arn_bc = set_replication_target(&env_b, bucket_b, &env_a, bucket_c).await?;
    put_bucket_replication(&env_b, bucket_b, &arn_bc).await?;

    // B's own native object flows onward through the live path.
    let native_key = "native-control.txt";
    let native_payload = "native control payload";
    client_b
        .put_object()
        .bucket(bucket_b)
        .key(native_key)
        .body(ByteStream::from_static(native_payload.as_bytes()))
        .send()
        .await?;
    wait_for_replicated_object(&client_a, bucket_c, native_key, native_payload).await?;

    // With B's outbound proven, the inbound replica must stay put across
    // multiple fast-scanner cycles.
    assert_replication_key_absent(&client_a, bucket_c, replica_key, Duration::from_secs(6)).await?;

    Ok(())
}

/// P1-19 review follow-up: multipart fixes the target version at initiate
/// and only reports it on completion, so a target can adopt PutObject
/// version ids and still mint its own there — the check must not report OK
/// while multipart deletes and heals would silently miss.
#[tokio::test]
async fn test_replication_check_flags_multipart_only_version_minting_target() -> TestResult {
    init_logging();

    let target = FakeS3Target::start().await?;
    let target_bucket = "multipart-fidelity-dst";
    target.create_bucket(target_bucket);
    // PutObject mirrors the source version id; CreateMultipartUpload does not.
    target.assign_own_multipart_version_ids(true);

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    source_env.start_rustfs_server_with_env(vec![], &env_vars).await?;

    let source_bucket = "multipart-fidelity-src";
    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;

    let target_arn = set_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    let response = run_replication_check(&source_env, source_bucket).await?;
    assert_eq!(response.status(), StatusCode::OK);
    let payload: serde_json::Value = response.json().await?;

    assert_eq!(payload["Status"], "FAILED", "multipart drift must fail the check: {payload}");
    let target_report = &payload["Targets"][0];
    let fidelity = &target_report["Phases"]["VersionFidelity"];
    assert_eq!(fidelity["Status"], "FAILED", "{payload}");
    assert_eq!(fidelity["Code"], "BucketRemoteTargetVersionMismatch", "{payload}");
    assert!(
        fidelity["Error"]
            .as_str()
            .is_some_and(|error| error.contains("CreateMultipartUpload")),
        "the failure must name the multipart path: {payload}"
    );
    // The PutObject leg mirrored, so it is the multipart probe that failed;
    // the mutation phases address the id the PUT reported and still run.
    assert_eq!(target_report["Phases"]["Put"]["Status"], "OK", "{payload}");
    assert_eq!(target_report["Phases"]["DeleteMarker"]["Status"], "OK", "{payload}");
    assert_eq!(target_report["Phases"]["VersionDelete"]["Status"], "OK", "{payload}");
    assert_eq!(target_report["Phases"]["Cleanup"]["Status"], "OK", "{payload}");

    let probe_key = target
        .requests()
        .into_iter()
        .find(|record| record.operation == FakeTargetOperation::PutObject)
        .and_then(|record| record.key)
        .ok_or("the probe PUT never reached the fake target")?;
    assert!(
        target.stored_versions(target_bucket, &probe_key).is_empty(),
        "both probe versions must be cleaned up on the mismatching target"
    );

    target.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_replication_check_aborts_failed_multipart_probes() -> TestResult {
    init_logging();

    let target = FakeS3Target::start().await?;
    let target_bucket = "multipart-cleanup-dst";
    target.create_bucket(target_bucket);

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    source_env.start_rustfs_server_with_env(vec![], &env_vars).await?;

    let source_bucket = "multipart-cleanup-src";
    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;

    let target_arn = set_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    for failed_operation in [FakeTargetOperation::UploadPart, FakeTargetOperation::CompleteMultipartUpload] {
        target.clear_faults();
        target.take_requests();
        target.inject(failed_operation, FakeTargetFault::Status(StatusCode::SERVICE_UNAVAILABLE), 16);

        let response = run_replication_check(&source_env, source_bucket).await?;
        assert_eq!(response.status(), StatusCode::OK);
        let payload: serde_json::Value = response.json().await?;
        assert_eq!(
            payload["Status"], "FAILED",
            "the injected multipart failure must fail the check: {payload}"
        );

        let requests = target.requests();
        assert!(
            requests.iter().any(|request| {
                request.operation == failed_operation
                    && request.fault == Some(FakeTargetFault::Status(StatusCode::SERVICE_UNAVAILABLE))
            }),
            "the check must reach the injected {failed_operation:?} failure: {requests:?}"
        );
        assert!(
            requests
                .iter()
                .any(|request| request.operation == FakeTargetOperation::AbortMultipartUpload),
            "the failed {failed_operation:?} probe must be aborted: {requests:?}"
        );
        assert_eq!(
            target.active_multipart_upload_count(),
            0,
            "the failed {failed_operation:?} probe must not leave multipart state"
        );
        assert_eq!(payload["Targets"][0]["Phases"]["Cleanup"]["Status"], "OK", "{payload}");
    }

    target.clear_faults();
    target.take_requests();
    target.inject(FakeTargetOperation::CompleteMultipartUpload, FakeTargetFault::DisconnectAfterResponse, 16);

    let response = run_replication_check(&source_env, source_bucket).await?;
    assert_eq!(response.status(), StatusCode::OK);
    let payload: serde_json::Value = response.json().await?;
    let target_report = &payload["Targets"][0];
    assert_eq!(target_report["Status"], "FAILED", "{payload}");
    assert_eq!(target_report["Phases"]["VersionFidelity"]["Status"], "FAILED", "{payload}");
    assert_eq!(
        target_report["Phases"]["Cleanup"]["Status"], "OK",
        "NoSuchUpload after an ambiguous complete means the multipart artifact is gone: {payload}"
    );
    let requests = target.requests();
    let completed_key = requests
        .iter()
        .find(|request| {
            request.operation == FakeTargetOperation::CompleteMultipartUpload
                && request.fault == Some(FakeTargetFault::DisconnectAfterResponse)
        })
        .and_then(|request| request.key.as_deref())
        .expect("the scripted complete response disconnect must be observed");
    assert!(
        requests
            .iter()
            .any(|request| request.operation == FakeTargetOperation::AbortMultipartUpload),
        "the ambiguous complete must still attempt abort: {requests:?}"
    );
    assert_eq!(target.active_multipart_upload_count(), 0);
    assert!(
        target.stored_versions(target_bucket, completed_key).is_empty(),
        "outer cleanup must remove the object committed before the response disconnect"
    );

    target.clear_faults();
    target.take_requests();
    target.inject(FakeTargetOperation::UploadPart, FakeTargetFault::Status(StatusCode::FORBIDDEN), 16);
    target.inject(
        FakeTargetOperation::AbortMultipartUpload,
        FakeTargetFault::Status(StatusCode::SERVICE_UNAVAILABLE),
        16,
    );

    let response = run_replication_check(&source_env, source_bucket).await?;
    assert_eq!(response.status(), StatusCode::OK);
    let payload: serde_json::Value = response.json().await?;
    let target_report = &payload["Targets"][0];
    assert_eq!(target_report["Status"], "FAILED", "{payload}");
    assert_eq!(target_report["Phases"]["VersionFidelity"]["Status"], "FAILED", "{payload}");
    assert_eq!(
        target_report["Phases"]["Cleanup"]["Status"], "FAILED",
        "an unremoved multipart probe must be reported as a cleanup failure: {payload}"
    );
    assert_eq!(
        target_report["Error"], "s3:ReplicateObject permissions missing for replication user",
        "the primary multipart error must remain the target error: {payload}"
    );
    assert_eq!(
        target_report["Phases"]["VersionFidelity"]["Error"], "s3:ReplicateObject permissions missing for replication user",
        "{payload}"
    );
    assert_eq!(
        target_report["Phases"]["Cleanup"]["Error"], "failed to abort multipart replication probe",
        "{payload}"
    );
    assert!(
        target.requests().iter().any(|request| {
            request.operation == FakeTargetOperation::AbortMultipartUpload
                && request.fault == Some(FakeTargetFault::Status(StatusCode::SERVICE_UNAVAILABLE))
        }),
        "the abort failure must be observed"
    );
    assert_eq!(
        target.active_multipart_upload_count(),
        1,
        "the report must match the retained multipart state"
    );

    target.shutdown().await;
    Ok(())
}

/// P1-19 (backlog#1675): the supported replication contract is targets that
/// adopt the source version id (RustFS/MinIO semantics). A target that mints
/// its own version ids silently breaks every version-addressed operation that
/// follows — version deletes and heal re-drives never match, diverging the
/// two sides. replication-check must surface this explicitly: a
/// VersionFidelity phase that compares the probe PUT's response version id
/// against the sent source version id and fails with
/// BucketRemoteTargetVersionMismatch — while still cleaning up the probe
/// object via the version id the target actually assigned.
#[tokio::test]
async fn test_replication_check_flags_version_minting_target() -> TestResult {
    init_logging();

    let target = FakeS3Target::start().await?;
    let target_bucket = "version-fidelity-dst";
    target.create_bucket(target_bucket);
    target.assign_own_version_ids(true);
    // Wasabi shape: the probe version the VersionDelete phase removed answers
    // NoSuchVersion to cleanup's second DELETE, which must count as clean.
    target.reject_unknown_version_deletes(true);

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    source_env.start_rustfs_server_with_env(vec![], &env_vars).await?;

    let source_bucket = "version-fidelity-src";
    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;

    let target_arn = set_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    let response = run_replication_check(&source_env, source_bucket).await?;
    assert_eq!(response.status(), StatusCode::OK);
    let payload: serde_json::Value = response.json().await?;

    assert_eq!(
        payload["Status"], "FAILED",
        "a version-minting target must fail the replication check: {payload}"
    );
    let target_report = &payload["Targets"][0];
    assert_eq!(target_report["Status"], "FAILED", "target must be FAILED: {payload}");
    let fidelity = &target_report["Phases"]["VersionFidelity"];
    assert_eq!(fidelity["Status"], "FAILED", "VersionFidelity phase must fail: {payload}");
    assert_eq!(
        fidelity["Code"], "BucketRemoteTargetVersionMismatch",
        "the failure must carry a machine-readable code: {payload}"
    );
    // The probe PUT itself succeeded (fidelity is judged from its response).
    // Marker creation uses a fresh source ID. Purge and cleanup use
    // the version IDs the target returned.
    assert_eq!(target_report["Phases"]["Put"]["Status"], "OK", "{payload}");
    assert_eq!(target_report["Phases"]["DeleteMarker"]["Status"], "OK", "{payload}");
    assert_eq!(target_report["Phases"]["VersionDelete"]["Status"], "OK", "{payload}");
    assert_eq!(target_report["Phases"]["Cleanup"]["Status"], "OK", "{payload}");

    // The probe PUT must carry the source version as `?versionId=` — the
    // exact shape live replication uses (P0-5), and the only shape MinIO
    // consumes. The journal records the query value.
    let probe_put = target
        .requests()
        .into_iter()
        .find(|record| record.operation == FakeTargetOperation::PutObject)
        .ok_or("the probe PUT never reached the fake target")?;
    let probe_query_version = probe_put
        .version_id
        .as_deref()
        .ok_or("the probe PUT must carry a versionId query")?;
    assert!(
        uuid::Uuid::parse_str(probe_query_version).is_ok(),
        "the probe versionId query must be the source uuid, got {probe_query_version}"
    );

    let marker = target
        .requests()
        .into_iter()
        .find(|request| request.operation == FakeTargetOperation::DeleteObject && request.version_id.is_none())
        .ok_or("expected marker creation without a versionId query")?;
    let marker_id = marker
        .source_version_id
        .as_deref()
        .ok_or("marker source version ID missing")?;
    assert!(!uuid::Uuid::parse_str(marker_id)?.is_nil());
    assert_ne!(marker_id, probe_query_version);
    let purge = target
        .requests()
        .into_iter()
        .find(|request| {
            request.operation == FakeTargetOperation::DeleteObject
                && request.source_version_id.is_some()
                && request.version_id.is_some()
        })
        .ok_or("expected version-addressed probe purge")?;
    assert_ne!(purge.version_id.as_deref(), Some(marker_id));

    // No probe residue: cleanup must address the version id the target
    // actually assigned, not the source id (which never matched anything).
    let probe_key = probe_put.key.ok_or("probe PUT journal record has no key")?;
    assert!(
        target.stored_versions(target_bucket, &probe_key).is_empty(),
        "the probe object must be cleaned up on the mismatching target"
    );

    Ok(())
}

// --- P1-21 (backlog#1675): delayed delete-marker purge failure handling ---
//
// The fixtures below wire a versioned source bucket to a FakeS3Target with the
// default replication shape: DeleteMarkerReplication=Enabled and
// DeleteReplication omitted. With version-delete replication unconfigured,
// purging the source marker version emits no replication event, and the data
// scanner cannot see a source version that is gone — the delayed purge watcher
// spawned by the marker replication is the ONLY channel that can remove the
// replicated marker from the target.

const DELAYED_PURGE_KEY: &str = "doc.txt";

fn delayed_purge_process_env() -> Vec<(&'static str, &'static str)> {
    let mut env = replication_fast_env();
    env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    env
}

async fn start_delayed_purge_fixture(
    source_bucket: &str,
    target_bucket: &str,
) -> Result<(FakeS3Target, RustFSTestEnvironment, Client), Box<dyn Error + Send + Sync>> {
    let target = FakeS3Target::start().await?;
    target.create_bucket(target_bucket);

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    source_env
        .start_rustfs_server_with_env(vec![], &delayed_purge_process_env())
        .await?;

    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;

    let target_arn = set_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    Ok((target, source_env, source_client))
}

/// PUT an object, stack a delete marker on it, and wait until the fake target
/// stores the marker replica. Returns the source marker version id — the fake
/// target mirrors it because delete replication forwards
/// `x-*-source-version-id`.
///
/// Timing budget for callers: the delayed purge watcher only observes the
/// source for ~4s after the marker replication completes, so the source-side
/// marker-version DELETE must be issued promptly after this returns (the
/// 100ms journal poll below keeps the detection latency small).
async fn replicate_delete_marker(
    target: &FakeS3Target,
    target_bucket: &str,
    source_client: &Client,
    source_bucket: &str,
) -> Result<String, Box<dyn Error + Send + Sync>> {
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(DELAYED_PURGE_KEY)
        .body(ByteStream::from_static(b"delayed purge payload"))
        .send()
        .await?;

    let delete = source_client
        .delete_object()
        .bucket(source_bucket)
        .key(DELAYED_PURGE_KEY)
        .send()
        .await?;
    assert_eq!(delete.delete_marker(), Some(true), "unversioned DELETE must create a marker");
    let marker_version = delete
        .version_id()
        .ok_or("source DELETE omitted the marker version ID")?
        .to_string();

    // Wait for ANY delete marker: a target that mints its own version ids
    // does not mirror the source one.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let replicated = target
            .stored_versions(target_bucket, DELAYED_PURGE_KEY)
            .iter()
            .any(|(_, delete_marker)| *delete_marker);
        if replicated {
            return Ok(marker_version);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(
                format!("fake target never stored the replicated delete marker; journal: {:?}", target.requests()).into(),
            );
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// Journal records of purge attempts: target DELETE calls addressing the marker
/// version explicitly. The marker-creation replica DELETE carries no
/// `versionId` query, so the version id is an exact discriminator.
fn delayed_purge_attempts(target: &FakeS3Target, marker_version: &str) -> Vec<RequestRecord> {
    target
        .requests()
        .into_iter()
        .filter(|record| {
            record.operation == FakeTargetOperation::DeleteObject
                && record.key.as_deref() == Some(DELAYED_PURGE_KEY)
                && record.version_id.as_deref() == Some(marker_version)
        })
        .collect()
}

async fn wait_for_target_marker_purged(
    target: &FakeS3Target,
    target_bucket: &str,
    max_wait: Duration,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let deadline = tokio::time::Instant::now() + max_wait;
    loop {
        let marker_present = target
            .stored_versions(target_bucket, DELAYED_PURGE_KEY)
            .iter()
            .any(|(_, delete_marker)| *delete_marker);
        if !marker_present {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "target delete marker was never purged; target state: {:?}",
                target.stored_versions(target_bucket, DELAYED_PURGE_KEY)
            )
            .into());
        }
        sleep(Duration::from_millis(200)).await;
    }
}

/// P1-21: the delayed purge's single target DELETE currently swallows failures
/// (`let _ =`), so one transient target error strands the replicated marker on
/// the target forever. Contract under test: a failed purge attempt is retried
/// within the watch window and converges once the fault clears.
#[tokio::test]
async fn test_delayed_delete_marker_purge_retries_after_transient_target_failure() -> TestResult {
    init_logging();
    let source_bucket = "delayed-purge-retry-src";
    let target_bucket = "delayed-purge-retry-dst";
    let (target, _source_env, source_client) = start_delayed_purge_fixture(source_bucket, target_bucket).await?;

    let marker_version = replicate_delete_marker(&target, target_bucket, &source_client, source_bucket).await?;

    // Four scripted failures. Fault budget accounting (each journal record
    // consumes one fault, including the SDK's own per-request retries):
    // deleting the marker version fans out over the version-purge replication
    // channel (initial attempt + its fast in-memory MRF retries) plus the
    // delayed purge watcher's single pre-fix attempt — three target DELETE calls
    // in total today, empirically (see the exhaustion test's journal). Four
    // faults outlast all of them, so only a delayed-purge retry in a later
    // watch round can converge. If the SDK retry configuration ever changes,
    // re-derive this budget from a fresh journal capture.
    target.inject(
        FakeTargetOperation::DeleteObject,
        FakeTargetFault::Status(StatusCode::SERVICE_UNAVAILABLE),
        4,
    );

    // Purge the marker at the source. The watcher spawned when the marker
    // replication completed moments ago observes the source marker vanish
    // within its watch window and drives the target purge.
    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(DELAYED_PURGE_KEY)
        .version_id(&marker_version)
        .send()
        .await?;

    // Tight window on purpose: a fixed delayed purge retries on 1s rounds and
    // converges within ~5s, while any straggling backoff retry from the other
    // channels would land later and must not be what turns this test green.
    wait_for_target_marker_purged(&target, target_bucket, Duration::from_secs(15)).await?;

    let attempts = delayed_purge_attempts(&target, &marker_version);
    assert!(
        attempts.len() >= 2,
        "expected the faulted purge attempt plus at least one retry, got: {attempts:?}"
    );
    assert!(
        attempts.iter().any(|record| record.fault.is_none()),
        "expected a clean purge attempt after the fault script drained, got: {attempts:?}"
    );

    target.shutdown().await;
    Ok(())
}

/// P1-21 review follow-up: the watcher must purge the version the TARGET
/// assigned to the replicated marker, not one derived from the source uuid.
/// A target that mints its own version ids answers a source-derived purge
/// with an idempotent 204, which used to look like success and strand the
/// real marker on the target forever.
#[tokio::test]
async fn test_delayed_delete_marker_purge_uses_target_assigned_version() -> TestResult {
    init_logging();
    let source_bucket = "delayed-purge-mint-src";
    let target_bucket = "delayed-purge-mint-dst";
    let (target, _source_env, source_client) = start_delayed_purge_fixture(source_bucket, target_bucket).await?;
    // The target ignores the forwarded source-version-id header and mints its
    // own ids for both the object and the replicated delete marker.
    target.assign_own_version_ids(true);

    let marker_version = replicate_delete_marker(&target, target_bucket, &source_client, source_bucket).await?;

    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(DELAYED_PURGE_KEY)
        .version_id(&marker_version)
        .send()
        .await?;

    // The replicated marker carries a target-minted version id, so nothing
    // but the recorded mapping can address it.
    wait_for_target_marker_purged(&target, target_bucket, Duration::from_secs(25)).await?;

    target.shutdown().await;
    Ok(())
}

/// While a target is slow to answer a replicated delete, the source must still take writes to that
/// key. If it kept the key locked, two sites that purge different versions of one key would each wait
/// for the key of the other one, until a client gets a 503.
#[tokio::test]
async fn test_unanswered_replica_delete_leaves_the_source_key_writable() -> TestResult {
    init_logging();
    const KEY: &str = "contended";
    for (case, target_assigns_ids) in [("adopts", false), ("mints", true)] {
        let (source_bucket, target_bucket) = (format!("held-delete-{case}-src"), format!("held-delete-{case}-dst"));
        let (target, source_env, source_client) = start_delayed_purge_fixture(&source_bucket, &target_bucket).await?;
        let target_arn = wait_for_remote_target_arn(&source_env, &source_bucket).await?;
        put_bucket_replication_with_delete_statuses(&source_env, &source_bucket, &target_arn, "Enabled", Some("Enabled")).await?;
        target.assign_own_version_ids(target_assigns_ids);
        let stored = || target.stored_versions(&target_bucket, KEY);

        let mut versions = Vec::new();
        for body in ["one", "two", "three"] {
            let put = source_client
                .put_object()
                .bucket(&source_bucket)
                .key(KEY)
                .body(ByteStream::from_static(body.as_bytes()))
                .send()
                .await?;
            versions.push(put.version_id().ok_or("source PUT omitted the version ID")?.to_string());
            wait_until(Duration::from_secs(30), || stored().len() == versions.len())
                .await
                .map_err(|_| format!("{case}: the target holds {:?}, expected {} versions", stored(), versions.len()))?;
        }

        let mut gate = target.hold_delete_object(&target_bucket, KEY);
        let purge = |version: String| {
            source_client
                .delete_object()
                .bucket(&source_bucket)
                .key(KEY)
                .version_id(version)
                .send()
        };
        purge(versions[0].clone()).await?;
        tokio::time::timeout(Duration::from_secs(30), gate.wait_until_entered()).await??;

        // If the key were locked, the lock wait would end with a 503 while the target is still held. A
        // retry could succeed once the delete to the target has timed out.
        let no_retry = aws_sdk_s3::Config::builder().retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled());
        source_client
            .delete_object()
            .bucket(&source_bucket)
            .key(KEY)
            .version_id(&versions[1])
            .customize()
            .config_override(no_retry)
            .send()
            .await
            .map_err(|error| format!("{case}: a purge of another version waited for the target: {error:?}"))?;
        drop(gate);

        wait_until(Duration::from_secs(60), || stored().len() == 1)
            .await
            .map_err(|_| format!("{case}: the target still holds {:?}", stored()))?;
        let body = target.stored_object(&target_bucket, KEY).map(|(body, _)| body);
        assert_eq!(
            body.as_deref(),
            Some(b"three".as_slice()),
            "{case}: the wrong version is left on the target"
        );
        purge(versions[2].clone()).await?;
        wait_until_bucket_is_empty(&source_client, &source_bucket).await?;
        target.shutdown().await;
    }
    Ok(())
}

/// A proxy in front of a site: its URL, the number of requests, and whether it lets them through.
type GatedProxy = (String, Arc<AtomicU64>, watch::Sender<bool>);

/// Two sites that replicate `bucket` to each other and to `away`.
async fn start_gated_pair(
    bucket: &str,
    away: Option<&FakeS3Target>,
    proxy_tasks: &mut JoinSet<()>,
) -> Result<(Vec<RustFSTestEnvironment>, Vec<GatedProxy>), Box<dyn Error + Send + Sync>> {
    let (mut sites, mut proxies) = (Vec::new(), Vec::new());
    for _ in 0..2 {
        let mut site = RustFSTestEnvironment::new().await?;
        site.start_rustfs_server_without_cleanup_with_env(&delayed_purge_process_env())
            .await?;
        site.create_s3_client().create_bucket().bucket(bucket).send().await?;
        enable_bucket_versioning(&site, bucket).await?;
        proxies.push(start_replication_counting_proxy(&site.url, proxy_tasks).await?);
        sites.push(site);
    }
    for (site, peer) in [(0, 1), (1, 0)] {
        let peer_address = proxies[peer].0.trim_start_matches("http://").to_owned();
        let mut targets = vec![(peer_address, sites[peer].access_key.as_str(), sites[peer].secret_key.as_str())];
        targets.extend(away.map(|away| (away.address(), FAKE_ACCESS_KEY, FAKE_SECRET_KEY)));
        let mut arns = Vec::new();
        for (endpoint, access_key, secret_key) in &targets {
            let options = ReplicationTargetOptions {
                endpoint,
                access_key,
                secret_key,
                target_bucket: bucket,
                secure: false,
                skip_tls_verify: false,
                ca_cert_pem: None,
            };
            arns.push(set_replication_target_with_options(&sites[site], bucket, options).await?);
        }
        // A site replicates the purge of a version that it has from the other one only by this rule.
        let rules: String = arns
            .iter()
            .enumerate()
            .map(|(priority, arn)| {
                format!(
                    "<Rule><ID>{priority}</ID><Priority>{priority}</Priority><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication><DeleteReplication><Status>Enabled</Status></DeleteReplication><SourceSelectionCriteria><ReplicaModifications><Status>Enabled</Status></ReplicaModifications></SourceSelectionCriteria><Destination><Bucket>{arn}</Bucket></Destination></Rule>"
                )
            })
            .collect();
        let response = signed_request(
            http::Method::PUT,
            &format!("{}/{bucket}?replication", sites[site].url),
            &sites[site].access_key,
            &sites[site].secret_key,
            Some(format!("<ReplicationConfiguration><Role></Role>{rules}</ReplicationConfiguration>").into_bytes()),
            Some("application/xml"),
        )
        .await?;
        assert_eq!(response.status(), StatusCode::OK, "{}", response.text().await.unwrap_or_default());
    }
    Ok((sites, proxies))
}

/// A folder key has only one version, which every write replaces. The folder is deleted, and written
/// again before the other site has heard of the deletion.
#[tokio::test]
async fn test_folder_written_again_outlives_the_purge_of_the_deleted_one() -> TestResult {
    init_logging();
    const BUCKET: &str = "folder-written-again";
    let mut proxy_tasks = JoinSet::new();
    let (sites, proxies) = start_gated_pair(BUCKET, None, &mut proxy_tasks).await?;
    let clients = [sites[0].create_s3_client(), sites[1].create_s3_client()];
    let put = |site: usize, key: &str, body: &'static str| {
        let body = ByteStream::from_static(body.as_bytes());
        clients[site].put_object().bucket(BUCKET).key(key).body(body).send()
    };
    for (writer, key, deleted_again) in [
        (0, "same-site/", false),
        (1, "other-site/", false),
        (0, "deleted-again/", true),
    ] {
        put(0, key, "old").await?;
        wait_for_replicated_object(&clients[1], BUCKET, key, "old").await?;

        let before = proxies[1].1.load(Ordering::Relaxed);
        for (_, _, gate) in &proxies {
            gate.send_replace(false);
        }
        clients[0].delete_object().bucket(BUCKET).key(key).send().await?;
        wait_until(Duration::from_secs(30), || proxies[1].1.load(Ordering::Relaxed) > before)
            .await
            .map_err(|_| format!("{key}: the purge was not sent"))?;
        put(writer, key, "new").await?;
        if deleted_again {
            clients[0].delete_object().bucket(BUCKET).key(key).send().await?;
        }
        for (_, _, gate) in &proxies {
            gate.send_replace(true);
        }

        let mut shown_since = None;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
        let expected = (!deleted_again).then_some(b"new".as_slice());
        // Once both sites agree, nothing may be left on its way that changes it.
        while shown_since.is_none_or(|since: tokio::time::Instant| since.elapsed() < Duration::from_secs(4)) {
            let mut shown = Vec::new();
            for client in &clients {
                shown.push(match client.get_object().bucket(BUCKET).key(key).send().await {
                    Ok(found) => Some(found.body.collect().await?.to_vec()),
                    Err(_) => None,
                });
            }
            if shown.iter().all(|body| body.as_deref() == expected) {
                shown_since.get_or_insert_with(tokio::time::Instant::now);
            } else {
                assert!(shown_since.is_none(), "{key}: changed again: {shown:?}");
                assert!(tokio::time::Instant::now() < deadline, "{key}: {shown:?}");
            }
            sleep(Duration::from_millis(200)).await;
        }
    }
    for key in ["same-site/", "other-site/"] {
        clients[0].delete_object().bucket(BUCKET).key(key).send().await?;
    }
    for client in &clients {
        wait_until_bucket_is_empty(client, BUCKET).await?;
    }
    Ok(())
}

/// Two sites purge the same version while a third one refuses, and their purges cross on the way.
/// Each site removes the version for the other one, so both have to remember on their own what the
/// third site is still owed.
#[tokio::test]
async fn test_version_purged_on_two_sites_leaves_a_third_that_was_away() -> TestResult {
    init_logging();
    const BUCKET: &str = "purged-on-two-sites";
    const KEY: &str = "purged-twice";
    let away = FakeS3Target::start().await?;
    away.create_bucket(BUCKET);
    let mut proxy_tasks = JoinSet::new();
    let (sites, proxies) = start_gated_pair(BUCKET, Some(&away), &mut proxy_tasks).await?;
    let clients = [sites[0].create_s3_client(), sites[1].create_s3_client()];

    // The version comes from the first site. The object of the second one shows it that the first keeps
    // version ids; otherwise it would look for the version there instead of purging it.
    let mut versions = Vec::new();
    for (writer, reader, key) in [(1, 0, "learned"), (0, 1, KEY)] {
        let put = clients[writer]
            .put_object()
            .bucket(BUCKET)
            .key(key)
            .body(ByteStream::from_static(b"purged twice"))
            .send()
            .await?;
        versions.push(put.version_id().ok_or("PUT omitted the version ID")?.to_string());
        wait_for_replicated_object(&clients[reader], BUCKET, key, "purged twice").await?;
        wait_until(Duration::from_secs(30), || away.has_object(BUCKET, key)).await?;
    }
    let version = versions.pop().ok_or("no version was written")?;

    away.inject(FakeTargetOperation::DeleteObject, FakeTargetFault::Status(StatusCode::FORBIDDEN), 4_000);
    let requests = |site: usize| proxies[site].1.load(Ordering::Relaxed);
    let before = [requests(0), requests(1)];
    for (_, _, gate) in &proxies {
        gate.send_replace(false);
    }
    for client in &clients {
        client
            .delete_object()
            .bucket(BUCKET)
            .key(KEY)
            .version_id(&version)
            .send()
            .await?;
    }
    // Both sites are done with the third one, and each has a purge for the other one on the way.
    let refused = || away.count_requests(FakeTargetOperation::DeleteObject, KEY);
    wait_until(Duration::from_secs(30), || {
        refused() >= 2 && (0..2).all(|site| requests(site) > before[site])
    })
    .await
    .map_err(|_| format!("the purges of the two sites did not cross: {} {} {}", refused(), requests(0), requests(1)))?;
    assert!(away.has_object(BUCKET, KEY), "the third site was meant to refuse");
    // A site that still owes the purge names the version in its answer: it had it, and gives it up. An
    // answer without a version makes the other site ask once more.
    let gone = uuid::Uuid::new_v4().to_string();
    for (version, named) in [(&version, Some(version.as_str())), (&gone, None)] {
        let answer = clients[0]
            .delete_object()
            .bucket(BUCKET)
            .key(KEY)
            .version_id(version)
            .customize()
            .mutate_request(|request| {
                let headers = request.headers_mut();
                headers.insert("x-amz-bucket-replication-status", "REPLICA");
                headers.insert("x-rustfs-source-replication-request", "true");
            })
            .send()
            .await?;
        assert_eq!(answer.version_id(), named);
    }
    away.clear_faults();
    for (_, _, gate) in &proxies {
        gate.send_replace(true);
    }

    wait_until(Duration::from_secs(60), || away.stored_versions(BUCKET, KEY).is_empty())
        .await
        .map_err(|_| "nobody told the third site about the purge")?;
    let learned = versions.pop().ok_or("no version was written")?;
    clients[1]
        .delete_object()
        .bucket(BUCKET)
        .key("learned")
        .version_id(learned)
        .send()
        .await?;
    for client in &clients {
        wait_until_bucket_is_empty(client, BUCKET).await?;
    }
    away.shutdown().await;
    Ok(())
}

/// Listings leave out a version whose purge a target still has to confirm, but the bucket cannot be
/// deleted before it is gone.
async fn wait_until_bucket_is_empty(client: &Client, bucket: &str) -> TestResult {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while let Err(error) = client.delete_bucket().bucket(bucket).send().await {
        if error.code() != Some("BucketNotEmpty") || tokio::time::Instant::now() >= deadline {
            return Err(format!("{bucket} cannot be deleted: {error:?}").into());
        }
        sleep(Duration::from_millis(200)).await;
    }
    Ok(())
}

async fn wait_until(limit: Duration, done: impl Fn() -> bool) -> Result<(), tokio::time::error::Elapsed> {
    tokio::time::timeout(limit, async {
        while !done() {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
}

async fn wait_for_purge_journal(env: &RustFSTestEnvironment, bucket: &str, pending: Option<&str>) -> TestResult {
    let path = format!("/rustfs/admin/v3/replication/mrf?bucket={bucket}");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let body = crate::common::admin_ok(env, http::Method::GET, &path, None).await?;
        let entries = body
            .lines()
            .map(serde_json::from_str::<serde_json::Value>)
            .collect::<Result<Vec<_>, _>>()?;
        let observed = match pending {
            Some(version) => entries
                .iter()
                .any(|entry| entry["object"] == DELAYED_PURGE_KEY && entry["versionId"] == version),
            None => entries.is_empty(),
        };
        if observed {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("expected purge journal version {pending:?}, found {} entries", entries.len()).into());
        }
        sleep(Duration::from_millis(200)).await;
    }
}

/// P1-21: when every watch-window purge attempt fails, the purge intent must
/// survive as a durable MRF entry and replay on the next startup; once the
/// replayed purge succeeds, the entry must be acknowledged instead of being
/// retained as Missed forever.
#[tokio::test]
async fn test_delayed_delete_marker_purge_exhaustion_persists_to_mrf_and_replays_on_restart() -> TestResult {
    init_logging();
    let source_bucket = "delayed-purge-mrf-src";
    let target_bucket = "delayed-purge-mrf-dst";
    let (target, mut source_env, source_client) = start_delayed_purge_fixture(source_bucket, target_bucket).await?;

    let marker_version = replicate_delete_marker(&target, target_bucket, &source_client, source_bucket).await?;

    // Outlast the whole watch window: every in-process purge attempt fails.
    target.inject(
        FakeTargetOperation::DeleteObject,
        FakeTargetFault::Status(StatusCode::SERVICE_UNAVAILABLE),
        64,
    );

    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(DELAYED_PURGE_KEY)
        .version_id(&marker_version)
        .send()
        .await?;

    // Let the watch window drain before restarting. The wall-clock length is
    // not 5x1s: every faulted attempt embeds the SDK's own per-request 503
    // retries (a few seconds each), so instead of a fixed sleep, wait until
    // the faulted attempts stop arriving (the watcher exhausted its rounds and
    // handed off the purge intent), then observe the actual durable entry.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut last_seen = delayed_purge_attempts(&target, &marker_version).len();
    let mut quiet_since = tokio::time::Instant::now();
    loop {
        sleep(Duration::from_millis(500)).await;
        let seen = delayed_purge_attempts(&target, &marker_version).len();
        if seen != last_seen {
            last_seen = seen;
            quiet_since = tokio::time::Instant::now();
        }
        if last_seen > 0 && quiet_since.elapsed() >= Duration::from_secs(5) {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("purge attempts never quiesced (saw {last_seen}); journal: {:?}", target.requests()).into());
        }
    }
    wait_for_purge_journal(&source_env, source_bucket, Some(&marker_version)).await?;

    let marker_survives_faults = target
        .stored_versions(target_bucket, DELAYED_PURGE_KEY)
        .iter()
        .any(|(_, delete_marker)| *delete_marker);
    assert!(marker_survives_faults, "scripted faults must have blocked every in-process purge attempt");

    source_env.stop_server();
    target.clear_faults();
    // Keep the response in flight after the target has already removed the marker.
    target.inject(FakeTargetOperation::DeleteObject, FakeTargetFault::Stall(Duration::from_secs(1)), 1);
    let attempts_before_restart = delayed_purge_attempts(&target, &marker_version).len();

    // Startup MRF replay must re-drive the purge and clean the target.
    source_env
        .restart_server_preserving_data(vec![], &delayed_purge_process_env())
        .await?;
    wait_for_target_marker_purged(&target, target_bucket, Duration::from_secs(30)).await?;
    let attempts_after_replay = delayed_purge_attempts(&target, &marker_version).len();
    assert!(
        attempts_after_replay > attempts_before_restart,
        "the restart replay must have issued the purge DELETE"
    );

    // The target can remove the marker before the source has persisted its acknowledgement.
    wait_for_purge_journal(&source_env, source_bucket, None).await?;
    source_env
        .restart_server_preserving_data(vec![], &delayed_purge_process_env())
        .await?;
    sleep(Duration::from_secs(5)).await;
    assert_eq!(
        delayed_purge_attempts(&target, &marker_version).len(),
        attempts_after_replay,
        "acknowledged purge-intent MRF entries must not replay again"
    );

    target.shutdown().await;

    Ok(())
}

// --- P1-20 (backlog#1675): scanner existing-object compensation matrix ---
//
// Every case below inverts the order used by the rest of this file: objects
// are written FIRST and the replication rule arrives afterwards, so the only
// channel that can move the pre-existing objects is the data scanner's
// existing-object resync pass. Negative cells ("never compensated") are
// contracts and are asserted over multiple scanner cycles, always next to a
// replicated control key that proves the scanner and the live path are
// running — an absent key on a dead scanner proves nothing.

/// Envs + buckets only: versioning, the remote target, and the rule variant
/// are wired by each test (the null-version case must PUT before the source
/// bucket becomes versioned). The source runs with FAST_SCANNER_ENV so
/// existing keys are rescanned within seconds instead of 16 dir cycles.
async fn build_scanner_compensation_pair(
    source_bucket: &str,
    target_bucket: &str,
) -> Result<(RustFSTestEnvironment, RustFSTestEnvironment), Box<dyn Error + Send + Sync>> {
    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut source_process_env = replication_fast_env();
    source_process_env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_process_env.extend_from_slice(FAST_SCANNER_ENV);
    source_env.start_rustfs_server_with_env(vec![], &source_process_env).await?;

    let mut target_env = RustFSTestEnvironment::new_with_management().await?;
    target_env.start_rustfs_server_without_cleanup(vec![]).await?;

    source_env
        .create_s3_client()
        .create_bucket()
        .bucket(source_bucket)
        .send()
        .await?;
    target_env
        .create_s3_client()
        .create_bucket()
        .bucket(target_bucket)
        .send()
        .await?;

    Ok((source_env, target_env))
}

/// P1-20: objects that already exist when a rule with
/// ExistingObjectReplication=Enabled arrives are compensated by the scanner's
/// existing-object resync pass, whatever wrote them — plain PUT, CopyObject,
/// or Snowball auto-extract. That includes a null-version object written
/// before the bucket became versioned (rustfs/rustfs#8747): it is compensated
/// like any other existing object and lands as the target's null version.
#[tokio::test]
async fn test_scanner_compensates_existing_objects_across_write_paths() -> TestResult {
    init_logging();
    let source_bucket = "scanner-comp-src";
    let target_bucket = "scanner-comp-dst";
    let (source_env, target_env) = build_scanner_compensation_pair(source_bucket, target_bucket).await?;
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    // Null-version cell: PUT before versioning; the object keeps the null
    // version forever.
    let null_key = "pre-versioning-null.txt";
    let null_payload = "null version payload";
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(null_key)
        .body(ByteStream::from_static(null_payload.as_bytes()))
        .send()
        .await?;

    // Multipart null-version cell: a one-part upload already carries a
    // multipart ETag, so its replica travels the target's multipart path,
    // whose completion must keep the null version too.
    let multipart_null_key = "pre-versioning-null-multipart.txt";
    let multipart_null_payload = "multipart null version payload";
    let upload = source_client
        .create_multipart_upload()
        .bucket(source_bucket)
        .key(multipart_null_key)
        .send()
        .await?;
    let upload_id = upload.upload_id().ok_or("multipart upload id missing")?;
    let part = source_client
        .upload_part()
        .bucket(source_bucket)
        .key(multipart_null_key)
        .upload_id(upload_id)
        .part_number(1)
        .body(ByteStream::from_static(multipart_null_payload.as_bytes()))
        .send()
        .await?;
    source_client
        .complete_multipart_upload()
        .bucket(source_bucket)
        .key(multipart_null_key)
        .upload_id(upload_id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .parts(
                    CompletedPart::builder()
                        .part_number(1)
                        .set_e_tag(part.e_tag().map(str::to_string))
                        .build(),
                )
                .build(),
        )
        .send()
        .await?;

    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    // Pre-existing objects from three write paths, all before any replication
    // config exists (their replication status stays Empty).
    let plain_key = "existing-plain.txt";
    let plain_payload = "existing plain payload";
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(plain_key)
        .body(ByteStream::from_static(plain_payload.as_bytes()))
        .send()
        .await?;

    let copy_key = "existing-copy.txt";
    source_client
        .copy_object()
        .bucket(source_bucket)
        .key(copy_key)
        .copy_source(format!("{source_bucket}/{plain_key}"))
        .send()
        .await?;

    let member_key = "snowball/existing-member.txt";
    let member_payload: &[u8] = b"existing snowball member payload";
    let mut builder = tokio_tar::Builder::new(std::io::Cursor::new(Vec::new()));
    let mut header = tokio_tar::Header::new_gnu();
    header.set_size(member_payload.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    builder
        .append_data(&mut header, member_key, std::io::Cursor::new(member_payload))
        .await?;
    let archive = builder.into_inner().await?.into_inner();
    source_client
        .put_object()
        .bucket(source_bucket)
        .key("existing-members.tar")
        .metadata("Snowball-Auto-Extract", "true")
        .body(ByteStream::from(archive))
        .send()
        .await?;
    // The extracted member must exist locally before the rule arrives, or it
    // would replicate through the live path instead of the scanner.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if source_client
            .head_object()
            .bucket(source_bucket)
            .key(member_key)
            .send()
            .await
            .is_ok()
        {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            return Err("snowball member was never extracted on the source".into());
        }
        sleep(Duration::from_millis(200)).await;
    }

    // Only now wire the remote target and the Enabled rule.
    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    // Control key written after the rule replicates through the live path.
    let control_key = "control-live.txt";
    let control_payload = "control live payload";
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(control_key)
        .body(ByteStream::from_static(control_payload.as_bytes()))
        .send()
        .await?;
    wait_for_replicated_object(&target_client, target_bucket, control_key, control_payload).await?;

    // Scanner compensation for each pre-existing write path.
    wait_for_replicated_object(&target_client, target_bucket, plain_key, plain_payload).await?;
    wait_for_replicated_object(&target_client, target_bucket, copy_key, plain_payload).await?;
    wait_for_replicated_object(&target_client, target_bucket, member_key, std::str::from_utf8(member_payload)?).await?;

    // The null versions converge too, and keep their identity whichever path
    // carried them: each replica is the target's null version, not a freshly
    // minted one.
    for (key, payload) in [(null_key, null_payload), (multipart_null_key, multipart_null_payload)] {
        wait_for_replicated_object(&target_client, target_bucket, key, payload).await?;
        let null_replica = target_client
            .get_object()
            .bucket(target_bucket)
            .key(key)
            .version_id("null")
            .send()
            .await?;
        assert_eq!(null_replica.version_id(), Some("null"), "{key} must replicate as the null version");
        let null_replica_body = null_replica.body.collect().await?.into_bytes();
        assert_eq!(null_replica_body.as_ref(), payload.as_bytes());
    }

    Ok(())
}

/// P1-20: ExistingObjectReplication=Disabled is a contract, not a delay — the
/// scanner must NEVER compensate objects that predate the rule, while objects
/// written after the rule replicate normally (the setting only gates the
/// existing-object resync path).
#[tokio::test]
async fn test_scanner_never_compensates_when_existing_object_replication_disabled() -> TestResult {
    init_logging();
    let source_bucket = "scanner-disabled-src";
    let target_bucket = "scanner-disabled-dst";
    let (source_env, mut target_env) = build_scanner_compensation_pair(source_bucket, target_bucket).await?;
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();

    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;

    let existing_key = "existing-disabled.txt";
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(existing_key)
        .body(ByteStream::from_static(b"existing disabled payload"))
        .send()
        .await?;

    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication_with_statuses(&source_env, source_bucket, &target_arn, "Enabled", None, "Disabled").await?;

    // The live path is unaffected by the Disabled existing-object setting.
    let control_key = "control-live.txt";
    let control_payload = "control live payload";
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(control_key)
        .body(ByteStream::from_static(control_payload.as_bytes()))
        .send()
        .await?;
    wait_for_replicated_object(&target_client, target_bucket, control_key, control_payload).await?;

    // Scanner-only witness. A live-path control key alone would let this test
    // pass while the existing-object scanner is disabled or wedged, so make
    // the scanner itself observable: an object whose replication FAILED while
    // the target was down can only be re-driven by the data scanner's
    // replication heal pass (see FAST_SCANNER_ENV), and that pass is NOT
    // gated by ExistingObjectReplication. The witness lives in the same
    // bucket and prefix as the pre-existing key, so a heal pass that reached
    // it necessarily walked the pre-existing key in the same scan.
    let witness_key = "scanner-witness.txt";
    let witness_payload = "scanner witness payload";
    target_env.stop_server();
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(witness_key)
        .body(ByteStream::from_static(witness_payload.as_bytes()))
        .send()
        .await?;
    wait_for_source_replication_status(&source_client, source_bucket, witness_key, "FAILED", false).await?;
    target_env.restart_server_preserving_data(vec![], &[]).await?;
    let target_client = target_env.create_s3_client();
    wait_for_replicated_object(&target_client, target_bucket, witness_key, witness_payload).await?;

    // The scanner demonstrably swept this bucket; the pre-existing key must
    // still be absent, and stay absent over further cycles.
    assert_replication_key_absent(&target_client, target_bucket, existing_key, Duration::from_secs(6)).await?;

    Ok(())
}

/// Shared setup for the P1-5 read-proxy scenarios (backlog#1675): a RustFS
/// source with an enabled replication rule pointing at the fake target, and
/// an object seeded DIRECTLY on the target — it exists remotely but not
/// locally, exactly the active-active replication-lag window the read proxy
/// serves.
async fn start_read_proxy_lab(
    source_bucket: &str,
    target_bucket: &str,
    version_delete_status: Option<&str>,
) -> Result<(FakeS3Target, RustFSTestEnvironment, Client, Client), Box<dyn Error + Send + Sync>> {
    let (target, ca_cert_pem) = FakeS3Target::start_https().await?;
    target.create_bucket(target_bucket);
    target.assign_own_version_ids(true);

    let mut source_env = new_https_replication_env().await?;
    let mut process_env = replication_fast_env();
    process_env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    process_env.extend_from_slice(&[
        ("NO_PROXY", "127.0.0.1,localhost"),
        ("HTTP_PROXY", ""),
        ("HTTPS_PROXY", ""),
        ("RUST_LOG", "error"),
    ]);
    source_env.start_rustfs_server_with_env(vec![], &process_env).await?;

    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    let target_arn = set_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket,
            secure: true,
            skip_tls_verify: false,
            ca_cert_pem: Some(&ca_cert_pem),
        },
    )
    .await?;
    put_bucket_replication_with_delete_statuses(&source_env, source_bucket, &target_arn, "Enabled", version_delete_status)
        .await?;

    let target_config = build_test_s3_config(target.endpoint(), FAKE_ACCESS_KEY, FAKE_SECRET_KEY, None, "read-proxy-e2e");
    let target_client = Client::from_conf(
        target_config
            .to_builder()
            .http_client(crate::common::trusted_https_client(ca_cert_pem.into_bytes())?)
            .build(),
    );

    Ok((target, source_env, source_client, target_client))
}

/// P1-5 (backlog#1675): during the active-active replication lag window a
/// GET/HEAD for an object the local site does not have yet is proxied to the
/// replication target. Pins the wire contract: the anti-loop
/// `source-proxy-request` marker is sent, the replication worker's
/// `source-replication-check` SSE-C exemption is NEVER sent, client SSE-C
/// headers are forwarded verbatim, and an inbound request that was itself
/// proxied is answered locally (404) without touching the target.
#[tokio::test]
async fn test_get_and_head_proxy_unreplicated_object_to_replication_target() -> TestResult {
    init_logging();

    let source_bucket = "proxy-read-src";
    let target_bucket = "proxy-read-dst";
    let (target, source_env, source_client, target_client) = start_read_proxy_lab(source_bucket, target_bucket, None).await?;

    let payload = b"proxy payload".to_vec();
    target_client
        .put_object()
        .bucket(target_bucket)
        .key("proxy-only")
        .body(ByteStream::from(payload.clone()))
        .send()
        .await?;
    target.take_requests();

    // a. GET of the locally-missing object is served through the proxy.
    let got = source_client
        .get_object()
        .bucket(source_bucket)
        .key("proxy-only")
        .send()
        .await
        .map_err(|err| format!("proxied GET failed: {}", err.into_service_error()))?;
    assert_eq!(got.content_length, Some(payload.len() as i64));
    let body = got.body.collect().await?.into_bytes();
    assert_eq!(body.as_ref(), payload.as_slice(), "proxied GET must stream the target's body");

    let get_record = target
        .requests()
        .into_iter()
        .find(|record| record.operation == FakeTargetOperation::GetObject && record.key.as_deref() == Some("proxy-only"))
        .ok_or("fake target never received the proxied GET")?;
    assert_eq!(
        get_record.proxy_headers.source_proxy_request.as_deref(),
        Some("true"),
        "proxied GET must carry the anti-loop source-proxy-request marker"
    );
    assert!(
        get_record.proxy_headers.replication_check.is_none(),
        "proxied GET must never carry the replication worker's source-replication-check exemption"
    );
    assert!(
        get_record.proxy_headers.ssec_algorithm.is_none() && !get_record.proxy_headers.ssec_key_present,
        "no client SSE-C headers were sent, so none may be forwarded"
    );

    // a2. Client SSE-C headers travel verbatim to the target (the target owns
    // the real SSE-C decryption; the plaintext fake simply ignores them).
    target.take_requests();
    let ssec_key = "01234567890123456789012345678901";
    let ssec_key_b64 = BASE64_STANDARD.encode_to_string(ssec_key);
    let ssec_key_md5 = sse_customer_key_md5_base64(ssec_key);
    let _ = source_client
        .get_object()
        .bucket(source_bucket)
        .key("proxy-only")
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&ssec_key_b64)
        .sse_customer_key_md5(&ssec_key_md5)
        .send()
        .await
        .map_err(|err| format!("proxied SSE-C GET failed: {}", err.into_service_error()))?;
    let ssec_record = target
        .requests()
        .into_iter()
        .find(|record| record.operation == FakeTargetOperation::GetObject && record.key.as_deref() == Some("proxy-only"))
        .ok_or("fake target never received the proxied SSE-C GET")?;
    assert_eq!(ssec_record.proxy_headers.ssec_algorithm.as_deref(), Some("AES256"));
    assert!(ssec_record.proxy_headers.ssec_key_present, "SSE-C key header must be forwarded verbatim");
    assert_eq!(ssec_record.proxy_headers.ssec_key_md5.as_deref(), Some(ssec_key_md5.as_str()));
    assert!(ssec_record.proxy_headers.replication_check.is_none());

    // b. HEAD of the locally-missing object is served through the proxy.
    target.take_requests();
    let head = source_client
        .head_object()
        .bucket(source_bucket)
        .key("proxy-only")
        .send()
        .await
        .map_err(|err| format!("proxied HEAD failed: {}", err.into_service_error()))?;
    assert_eq!(head.content_length, Some(payload.len() as i64));
    let head_record = target
        .requests()
        .into_iter()
        .find(|record| record.operation == FakeTargetOperation::HeadObject && record.key.as_deref() == Some("proxy-only"))
        .ok_or("fake target never received the proxied HEAD")?;
    assert_eq!(head_record.proxy_headers.source_proxy_request.as_deref(), Some("true"));
    assert!(head_record.proxy_headers.replication_check.is_none());

    // c. Anti-loop: an inbound request that already carries the proxy marker
    // is answered locally with 404 and never forwarded to the target.
    target.take_requests();
    let err = source_client
        .get_object()
        .bucket(source_bucket)
        .key("proxy-only")
        .customize()
        .mutate_request(|req| {
            req.headers_mut().insert("x-minio-source-proxy-request", "true");
        })
        .send()
        .await
        .expect_err("anti-loop GET must fail locally instead of proxying");
    let service_err = err.into_service_error();
    assert!(service_err.is_no_such_key(), "anti-loop GET must 404, got: {service_err}");
    assert!(
        !target
            .requests()
            .iter()
            .any(|record| record.operation == FakeTargetOperation::GetObject),
        "anti-loop GET must not reach the replication target; journal: {:?}",
        target.requests()
    );

    // c2. MinIO ProxyHeaderSet parity: the header's mere PRESENCE disables
    // proxying — "false" is exactly what a peer's replication worker sends on
    // its convergence HEADs, and proxying that miss back would fake
    // convergence.
    target.take_requests();
    let err = source_client
        .get_object()
        .bucket(source_bucket)
        .key("proxy-only")
        .customize()
        .mutate_request(|req| {
            req.headers_mut().insert("x-minio-source-proxy-request", "false");
        })
        .send()
        .await
        .expect_err("proxy-header-set GET must fail locally instead of proxying");
    let service_err = err.into_service_error();
    assert!(service_err.is_no_such_key(), "proxy-header-set GET must 404, got: {service_err}");
    assert!(
        !target
            .requests()
            .iter()
            .any(|record| record.operation == FakeTargetOperation::GetObject),
        "proxy-header-set GET must not reach the replication target; journal: {:?}",
        target.requests()
    );

    // d. The replication worker's own convergence HEAD against the target
    // must carry `source-proxy-request: false` (never proxied back) and the
    // replication-check exemption. Trigger real replication and inspect the
    // fake journal.
    target.take_requests();
    source_client
        .put_object()
        .bucket(source_bucket)
        .key("worker-replicated")
        .body(ByteStream::from_static(b"worker payload"))
        .send()
        .await?;
    wait_for_target_request_version_id(&target, FakeTargetOperation::PutObject, "worker-replicated").await?;
    let worker_head = target
        .requests()
        .into_iter()
        .find(|record| record.operation == FakeTargetOperation::HeadObject && record.key.as_deref() == Some("worker-replicated"))
        .ok_or_else(|| format!("replication worker never HEAD-ed the target; journal: {:?}", target.requests()))?;
    assert_eq!(
        worker_head.proxy_headers.source_proxy_request.as_deref(),
        Some("false"),
        "worker convergence HEAD must send source-proxy-request: false so the target answers locally"
    );
    assert_eq!(
        worker_head.proxy_headers.replication_check.as_deref(),
        Some("true"),
        "worker convergence HEAD keeps the replication-check exemption"
    );

    drop(source_env);
    target.shutdown().await;
    Ok(())
}

const READ_PROXY_OLD_BODY: &str = "original replica body";

async fn seed_read_proxy_stale_version(
    target: &FakeS3Target,
    source: &Client,
    replica: &Client,
    source_bucket: &str,
    target_bucket: &str,
    key: &str,
) -> Result<String, Box<dyn Error + Send + Sync>> {
    target.assign_own_version_ids(false);
    let put = source
        .put_object()
        .bucket(source_bucket)
        .key(key)
        .body(ByteStream::from_static(READ_PROXY_OLD_BODY.as_bytes()))
        .send()
        .await?;
    wait_for_replicated_object(replica, target_bucket, key, READ_PROXY_OLD_BODY).await?;
    // Keep the target responsive to proxy reads while its delete cannot converge.
    target.inject_for_key(
        FakeTargetOperation::DeleteObject,
        key,
        FakeTargetFault::Status(StatusCode::FORBIDDEN),
        100,
    );
    put.version_id.ok_or_else(|| "source PUT left no version identity".into())
}

#[tokio::test]
async fn test_replication_proxy_keeps_local_delete_marker() -> TestResult {
    init_logging();
    let source_bucket = "proxy-marker-src";
    let target_bucket = "proxy-marker-dst";
    let (target, _source_env, source, replica) = start_read_proxy_lab(source_bucket, target_bucket, None).await?;
    let old_version = seed_read_proxy_stale_version(&target, &source, &replica, source_bucket, target_bucket, "marker").await?;
    let marker = source.delete_object().bucket(source_bucket).key("marker").send().await?;
    let marker_id = marker.version_id().ok_or("source DELETE left no marker identity")?;

    let current = source.get_object().bucket(source_bucket).key("marker").send().await;
    let current = current.expect_err("GET must honor the source marker even with a live target copy");
    assert_eq!(current.as_service_error().and_then(|error| error.code()), Some("NoSuchKey"));
    let response = current.raw_response().ok_or("missing GET marker response")?;
    assert_eq!(response.headers().get("x-amz-delete-marker"), Some("true"));
    assert_eq!(response.headers().get("x-amz-version-id"), Some(marker_id));
    for (selector, status) in [(None, 404), (Some(marker_id), 405)] {
        let head = source
            .head_object()
            .bucket(source_bucket)
            .key("marker")
            .set_version_id(selector.map(str::to_owned))
            .send()
            .await
            .expect_err("HEAD must honor the source marker");
        let response = head.raw_response().ok_or("missing HEAD marker response")?;
        assert_eq!(response.status().as_u16(), status);
        assert_eq!(response.headers().get("x-amz-delete-marker"), Some("true"));
        assert_eq!(response.headers().get("x-amz-version-id"), Some(marker_id));
        if selector.is_some() {
            assert!(response.headers().get("last-modified").is_some());
        }
    }

    let replacement_tags = aws_sdk_s3::types::Tagging::builder()
        .tag_set(aws_sdk_s3::types::Tag::builder().key("team").value("unexpected").build()?)
        .build()?;
    for (selector, expected) in [(None, "NoSuchKey"), (Some(marker_id), "MethodNotAllowed")] {
        let version = selector.map(str::to_owned);
        let get = source
            .get_object_tagging()
            .bucket(source_bucket)
            .key("marker")
            .set_version_id(version.clone())
            .send()
            .await
            .expect_err("a local marker must block a tag read");
        let put = source
            .put_object_tagging()
            .bucket(source_bucket)
            .key("marker")
            .set_version_id(version.clone())
            .tagging(replacement_tags.clone())
            .send()
            .await
            .expect_err("a local marker must block a tag update");
        let delete = source
            .delete_object_tagging()
            .bucket(source_bucket)
            .key("marker")
            .set_version_id(version)
            .send()
            .await
            .expect_err("a local marker must block a tag deletion");
        assert_eq!(get.as_service_error().and_then(|error| error.code()), Some(expected));
        assert_eq!(put.as_service_error().and_then(|error| error.code()), Some(expected));
        assert_eq!(delete.as_service_error().and_then(|error| error.code()), Some(expected));
    }
    assert!(target.requests().iter().all(|request| {
        request.key.as_deref() != Some("marker") || request.proxy_headers.source_proxy_request.as_deref() != Some("true")
    }));
    let historical = source
        .get_object()
        .bucket(source_bucket)
        .key("marker")
        .version_id(old_version)
        .send()
        .await?;
    assert_eq!(historical.body.collect().await?.into_bytes().as_ref(), READ_PROXY_OLD_BODY.as_bytes());
    wait_for_replicated_object(&replica, target_bucket, "marker", READ_PROXY_OLD_BODY).await?;
    Ok(())
}

#[tokio::test]
async fn test_replication_proxy_does_not_read_or_tag_a_purged_version() -> TestResult {
    init_logging();
    let source_bucket = "proxy-purged-src";
    let target_bucket = "proxy-purged-dst";
    let (target, _source_env, source, replica) = start_read_proxy_lab(source_bucket, target_bucket, Some("Enabled")).await?;
    let purged_version = seed_read_proxy_stale_version(&target, &source, &replica, source_bucket, target_bucket, "purge").await?;
    let purged_version = purged_version.as_str();
    // The fake target only persists tags through its tagging operation.
    // Set a known tag on exactly the retained replica version before purging.
    let original_tag = aws_sdk_s3::types::Tag::builder().key("team").value("storage").build()?;
    replica
        .put_object_tagging()
        .bucket(target_bucket)
        .key("purge")
        .version_id(purged_version)
        .tagging(aws_sdk_s3::types::Tagging::builder().tag_set(original_tag.clone()).build()?)
        .send()
        .await?;
    let original_tags = replica
        .get_object_tagging()
        .bucket(target_bucket)
        .key("purge")
        .version_id(purged_version)
        .send()
        .await?;
    assert_eq!(original_tags.tag_set(), &[original_tag]);
    source
        .put_object()
        .bucket(source_bucket)
        .key("purge")
        .body(ByteStream::from_static(b"keep the newer source version"))
        .send()
        .await?;
    source
        .delete_object()
        .bucket(source_bucket)
        .key("purge")
        .version_id(purged_version)
        .send()
        .await?;

    let get = source
        .get_object()
        .bucket(source_bucket)
        .key("purge")
        .version_id(purged_version)
        .send()
        .await;
    let conditional_get = source
        .get_object()
        .bucket(source_bucket)
        .key("purge")
        .version_id(purged_version)
        .if_match("*")
        .send()
        .await;
    let head = source
        .head_object()
        .bucket(source_bucket)
        .key("purge")
        .version_id(purged_version)
        .send()
        .await;
    let tags = source
        .get_object_tagging()
        .bucket(source_bucket)
        .key("purge")
        .version_id(purged_version)
        .send()
        .await;
    let tagging = aws_sdk_s3::types::Tagging::builder()
        .tag_set(aws_sdk_s3::types::Tag::builder().key("team").value("changed").build()?)
        .build()?;
    let put_tags = source
        .put_object_tagging()
        .bucket(source_bucket)
        .key("purge")
        .version_id(purged_version)
        .tagging(tagging)
        .send()
        .await;
    let delete_tags = source
        .delete_object_tagging()
        .bucket(source_bucket)
        .key("purge")
        .version_id(purged_version)
        .send()
        .await;

    // Verify the target is still stale and no source tagging mutation reached it.
    let replica_body = replica
        .get_object()
        .bucket(target_bucket)
        .key("purge")
        .version_id(purged_version)
        .send()
        .await?;
    assert_eq!(replica_body.body.collect().await?.into_bytes().as_ref(), READ_PROXY_OLD_BODY.as_bytes());
    let stale_tags = replica
        .get_object_tagging()
        .bucket(target_bucket)
        .key("purge")
        .version_id(purged_version)
        .send()
        .await?;
    assert_eq!(stale_tags.tag_set(), original_tags.tag_set());
    for (operation, result) in [("GET", get), ("conditional GET", conditional_get)] {
        let error = result.expect_err("purged GET must fail");
        let response = error.raw_response().ok_or("missing purged GET response")?;
        assert_eq!(response.status().as_u16(), 404, "{operation}");
        assert_eq!(
            error.as_service_error().and_then(|error| error.code()),
            Some("NoSuchVersion"),
            "{operation}"
        );
        assert!(response.headers().get("x-amz-delete-marker").is_none(), "{operation}");
        assert!(response.headers().get("x-amz-version-id").is_none(), "{operation}");
    }
    assert!(target.requests().iter().all(|request| {
        request.key.as_deref() != Some("purge") || request.proxy_headers.source_proxy_request.as_deref() != Some("true")
    }));
    for (operation, code) in [
        (
            "GetObjectTagging",
            tags.expect_err("purged tag read must fail")
                .into_service_error()
                .code()
                .map(str::to_owned),
        ),
        (
            "PutObjectTagging",
            put_tags
                .expect_err("purged tag write must fail")
                .into_service_error()
                .code()
                .map(str::to_owned),
        ),
        (
            "DeleteObjectTagging",
            delete_tags
                .expect_err("purged tag delete must fail")
                .into_service_error()
                .code()
                .map(str::to_owned),
        ),
    ] {
        assert_eq!(
            code.as_deref(),
            Some("NoSuchVersion"),
            "{operation} returned the wrong error for an accepted purge"
        );
    }
    let head = head.expect_err("purged HEAD must fail");
    let response = head.raw_response().ok_or("missing purged HEAD response")?;
    assert_eq!(response.status().as_u16(), 404);
    assert!(
        response.headers().get("x-amz-delete-marker").is_none(),
        "a purged data version is not a marker"
    );
    Ok(())
}

/// P1-5 (backlog#1675): GetObjectTagging for an object missing locally is
/// proxied to the replication target with the anti-loop marker, mirroring
/// MinIO `proxyGetTaggingToRepTarget`.
#[tokio::test]
async fn test_get_object_tagging_proxies_unreplicated_object_to_replication_target() -> TestResult {
    init_logging();

    let source_bucket = "proxy-tag-src";
    let target_bucket = "proxy-tag-dst";
    let (target, source_env, source_client, target_client) = start_read_proxy_lab(source_bucket, target_bucket, None).await?;

    let tagged = target_client
        .put_object()
        .bucket(target_bucket)
        .key("proxy-tagged")
        .body(ByteStream::from_static(b"tagged payload"))
        .send()
        .await?;
    let tagged_version = tagged.version_id().ok_or("versioned target PUT omitted its identity")?;
    target_client
        .put_object_tagging()
        .bucket(target_bucket)
        .key("proxy-tagged")
        .tagging(
            aws_sdk_s3::types::Tagging::builder()
                .tag_set(aws_sdk_s3::types::Tag::builder().key("team").value("storage").build()?)
                .build()?,
        )
        .send()
        .await?;
    target.take_requests();

    let tags = source_client
        .get_object_tagging()
        .bucket(source_bucket)
        .key("proxy-tagged")
        .send()
        .await
        .map_err(|err| format!("proxied GetObjectTagging failed: {}", err.into_service_error()))?;
    assert_eq!(tags.tag_set.len(), 1, "proxied tagging read must return the target's tags");
    assert_eq!(tags.tag_set[0].key.as_str(), "team");
    assert_eq!(tags.tag_set[0].value.as_str(), "storage");
    assert_eq!(
        tags.version_id(),
        Some(tagged_version),
        "proxy must preserve the resolved remote identity"
    );

    let record = target
        .requests()
        .into_iter()
        .find(|record| record.operation == FakeTargetOperation::GetObjectTagging && record.key.as_deref() == Some("proxy-tagged"))
        .ok_or("fake target never received the proxied GetObjectTagging")?;
    assert_eq!(
        record.proxy_headers.source_proxy_request.as_deref(),
        Some("true"),
        "proxied tagging read must carry the anti-loop marker"
    );
    assert!(record.proxy_headers.replication_check.is_none());

    let empty = target_client
        .put_object()
        .bucket(target_bucket)
        .key("proxy-tagged")
        .body(ByteStream::from_static(b"new version without tags"))
        .send()
        .await?;
    let empty_version = empty.version_id().ok_or("empty-tag version omitted its identity")?;
    for selector in [None, Some(empty_version), Some(tagged_version)] {
        let tags = source_client
            .get_object_tagging()
            .bucket(source_bucket)
            .key("proxy-tagged")
            .set_version_id(selector.map(str::to_owned))
            .send()
            .await?;
        let expected_version = selector.unwrap_or(empty_version);
        assert_eq!(tags.version_id(), Some(expected_version));
        if expected_version == tagged_version {
            assert_eq!(tags.tag_set().len(), 1);
            assert_eq!(tags.tag_set()[0].key(), "team");
            assert_eq!(tags.tag_set()[0].value(), "storage");
        } else {
            assert!(tags.tag_set().is_empty());
        }
    }

    drop(source_env);
    target.shutdown().await;
    Ok(())
}

// ---------------------------------------------------------------------------
// backlog#2363
// ---------------------------------------------------------------------------

/// Wait until the source reports a terminal replication status for `key`.
async fn wait_terminal_replication_status(
    client: &Client,
    bucket: &str,
    key: &str,
    ssec: bool,
    timeout: Duration,
) -> Result<String, Box<dyn Error + Send + Sync>> {
    let customer_key = BASE64_STANDARD.encode_to_string(REPL17_SSEC_KEY);
    let customer_key_md5 = sse_customer_key_md5_base64(REPL17_SSEC_KEY);
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let request = client.head_object().bucket(bucket).key(key);
        let head = if ssec {
            request
                .sse_customer_algorithm("AES256")
                .sse_customer_key(&customer_key)
                .sse_customer_key_md5(&customer_key_md5)
                .send()
                .await?
        } else {
            request.send().await?
        };
        let status = head.replication_status().map(|status| status.as_str().to_string());
        if matches!(status.as_deref(), Some("COMPLETED") | Some("FAILED")) {
            return Ok(status.unwrap_or_default());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("{bucket}/{key}: replication never reached a terminal status; last {status:?}").into());
        }
        sleep(Duration::from_millis(250)).await;
    }
}

/// backlog#2363: SSE-C ciphertext passthrough of objects the source stored
/// compressed. The replica on a RustFS target must decrypt to the original
/// bytes for a single PUT and for a multipart upload.
#[tokio::test]
async fn test_bucket_replication_sse_c_compressed_passthrough() -> TestResult {
    init_logging();
    const PART_SIZE: usize = 5 * 1024 * 1024;

    let mut source_env = new_https_replication_env().await?;
    let mut target_env = new_https_replication_env().await?;
    let mut source_process_env = replication_fast_env();
    source_process_env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    source_process_env.extend_from_slice(FAST_SCANNER_ENV);
    source_process_env.extend_from_slice(&[
        ("NO_PROXY", "127.0.0.1,localhost"),
        ("HTTP_PROXY", ""),
        ("HTTPS_PROXY", ""),
        ("RUSTFS_COMPRESSION_ENABLED", "true"),
        ("RUSTFS_COMPRESSION_MULTIPART_ENABLED", "true"),
    ]);
    source_env.start_rustfs_server_with_env(vec![], &source_process_env).await?;
    target_env
        .start_rustfs_server_without_cleanup_with_env(&[
            ("NO_PROXY", "127.0.0.1,localhost"),
            ("HTTP_PROXY", ""),
            ("HTTPS_PROXY", ""),
        ])
        .await?;

    let source_bucket = "ssec-compressed-src";
    let target_bucket = "ssec-compressed-dst";
    let source_client = source_env.create_s3_client();
    let target_client = target_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    target_client.create_bucket().bucket(target_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    enable_bucket_versioning(&target_env, target_bucket).await?;
    let target_arn = set_replication_target(&source_env, source_bucket, &target_env, target_bucket).await?;
    put_bucket_replication(&source_env, source_bucket, &target_arn).await?;

    let customer_key = BASE64_STANDARD.encode_to_string(REPL17_SSEC_KEY);
    let customer_key_md5 = sse_customer_key_md5_base64(REPL17_SSEC_KEY);
    let text = |len: usize, seed: u32| -> Vec<u8> {
        let mut out = Vec::with_capacity(len + 64);
        let mut line = 0u64;
        while out.len() < len {
            out.extend_from_slice(format!("ssec compressed passthrough seed={seed} line={line} lorem ipsum dolor\n").as_bytes());
            line += 1;
        }
        out.truncate(len);
        out
    };

    let single_key = "ssec-compressed-single.txt";
    let single_body = text(1024 * 1024 + 17, 1);
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(single_key)
        .content_type("text/plain")
        .body(ByteStream::from(single_body.clone()))
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;

    let multipart_key = "ssec-compressed-multipart.txt";
    let multipart_parts = [text(PART_SIZE, 2), text(1024 * 1024 + 4096, 3)];
    let multipart_body: Vec<u8> = multipart_parts.concat();
    let created = source_client
        .create_multipart_upload()
        .bucket(source_bucket)
        .key(multipart_key)
        .content_type("text/plain")
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;
    let upload_id = created.upload_id().ok_or("missing multipart upload id")?.to_string();
    let mut completed = Vec::new();
    for (index, part) in multipart_parts.iter().enumerate() {
        let part_number = i32::try_from(index + 1)?;
        let uploaded = source_client
            .upload_part()
            .bucket(source_bucket)
            .key(multipart_key)
            .upload_id(&upload_id)
            .part_number(part_number)
            .body(ByteStream::from(part.clone()))
            .sse_customer_algorithm("AES256")
            .sse_customer_key(&customer_key)
            .sse_customer_key_md5(&customer_key_md5)
            .send()
            .await?;
        completed.push(
            CompletedPart::builder()
                .part_number(part_number)
                .set_e_tag(uploaded.e_tag().map(str::to_string))
                .build(),
        );
    }
    source_client
        .complete_multipart_upload()
        .bucket(source_bucket)
        .key(multipart_key)
        .upload_id(&upload_id)
        .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(completed)).build())
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&customer_key)
        .sse_customer_key_md5(&customer_key_md5)
        .send()
        .await?;

    let mut failures = Vec::new();
    for (key, body) in [(single_key, &single_body), (multipart_key, &multipart_body)] {
        let status = wait_terminal_replication_status(&source_client, source_bucket, key, true, Duration::from_secs(120)).await?;
        if status != "COMPLETED" {
            failures.push(format!("{key}: source reports {status}"));
            continue;
        }
        let replica = target_client
            .get_object()
            .bucket(target_bucket)
            .key(key)
            .sse_customer_algorithm("AES256")
            .sse_customer_key(&customer_key)
            .sse_customer_key_md5(&customer_key_md5)
            .send()
            .await;
        match replica {
            Ok(replica) => {
                let content_length = replica.content_length();
                match replica.body.collect().await {
                    Ok(collected) => {
                        let bytes = collected.into_bytes();
                        if bytes.as_ref() != body.as_slice() {
                            failures.push(format!(
                                "{key}: replica bytes differ (content_length={content_length:?}, got {} bytes, want {})",
                                bytes.len(),
                                body.len()
                            ));
                        }
                    }
                    Err(err) => failures.push(format!("{key}: replica body read failed: {err}")),
                }
            }
            Err(err) => failures.push(format!("{key}: replica GET failed: {err}")),
        }
    }
    assert!(
        failures.is_empty(),
        "SSE-C compressed passthrough replicas must decrypt to the source bytes: {failures:?}"
    );
    Ok(())
}

async fn scanner_cycle(env: &RustFSTestEnvironment) -> Result<u64, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/scanner/status", env.admin_url());
    let response = signed_request(http::Method::GET, &url, &env.access_key, &env.secret_key, None, None).await?;
    let report: serde_json::Value = response.json().await?;
    report["metrics"]["current_cycle"]
        .as_u64()
        .ok_or_else(|| format!("scanner status has no current_cycle: {report}").into())
}

/// rustfs#10476: a version that failed to replicate to a target the bucket no
/// longer replicates to kept that target's FAILED in its per-target status, so
/// HEAD reported FAILED although the current target held the version, and the
/// scanner requeued the version against the current target on every cycle.
/// Once the old target is deleted and the version replicated to the current
/// one, the old target's status must be gone and the scanner must leave the
/// version alone; while a disabled rule still names the old target and the
/// target is defined, the rule is only paused and the status stays.
/// The delete marker that failed on the old target survives the same
/// writebacks: written back with no status it would be removed from the
/// source.
#[tokio::test]
async fn test_removed_target_failed_status_stops_pinning_the_version() -> TestResult {
    init_logging();

    let removed = FakeS3Target::start().await?;
    let removed_bucket = "removed-target-dst";
    removed.create_bucket(removed_bucket);
    removed.inject(FakeTargetOperation::PutObject, FakeTargetFault::Status(StatusCode::FORBIDDEN), 1_000);
    removed.inject(FakeTargetOperation::DeleteObject, FakeTargetFault::Status(StatusCode::FORBIDDEN), 1_000);
    let current = FakeS3Target::start().await?;
    let current_bucket = "current-target-dst";
    current.create_bucket(current_bucket);

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(FAST_SCANNER_ENV);
    env_vars.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    source_env.start_rustfs_server_with_env(vec![], &env_vars).await?;

    let source_bucket = "removed-target-src";
    let key = "pinned.bin";
    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;

    let target_options = |endpoint, target_bucket| ReplicationTargetOptions {
        endpoint,
        access_key: FAKE_ACCESS_KEY,
        secret_key: FAKE_SECRET_KEY,
        target_bucket,
        secure: false,
        skip_tls_verify: false,
        ca_cert_pem: None,
    };
    let removed_address = removed.address();
    let removed_arn =
        set_replication_target_with_options(&source_env, source_bucket, target_options(&removed_address, removed_bucket)).await?;
    put_bucket_replication(&source_env, source_bucket, &removed_arn).await?;
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(key)
        .body(ByteStream::from_static(b"pinned payload"))
        .send()
        .await?;
    wait_for_source_replication_status(&source_client, source_bucket, key, "FAILED", false).await?;
    let marker_key = "pinned-marker.bin";
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(marker_key)
        .body(ByteStream::from_static(b"marked payload"))
        .send()
        .await?;
    wait_for_source_replication_status(&source_client, source_bucket, marker_key, "FAILED", false).await?;
    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(marker_key)
        .send()
        .await?;
    wait_for_source_delete_marker_replication_failed(&source_env, source_bucket, marker_key).await?;

    // Replicate to the current target only; a disabled rule still names the
    // old one, which does not stop its removal. The rule is paused, not
    // given up: until the old target is deleted, its FAILED must keep the
    // version unreplicated even after the current target holds it.
    let current_address = current.address();
    let current_arn =
        set_replication_target_with_options(&source_env, source_bucket, target_options(&current_address, current_bucket)).await?;
    assert_ne!(current_arn, removed_arn);
    put_bucket_replication_rules_with_status(
        &source_env,
        source_bucket,
        &[(current_arn.as_str(), "Enabled"), (removed_arn.as_str(), "Disabled")],
    )
    .await?;
    let wait = async {
        while current.stored_versions(current_bucket, key).is_empty() {
            sleep(Duration::from_millis(200)).await;
        }
        let settled = scanner_cycle(&source_env).await? + 2;
        while scanner_cycle(&source_env).await? < settled {
            sleep(Duration::from_millis(250)).await;
        }
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    };
    timeout(Duration::from_secs(60), wait)
        .await
        .map_err(|_| "the current target did not receive the version within 60 seconds")??;
    let head = source_client.head_object().bucket(source_bucket).key(key).send().await?;
    assert_eq!(
        head.replication_status().map(|status| status.as_str()),
        Some("FAILED"),
        "a target paused by a disabled rule keeps its status"
    );

    // Delete the old target outright.
    let response = delete_replication_target(&source_env, source_bucket, &removed_arn).await?;
    assert!(response.status().is_success(), "removing the old target failed: {}", response.status());

    // The scanner heals the FAILED version onto the current target, and the
    // removed target's status no longer decides what HEAD reports.
    wait_for_source_replication_status(&source_client, source_bucket, key, "COMPLETED", false).await?;
    assert_eq!(current.stored_versions(current_bucket, key).len(), 1);

    // Nothing is left to heal: further scanner cycles send the current target
    // no more requests for this version.
    let head_requests = current.count_requests(FakeTargetOperation::HeadObject, key);
    let put_requests = current.count_requests(FakeTargetOperation::PutObject, key);
    let start_cycle = scanner_cycle(&source_env).await?;
    let wait = async {
        while scanner_cycle(&source_env).await? < start_cycle + 3 {
            sleep(Duration::from_millis(250)).await;
        }
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    };
    timeout(Duration::from_secs(60), wait)
        .await
        .map_err(|_| "the scanner did not complete three cycles within 60 seconds")??;
    assert_eq!(current.count_requests(FakeTargetOperation::HeadObject, key), head_requests);
    assert_eq!(current.count_requests(FakeTargetOperation::PutObject, key), put_requests);
    let head = source_client.head_object().bucket(source_bucket).key(key).send().await?;
    assert_eq!(head.replication_status().map(|status| status.as_str()), Some("COMPLETED"));
    // The same scanner cycles healed the marker and dropped the removed
    // target's status from it. Written back with no status at all, it would
    // have been removed from the source.
    assert!(
        delete_marker_last_modified(&source_client, source_bucket, marker_key)
            .await?
            .is_some(),
        "the source delete marker must survive the writeback"
    );

    removed.shutdown().await;
    current.shutdown().await;
    Ok(())
}

/// Removing a target's rule gives the target up even while its definition is
/// kept: the version and the delete marker that failed on it must stop
/// reading as unreplicated once the current target holds them, and the
/// scanner must leave them alone. Before, only deleting the target itself
/// did that, so removing just the rule left HEAD at FAILED and one request
/// per version to the current target on every scanner cycle.
///
/// The dropped status is not brought back when a rule names the target
/// again. The version then reads for that target like one written while the
/// rule was absent, and existing-object replication copies it.
#[tokio::test]
async fn test_removed_rule_failed_status_stops_pinning_the_version() -> TestResult {
    init_logging();

    let source_bucket = "removed-rule-src";
    let key = "kept-target/pinned.bin";
    let marker_key = "kept-target/pinned-marker.bin";
    let fixture = replaced_target_fixture(source_bucket).await?;
    let source_client = &fixture.source_client;
    let source_env = &fixture.source_env;
    let old = &fixture.removed;
    let current = &fixture.current;

    old.inject_for_key(FakeTargetOperation::PutObject, key, FakeTargetFault::Status(StatusCode::FORBIDDEN), 1_000);
    old.inject_for_key(
        FakeTargetOperation::DeleteObject,
        marker_key,
        FakeTargetFault::Status(StatusCode::FORBIDDEN),
        1_000,
    );
    for object in [key, marker_key] {
        source_client
            .put_object()
            .bucket(source_bucket)
            .key(object)
            .body(ByteStream::from_static(b"pinned payload"))
            .send()
            .await?;
    }
    wait_for_source_replication_status(source_client, source_bucket, key, "FAILED", false).await?;
    wait_for_source_replication_status(source_client, source_bucket, marker_key, "COMPLETED", false).await?;
    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(marker_key)
        .send()
        .await?;
    wait_for_source_delete_marker_replication_failed(source_env, source_bucket, marker_key).await?;

    // The current target gets the only rule. The old target stays defined.
    let current_address = current.address();
    let current_arn = set_replication_target_with_options(
        source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &current_address,
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket: REPLACED_TARGET_CURRENT_BUCKET,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    let old_arn = fixture.removed_arn.as_str();
    assert_ne!(current_arn, old_arn);
    put_bucket_replication_target_rules(source_env, source_bucket, &[(current_arn.as_str(), "Enabled")], true).await?;

    wait_for_source_replication_status(source_client, source_bucket, key, "COMPLETED", false).await?;
    assert_eq!(current.stored_versions(REPLACED_TARGET_CURRENT_BUCKET, key).len(), 1);
    let settled = async {
        loop {
            let delivered = current
                .stored_versions(REPLACED_TARGET_CURRENT_BUCKET, marker_key)
                .iter()
                .any(|(_, delete_marker)| *delete_marker);
            if delivered && !source_delete_marker_unreplicated(source_env, source_bucket, marker_key).await? {
                return Ok::<_, Box<dyn Error + Send + Sync>>(());
            }
            sleep(Duration::from_millis(250)).await;
        }
    };
    timeout(Duration::from_secs(90), settled)
        .await
        .map_err(|_| "the delete marker still read as unreplicated 90 seconds after its target's rule was removed")??;
    assert!(
        delete_marker_last_modified(source_client, source_bucket, marker_key)
            .await?
            .is_some(),
        "the source delete marker must survive the writeback"
    );

    // Nothing is left to heal: further scanner cycles send neither target
    // another request for the version or the delete marker.
    let requests = || {
        [current, old].map(|target| {
            [key, marker_key].map(|object| {
                [
                    FakeTargetOperation::HeadObject,
                    FakeTargetOperation::PutObject,
                    FakeTargetOperation::DeleteObject,
                ]
                .map(|operation| target.count_requests(operation, object))
            })
        })
    };
    let scanner_cycles = async |cycles: u64| {
        let target = scanner_cycle(source_env).await? + cycles;
        let wait = async {
            while scanner_cycle(source_env).await? < target {
                sleep(Duration::from_millis(250)).await;
            }
            Ok::<_, Box<dyn Error + Send + Sync>>(())
        };
        timeout(Duration::from_secs(60), wait)
            .await
            .map_err(|_| "the scanner did not complete its cycles within 60 seconds")?
    };
    // A heal queued before the last writeback may still be in flight.
    scanner_cycles(2).await?;
    let settled_requests = requests();
    scanner_cycles(3).await?;
    assert_eq!(
        requests(),
        settled_requests,
        "requests per [current, old] target, [version, marker], [HEAD, PUT, DELETE] must not grow once settled"
    );

    // A rule names the old target again, which now accepts writes. The rule
    // replicates existing objects, so the version and the delete marker
    // reach it.
    old.clear_faults();
    put_bucket_replication_target_rules(
        source_env,
        source_bucket,
        &[(current_arn.as_str(), "Enabled"), (old_arn, "Enabled")],
        true,
    )
    .await?;
    let restored = async {
        loop {
            let marker_delivered = old
                .stored_versions(REPLACED_TARGET_REMOVED_BUCKET, marker_key)
                .iter()
                .any(|(_, delete_marker)| *delete_marker);
            if marker_delivered && !old.stored_versions(REPLACED_TARGET_REMOVED_BUCKET, key).is_empty() {
                return;
            }
            sleep(Duration::from_millis(250)).await;
        }
    };
    timeout(Duration::from_secs(60), restored).await.map_err(|_| {
        format!(
            "the restored rule did not copy the version and the delete marker to the old target within 60 seconds: version {:?}, marker {:?}",
            old.stored_versions(REPLACED_TARGET_REMOVED_BUCKET, key),
            old.stored_versions(REPLACED_TARGET_REMOVED_BUCKET, marker_key)
        )
    })?;
    wait_for_source_replication_status(source_client, source_bucket, key, "COMPLETED", false).await?;

    fixture.removed.shutdown().await;
    fixture.current.shutdown().await;
    Ok(())
}

/// The retry journal must give a target up with its rule too. A version that
/// failed because its target was unreachable is journaled for that target and
/// replayed for as long as the target keeps failing. The target still has a
/// client while its definition is kept, so a replay after the rule was removed
/// used to write the failure back: the version flipped to FAILED on every
/// replay until the next scanner cycle settled it again.
#[tokio::test]
async fn test_removed_rule_unreachable_target_is_not_retried_from_the_journal() -> TestResult {
    init_logging();

    let source_bucket = "removed-rule-offline-src";
    let key = "kept-target/unreachable.bin";
    let fixture = replaced_target_fixture(source_bucket).await?;
    let source_client = &fixture.source_client;
    let source_env = &fixture.source_env;
    let current = &fixture.current;
    let old_arn = fixture.removed_arn.clone();

    // The old target stops answering; its definition stays.
    fixture.removed.shutdown().await;
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(key)
        .body(ByteStream::from_static(b"unreachable payload"))
        .send()
        .await?;
    wait_for_source_replication_status(source_client, source_bucket, key, "FAILED", false).await?;

    let current_address = current.address();
    let current_arn = set_replication_target_with_options(
        source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &current_address,
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket: REPLACED_TARGET_CURRENT_BUCKET,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    assert_ne!(current_arn, old_arn);
    put_bucket_replication_target_rules(source_env, source_bucket, &[(current_arn.as_str(), "Enabled")], true).await?;
    wait_for_source_replication_status(source_client, source_bucket, key, "COMPLETED", false).await?;

    // Journal replays back off to 30 seconds between passes while an entry is
    // retained, so this window spans the passes that used to flip the status.
    let observed = tokio::time::Instant::now();
    while observed.elapsed() < Duration::from_secs(40) {
        let head = source_client.head_object().bucket(source_bucket).key(key).send().await?;
        assert_eq!(
            head.replication_status().map(|status| status.as_str()),
            Some("COMPLETED"),
            "a journal replay wrote the given-up target's failure back {:?} after the version settled",
            observed.elapsed()
        );
        sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(current.stored_versions(REPLACED_TARGET_CURRENT_BUCKET, key).len(), 1);

    fixture.current.shutdown().await;
    Ok(())
}

/// Whether the source still reports the delete marker of `key` as unreplicated.
async fn source_delete_marker_unreplicated(
    env: &RustFSTestEnvironment,
    bucket: &str,
    key: &str,
) -> Result<bool, Box<dyn Error + Send + Sync>> {
    let url = format!(
        "{}/rustfs/admin/v3/replication/diff?bucket={}&prefix={}",
        env.admin_url(),
        urlencoding::encode(bucket),
        urlencoding::encode(key)
    );
    let response = signed_request(http::Method::POST, &url, &env.access_key, &env.secret_key, None, None).await?;
    if response.status() != StatusCode::OK {
        return Err(format!("replication diff failed with status {}", response.status()).into());
    }
    let body = response.text().await?;
    for line in body.lines().filter(|line| !line.trim().is_empty()) {
        let entry: serde_json::Value = serde_json::from_str(line)?;
        if entry["object"].as_str() == Some(key) && entry["deletemarker"].as_bool() == Some(true) {
            return Ok(true);
        }
    }
    Ok(false)
}

struct ReplacedTargetFixture {
    source_env: RustFSTestEnvironment,
    source_client: Client,
    removed: FakeS3Target,
    removed_arn: String,
    current: FakeS3Target,
}

const REPLACED_TARGET_REMOVED_BUCKET: &str = "replaced-target-old-dst";
const REPLACED_TARGET_CURRENT_BUCKET: &str = "replaced-target-new-dst";

/// A versioned source bucket replicating deletes to one fake target, with a
/// second fake target started but not yet configured.
async fn replaced_target_fixture(source_bucket: &str) -> Result<ReplacedTargetFixture, Box<dyn Error + Send + Sync>> {
    let removed = FakeS3Target::start().await?;
    removed.create_bucket(REPLACED_TARGET_REMOVED_BUCKET);
    let current = FakeS3Target::start().await?;
    current.create_bucket(REPLACED_TARGET_CURRENT_BUCKET);

    let mut source_env = RustFSTestEnvironment::new_with_management().await?;
    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(FAST_SCANNER_ENV);
    env_vars.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    source_env.start_rustfs_server_with_env(vec![], &env_vars).await?;

    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(&source_env, source_bucket).await?;
    let removed_address = removed.address();
    let removed_arn = set_replication_target_with_options(
        &source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &removed_address,
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket: REPLACED_TARGET_REMOVED_BUCKET,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication_target_rules(&source_env, source_bucket, &[(removed_arn.as_str(), "Enabled")], true).await?;

    Ok(ReplacedTargetFixture {
        source_env,
        source_client,
        removed,
        removed_arn,
        current,
    })
}

/// Replace the fixture's first target with its second: the new target gets
/// the only rule, and the old target is deleted outright.
async fn replace_replication_target(
    fixture: &ReplacedTargetFixture,
    source_bucket: &str,
) -> Result<String, Box<dyn Error + Send + Sync>> {
    let current_address = fixture.current.address();
    let current_arn = set_replication_target_with_options(
        &fixture.source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &current_address,
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket: REPLACED_TARGET_CURRENT_BUCKET,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    assert_ne!(current_arn, fixture.removed_arn);
    put_bucket_replication_target_rules(&fixture.source_env, source_bucket, &[(current_arn.as_str(), "Enabled")], true).await?;
    let response = delete_replication_target(&fixture.source_env, source_bucket, &fixture.removed_arn).await?;
    assert!(response.status().is_success(), "removing the old target failed: {}", response.status());
    Ok(current_arn)
}

/// A delete marker that never reached its target must reach the target that
/// replaced it, and the removed target's FAILED must stop pinning the marker:
/// the only durable record of what a delete owes is its per-target status,
/// and the heal pass decides against the configuration as it is now.
#[tokio::test]
async fn test_delete_marker_owed_to_a_removed_target_reaches_its_replacement() -> TestResult {
    init_logging();

    let source_bucket = "replaced-target-marker-src";
    let key = "replaced/marker.bin";
    let fixture = replaced_target_fixture(source_bucket).await?;
    let source_client = &fixture.source_client;

    source_client
        .put_object()
        .bucket(source_bucket)
        .key(key)
        .body(ByteStream::from_static(b"marked payload"))
        .send()
        .await?;
    wait_for_source_replication_status(source_client, source_bucket, key, "COMPLETED", false).await?;
    fixture.removed.inject_for_key(
        FakeTargetOperation::DeleteObject,
        key,
        FakeTargetFault::Status(StatusCode::FORBIDDEN),
        4_000,
    );
    source_client.delete_object().bucket(source_bucket).key(key).send().await?;
    wait_for_source_delete_marker_replication_failed(&fixture.source_env, source_bucket, key).await?;

    replace_replication_target(&fixture, source_bucket).await?;

    let wait = async {
        loop {
            let delivered = fixture
                .current
                .stored_versions(REPLACED_TARGET_CURRENT_BUCKET, key)
                .iter()
                .any(|(_, delete_marker)| *delete_marker);
            if delivered && !source_delete_marker_unreplicated(&fixture.source_env, source_bucket, key).await? {
                return Ok::<_, Box<dyn Error + Send + Sync>>(());
            }
            sleep(Duration::from_millis(250)).await;
        }
    };
    timeout(Duration::from_secs(90), wait).await.map_err(|_| {
        format!(
            "the delete marker did not settle on the replacement target within 90 seconds: replacement holds {:?}",
            fixture.current.stored_versions(REPLACED_TARGET_CURRENT_BUCKET, key)
        )
    })??;
    assert!(
        delete_marker_last_modified(source_client, source_bucket, key)
            .await?
            .is_some(),
        "the source delete marker must survive being settled"
    );

    fixture.removed.shutdown().await;
    fixture.current.shutdown().await;
    Ok(())
}

/// A permanent version delete that never reached its target stays in the
/// source metadata as a hidden pending purge. Replacing that target must not
/// strand it: the purge is still owed to the removed target, which nothing can
/// confirm any more, so the heal pass has to name that target for the delete
/// worker to settle it. Deciding from the new configuration alone drove only
/// the replacement and left the bucket `BucketNotEmpty` forever.
///
/// The replacement never held the version, so the purge must not be sent to
/// it either: a target that assigns its own version ids would look the
/// version up by content and could remove an unrelated one.
#[tokio::test]
async fn test_version_purge_owed_to_a_removed_target_settles_beside_its_replacement() -> TestResult {
    init_logging();

    let source_bucket = "replaced-target-purge-src";
    let key = "replaced/purged.bin";
    let fixture = replaced_target_fixture(source_bucket).await?;
    let source_client = &fixture.source_client;

    let put = source_client
        .put_object()
        .bucket(source_bucket)
        .key(key)
        .body(ByteStream::from_static(b"purged payload"))
        .send()
        .await?;
    let source_version = put.version_id().ok_or("source PUT returned no version id")?.to_string();
    wait_for_source_replication_status(source_client, source_bucket, key, "COMPLETED", false).await?;
    let replica = fixture.removed.stored_versions(REPLACED_TARGET_REMOVED_BUCKET, key);
    assert_eq!(replica.len(), 1, "the old target must hold the replica: {replica:?}");

    fixture
        .removed
        .inject_for_key(FakeTargetOperation::DeleteObject, key, FakeTargetFault::ResponseStatus(503), 4_000);
    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(key)
        .version_id(&source_version)
        .send()
        .await?;
    let refused = async {
        while fixture.removed.count_requests(FakeTargetOperation::DeleteObject, key) == 0 {
            sleep(Duration::from_millis(200)).await;
        }
    };
    timeout(Duration::from_secs(60), refused)
        .await
        .map_err(|_| "the refused purge did not reach the old target within 60 seconds")?;
    let blocked = source_client.delete_bucket().bucket(source_bucket).send().await;
    assert!(
        blocked
            .as_ref()
            .err()
            .and_then(|err| err.as_service_error())
            .is_some_and(|err| err.code() == Some("BucketNotEmpty")),
        "the hidden pending purge must block DeleteBucket while its target is configured: {blocked:?}"
    );

    replace_replication_target(&fixture, source_bucket).await?;

    let settled = async {
        loop {
            match source_client.delete_bucket().bucket(source_bucket).send().await {
                Ok(_) => return Ok::<_, Box<dyn Error + Send + Sync>>(()),
                Err(err) if err.as_service_error().is_some_and(|err| err.code() == Some("BucketNotEmpty")) => {}
                Err(err) => return Err(err.into()),
            }
            sleep(Duration::from_millis(250)).await;
        }
    };
    timeout(Duration::from_secs(90), settled)
        .await
        .map_err(|_| "the purge owed to the removed target still blocked DeleteBucket after 90 seconds")??;
    assert_eq!(
        fixture.removed.stored_versions(REPLACED_TARGET_REMOVED_BUCKET, key),
        replica,
        "an abandoned purge must leave the replica on the former target"
    );
    assert_eq!(
        fixture.current.count_requests(FakeTargetOperation::DeleteObject, key),
        0,
        "a purge must not be sent to a target it was never admitted for"
    );

    fixture.removed.shutdown().await;
    fixture.current.shutdown().await;
    Ok(())
}

/// A delete marker that its first target keeps refusing must still reach a
/// target that is added afterwards, while the first target stays in the
/// configuration under a rule with `first_rule_status`.
///
/// The rule replicates version deletes too, which is what makes the delete
/// retry journal take the marker. The journal record names only the target the
/// delete was admitted for, so the target added later depends on the heal
/// pass, and the heal pass must not stand down for the whole marker because
/// the journal holds one of its targets.
async fn assert_held_delete_marker_reaches_a_later_target(source_bucket: &str, first_rule_status: &str) -> TestResult {
    init_logging();

    let key = "later/marker.bin";
    let fixture = replaced_target_fixture(source_bucket).await?;
    let source_env = &fixture.source_env;
    let source_client = &fixture.source_client;
    let (first, later) = (&fixture.removed, &fixture.current);
    let marker_count = |target: &FakeS3Target, bucket: &str| {
        target
            .stored_versions(bucket, key)
            .iter()
            .filter(|(_, delete_marker)| *delete_marker)
            .count()
    };

    source_client
        .put_object()
        .bucket(source_bucket)
        .key(key)
        .body(ByteStream::from_static(b"marked payload"))
        .send()
        .await?;
    wait_for_source_replication_status(source_client, source_bucket, key, "COMPLETED", false).await?;
    first.inject_for_key(
        FakeTargetOperation::DeleteObject,
        key,
        FakeTargetFault::Status(StatusCode::FORBIDDEN),
        4_000,
    );
    source_client.delete_object().bucket(source_bucket).key(key).send().await?;
    wait_for_source_delete_marker_replication_failed(source_env, source_bucket, key).await?;

    // The second target gets its own rule. The first keeps its rule and
    // keeps refusing the delete.
    let later_address = later.address();
    let later_arn = set_replication_target_with_options(
        source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &later_address,
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket: REPLACED_TARGET_CURRENT_BUCKET,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    let first_arn = fixture.removed_arn.as_str();
    assert_ne!(later_arn, first_arn);
    put_bucket_replication_target_rules(
        source_env,
        source_bucket,
        &[(first_arn, first_rule_status), (later_arn.as_str(), "Enabled")],
        true,
    )
    .await?;

    let delivered = async {
        while marker_count(later, REPLACED_TARGET_CURRENT_BUCKET) == 0 {
            sleep(Duration::from_millis(250)).await;
        }
    };
    timeout(Duration::from_secs(45), delivered).await.map_err(|_| {
        format!(
            "the delete marker did not reach the target added later within 45 seconds: it holds {:?}",
            later.stored_versions(REPLACED_TARGET_CURRENT_BUCKET, key)
        )
    })?;

    // The first target is still owed the marker and is still being retried.
    assert_eq!(marker_count(first, REPLACED_TARGET_REMOVED_BUCKET), 0);
    let refused = first.count_requests(FakeTargetOperation::DeleteObject, key);
    let retried = async {
        while first.count_requests(FakeTargetOperation::DeleteObject, key) == refused {
            sleep(Duration::from_millis(250)).await;
        }
    };
    timeout(Duration::from_secs(60), retried)
        .await
        .map_err(|_| "the first target was not retried after the second target received the marker")?;
    assert!(
        source_delete_marker_unreplicated(source_env, source_bucket, key).await?,
        "the marker must stay unreplicated while its first target refuses it"
    );

    // Once the first target accepts the delete, the marker settles on both.
    first.clear_faults();
    let settled = async {
        loop {
            if marker_count(first, REPLACED_TARGET_REMOVED_BUCKET) == 1
                && !source_delete_marker_unreplicated(source_env, source_bucket, key).await?
            {
                return Ok::<_, Box<dyn Error + Send + Sync>>(());
            }
            sleep(Duration::from_millis(250)).await;
        }
    };
    timeout(Duration::from_secs(90), settled)
        .await
        .map_err(|_| "the delete marker did not settle after its first target accepted it")??;
    assert_eq!(
        marker_count(later, REPLACED_TARGET_CURRENT_BUCKET),
        1,
        "the target added later must hold the marker exactly once"
    );
    assert!(
        delete_marker_last_modified(source_client, source_bucket, key)
            .await?
            .is_some(),
        "the source delete marker must survive being settled"
    );

    fixture.removed.shutdown().await;
    fixture.current.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_held_delete_marker_reaches_a_target_added_later() -> TestResult {
    assert_held_delete_marker_reaches_a_later_target("later-target-marker-src", "Enabled").await
}

#[tokio::test]
async fn test_held_delete_marker_reaches_a_target_added_while_its_first_is_paused() -> TestResult {
    assert_held_delete_marker_reaches_a_later_target("later-target-paused-src", "Disabled").await
}

/// The rule of a journaled target is removed and restored while the record
/// waits for another target that keeps refusing the marker. The writeback in
/// between drops the status of the first target, and the heal leaves every
/// target of the record to the journal, so the replay itself has to deliver
/// the marker once the rule is back, and to deliver it once.
#[tokio::test]
async fn test_held_delete_marker_reaches_a_journaled_target_whose_rule_is_restored() -> TestResult {
    init_logging();

    let source_bucket = "restored-rule-marker-src";
    let key = "restored/marker.bin";
    let fixture = replaced_target_fixture(source_bucket).await?;
    let source_env = &fixture.source_env;
    let source_client = &fixture.source_client;
    let (first, second) = (&fixture.removed, &fixture.current);
    let marker_count = |target: &FakeS3Target, bucket: &str| {
        target
            .stored_versions(bucket, key)
            .iter()
            .filter(|(_, delete_marker)| *delete_marker)
            .count()
    };
    let refused = |target: &FakeS3Target| target.count_requests(FakeTargetOperation::DeleteObject, key);

    let second_address = second.address();
    let second_arn = set_replication_target_with_options(
        source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &second_address,
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket: REPLACED_TARGET_CURRENT_BUCKET,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    let both = [(fixture.removed_arn.as_str(), "Enabled"), (second_arn.as_str(), "Enabled")];
    put_bucket_replication_target_rules(source_env, source_bucket, &both, true).await?;
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(key)
        .body(ByteStream::from_static(b"marked payload"))
        .send()
        .await?;
    wait_for_source_replication_status(source_client, source_bucket, key, "COMPLETED", false).await?;
    for target in [first, second] {
        target.inject_for_key(
            FakeTargetOperation::DeleteObject,
            key,
            FakeTargetFault::Status(StatusCode::FORBIDDEN),
            4_000,
        );
    }
    source_client.delete_object().bucket(source_bucket).key(key).send().await?;
    let wait_for_refusals = async |target: &FakeS3Target, more: usize, what: &str| {
        let enough = refused(target) + more;
        let reached = async {
            while refused(target) < enough {
                sleep(Duration::from_millis(100)).await;
            }
        };
        timeout(Duration::from_secs(90), reached)
            .await
            .map_err(|_| format!("{what}: {} refusals, expected {enough}", refused(target)))
    };
    let both_refused = async {
        while refused(first) == 0 || refused(second) == 0 {
            sleep(Duration::from_millis(100)).await;
        }
    };
    timeout(Duration::from_secs(60), both_refused)
        .await
        .map_err(|_| "the marker did not reach both targets")?;

    // Two more refusals by the second target: the replay behind the last one
    // started after the rule was gone, and it wrote its result back.
    put_bucket_replication_target_rules(source_env, source_bucket, &both[1..], true).await?;
    wait_for_refusals(second, 3, "the second target was not retried without the first rule").await?;
    first.clear_faults();
    let before = refused(first);
    wait_for_refusals(second, 1, "the second target was not retried").await?;
    assert_eq!(refused(first), before, "a target without a rule must not be sent the marker");

    put_bucket_replication_target_rules(source_env, source_bucket, &both, true).await?;
    let delivered = async {
        while marker_count(first, REPLACED_TARGET_REMOVED_BUCKET) == 0 {
            sleep(Duration::from_millis(100)).await;
        }
    };
    timeout(Duration::from_secs(90), delivered)
        .await
        .map_err(|_| "the marker did not reach the target whose rule was restored while the other one kept refusing it")?;
    wait_for_refusals(second, 2, "the second target was not retried after the first one completed").await?;
    assert_eq!(refused(first), before + 1, "the restored target must be sent the marker exactly once");
    assert_eq!(marker_count(second, REPLACED_TARGET_CURRENT_BUCKET), 0);

    second.clear_faults();
    let settled = async {
        while marker_count(second, REPLACED_TARGET_CURRENT_BUCKET) == 0
            || source_delete_marker_unreplicated(source_env, source_bucket, key).await?
        {
            sleep(Duration::from_millis(250)).await;
        }
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    };
    timeout(Duration::from_secs(90), settled)
        .await
        .map_err(|_| "the marker did not settle after both targets accepted it")??;
    assert_eq!(marker_count(first, REPLACED_TARGET_REMOVED_BUCKET), 1);

    fixture.removed.shutdown().await;
    fixture.current.shutdown().await;
    Ok(())
}
