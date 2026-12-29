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

//! Console realtime metrics API.
//!
//! This preserves the console's fixed `/admin/v3/realtime` contract while
//! keeping the response format explicitly NDJSON. It is not a Prometheus text
//! exposition endpoint.

pub(crate) mod cluster_scanner;

use crate::admin::auth::authorize_admin_envelope;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::storage_api::access::spawn_traced;
use crate::admin::storage_api::metrics::{CollectMetricsOpts, MetricType, collect_local_metrics};
use bytes::Bytes;
use futures::future::BoxFuture;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue, Uri};
use hyper::StatusCode;
use matchit::Params;
use rustfs_madmin::metrics::RealtimeMetrics;
use rustfs_madmin::utils::parse_duration;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Result, StdError, s3_error};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::time::Duration as StdDuration;
use tokio::select;
use tokio::sync::mpsc;
use tokio::time::interval;
use tracing::{debug, error, warn};

const DEFAULT_METRICS_SAMPLES: u64 = 1;
const MAX_METRICS_SAMPLES: u64 = 120;
const CONSOLE_METRICS_CONTENT_TYPE: &str = "application/x-ndjson";

#[derive(Debug, Serialize, Deserialize)]
struct MetricsParams {
    disks: String,
    hosts: String,
    #[serde(rename = "interval")]
    tick: String,
    n: u64,
    types: u32,
    #[serde(rename = "by-disk")]
    by_disk: String,
    #[serde(rename = "by-host")]
    by_host: String,
    #[serde(rename = "by-jobID")]
    by_job_id: String,
    #[serde(rename = "by-depID")]
    by_dep_id: String,
    #[serde(skip)]
    n_set: bool,
    scope: String,
    valid_cluster_count: bool,
}

impl Default for MetricsParams {
    fn default() -> Self {
        Self {
            disks: Default::default(),
            hosts: Default::default(),
            tick: Default::default(),
            n: DEFAULT_METRICS_SAMPLES,
            types: Default::default(),
            by_disk: Default::default(),
            by_host: Default::default(),
            by_job_id: Default::default(),
            by_dep_id: Default::default(),
            n_set: false,
            scope: String::new(),
            valid_cluster_count: true,
        }
    }
}

impl MetricsParams {
    fn is_single_cluster_scanner_sample(&self) -> bool {
        self.valid_cluster_count
            && self.types == 1
            && self.hosts.is_empty()
            && self.disks.is_empty()
            && self.by_job_id.is_empty()
            && self.by_dep_id.is_empty()
            && self.by_host != "true"
            && self.by_disk != "true"
    }
}

fn extract_metrics_init_params(uri: &Uri) -> MetricsParams {
    let mut mp = MetricsParams::default();
    if let Some(query) = uri.query() {
        let params: Vec<&str> = query.split('&').collect();
        for param in params {
            let mut parts = param.split('=');
            if let Some(key) = parts.next() {
                if key == "scope"
                    && let Some(value) = parts.next()
                {
                    mp.scope = value.to_owned();
                }
                if key == "disks"
                    && let Some(value) = parts.next()
                {
                    mp.disks = value.to_string();
                }
                if key == "hosts"
                    && let Some(value) = parts.next()
                {
                    mp.hosts = value.to_string();
                }
                if key == "interval"
                    && let Some(value) = parts.next()
                {
                    mp.tick = value.to_string();
                }
                if key == "n"
                    && let Some(value) = parts.next()
                {
                    mp.n_set = true;
                    let count = value.parse::<u64>();
                    mp.valid_cluster_count = count == Ok(1);
                    mp.n = count.unwrap_or(DEFAULT_METRICS_SAMPLES);
                }
                if key == "types"
                    && let Some(value) = parts.next()
                {
                    mp.types = value.parse::<u32>().unwrap_or_default();
                }
                if key == "by-disk"
                    && let Some(value) = parts.next()
                {
                    mp.by_disk = value.to_string();
                }
                if key == "by-host"
                    && let Some(value) = parts.next()
                {
                    mp.by_host = value.to_string();
                }
                if key == "by-jobID"
                    && let Some(value) = parts.next()
                {
                    mp.by_job_id = value.to_string();
                }
                if key == "by-depID"
                    && let Some(value) = parts.next()
                {
                    mp.by_dep_id = value.to_string();
                }
            }
        }
    }
    mp
}

fn resolve_metrics_interval(raw: &str) -> S3Result<StdDuration> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(StdDuration::from_secs(3));
    }
    match parse_duration(trimmed) {
        Ok(tick) if !tick.is_zero() => Ok(tick),
        Ok(_) => Err(s3_error!(InvalidArgument, "interval must be greater than zero")),
        Err(_) if trimmed == "0" => Err(s3_error!(InvalidArgument, "interval must be greater than zero")),
        Err(_) => Ok(StdDuration::from_secs(3)),
    }
}

fn resolve_sample_count(mp: &MetricsParams) -> u64 {
    let requested = if mp.n_set { mp.n } else { DEFAULT_METRICS_SAMPLES };

    if requested == 0 {
        return DEFAULT_METRICS_SAMPLES;
    }

    if requested > MAX_METRICS_SAMPLES {
        warn!(
            requested,
            max = MAX_METRICS_SAMPLES,
            "metrics request sample count too large, capping to safety limit"
        );
        return MAX_METRICS_SAMPLES;
    }

    requested
}

pub struct MetricsHandler {}

/// The pre-check keeps this endpoint's historical `AccessDenied` missing-credentials
/// response; the shared gate reports `InvalidRequest` "get cred failed".
fn authorize_metrics_request(req: &AdminRequest) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        if req.credentials().is_none() {
            return Err(s3_error!(AccessDenied, "Signature is required"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::GetMetricsAction)]).await?;
        Ok(())
    })
}

#[async_trait::async_trait]
impl Operation for MetricsHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        debug!("handle MetricsHandler, uri: {:?}, params: {:?}", req.uri(), params);
        authorize_metrics_request(&req).await?;
        debug!("validated console metrics admin authorization");

        let mp = extract_metrics_init_params(req.uri());
        debug!("mp: {:?}", mp);

        if mp.scope == "cluster" {
            if !mp.is_single_cluster_scanner_sample() {
                return Err(s3_error!(
                    InvalidRequest,
                    "cluster scanner summaries require n=1, types=1 and no node filters"
                ));
            }
            let cluster_scanner =
                cluster_scanner::read(crate::admin::runtime_sources::app_context_from_envelope(req.envelope())).await;
            #[derive(Serialize)]
            struct ClusterFrame {
                cluster_scanner: cluster_scanner::Summary,
                #[serde(rename = "final")]
                finished: bool,
            }
            let mut encoded = serde_json::to_vec(&ClusterFrame {
                cluster_scanner,
                finished: true,
            })
            .map_err(|_| s3_error!(InternalError, "could not encode cluster scanner status"))?;
            encoded.push(b'\n');
            let mut header = HeaderMap::new();
            header.insert(CONTENT_TYPE, HeaderValue::from_static(CONSOLE_METRICS_CONTENT_TYPE));
            return Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(encoded), header));
        }

        let tick = resolve_metrics_interval(&mp.tick)?;
        if tick.is_zero() {
            return Err(s3_error!(InvalidArgument, "interval must be greater than zero"));
        }
        let mut n = resolve_sample_count(&mp);

        let types = if mp.types != 0 {
            MetricType::new(mp.types)
        } else {
            MetricType::ALL
        };

        fn parse_comma_separated(s: &str) -> HashSet<String> {
            s.split(',').filter(|part| !part.is_empty()).map(String::from).collect()
        }

        let by_disk = mp.by_disk == "true";
        let by_host = mp.by_host == "true";
        let mut interval = interval(tick);
        let opts = CollectMetricsOpts {
            hosts: parse_comma_separated(&mp.hosts),
            disks: parse_comma_separated(&mp.disks),
            job_id: mp.by_job_id,
            dep_id: mp.by_dep_id,
        };
        let (tx, rx) = mpsc::channel::<Result<Bytes, StdError>>(10);
        let body = Body::from_stream(super::observation_stream::authorized(req, AdminAction::GetMetricsAction, rx));

        spawn_traced(async move {
            while n > 0 {
                let mut metrics = RealtimeMetrics::default();
                let local_metrics = collect_local_metrics(types, &opts).await;
                metrics.merge(local_metrics);

                if !by_host {
                    metrics.by_host = HashMap::new();
                }
                if !by_disk {
                    metrics.by_disk = HashMap::new();
                }

                metrics.finally = n <= 1;

                match serde_json::to_vec(&metrics) {
                    Ok(mut encoded) => {
                        encoded.push(b'\n');
                        let _ = tx.send(Ok(Bytes::from(encoded))).await;
                    }
                    Err(err) => {
                        error!("MetricsHandler: json encode failed, err: {:?}", err);
                        return;
                    }
                }

                n -= 1;
                if n == 0 {
                    break;
                }

                select! {
                    _ = tx.closed() => { return; }
                    _ = interval.tick() => {}
                }
            }
        });

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, HeaderValue::from_static(CONSOLE_METRICS_CONTENT_TYPE));

        Ok(AdminResponse::with_headers(StatusCode::OK, body, header))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CONSOLE_METRICS_CONTENT_TYPE, DEFAULT_METRICS_SAMPLES, MAX_METRICS_SAMPLES, MetricsHandler, extract_metrics_init_params,
        resolve_sample_count,
    };
    use crate::admin::operation::AdminRequest;
    use crate::admin::operation::Operation;
    use http::{Extensions, HeaderMap, Uri};
    use hyper::Method;
    use matchit::Params;
    use rustfs_s3_types::Body;
    use rustfs_s3_types::S3ErrorCode;

    fn build_metrics_request(uri: &'static str) -> AdminRequest {
        crate::admin::operation::test_support::TestRequest::new(Method::GET, Uri::from_static(uri))
            .headers(HeaderMap::new())
            .extensions(Extensions::new())
            .body(Body::empty())
            .build()
    }

    #[test]
    fn cluster_scanner_scope_only_accepts_one_unfiltered_scanner_sample() {
        fn params(query: &str) -> super::MetricsParams {
            let uri = format!("/rustfs/admin/v3/realtime?scope=cluster&{query}")
                .parse()
                .expect("test URI");
            extract_metrics_init_params(&uri)
        }
        let valid = params("n=1&types=1");
        assert_eq!(valid.scope, "cluster");
        assert!(valid.is_single_cluster_scanner_sample());
        for query in [
            "types=1&n=5",
            "types=1&n=bad",
            "types=3&n=1",
            "types=1&n=1&hosts=only-one",
            "types=1&by-host=true",
        ] {
            assert!(!params(query).is_single_cluster_scanner_sample(), "{query}");
        }
    }

    #[test]
    fn metrics_params_default_to_single_sample() {
        let uri: Uri = "/rustfs/admin/v3/realtime".parse().unwrap();
        let mp = extract_metrics_init_params(&uri);

        assert_eq!(resolve_sample_count(&mp), DEFAULT_METRICS_SAMPLES);
    }

    #[test]
    fn metrics_params_treat_zero_as_single_sample() {
        let uri: Uri = "/rustfs/admin/v3/realtime?n=0".parse().unwrap();
        let mp = extract_metrics_init_params(&uri);

        assert_eq!(resolve_sample_count(&mp), DEFAULT_METRICS_SAMPLES);
    }

    #[test]
    fn metrics_params_cap_samples_to_safety_limit() {
        let uri: Uri = "/rustfs/admin/v3/realtime?n=9999".parse().unwrap();
        let mp = extract_metrics_init_params(&uri);

        assert_eq!(resolve_sample_count(&mp), MAX_METRICS_SAMPLES);
    }

    #[test]
    fn metrics_handler_uses_ndjson_content_type() {
        assert_eq!(CONSOLE_METRICS_CONTENT_TYPE, "application/x-ndjson");
    }

    #[tokio::test]
    async fn metrics_handler_rejects_missing_credentials() {
        for uri in [
            "/rustfs/admin/v3/realtime",
            "/rustfs/admin/v3/realtime?scope=cluster&types=1&n=1",
        ] {
            let result = MetricsHandler {}.call(build_metrics_request(uri), Params::new()).await;
            let err = match result {
                Ok(_) => panic!("metrics handler must reject unauthenticated requests"),
                Err(err) => err,
            };

            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            assert_eq!(err.message(), Some("Signature is required"));
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn metrics_handler_rejects_zero_duration_interval_without_panicking() {
        use crate::admin::runtime_sources::{AppContext, IamInterface};
        use rustfs_credentials::Credentials;
        use rustfs_iam::store::{Store as _, object::ObjectStore};
        use rustfs_kms::KmsServiceManager;
        use std::sync::Arc;

        struct ReadyIam(Arc<rustfs_iam::sys::IamSys<ObjectStore>>);
        impl IamInterface for ReadyIam {
            fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<ObjectStore>> {
                Arc::clone(&self.0)
            }
            fn is_ready(&self) -> bool {
                true
            }
        }

        struct TestKms;
        impl crate::admin::runtime_sources::KmsInterface for TestKms {
            fn handle(&self) -> Arc<KmsServiceManager> {
                Arc::new(KmsServiceManager::new())
            }
        }

        let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(store.clone())
            .save_iam_config(
                serde_json::json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("init IAM");
        let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
        assert!(context.publish_action_credentials(Credentials {
            access_key: "realtime-root".to_string(),
            secret_key: "realtime-root-secret".to_string(),
            status: "on".to_string(),
            ..Default::default()
        }));

        for uri in [
            "/rustfs/admin/v3/realtime?interval=0s",
            "/rustfs/admin/v3/realtime?interval=0ms",
        ] {
            let req = crate::admin::operation::test_support::TestRequest::new(Method::GET, Uri::from_static(uri))
                .credentials("realtime-root", "realtime-root-secret", None)
                .body(Body::empty())
                .build();
            let err = crate::runtime_sources::with_test_global_app_context(Arc::clone(&context), async {
                MetricsHandler {}.call(req, Params::new()).await
            })
            .await
            .expect_err("zero-duration interval must return 400 InvalidArgument instead of panicking");
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "uri={uri}");
            assert_eq!(err.status_code(), Some(http::StatusCode::BAD_REQUEST), "uri={uri}");
        }
    }
}
