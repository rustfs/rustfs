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

#[path = "production_batch_lock_rpc_tests.rs"]
mod production_batch_lock_rpc_tests;

use super::*;
use crate::server::compress::RequestPathCategory;
use s3s::service::S3ServiceBuilder;

use crate::storage_api::server::http::ScannerScopedDirtyUsageAckEntry;
use bytes::Bytes;
use http::Request as HttpRequest;
use http::header::CONTENT_LENGTH;
use http::{HeaderMap, StatusCode};
use http_body::Frame;
use http_body_util::{BodyExt, Empty, Full};
use metrics::with_local_recorder;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use opentelemetry::{propagation::Extractor, trace::TraceContextExt};
use std::collections::HashMap;
use std::convert::Infallible;
use std::future::{Future, Ready};
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use storage::tonic_service::{heal_topology_fingerprint, make_heal_control_server_for_source};
use storage::{Endpoint, EndpointServerPools, Endpoints, PoolEndpoints};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Notify, mpsc};
use tower::{Layer, Service, ServiceBuilder};
use tracing::Level;

#[tokio::test]
async fn console_listener_isolates_object_routes() {
    use tower::ServiceExt;
    let inner =
        tower::service_fn(|_: HttpRequest<Empty<Bytes>>| async { Ok::<_, Infallible>(Response::new(EdgeBody::default())) });
    let data = ConsoleListenerRouteService::new(inner, false);
    let console = ConsoleListenerRouteService::new(inner, true);
    for (uri, expected) in [
        ("/", StatusCode::NOT_FOUND),
        ("/bucket/notes.txt", StatusCode::NOT_FOUND),
        ("/bucket/notes.txt?response-content-type=text%2Fplain", StatusCode::NOT_FOUND),
        ("/favicon.ico?events", StatusCode::NOT_FOUND),
        ("/rustfs/admin/v3/info?lambdaArn=example", StatusCode::NOT_FOUND),
        ("/favicon.ico", StatusCode::OK),
        ("/rustfs/admin/v3/info", StatusCode::OK),
    ] {
        for signed in [false, true] {
            let request = || {
                let mut req = HttpRequest::builder().uri(uri);
                if signed {
                    req = req.header("authorization", "routing-test");
                }
                req.body(Empty::<Bytes>::new()).unwrap()
            };
            assert_eq!(console.clone().oneshot(request()).await.unwrap().status(), expected, "{uri}");
            assert_eq!(data.clone().oneshot(request()).await.unwrap().status(), StatusCode::OK, "{uri}");
        }
    }
}

#[tokio::test]
async fn console_listener_forwards_delete_objects_without_pre_auth_body_buffering() {
    use tower::ServiceExt;
    let (_sender, receiver) = mpsc::unbounded_channel();
    let polled = Arc::new(AtomicUsize::new(0));
    let inner_polled = polled.clone();
    let inner = tower::service_fn(move |_: HttpRequest<TrackedRequestBody>| {
        assert_eq!(
            inner_polled.load(Ordering::SeqCst),
            0,
            "POST /bucket?delete must reach the gateway stack without pre-auth buffering"
        );
        async { Ok::<_, Infallible>(Response::new(EdgeBody::default())) }
    });
    let request = HttpRequest::builder()
        .method(Method::POST)
        .uri("/bucket?delete")
        .header("content-md5", "invalid")
        .body(TrackedRequestBody {
            receiver,
            bytes_polled: polled.clone(),
            dropped: Arc::default(),
        })
        .unwrap();
    let response = ConsoleListenerRouteService::new(inner, false).oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(polled.load(Ordering::SeqCst), 0);
}

#[tokio::test]
#[serial_test::serial]
async fn native_console_edge_service_injects_bound_server_context_slot() {
    use tower::ServiceExt;
    temp_env::async_with_vars([(rustfs_config::ENV_HEALTH_MINIMAL_RESPONSE_ENABLE, Some("false"))], async {
        let stalled_health = Arc::new(crate::app::object_traffic_health::ObjectTrafficHealth::enabled_for_test(Duration::ZERO));
        let stalled_guard = stalled_health.track_write_storage().expect("write tracking must be enabled");
        let stalled_ctx = crate::app::gating_test_env::app_context_with_object_traffic_health(Arc::clone(&stalled_health)).await;
        let stalled_slot = ServerContextSlot::new();
        assert!(stalled_slot.install(stalled_ctx));

        let healthy_health = Arc::new(crate::app::object_traffic_health::ObjectTrafficHealth::enabled_for_test(
            Duration::from_secs(60),
        ));
        let healthy_ctx = crate::app::gating_test_env::app_context_with_object_traffic_health(Arc::clone(&healthy_health)).await;
        let healthy_slot = ServerContextSlot::new();
        assert!(healthy_slot.install(healthy_ctx));

        let mut cfg = config::Config::new("127.0.0.1:9001", Vec::new());
        cfg.console_enable = true;

        let stalled_service = NativeConsoleEdgeService::for_config(&cfg, stalled_slot).expect("console service enabled");
        let healthy_service = NativeConsoleEdgeService::for_config(&cfg, healthy_slot).expect("console service enabled");

        let readiness_req = || {
            HttpRequest::builder()
                .method(Method::GET)
                .uri(format!("{}{}", crate::server::CONSOLE_PREFIX, crate::server::HEALTH_READY_PATH))
                .body(Empty::<Bytes>::new())
                .expect("console readiness request")
        };

        let stalled_resp = stalled_service.oneshot(readiness_req()).await.expect("stalled readiness");
        assert_eq!(
            stalled_resp.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "NativeConsoleEdgeService must inject its bound ServerContextSlot rather than falling back to global context"
        );
        let stalled_body = stalled_resp.into_body().collect().await.expect("body").to_bytes();
        let stalled_json: serde_json::Value = serde_json::from_slice(&stalled_body).expect("readiness JSON");
        assert_eq!(stalled_json["ready"], false);
        assert_eq!(stalled_json["degradedReasons"], serde_json::json!(["object_write_stalled"]));

        let healthy_resp = healthy_service.oneshot(readiness_req()).await.expect("healthy readiness");
        let healthy_body = healthy_resp.into_body().collect().await.expect("body").to_bytes();
        let healthy_json: serde_json::Value = serde_json::from_slice(&healthy_body).expect("readiness JSON");
        assert_ne!(
            healthy_json["degradedReasons"],
            serde_json::json!(["object_write_stalled"]),
            "distinct ServerContextSlot must not inherit another server's stalled traffic state"
        );
        drop(stalled_guard);
    })
    .await;
}

#[test]
#[serial_test::serial]
fn production_http_server_serves_ordinary_s3_and_vector_routes() {
    crate::app::gating_test_env::run_large_stack_test("production-http-s3-and-vector-routes", || async {
        use aws_sdk_s3::error::ProvideErrorMetadata as _;
        use aws_sdk_s3::primitives::ByteStream;
        use aws_sdk_s3vectors::operation::RequestId as _;
        use aws_sdk_s3vectors::types::{DataType, DistanceMetric, PutInputVector, VectorData};
        use aws_smithy_types::Document;
        use std::collections::HashMap;

        const ROOT_AK: &str = "prodhttpvectorroot";
        const ROOT_SK: &str = "prod-http-vector-root-secret";

        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let context = Arc::new(crate::runtime_sources::AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let region = context
            .region()
            .get()
            .map(|r| r.to_string())
            .unwrap_or_else(|| rustfs_config::RUSTFS_REGION.to_owned());
        assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: ROOT_AK.to_owned(),
            secret_key: ROOT_SK.to_owned(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        let slot = ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&context)));

        let mut cfg = config::Config::new("127.0.0.1:0", Vec::new());
        cfg.console_enable = false;
        cfg.access_key = ROOT_AK.to_owned();
        cfg.secret_key = ROOT_SK.to_owned();
        cfg.region = Some(region.clone());

        let readiness = Arc::new(GlobalReadiness::new());
        readiness.mark_stage(rustfs_common::SystemStage::FullReady);
        let (mut shutdown, address) = start_http_server(&cfg, readiness, slot)
            .await
            .expect("start reconciled production HTTP listener");
        let endpoint = format!("http://{address}");

        let no_proxy_client = || {
            aws_smithy_http_client::Builder::new().build_with_connector_fn(|settings, components| {
                let mut builder = aws_smithy_http_client::Connector::builder()
                    .proxy_config(aws_smithy_http_client::proxy::ProxyConfig::disabled());
                builder.set_connector_settings(settings.cloned());
                builder.set_sleep_impl(components.and_then(|runtime| runtime.sleep_impl()));
                builder.build_http()
            })
        };

        let s3_cfg = aws_sdk_s3::Config::builder()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .region(aws_sdk_s3::config::Region::new(region.clone()))
            .endpoint_url(&endpoint)
            .force_path_style(true)
            .credentials_provider(aws_sdk_s3::config::Credentials::new(ROOT_AK, ROOT_SK, None, None, "prod-http-s3"))
            .http_client(no_proxy_client())
            .retry_config(aws_smithy_types::retry::RetryConfig::disabled())
            .build();
        let s3 = aws_sdk_s3::Client::from_conf(s3_cfg);

        let vector_cfg = aws_sdk_s3vectors::Config::builder()
            .behavior_version(aws_sdk_s3vectors::config::BehaviorVersion::latest())
            .region(aws_sdk_s3vectors::config::Region::new(region.clone()))
            .endpoint_url(&endpoint)
            .credentials_provider(aws_sdk_s3vectors::config::Credentials::new(
                ROOT_AK,
                ROOT_SK,
                None,
                None,
                "prod-http-s3vectors",
            ))
            .http_client(no_proxy_client())
            .retry_config(aws_smithy_types::retry::RetryConfig::disabled())
            .build();
        let vectors = aws_sdk_s3vectors::Client::from_conf(vector_cfg);

        let bucket = format!("prod-http-s3-{}", uuid::Uuid::new_v4());
        let vector_bucket = format!("prod-http-vec-{}", uuid::Uuid::new_v4().simple());
        let empty_vector_bucket = format!("prod-http-empty-{}", uuid::Uuid::new_v4().simple());

        // (a) Ordinary S3 routes succeed on the reconciled GatewayStack + outer HTTP stack,
        // including keys shaped like Vector action names and `/tags/...` paths.
        s3.create_bucket()
            .bucket(&bucket)
            .send()
            .await
            .expect("CreateBucket over production HTTP stack");
        let keys = [
            ("ordinary.txt", b"integrated-s3-payload".as_slice()),
            ("CreateVectorBucket", b"s3-action-named-key".as_slice()),
            ("tags/arn:aws:s3vectors:us-east-1::bucket/probe", b"s3-tags-key".as_slice()),
        ];
        for (key, payload) in keys {
            let put = s3
                .put_object()
                .bucket(&bucket)
                .key(key)
                .body(ByteStream::from(payload.to_vec()))
                .send()
                .await
                .expect("PutObject over production HTTP stack");
            assert!(put.e_tag().is_some(), "PutObject must return ETag for {key}");
            let got = s3
                .get_object()
                .bucket(&bucket)
                .key(key)
                .send()
                .await
                .expect("GetObject over production HTTP stack");
            let body = got.body.collect().await.expect("collect GetObject body").into_bytes();
            assert_eq!(body.as_ref(), payload, "GetObject payload mismatch for {key}");
        }

        // (b) External `s3vectors` routes succeed end-to-end over the production HTTP stack.
        let expected_bucket_arn = format!("arn:aws:s3vectors:{region}::bucket/{vector_bucket}");
        let created_vec = vectors
            .create_vector_bucket()
            .vector_bucket_name(&vector_bucket)
            .send()
            .await
            .expect("CreateVectorBucket over production HTTP stack");
        assert_eq!(created_vec.vector_bucket_arn(), Some(expected_bucket_arn.as_str()));
        assert!(
            created_vec.request_id().is_some_and(|id| !id.is_empty()),
            "ExternalRequestContextLayer must stamp x-amz-request-id on Vector responses"
        );

        let listed_vec = vectors
            .list_vector_buckets()
            .prefix(&vector_bucket)
            .send()
            .await
            .expect("ListVectorBuckets over production HTTP stack");
        assert_eq!(listed_vec.vector_buckets().len(), 1);
        assert_eq!(listed_vec.vector_buckets()[0].vector_bucket_name(), vector_bucket);

        let full_vec_list = vectors
            .list_vector_buckets()
            .send()
            .await
            .expect("unfiltered ListVectorBuckets over production HTTP stack");
        assert!(
            !full_vec_list
                .vector_buckets()
                .iter()
                .any(|item| item.vector_bucket_name() == bucket),
            "ordinary S3 bucket must not appear in ListVectorBuckets"
        );

        vectors
            .tag_resource()
            .resource_arn(&expected_bucket_arn)
            .tags("env", "prod-http")
            .tags("team", "storage")
            .send()
            .await
            .expect("TagResource on /tags/{resourceArn}");
        let tags_before = vectors
            .list_tags_for_resource()
            .resource_arn(&expected_bucket_arn)
            .send()
            .await
            .expect("ListTagsForResource before UntagResource");
        assert_eq!(
            tags_before.tags(),
            &HashMap::from([
                ("env".to_owned(), "prod-http".to_owned()),
                ("team".to_owned(), "storage".to_owned()),
            ])
        );
        vectors
            .untag_resource()
            .resource_arn(&expected_bucket_arn)
            .tag_keys("team")
            .send()
            .await
            .expect("UntagResource on /tags/{resourceArn}");
        let tags_after = vectors
            .list_tags_for_resource()
            .resource_arn(&expected_bucket_arn)
            .send()
            .await
            .expect("ListTagsForResource after UntagResource");
        assert_eq!(tags_after.tags(), &HashMap::from([("env".to_owned(), "prod-http".to_owned())]));

        let created_index = vectors
            .create_index()
            .vector_bucket_name(&vector_bucket)
            .index_name("embeddings")
            .data_type(DataType::Float32)
            .dimension(3)
            .distance_metric(DistanceMetric::Cosine)
            .send()
            .await
            .expect("CreateIndex over production HTTP stack");
        let index_arn = created_index
            .index_arn()
            .expect("CreateIndex must return indexArn")
            .to_owned();
        assert_eq!(index_arn, format!("{expected_bucket_arn}/index/embeddings"));

        let topic_meta =
            |value: &str| Document::Object(HashMap::from([("topic".to_owned(), Document::String(value.to_owned()))]));
        vectors
            .put_vectors()
            .index_arn(&index_arn)
            .vectors(
                PutInputVector::builder()
                    .key("vec-alpha")
                    .data(VectorData::Float32(vec![1.0, 0.0, 0.0]))
                    .metadata(topic_meta("alpha"))
                    .build()
                    .expect("build vec-alpha"),
            )
            .vectors(
                PutInputVector::builder()
                    .key("vec-beta")
                    .data(VectorData::Float32(vec![0.0, 1.0, 0.0]))
                    .metadata(topic_meta("beta"))
                    .build()
                    .expect("build vec-beta"),
            )
            .send()
            .await
            .expect("PutVectors over production HTTP stack");

        let fetched = vectors
            .get_vectors()
            .index_arn(&index_arn)
            .keys("vec-alpha")
            .return_data(true)
            .return_metadata(true)
            .send()
            .await
            .expect("GetVectors over production HTTP stack");
        assert_eq!(fetched.vectors().len(), 1);
        assert_eq!(fetched.vectors()[0].key(), "vec-alpha");
        assert_eq!(
            fetched.vectors()[0]
                .data()
                .and_then(|d| d.as_float32().ok())
                .map(Vec::as_slice),
            Some([1.0_f32, 0.0, 0.0].as_slice())
        );
        assert_eq!(fetched.vectors()[0].metadata(), Some(&topic_meta("alpha")));

        let queried = vectors
            .query_vectors()
            .index_arn(&index_arn)
            .top_k(2)
            .query_vector(VectorData::Float32(vec![1.0, 0.0, 0.0]))
            .return_distance(true)
            .return_metadata(true)
            .send()
            .await
            .expect("QueryVectors over production HTTP stack");
        assert_eq!(queried.vectors().len(), 2);
        assert_eq!(queried.vectors()[0].key(), "vec-alpha");
        assert!(queried.vectors()[0].distance().expect("distance") < 1.0e-5);
        assert_eq!(queried.vectors()[0].metadata(), Some(&topic_meta("alpha")));
        assert_eq!(queried.vectors()[1].key(), "vec-beta");

        // Empty Vector bucket lifecycle works immediately without background maintenance.
        vectors
            .create_vector_bucket()
            .vector_bucket_name(&empty_vector_bucket)
            .send()
            .await
            .expect("CreateVectorBucket for empty lifecycle");
        vectors
            .delete_vector_bucket()
            .vector_bucket_name(&empty_vector_bucket)
            .send()
            .await
            .expect("DeleteVectorBucket on empty Vector bucket");
        let deleted_lookup = vectors
            .get_vector_bucket()
            .vector_bucket_name(&empty_vector_bucket)
            .send()
            .await
            .expect_err("deleted empty Vector bucket must return 404 NotFoundException");
        assert_eq!(deleted_lookup.raw_response().map(|r| r.status().as_u16()), Some(404));
        assert_eq!(deleted_lookup.code(), Some("NotFoundException"));

        // (c) Bidirectional S3 <-> Vector isolation and presigned `s3vectors` routing.
        let vector_handle = crate::app::bucket_usecase::DefaultBucketUsecase::with_context(Some(Arc::clone(&context)))
            .resolve_bucket_handle(
                crate::app::storage_api::managed::BucketKind::Vector,
                &crate::app::storage_api::managed::AccountNamespaceId::try_new(String::new()).expect("account namespace"),
                &region,
                &crate::app::storage_api::managed::BucketPublicName::try_new(vector_bucket.clone()).expect("public name"),
            )
            .await
            .expect("resolve persisted Vector bucket handle");
        let internal_storage_bucket = vector_handle.storage_bucket_id().as_str();

        let s3_buckets = s3.list_buckets().send().await.expect("S3 ListBuckets");
        assert!(s3_buckets.buckets().iter().any(|b| b.name() == Some(bucket.as_str())));
        assert!(
            !s3_buckets
                .buckets()
                .iter()
                .any(|b| b.name() == Some(vector_bucket.as_str()) || b.name() == Some(internal_storage_bucket)),
            "Vector public and internal storage buckets must be hidden from ordinary S3 ListBuckets"
        );

        let vec_public_head = s3
            .head_bucket()
            .bucket(&vector_bucket)
            .send()
            .await
            .expect_err("ordinary S3 HeadBucket on Vector public name must fail");
        assert_eq!(vec_public_head.raw_response().map(|r| r.status().as_u16()), Some(404));

        let vec_internal_list = s3
            .list_objects_v2()
            .bucket(internal_storage_bucket)
            .send()
            .await
            .expect_err("ordinary S3 ListObjectsV2 on Vector storage bucket must fail");
        assert_eq!(vec_internal_list.raw_response().map(|r| r.status().as_u16()), Some(403));
        assert_eq!(vec_internal_list.code(), Some("AccessDenied"));

        let vec_internal_put = s3
            .put_object()
            .bucket(internal_storage_bucket)
            .key("probe.bin")
            .body(ByteStream::from_static(b"forbidden"))
            .send()
            .await
            .expect_err("ordinary S3 PutObject on Vector storage bucket must fail");
        assert_eq!(vec_internal_put.raw_response().map(|r| r.status().as_u16()), Some(403));
        assert_eq!(vec_internal_put.code(), Some("AccessDenied"));

        let raw_http = reqwest::Client::builder().no_proxy().build().expect("no-proxy client");
        let presigned_vector = raw_http
            .get(format!(
                "{endpoint}/tags/object?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={ROOT_AK}%2F20261128%2F{region}%2Fs3vectors%2Faws4_request&X-Amz-Date=20261128T000000Z&X-Amz-Expires=60&X-Amz-SignedHeaders=host&X-Amz-Signature=00"
            ))
            .send()
            .await
            .expect("send presigned s3vectors probe");
        assert_eq!(presigned_vector.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            presigned_vector
                .headers()
                .get(http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(
            presigned_vector
                .headers()
                .get("x-amzn-errortype")
                .and_then(|v| v.to_str().ok()),
            Some("AccessDeniedException")
        );
        assert!(
            presigned_vector
                .headers()
                .get("x-amz-request-id")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|id| !id.is_empty())
        );

        // (d) Cleanup Vector index/vectors, verify post-Vector ordinary S3 health, cleanup S3, and shut down cleanly.
        vectors
            .delete_vectors()
            .index_arn(&index_arn)
            .keys("vec-alpha")
            .keys("vec-beta")
            .send()
            .await
            .expect("DeleteVectors over production HTTP stack");
        vectors
            .delete_index()
            .index_arn(&index_arn)
            .send()
            .await
            .expect("DeleteIndex over production HTTP stack");

        for (key, payload) in [
            ("ordinary.txt", b"integrated-s3-payload".as_slice()),
            ("tags/arn:aws:s3vectors:us-east-1::bucket/probe", b"s3-tags-key".as_slice()),
        ] {
            let after = s3
                .get_object()
                .bucket(&bucket)
                .key(key)
                .send()
                .await
                .expect("GetObject after active Vector operations");
            let after_bytes = after
                .body
                .collect()
                .await
                .expect("collect post-vector GetObject")
                .into_bytes();
            assert_eq!(after_bytes.as_ref(), payload);
        }

        for (key, _) in keys {
            s3.delete_object()
                .bucket(&bucket)
                .key(key)
                .send()
                .await
                .expect("cleanup test object");
        }
        s3.delete_bucket().bucket(&bucket).send().await.expect("cleanup test bucket");

        shutdown.signal();
        tokio::time::timeout(Duration::from_secs(5), shutdown.wait_checked())
            .await
            .expect("production HTTP listener shutdown deadline")
            .expect("production HTTP listener clean join");
    });
}

mod native_admin_tests {
    use super::*;
    use crate::runtime_sources::{AppContext, ServerContextSlot, publish_test_app_context};
    use crate::server::gateway_handlers::test_support::{REQUEST_ID, Signed, signed_request_with_headers};
    use rustfs_iam::store::UserType;
    use rustfs_iam::store::{
        Store as _,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;
    use tower::ServiceExt as _;

    const ROOT: &str = "rustfsgatewayroot";
    const ROOT_SECRET: &str = "rustfs-gateway-root-secret";
    const USER_SECRET: &str = "native-admin-user-secret";

    #[path = "control_plane_tests.rs"]
    mod control_plane_tests;
    #[path = "metadata_route_parity_tests.rs"]
    mod metadata_route_parity_tests;

    struct UnusedS3;
    #[async_trait::async_trait]
    impl s3s::S3 for UnusedS3 {}

    fn assembly(slot: Arc<ServerContextSlot>) -> GatewayAssembly {
        GatewayAssembly {
            server_ctx: slot,
            root_access_key: ROOT.to_owned(),
            root_secret_key: ROOT_SECRET.to_owned(),
            region: Some("us-east-1".to_owned()),
            server_domains: vec!["s3.example.test".to_owned()],
            body_read_timeout: Duration::from_secs(300),
            keystone_auth: None,
        }
    }

    fn signed(path: &str, query: &str, host: &str, key: &str, secret: &str, form: Signed) -> HttpRequest<Empty<Bytes>> {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::HOST, host.parse().unwrap());
        headers.insert("x-request-id", REQUEST_ID.parse().unwrap());
        signed_request_with_headers(form, Method::GET, path, query, key, secret, headers)
    }

    async fn answer<S, B, R>(service: S, request: HttpRequest<B>) -> (StatusCode, HeaderMap, Bytes)
    where
        S: Service<HttpRequest<B>, Response = Response<R>>,
        S::Error: std::fmt::Debug,
        R: http_body::Body<Data = Bytes>,
        R::Error: std::fmt::Debug,
    {
        let service = tower::Layer::layer(&crate::server::layer::ExternalRequestContextLayer::new(false), service);
        let response = service.oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        (parts.status, parts.headers, body.collect().await.unwrap().to_bytes())
    }

    fn refusal(body: &[u8]) -> (String, String) {
        let text = std::str::from_utf8(body).unwrap();
        let field = |name| {
            let start = format!("<{name}>");
            let end = format!("</{name}>");
            text.split_once(&start)
                .and_then(|(_, value)| value.split_once(&end))
                .map(|(value, _)| value.to_owned())
                .unwrap_or_default()
        };
        (field("Code"), field("Message"))
    }

    #[test]
    fn native_admin_signing_fixture_refuses_duplicate_query() {
        let refused = match std::panic::catch_unwind(|| {
            signed(
                "/rustfs/admin/v3/info",
                "lambdaArn=one&lambdaArn=two",
                "localhost",
                ROOT,
                ROOT_SECRET,
                Signed::Header,
            )
        }) {
            Err(payload) => payload,
            Ok(_) => panic!("the strict signer must refuse duplicate query keys"),
        };
        let message = refused
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| refused.downcast_ref::<&str>().copied());
        assert!(
            message.is_some_and(|message| message.contains("Canonical(AuthorizationHeaderMalformed)")),
            "the fixture must fail on canonicalization"
        );
        let valid = signed("/rustfs/admin/v3/info", "lambdaArn=", "localhost", ROOT, ROOT_SECRET, Signed::Header);
        assert_eq!(valid.uri().query(), Some("lambdaArn="));
    }

    async fn admin_fixture() -> (rustfs_test_utils::TestECStoreEnv, Arc<ServerContextSlot>, s3s::service::S3Service) {
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("native_admin_info")
            .disk_count(1)
            .init_bucket_metadata(false)
            .build()
            .await;
        crate::admin::storage_api::runtime::bootstrap_ctx().set_endpoints(env.endpoint_pools.clone());
        ObjectStore::new(env.ecstore.clone())
            .save_iam_config(serde_json::json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(env.ecstore.clone()).await.unwrap();
        for (key, action, denied, enabled, source_ip) in [
            ("info-allowed", Some("admin:ServerInfo"), false, true, false),
            ("info-no-policy", None, false, true, false),
            ("info-unrelated", Some("admin:StorageInfo"), false, true, false),
            ("info-denied", Some("admin:ServerInfo"), true, true, false),
            ("info-disabled", Some("admin:ServerInfo"), false, false, false),
            ("info-proxy", Some("admin:ServerInfo"), false, true, true),
            ("storage-allowed", Some("admin:StorageInfo"), false, true, false),
            ("storage-denied", Some("admin:StorageInfo"), true, true, false),
            ("storage-proxy", Some("admin:StorageInfo"), false, true, true),
            ("usage-allowed", Some("admin:DataUsageInfo"), false, true, false),
            ("usage-denied", Some("admin:DataUsageInfo"), true, true, false),
            ("list-allowed", Some("s3:ListBucket"), false, true, false),
            ("list-denied", Some("s3:ListBucket"), true, true, false),
        ] {
            iam.create_user(
                key,
                &AddOrUpdateUserReq {
                    secret_key: USER_SECRET.to_owned(),
                    policy: None,
                    status: if enabled {
                        AccountStatus::Enabled
                    } else {
                        AccountStatus::Disabled
                    },
                },
            )
            .await
            .unwrap();
            if let Some(action) = action {
                let mut statement = serde_json::json!({"Effect":"Allow","Action":action});
                if action.starts_with("s3:") {
                    statement["Resource"] = serde_json::json!("*");
                }
                if source_ip {
                    statement["Condition"] = serde_json::json!({"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}});
                }
                let mut statements = vec![statement];
                if denied {
                    statements.push(if action.starts_with("s3:") {
                        serde_json::json!({"Effect":"Deny","Action":action,"Resource":"*"})
                    } else {
                        serde_json::json!({"Effect":"Deny","Action":action})
                    });
                }
                let document = serde_json::json!({"Version":"2012-10-17","Statement":statements});
                iam.set_policy(key, Policy::parse_config(&serde_json::to_vec(&document).unwrap()).unwrap())
                    .await
                    .unwrap();
                iam.policy_db_set(key, UserType::Reg, false, key).await.unwrap();
            }
        }
        let context = Arc::new(AppContext::with_default_interfaces(
            env.ecstore.clone(),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: ROOT.to_owned(),
            secret_key: ROOT_SECRET.to_owned(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        publish_test_app_context(context.clone());
        let slot = ServerContextSlot::new();
        assert!(slot.install(context));
        let mut legacy = s3s::service::S3ServiceBuilder::new(UnusedS3);
        legacy.set_auth(super::super::IAMAuth::with_server_context(ROOT, ROOT_SECRET, slot.clone()));
        legacy.set_route(crate::admin::make_admin_router(false, slot.clone()).unwrap());
        legacy.set_host(s3s::host::MultiDomain::new(["s3.example.test"]).unwrap());
        let legacy = legacy.build();
        (env, slot, legacy)
    }

    fn admin_wire_failures(response: &(StatusCode, HeaderMap, Bytes), label: &str) -> Vec<String> {
        eprintln!(
            "admin-wire {label}: status={} headers={:?} body={}",
            response.0,
            response.1,
            String::from_utf8_lossy(&response.2)
        );
        let mut failures = Vec::new();
        let content_type = if response.0.is_success() {
            "application/json"
        } else {
            "application/xml"
        };
        if !response.1.get(http::header::CONTENT_TYPE).is_some_and(|v| v == content_type) {
            failures.push(format!("{label}: content type"));
        }
        if !response.1.get("x-request-id").is_some_and(|v| v == REQUEST_ID) {
            failures.push(format!("{label}: request id"));
        }
        if let Some(length) = response.1.get(http::header::CONTENT_LENGTH)
            && length.to_str().ok().and_then(|v| v.parse::<usize>().ok()) != Some(response.2.len())
        {
            failures.push(format!("{label}: content length"));
        }
        failures
    }

    fn snapshot_error_xml(body: &[u8]) -> String {
        let xml = std::str::from_utf8(body).unwrap();
        let declaration = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>";
        match xml.strip_prefix(&format!("{declaration}\n")) {
            Some(tail) => format!("{declaration}{tail}"),
            None => xml.to_owned(),
        }
    }

    async fn iceberg_answer<S, R>(service: S, request: HttpRequest<Empty<Bytes>>) -> (StatusCode, HeaderMap, serde_json::Value)
    where
        S: Service<HttpRequest<Empty<Bytes>>, Response = Response<R>> + Clone + Send + 'static,
        S::Error: std::fmt::Debug,
        S::Future: Send + 'static,
        R: http_body::Body<Data = Bytes> + Send + 'static,
        R::Data: Send,
        R::Error: std::fmt::Debug,
    {
        use crate::server::hybrid::HybridBody;
        use tower::Layer as _;
        let service = tower::service_fn(move |request| {
            let service = service.clone();
            async move {
                let response = service.oneshot(request).await.unwrap();
                let (parts, body) = response.into_parts();
                let bytes = body.collect().await.unwrap().to_bytes();
                Ok::<_, std::convert::Infallible>(Response::from_parts(
                    parts,
                    HybridBody::<Full<Bytes>, Empty<Bytes>>::Rest {
                        rest_body: Full::from(bytes),
                    },
                ))
            }
        });
        let service = IcebergRestErrorCompatLayer.layer(service);
        let service = crate::server::layer::ExternalRequestContextLayer::new(false).layer(service);
        let response = service.oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        let bytes = body.collect().await.unwrap().to_bytes();
        let json = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| serde_json::Value::String(String::from_utf8_lossy(&bytes).into_owned()));
        (parts.status, parts.headers, json)
    }

    // The strict gateway signer rejects duplicate query keys; sign this boundary probe independently.
    fn iceberg_duplicate_query(path: &str, host: &str, key: &str, secret: &str) -> HttpRequest<Empty<Bytes>> {
        use hmac::{Hmac, KeyInit as _, Mac as _};
        use sha2::{Digest as _, Sha256};
        fn mac(key: &[u8], value: &str) -> Vec<u8> {
            let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
            mac.update(value.as_bytes());
            mac.finalize().into_bytes().to_vec()
        }
        let mut request = signed(path, "warehouse=a", host, key, secret, Signed::Header);
        let authorization = request.headers()[http::header::AUTHORIZATION].to_str().unwrap().to_owned();
        let names = authorization
            .split("SignedHeaders=")
            .nth(1)
            .unwrap()
            .split(',')
            .next()
            .unwrap();
        let headers = names
            .split(';')
            .map(|name| format!("{name}:{}\n", request.headers()[name].to_str().unwrap()))
            .collect::<String>();
        let date = request.headers()["x-amz-date"].to_str().unwrap();
        let scope = format!("{}/us-east-1/s3/aws4_request", &date[..8]);
        let canonical = format!("GET\n{path}\nwarehouse=a&warehouse=b\n{headers}\n{names}\nUNSIGNED-PAYLOAD");
        let digest = Sha256::digest(canonical.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let to_sign = format!("AWS4-HMAC-SHA256\n{date}\n{scope}\n{digest}");
        let day = mac(format!("AWS4{secret}").as_bytes(), &date[..8]);
        let region = mac(&day, "us-east-1");
        let service = mac(&region, "s3");
        let signing_key = mac(&service, "aws4_request");
        let signature = mac(&signing_key, &to_sign)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        request.headers_mut().insert(
            http::header::AUTHORIZATION,
            format!("AWS4-HMAC-SHA256 Credential={key}/{scope}, SignedHeaders={names}, Signature={signature}")
                .parse()
                .unwrap(),
        );
        *request.uri_mut() = format!("{path}?warehouse=a&warehouse=b").parse().unwrap();
        request
    }

    async fn iceberg_config_contract(native: bool) {
        let mut failures = Vec::new();
        macro_rules! check_eq {
            ($left:expr, $right:expr $(,)?) => { check_eq!($left, $right, "line {}", line!()) };
            ($left:expr, $right:expr, $($reason:tt)+) => {{
                let (left, right) = (&$left, &$right);
                if left != right { failures.push(format!("{}: left={left:?}, right={right:?}", format_args!($($reason)+))); }
            }};
        }
        macro_rules! check {
            ($condition:expr $(,)?) => { check!($condition, "line {}", line!()) };
            ($condition:expr, $($reason:tt)+) => {{
                if !$condition { failures.push(format!($($reason)+)); }
            }};
        }
        let calls = || crate::server::gateway_stack::CONFIG_HANDLER_CALLS.load(std::sync::atomic::Ordering::SeqCst);
        let (_env, slot, legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = false;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let native_service = GatewayEdgeService(GatewayStack::assemble_admin(assembly(slot.clone())).unwrap());
        let context = slot.installed_app_context().unwrap();
        let expiration = chrono::Utc::now().timestamp() + 900;
        let mut sessions = Vec::new();
        for marker in [None, Some("rustfs:table-id")] {
            let mut claims = std::collections::HashMap::from([
                ("exp".to_owned(), serde_json::json!(expiration)),
                ("parent".to_owned(), serde_json::json!(ROOT)),
            ]);
            if let Some(marker) = marker {
                claims.insert(marker.to_owned(), serde_json::json!("table-a"));
            }
            let mut credential = rustfs_policy::auth::get_new_credentials_with_metadata(&claims, ROOT_SECRET).unwrap();
            credential.parent_user = ROOT.to_owned();
            context
                .iam()
                .handle()
                .set_temp_user(&credential.access_key, &credential, None)
                .await
                .unwrap();
            sessions.push(credential);
        }
        for path in ["/iceberg/v1/config", "/_iceberg/v1/config"] {
            for host in ["localhost", "bucket.s3.example.test"] {
                for query in ["", "warehouse=warehouse-a"] {
                    let request = || signed(path, query, host, ROOT, ROOT_SECRET, Signed::Header);
                    let old = iceberg_answer(legacy.clone(), request()).await;
                    let before = calls();
                    let new = if native {
                        iceberg_answer(edge.clone(), request()).await
                    } else {
                        iceberg_answer(legacy.clone(), request()).await
                    };
                    check_eq!(
                        old.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                        Some("application/json"),
                        "legacy content type {path} {host}"
                    );
                    check_eq!(
                        new.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                        Some("application/json"),
                        "selected content type {path} {host}"
                    );
                    if native {
                        check_eq!(calls() - before, 1, "successful config reaches the native handler");
                    }
                    check_eq!(old.0, StatusCode::OK, "{path}?{query} {host}: {old:?}");
                    check_eq!(new.0, old.0);
                    check_eq!(new.2, old.2, "complete config JSON");
                    if native {
                        let direct = iceberg_answer(native_service.clone(), request()).await;
                        check_eq!(
                            direct.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                            Some("application/json"),
                            "direct native content type"
                        );
                        check_eq!(direct.0, old.0, "direct native handler status");
                        check_eq!(direct.2, old.2, "direct native handler body");
                    }
                    check!(new.2["defaults"].is_object());
                    check!(new.2["overrides"].is_object());
                    check!(new.2["endpoints"].as_array().is_some_and(|rows| !rows.is_empty()));
                    check!(new.2["admin_discovery"].is_object());
                    if query.is_empty() {
                        check!(new.2["defaults"].get("prefix").is_none());
                    } else {
                        check_eq!(new.2["defaults"]["prefix"], "warehouse-a");
                    }
                    eprintln!("iceberg config {path}?{query} {host}: {} {}", new.0, new.2);
                }
                for (key, secret, query, expected, handler_calls) in [
                    (ROOT, ROOT_SECRET, "warehouse=", StatusCode::BAD_REQUEST, 1),
                    (ROOT, "wrong-secret", "", StatusCode::FORBIDDEN, 0),
                    ("info-no-policy", USER_SECRET, "", StatusCode::FORBIDDEN, 1),
                    ("info-allowed", USER_SECRET, "", StatusCode::FORBIDDEN, 1),
                    ("info-no-policy", USER_SECRET, "warehouse=", StatusCode::FORBIDDEN, 1),
                ] {
                    let request = || signed(path, query, host, key, secret, Signed::Header);
                    let old = iceberg_answer(legacy.clone(), request()).await;
                    let before = calls();
                    let new = if native {
                        iceberg_answer(edge.clone(), request()).await
                    } else {
                        iceberg_answer(legacy.clone(), request()).await
                    };
                    check_eq!(
                        old.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                        Some("application/json"),
                        "legacy content type {path} {host}"
                    );
                    check_eq!(
                        new.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                        Some("application/json"),
                        "selected content type {path} {host}"
                    );
                    if native {
                        check_eq!(calls() - before, handler_calls, "refusal handler observation {key} {query}");
                    }
                    check_eq!(old.0, expected, "legacy {path}?{query}: {old:?}");
                    check_eq!(new.0, old.0, "{path}?{query}: {new:?}");
                    check_eq!(new.2, old.2, "complete error JSON {key} {query}");
                    eprintln!("iceberg refusal {path}?{query} {host} {key}: {} {}", new.0, new.2);
                }
                for (key, secret, expected) in [
                    (ROOT, ROOT_SECRET, StatusCode::BAD_REQUEST),
                    ("info-no-policy", USER_SECRET, StatusCode::FORBIDDEN),
                ] {
                    let request = || iceberg_duplicate_query(path, host, key, secret);
                    let old = iceberg_answer(legacy.clone(), request()).await;
                    let before = calls();
                    let new = if native {
                        iceberg_answer(edge.clone(), request()).await
                    } else {
                        iceberg_answer(legacy.clone(), request()).await
                    };
                    check_eq!(
                        old.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                        Some("application/json"),
                        "legacy content type {path} {host}"
                    );
                    check_eq!(
                        new.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                        Some("application/json"),
                        "selected content type {path} {host}"
                    );
                    check_eq!(old.0, expected, "legacy signed duplicate {key}: {old:?}");
                    check_eq!(
                        old.2,
                        serde_json::json!({"error": {
                            "code": expected.as_u16(), "type": if key == ROOT { "BadRequestException" } else { "ForbiddenException" },
                            "message": if key == ROOT { "warehouse query parameter must not be repeated" } else { "Access Denied" }
                        }}),
                        "legacy duplicate complete JSON {key}"
                    );
                    if native {
                        // K-8: strict signature canonicalization rejects this exact duplicate before owned authorization.
                        check_eq!(new.0, StatusCode::BAD_REQUEST, "native duplicate {key}");
                        check_eq!(
                            new.2,
                            serde_json::json!({"error": {
                                "code": 400, "type": "BadRequestException",
                                "message": "The authorization header is malformed; the region is wrong."
                            }}),
                            "native duplicate complete JSON {key}"
                        );
                        check_eq!(calls() - before, 0, "duplicate query cannot reach the native handler");
                    } else {
                        check_eq!(new.2, old.2, "legacy duplicate repeat");
                    }
                    eprintln!(
                        "iceberg signed duplicate {path} {host} {key}: legacy={} selected={} handler_delta={}",
                        old.2,
                        new.2,
                        calls() - before
                    );
                }
                for (index, credential) in sessions.iter().enumerate() {
                    for query in ["", "warehouse="] {
                        let request = || {
                            let mut headers = HeaderMap::new();
                            headers.insert(http::header::HOST, host.parse().unwrap());
                            headers.insert("x-amz-security-token", credential.session_token.parse().unwrap());
                            signed_request_with_headers(
                                Signed::Header,
                                Method::GET,
                                path,
                                query,
                                &credential.access_key,
                                &credential.secret_key,
                                headers,
                            )
                        };
                        let old = iceberg_answer(legacy.clone(), request()).await;
                        let before = calls();
                        let new = if native {
                            iceberg_answer(native_service.clone(), request()).await
                        } else {
                            iceberg_answer(legacy.clone(), request()).await
                        };
                        check_eq!(
                            old.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                            Some("application/json"),
                            "legacy content type {path} {host}"
                        );
                        check_eq!(
                            new.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                            Some("application/json"),
                            "selected content type {path} {host}"
                        );
                        if native {
                            check_eq!(calls() - before, 1, "session reaches owned authorization");
                        }
                        let expected = if index == 1 {
                            StatusCode::FORBIDDEN
                        } else if query.is_empty() {
                            StatusCode::OK
                        } else {
                            StatusCode::BAD_REQUEST
                        };
                        check_eq!(old.0, expected, "legacy session {index} {query}: {old:?}");
                        check_eq!(new.0, old.0, "native session {index} {query}: {new:?}");
                        check_eq!(new.2, old.2, "session {index} complete JSON");
                        eprintln!("iceberg session {index} {path}?{query} {host}: {} {}", new.0, new.2);
                    }
                }
                for query in ["", "warehouse=", "warehouse=a&warehouse=b"] {
                    let request = || {
                        HttpRequest::builder()
                            .uri(format!("{path}?{query}"))
                            .header(http::header::HOST, host)
                            .body(Empty::new())
                            .unwrap()
                    };
                    let old = iceberg_answer(legacy.clone(), request()).await;
                    let before = calls();
                    let new = if native {
                        iceberg_answer(edge.clone(), request()).await
                    } else {
                        iceberg_answer(legacy.clone(), request()).await
                    };
                    check_eq!(
                        old.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                        Some("application/json"),
                        "legacy content type {path} {host}"
                    );
                    check_eq!(
                        new.1.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                        Some("application/json"),
                        "selected content type {path} {host}"
                    );
                    if native {
                        check_eq!(calls() - before, 0, "anonymous request never reaches handler");
                    }
                    check_eq!(old.0, StatusCode::FORBIDDEN);
                    check_eq!(new.0, old.0);
                    check_eq!(
                        old.2,
                        serde_json::json!({"error": {
                            "code": 403, "type": "ForbiddenException", "message": "Signature is required"
                        }}),
                        "legacy anonymous complete JSON"
                    );
                    check_eq!(
                        new.2,
                        serde_json::json!({"error": {
                            "code": 403, "type": "ForbiddenException",
                            "message": if native { "the request is not allowed" } else { "Signature is required" }
                        }}),
                        "selected anonymous complete JSON"
                    );
                    eprintln!("iceberg unsigned {path}?{query} {host}: legacy={} selected={}", old.2, new.2);
                }
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn iceberg_config_owned_legacy_baseline() {
        iceberg_config_contract(false).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn iceberg_config_owned_native_contract() {
        iceberg_config_contract(true).await;
    }

    const CATALOG_READS: [&str; 3] = ["/v3/datausageinfo", "/v4/plugins/catalog", "/v3/module-switches"];

    // Each caller uses a fresh process because ECStore publishes once-only endpoint state.
    async fn admin_reads_contract(use_native: bool, suffixes: &[&str]) {
        let (_env, slot, legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = false;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let mut failures = Vec::new();
        let mut check = |condition: bool, label: String| {
            if !condition {
                failures.push(label);
            }
        };
        for &suffix in suffixes {
            for prefix in ["/rustfs/admin", "/minio/admin"] {
                let path = format!("{prefix}{suffix}");
                for host in ["localhost", "bucket.s3.example.test"] {
                    let root =
                        answer(legacy.clone(), signed(&path, "detail=a%2Fb", host, ROOT, ROOT_SECRET, Signed::Header)).await;
                    check(root.0 == StatusCode::OK, format!("root {path} {host}: {} {:?}", root.0, refusal(&root.2)));
                    let expected: serde_json::Value = serde_json::from_slice(&root.2).unwrap();
                    eprintln!("catalog-baseline {path} {host}: status={} headers={:?} json={expected}", root.0, root.1);
                    if suffix == "/v4/cluster/snapshot" {
                        // This fixture has no scanner publications or deferred work; its event times are unset.
                        let usage = &expected["snapshot"]["components"]["usage"];
                        for field in [
                            "last_dirty_mark_unix_secs",
                            "last_dirty_clear_unix_secs",
                            "last_usage_save_unix_secs",
                            "last_durable_success_unix_secs",
                            "last_publication_unix_secs",
                            "last_deferred_unix_secs",
                        ] {
                            check(usage[field] == serde_json::json!(0), format!("{path}: unset event time {field}"));
                        }
                        check(
                            usage.get("last_success_unix_secs") == Some(&serde_json::Value::Null),
                            format!("{path}: no successful publication time"),
                        );
                        check(
                            usage.get("deferred_age_secs") == Some(&serde_json::Value::Null),
                            format!("{path}: no deferred age"),
                        );
                        // A writable metadata gate has no transition timestamp.
                        let gate = &expected["snapshot"]["pool_meta_write_gate"];
                        check(gate["state"] == "writable", format!("{path}: writable metadata gate"));
                        check(gate.get("sinceUnixSecs").is_none(), format!("{path}: no metadata gate transition time"));
                    }
                    for key in [
                        ROOT,
                        "info-allowed",
                        "usage-allowed",
                        "list-allowed",
                        "info-no-policy",
                        "info-denied",
                        "usage-denied",
                        "list-denied",
                        "storage-allowed",
                    ] {
                        let allowed = key == ROOT
                            || if suffix == "/v3/datausageinfo" {
                                key == "usage-allowed" || key == "list-allowed"
                            } else {
                                key == "info-allowed"
                            };
                        let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
                        let request = || signed(&path, "detail=a%2Fb", host, key, secret, Signed::Header);
                        let old = answer(legacy.clone(), request()).await;
                        let new = if use_native {
                            answer(edge.clone(), request()).await
                        } else {
                            answer(legacy.clone(), request()).await
                        };
                        let label = format!("{key} {path} {host}");
                        if matches!(suffix, "/v4/cluster/snapshot" | "/v4/extensions/catalog") {
                            for failure in admin_wire_failures(&old, &format!("legacy {label}")) {
                                check(false, failure);
                            }
                            for failure in admin_wire_failures(&new, &format!("selected {label}")) {
                                check(false, failure);
                            }
                            if !allowed {
                                check(
                                    snapshot_error_xml(&new.2) == snapshot_error_xml(&old.2),
                                    format!("{label}: complete refusal XML"),
                                );
                            }
                        }
                        let status = if allowed { StatusCode::OK } else { StatusCode::FORBIDDEN };
                        check(
                            old.0 == status && new.0 == status,
                            format!("{label}: status legacy={} selected={}", old.0, new.0),
                        );
                        if allowed && old.0 == status && new.0 == status {
                            check(
                                old.1.get(http::header::CONTENT_TYPE) == new.1.get(http::header::CONTENT_TYPE)
                                    && new.1[http::header::CONTENT_TYPE] == "application/json",
                                format!("{label}: content type"),
                            );
                            check(new.1.get("x-request-id").is_some_and(|v| v == REQUEST_ID), format!("{label}: request id"));
                            let old: serde_json::Value = serde_json::from_slice(&old.2).unwrap();
                            let new: serde_json::Value = serde_json::from_slice(&new.2).unwrap();
                            check(
                                old == expected && new == expected,
                                format!("{label}: complete JSON old={old} new={new} root={expected}"),
                            );
                        } else if !allowed {
                            check(
                                refusal(&old.2).0 == "AccessDenied" && refusal(&new.2) == refusal(&old.2),
                                format!("{label}: refusal"),
                            );
                        }
                    }
                    for (label, key, secret, anonymous, form, code) in [
                        ("disabled", "info-disabled", USER_SECRET, false, Signed::Header, "InvalidAccessKeyId"),
                        (
                            "unknown",
                            "missing-catalog-user",
                            USER_SECRET,
                            false,
                            Signed::Header,
                            "InvalidAccessKeyId",
                        ),
                        (
                            "bad-signature",
                            ROOT,
                            "wrong-catalog-secret",
                            false,
                            Signed::Header,
                            "SignatureDoesNotMatch",
                        ),
                        ("anonymous", ROOT, ROOT_SECRET, true, Signed::Header, "AccessDenied"),
                        ("presigned", ROOT, ROOT_SECRET, false, Signed::Query, "AccessDenied"),
                    ] {
                        let request = || {
                            if anonymous {
                                HttpRequest::builder()
                                    .method(Method::GET)
                                    .uri(&path)
                                    .header("host", host)
                                    .header("x-request-id", REQUEST_ID)
                                    .body(Empty::new())
                                    .unwrap()
                            } else {
                                signed(&path, "", host, key, secret, form)
                            }
                        };
                        let old = answer(legacy.clone(), request()).await;
                        let new = if use_native {
                            answer(edge.clone(), request()).await
                        } else {
                            answer(legacy.clone(), request()).await
                        };
                        eprintln!(
                            "catalog-compare {label} {path} {host}: legacy={} {:?}, selected={} {:?}",
                            old.0,
                            refusal(&old.2),
                            new.0,
                            refusal(&new.2)
                        );
                        if matches!(suffix, "/v4/cluster/snapshot" | "/v4/extensions/catalog") {
                            for failure in admin_wire_failures(&old, &format!("legacy {label} {path} {host}")) {
                                check(false, failure);
                            }
                            for failure in admin_wire_failures(&new, &format!("selected {label} {path} {host}")) {
                                check(false, failure);
                            }
                            if use_native {
                                let expected_xml = if label == "presigned" {
                                    check(
                                        serde_json::from_slice::<serde_json::Value>(&old.2).unwrap() == expected,
                                        format!("{path}: complete legacy presigned JSON"),
                                    );
                                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>AccessDenied</Code><Message>the request is not allowed</Message></Error>".to_owned()
                                } else {
                                    let old_xml = snapshot_error_xml(&old.2);
                                    match label {
                                        "anonymous" => old_xml.replacen(
                                            "<Message>Signature is required</Message>",
                                            "<Message>the request is not allowed</Message>",
                                            1,
                                        ),
                                        "disabled" => old_xml.replacen(
                                            "<Message>check key failed</Message>",
                                            "<Message>The Access Key Id you provided does not exist in our records.</Message>",
                                            1,
                                        ),
                                        _ => old_xml,
                                    }
                                };
                                check(
                                    snapshot_error_xml(&new.2) == expected_xml,
                                    format!("{label} {path}: complete refusal XML"),
                                );
                            } else if label != "presigned" {
                                check(
                                    snapshot_error_xml(&new.2) == snapshot_error_xml(&old.2),
                                    format!("{label} {path}: complete baseline XML"),
                                );
                            }
                        }
                        let legacy_status = if label == "presigned" {
                            StatusCode::OK
                        } else {
                            StatusCode::FORBIDDEN
                        };
                        check(old.0 == legacy_status, format!("{label} {path}: legacy status {}", old.0));
                        if use_native {
                            check(
                                new.0 == StatusCode::FORBIDDEN && refusal(&new.2).0 == code,
                                format!("{label} {path}: native status/code {} {:?}", new.0, refusal(&new.2)),
                            );
                            match label {
                                "disabled" | "anonymous" => {
                                    let (old_message, new_message) = if label == "disabled" {
                                        ("check key failed", "The Access Key Id you provided does not exist in our records.")
                                    } else {
                                        ("Signature is required", "the request is not allowed")
                                    };
                                    check(
                                        refusal(&old.2) == (code.to_owned(), old_message.to_owned())
                                            && refusal(&new.2) == (code.to_owned(), new_message.to_owned()),
                                        format!("{label} {path} {host}: exact refusal messages"),
                                    );
                                }
                                "presigned" => check(
                                    refusal(&old.2) == (String::new(), String::new())
                                        && refusal(&new.2)
                                            == ("AccessDenied".to_owned(), "the request is not allowed".to_owned()),
                                    format!("{label} {path} {host}: admin signature floor"),
                                ),
                                _ => check(refusal(&old.2) == refusal(&new.2), format!("{label} {path}: exact refusal")),
                            }
                        } else {
                            check(
                                old.0 == new.0 && refusal(&old.2) == refusal(&new.2),
                                format!("{label} {path}: baseline repeat"),
                            );
                        }
                    }
                    for query in ["lambdaArn=arn", "lambdaArn=", "lambdaArn"] {
                        let request = || signed(&path, query, host, ROOT, ROOT_SECRET, Signed::Header);
                        let old = answer(legacy.clone(), request()).await;
                        let new = if use_native {
                            answer(edge.clone(), request()).await
                        } else {
                            answer(legacy.clone(), request()).await
                        };
                        check(
                            old.0 != StatusCode::OK && old.0 == new.0 && refusal(&old.2) == refusal(&new.2),
                            format!("{path}?{query} {host}: lambda precedence"),
                        );
                    }
                    for (method, tail) in [
                        (Method::PUT, ""),
                        (Method::POST, ""),
                        (Method::HEAD, ""),
                        (Method::GET, "/"),
                        (Method::GET, "-neighbor"),
                    ] {
                        let target = format!("{path}{tail}");
                        let request = || {
                            let mut headers = HeaderMap::new();
                            headers.insert(http::header::HOST, host.parse().unwrap());
                            signed_request_with_headers(Signed::Header, method.clone(), &target, "", ROOT, ROOT_SECRET, headers)
                        };
                        let old = answer(legacy.clone(), request()).await;
                        let new = if use_native {
                            answer(edge.clone(), request()).await
                        } else {
                            answer(legacy.clone(), request()).await
                        };
                        eprintln!(
                            "catalog-neighbor {method} {target} {host}: legacy={} {:?}, selected={} {:?}",
                            old.0,
                            refusal(&old.2),
                            new.0,
                            refusal(&new.2)
                        );
                        // Adjacent routes now reach the control-plane host, whose error document
                        // differs from legacy's only by the line break after the declaration.
                        check(
                            old.0 == new.0 && snapshot_error_xml(&old.2) == snapshot_error_xml(&new.2),
                            format!("{method} {target} {host}: adjacent route"),
                        );
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn native_admin_catalog_reads_legacy_baseline() {
        admin_reads_contract(false, &CATALOG_READS).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn native_admin_catalog_reads_real_signature_iam_and_wire() {
        admin_reads_contract(true, &CATALOG_READS).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn native_admin_extensions_catalog_legacy_baseline() {
        admin_reads_contract(false, &["/v4/extensions/catalog"]).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn native_admin_extensions_catalog_real_signature_iam_and_wire() {
        admin_reads_contract(true, &["/v4/extensions/catalog"]).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn native_admin_cluster_snapshot_legacy_baseline() {
        admin_reads_contract(false, &["/v4/cluster/snapshot"]).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn native_admin_cluster_snapshot_real_signature_iam_and_wire() {
        admin_reads_contract(true, &["/v4/cluster/snapshot"]).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn native_admin_cluster_snapshot_unsigned_before_body() {
        admin_unsigned_before_body("/v4/cluster/snapshot").await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn native_admin_extensions_catalog_unsigned_before_body() {
        admin_unsigned_before_body("/v4/extensions/catalog").await;
    }

    async fn admin_unsigned_before_body(suffix: &str) {
        let (_env, slot, legacy) = admin_fixture().await;
        let native = GatewayEdgeService(GatewayStack::assemble_admin(assembly(slot)).unwrap());
        let payload = Bytes::from_static(b"admin body must remain unread");
        let (sender, body, read, _dropped) = tracked_request_body();
        sender.send(payload.clone()).unwrap();
        drop(sender);
        assert_eq!(body.collect().await.unwrap().to_bytes(), payload);
        assert_eq!(read.load(Ordering::SeqCst), payload.len(), "body observer positive control");
        for prefix in ["/rustfs/admin", "/minio/admin"] {
            let path = format!("{prefix}{suffix}");
            for host in ["localhost", "bucket.s3.example.test"] {
                let signed = answer(native.clone(), signed(&path, "", host, ROOT, ROOT_SECRET, Signed::Header)).await;
                assert_eq!(signed.0, StatusCode::OK, "signed handler control");
                let (sender, body, read, _dropped) = tracked_request_body();
                sender.send(payload.clone()).unwrap();
                drop(sender);
                let request = HttpRequest::builder()
                    .uri(&path)
                    .header("host", host)
                    .header("x-request-id", REQUEST_ID)
                    .body(body)
                    .unwrap();
                let response = answer(native.clone(), request).await;
                let old = answer(
                    legacy.clone(),
                    HttpRequest::builder()
                        .uri(&path)
                        .header("host", host)
                        .header("x-request-id", REQUEST_ID)
                        .body(Empty::new())
                        .unwrap(),
                )
                .await;
                assert!(admin_wire_failures(&old, "legacy unsigned body observer").is_empty());
                assert!(admin_wire_failures(&response, "native unsigned body observer").is_empty());
                assert_eq!(
                    snapshot_error_xml(&response.2),
                    snapshot_error_xml(&old.2).replacen(
                        "<Message>Signature is required</Message>",
                        "<Message>the request is not allowed</Message>",
                        1
                    )
                );
                eprintln!(
                    "snapshot-unsigned {path} {host}: status={} headers={:?} body={}",
                    response.0,
                    response.1,
                    String::from_utf8_lossy(&response.2)
                );
                assert_eq!(response.0, StatusCode::FORBIDDEN);
                assert_eq!(refusal(&response.2), ("AccessDenied".to_owned(), "the request is not allowed".to_owned()));
                assert_eq!(read.load(Ordering::SeqCst), 0, "unsigned body must remain unread");
            }
        }
    }

    const SYSTEM_READS: [(&str, &str); 3] = [
        ("/v3/storageinfo", "storage"),
        ("/v4/runtime/capabilities", "info"),
        ("/v3/object-data-cache/stats", "info"),
    ];

    async fn owned_system_read(path: &str, key: &str, secret: &str) -> rustfs_s3_types::S3Result<(StatusCode, HeaderMap, Bytes)> {
        use crate::admin::handlers::object_data_cache::ObjectDataCacheStatsHandler;
        use crate::admin::handlers::system::{RuntimeCapabilitiesHandler, StorageInfoHandler};
        use crate::admin::operation::{Operation as _, test_support::TestRequest};
        let request = TestRequest::new(Method::GET, format!("{path}?detail=a%2Fb"))
            .credentials(key, secret, None)
            .build();
        let response = if path.ends_with("/storageinfo") {
            StorageInfoHandler {}.call(request, matchit::Params::new()).await?
        } else if path.ends_with("/capabilities") {
            RuntimeCapabilitiesHandler {}.call(request, matchit::Params::new()).await?
        } else {
            ObjectDataCacheStatsHandler {}.call(request, matchit::Params::new()).await?
        };
        let (status, headers, body) = response.into_parts();
        Ok((status, headers, body.collect().await.unwrap().to_bytes()))
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn native_admin_system_reads_owned_and_legacy_baseline() {
        let (_env, _slot, legacy) = admin_fixture().await;
        for (suffix, family) in SYSTEM_READS {
            for prefix in ["/rustfs/admin", "/minio/admin"] {
                let path = format!("{prefix}{suffix}");
                for key in [
                    ROOT,
                    "info-allowed",
                    "storage-allowed",
                    "info-no-policy",
                    "info-denied",
                    "storage-denied",
                ] {
                    let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
                    let allowed = key == ROOT || key == format!("{family}-allowed");
                    let old =
                        answer(legacy.clone(), signed(&path, "detail=a%2Fb", "localhost", key, secret, Signed::Header)).await;
                    let owned = owned_system_read(&path, key, secret).await;
                    if allowed {
                        assert_eq!(old.0, StatusCode::OK, "{key} {path}: {:?}", refusal(&old.2));
                        let owned = owned.unwrap();
                        assert_eq!(owned.0, old.0, "{key} {path}");
                        assert_eq!(owned.1[http::header::CONTENT_TYPE], old.1[http::header::CONTENT_TYPE]);
                        let old: serde_json::Value = serde_json::from_slice(&old.2).unwrap();
                        let owned: serde_json::Value = serde_json::from_slice(&owned.2).unwrap();
                        assert_eq!(owned, old, "{key} {path}");
                        if family == "storage" {
                            assert_eq!(owned.get("info").is_some(), prefix == "/rustfs/admin");
                            assert_eq!(owned.get("admin_discovery").is_some(), prefix == "/rustfs/admin");
                        }
                    } else {
                        assert_eq!(old.0, StatusCode::FORBIDDEN, "{key} {path}");
                        assert_eq!(refusal(&old.2).0, "AccessDenied", "{key} {path}");
                        let error = owned.unwrap_err();
                        assert_eq!(error.code().as_str(), "AccessDenied", "{key} {path}");
                    }
                }
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn native_admin_system_reads_real_signature_iam_and_wire() {
        let (_env, slot, legacy) = admin_fixture().await;
        let native = GatewayEdgeService(GatewayStack::assemble_admin(assembly(slot.clone())).unwrap());
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = false;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let mut failures = Vec::new();
        let mut check = |condition: bool, label: String| {
            if !condition {
                failures.push(label);
            }
        };
        for (suffix, family) in SYSTEM_READS {
            for prefix in ["/rustfs/admin", "/minio/admin"] {
                let path = format!("{prefix}{suffix}");
                for host in ["localhost", "bucket.s3.example.test"] {
                    for key in [
                        ROOT,
                        "info-allowed",
                        "storage-allowed",
                        "info-no-policy",
                        "info-denied",
                        "storage-denied",
                    ] {
                        let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
                        let allowed = key == ROOT || key == format!("{family}-allowed");
                        let old = answer(legacy.clone(), signed(&path, "detail=a%2Fb", host, key, secret, Signed::Header)).await;
                        let new = answer(edge.clone(), signed(&path, "detail=a%2Fb", host, key, secret, Signed::Header)).await;
                        let label = format!("{key} {host} {path}");
                        let expected = if allowed { StatusCode::OK } else { StatusCode::FORBIDDEN };
                        check(
                            old.0 == expected && new.0 == expected,
                            format!("{label}: status legacy={} native={}", old.0, new.0),
                        );
                        if allowed && old.0 == expected && new.0 == expected {
                            check(
                                old.1.get(http::header::CONTENT_TYPE) == new.1.get(http::header::CONTENT_TYPE)
                                    && new.1[http::header::CONTENT_TYPE] == "application/json",
                                format!("{label}: content type"),
                            );
                            check(
                                new.1.get("x-request-id").is_some_and(|value| value == REQUEST_ID),
                                format!("{label}: request id"),
                            );
                            let old: serde_json::Value = serde_json::from_slice(&old.2).unwrap();
                            let new: serde_json::Value = serde_json::from_slice(&new.2).unwrap();
                            check(new == old, format!("{label}: complete JSON legacy={old} native={new}"));
                            if family == "storage" {
                                check(
                                    new.get("info").is_some() == (prefix == "/rustfs/admin")
                                        && new.get("admin_discovery").is_some() == (prefix == "/rustfs/admin"),
                                    format!("{label}: raw alias"),
                                );
                            }
                        } else if !allowed {
                            check(
                                refusal(&old.2).0 == "AccessDenied" && refusal(&new.2) == refusal(&old.2),
                                format!("{label}: refusal"),
                            );
                        }
                    }
                    for (label, key, secret, anonymous, malformed, form, code) in [
                        (
                            "unknown",
                            "missing-system-user",
                            USER_SECRET,
                            false,
                            false,
                            Signed::Header,
                            "InvalidAccessKeyId",
                        ),
                        (
                            "disabled",
                            "info-disabled",
                            USER_SECRET,
                            false,
                            false,
                            Signed::Header,
                            "InvalidAccessKeyId",
                        ),
                        (
                            "bad-signature",
                            ROOT,
                            "wrong-system-secret",
                            false,
                            false,
                            Signed::Header,
                            "SignatureDoesNotMatch",
                        ),
                        ("anonymous", ROOT, ROOT_SECRET, true, false, Signed::Header, "AccessDenied"),
                        ("malformed", ROOT, ROOT_SECRET, false, true, Signed::Header, "InvalidRequest"),
                        ("presigned", ROOT, ROOT_SECRET, false, false, Signed::Query, "AccessDenied"),
                    ] {
                        let request = || {
                            if anonymous || malformed {
                                let mut builder = HttpRequest::builder().method(Method::GET).uri(&path).header("host", host);
                                if malformed {
                                    builder = builder.header("authorization", "invalid");
                                }
                                builder.body(Empty::new()).unwrap()
                            } else {
                                signed(&path, "", host, key, secret, form)
                            }
                        };
                        let old = answer(legacy.clone(), request()).await;
                        let new = answer(native.clone(), request()).await;
                        eprintln!(
                            "system-compare {label} {path} {host}: legacy={} {:?}, native={} {:?}",
                            old.0,
                            refusal(&old.2),
                            new.0,
                            refusal(&new.2)
                        );
                        check(
                            new.0
                                == if malformed {
                                    StatusCode::BAD_REQUEST
                                } else {
                                    StatusCode::FORBIDDEN
                                },
                            format!("{label} {path}: native status {}", new.0),
                        );
                        check(refusal(&new.2).0 == code, format!("{label} {path}: native code {:?}", refusal(&new.2)));
                        let messages = match label {
                            "disabled" => {
                                Some(("check key failed", "The Access Key Id you provided does not exist in our records."))
                            }
                            "anonymous" => Some(("Signature is required", "the request is not allowed")),
                            _ => None,
                        };
                        if let Some((old_message, new_message)) = messages {
                            check(
                                old.0 == StatusCode::FORBIDDEN
                                    && new.0 == old.0
                                    && refusal(&old.2) == (code.to_owned(), old_message.to_owned())
                                    && refusal(&new.2) == (code.to_owned(), new_message.to_owned()),
                                format!("{label} {path} {host}: exact refusal messages"),
                            );
                        } else if label == "presigned" {
                            check(
                                old.0 == StatusCode::OK
                                    && refusal(&old.2) == (String::new(), String::new())
                                    && refusal(&new.2) == ("AccessDenied".to_owned(), "the request is not allowed".to_owned()),
                                format!("{label} {path} {host}: admin signature floor"),
                            );
                        } else {
                            check(
                                new.0 == old.0 && refusal(&new.2) == refusal(&old.2),
                                format!("{label} {path}: legacy refusal"),
                            );
                        }
                    }
                }
                for (client, peer, allowed) in [
                    ("10.8.7.6:7890", "203.0.113.9:4567", true),
                    ("203.0.113.9:7890", "10.8.7.6:4567", false),
                ] {
                    let key = format!("{family}-proxy");
                    let request = || {
                        let mut request = signed(&path, "", "localhost", &key, USER_SECRET, Signed::Header);
                        request.extensions_mut().insert(Some(RemoteAddr(peer.parse().unwrap())));
                        request
                            .extensions_mut()
                            .insert(rustfs_trusted_proxies::ClientInfo::direct(client.parse().unwrap()));
                        request
                    };
                    let old = answer(legacy.clone(), request()).await;
                    let new = answer(native.clone(), request()).await;
                    let expected = if allowed { StatusCode::OK } else { StatusCode::FORBIDDEN };
                    check(
                        old.0 == expected && new.0 == expected,
                        format!("{path}: source IP {client} peer {peer}: legacy={} native={}", old.0, new.0),
                    );
                    if !allowed {
                        check(refusal(&old.2) == refusal(&new.2), format!("{path}: source refusal"));
                    }
                }
                for query in ["lambdaArn=arn", "lambdaArn=", "lambdaArn"] {
                    let old = answer(
                        legacy.clone(),
                        signed(&path, query, "bucket.s3.example.test", ROOT, ROOT_SECRET, Signed::Header),
                    )
                    .await;
                    let new = answer(
                        edge.clone(),
                        signed(&path, query, "bucket.s3.example.test", ROOT, ROOT_SECRET, Signed::Header),
                    )
                    .await;
                    check(
                        old.0 != StatusCode::OK && new.0 == old.0 && refusal(&new.2) == refusal(&old.2),
                        format!("{path}?{query}: object lambda priority"),
                    );
                }
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn native_admin_real_iam_and_legacy_contract() {
        let (_env, slot, legacy) = admin_fixture().await;
        let native = GatewayEdgeService(GatewayStack::assemble_admin(assembly(slot.clone())).unwrap());
        let mut failures = Vec::new();
        let mut check = |condition: bool, label: String| {
            if !condition {
                failures.push(label);
            }
        };

        // Obtain the legacy refusals through its actual authenticator and router.
        for (label, key, secret, anonymous, malformed, expected_code) in [
            ("no-policy", "info-no-policy", USER_SECRET, false, false, "AccessDenied"),
            ("unrelated", "info-unrelated", USER_SECRET, false, false, "AccessDenied"),
            ("explicit-deny", "info-denied", USER_SECRET, false, false, "AccessDenied"),
            ("disabled", "info-disabled", USER_SECRET, false, false, "InvalidAccessKeyId"),
            ("unknown", "info-unknown", USER_SECRET, false, false, "InvalidAccessKeyId"),
            ("bad-signature", ROOT, "wrong-admin-secret", false, false, "SignatureDoesNotMatch"),
            ("anonymous", ROOT, ROOT_SECRET, true, false, "AccessDenied"),
            ("malformed", ROOT, ROOT_SECRET, false, true, "InvalidRequest"),
        ] {
            for path in ["/rustfs/admin/v3/info", "/minio/admin/v3/info"] {
                for host in ["localhost", "bucket.s3.example.test"] {
                    let request = || {
                        if anonymous || malformed {
                            let mut builder = HttpRequest::builder()
                                .method(Method::GET)
                                .uri(path)
                                .header("host", host)
                                .header("x-request-id", REQUEST_ID);
                            if malformed {
                                builder = builder.header("authorization", "invalid");
                            }
                            builder.body(Empty::new()).unwrap()
                        } else {
                            signed(path, "", host, key, secret, Signed::Header)
                        }
                    };
                    let old = answer(legacy.clone(), request()).await;
                    let new = answer(native.clone(), request()).await;
                    let old_error = refusal(&old.2);
                    let new_error = refusal(&new.2);
                    eprintln!(
                        "admin-compare {label} {host} {path}: legacy={} {:?}, native={} {:?}",
                        old.0, old_error, new.0, new_error
                    );
                    check(old_error.0 == expected_code, format!("legacy {label}: {:?}", old_error));
                    let native_message = match label {
                        "disabled" => "The Access Key Id you provided does not exist in our records.",
                        "anonymous" => "the request is not allowed",
                        _ => old_error.1.as_str(),
                    };
                    if label == "disabled" {
                        check(old_error.1 == "check key failed", "legacy disabled message".to_owned());
                    }
                    if label == "anonymous" {
                        check(old_error.1 == "Signature is required", "legacy anonymous message".to_owned());
                    }
                    check(
                        new.0 == old.0 && new_error.0 == old_error.0 && new_error.1 == native_message,
                        format!(
                            "refusal {label} {host} {path}: legacy={} {:?}, native={} {:?}",
                            old.0, old_error, new.0, new_error
                        ),
                    );
                }
            }
        }

        for key in [ROOT, "info-allowed"] {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            for path in ["/rustfs/admin/v3/info", "/minio/admin/v3/info"] {
                for host in ["localhost", "bucket.s3.example.test"] {
                    for query in ["", "detail=1"] {
                        let old = answer(legacy.clone(), signed(path, query, host, key, secret, Signed::Header)).await;
                        let new = answer(native.clone(), signed(path, query, host, key, secret, Signed::Header)).await;
                        let label = format!("success {key} {host} {path}?{query}");
                        check(old.0 == StatusCode::OK, format!("{label}: legacy status {}", old.0));
                        check(new.0 == StatusCode::OK, format!("{label}: native status {}", new.0));
                        if old.0 != StatusCode::OK || new.0 != StatusCode::OK {
                            continue;
                        }
                        check(
                            new.1.get(http::header::CONTENT_TYPE) == old.1.get(http::header::CONTENT_TYPE)
                                && new.1[http::header::CONTENT_TYPE] == "application/json",
                            format!("{label}: content type"),
                        );
                        check(
                            old.1.get("x-request-id").is_some_and(|value| value == REQUEST_ID)
                                && new.1.get("x-request-id").is_some_and(|value| value == REQUEST_ID),
                            format!("{label}: request id"),
                        );
                        let old: serde_json::Value = serde_json::from_slice(&old.2).unwrap();
                        let new: serde_json::Value = serde_json::from_slice(&new.2).unwrap();
                        let minio = path.starts_with("/minio/");
                        check(
                            new.get("info").is_some() != minio && new.get("admin_discovery").is_some() != minio,
                            format!("{label}: raw alias response shape"),
                        );
                        let old = if minio { &old } else { &old["info"] };
                        let new = if minio { &new } else { &new["info"] };
                        check(
                            new["pools"].as_object().is_some_and(|pools| pools.contains_key("0")),
                            format!("{label}: pool topology"),
                        );
                        check(
                            old["pools"].as_object().map(|pools| pools.keys().collect::<Vec<_>>())
                                == new["pools"].as_object().map(|pools| pools.keys().collect::<Vec<_>>()),
                            format!("{label}: legacy pool identities"),
                        );
                        // Pool identities are stable; uptime, usage and timestamps are not compared.
                    }
                }
            }
        }
        for (client, peer, allowed) in [
            ("10.8.7.6:7890", "203.0.113.9:4567", true),
            ("203.0.113.9:7890", "10.8.7.6:4567", false),
        ] {
            let request = || {
                let mut request = signed("/rustfs/admin/v3/info", "", "localhost", "info-proxy", USER_SECRET, Signed::Header);
                request.extensions_mut().insert(Some(RemoteAddr(peer.parse().unwrap())));
                request
                    .extensions_mut()
                    .insert(rustfs_trusted_proxies::ClientInfo::direct(client.parse().unwrap()));
                request
            };
            let old = answer(legacy.clone(), request()).await;
            let new = answer(native.clone(), request()).await;
            let expected = if allowed { StatusCode::OK } else { StatusCode::FORBIDDEN };
            check(
                old.0 == expected && new.0 == expected,
                format!("source IP {client} vs peer {peer}: legacy={} native={}", old.0, new.0),
            );
            if !allowed {
                check(refusal(&new.2) == refusal(&old.2), "source IP refusal parity".to_owned());
            }
        }
        let old = answer(
            legacy.clone(),
            signed("/rustfs/admin/v3/info", "", "localhost", ROOT, ROOT_SECRET, Signed::Query),
        )
        .await;
        let new = answer(
            native.clone(),
            signed("/rustfs/admin/v3/info", "", "localhost", ROOT, ROOT_SECRET, Signed::Query),
        )
        .await;
        eprintln!(
            "admin-compare presigned: legacy={} {:?}, native={} {:?}",
            old.0,
            refusal(&old.2),
            new.0,
            refusal(&new.2)
        );
        check(old.0 == StatusCode::OK && new.0 == StatusCode::FORBIDDEN, "presigned floor".to_owned());
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = false;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let selected = answer(
            edge.clone(),
            signed(
                "/minio/admin/v3/info",
                "detail=1",
                "bucket.s3.example.test",
                ROOT,
                ROOT_SECRET,
                Signed::Header,
            ),
        )
        .await;
        check(
            selected.0 == StatusCode::OK && selected.1.get("x-request-id").is_some_and(|value| value == REQUEST_ID),
            "assembled edge reaches native admin".to_owned(),
        );
        for path in ["/rustfs/admin/v3/info", "/minio/admin/v3/info"] {
            // Duplicate keys and malformed percent escapes cannot be signed by this fixture.
            // Their routing exclusions are exercised by server/stack.rs.
            for query in ["lambdaArn=arn", "lambdaArn=", "lambdaArn"] {
                let old = answer(
                    legacy.clone(),
                    signed(path, query, "bucket.s3.example.test", ROOT, ROOT_SECRET, Signed::Header),
                )
                .await;
                let new = answer(
                    edge.clone(),
                    signed(path, query, "bucket.s3.example.test", ROOT, ROOT_SECRET, Signed::Header),
                )
                .await;
                check(
                    old.0 != StatusCode::OK && old.0 == new.0 && refusal(&old.2) == refusal(&new.2),
                    format!(
                        "object lambda priority {path}?{query}: legacy={} {:?} selected={} {:?}",
                        old.0,
                        refusal(&old.2),
                        new.0,
                        refusal(&new.2)
                    ),
                );
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }
}

mod native_console_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tower::ServiceExt;

    #[tokio::test]
    async fn native_console_route_contract() {
        use http_body_util::BodyExt;
        let target = format!("{}/route-fixture.txt", crate::server::console_prefix());
        let (service, calls) = edge(true);
        let response = service.oneshot(console_request(Method::GET, &target, false)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get(http::header::CONTENT_TYPE).unwrap(), "text/plain");
        assert_eq!(response.headers().get(http::header::CONTENT_LENGTH).unwrap(), "28");
        assert_eq!(
            response.into_body().collect().await.unwrap().to_bytes().as_ref(),
            b"console-route-static-content"
        );
        assert_eq!(counts(&calls), [0, 0, 1]);
        public_static_uses_native_console_without_gateway_s3_calls().await;
        neighboring_prefixes_admin_sts_s3_and_console_extension_queries_are_excluded().await;
        disabled_console_keeps_static_requests_off_the_native_console().await;
    }

    fn console_request(method: Method, target: &str, malformed_auth: bool) -> HttpRequest<Empty<Bytes>> {
        let mut builder = HttpRequest::builder().method(method).uri(target).header("host", "localhost");
        if malformed_auth {
            builder = builder.header(http::header::AUTHORIZATION, "invalid");
        }
        builder.body(Empty::new()).expect("static request")
    }

    fn static_console_cases() -> [(Method, String); 5] {
        let prefix = crate::server::console_prefix();
        [
            (Method::GET, format!("{prefix}/index.html")),
            (Method::HEAD, format!("{prefix}/index.html")),
            (Method::OPTIONS, format!("{prefix}/index.html")),
            (Method::GET, "/favicon.ico".to_owned()),
            (Method::GET, format!("{prefix}/missing-static-file.js")),
        ]
    }

    async fn static_response_body(response: Response<EdgeBody>, method: &Method, target: &str) -> Bytes {
        use http_body_util::BodyExt;
        let (fixture, content_type): (&[u8], &str) = if target == "/favicon.ico" {
            (include_bytes!("../../tests/fixtures/native-console/favicon.ico"), "image/x-icon")
        } else {
            (include_bytes!("../../tests/fixtures/native-console/index.html"), "text/html")
        };
        assert_eq!(response.status(), StatusCode::OK, "{method} {target}");
        if method == Method::OPTIONS {
            assert_eq!(
                response.headers().get("access-control-allow-methods").unwrap(),
                "GET,POST,PUT,DELETE,OPTIONS"
            );
            assert_eq!(response.headers().get("access-control-allow-headers").unwrap(), "*");
            assert!(response.headers().get(http::header::CONTENT_TYPE).is_none());
            assert!(response.headers().get(http::header::CONTENT_LENGTH).is_none());
        } else {
            assert_eq!(response.headers().get(http::header::CONTENT_TYPE).unwrap(), content_type);
            assert_eq!(
                response
                    .headers()
                    .get(http::header::CONTENT_LENGTH)
                    .unwrap()
                    .to_str()
                    .unwrap(),
                fixture.len().to_string()
            );
        }
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let expected = if method == Method::HEAD || method == Method::OPTIONS {
            b"".as_slice()
        } else {
            fixture
        };
        assert_eq!(body.as_ref(), expected, "{method} {target}");
        body
    }

    type Probe = tower::util::BoxCloneService<HttpRequest<Empty<Bytes>>, Response<EdgeBody>, EdgeError>;

    fn counted<S>(inner: S, calls: Arc<AtomicUsize>) -> Probe
    where
        S: Service<HttpRequest<Empty<Bytes>>, Response = Response<EdgeBody>, Error = EdgeError> + Clone + Send + 'static,
        S::Future: Send + 'static,
    {
        Probe::new(tower::service_fn(move |request| {
            calls.fetch_add(1, Ordering::SeqCst);
            inner.clone().oneshot(request)
        }))
    }

    fn answering(status: StatusCode) -> Probe {
        Probe::new(tower::service_fn(move |_| async move {
            Ok::<_, EdgeError>(Response::builder().status(status).body(EdgeBody::default()).unwrap())
        }))
    }

    /// The stack with probes for the control plane (`ACCEPTED`) and the gateway S3 service
    /// (`IM_A_TEAPOT`); `calls` counts the control plane, the gateway and the native console.
    fn edge(enabled: bool) -> (S3StackService<Probe, Probe>, [Arc<AtomicUsize>; 3]) {
        let calls = std::array::from_fn(|_| Arc::new(AtomicUsize::new(0)));
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = enabled;
        let control_plane = counted(answering(StatusCode::ACCEPTED), calls[0].clone());
        let gateway = counted(answering(StatusCode::IM_A_TEAPOT), calls[1].clone());
        let console = NativeConsoleEdgeService::for_config(&config, ServerContextSlot::new())
            .map(|service| counted(service, calls[2].clone()));
        let edge = S3StackService::new(gateway)
            .with_native_console(console)
            .with_control_plane(Some(control_plane));
        (edge, calls)
    }

    fn counts(calls: &[Arc<AtomicUsize>; 3]) -> [usize; 3] {
        std::array::from_fn(|i| calls[i].load(Ordering::SeqCst))
    }

    async fn public_static_uses_native_console_without_gateway_s3_calls() {
        let (service, calls) = edge(true);
        for malformed_auth in [false, true] {
            for (method, target) in static_console_cases() {
                let actual = service
                    .clone()
                    .oneshot(console_request(method.clone(), &target, malformed_auth))
                    .await
                    .unwrap();
                static_response_body(actual, &method, &target).await;
            }
        }
        let prefix = crate::server::console_prefix();
        let extra = [
            (Method::GET, "/apple-touch-icon.png".to_owned()),
            (Method::GET, format!("{prefix}/index.html?events")),
            (Method::HEAD, format!("{prefix}/index.html?lambdaArn=bad")),
            (Method::GET, "/favicon.ico?lambdaArn=bad".to_owned()),
        ];
        for (method, target) in &extra {
            let actual = service
                .clone()
                .oneshot(console_request(method.clone(), target, false))
                .await
                .unwrap();
            assert_ne!(actual.status(), StatusCode::IM_A_TEAPOT, "{method} {target}");
            assert_ne!(actual.status(), StatusCode::ACCEPTED, "{method} {target}");
        }
        assert_eq!(counts(&calls), [0, 0, static_console_cases().len() * 2 + extra.len()]);
    }

    async fn neighboring_prefixes_admin_sts_s3_and_console_extension_queries_are_excluded() {
        let (service, calls) = edge(true);
        let prefix = crate::server::console_prefix();
        // (method, target, claimed by the control plane, STS form)
        let cases = [
            (Method::GET, format!("{prefix}x/index.html"), false, false),
            (Method::GET, "/favicon.icox".to_owned(), false, false),
            (Method::GET, "/apple-touch-icon.pngx".to_owned(), false, false),
            (Method::GET, "/rustfs/administrator".to_owned(), false, false),
            (Method::GET, "/bucket/key".to_owned(), false, false),
            (Method::PUT, "/bucket/key".to_owned(), false, false),
            (Method::POST, "/".to_owned(), false, false),
            (Method::GET, "/rustfs/admin/v3/info".to_owned(), true, false),
            (Method::GET, "/minio/admin/v3/info".to_owned(), true, false),
            (Method::GET, "/iceberg/v1/config".to_owned(), true, false),
            (Method::POST, "/".to_owned(), true, true),
            (Method::GET, "/favicon.ico?events".to_owned(), true, false),
            (Method::GET, "/favicon.ico?replication-metrics".to_owned(), true, false),
            (Method::GET, format!("{prefix}/index.html?lambdaArn="), true, false),
            (Method::GET, format!("{prefix}/index.html?lambdaArn=bad"), true, false),
            (Method::GET, format!("{prefix}/index.html?lambdaArn=bad&lambdaArn=bad"), true, false),
        ];
        for (method, target, claimed, sts) in &cases {
            for malformed_auth in [false, true] {
                let mut request = console_request(method.clone(), target, malformed_auth);
                if *sts {
                    request.headers_mut().insert(
                        http::header::CONTENT_TYPE,
                        http::HeaderValue::from_static("application/x-www-form-urlencoded"),
                    );
                }
                let actual = service.clone().oneshot(request).await.unwrap();
                let expected = if *claimed {
                    StatusCode::ACCEPTED
                } else {
                    StatusCode::IM_A_TEAPOT
                };
                assert_eq!(actual.status(), expected, "{method} {target} malformed={malformed_auth}");
            }
        }
        let claimed = cases.iter().filter(|case| case.2).count();
        assert_eq!(counts(&calls), [claimed * 2, (cases.len() - claimed) * 2, 0]);
    }

    async fn disabled_console_keeps_static_requests_off_the_native_console() {
        let (service, calls) = edge(false);
        let cases = static_console_cases();
        for (method, target) in &cases {
            for malformed_auth in [false, true] {
                service
                    .clone()
                    .oneshot(console_request(method.clone(), target, malformed_auth))
                    .await
                    .unwrap();
            }
        }
        let [control_plane, gateway, console] = counts(&calls);
        assert_eq!(console, 0);
        assert_eq!(control_plane + gateway, cases.len() * 2);
    }

    #[tokio::test]
    async fn production_s3_stack_reserved_console_contract() {
        use http_body_util::BodyExt;

        let prefix = crate::server::console_prefix();
        let make_assembly = || GatewayAssembly {
            server_ctx: ServerContextSlot::new(),
            root_access_key: "rustfsadmin".to_owned(),
            root_secret_key: "rustfsadmin-secret".to_owned(),
            region: Some("us-east-1".to_owned()),
            server_domains: Vec::new(),
            body_read_timeout: Duration::from_secs(30),
            keystone_auth: None,
        };

        let mut s3_port_config = config::Config::new("127.0.0.1:9000", Vec::new());
        s3_port_config.console_enable = false;
        let s3_port = assemble_s3_stack(&s3_port_config, None, make_assembly()).expect("s3 port stack assembles");

        for target in [
            format!("{prefix}/"),
            format!("{prefix}/index.html?v=1"),
            "/favicon.ico".to_owned(),
        ] {
            let response = s3_port
                .clone()
                .oneshot(console_request(Method::GET, &target, false))
                .await
                .expect("s3 port response");
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "anonymous S3 port {target}");
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let body = String::from_utf8_lossy(&body);
            assert!(
                body.contains("<Code>AccessDenied</Code>"),
                "anonymous S3 port {target} expected AccessDenied XML, got: {body}"
            );
        }

        let mut console_port_config = config::Config::new("127.0.0.1:9001", Vec::new());
        console_port_config.console_enable = true;
        let console_port = assemble_s3_stack(&console_port_config, None, make_assembly()).expect("console port stack assembles");
        let target = format!("{prefix}/index.html");
        let response = console_port
            .oneshot(console_request(Method::GET, &target, false))
            .await
            .expect("console port response");
        static_response_body(response, &Method::GET, &target).await;
    }
}

type RateLimitTestCore = tower::util::BoxCloneService<
    HttpRequest<s3s::Body>,
    Response<crate::server::hybrid::HybridBody<s3s::Body, Empty<Bytes>>>,
    Box<dyn std::error::Error + Send + Sync>,
>;
type RateLimitTestStack = tower::util::BoxCloneService<
    HttpRequest<s3s::Body>,
    Response<
        super::super::layer::ForegroundResponseBody<
            tower_http::body::UnsyncBoxBody<Bytes, Box<dyn std::error::Error + Send + Sync>>,
        >,
    >,
    Box<dyn std::error::Error + Send + Sync>,
>;

fn rate_limited_external_stack(
    peer: SocketAddr,
    proxy_layer: Option<rustfs_trusted_proxies::TrustedProxyLayer>,
    inner: RateLimitTestCore,
) -> RateLimitTestStack {
    use crate::server::rate_limit::RateLimitQuota;

    let readiness = Arc::new(GlobalReadiness::new());
    readiness.mark_stage(rustfs_common::SystemStage::FullReady);
    RateLimitTestStack::new(external_service_stack!(
        inner,
        Some(RemoteAddr(peer)),
        proxy_layer,
        false,
        Some(RateLimitLayer::new(
            Some(RateLimitQuota {
                requests_per_minute: 1,
                burst: 1
            }),
            None,
            vec![]
        )),
        false,
        readiness,
        None::<Arc<rustfs_keystone::KeystoneAuthProvider>>,
        HttpCompressionConfig::default(),
        ServerContextSlot::new(),
        Arc::default()
    ))
}

async fn http_leaf_fixture(control: Arc<HttpLeafTestControl>) -> (ShutdownHandle, SocketAddr) {
    let mut config = config::Config::new("127.0.0.1:0", Vec::new());
    config.console_enable = false;
    let readiness = Arc::new(GlobalReadiness::new());
    readiness.mark_stage(rustfs_common::SystemStage::FullReady);
    start_http_server_inner(&config, readiness, ServerContextSlot::new(), Some(control))
        .await
        .expect("actual production HTTP listener")
}

async fn http_tls_leaf_fixture(control: Arc<HttpLeafTestControl>) -> (ShutdownHandle, SocketAddr, tempfile::TempDir) {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
    let directory = tempfile::TempDir::new().expect("TLS fixture directory");
    let pair = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).expect("TLS fixture certificate");
    std::fs::write(directory.path().join(rustfs_config::RUSTFS_TLS_CERT), pair.cert.pem()).expect("TLS fixture certificate file");
    std::fs::write(directory.path().join(rustfs_config::RUSTFS_TLS_KEY), pair.signing_key.serialize_pem())
        .expect("TLS fixture key file");
    let mut config = config::Config::new("127.0.0.1:0", Vec::new());
    config.console_enable = false;
    config.tls_path = Some(directory.path().to_str().expect("TLS fixture path").to_owned());
    let readiness = Arc::new(GlobalReadiness::new());
    readiness.mark_stage(rustfs_common::SystemStage::FullReady);
    let (shutdown, address) = start_http_server_inner(&config, readiness, ServerContextSlot::new(), Some(control))
        .await
        .expect("actual production TLS listener");
    (shutdown, address, directory)
}

#[tokio::test]
async fn http12_tls_stalled_handshake_retires_before_shutdown_deadline() {
    let control = Arc::new(HttpLeafTestControl::default());
    let (mut shutdown, address, _directory) = http_tls_leaf_fixture(control.clone()).await;
    let socket = TcpStream::connect(address).await.expect("open TCP without a ClientHello");
    let entered = tokio::time::timeout(Duration::from_secs(5), control.tls_handshake_started.cancelled()).await;
    shutdown.signal();
    let timely = tokio::time::timeout(Duration::from_secs(1), shutdown.wait_checked()).await;
    // Always release the peer and join the original owner, including on a regression.
    drop(socket);
    let (timely, joined) = match timely {
        Ok(joined) => (true, joined),
        Err(_) => (false, shutdown.wait_checked().await),
    };
    entered.expect("accepted TLS handshake was actually polled");
    joined.expect("original TLS owner remains joined");
    assert!(timely, "an unestablished TLS peer must not hold the HTTP drain");
    assert!(!control.body_entered.is_cancelled(), "no HTTP request reached a handler");
}

#[tokio::test]
async fn http12_tls_established_h2_response_keeps_graceful_drain() {
    use rustls::pki_types::pem::PemObject;

    let control = Arc::new(HttpLeafTestControl::default());
    let (mut shutdown, address, directory) = http_tls_leaf_fixture(control.clone()).await;
    let mut client = None;
    let observations = async {
        let mut roots = rustls::RootCertStore::empty();
        let certificate = rustls::pki_types::CertificateDer::from_pem_file(directory.path().join(rustfs_config::RUSTFS_TLS_CERT))
            .map_err(Error::other)?;
        roots.add(certificate).map_err(Error::other)?;
        let mut config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![b"h2".to_vec()];
        let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        let stream = connector
            .connect("localhost".try_into().map_err(Error::other)?, TcpStream::connect(address).await?)
            .await?;
        let (mut sender, connection) =
            hyper::client::conn::http2::handshake::<_, _, Empty<Bytes>>(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .map_err(Error::other)?;
        client = Some(tokio::spawn(connection));
        let request = HttpRequest::builder()
            .uri("https://localhost/__http_leaf_hold")
            .body(Empty::new())
            .map_err(Error::other)?;
        let response = tokio::time::timeout(Duration::from_secs(5), sender.send_request(request))
            .await
            .map_err(Error::other)?
            .map_err(Error::other)?;
        tokio::time::timeout(Duration::from_secs(5), control.body_entered.cancelled())
            .await
            .map_err(Error::other)?;
        shutdown.signal();
        let held = tokio::time::timeout(Duration::from_millis(100), shutdown.wait_checked())
            .await
            .is_err();
        control.body_release.cancel();
        tokio::time::timeout(Duration::from_secs(5), response.into_body().collect())
            .await
            .map_err(Error::other)?
            .map_err(Error::other)?;
        drop(sender);
        Ok::<_, Error>(held)
    }
    .await;
    control.body_release.cancel();
    shutdown.signal();
    let joined = shutdown.wait_checked().await;
    if let Some(client) = client {
        client
            .await
            .expect("original TLS client task joined")
            .expect("TLS H2 completed");
    }
    assert!(
        observations.expect("verified TLS H2 observations"),
        "established response must retain its graceful owner"
    );
    joined.expect("TLS response completed before the original shutdown deadline");
}

#[cfg(feature = "http3")]
async fn assert_tls_startup_failure_joins_started_http3_outer(fail: bool) {
    use super::super::tls_material::TlsMaterialError;
    let (shutdown, mut receiver) = tokio::sync::broadcast::channel(1);
    let entered = tokio_util::sync::CancellationToken::new();
    let task_entered = entered.clone();
    let release = tokio_util::sync::CancellationToken::new();
    let task_release = release.clone();
    let actual_outer = tokio::spawn(async move {
        receiver.recv().await.expect("explicit startup stop signal");
        task_entered.cancel();
        task_release.cancelled().await;
        assert!(!fail, "test started H3 outer join failure");
    });
    let mut cleanup = Box::pin(retire_http3_after_tls_startup_failure(
        &shutdown,
        Some(actual_outer),
        TlsMaterialError::ReloadStopping,
    ));
    let pending =
        std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(cleanup.as_mut(), cx).is_pending())).await;
    let signalled = tokio::time::timeout(Duration::from_secs(5), entered.cancelled())
        .await
        .is_ok();
    release.cancel();
    let error = cleanup.await;
    assert!(pending && signalled, "cleanup signals then joins the original held outer task");
    if fail {
        match error {
            TlsMaterialError::ReloadStartupCleanup {
                reload,
                http3_join_error,
            } => {
                assert!(matches!(*reload, TlsMaterialError::ReloadStopping));
                assert!(http3_join_error.is_panic(), "actual secondary JoinError retained");
            }
            _ => panic!("both real startup cleanup errors must survive"),
        }
    } else {
        assert!(
            matches!(error, TlsMaterialError::ReloadStopping),
            "original typed failure retained after successful join"
        );
    }
}

#[cfg(feature = "http3")]
#[tokio::test]
async fn tls_startup_failure_joins_original_started_http3_outer() {
    assert_tls_startup_failure_joins_started_http3_outer(false).await;
}

#[cfg(feature = "http3")]
#[tokio::test]
async fn tls_startup_failure_preserves_both_original_cleanup_errors() {
    assert_tls_startup_failure_joins_started_http3_outer(true).await;
}

#[tokio::test]
async fn http12_actual_h2_held_body_panic_and_deadline_keep_same_join() {
    let control = Arc::new(HttpLeafTestControl::default());
    let (mut shutdown, address) = http_leaf_fixture(control.clone()).await;
    let mut client: Option<tokio::task::JoinHandle<std::result::Result<(), hyper::Error>>> = None;
    let observations = async {
        let stream = TcpStream::connect(address).await?;
        let (mut sender, connection) =
            hyper::client::conn::http2::handshake::<_, _, Empty<Bytes>>(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .map_err(Error::other)?;
        client = Some(tokio::spawn(connection));
        let request = HttpRequest::builder()
            .uri("http://localhost/__http_leaf_hold")
            .body(Empty::new())
            .map_err(Error::other)?;
        let held = tokio::time::timeout(Duration::from_secs(5), sender.send_request(request))
            .await
            .map_err(Error::other)?
            .map_err(Error::other)?;
        tokio::time::timeout(Duration::from_secs(5), control.body_entered.cancelled())
            .await
            .map_err(Error::other)?;
        let panic_response = tokio::time::timeout(Duration::from_secs(5), async {
            let request = HttpRequest::builder()
                .uri("http://localhost/__http_leaf_panic")
                .body(Empty::new())
                .map_err(Error::other)?;
            Ok::<_, Error>(match sender.send_request(request).await {
                Ok(response) => response.into_body().collect().await.is_err(),
                Err(_) => true,
            })
        })
        .await
        .map_err(Error::other)??;
        shutdown.signal();
        tokio::time::timeout(Duration::from_secs(5), control.shutdown_started.cancelled())
            .await
            .map_err(Error::other)?;
        let deadline = control
            .deadline
            .lock()
            .ok_or_else(|| Error::other("missing owner deadline"))?;
        let id = shutdown
            .task_handle
            .as_ref()
            .ok_or_else(|| Error::other("missing original task"))?
            .id();
        let mut observer = Box::pin(shutdown.wait_checked());
        let pending = std::future::poll_fn(|cx| Poll::Ready(observer.as_mut().poll(cx).is_pending())).await;
        drop(observer);
        tokio::time::sleep_until(deadline + Duration::from_millis(1)).await;
        let same = shutdown.task_handle.as_ref().is_some_and(|task| task.id() == id);
        drop(held);
        drop(sender);
        Ok::<_, Error>((panic_response, pending, same))
    }
    .await;
    // Cleanup runs even when a readiness/API observation above failed.
    control.body_release.cancel();
    shutdown.signal();
    let result = shutdown.wait_checked().await;
    let mut client_timely = true;
    if let Some(mut client) = client
        && tokio::time::timeout(Duration::from_secs(5), &mut client).await.is_err()
    {
        client_timely = false;
        let _ = client.await;
    }
    let (panic_response, pending, same) = observations.expect("actual held H2 fixture observations");
    assert!(panic_response && pending && same && client_timely);
    let error = result.expect_err("late scope and actual child panic cannot become success");
    let outcome = error.http12_outcome().expect("retired HTTP12 scope retained on failure");
    assert!(outcome.deadline_missed());
    assert_eq!(outcome.child_failures, 1);
    let panic_id = control.panic_task.lock().expect("actual Hyper stream task id");
    assert_eq!(outcome.first_child_error.as_ref().expect("real JoinError").id(), panic_id);
    let source = std::error::Error::source(&error).expect("typed child source");
    assert_eq!(
        source
            .downcast_ref::<tokio::task::JoinError>()
            .expect("original JoinError type")
            .id(),
        panic_id
    );
    assert!(
        shutdown
            .wait_checked()
            .await
            .expect_err("sticky failure")
            .http12_outcome()
            .expect("same outcome")
            .deadline_missed()
    );
}

#[tokio::test]
async fn http12_actual_early_body_drain_is_owned_until_release() {
    let control = Arc::new(HttpLeafTestControl::default());
    control.hold_drains.store(true, Ordering::Release);
    let (mut shutdown, address) = http_leaf_fixture(control.clone()).await;
    let mut client: Option<TcpStream> = None;
    let mut early_result = None;
    let observation = async {
        client = Some(TcpStream::connect(address).await?);
        client
            .as_mut()
            .ok_or_else(|| Error::other("missing socket"))?
            .write_all(b"PUT /bucket/object HTTP/1.1\r\nHost: localhost\r\nContent-Length: 64\r\n\r\nx")
            .await?;
        tokio::time::timeout(Duration::from_secs(5), control.drain_started.cancelled())
            .await
            .map_err(Error::other)?;
        // Finish the actual raw read before holding its original task tail;
        // an unpolled raw receiver can otherwise keep Hyper's parent alive.
        drop(client.take());
        tokio::time::timeout(Duration::from_secs(5), async {
            control.drain_entered.cancelled().await;
            loop {
                let task_id = *control.connection_task.lock();
                let original_finished = control
                    .connection_abort
                    .lock()
                    .as_ref()
                    .is_some_and(|handle| Some(handle.id()) == task_id && handle.is_finished());
                let actually_reaped = control.tasks.lock().upgrade().is_some_and(|tasks| {
                    let joins = tasks.joins.lock();
                    !joins.handles.iter().any(|handle| Some(handle.id()) == task_id)
                });
                if original_finished && actually_reaped {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .map_err(Error::other)?;
        shutdown.signal();
        tokio::time::timeout(Duration::from_secs(5), async {
            control.shutdown_started.cancelled().await;
            control.graceful_finished.cancelled().await;
        })
        .await
        .map_err(Error::other)?;
        // This borrowed wait is actually polled across a scheduling interval;
        // pending cannot be explained by an unpolled connection/graceful parent.
        let pending_after_scheduling = match tokio::time::timeout(Duration::from_millis(30), shutdown.wait_checked()).await {
            Err(_) => true,
            Ok(result) => {
                early_result = Some(result);
                false
            }
        };
        let drain_still_held = !control.drain_release.is_cancelled() && !control.drain_ended.is_cancelled();
        Ok::<_, Error>((pending_after_scheduling, drain_still_held))
    }
    .await;
    // Every failure path first releases and observes the same original work.
    control.drain_release.cancel();
    drop(client);
    shutdown.signal();
    let owner_ready = if early_result.is_some() {
        // The observer already joined the actual original task in the faulty path.
        Ok(())
    } else {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !shutdown.task_handle.as_ref().is_some_and(|task| task.is_finished()) {
                tokio::task::yield_now().await;
            }
        })
        .await
    };
    let original_deadline = *control.deadline.lock();
    if let Some(deadline) = original_deadline {
        // The real owner observed completion; later Root receipt cannot restart its clock.
        tokio::time::sleep_until(deadline + Duration::from_millis(1)).await;
    }
    let result = match early_result {
        Some(result) => result,
        None => shutdown.wait_checked().await,
    };
    let drain_ended = tokio::time::timeout(Duration::from_secs(5), control.drain_ended.cancelled()).await;
    let (pending_after_scheduling, drain_still_held) = observation.expect("actual connection exit/reap and graceful completion");
    // An ownership red is acceptable only after these independent cleanup
    // and typed-result gates succeeded. Elapsed/unknown must emit no witness.
    assert!(owner_ready.is_ok() && original_deadline.is_some() && drain_ended.is_ok());
    let Ok(crate::server::ShutdownReceipt::Http12ChildrenRetired(outcome)) = result else {
        panic!("actual retired HTTP owner result required");
    };
    assert!(!outcome.deadline_missed(), "Root late receipt must retain the owner's timely observation");
    assert!(
        outcome.verified_scope_complete(),
        "compiled optional features alone cannot create configured instances"
    );
    println!(
        "HTTP_EARLY_DRAIN_OWNER_WITNESS connection_finished_reaped=true graceful_completed=true tail_held={drain_still_held} stop_pending_30ms={pending_after_scheduling} root_joined=true tail_ended=true"
    );
    assert!(
        pending_after_scheduling && drain_still_held,
        "raw drainer must hold stop pending after the original connection and graceful parent have retired"
    );
}

#[tokio::test]
async fn http12_actual_idle_h2_reaps_completed_stream_handles() {
    let control = Arc::new(HttpLeafTestControl::default());
    let (mut shutdown, address) = http_leaf_fixture(control.clone()).await;
    let mut client: Option<tokio::task::JoinHandle<std::result::Result<(), hyper::Error>>> = None;
    let observation = async {
        let stream = TcpStream::connect(address).await?;
        let (mut sender, connection) =
            hyper::client::conn::http2::handshake::<_, _, Empty<Bytes>>(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .map_err(Error::other)?;
        client = Some(tokio::spawn(connection));
        for _ in 0..64 {
            let request = HttpRequest::builder()
                .uri("http://localhost/health/live")
                .body(Empty::new())
                .map_err(Error::other)?;
            tokio::time::timeout(Duration::from_secs(5), async {
                sender
                    .send_request(request)
                    .await
                    .map_err(Error::other)?
                    .into_body()
                    .collect()
                    .await
                    .map_err(Error::other)
            })
            .await
            .map_err(Error::other)??;
        }
        // Keep the actual H2 connection live and submit no further work.
        let idle_reaped = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let connection_id = *control.connection_task.lock();
                let peer_refresh_id = *control.peer_refresh_task.lock();
                let only_original_connection = control.tasks.lock().upgrade().is_some_and(|tasks| {
                    let joins = tasks.joins.lock();
                    let mut connection_handles = joins.handles.iter().filter(|handle| Some(handle.id()) != peer_refresh_id);
                    connection_handles
                        .next()
                        .is_some_and(|handle| Some(handle.id()) == connection_id && !handle.is_finished())
                        && connection_handles.next().is_none()
                });
                if only_original_connection {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok();
        drop(sender);
        Ok::<_, Error>(idle_reaped)
    }
    .await;
    control.body_release.cancel();
    control.drain_release.cancel();
    shutdown.signal();
    let retired = shutdown.wait_checked().await;
    let mut client_timely = true;
    if let Some(mut client) = client
        && tokio::time::timeout(Duration::from_secs(5), &mut client).await.is_err()
    {
        client_timely = false;
        let _ = client.await;
    }
    assert!(
        observation.expect("actual H2 requests"),
        "idle accepted owner must reap its completed stream history"
    );
    assert!(client_timely && matches!(retired, Ok(crate::server::ShutdownReceipt::Http12ChildrenRetired(_))));
}

#[tokio::test]
async fn http12_late_ready_observation_uses_original_deadline() {
    let tasks = HttpTaskExecutor::new();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    tasks.spawn(async move {
        let _ = release_rx.await;
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut drain = Box::pin(retire_http12_children(std::future::ready(()), tasks.clone(), deadline, false, false, 0));
    let pending = std::future::poll_fn(|cx| Poll::Ready(drain.as_mut().poll(cx).is_pending())).await;
    let _ = release_tx.send(());
    let ready = tokio::time::timeout(Duration::from_secs(5), async {
        while !tasks.0.joins.lock().handles.iter().all(tokio::task::JoinHandle::is_finished) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    // The actual original handles are ready; leave the same drain future unpolled.
    tokio::time::sleep_until(deadline + Duration::from_millis(1)).await;
    let outcome = drain.as_mut().await;
    assert!(pending && ready.is_ok());
    assert!(
        outcome.deadline_missed(),
        "timeout_at inner-ready-first must not wash away an unobserved deadline"
    );
    assert_eq!(outcome.child_failures, 0);
    assert!(outcome.first_child_error.is_none());
}

#[tokio::test]
async fn http12_executor_reaps_finished_history_and_retains_first_actual_failure() {
    let tasks = HttpTaskExecutor::new();
    let mut first_id = None;
    let mut bounded = true;
    let mut all_ready = true;
    for index in 0..128 {
        let id = tasks.spawn(async move {
            if index < 4 {
                panic!("expected bounded HTTP task failure");
            }
        });
        if index == 0 {
            first_id = Some(id);
        }
        if tokio::time::timeout(Duration::from_secs(5), async {
            while !tasks.0.joins.lock().handles.iter().all(tokio::task::JoinHandle::is_finished) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_err()
        {
            all_ready = false;
            break;
        }
        tasks.reap_ready();
        bounded &= tasks.0.joins.lock().handles.is_empty();
    }
    let (error, failures) = tasks.join().await;
    assert!(bounded && all_ready, "actual joins finish before asserting bounded history");
    assert_eq!(failures, 4);
    assert_eq!(error.expect("first actual failure retained").id(), first_id.expect("first task id"));
    assert!(tasks.0.joins.lock().handles.is_empty());
}

#[tokio::test]
async fn external_stack_limits_socket_peers_without_trusted_proxies() {
    use crate::server::hybrid::HybridBody;
    use tower::ServiceExt;

    for peer in ["192.0.2.10:51000", "[2001:db8::10]:51000"] {
        let peer: SocketAddr = peer.parse().expect("socket peer");
        for version in [Version::HTTP_11, Version::HTTP_2, Version::HTTP_3] {
            let calls = Arc::new(AtomicUsize::new(0));
            let inner_calls = calls.clone();
            let inner = tower::service_fn(move |request: HttpRequest<s3s::Body>| {
                assert_eq!(
                    request
                        .extensions()
                        .get::<Option<RemoteAddr>>()
                        .copied()
                        .flatten()
                        .map(|addr| addr.0),
                    Some(peer)
                );
                inner_calls.fetch_add(1, Ordering::SeqCst);
                async {
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Response::new(
                        HybridBody::<s3s::Body, Empty<Bytes>>::Rest {
                            rest_body: s3s::Body::empty(),
                        },
                    ))
                }
            });
            let mut service = rate_limited_external_stack(peer, None, RateLimitTestCore::new(inner));

            for (forwarded, expected) in [
                ("203.0.113.1", StatusCode::OK),
                ("203.0.113.2", StatusCode::TOO_MANY_REQUESTS),
            ] {
                let request = HttpRequest::builder()
                    .uri("/bucket/object")
                    .version(version)
                    .header("x-forwarded-for", forwarded)
                    .header("x-real-ip", forwarded)
                    .body(s3s::Body::empty())
                    .expect("request");
                let response = service
                    .ready()
                    .await
                    .expect("service ready")
                    .call(request)
                    .await
                    .expect("response");
                assert_eq!(response.status(), expected, "peer={peer}, version={version:?}");
                if expected == StatusCode::TOO_MANY_REQUESTS {
                    assert!(response.headers().contains_key(http::header::RETRY_AFTER));
                    let body = response.into_body().collect().await.expect("body").to_bytes();
                    assert!(String::from_utf8_lossy(&body).contains("<Code>TooManyRequests</Code>"));
                }
            }
            assert_eq!(calls.load(Ordering::SeqCst), 1, "throttled requests must not reach the inner service");
        }
    }
}

#[tokio::test]
async fn external_stack_limits_validated_proxy_clients_independently() {
    use crate::server::hybrid::HybridBody;
    use rustfs_trusted_proxies::{LegacyTrustedProxyLayer, TrustedProxy, TrustedProxyConfig, TrustedProxyLayer, ValidationMode};
    use tower::ServiceExt;

    let peer: SocketAddr = "192.0.2.100:51000".parse().expect("proxy peer");
    for version in [Version::HTTP_11, Version::HTTP_2, Version::HTTP_3] {
        let proxy_config =
            TrustedProxyConfig::new(vec![TrustedProxy::Single(peer.ip())], ValidationMode::HopByHop, false, 3, false, vec![]);
        let proxy_layer = TrustedProxyLayer::legacy(LegacyTrustedProxyLayer::new(proxy_config, None, true));
        let calls = Arc::new(AtomicUsize::new(0));
        let inner_calls = calls.clone();
        let inner = tower::service_fn(move |request: HttpRequest<s3s::Body>| {
            let info = request.extensions().get::<ClientInfo>().expect("validated client context");
            assert!(info.is_from_trusted_proxy);
            assert_ne!(info.real_ip, peer.ip());
            inner_calls.fetch_add(1, Ordering::SeqCst);
            async {
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Response::new(HybridBody::<s3s::Body, Empty<Bytes>>::Rest {
                    rest_body: s3s::Body::empty(),
                }))
            }
        });
        let mut service = rate_limited_external_stack(peer, Some(proxy_layer), RateLimitTestCore::new(inner));

        for (client, expected) in [
            ("203.0.113.1", StatusCode::OK),
            ("203.0.113.2", StatusCode::OK),
            ("203.0.113.1", StatusCode::TOO_MANY_REQUESTS),
        ] {
            let request = HttpRequest::builder()
                .uri("/bucket/object")
                .version(version)
                .header("x-forwarded-for", client)
                .body(s3s::Body::empty())
                .expect("request");
            let response = service
                .ready()
                .await
                .expect("service ready")
                .call(request)
                .await
                .expect("response");
            assert_eq!(response.status(), expected, "client={client}, version={version:?}");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}

#[test]
fn peer_transport_close_kind_uses_io_error_sources() {
    #[derive(Debug)]
    struct SourceError(Error);

    impl std::fmt::Display for SourceError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            self.0.fmt(f)
        }
    }

    impl std::error::Error for SourceError {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.0)
        }
    }

    for (io_kind, expected) in [
        (std::io::ErrorKind::BrokenPipe, "broken_pipe"),
        (std::io::ErrorKind::ConnectionReset, "connection_reset"),
        (std::io::ErrorKind::ConnectionAborted, "connection_aborted"),
    ] {
        let nested = SourceError(Error::new(io_kind, "peer closed"));
        assert_eq!(peer_transport_close_kind(&nested), Some(expected));
    }
    assert_eq!(peer_transport_close_kind(&Error::other("Broken pipe")), None);
    assert_eq!(
        peer_transport_close_kind(&Error::new(std::io::ErrorKind::UnexpectedEof, "stream failed")),
        None
    );
}

#[test]
fn capitalized_hyper_body_write_peer_close_uses_narrow_fallback() {
    let observed = "hyper::Error(BodyWrite, Os { code: 32, kind: BrokenPipe, message: \"Broken pipe\" })";
    assert_eq!(hyper_body_write_close_kind(observed), Some("broken_pipe"));
    assert_eq!(hyper_body_write_close_kind(&observed.to_ascii_lowercase()), Some("broken_pipe"));
    assert_eq!(
        hyper_body_write_close_kind(
            "hyper::Error(BodyWrite, Os { code: 104, kind: ConnectionReset, message: \"Connection reset by peer\" })"
        ),
        Some("connection_reset")
    );
    assert_eq!(
        hyper_body_write_close_kind(
            "hyper::Error(BodyWrite, Os { code: 103, kind: ConnectionAborted, message: \"Software caused connection abort\" })"
        ),
        Some("connection_aborted")
    );
    assert_eq!(hyper_body_write_close_kind("hyper::Error(User, Broken pipe)"), None);
    assert_eq!(hyper_body_write_close_kind("hyper::Error(Parse, Os { kind: BrokenPipe })"), None);
    assert_eq!(
        hyper_body_write_close_kind("hyper::Error(BodyWrite, Os { kind: Other, message: \"Broken pipe\" })"),
        None
    );
    assert_eq!(
        hyper_body_write_close_kind("hyper::Error(BodyWrite, Os { kind: Other, message: \"kind: BrokenPipe\" })"),
        None
    );
}

type MetricRow = (
    metrics_util::CompositeKey,
    Option<metrics::Unit>,
    Option<metrics::SharedString>,
    DebugValue,
);

/// Baseline constants — reference the authoritative config defaults.
/// If a config default changes, tests automatically follow.
mod baseline {
    use rustfs_config::{
        DEFAULT_H2_INITIAL_CONN_WINDOW_SIZE, DEFAULT_H2_INITIAL_STREAM_WINDOW_SIZE, DEFAULT_H2_MAX_FRAME_SIZE,
        DEFAULT_H2_MAX_HEADER_LIST_SIZE, DEFAULT_HTTP1_HEADER_READ_TIMEOUT, DEFAULT_HTTP1_MAX_BUF_SIZE,
    };

    /// Number of middleware layers in the canonical external stack order (see `EXTERNAL_STACK_CENSUS`).
    /// Layers 1-2 are per-connection (`AddExtension`), 3-24 are stateless or conditional
    /// middleware layers retained after T2.12 (`rustfs/backlog#2771`) deleted the five
    /// S3-only s3s patch layers.
    pub const MIDDLEWARE_LAYER_COUNT: usize = 24;

    /// Current HTTP/2 defaults (from rustfs_config).
    pub const H2_INITIAL_STREAM_WINDOW_SIZE: u32 = DEFAULT_H2_INITIAL_STREAM_WINDOW_SIZE;
    pub const H2_INITIAL_CONN_WINDOW_SIZE: u32 = DEFAULT_H2_INITIAL_CONN_WINDOW_SIZE;
    pub const H2_MAX_FRAME_SIZE: u32 = DEFAULT_H2_MAX_FRAME_SIZE;
    pub const H2_MAX_HEADER_LIST_SIZE: u32 = DEFAULT_H2_MAX_HEADER_LIST_SIZE;

    /// Current HTTP/1.1 defaults (from rustfs_config).
    pub const HTTP1_HEADER_READ_TIMEOUT_SECS: u64 = DEFAULT_HTTP1_HEADER_READ_TIMEOUT;
    pub const HTTP1_MAX_BUF_SIZE: usize = DEFAULT_HTTP1_MAX_BUF_SIZE;

    /// Post-accept socket syscalls after T03 optimization.
    /// Linux: 1 (TCP_QUICKACK only). Other platforms: 0.
    #[cfg(target_os = "linux")]
    pub const POST_ACCEPT_SYSCALL_COUNT_LINUX: usize = 1;
    #[cfg(not(target_os = "linux"))]
    pub const POST_ACCEPT_SYSCALL_COUNT_OTHER: usize = 0;
}

#[test]
fn test_baseline_h2_constants() {
    use rustfs_config::{
        DEFAULT_H2_INITIAL_CONN_WINDOW_SIZE, DEFAULT_H2_INITIAL_STREAM_WINDOW_SIZE, DEFAULT_H2_MAX_FRAME_SIZE,
        DEFAULT_H2_MAX_HEADER_LIST_SIZE,
    };
    assert_eq!(baseline::H2_INITIAL_STREAM_WINDOW_SIZE, DEFAULT_H2_INITIAL_STREAM_WINDOW_SIZE);
    assert_eq!(baseline::H2_INITIAL_CONN_WINDOW_SIZE, DEFAULT_H2_INITIAL_CONN_WINDOW_SIZE);
    assert_eq!(baseline::H2_MAX_FRAME_SIZE, DEFAULT_H2_MAX_FRAME_SIZE);
    assert_eq!(baseline::H2_MAX_HEADER_LIST_SIZE, DEFAULT_H2_MAX_HEADER_LIST_SIZE);
}

#[test]
fn test_baseline_http1_constants() {
    use rustfs_config::{DEFAULT_HTTP1_HEADER_READ_TIMEOUT, DEFAULT_HTTP1_MAX_BUF_SIZE};
    assert_eq!(baseline::HTTP1_HEADER_READ_TIMEOUT_SECS, DEFAULT_HTTP1_HEADER_READ_TIMEOUT);
    assert_eq!(baseline::HTTP1_MAX_BUF_SIZE, DEFAULT_HTTP1_MAX_BUF_SIZE);
}

#[test]
fn http_trace_span_is_empty_when_info_is_disabled() {
    let subscriber = tracing_subscriber::fmt().with_max_level(Level::ERROR).finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let request = HttpRequest::builder()
        .method(Method::GET)
        .uri("/bucket/object.txt")
        .body(())
        .expect("request");

    let span = make_http_trace_span(&request);

    assert!(span.is_disabled());
}

#[test]
fn test_baseline_middleware_count() {
    assert_eq!(baseline::MIDDLEWARE_LAYER_COUNT, 24);
    assert_eq!(baseline::MIDDLEWARE_LAYER_COUNT, EXTERNAL_STACK_CENSUS.len());
}

#[test]
fn test_baseline_post_accept_syscall_count() {
    #[cfg(target_os = "linux")]
    assert_eq!(baseline::POST_ACCEPT_SYSCALL_COUNT_LINUX, 1);
    #[cfg(not(target_os = "linux"))]
    assert_eq!(baseline::POST_ACCEPT_SYSCALL_COUNT_OTHER, 0);
}

#[test]
fn test_headermap_carrier_new() {
    let headers = HeaderMap::new();
    let carrier = HeaderMapCarrier::new(&headers);
    assert_eq!(carrier.keys().len(), 0);
}

#[test]
fn test_headermap_carrier_get() {
    let mut headers = HeaderMap::new();
    headers.insert("user-agent", "test-agent".parse().unwrap());
    headers.insert("x-request-id", "12345".parse().unwrap());

    let carrier = HeaderMapCarrier::new(&headers);

    assert_eq!(carrier.get("user-agent"), Some("test-agent"));
    assert_eq!(carrier.get("x-request-id"), Some("12345"));
    assert_eq!(carrier.get("content-type"), None);
}

#[test]
fn test_headermap_carrier_keys() {
    let mut headers = HeaderMap::new();
    headers.insert("user-agent", "test-agent".parse().unwrap());
    headers.insert("content-type", "application/json".parse().unwrap());

    let carrier = HeaderMapCarrier::new(&headers);
    let keys = carrier.keys();

    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&"user-agent"));
    assert!(keys.contains(&"content-type"));
}

#[test]
fn test_http_metric_names_and_labels_use_snake_case() {
    let metric_names = [
        METRIC_HTTP_SERVER_REQUESTS_TOTAL,
        METRIC_HTTP_SERVER_FAILURES_TOTAL,
        METRIC_HTTP_SERVER_ACTIVE_REQUESTS,
        METRIC_HTTP_SERVER_REQUEST_DURATION_SECONDS,
        METRIC_HTTP_SERVER_REQUEST_BODY_BYTES_TOTAL,
        METRIC_HTTP_SERVER_REQUEST_BODY_SIZE_BYTES,
        METRIC_HTTP_SERVER_RESPONSE_BODY_BYTES_TOTAL,
        METRIC_HTTP_SERVER_RESPONSE_BODY_SIZE_BYTES,
        METRIC_HTTP_SERVER_EARLY_RESPONSE_BODY_DRAINS_TOTAL,
    ];

    for metric_name in metric_names {
        assert!(metric_name.starts_with("rustfs_"));
        assert!(!metric_name.contains('.'));
    }

    assert_eq!(LABEL_HTTP_METHOD, "method");
    assert_eq!(LABEL_HTTP_STATUS_CLASS, "status_class");
    assert_eq!(LABEL_HTTP_BODY_DRAIN_RESULT, "result");
}

#[test]
fn cached_http_metric_indexes_match_public_labels() {
    for (method, expected_index) in [
        (Method::GET, HTTP_METHOD_GET_INDEX),
        (Method::PUT, HTTP_METHOD_PUT_INDEX),
        (Method::POST, HTTP_METHOD_POST_INDEX),
        (Method::DELETE, HTTP_METHOD_DELETE_INDEX),
        (Method::HEAD, HTTP_METHOD_HEAD_INDEX),
        (Method::OPTIONS, HTTP_METHOD_OPTIONS_INDEX),
        (Method::PATCH, HTTP_METHOD_PATCH_INDEX),
        (Method::CONNECT, HTTP_METHOD_CONNECT_INDEX),
        (Method::TRACE, HTTP_METHOD_TRACE_INDEX),
    ] {
        assert_eq!(http_method_index(&method), expected_index);
        assert_eq!(HTTP_METHOD_LABELS[expected_index], method.as_str());
    }
    let custom_method = Method::from_bytes(b"PURGE").expect("custom method should parse");
    assert_eq!(http_method_index(&custom_method), HTTP_METHOD_OTHER_INDEX);
    assert_eq!(HTTP_METHOD_LABELS[HTTP_METHOD_OTHER_INDEX], "OTHER");

    for (status, expected_index, expected_label) in [
        (StatusCode::CONTINUE, 0, "1xx"),
        (StatusCode::OK, 1, "2xx"),
        (StatusCode::FOUND, 2, "3xx"),
        (StatusCode::NOT_FOUND, 3, "4xx"),
        (StatusCode::INTERNAL_SERVER_ERROR, 4, "5xx"),
    ] {
        assert_eq!(status_class_index(status), expected_index);
        assert_eq!(HTTP_STATUS_CLASS_LABELS[expected_index], expected_label);
    }
    let unknown_status = StatusCode::from_u16(700).expect("extension status should parse");
    assert_eq!(status_class_index(unknown_status), HTTP_STATUS_UNKNOWN_INDEX);
    assert_eq!(HTTP_STATUS_CLASS_LABELS[HTTP_STATUS_UNKNOWN_INDEX], "unknown");
}

struct TrackedRequestBody {
    receiver: mpsc::UnboundedReceiver<Bytes>,
    bytes_polled: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
}

impl http_body::Body for TrackedRequestBody {
    type Data = Bytes;
    type Error = Infallible;

    fn is_end_stream(&self) -> bool {
        self.receiver.is_closed() && self.receiver.is_empty()
    }

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Self::Data>, Self::Error>>> {
        match self.receiver.poll_recv(cx) {
            Poll::Ready(Some(bytes)) => {
                self.bytes_polled.fetch_add(bytes.len(), Ordering::Relaxed);
                Poll::Ready(Some(Ok(Frame::data(bytes))))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for TrackedRequestBody {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
    }
}

fn tracked_request_body() -> (mpsc::UnboundedSender<Bytes>, TrackedRequestBody, Arc<AtomicUsize>, Arc<AtomicBool>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let bytes_polled = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    (
        sender,
        TrackedRequestBody {
            receiver,
            bytes_polled: Arc::clone(&bytes_polled),
            dropped: Arc::clone(&dropped),
        },
        bytes_polled,
        dropped,
    )
}

#[derive(Clone, Copy)]
struct ConsumeRequestBodyService;

impl<B> Service<HttpRequest<B>> for ConsumeRequestBodyService
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Send + 'static,
{
    type Response = Response<Empty<Bytes>>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
        Box::pin(async move {
            let mut body = Box::pin(req.into_body());
            while let Some(frame) = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await {
                let _ = frame;
            }
            Ok(Response::new(Empty::new()))
        })
    }
}

#[derive(Clone, Copy)]
struct RejectWithoutReadingBodyService;

impl<B> Service<HttpRequest<B>> for RejectWithoutReadingBodyService {
    type Response = Response<Empty<Bytes>>;
    type Error = Infallible;
    type Future = Ready<std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: HttpRequest<B>) -> Self::Future {
        std::future::ready(Ok(Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Empty::new())
            .expect("response")))
    }
}

#[derive(Clone, Copy)]
struct ReadOneFrameThenRejectService;

impl<B> Service<HttpRequest<B>> for ReadOneFrameThenRejectService
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Send + 'static,
{
    type Response = Response<Empty<Bytes>>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
        Box::pin(async move {
            let mut body = Box::pin(req.into_body());
            let Some(Ok(frame)) = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await else {
                panic!("the request must deliver a body frame before the early response");
            };
            assert!(
                frame.into_data().is_ok_and(|bytes| !bytes.is_empty()),
                "the early response must follow a non-empty body frame"
            );
            drop(body);
            Ok(Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(Empty::new())
                .expect("response"))
        })
    }
}

struct TransformCountingBody<B> {
    inner: B,
    polls: Arc<AtomicUsize>,
}

impl<B> http_body::Body for TransformCountingBody<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
{
    type Data = Bytes;
    type Error = B::Error;

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Self::Data>, Self::Error>>> {
        self.polls.fetch_add(1, Ordering::Relaxed);
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

#[derive(Clone)]
struct TransformThenRejectService {
    transformed_polls: Arc<AtomicUsize>,
}

impl<B> Service<HttpRequest<B>> for TransformThenRejectService
where
    B: http_body::Body<Data = Bytes> + Unpin,
{
    type Response = Response<Empty<Bytes>>;
    type Error = Infallible;
    type Future = Ready<std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
        let transformed = TransformCountingBody {
            inner: req.into_body(),
            polls: Arc::clone(&self.transformed_polls),
        };
        drop(transformed);
        std::future::ready(Ok(Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Empty::new())
            .expect("response")))
    }
}

#[tokio::test]
async fn early_response_body_service_leaves_fully_consumed_http1_body_reusable() {
    let (sender, body, bytes_polled, dropped) = tracked_request_body();
    sender.send(Bytes::from_static(b"payload")).expect("body receiver");
    drop(sender);
    let request = HttpRequest::builder().version(Version::HTTP_11).body(body).expect("request");
    let mut service = EarlyResponseBodyService::new(ConsumeRequestBodyService, Duration::from_secs(1));

    let response = service.call(request).await.expect("response");

    assert_eq!(bytes_polled.load(Ordering::Relaxed), 7);
    assert!(dropped.load(Ordering::Acquire));
    assert!(response.headers().get(CONNECTION).is_none());
}

#[tokio::test]
async fn early_response_body_service_drains_abandoned_http1_body_and_closes_connection() {
    let (sender, body, bytes_polled, dropped) = tracked_request_body();
    let request = HttpRequest::builder().version(Version::HTTP_11).body(body).expect("request");
    let mut service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(1));

    let response = service.call(request).await.expect("response");
    assert_eq!(response.headers().get(CONNECTION), Some(&HeaderValue::from_static("close")));

    sender.send(Bytes::from_static(b"payload")).expect("drain receiver");
    drop(sender);
    tokio::time::timeout(Duration::from_secs(1), async {
        while !dropped.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("abandoned body drain should finish");
    assert_eq!(bytes_polled.load(Ordering::Relaxed), 7);
}

#[tokio::test]
async fn early_response_body_drain_bypasses_downstream_transforms() {
    let (sender, body, raw_bytes_polled, dropped) = tracked_request_body();
    let transformed_polls = Arc::new(AtomicUsize::new(0));
    let request = HttpRequest::builder().version(Version::HTTP_11).body(body).expect("request");
    let inner = TransformThenRejectService {
        transformed_polls: Arc::clone(&transformed_polls),
    };
    let mut service = EarlyResponseBodyService::new(inner, Duration::from_secs(1));

    let response = service.call(request).await.expect("response");
    assert_eq!(response.headers().get(CONNECTION), Some(&HeaderValue::from_static("close")));
    sender.send(Bytes::from_static(b"payload")).expect("drain receiver");
    drop(sender);
    tokio::time::timeout(Duration::from_secs(1), async {
        while !dropped.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("raw body drain should finish");

    assert_eq!(raw_bytes_polled.load(Ordering::Relaxed), 7);
    assert_eq!(transformed_polls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn early_response_body_service_keeps_http2_stream_cancellation_semantics() {
    let (sender, body, bytes_polled, dropped) = tracked_request_body();
    let request = HttpRequest::builder().version(Version::HTTP_2).body(body).expect("request");
    let mut service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(1));

    let response = service.call(request).await.expect("response");

    assert!(response.headers().get(CONNECTION).is_none());
    assert!(dropped.load(Ordering::Acquire));
    assert!(sender.send(Bytes::from_static(b"payload")).is_err());
    assert_eq!(bytes_polled.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn early_response_body_service_closes_http1_empty_expect_continue_request() {
    for expect_header in ["100-continue", "100-CONTINUE", " foo , 100-continue "] {
        let request = HttpRequest::builder()
            .method(Method::PUT)
            .uri("/bucket/empty")
            .version(Version::HTTP_11)
            .header(http::header::EXPECT, expect_header)
            .body(http_body_util::Empty::<Bytes>::new())
            .expect("request");
        let mut service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(1));

        let response = service.call(request).await.expect("response");
        assert_eq!(
            response.headers().get(CONNECTION),
            Some(&HeaderValue::from_static("close")),
            "HTTP/1.1 empty-body Expect: 100-continue ({expect_header}) must close connection"
        );
    }
}

#[tokio::test]
async fn early_response_body_service_keeps_http1_empty_request_without_expect_reusable() {
    let request = HttpRequest::builder()
        .method(Method::PUT)
        .uri("/bucket/empty")
        .version(Version::HTTP_11)
        .body(http_body_util::Empty::<Bytes>::new())
        .expect("request");
    let mut service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(1));

    let response = service.call(request).await.expect("response");
    assert!(response.headers().get(CONNECTION).is_none());
}

#[tokio::test]
async fn early_response_body_service_keeps_http2_empty_expect_continue_without_connection_close() {
    let request = HttpRequest::builder()
        .method(Method::PUT)
        .uri("/bucket/empty")
        .version(Version::HTTP_2)
        .header(http::header::EXPECT, "100-continue")
        .body(http_body_util::Empty::<Bytes>::new())
        .expect("request");
    let mut service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(1));

    let response = service.call(request).await.expect("response");
    assert!(response.headers().get(CONNECTION).is_none());
}

mod conditional_object_http {
    use super::*;
    use crate::app::storage_api::object_usecase::{StorageObjectInfo, check_preconditions};
    use crate::server::hybrid::HybridBody;

    #[derive(Clone)]
    struct ConditionalObjectS3 {
        calls: Arc<AtomicUsize>,
    }

    #[derive(Debug)]
    struct FixtureTransportError(String);

    impl std::fmt::Display for FixtureTransportError {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str(&self.0)
        }
    }

    impl std::error::Error for FixtureTransportError {}

    type HttpConditionCase<'a> = (&'a str, &'a [(&'a str, &'a str)], StatusCode, bool);

    impl<'a> From<Box<dyn std::error::Error + Send + Sync + 'a>> for FixtureTransportError {
        fn from(error: Box<dyn std::error::Error + Send + Sync + 'a>) -> Self {
            Self(error.to_string())
        }
    }

    fn object_info() -> StorageObjectInfo {
        StorageObjectInfo {
            etag: Some("abc".to_owned()),
            mod_time: Some(time::OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("fixture timestamp")),
            user_defined: HashMap::from([("cache-control".to_owned(), "max-age=60".to_owned())]).into(),
            ..Default::default()
        }
    }

    #[async_trait::async_trait]
    impl s3s::S3 for ConditionalObjectS3 {
        async fn get_object(
            &self,
            req: s3s::S3Request<s3s::dto::GetObjectInput>,
        ) -> s3s::S3Result<s3s::S3Response<s3s::dto::GetObjectOutput>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            assert_eq!(req.input.bucket, "bucket");
            assert_eq!(req.input.key, "object");
            assert_eq!(req.input.if_match.is_some(), req.headers.contains_key(http::header::IF_MATCH));
            assert_eq!(req.input.if_none_match.is_some(), req.headers.contains_key(http::header::IF_NONE_MATCH));
            check_preconditions(&req.headers, &object_info()).map_err(crate::error::legacy_error_for_test)?;
            Ok(s3s::S3Response::new(s3s::dto::GetObjectOutput {
                body: Some(s3s::dto::StreamingBlob::from_bytes(Bytes::from_static(b"payload"))),
                content_length: Some(7),
                e_tag: Some(s3s::dto::ETag::Strong("abc".to_owned())),
                ..Default::default()
            }))
        }

        async fn head_object(
            &self,
            req: s3s::S3Request<s3s::dto::HeadObjectInput>,
        ) -> s3s::S3Result<s3s::S3Response<s3s::dto::HeadObjectOutput>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            assert_eq!(req.input.bucket, "bucket");
            assert_eq!(req.input.key, "object");
            assert_eq!(req.input.if_match.is_some(), req.headers.contains_key(http::header::IF_MATCH));
            assert_eq!(req.input.if_none_match.is_some(), req.headers.contains_key(http::header::IF_NONE_MATCH));
            check_preconditions(&req.headers, &object_info()).map_err(crate::error::legacy_error_for_test)?;
            Ok(s3s::S3Response::new(s3s::dto::HeadObjectOutput {
                content_length: Some(7),
                e_tag: Some(s3s::dto::ETag::Strong("abc".to_owned())),
                ..Default::default()
            }))
        }
    }

    #[tokio::test]
    async fn conditional_get_head_http1_http2_parse_headers_and_apply_precedence() {
        let cases: &[HttpConditionCase<'_>] = &[
            ("strong list", &[("if-none-match", "\"other\", \"abc\"")], StatusCode::NOT_MODIFIED, true),
            ("weak list", &[("if-none-match", "\"other\", W/\"abc\"")], StatusCode::NOT_MODIFIED, true),
            ("weak tag", &[("if-none-match", "W/\"abc\"")], StatusCode::NOT_MODIFIED, true),
            ("wildcard", &[("if-none-match", "*")], StatusCode::NOT_MODIFIED, true),
            ("strong match list", &[("if-match", "\"other\", \"abc\"")], StatusCode::OK, true),
            ("weak match fails", &[("if-match", "W/\"abc\"")], StatusCode::PRECONDITION_FAILED, true),
            ("wildcard match", &[("if-match", "*")], StatusCode::OK, true),
            (
                "If-Match precedes matching If-None-Match",
                &[("if-match", "\"other\""), ("if-none-match", "\"abc\"")],
                StatusCode::PRECONDITION_FAILED,
                true,
            ),
            (
                "matching If-Match does not suppress If-None-Match",
                &[("if-match", "\"abc\""), ("if-none-match", "W/\"abc\"")],
                StatusCode::NOT_MODIFIED,
                true,
            ),
            (
                "If-Match suppresses If-Unmodified-Since",
                &[
                    ("if-match", "\"abc\""),
                    ("if-unmodified-since", "Tue, 14 Nov 2023 22:13:19 GMT"),
                ],
                StatusCode::OK,
                true,
            ),
            (
                "If-None-Match suppresses If-Modified-Since",
                &[
                    ("if-none-match", "\"other\""),
                    ("if-modified-since", "Tue, 14 Nov 2023 22:13:21 GMT"),
                ],
                StatusCode::OK,
                true,
            ),
            (
                "If-Unmodified-Since precedes wildcard If-None-Match",
                &[
                    ("if-unmodified-since", "Tue, 14 Nov 2023 22:13:19 GMT"),
                    ("if-none-match", "*"),
                ],
                StatusCode::PRECONDITION_FAILED,
                true,
            ),
            (
                "date matches at same second",
                &[("if-modified-since", "Tue, 14 Nov 2023 22:13:20 GMT")],
                StatusCode::NOT_MODIFIED,
                true,
            ),
            ("unmatched list", &[("if-none-match", "\"other\", W/\"different\"")], StatusCode::OK, true),
            (
                "empty list member is allowed",
                &[("if-none-match", "\"other\", , \"abc\"")],
                StatusCode::NOT_MODIFIED,
                true,
            ),
            // s3s accepts these quoted fields; the canonical matcher must validate every member.
            (
                "adjacent tags cannot validate cache",
                &[("if-none-match", "\"other\"\"abc\"")],
                StatusCode::OK,
                true,
            ),
            (
                "adjacent tags cannot satisfy If-Match",
                &[("if-match", "\"other\"\"abc\"")],
                StatusCode::PRECONDITION_FAILED,
                true,
            ),
            (
                "matching prefix with trailing garbage",
                &[("if-none-match", "\"abc\"garbage\"")],
                StatusCode::OK,
                true,
            ),
            (
                "matching prefix cannot satisfy If-Match",
                &[("if-match", "\"abc\"garbage\"")],
                StatusCode::PRECONDITION_FAILED,
                true,
            ),
            (
                "matching first tag with malformed later member",
                &[("if-none-match", "\"abc\", \"other\"\"different\"")],
                StatusCode::OK,
                true,
            ),
            (
                "If-Match validates malformed later member",
                &[("if-match", "\"abc\", \"other\"\"different\"")],
                StatusCode::PRECONDITION_FAILED,
                true,
            ),
            // These existing s3s parse boundaries reject the request before the handler.
            ("malformed ETag", &[("if-none-match", "\"abc")], StatusCode::BAD_REQUEST, false),
            ("invalid date", &[("if-modified-since", "not-a-date")], StatusCode::BAD_REQUEST, false),
            (
                "obsolete date",
                &[("if-modified-since", "Tuesday, 14-Nov-23 22:13:20 GMT")],
                StatusCode::BAD_REQUEST,
                false,
            ),
            (
                "duplicate condition",
                &[("if-none-match", "\"other\""), ("if-none-match", "\"abc\"")],
                StatusCode::BAD_REQUEST,
                false,
            ),
        ];
        for http2 in [false, true] {
            for method in [Method::GET, Method::HEAD] {
                for (name, headers, expected_status, reaches_handler) in cases {
                    let calls = Arc::new(AtomicUsize::new(0));
                    let inner = S3ServiceBuilder::new(ConditionalObjectS3 {
                        calls: Arc::clone(&calls),
                    })
                    .build();
                    let service = ServiceBuilder::new()
                        .layer(BodylessStatusFixLayer)
                        .layer(HeadRequestBodyFixLayer)
                        .map_response(|response: Response<s3s::Body>| {
                            response.map(|rest_body| HybridBody::<s3s::Body, Empty<Bytes>>::Rest { rest_body })
                        })
                        .map_err(|error: s3s::HttpError| FixtureTransportError(error.to_string()))
                        .service(inner);
                    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
                    let server = tokio::spawn(async move {
                        let service = TowerToHyperService::new(service);
                        if http2 {
                            hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                                .serve_connection(TokioIo::new(server_io), service)
                                .await
                                .expect("HTTP/2 server");
                        } else {
                            hyper::server::conn::http1::Builder::new()
                                .serve_connection(TokioIo::new(server_io), service)
                                .await
                                .expect("HTTP/1 server");
                        }
                    });
                    let mut request = HttpRequest::builder()
                        .method(method.clone())
                        .uri("http://localhost/bucket/object");
                    for (header, value) in *headers {
                        request = request.header(*header, *value);
                    }
                    let request = request.body(Empty::<Bytes>::new()).expect("conditional request");
                    let (response, client) = if http2 {
                        let (mut sender, connection) =
                            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(client_io))
                                .await
                                .expect("HTTP/2 handshake");
                        let client = tokio::spawn(async move {
                            connection.await.expect("HTTP/2 client");
                        });
                        let response = tokio::time::timeout(Duration::from_secs(5), sender.send_request(request))
                            .await
                            .expect("HTTP/2 response deadline")
                            .expect("HTTP/2 response");
                        (response, client)
                    } else {
                        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(client_io))
                            .await
                            .expect("HTTP/1 handshake");
                        let client = tokio::spawn(async move {
                            connection.await.expect("HTTP/1 client");
                        });
                        let response = tokio::time::timeout(Duration::from_secs(5), sender.send_request(request))
                            .await
                            .expect("HTTP/1 response deadline")
                            .expect("HTTP/1 response");
                        (response, client)
                    };
                    assert_eq!(response.status(), *expected_status, "{name}: {method}, HTTP/2={http2}");
                    assert_eq!(calls.load(Ordering::Relaxed), usize::from(*reaches_handler), "{name}: parser routing");
                    if *expected_status == StatusCode::NOT_MODIFIED {
                        assert_eq!(response.headers()[http::header::ETAG], "\"abc\"", "{name}");
                        assert_eq!(response.headers()[http::header::CACHE_CONTROL], "max-age=60", "{name}");
                        assert!(response.headers().contains_key(http::header::LAST_MODIFIED), "{name}");
                        assert!(response.headers().contains_key(http::header::DATE), "{name}");
                        assert!(!response.headers().contains_key(CONTENT_LENGTH), "{name}");
                        assert!(!response.headers().contains_key(http::header::TRANSFER_ENCODING), "{name}");
                    }
                    let bytes = tokio::time::timeout(Duration::from_secs(5), response.into_body().collect())
                        .await
                        .expect("body deadline")
                        .expect("response body")
                        .to_bytes();
                    if method == Method::HEAD || *expected_status == StatusCode::NOT_MODIFIED {
                        assert!(bytes.is_empty(), "{name}: {method}, HTTP/2={http2}");
                    } else if *expected_status == StatusCode::OK {
                        assert_eq!(&bytes[..], b"payload", "{name}");
                    } else if *expected_status == StatusCode::PRECONDITION_FAILED {
                        assert!(String::from_utf8_lossy(&bytes).contains("<Code>PreconditionFailed</Code>"), "{name}");
                    }
                    client.abort();
                    server.abort();
                }
            }
        }
    }
}

/// UploadPart reading its whole body, as RustFS's handler reads one; HeadBucket answers at once.
struct UploadPartReader;

impl rustfs_gateway::Handler<rustfs_gateway::dto::UploadPart> for UploadPartReader {
    async fn call(
        &self,
        request: rustfs_gateway::Req<rustfs_gateway::dto::UploadPart>,
    ) -> rustfs_gateway::HandlerResult<rustfs_gateway::dto::UploadPart> {
        use futures::StreamExt;
        use tokio_util::io::StreamReader;

        let body = request.into_input().body.expect("upload body").into_body();
        let (chunks, _) = crate::app::object::BodyChunks::with_trailers(body, None);
        let mut reader = StreamReader::new(chunks.map(|item| item.map_err(std::io::Error::other)));
        reader
            .read_to_end(&mut Vec::new())
            .await
            .map_err(|error| crate::server::gateway_handlers::handler_error(crate::error::ApiError::from(error).into()))?;
        Ok(rustfs_gateway::Resp::new(Default::default()))
    }
}

impl rustfs_gateway::Handler<rustfs_gateway::dto::HeadBucket> for UploadPartReader {
    async fn call(
        &self,
        _request: rustfs_gateway::Req<rustfs_gateway::dto::HeadBucket>,
    ) -> rustfs_gateway::HandlerResult<rustfs_gateway::dto::HeadBucket> {
        Ok(rustfs_gateway::Resp::new(Default::default()))
    }
}

/// The gateway stack as production configures it, with `timeout` as its request-body idle
/// bound, serving [`UploadPartReader`] to every caller behind the host's early-response drain.
fn upload_part_timeout_edge(timeout: Duration, drain_timeout: Duration) -> EarlyResponseBodyService<GatewayEdgeService> {
    let handler = Arc::new(UploadPartReader);
    let stack = GatewayStack::assemble_serving(
        GatewayAssembly {
            server_ctx: ServerContextSlot::new(),
            root_access_key: "rustfsgatewayroot".to_owned(),
            root_secret_key: "rustfs-gateway-root-secret".to_owned(),
            region: None,
            server_domains: Vec::new(),
            body_read_timeout: timeout,
            keystone_auth: None,
        },
        |builder| {
            builder
                .register::<rustfs_gateway::dto::UploadPart, _>(Arc::clone(&handler))
                .register::<rustfs_gateway::dto::HeadBucket, _>(handler)
        },
    )
    .expect("the gateway stack assembles");
    EarlyResponseBodyService::new(GatewayEdgeService(stack), drain_timeout)
}

// Real time: the gateway times a request body out on its own clock, which a paused tokio
// clock does not drive.
#[tokio::test]
async fn upload_part_timeout_preserves_http1_drain_and_http2_stream_drop() {
    for version in [Version::HTTP_11, Version::HTTP_2] {
        let (sender, body, bytes_polled, dropped) = tracked_request_body();
        let request = HttpRequest::builder()
            .version(version)
            .method(Method::PUT)
            .uri("/bucket/object?partNumber=1&uploadId=upload")
            .header(http::header::HOST, "localhost")
            .header(CONTENT_LENGTH, "1024")
            .body(body)
            .expect("upload request");
        let mut service = upload_part_timeout_edge(Duration::from_millis(200), Duration::from_secs(30));
        let mut call = Box::pin(service.call(request));
        assert!(futures::poll!(call.as_mut()).is_pending());
        let response = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("the stalled body times out")
            .expect("timeout response");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response.headers().get(CONNECTION).is_some(), version == Version::HTTP_11);
        let xml = response.into_body().collect().await.expect("timeout XML").to_bytes();
        let xml = String::from_utf8_lossy(&xml);
        assert!(xml.contains("<Code>RequestTimeout</Code>"), "{xml}");
        if version == Version::HTTP_11 {
            assert!(
                !dropped.load(Ordering::Acquire),
                "synthetic errors must retain the unfinished raw transport"
            );
            sender
                .send(Bytes::from_static(b"late payload"))
                .expect("native drain receiver");
            drop(sender);
            tokio::task::yield_now().await;
            assert_eq!(bytes_polled.load(Ordering::Relaxed), 12);
        } else {
            assert!(sender.is_closed(), "HTTP/2 must drop only the failed body");
            assert_eq!(bytes_polled.load(Ordering::Relaxed), 0);
        }
        assert!(dropped.load(Ordering::Acquire));
    }
}

#[tokio::test]
async fn upload_part_timeout_leaves_other_http2_streams_usable() {
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let service = upload_part_timeout_edge(Duration::from_millis(500), Duration::from_secs(1));
    let server = tokio::spawn(async move {
        hyper::server::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
            .serve_connection(TokioIo::new(server_io), TowerToHyperService::new(service))
            .await
    });
    let (mut client, connection) = hyper::client::conn::http2::handshake::<_, _, TrackedRequestBody>(
        hyper_util::rt::TokioExecutor::new(),
        TokioIo::new(client_io),
    )
    .await
    .expect("HTTP/2 handshake");
    let connection = tokio::spawn(connection);
    let (_sender, body, _, _) = tracked_request_body();
    let stalled = client.send_request(
        HttpRequest::builder()
            .method(Method::PUT)
            .uri("http://localhost/bucket/object?partNumber=1&uploadId=upload")
            .header(CONTENT_LENGTH, "1024")
            .body(body)
            .expect("stalled request"),
    );

    client.ready().await.expect("same connection remains ready");
    let (sender, body, _, _) = tracked_request_body();
    drop(sender);
    let response = client
        .send_request(
            HttpRequest::builder()
                .method(Method::HEAD)
                .uri("http://localhost/bucket")
                .body(body)
                .expect("healthy stream"),
        )
        .await
        .expect("healthy response");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(!response.headers().contains_key(CONNECTION));
    response.into_body().collect().await.expect("healthy stream completes");
    let response = tokio::time::timeout(Duration::from_secs(5), stalled)
        .await
        .expect("stream timeout")
        .expect("S3 response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let xml = response.into_body().collect().await.expect("timeout body").to_bytes();
    let xml = String::from_utf8_lossy(&xml);
    assert!(xml.contains("<Code>RequestTimeout</Code>"), "{xml}");
    client.ready().await.expect("connection after failed stream");
    let (sender, body, _, _) = tracked_request_body();
    drop(sender);
    let response = client
        .send_request(
            HttpRequest::builder()
                .method(Method::HEAD)
                .uri("http://localhost/bucket")
                .body(body)
                .expect("later stream"),
        )
        .await
        .expect("later response");
    assert_eq!(response.status(), StatusCode::OK);
    drop(client);
    connection.abort();
    server.abort();
}

#[tokio::test(start_paused = true)]
async fn early_response_body_drain_releases_stalled_body_after_idle_timeout() {
    let (_sender, body, _bytes_polled, dropped) = tracked_request_body();
    let request = HttpRequest::builder().version(Version::HTTP_11).body(body).expect("request");
    let mut service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(10));

    let response = service.call(request).await.expect("response");
    assert_eq!(response.headers().get(CONNECTION), Some(&HeaderValue::from_static("close")));
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::task::yield_now().await;

    assert!(dropped.load(Ordering::Acquire));
}

/// A body the gateway stack refuses unread is drained by `EarlyResponseBodyService` under the
/// configured idle bound, and zero leaves that drain unbounded.
#[tokio::test(start_paused = true)]
async fn gateway_rejected_http1_body_uses_the_configured_drain_timeout() {
    for timeout in [Duration::from_secs(1), Duration::ZERO] {
        let stack = GatewayStack::assemble(GatewayAssembly {
            server_ctx: ServerContextSlot::new(),
            root_access_key: "rustfsgatewayroot".to_owned(),
            root_secret_key: "rustfs-gateway-root-secret".to_owned(),
            region: None,
            server_domains: Vec::new(),
            body_read_timeout: timeout,
            keystone_auth: None,
        })
        .expect("the gateway stack assembles");
        let mut service = EarlyResponseBodyService::new(GatewayEdgeService(stack), timeout);
        let (_sender, body, _bytes_polled, dropped) = tracked_request_body();
        let request = HttpRequest::builder()
            .method(Method::PUT)
            .uri("/bucket/object")
            .version(Version::HTTP_11)
            .header(http::header::HOST, "localhost")
            .header(http::header::AUTHORIZATION, "invalid")
            .body(body)
            .expect("request");

        let response = service.call(request).await.expect("response");
        assert!(response.status().is_client_error(), "{}", response.status());
        assert_eq!(response.headers().get(CONNECTION), Some(&HeaderValue::from_static("close")));
        tokio::task::yield_now().await;
        assert!(!dropped.load(Ordering::Acquire), "the host drain must retain the stalled body");
        let elapsed = if timeout.is_zero() { 301 } else { 2 };
        tokio::time::advance(Duration::from_secs(elapsed)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            dropped.load(Ordering::Acquire),
            !timeout.is_zero(),
            "the configured timeout must govern the host drain"
        );
    }
}

#[tokio::test]
async fn early_response_http1_closes_a_stalled_chunked_body_after_idle() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind test listener");
    let addr = listener.local_addr().expect("listener address");
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("server accept");
        let service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_millis(100));
        hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
            .await
    });
    let mut stream = TcpStream::connect(addr).await.expect("client connect");
    stream
        .write_all(
            format!(
                "PUT /bucket/object HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n"
            )
            .as_bytes(),
        )
        .await
        .expect("send an incomplete chunked body");
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
        .await
        .expect("the stalled connection must close")
        .expect("read response");
    let response = String::from_utf8(response).expect("HTTP response is text");
    assert!(response.contains("HTTP/1.1 503"), "{response}");
    assert!(response.to_ascii_lowercase().contains("connection: close"), "{response}");
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("server connection must finish")
        .expect("server task")
        .expect("HTTP connection");
}

#[tokio::test]
async fn early_response_http1_closes_a_partially_read_stalled_chunked_body() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind test listener");
    let addr = listener.local_addr().expect("listener address");
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("server accept");
        let service = EarlyResponseBodyService::new(ReadOneFrameThenRejectService, Duration::from_millis(100));
        hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
            .await
    });
    let mut stream = TcpStream::connect(addr).await.expect("client connect");
    stream
        .write_all(
            format!(
                "PUT /bucket/object HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n"
            )
            .as_bytes(),
        )
        .await
        .expect("send an incomplete chunked body");
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
        .await
        .expect("the stalled connection must close")
        .expect("read response");
    let response = String::from_utf8(response).expect("HTTP response is text");
    assert!(response.contains("HTTP/1.1 503"), "{response}");
    assert!(response.to_ascii_lowercase().contains("connection: close"), "{response}");
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("server connection must finish")
        .expect("server task")
        .expect("HTTP connection");
}

async fn assert_http1_early_response_accepts_streaming_body(expect_continue: bool) {
    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(listener) => listener,
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
        Err(err) => panic!("test listener should bind: {err}"),
    };
    let addr = listener.local_addr().expect("listener address");
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("server accept");
        let service = EarlyResponseBodyService::new(RejectWithoutReadingBodyService, Duration::from_secs(5));
        hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
            .await
    });

    let stream = TcpStream::connect(addr).await.expect("client connect");
    SockRef::from(&stream).set_send_buffer_size(4096).expect("client send buffer");
    let (mut reader, mut writer) = stream.into_split();
    let total_body_len = 2 * 1024 * 1024;
    let expect_header = if expect_continue { "Expect: 100-continue\r\n" } else { "" };
    let headers = format!(
        "PUT /bucket/object?partNumber=1&uploadId=test HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {total_body_len}\r\n{expect_header}\r\n"
    );
    writer.write_all(headers.as_bytes()).await.expect("request headers");
    if expect_continue {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    const FIRST_CHUNK_LEN: usize = 4096;
    let first_chunk = [b'a'; FIRST_CHUNK_LEN];
    writer.write_all(&first_chunk).await.expect("first body chunk");
    let continue_upload = Arc::new(Notify::new());
    let writer_gate = Arc::clone(&continue_upload);
    let writer_task = tokio::spawn(async move {
        writer_gate.notified().await;
        let remaining_body = vec![b'b'; total_body_len - FIRST_CHUNK_LEN];
        writer.write_all(&remaining_body).await?;
        writer.shutdown().await
    });

    let mut response_bytes = Vec::new();
    let final_response = tokio::time::timeout(Duration::from_secs(5), async {
        let mut chunk = [0_u8; 1024];
        loop {
            let read = reader.read(&mut chunk).await?;
            if read == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "connection closed before the final response",
                ));
            }
            response_bytes.extend_from_slice(&chunk[..read]);
            let Some(status_offset) = response_bytes
                .windows(b"HTTP/1.1 503".len())
                .position(|window| window == b"HTTP/1.1 503")
            else {
                continue;
            };
            if response_bytes[status_offset..].windows(4).any(|window| window == b"\r\n\r\n") {
                return Ok::<(), std::io::Error>(());
            }
        }
    })
    .await;
    continue_upload.notify_one();
    final_response
        .expect("early response should arrive before the remaining upload")
        .expect("final response should be readable");

    let response_text = String::from_utf8_lossy(&response_bytes).to_ascii_lowercase();
    assert!(response_text.contains("http/1.1 503"));
    assert!(response_text.contains("connection: close"));
    if expect_continue {
        assert!(
            !response_text.contains("100 continue"),
            "early rejection must not invite the client to keep uploading"
        );
    }
    writer_task
        .await
        .expect("writer task")
        .expect("proxy-side upload must not see a broken pipe");
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("server connection should close after the body drain")
        .expect("server task")
        .expect("HTTP/1 connection should complete cleanly");
}

#[tokio::test]
async fn early_response_body_http1_transport_does_not_break_streaming_upload() {
    assert_http1_early_response_accepts_streaming_body(false).await;
}

#[tokio::test]
async fn early_response_body_http1_transport_handles_expect_continue_upload() {
    assert_http1_early_response_accepts_streaming_body(true).await;
}

#[tokio::test]
async fn early_response_body_http1_expect_continue_empty_body_closes_connection() {
    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(listener) => listener,
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
        Err(err) => panic!("test listener should bind: {err}"),
    };
    let addr = listener.local_addr().expect("listener address");
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("server accept");
        let service = EarlyResponseBodyService::new(ConsumeRequestBodyService, Duration::from_secs(5));
        hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
            .await
    });

    let mut stream = TcpStream::connect(addr).await.expect("client connect");
    stream
        .write_all(
            format!("PUT /bucket/empty HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nExpect: 100-continue\r\n\r\n").as_bytes(),
        )
        .await
        .expect("send 0-byte expect-continue request");

    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
        .await
        .expect("empty-body expect-continue response must close connection")
        .expect("read response");
    let response_text = String::from_utf8(response).expect("HTTP response is UTF-8");
    let lower = response_text.to_ascii_lowercase();
    assert!(lower.contains("http/1.1 200 ok"), "{response_text}");
    assert!(!lower.contains("100 continue"), "{response_text}");
    assert!(
        lower.contains("connection: close"),
        "0-byte HTTP/1.1 Expect: 100-continue response must set Connection: close to prevent botocore keep-alive poisoning: {response_text}"
    );

    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("server connection must finish cleanly")
        .expect("server task")
        .expect("HTTP/1 connection should complete cleanly");
}

#[tokio::test]
async fn early_response_body_http1_expect_continue_non_empty_consumed_body_keeps_alive() {
    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(listener) => listener,
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
        Err(err) => panic!("test listener should bind: {err}"),
    };
    let addr = listener.local_addr().expect("listener address");
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("server accept");
        let service = EarlyResponseBodyService::new(ConsumeRequestBodyService, Duration::from_secs(5));
        hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
            .await
    });

    let mut stream = TcpStream::connect(addr).await.expect("client connect");
    stream
        .write_all(
            format!("PUT /bucket/obj1 HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n").as_bytes(),
        )
        .await
        .expect("send req 1 headers");

    let mut buf = Vec::new();
    let mut chunk = [0_u8; 512];
    tokio::time::timeout(Duration::from_secs(5), async {
        while !String::from_utf8_lossy(&buf)
            .to_ascii_lowercase()
            .contains("100 continue\r\n\r\n")
        {
            let n = stream.read(&mut chunk).await.expect("read 100-continue");
            assert!(n > 0, "unexpected EOF waiting for 100 Continue");
            buf.extend_from_slice(&chunk[..n]);
        }
    })
    .await
    .expect("server must send 100 Continue for non-empty upload");

    stream.write_all(b"test").await.expect("send req 1 body");
    buf.clear();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = stream.read(&mut chunk).await.expect("read req 1 response");
            assert!(n > 0, "unexpected EOF waiting for req 1 200 OK");
            buf.extend_from_slice(&chunk[..n]);
        }
    })
    .await
    .expect("req 1 200 OK");
    let resp1 = String::from_utf8_lossy(&buf).to_ascii_lowercase();
    assert!(resp1.contains("http/1.1 200 ok"), "{resp1}");
    assert!(
        !resp1.contains("connection: close"),
        "normal consumed non-empty Expect: 100-continue upload must keep HTTP/1.1 keep-alive: {resp1}"
    );

    // Reuse the exact same keep-alive socket for a second Expect: 100-continue upload.
    stream
        .write_all(
            format!(
                "PUT /bucket/obj2 HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 5\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .expect("send req 2 headers");
    buf.clear();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !String::from_utf8_lossy(&buf)
            .to_ascii_lowercase()
            .contains("100 continue\r\n\r\n")
        {
            let n = stream.read(&mut chunk).await.expect("read req 2 100-continue");
            assert!(n > 0, "unexpected EOF waiting for req 2 100 Continue");
            buf.extend_from_slice(&chunk[..n]);
        }
    })
    .await
    .expect("req 2 100 Continue over reused keep-alive socket");
    stream.write_all(b"hello").await.expect("send req 2 body");
    let mut resp2 = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut resp2))
        .await
        .expect("req 2 final response")
        .expect("read req 2 response");
    let resp2_text = String::from_utf8_lossy(&resp2).to_ascii_lowercase();
    assert!(resp2_text.contains("http/1.1 200 ok"), "{resp2_text}");

    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("server finish")
        .expect("server task")
        .expect("HTTP/1 connection");
}

#[tokio::test]
async fn early_response_body_service_http2_expect_continue_empty_body_does_not_set_connection_close() {
    let request = HttpRequest::builder()
        .version(Version::HTTP_2)
        .header(http::header::EXPECT, "100-continue")
        .body(Empty::<Bytes>::new())
        .expect("request");
    let mut service = EarlyResponseBodyService::new(ConsumeRequestBodyService, Duration::from_secs(1));

    let response = service.call(request).await.expect("response");

    assert!(
        response.headers().get(CONNECTION).is_none(),
        "HTTP/2 responses must never carry hop-by-hop Connection: close"
    );
}

fn test_config_with_domains(domains: &[&str]) -> config::Config {
    let mut config = config::Config::new("127.0.0.1:9000", vec!["/tmp/rustfs-data".to_string()]);
    config.server_domains = domains.iter().map(|domain| (*domain).to_string()).collect();
    config.console_enable = false;
    config
}

#[test]
fn s3_host_domains_accepts_bare_domain_without_listener_port_variant() {
    let config = test_config_with_domains(&["oss.example.com"]);

    let domains = s3_host_domains(&config)
        .expect("bare domain should be valid")
        .expect("domains");

    assert_eq!(domains, vec!["oss.example.com"]);
}

#[test]
fn s3_host_domains_deduplicates_port_equivalent_domains() {
    let config = test_config_with_domains(&["oss.example.com", "oss.example.com:9000", "logs.example.com:1234"]);

    let domains = s3_host_domains(&config)
        .expect("port-equivalent duplicates should collapse")
        .expect("domains");

    assert_eq!(domains, vec!["oss.example.com", "logs.example.com:1234"]);
}

#[test]
fn s3_host_domains_rejects_real_subdomain_overlap_with_context() {
    let config = test_config_with_domains(&["example.com", "s3.example.com"]);

    let err = s3_host_domains(&config).expect_err("real subdomain overlap must stay rejected");

    assert_eq!(
        err.to_string(),
        r#"invalid RUSTFS_SERVER_DOMAINS ["example.com", "s3.example.com"]: Some subdomains overlap with each other"#
    );
}

#[test]
fn s3_host_domains_reports_invalid_entries_before_later_overlaps() {
    let config = test_config_with_domains(&["example.com:9000", "example.com", "bad_name", "s3.example.com"]);
    assert_eq!(
        s3_host_domains(&config).unwrap_err().to_string(),
        r#"invalid RUSTFS_SERVER_DOMAINS ["example.com:9000", "example.com", "bad_name", "s3.example.com"]: The domain is invalid"#
    );
}

#[test]
fn website_host_domains_preserves_startup_errors_and_normalization() {
    let config = test_config_with_domains(&["s3.example:9000"]);
    for (value, message) in [
        (
            "Site.Example, BAD_NAME",
            r#"invalid RUSTFS_WEBSITE_DOMAINS ["site.example", "bad_name"]: The domain is invalid"#,
        ),
        (
            "SITE.example,k.site.example",
            r#"invalid RUSTFS_WEBSITE_DOMAINS ["site.example", "k.site.example"]: Some subdomains overlap with each other"#,
        ),
        ("site.example, SITE.example", "duplicate RUSTFS_WEBSITE_DOMAINS entry: SITE.example"),
        ("website.s3.example", "website domain overlaps RUSTFS_SERVER_DOMAINS: website.s3.example"),
        ("site.example:9000", "invalid RUSTFS_WEBSITE_DOMAINS entry: site.example:9000"),
        ("site.example.", "invalid RUSTFS_WEBSITE_DOMAINS entry: site.example."),
    ] {
        temp_env::with_var("RUSTFS_WEBSITE_DOMAINS", Some(value), || {
            assert_eq!(website_host_domains(&config).unwrap_err().to_string(), message);
        });
    }
    temp_env::with_var("RUSTFS_WEBSITE_DOMAINS", Some("Z.Example, ,A.Example"), || {
        assert_eq!(website_host_domains(&config).unwrap().unwrap(), ["z.example", "a.example"]);
    });
}

#[test]
fn startup_host_domains_skip_empty_lists_and_console_configuration() {
    let mut config = test_config_with_domains(&[]);
    assert_eq!(s3_host_domains(&config).unwrap(), None);
    temp_env::with_var("RUSTFS_WEBSITE_DOMAINS", Some(", ,"), || {
        assert_eq!(website_host_domains(&config).unwrap(), None);
    });
    config.server_domains.push("bad_name".to_owned());
    config.console_enable = true;
    temp_env::with_var("RUSTFS_WEBSITE_DOMAINS", Some("bad_name"), || {
        assert_eq!(s3_host_domains(&config).unwrap(), None);
        assert_eq!(website_host_domains(&config).unwrap(), None);
    });
}

#[test]
fn rustfs_s3_config_preserves_compatibility_over_s3s_defaults() {
    let mut s3_config = s3s::config::S3Config::default();
    s3_config.normalize_forward_slash_path = true;
    s3_config.enable_sig_v2 = true;
    s3_config.put_object_max_size = Some(rustfs_config::MAX_SINGLE_PUT_OBJECT_SIZE);
    s3_config.sig_v4_allowed_services.push("s3tables".to_string());

    assert!(s3_config.normalize_forward_slash_path);
    assert!(s3_config.normalize_content_length);
    assert!(s3_config.enable_sig_v2);
    assert_eq!(s3_config.put_object_max_size, Some(rustfs_config::MAX_SINGLE_PUT_OBJECT_SIZE));
    assert!(s3_config.sig_v4_allowed_services.iter().any(|service| service == "s3"));
    assert!(s3_config.sig_v4_allowed_services.iter().any(|service| service == "sts"));
    assert!(s3_config.sig_v4_allowed_services.iter().any(|service| service == "s3tables"));
}

#[test]
#[serial_test::serial]
fn cached_http_metric_handles_preserve_metric_labels() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let active_before = active_http_requests();

    with_local_recorder(&recorder, || {
        record_active_http_requests(1);
        record_active_http_requests(-1);

        let request = HttpRequest::builder()
            .method(Method::GET)
            .header("content-length", "7")
            .body(Empty::<Bytes>::new())
            .expect("request");
        let method_metrics = http_method_metrics(request.method());
        method_metrics.requests.increment(1);
        REQUEST_BODY_BYTES_COUNTER.increment(7);
        method_metrics.request_body_size.record(7.0);

        let response = Response::builder()
            .status(StatusCode::OK)
            .header("content-length", "1024")
            .body(Empty::<Bytes>::new())
            .expect("response");
        trace_on_response(&response, Duration::from_millis(5), &Span::none());

        HTTP_TRANSPORT_FAILURES_COUNTER.increment(1);
    });

    assert_eq!(active_http_requests(), active_before, "active request counter must be restored");
    let rows = snapshotter.snapshot().into_vec();
    assert_metric_counter(&rows, METRIC_HTTP_SERVER_REQUESTS_TOTAL, &[(LABEL_HTTP_METHOD, "GET")], 1);
    assert_metric_counter(&rows, METRIC_HTTP_SERVER_REQUEST_BODY_BYTES_TOTAL, &[], 7);
    assert_metric_histogram(&rows, METRIC_HTTP_SERVER_REQUEST_BODY_SIZE_BYTES, &[(LABEL_HTTP_METHOD, "GET")], &[7.0]);
    assert_metric_histogram(
        &rows,
        METRIC_HTTP_SERVER_REQUEST_DURATION_SECONDS,
        &[(LABEL_HTTP_STATUS_CLASS, "2xx")],
        &[0.005],
    );
    assert_metric_histogram(
        &rows,
        METRIC_HTTP_SERVER_RESPONSE_BODY_SIZE_BYTES,
        &[(LABEL_HTTP_STATUS_CLASS, "2xx")],
        &[1024.0],
    );
    assert_metric_counter(&rows, METRIC_HTTP_SERVER_FAILURES_TOTAL, &[(LABEL_HTTP_STATUS_CLASS, "transport")], 1);
}

fn assert_metric_counter(rows: &[MetricRow], name: &str, labels: &[(&str, &str)], expected: u64) {
    let value = metric_debug_value(rows, name, labels);
    match value {
        DebugValue::Counter(value) => assert_eq!(*value, expected),
        other => panic!("{name} should be a counter, got {other:?}"),
    }
}

fn assert_metric_histogram(rows: &[MetricRow], name: &str, labels: &[(&str, &str)], expected: &[f64]) {
    let value = metric_debug_value(rows, name, labels);
    match value {
        DebugValue::Histogram(samples) => {
            let actual: Vec<_> = samples.iter().map(|sample| sample.0).collect();
            assert_eq!(actual, expected);
        }
        other => panic!("{name} should be a histogram, got {other:?}"),
    }
}

fn metric_debug_value<'a>(rows: &'a [MetricRow], name: &str, labels: &[(&str, &str)]) -> &'a DebugValue {
    let mut matching = rows.iter().filter(|(composite, _, _, _)| {
        composite.key().name() == name
            && labels.iter().all(|(key, value)| {
                composite
                    .key()
                    .labels()
                    .any(|label| label.key() == *key && label.value() == *value)
            })
    });
    let (_, _, _, value) = matching
        .next()
        .unwrap_or_else(|| panic!("{name} with labels {labels:?} was not recorded"));
    assert!(matching.next().is_none(), "{name} with labels {labels:?} was recorded more than once");
    value
}

#[test]
fn test_headermap_carrier_get_all() {
    let mut headers = HeaderMap::new();
    headers.append("x-custom-header", "value1".parse().unwrap());
    headers.append("x-custom-header", "value2".parse().unwrap());
    headers.insert("user-agent", "test-agent".parse().unwrap());

    let carrier = HeaderMapCarrier::new(&headers);

    // Test multi-value header
    let values = carrier.get_all("x-custom-header");
    assert!(values.is_some());
    let v = values.unwrap();
    assert_eq!(v.len(), 2);
    assert!(v.contains(&"value1"));
    assert!(v.contains(&"value2"));

    // Test single value header
    let values = carrier.get_all("user-agent");
    assert!(values.is_some());
    let v = values.unwrap();
    assert_eq!(v.len(), 1);
    assert_eq!(v[0], "test-agent");

    // Test missing header
    assert_eq!(carrier.get_all("missing-header"), None);
}

#[test]
fn test_headermap_carrier_case_insensitivity() {
    let mut headers = HeaderMap::new();
    headers.insert("content-type", "application/json".parse().unwrap());

    let carrier = HeaderMapCarrier::new(&headers);

    // HeaderMap::get is case insensitive
    assert_eq!(carrier.get("Content-Type"), Some("application/json"));
    assert_eq!(carrier.get("CONTENT-TYPE"), Some("application/json"));
}

#[derive(Clone, Copy)]
struct ObserveCategoryLayer;

#[derive(Clone)]
struct ObserveCategoryService<S> {
    inner: S,
}

impl<S> Layer<S> for ObserveCategoryLayer {
    type Service = ObserveCategoryService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ObserveCategoryService { inner }
    }
}

impl<S, ReqBody, ResBody> Service<HttpRequest<ReqBody>> for ObserveCategoryService<S>
where
    S: Service<HttpRequest<ReqBody>, Response = Response<ResBody>, Error = Infallible>,
{
    type Response = Response<ResBody>;
    type Error = Infallible;
    type Future = Ready<std::result::Result<Response<ResBody>, Infallible>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: HttpRequest<ReqBody>) -> Self::Future {
        let response = futures::executor::block_on(self.inner.call(req)).expect("infallible");
        let mut response = response;
        let seen = response.extensions().get::<RequestPathCategory>().is_some();
        response
            .headers_mut()
            .insert("x-category-seen", if seen { "true" } else { "false" }.parse().expect("header"));
        std::future::ready(Ok(response))
    }
}

#[derive(Clone, Copy)]
struct OkService;

impl<ReqBody> Service<HttpRequest<ReqBody>> for OkService {
    type Response = Response<Empty<Bytes>>;
    type Error = Infallible;
    type Future = Ready<std::result::Result<Response<Empty<Bytes>>, Infallible>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: HttpRequest<ReqBody>) -> Self::Future {
        std::future::ready(Ok(Response::new(Empty::new())))
    }
}

#[derive(Clone, Copy)]
struct RpcPathObserver;

impl<ReqBody> Service<HttpRequest<ReqBody>> for RpcPathObserver {
    type Response = Response<Empty<Bytes>>;
    type Error = Infallible;
    type Future = Ready<std::result::Result<Response<Empty<Bytes>>, Infallible>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: HttpRequest<ReqBody>) -> Self::Future {
        let mut response = Response::new(Empty::new());
        if let Some(target) = req.extensions().get::<RpcRequestTarget>() {
            response.extensions_mut().insert(target.clone());
        }
        std::future::ready(Ok(response))
    }
}

#[test]
fn rpc_request_path_service_preserves_exact_http_target() {
    let expected_path = "/node_service.NodeService/BackgroundHealStatus";
    let request = HttpRequest::builder()
        .method(Method::POST)
        .uri(format!("http://node-a:9000{expected_path}"))
        .body(())
        .expect("request");
    let mut service = RpcRequestPathService::new(RpcPathObserver);

    let response = futures::executor::block_on(service.call(request)).expect("response");
    let captured = response
        .extensions()
        .get::<RpcRequestTarget>()
        .expect("inner gRPC service should receive the exact request URI");
    assert_eq!(captured.uri.path(), expected_path);
    assert_eq!(captured.uri.authority().map(|authority| authority.as_str()), Some("node-a:9000"));
    assert_eq!(captured.method, Method::POST);
}

#[tokio::test]
#[serial_test::serial]
async fn rpc_request_path_service_advertises_msgpack_capability_only_when_requested() {
    let _ = rustfs_credentials::set_global_rpc_secret("rpc-msgpack-capability-test-secret".to_string());
    let previous_node_name = rustfs_common::get_global_local_node_name().await;
    let audience = "127.0.0.1:9000";
    rustfs_common::set_global_local_node_name(audience).await;
    let challenge = uuid::Uuid::new_v4();
    let node = InterceptedService::new(NodeServiceServer::new(make_server()), check_auth);
    let service = RpcRequestPathService::new(Routes::new(node).prepare());

    let response_for = |signed: bool, request_capability: bool| {
        let mut service = service.clone();
        async move {
            let mut request = HttpRequest::builder()
                .method(Method::POST)
                .uri(format!("http://{audience}/node_service.NodeService/Ping"))
                .header("content-type", "application/grpc")
                .body(Empty::<Bytes>::new())
                .expect("capability request");
            if signed {
                let auth = storage::gen_tonic_signature_headers(audience, "node_service.NodeService", "Ping", None)
                    .expect("signed capability request");
                request.headers_mut().extend(auth);
            }
            request.headers_mut().insert(
                "x-rustfs-rpc-boot-epoch-challenge",
                challenge.to_string().parse().expect("challenge header"),
            );
            if request_capability {
                request.headers_mut().insert(
                    "x-rustfs-rpc-msgpack-manifest-request",
                    HeaderValue::from_static("msgpack-compat-manifest-v1"),
                );
            }
            service.call(request).await.expect("capability response")
        }
    };

    let legacy = response_for(true, false).await;
    storage::verify_tonic_boot_epoch_response(audience, challenge, legacy.headers())
        .expect("signed legacy request must still receive boot-epoch proof");
    assert!(!legacy.headers().contains_key("x-rustfs-rpc-msgpack-manifest-capability"));
    assert!(
        !legacy
            .headers()
            .contains_key("x-rustfs-rpc-msgpack-manifest-capability-proof")
    );

    let capable = response_for(true, true).await;
    storage::verify_tonic_boot_epoch_response(audience, challenge, capable.headers())
        .expect("signed capable request must receive boot-epoch proof");
    assert_eq!(
        capable
            .headers()
            .get("x-rustfs-rpc-msgpack-manifest-capability")
            .and_then(|value| value.to_str().ok()),
        Some("msgpack-compat-manifest-v1")
    );
    assert!(
        capable
            .headers()
            .contains_key("x-rustfs-rpc-msgpack-manifest-capability-proof")
    );

    let unsigned = response_for(false, true).await;
    for name in [
        "x-rustfs-rpc-boot-epoch",
        "x-rustfs-rpc-boot-epoch-proof",
        "x-rustfs-rpc-replay-cache-capability",
        "x-rustfs-rpc-replay-cache-capability-proof",
        "x-rustfs-rpc-msgpack-manifest-capability",
        "x-rustfs-rpc-msgpack-manifest-capability-proof",
    ] {
        assert!(!unsigned.headers().contains_key(name), "unsigned request must not receive {name}");
    }

    rustfs_common::set_global_local_node_name(&previous_node_name).await;
}

#[tokio::test]
#[serial_test::serial]
async fn rpc_completion_waits_for_the_grpc_stream_trailer() {
    use http_body_util::StreamBody;
    use rustfs_common::trace_bus::subscribe_telemetry_trace_events;
    use tokio_stream::wrappers::ReceiverStream;

    let mut subscription = subscribe_telemetry_trace_events();
    let (tx, rx) = mpsc::channel::<std::result::Result<Frame<Bytes>, Infallible>>(2);
    let mut body = RpcCompletionBody::new(StreamBody::new(ReceiverStream::new(rx)), Instant::now(), None);

    tx.send(Ok(Frame::data(Bytes::from_static(b"rpc-data"))))
        .await
        .expect("response data frame should send");
    let frame = body
        .frame()
        .await
        .expect("response data frame")
        .expect("response body should remain valid");
    assert!(frame.is_data());
    assert!(matches!(subscription.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));

    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    tx.send(Ok(Frame::trailers(trailers)))
        .await
        .expect("response trailer should send");
    let frame = body
        .frame()
        .await
        .expect("response trailer frame")
        .expect("response body should remain valid");
    assert!(frame.is_trailers());

    let event = tokio::time::timeout(Duration::from_secs(1), subscription.recv())
        .await
        .expect("RPC completion event should arrive")
        .expect("telemetry source should remain open");
    assert_eq!(event.operation, TelemetryTraceOperation::InternalRpc);
    assert_eq!(event.status, TelemetryTraceStatus::Ok);
    assert!(event.duration > Duration::ZERO);
}

#[derive(Debug)]
struct CountingTracePropagator {
    inner: opentelemetry_sdk::propagation::TraceContextPropagator,
    extractions: Arc<AtomicUsize>,
}

impl opentelemetry::propagation::TextMapPropagator for CountingTracePropagator {
    fn inject_context(&self, cx: &opentelemetry::Context, injector: &mut dyn opentelemetry::propagation::Injector) {
        self.inner.inject_context(cx, injector);
    }

    fn extract_with_context(&self, cx: &opentelemetry::Context, extractor: &dyn Extractor) -> opentelemetry::Context {
        self.extractions.fetch_add(1, Ordering::Relaxed);
        self.inner.extract_with_context(cx, extractor)
    }

    fn fields(&self) -> opentelemetry::propagation::text_map_propagator::FieldIter<'_> {
        self.inner.fields()
    }
}

#[test]
#[serial_test::serial]
fn http_trace_disabled_span_skips_parent_extraction() {
    let extractions = Arc::new(AtomicUsize::new(0));
    global::set_text_map_propagator(CountingTracePropagator {
        inner: opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        extractions: Arc::clone(&extractions),
    });
    use tracing_subscriber::{Layer as _, layer::SubscriberExt};
    let subscriber = tracing_subscriber::Registry::default().with(
        tracing_subscriber::fmt::layer().with_filter(tracing_subscriber::filter::filter_fn(|metadata| !metadata.is_span())),
    );
    tracing::subscriber::with_default(subscriber, || {
        assert!(tracing::enabled!(Level::INFO), "the generic hint must not decide span filtering");
        let request = HttpRequest::builder()
            .header("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
            .body(())
            .expect("test HTTP request");
        assert!(make_http_trace_span(&request).is_disabled());
        assert_eq!(extractions.load(Ordering::Relaxed), 0, "disabled spans must not parse a remote parent");
    });
}

#[test]
#[serial_test::serial]
fn http_trace_span_only_subscriber_keeps_remote_parent() {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::{Layer as _, layer::SubscriberExt};

    let extractions = Arc::new(AtomicUsize::new(0));
    global::set_text_map_propagator(CountingTracePropagator {
        inner: opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        extractions: Arc::clone(&extractions),
    });
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
    let subscriber = tracing_subscriber::Registry::default().with(
        tracing_opentelemetry::layer()
            .with_tracer(provider.tracer("span-only-test"))
            .with_filter(tracing_subscriber::filter::filter_fn(|metadata| metadata.is_span())),
    );
    tracing::subscriber::with_default(subscriber, || {
        assert!(!tracing::enabled!(Level::INFO), "a span-only subscriber rejects generic hints");
        let request = HttpRequest::builder()
            .header("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
            .body(())
            .expect("test HTTP request");
        let span = make_http_trace_span(&request);
        assert!(!span.is_disabled(), "the span's own filter must determine whether it is enabled");
        let _entered = span.enter();
        assert_eq!(
            span.context().span().span_context().trace_id().to_string(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_eq!(extractions.load(Ordering::Relaxed), 1);
    });
}

#[tokio::test]
#[serial_test::serial]
async fn rpc_auth_disabled_span_does_not_warn_for_valid_trace_context() {
    let extractions = Arc::new(AtomicUsize::new(0));
    global::set_text_map_propagator(CountingTracePropagator {
        inner: opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        extractions: Arc::clone(&extractions),
    });
    let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
    let previous_node_name = rustfs_common::get_global_local_node_name().await;
    rustfs_common::set_global_local_node_name("127.0.0.1:9000").await;
    let make_request = || {
        let mut headers = storage::gen_tonic_signature_headers("127.0.0.1:9000", "node_service.NodeService", "Ping", None)
            .expect("test RPC signature should build");
        headers.insert(
            "traceparent",
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );
        let mut request = Request::new(());
        request.metadata_mut().as_mut().extend(headers);
        request.extensions_mut().insert(RpcRequestTarget {
            uri: "http://127.0.0.1:9000/node_service.NodeService/Ping"
                .parse()
                .expect("test RPC URI"),
            method: Method::POST,
        });
        request
    };
    let request = make_request();
    let incoming_headers = request.metadata().clone().into_headers();
    let context = global::get_text_map_propagator(|propagator| propagator.extract(&HeaderMapCarrier::new(&incoming_headers)));
    assert!(context.has_active_span(), "the request must exercise valid remote trace context");
    let log_file = tempfile::NamedTempFile::new().expect("create trace propagation log capture");
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(Level::WARN)
        .with_writer(Arc::new(log_file.reopen().expect("open trace propagation log writer")))
        .finish();
    extractions.store(0, Ordering::Relaxed);
    tracing::subscriber::with_default(subscriber, || {
        assert!(tracing::Span::current().is_disabled());
        assert!(check_auth(request).is_ok(), "disabled tracing must preserve RPC authentication");
    });
    let logs = std::fs::read_to_string(log_file.path()).expect("read trace propagation logs");
    assert!(logs.is_empty(), "disabled tracing is normal and must not emit a warning per RPC: {logs}");
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::{Layer as _, layer::SubscriberExt};
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
    let subscriber = tracing_subscriber::Registry::default()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("rpc-trace-test")))
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(Arc::new(log_file.reopen().expect("open enabled trace log writer")))
                .with_filter(tracing_subscriber::filter::LevelFilter::WARN),
        );
    let enabled_request = make_request();
    extractions.store(0, Ordering::Relaxed);
    tracing::subscriber::with_default(subscriber, || {
        let http_request = HttpRequest::builder()
            .uri("http://127.0.0.1:9000/node_service.NodeService/Ping")
            .header("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
            .body(())
            .expect("test RPC HTTP request");
        let span = make_http_trace_span(&http_request);
        let _entered = span.enter();
        assert!(check_auth(enabled_request).is_ok(), "enabled tracing must preserve RPC authentication");
        assert_eq!(
            extractions.load(Ordering::Relaxed),
            1,
            "the HTTP span factory must be the only parent extractor"
        );
        assert_eq!(
            span.context().span().span_context().trace_id().to_string(),
            "4bf92f3577b34da6a3ce929d0e0e4736",
            "enabled tracing must retain the remote trace parent"
        );
    });
    let logs = std::fs::read_to_string(log_file.path()).expect("read enabled trace logs");
    assert!(logs.is_empty(), "authentication must not reparent an already active HTTP span: {logs}");
    rustfs_common::set_global_local_node_name(&previous_node_name).await;
}

#[tokio::test]
#[serial_test::serial]
async fn rpc_auth_binds_post_method_authority_and_exact_path() {
    let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
    let previous_node_name = rustfs_common::get_global_local_node_name().await;
    rustfs_common::set_global_local_node_name("127.0.0.1:9000").await;
    let headers =
        storage::gen_tonic_signature_headers("127.0.0.1:9000", "node_service.NodeService", "BackgroundHealStatus", None)
            .expect("v2 auth headers should build");
    let uri: Uri = "http://127.0.0.1:9000/node_service.NodeService/BackgroundHealStatus"
        .parse()
        .expect("test RPC URI should parse");

    let mut request = Request::new(());
    request.metadata_mut().as_mut().extend(headers.clone());
    request.extensions_mut().insert(RpcRequestTarget {
        uri: uri.clone(),
        method: Method::POST,
    });
    assert!(check_auth(request).is_ok(), "matching trusted node audience should authenticate");

    let heal_headers =
        storage::gen_tonic_signature_headers("127.0.0.1:9000", "node_service.HealControlService", "HealControl", None)
            .expect("heal control auth headers should build");
    let mut heal_request = Request::new(());
    heal_request.metadata_mut().as_mut().extend(heal_headers);
    heal_request.extensions_mut().insert(RpcRequestTarget {
        uri: "http://127.0.0.1:9000/node_service.HealControlService/HealControl"
            .parse()
            .expect("heal control URI should parse"),
        method: Method::POST,
    });
    assert!(check_auth(heal_request).is_ok(), "heal control service path should authenticate");

    let tier_headers = storage::gen_tonic_signature_headers(
        "127.0.0.1:9000",
        "node_service.TierMutationControlService",
        "PrepareTierMutation",
        None,
    )
    .expect("tier mutation auth headers should build");
    let mut tier_request = Request::new(());
    tier_request.metadata_mut().as_mut().extend(tier_headers);
    tier_request.extensions_mut().insert(RpcRequestTarget {
        uri: TIER_MUTATION_PREPARE_TONIC_RPC_PATH
            .parse()
            .expect("tier mutation path should parse"),
        method: Method::POST,
    });
    assert!(check_auth(tier_request).is_ok(), "tier mutation control service path should authenticate");

    let replay_headers = storage::gen_tonic_signature_headers("127.0.0.1:9000", "node_service.NodeService", "Ping", None)
        .expect("node service auth headers should build");
    let mut cross_service_replay = Request::new(());
    cross_service_replay.metadata_mut().as_mut().extend(replay_headers);
    cross_service_replay.extensions_mut().insert(RpcRequestTarget {
        uri: HEAL_CONTROL_TONIC_RPC_PATH.parse().expect("heal control path should parse"),
        method: Method::POST,
    });
    assert!(
        check_auth(cross_service_replay).is_err(),
        "node service signature must not replay to heal control"
    );

    let replay_headers = storage::gen_tonic_signature_headers("127.0.0.1:9000", "node_service.NodeService", "Ping", None)
        .expect("node service auth headers should build");
    let mut cross_service_replay = Request::new(());
    cross_service_replay.metadata_mut().as_mut().extend(replay_headers);
    cross_service_replay.extensions_mut().insert(RpcRequestTarget {
        uri: TIER_MUTATION_PREPARE_TONIC_RPC_PATH
            .parse()
            .expect("tier mutation path should parse"),
        method: Method::POST,
    });
    assert!(
        check_auth(cross_service_replay).is_err(),
        "node service signature must not replay to tier mutation control"
    );

    rustfs_common::set_global_local_node_name("127.0.0.1:9001").await;
    let mut replay_to_other_node = Request::new(());
    replay_to_other_node.metadata_mut().as_mut().extend(headers.clone());
    replay_to_other_node.extensions_mut().insert(RpcRequestTarget {
        uri: uri.clone(),
        method: Method::POST,
    });
    assert!(
        check_auth(replay_to_other_node).is_err(),
        "same-host request must not replay across node ports"
    );

    rustfs_common::set_global_local_node_name("127.0.0.1:9000").await;
    let mut get_request = Request::new(());
    get_request.metadata_mut().as_mut().extend(headers);
    get_request.extensions_mut().insert(RpcRequestTarget {
        uri,
        method: Method::GET,
    });
    let error = check_auth(get_request).expect_err("wire GET must not reuse a POST gRPC signature");
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    assert_eq!(error.message(), "Invalid RPC request method");
    rustfs_common::set_global_local_node_name(&previous_node_name).await;
}

#[tokio::test]
#[serial_test::serial]
async fn rpc_auth_stale_boot_epoch_is_retryable_after_signature_verification() {
    let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
    let previous_node_name = rustfs_common::get_global_local_node_name().await;
    let audience = "127.0.0.1:9000";
    let path = "/node_service.NodeService/ReadAll";
    rustfs_common::set_global_local_node_name(audience).await;
    let challenge = uuid::Uuid::new_v4();
    let proof = storage::tonic_boot_epoch_response_headers(audience, challenge).expect("signed epoch proof");
    let epoch = storage::verify_tonic_boot_epoch_response(audience, challenge, &proof).expect("authenticated epoch");
    let stale_epoch = uuid::Uuid::from_u128(epoch.as_u128() ^ 1);
    let signed_headers = |audience: &str, epoch| {
        let mut headers = storage::gen_tonic_signature_headers(audience, "node_service.NodeService", "ReadAll", None)
            .expect("method-bound signature");
        let replay = storage::gen_tonic_replay_scope_headers(
            audience,
            path,
            headers["x-rustfs-timestamp"].to_str().expect("timestamp"),
            headers["x-rustfs-content-sha256"].to_str().expect("body digest"),
            epoch,
        )
        .expect("replay-scoped signature");
        headers.extend(replay);
        headers
    };
    let request = |headers: HeaderMap, peer: Option<SocketAddr>| {
        let mut request = Request::new(());
        request.metadata_mut().as_mut().extend(headers);
        request.extensions_mut().insert(RpcRequestTarget {
            uri: format!("http://{audience}{path}").parse().expect("RPC URI"),
            method: Method::POST,
        });
        // The connection stack stores this optional wrapper, not a bare RemoteAddr.
        request.extensions_mut().insert(peer.map(RemoteAddr));
        request
    };
    let log_file = tempfile::NamedTempFile::new().expect("create RPC auth log capture");
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_ansi(false)
        .with_max_level(Level::TRACE)
        .with_writer(Arc::new(log_file.reopen().expect("open RPC auth log writer")))
        .finish();
    let peer: SocketAddr = "192.0.2.10:51000".parse().expect("test peer address");
    let stale = signed_headers(audience, stale_epoch);
    tracing::subscriber::with_default(subscriber, || {
        let error = check_auth(request(stale.clone(), Some(peer))).expect_err("a stale epoch must still reject the request");
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert_eq!(error.message(), "RPC boot epoch changed");
        let mut forged = stale.clone();
        forged.insert("x-rustfs-rpc-signature-v3", HeaderValue::from_static("00"));
        let error = check_auth(request(forged, Some(peer))).expect_err("a forged stale-epoch signature must remain terminal");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        let error = check_auth(request(signed_headers("127.0.0.1:9001", stale_epoch), Some(peer)))
            .expect_err("a stale epoch must not hide an audience mismatch");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);

        let current = signed_headers(audience, epoch);
        assert!(
            check_auth(request(current.clone(), Some(peer))).is_ok(),
            "a fresh authenticated scope must succeed"
        );
        let error = check_auth(request(current, Some(peer))).expect_err("a same-epoch nonce replay must remain terminal");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        let error = check_auth(request(stale.clone(), None)).expect_err("a missing peer address must not affect authentication");
        assert_eq!(error.code(), tonic::Code::Unavailable);
    });
    rustfs_common::set_global_local_node_name(&previous_node_name).await;

    let logs = std::fs::read_to_string(log_file.path()).expect("read RPC auth logs");
    let events: Vec<serde_json::Value> = logs
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("valid JSON log event"))
        .filter(|event| event["fields"]["event"] == EVENT_RPC_SIGNATURE_VERIFICATION_FAILED)
        .collect();
    assert_eq!(events.len(), 5, "each authentication rejection must retain its diagnostic event");
    let stale_events: Vec<_> = events
        .iter()
        .filter(|event| event["fields"]["failure_reason"] == "stale_boot_epoch")
        .collect();
    assert_eq!(stale_events.len(), 2);
    for event in &stale_events {
        assert_eq!(event["level"], "WARN");
        assert_eq!(event["fields"]["result"], "retryable_rejection");
        assert_eq!(event["fields"]["rpc_method"], "ReadAll");
    }
    assert_eq!(stale_events[0]["fields"]["peer_addr"], peer.to_string());
    assert_eq!(stale_events[1]["fields"]["peer_addr"], "unknown");
    for event in events
        .iter()
        .filter(|event| event["fields"]["failure_reason"] != "stale_boot_epoch")
    {
        assert_eq!(event["level"], "ERROR");
        assert_eq!(event["fields"]["result"], "rejected");
        assert_eq!(event["fields"]["peer_addr"], peer.to_string());
    }
    assert!(!logs.contains("rpc-http-test-secret"), "logs must not expose the RPC secret");
    for header in ["x-rustfs-signature", "x-rustfs-rpc-signature-v2", "x-rustfs-rpc-signature-v3"] {
        if let Some(signature) = stale.get(header) {
            assert!(
                !logs.contains(signature.to_str().expect("ASCII signature")),
                "logs must not expose {header}"
            );
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn authenticated_background_rpc_enforces_receiver_capacity_on_http_and_grpc() {
    use rustfs_concurrency::adaptive::{
        AdaptiveAdmission, FeedbackController, FeedbackObservation, NodeAdmission, ResourcePressure,
    };
    use std::num::NonZeroU16;
    use storage::DiskAPI;

    const CHILD: &str = "RUSTFS_BACKGROUND_MEMORY_RPC_TEST_CHILD";
    const TEST: &str = "server::http::tests::authenticated_background_rpc_enforces_receiver_capacity_on_http_and_grpc";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .expect("isolated process-wide memory owner test");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "receiver memory integration: {stdout}{stderr}");
        assert!(
            stdout.contains("BACKGROUND_MEMORY_RPC_OK"),
            "missing transport execution evidence: {stdout}"
        );
        return;
    }
    let memory = crate::storage_api::startup::background::BackgroundMemoryBudget::new();
    assert!(memory.install(), "isolated test installs the production process owner once");

    temp_env::async_with_vars(
        [
            ("RUSTFS_INTERNODE_PREWARM", Some("false")),
            ("RUSTFS_INTERNODE_IDEMPOTENT_READ_RETRIES", Some("0")),
        ],
        async {
            let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
            assert!(
                crate::startup_background::background_node_admission().is_none(),
                "requires an unpublished owner"
            );
            let root = tempfile::tempdir().expect("receiver disk");
            tokio::fs::create_dir(root.path().join("bucket"))
                .await
                .expect("fixture bucket");
            const DATA: &[u8] = b"receiver-owned resource";
            tokio::fs::write(root.path().join("bucket/object"), DATA)
                .await
                .expect("fixture object");
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("receiver listener");
            let address = listener.local_addr().expect("receiver address");
            // A URL path needs a leading '/' and forward slashes; a Windows
            // path such as `C:\Users\...` has neither, so it would run into the port.
            let disk_path = root.path().to_string_lossy().replace('\\', "/");
            let disk_path = if disk_path.starts_with('/') {
                disk_path
            } else {
                format!("/{disk_path}")
            };
            let mut endpoint = Endpoint::try_from(format!("http://{address}{disk_path}").as_str()).expect("receiver endpoint");
            endpoint.is_local = true;
            endpoint.set_pool_index(0);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(0);
            storage::init_local_disks(EndpointServerPools::from(vec![PoolEndpoints {
                legacy: false,
                set_count: 1,
                drives_per_set: 1,
                endpoints: Endpoints::from(vec![endpoint.clone()]),
                cmd_line: "receiver-admission-test".into(),
                platform: "test".into(),
            }]))
            .await
            .expect("register receiver disk");
            let disk = storage::find_local_disk_by_ref(&endpoint.to_string())
                .await
                .expect("registered local disk");
            let physical = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
            let node_owner = NodeAdmission::new(NonZeroU16::MIN);
            let sender_owner = NodeAdmission::new(NonZeroU16::MIN);
            let previous_name = rustfs_common::get_global_local_node_name().await;
            rustfs_common::set_global_local_node_name(&address.to_string()).await;
            let node = InterceptedService::new(NodeServiceServer::new(make_server()), check_auth);
            let fallback = tower::service_fn(|_| async { Ok::<_, Infallible>(Response::new(rustfs_s3_types::Body::empty())) });
            let service = hybrid(
                InternodeRpcService::new(fallback),
                RpcRequestPathService::new(Routes::new(node).prepare()),
            );
            let server = tokio::spawn(async move {
                let mut connections = tokio::task::JoinSet::new();
                loop {
                    let (socket, _) = listener.accept().await.expect("receiver connection");
                    let service = service.clone();
                    connections.spawn(async move {
                        let _ = ConnBuilder::new(TokioExecutor::new())
                            .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                            .await;
                    });
                }
            });
            let mut remote_endpoint = endpoint.clone();
            remote_endpoint.is_local = false;
            let remote = storage::new_disk(
                &remote_endpoint,
                &storage::DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await
            .expect("production remote client");
            let mut controller = FeedbackController::new();
            for (generation, phase) in ["disabled", "physical_closed", "memory_closed", "ready", "node_busy"]
                .into_iter()
                .enumerate()
            {
                memory.set_sampled_limit(if phase == "memory_closed" { 0 } else { 4 * 1024 * 1024 }, Duration::from_secs(30));
                if phase == "physical_closed" {
                    let headers =
                        storage::with_remote_background_io(Some(storage::RemoteBackgroundIo::new(sender_owner.clone())), async {
                            storage::gen_tonic_signature_headers(
                                &address.to_string(),
                                "node_service.NodeService",
                                "ReadAll",
                                None,
                            )
                        })
                        .await
                        .expect("early request signature");
                    let mut request = HttpRequest::builder()
                        .method(Method::POST)
                        .uri(format!("http://{address}/node_service.NodeService/ReadAll"))
                        .body(())
                        .expect("early request");
                    request.headers_mut().extend(headers);
                    let mut early_service =
                        RpcRequestPathService::new(tower::service_fn(|request: HttpRequest<()>| async move {
                            let (parts, ()) = request.into_parts();
                            let mut request = Request::new(());
                            request.metadata_mut().as_mut().extend(parts.headers);
                            *request.extensions_mut() = parts.extensions;
                            assert_eq!(
                                check_auth(request)
                                    .expect_err("request entered before admission was enabled")
                                    .code(),
                                tonic::Code::ResourceExhausted
                            );
                            Ok::<_, Infallible>(Response::new(Empty::<Bytes>::new()))
                        }));
                    let early_request = early_service.call(request);
                    crate::startup_background::install_background_node_admission_for_test(node_owner.clone());
                    early_request.await.expect("startup race must fail closed");
                }
                node_owner.update(
                    &mut controller,
                    Some(FeedbackObservation {
                        generation: u64::try_from(generation + 1).expect("small generation"),
                        max_concurrency: 1,
                        pressure: ResourcePressure::Unknown,
                        completed_units: None,
                    }),
                );
                physical.set_limit(if phase == "physical_closed" { 0 } else { 1 });
                disk.physical_admission()
                    .expect("physical binding")
                    .set_test_capacity(vec![physical.clone()])
                    .expect("renew receiver device plan");
                let held = (phase == "node_busy").then(|| node_owner.try_acquire().expect("occupy receiver node"));
                for background in [false, true] {
                    for stream in [false, true] {
                        let operation = async {
                            if stream {
                                let mut reader = remote.read_file_stream("bucket", "object", 0, DATA.len()).await?;
                                let mut bytes = Vec::new();
                                reader.read_to_end(&mut bytes).await?;
                                Ok(bytes)
                            } else {
                                remote.read_all("bucket", "object").await.map(|bytes| bytes.to_vec())
                            }
                        };
                        let result = tokio::time::timeout(
                            Duration::from_secs(5),
                            storage::with_remote_background_io(
                                background.then(|| storage::RemoteBackgroundIo::new(sender_owner.clone())),
                                operation,
                            ),
                        )
                        .await
                        .expect("receiver must defer without waiting under storage locks");
                        if !background || phase == "ready" {
                            assert_eq!(
                                result
                                    .unwrap_or_else(|error| panic!("{phase}, background={background}, stream={stream}: {error}")),
                                DATA,
                                "{phase}, background={background}, stream={stream}"
                            );
                        } else {
                            assert!(
                                result.is_err(),
                                "{phase}, stream={stream}: background request bypassed receiver admission"
                            );
                        }
                        assert_eq!(node_owner.snapshot().active, u32::from(held.is_some()));
                        tokio::time::timeout(Duration::from_secs(1), async {
                            while physical.snapshot().active != 0 {
                                tokio::task::yield_now().await;
                            }
                        })
                        .await
                        .expect("receiver native I/O and response body must drain");
                        assert_eq!(physical.snapshot().active, 0, "completed response releases receiver device");
                        assert_eq!(memory.snapshot().used, 0, "completed response releases native buffer storage");
                    }
                }
                drop(held);
            }
            assert_eq!(node_owner.completed(), Some(2), "failed response bodies do not count completed work");
            assert_eq!(physical.completed(), Some(2));
            let mut upload = reqwest::Url::parse(&format!("http://{address}/rustfs/rpc/put_file_stream")).expect("upload URL");
            upload.query_pairs_mut().extend_pairs([
                ("disk", endpoint.to_string().as_str()),
                ("volume", "bucket"),
                ("path", "incomplete"),
                ("append", "false"),
                ("size", "4"),
            ]);
            let headers =
                storage::with_remote_background_io(Some(storage::RemoteBackgroundIo::new(sender_owner.clone())), async {
                    storage::gen_signature_headers(upload.as_str(), &Method::PUT)
                })
                .await
                .expect("background upload signature");
            let response = reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("upload client")
                .put(upload)
                .headers(headers)
                .body("bad")
                .send()
                .await
                .expect("incomplete upload response");
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let message = response.text().await.expect("upload error body");
            assert!(message.contains("body size mismatch"), "unexpected upload failure: {message}");
            assert!(root.path().join("bucket/incomplete").exists(), "file creation completed before failure");
            assert_eq!(node_owner.completed(), Some(2), "failed upload must not count its successful preparation");
            assert_eq!(physical.completed(), Some(2));
            let large = tokio::fs::File::create(root.path().join("bucket/large"))
                .await
                .expect("large response fixture");
            const LARGE_LENGTH: usize = 64 * 1024 * 1024;
            large
                .set_len(u64::try_from(LARGE_LENGTH).expect("fixture length"))
                .await
                .expect("sparse response size");
            drop(large);
            let mut reader = storage::with_remote_background_io(
                Some(storage::RemoteBackgroundIo::new(sender_owner.clone())),
                remote.read_file_stream("bucket", "large", 0, LARGE_LENGTH),
            )
            .await
            .expect("admitted streaming response");
            let mut first_byte = [1];
            reader.read_exact(&mut first_byte).await.expect("response body started");
            assert_eq!(first_byte, [0]);
            assert_eq!(node_owner.snapshot().active, 0, "stream body cannot retain the handler's node unit");
            assert_eq!(physical.snapshot().active, 1, "escaped response keeps its receiver disk capacity");
            let retained = memory.snapshot().used;
            assert!(
                retained > 0 && retained <= memory.snapshot().limit,
                "live response retains bounded receiver storage"
            );
            drop(reader);
            tokio::time::timeout(Duration::from_secs(5), async {
                while physical.snapshot().active != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("disconnect must retire the receiver stream and native reads");
            assert_eq!(memory.snapshot().used, 0, "disconnect releases the actual receiver buffer");
            assert_eq!(node_owner.completed(), Some(2), "disconnected body must not count as completed work");
            assert_eq!(physical.completed(), Some(2));
            for (path, length) in [("object", 0), ("large", LARGE_LENGTH)] {
                let mut reader = storage::with_remote_background_io(
                    Some(storage::RemoteBackgroundIo::new(sender_owner.clone())),
                    remote.read_file_stream("bucket", path, 0, length),
                )
                .await
                .expect("open valid stream before injecting truncation");
                if length != 0 {
                    reader.read_exact(&mut first_byte).await.expect("bounded body started");
                    let file = tokio::fs::OpenOptions::new()
                        .write(true)
                        .open(root.path().join("bucket/large"))
                        .await
                        .expect("open truncation fixture");
                    file.set_len(1)
                        .await
                        .expect("inject short source after valid response headers");
                }
                let mut bytes = Vec::new();
                let result = reader.read_to_end(&mut bytes).await;
                if length == 0 {
                    result.expect("unbounded stream reaches EOF");
                    assert_eq!(bytes, DATA);
                } else {
                    assert!(result.is_err(), "short response must fail its declared Content-Length");
                }
                drop(reader);
                tokio::time::timeout(Duration::from_secs(5), async {
                    while physical.snapshot().active != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("finished stream releases physical ownership");
                assert_eq!(node_owner.completed(), Some(3), "only a complete body credits progress");
                assert_eq!(physical.completed(), Some(3));
                assert_eq!(memory.snapshot().used, 0);
            }
            let warm_writer = remote
                .create_file("bucket", "bucket", "writer-capability", 0)
                .await
                .expect("negotiate writer authentication before testing payload admission");
            drop(warm_writer);
            let source_disk = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
            memory.set_sampled_limit(0, Duration::ZERO);
            let denied = storage::with_background_resource_unit(
                source_disk.try_acquire().expect("sender disk admission"),
                storage::with_remote_background_io(
                    Some(storage::RemoteBackgroundIo::new(sender_owner.clone())),
                    remote.create_file("bucket", "bucket", "client-memory-closed", i64::try_from(DATA.len()).expect("size")),
                ),
            )
            .await;
            let error = match denied {
                Ok(_) => panic!("closed sender memory budget must reject the HTTP writer"),
                Err(error) => error,
            };
            let error = std::io::Error::from(error);
            assert_eq!(
                error.kind(),
                std::io::ErrorKind::WouldBlock,
                "sender memory denial remains retryable: {error}"
            );
            assert_eq!(source_disk.snapshot().active, 0);
            assert_eq!(memory.snapshot().used, 0);
            assert!(!root.path().join("bucket/client-memory-closed").exists());
            assert_eq!(node_owner.completed(), Some(3));

            memory.set_sampled_limit(4 * 1024 * 1024, Duration::from_secs(30));
            node_owner.update(
                &mut controller,
                Some(FeedbackObservation {
                    generation: 6,
                    max_concurrency: 1,
                    pressure: ResourcePressure::Unknown,
                    completed_units: None,
                }),
            );
            disk.physical_admission()
                .expect("physical binding")
                .set_test_capacity(vec![physical.clone()])
                .expect("renew upload receiver device plan");
            let mut writer = storage::with_background_resource_unit(
                source_disk.try_acquire().expect("sender disk admission"),
                storage::with_remote_background_io(
                    Some(storage::RemoteBackgroundIo::new(sender_owner.clone())),
                    remote.create_file("bucket", "bucket", "accounted-upload", i64::try_from(DATA.len()).expect("size")),
                ),
            )
            .await
            .expect("admitted production HTTP writer");
            assert_eq!(source_disk.snapshot().active, 0, "escaped HTTP writer retains only memory ownership");
            assert_eq!(memory.snapshot().used, 1024 * 1024, "sender reserves the whole pending chunk");
            writer
                .write_all(DATA)
                .await
                .expect("write authenticated body after leaving sender scope");
            tokio::time::timeout(Duration::from_secs(5), writer.shutdown())
                .await
                .expect("bounded authenticated upload")
                .expect("authenticated upload completes");
            drop(writer);
            tokio::time::timeout(Duration::from_secs(5), async {
                while memory.snapshot().used != 0 || physical.snapshot().active != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("sender frames and receiver native writes release their storage");
            assert_eq!(
                tokio::fs::read(root.path().join("bucket/accounted-upload"))
                    .await
                    .expect("uploaded bytes"),
                DATA
            );
            assert_eq!(node_owner.completed(), Some(4), "complete authenticated upload earns one completion");
            assert_eq!(physical.completed(), Some(4));
            remote.close().await.expect("close remote client");
            disk.close().await.expect("stop receiver disk monitors");
            server.abort();
            assert!(server.await.expect_err("stop fixture server").is_cancelled());
            rustfs_common::set_global_local_node_name(&previous_name).await;
        },
    )
    .await;
    println!("BACKGROUND_MEMORY_RPC_OK");
}

#[tokio::test]
#[serial_test::serial]
async fn rpc_auth_read_all_recovers_after_stale_boot_epoch() {
    use storage::DiskAPI;

    temp_env::async_with_vars(
        [
            ("RUSTFS_INTERNODE_IDEMPOTENT_READ_RETRIES", Some("1")),
            ("RUSTFS_INTERNODE_PREWARM", Some("false")),
        ],
        async {
            let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind ReadAll epoch recovery peer");
            let addr = listener.local_addr().expect("ReadAll recovery address");
            let audience = addr.to_string();
            let previous_node_name = rustfs_common::get_global_local_node_name().await;
            rustfs_common::set_global_local_node_name(&audience).await;
            let challenge = uuid::Uuid::new_v4();
            let proof = storage::tonic_boot_epoch_response_headers(&audience, challenge).expect("current epoch proof");
            let epoch = storage::verify_tonic_boot_epoch_response(&audience, challenge, &proof).expect("current epoch");
            let stale_epoch = uuid::Uuid::from_u128(epoch.as_u128() ^ 1);
            let admitted = Arc::new(AtomicUsize::new(0));
            let admitted_by_server = Arc::clone(&admitted);
            let node = InterceptedService::new(NodeServiceServer::new(make_server()), move |request: Request<()>| {
                let request = check_auth(request)?;
                assert!(
                    request.extensions().get::<Option<RemoteAddr>>().copied().flatten().is_some(),
                    "production auth must receive the connection's optional peer address"
                );
                admitted_by_server.fetch_add(1, Ordering::SeqCst);
                Ok(request)
            });
            let scopes = Arc::new(Mutex::new(Vec::new()));
            let observed_scopes = Arc::clone(&scopes);
            let service = ServiceBuilder::new()
                .map_request(move |mut request: HttpRequest<hyper::body::Incoming>| {
                    assert_eq!(request.uri().path(), "/node_service.NodeService/ReadAll");
                    let mut scopes = observed_scopes.lock().expect("captured replay scopes");
                    if scopes.is_empty() {
                        assert!(
                            !request.headers().contains_key("x-rustfs-rpc-boot-epoch"),
                            "the fresh peer must start without a cached epoch"
                        );
                        // Inject a correctly signed stale scope at the transport boundary.
                        // The retry must learn its scope from the real server response proof.
                        let replay = storage::gen_tonic_replay_scope_headers(
                            &audience,
                            request.uri().path(),
                            request.headers()["x-rustfs-timestamp"].to_str().expect("timestamp"),
                            request.headers()["x-rustfs-content-sha256"].to_str().expect("body digest"),
                            stale_epoch,
                        )
                        .expect("signed stale scope");
                        request.headers_mut().extend(replay);
                    }
                    let parse_uuid = |name: &str| {
                        uuid::Uuid::parse_str(request.headers()[name].to_str().expect("UUID header"))
                            .expect("valid replay scope UUID")
                    };
                    scopes.push((parse_uuid("x-rustfs-rpc-boot-epoch"), parse_uuid("x-rustfs-rpc-replay-nonce")));
                    request
                })
                .service(RpcRequestPathService::new(Routes::new(node).prepare()));
            let server = tokio::spawn(async move {
                let mut connections = tokio::task::JoinSet::new();
                loop {
                    // A retried bulk read can use a different physical channel.
                    let Ok((socket, peer)) = listener.accept().await else {
                        break;
                    };
                    let service = ServiceBuilder::new()
                        .layer(AddExtensionLayer::new(Some(RemoteAddr(peer))))
                        .service(service.clone());
                    connections.spawn(async move {
                        let _ = ConnBuilder::new(TokioExecutor::new())
                            .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                            .await;
                    });
                }
            });
            let mut endpoint =
                Endpoint::try_from(format!("http://{addr}/missing-read-all-disk").as_str()).expect("ReadAll remote endpoint");
            endpoint.is_local = false;
            let disk = storage::new_disk(
                &endpoint,
                &storage::DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await
            .expect("production remote disk client");
            let result = tokio::time::timeout(Duration::from_secs(10), disk.read_all("bucket", "object")).await;
            server.abort();
            let _ = server.await;
            rustfs_common::set_global_local_node_name(&previous_node_name).await;

            let error = result
                .expect("bounded ReadAll retry must complete")
                .expect_err("missing disk must remain an error");
            assert_eq!(
                error.to_string(),
                "io error io error cannot find disk",
                "the retry must reach the real ReadAll missing-disk handler"
            );
            let scopes = scopes.lock().expect("captured replay scopes");
            assert_eq!(scopes.len(), 2, "stale epoch recovery must use one bounded retry");
            assert_eq!(scopes[0].0, stale_epoch);
            assert_eq!(scopes[1].0, epoch, "the retry must use the authenticated response epoch");
            assert_ne!(scopes[0].1, scopes[1].1, "the retry must carry a fresh replay nonce");
            assert_eq!(admitted.load(Ordering::SeqCst), 1, "the stale request must not reach the handler");
        },
    )
    .await;
}

#[test]
fn rpc_auth_resource_exhaustion_does_not_report_invalid_credentials() {
    for source in [
        storage::RpcReplayCacheAdmissionError::Capacity,
        storage::RpcReplayCacheAdmissionError::MemoryBudget,
    ] {
        let error = std::io::Error::new(std::io::ErrorKind::WouldBlock, source);
        let status = rpc_auth_failure_status(&error);
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        let api = crate::error::ApiError::from(crate::storage_api::error::StorageError::from(status));
        let response = s3s::S3Error::from(api);
        assert_eq!(response.status_code(), Some(http::StatusCode::SERVICE_UNAVAILABLE));
    }
    for message in [
        "RPC request replay detected",
        "Invalid RPC v2 signature",
        "Missing signature header",
    ] {
        assert_eq!(
            rpc_auth_failure_status(&std::io::Error::other(message)).code(),
            tonic::Code::Unauthenticated
        );
    }
    assert_eq!(
        rpc_auth_failure_status(&std::io::Error::other("RPC boot epoch is stale")).code(),
        tonic::Code::Unavailable
    );
}

#[test]
fn rpc_auth_failure_verified_signature_classifies_post_hmac_errors_only() {
    for error in [
        std::io::Error::new(std::io::ErrorKind::WouldBlock, storage::RpcReplayCacheAdmissionError::Capacity),
        std::io::Error::new(std::io::ErrorKind::WouldBlock, storage::RpcReplayCacheAdmissionError::MemoryBudget),
        std::io::Error::new(std::io::ErrorKind::OutOfMemory, "replay cache allocation failed"),
        std::io::Error::other("RPC boot epoch is stale"),
        std::io::Error::other("RPC replay-scoped authentication required"),
        std::io::Error::other("RPC request replay detected"),
        std::io::Error::other("RPC replay cache unavailable"),
        std::io::Error::other("RPC request timestamp expired after clock regression"),
    ] {
        let reason = storage::tonic_rpc_auth_failure_reason(&error);
        assert!(
            rpc_auth_failure_verified_signature(&error, reason),
            "post-HMAC error ({reason}) must allow boot-epoch/capability proofs"
        );
    }

    for error in [
        std::io::Error::other("Missing signature header"),
        std::io::Error::other("Invalid signature"),
        std::io::Error::other("RPC v2 authentication required"),
        std::io::Error::other("Invalid RPC v2 signature"),
        std::io::Error::other("Invalid RPC replay scope signature"),
        std::io::Error::other("Request timestamp expired"),
        std::io::Error::other("Missing RPC boot epoch"),
        std::io::Error::other("RPC background admission requires v2 authentication"),
        std::io::Error::other("opaque failure"),
    ] {
        let reason = storage::tonic_rpc_auth_failure_reason(&error);
        assert!(
            !rpc_auth_failure_verified_signature(&error, reason),
            "pre-HMAC error ({reason}) must never receive boot-epoch/capability proofs"
        );
    }
}

#[tokio::test]
#[serial_test::serial]
async fn rpc_boot_epoch_proof_requires_verified_request_signature() {
    let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
    let previous_node_name = rustfs_common::get_global_local_node_name().await;
    let audience = "127.0.0.1:9000";
    let ping = "/node_service.NodeService/Ping";
    let read_all = "/node_service.NodeService/ReadAll";
    rustfs_common::set_global_local_node_name(audience).await;

    let node = InterceptedService::new(NodeServiceServer::new(make_server()), check_auth);
    let mut service = RpcRequestPathService::new(Routes::new(node).prepare());

    let epoch_probe_challenge = uuid::Uuid::new_v4();
    let current_epoch = storage::verify_tonic_boot_epoch_response(
        audience,
        epoch_probe_challenge,
        &storage::tonic_boot_epoch_response_headers(audience, epoch_probe_challenge).expect("current epoch proof"),
    )
    .expect("current boot epoch");
    let stale_epoch = uuid::Uuid::from_u128(current_epoch.as_u128() ^ 1);

    let signed_v2 =
        storage::gen_tonic_signature_headers(audience, "node_service.NodeService", "Ping", None).expect("method-bound signature");
    let mut signed_v3_current = signed_v2.clone();
    signed_v3_current.extend(
        storage::gen_tonic_replay_scope_headers(
            audience,
            ping,
            signed_v2["x-rustfs-timestamp"].to_str().expect("timestamp"),
            signed_v2["x-rustfs-content-sha256"].to_str().expect("body digest"),
            current_epoch,
        )
        .expect("current-epoch replay-scoped signature"),
    );
    let signed_v3_replay = signed_v3_current.clone();
    let mut signed_v3_stale = signed_v2.clone();
    signed_v3_stale.extend(
        storage::gen_tonic_replay_scope_headers(
            audience,
            ping,
            signed_v2["x-rustfs-timestamp"].to_str().expect("timestamp"),
            signed_v2["x-rustfs-content-sha256"].to_str().expect("body digest"),
            stale_epoch,
        )
        .expect("stale-epoch replay-scoped signature"),
    );
    let mut forged_v2 = signed_v2.clone();
    forged_v2.insert("x-rustfs-rpc-signature-v2", HeaderValue::from_static("invalid"));
    let mut forged_v3 = signed_v3_stale.clone();
    forged_v3.insert("x-rustfs-rpc-signature-v3", HeaderValue::from_static("invalid"));
    let cross_method = signed_v2.clone();
    let unrouted_signed = signed_v2.clone();

    for (label, path, headers, expect_proof) in [
        ("signed v2 ping", ping, signed_v2, true),
        ("signed v3 current epoch ping", ping, signed_v3_current, true),
        ("replayed signed v3 ping", ping, signed_v3_replay, true),
        ("signed v3 stale epoch ping", ping, signed_v3_stale, true),
        ("forged v2 ping", ping, forged_v2, false),
        ("forged v3 ping", ping, forged_v3, false),
        ("cross-method v2 read_all", read_all, cross_method, false),
        ("unsigned ping", ping, HeaderMap::new(), false),
        ("unrouted unsigned", "/unrouted.Service/Method", HeaderMap::new(), false),
        ("unrouted signed", "/unrouted.Service/Method", unrouted_signed, false),
    ] {
        let challenge = uuid::Uuid::new_v4();
        let mut request = HttpRequest::builder()
            .method(Method::POST)
            .uri(format!("http://{audience}{path}"))
            .header("content-type", "application/grpc")
            .header("x-rustfs-rpc-boot-epoch-challenge", challenge.to_string())
            .header("x-rustfs-rpc-msgpack-manifest-request", "msgpack-compat-manifest-v1")
            .body(Empty::<Bytes>::new())
            .expect("request");
        request.headers_mut().extend(headers);
        let response = service.call(request).await.expect("response");
        if expect_proof {
            let verified_epoch = storage::verify_tonic_boot_epoch_response(audience, challenge, response.headers())
                .unwrap_or_else(|err| panic!("{label} must receive verifiable boot-epoch proof: {err}"));
            assert_eq!(verified_epoch, current_epoch, "{label} must return current boot epoch");
            assert!(
                response.headers().contains_key("x-rustfs-rpc-replay-cache-capability-proof"),
                "{label} must receive replay-cache capability proof"
            );
            assert!(
                response
                    .headers()
                    .contains_key("x-rustfs-rpc-msgpack-manifest-capability-proof"),
                "{label} must receive requested msgpack capability proof"
            );
            continue;
        }
        for name in [
            "x-rustfs-rpc-boot-epoch",
            "x-rustfs-rpc-boot-epoch-proof",
            "x-rustfs-rpc-replay-cache-capability",
            "x-rustfs-rpc-replay-cache-capability-proof",
            "x-rustfs-rpc-msgpack-manifest-capability",
            "x-rustfs-rpc-msgpack-manifest-capability-proof",
        ] {
            assert!(
                !response.headers().contains_key(name),
                "{label} ({path}) must not return {name} to an unverified caller"
            );
        }
    }

    // Verify that a post-HMAC ResourceExhausted rejection from background admission still
    // raises `RpcSignatureVerified` so the peer does not falsely revoke capabilities.
    let bg_owner = rustfs_concurrency::adaptive::NodeAdmission::new(std::num::NonZeroU16::MIN);
    let bg_headers = storage::with_remote_background_io(Some(storage::RemoteBackgroundIo::new(bg_owner)), async {
        storage::gen_tonic_signature_headers(audience, "node_service.NodeService", "ReadAll", None)
    })
    .await
    .expect("signed background RPC headers");
    let verified_marker = RpcSignatureVerified::default();
    let mut bg_request = Request::new(());
    bg_request.metadata_mut().as_mut().extend(bg_headers);
    bg_request.extensions_mut().insert(RpcRequestTarget {
        uri: format!("http://{audience}{read_all}").parse().expect("RPC URI"),
        method: Method::POST,
    });
    bg_request.extensions_mut().insert(verified_marker.clone());
    let bg_error = check_auth(bg_request).expect_err("background request without admission token must reject");
    assert_eq!(bg_error.code(), tonic::Code::ResourceExhausted);
    assert!(
        verified_marker.is_verified(),
        "post-HMAC ResourceExhausted rejection must still mark RpcSignatureVerified"
    );

    rustfs_common::set_global_local_node_name(&previous_node_name).await;
}

#[tokio::test]
#[serial_test::serial]
async fn rpc_auth_rejection_records_failure_reason_metric() {
    let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
    let previous_node_name = rustfs_common::get_global_local_node_name().await;
    rustfs_common::set_global_local_node_name("127.0.0.1:9000").await;
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    with_local_recorder(&recorder, || {
        let mut request = Request::new(());
        request.extensions_mut().insert(RpcRequestTarget {
            uri: "http://127.0.0.1:9000/node_service.NodeService/ReadAll"
                .parse()
                .expect("test RPC URI should parse"),
            method: Method::POST,
        });
        let error = check_auth(request).expect_err("missing signature must be rejected");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert_eq!(error.message(), "No valid auth token");
    });

    let entries: Vec<_> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(composite, _, _, _)| composite.key().name() == "rustfs_system_network_internode_rpc_auth_failures_total")
        .collect();
    assert_eq!(entries.len(), 1);
    let labels: HashMap<_, _> = entries[0]
        .0
        .key()
        .labels()
        .map(|label| (label.key().to_string(), label.value().to_string()))
        .collect();
    assert_eq!(labels.get("operation").map(String::as_str), Some(INTERNODE_OPERATION_GRPC_READ_ALL));
    assert_eq!(labels.get("backend").map(String::as_str), Some(INTERNODE_TRANSPORT_BACKEND_GRPC));
    assert_eq!(labels.get("failure_reason").map(String::as_str), Some("missing_v1_signature"));
    assert!(labels.get("server").is_some_and(|value| !value.is_empty()));

    rustfs_common::set_global_local_node_name(&previous_node_name).await;
}

/// Rolling-upgrade compatibility anchor for <https://github.com/rustfs/backlog/issues/1327>:
/// a legacy-only peer (constant-target signature, no v2 headers) must keep authenticating
/// through the real production path (`check_auth` + `RpcRequestTarget` extension), and every
/// such acceptance must increment the v1-fallback convergence counter exactly once. That
/// counter reading zero fleet-wide is the precondition for ever enabling
/// `RUSTFS_INTERNODE_RPC_SIGNATURE_STRICT`.
#[tokio::test]
#[serial_test::serial]
async fn rpc_auth_accepts_legacy_only_peer_and_counts_v1_fallback() {
    use rustfs_io_metrics::internode_metrics::global_internode_metrics;

    let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
    let previous_node_name = rustfs_common::get_global_local_node_name().await;
    rustfs_common::set_global_local_node_name("127.0.0.1:9000").await;

    // Exactly what an old peer sends on the gRPC plane: the legacy constant-target signature
    // and timestamp headers, nothing else.
    let legacy_headers = storage::gen_signature_headers(TONIC_RPC_PREFIX, &Method::GET).expect("legacy headers should build");
    let mut request = Request::new(());
    request.metadata_mut().as_mut().extend(legacy_headers);
    request.extensions_mut().insert(RpcRequestTarget {
        uri: "http://127.0.0.1:9000/node_service.NodeService/Ping"
            .parse()
            .expect("test RPC URI should parse"),
        method: Method::POST,
    });

    let before = global_internode_metrics().snapshot().signature_v1_fallback_total;
    assert!(
        check_auth(request).is_ok(),
        "a legacy-only peer must keep authenticating during rolling upgrades"
    );
    let after = global_internode_metrics().snapshot().signature_v1_fallback_total;
    assert_eq!(
        after,
        before + 1,
        "an accepted legacy-only request must increment signature_v1_fallback_total exactly once"
    );

    rustfs_common::set_global_local_node_name(&previous_node_name).await;
}

#[tokio::test]
#[serial_test::serial]
async fn scoped_dirty_usage_peer_probe_reaches_handler_through_production_auth() {
    let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind scoped ACK auth test");
    let addr = listener.local_addr().expect("listener address");
    let previous_node_name = rustfs_common::get_global_local_node_name().await;
    rustfs_common::set_global_local_node_name(&addr.to_string()).await;
    let node = InterceptedService::new(NodeServiceServer::new(make_server()), check_auth);
    let scanner = InterceptedService::new(storage::tonic_service::make_scanner_control_server(), check_auth);
    let service = RpcRequestPathService::new(Routes::new(node).add_service(scanner).prepare());
    let service = crate::server::ReadinessGateLayer::new(Arc::new(rustfs_common::GlobalReadiness::new())).layer(service);
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("accept test connection");
        ConnBuilder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
            .await
            .expect("serve scoped ACK auth test");
    });
    let host = rustfs_utils::XHost::try_from(addr.to_string()).expect("peer address");
    let client = storage::PeerRestClient::new(host, format!("http://{addr}"));
    let result = client
        .scanner_scoped_dirty_usage_capability(
            "11111111-1111-1111-1111-111111111111".to_string(),
            "a".repeat(32),
            vec![ScannerScopedDirtyUsageAckEntry {
                bucket: "photos".to_string(),
                bucket_incarnation: uuid::Uuid::from_u128(0x11111111111111111111111111111111),
                generation: 8,
            }],
        )
        .await;
    client.evict_connection().await;
    server.abort();
    let _ = server.await;
    rustfs_common::set_global_local_node_name(&previous_node_name).await;
    let error = result
        .expect_err("probe must fail closed without the requested storage owner")
        .to_string();
    assert!(
        error.contains("storage layer is not initialized") || error.contains("scoped dirty usage peer or process changed"),
        "signed probe must pass production path authentication and reach owner validation: {error}"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn cold_delete_recovery_discovery_uses_production_body_auth() {
    use storage::DiskAPI;
    temp_env::async_with_vars([("RUSTFS_INTERNODE_RPC_BODY_DIGEST_STRICT", Some("false"))], async {
        let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind recovery RPC peer");
        let addr = listener.local_addr().expect("recovery RPC address");
        let previous_node_name = rustfs_common::get_global_local_node_name().await;
        rustfs_common::set_global_local_node_name(&addr.to_string()).await;
        let node = InterceptedService::new(NodeServiceServer::new(make_server()), check_auth);
        let service = RpcRequestPathService::new(Routes::new(node).prepare());
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("accept recovery RPC connection");
            ConnBuilder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
                .await
                .expect("serve recovery RPC connection");
        });
        let mut endpoint =
            Endpoint::try_from(format!("http://{addr}/cold-recovery-disk").as_str()).expect("remote recovery endpoint");
        endpoint.is_local = false;
        let disk = storage::new_disk(
            &endpoint,
            &storage::DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("production remote disk client");
        // Recovery may race a heal-control peer-state refresh, before another
        // authenticated response has repopulated the shared peer state.
        let result = disk.discover_delete_transactions("cold-recovery-bucket", None, None, 1).await;
        server.abort();
        let _ = server.await;
        rustfs_common::set_global_local_node_name(&previous_node_name).await;
        assert!(
            matches!(result, Err(crate::storage_api::error::DiskError::DiskNotFound)),
            "the cold request must pass production authentication and reach the missing-disk handler: {result:?}"
        );
    })
    .await;
}

#[tokio::test]
#[serial_test::serial]
async fn peer_rest_heal_control_uses_production_auth_and_keeps_validation_errors_online() {
    let _ = rustfs_credentials::set_global_rpc_secret("rpc-http-test-secret".to_string());
    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(listener) => listener,
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
        Err(err) => panic!("test listener should bind: {err}"),
    };
    let addr = listener.local_addr().expect("listener address should be available");
    let previous_node_name = rustfs_common::get_global_local_node_name().await;
    rustfs_common::set_global_local_node_name(&addr.to_string()).await;

    let endpoint_pools = EndpointServerPools::from(vec![PoolEndpoints {
        legacy: false,
        set_count: 1,
        drives_per_set: 1,
        endpoints: Endpoints::from(vec![{
            let mut endpoint = Endpoint::try_from("http://node-a:9000/disk1").expect("test endpoint should parse");
            endpoint.set_pool_index(0);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(0);
            endpoint
        }]),
        cmd_line: String::new(),
        platform: String::new(),
    }]);
    let fingerprint = heal_topology_fingerprint(&endpoint_pools).expect("test topology should hash");
    let (heal_control_server, endpoint_pools_source) = make_heal_control_server_for_source();
    let node_service = InterceptedService::new(NodeServiceServer::new(make_server()), check_auth);
    let heal_control_service = InterceptedService::new(
        HealControlServiceServer::new(heal_control_server)
            .max_decoding_message_size(rustfs_protos::HEAL_CONTROL_RPC_MAX_MESSAGE_SIZE)
            .max_encoding_message_size(rustfs_protos::HEAL_CONTROL_RPC_MAX_MESSAGE_SIZE),
        check_auth,
    );
    let service = RpcRequestPathService::new(Routes::new(node_service).add_service(heal_control_service).prepare());
    let service = crate::server::ReadinessGateLayer::new(Arc::new(rustfs_common::GlobalReadiness::new())).layer(service);
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("test server should accept a connection");
        let builder = ConnBuilder::new(TokioExecutor::new());
        builder
            .serve_connection(TokioIo::new(socket), TowerToHyperService::new(service))
            .await
            .expect("test connection should complete");
    });

    let grid_host = format!("http://{addr}");
    let host = rustfs_utils::XHost::try_from(addr.to_string()).expect("test address should resolve");
    let client = storage::PeerRestClient::new(host, grid_host);
    let not_ready = client
        .probe_heal_control(fingerprint.clone())
        .await
        .expect_err("an uninitialized topology must fail closed");
    assert!(not_ready.to_string().contains("topology is not initialized"));
    assert!(!not_ready.to_string().contains("temporarily offline"));
    *endpoint_pools_source.write().await = Some(endpoint_pools);

    for _ in 0..2 {
        let error = client
            .heal_control(rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION, "fingerprint".to_string(), b"query".to_vec())
            .await
            .expect_err("a divergent topology must fail closed");
        let message = error.to_string();
        assert!(message.contains("topology does not match"));
        assert!(!message.contains("temporarily offline"));
    }
    client
        .probe_heal_control(fingerprint.clone())
        .await
        .expect("production client should accept an exact capability acknowledgement");

    let mismatch = client
        .probe_heal_control("different-topology".to_string())
        .await
        .expect_err("a divergent topology must fail closed");
    assert!(mismatch.to_string().contains("topology does not match"));
    assert!(!mismatch.to_string().contains("temporarily offline"));

    for unsupported_version in [
        rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION - 1,
        rustfs_protos::HEAL_CONTROL_PROTOCOL_VERSION + 1,
    ] {
        let unsupported = client
            .heal_control(
                unsupported_version,
                fingerprint.clone(),
                rustfs_protos::heal_control_capability_probe(&[9; 16]),
            )
            .await
            .expect_err("an unsupported protocol version must fail closed");
        assert!(unsupported.to_string().contains("unsupported heal control protocol version"));
        assert!(!unsupported.to_string().contains("temporarily offline"));
    }

    client
        .probe_heal_control(fingerprint)
        .await
        .expect("semantic probe failures must not mark a reachable peer offline");

    client.evict_connection().await;
    server.abort();
    rustfs_common::set_global_local_node_name(&previous_node_name).await;
}

#[derive(Clone)]
struct MarkerService {
    name: &'static str,
    hits: Arc<Mutex<Vec<&'static str>>>,
}

impl MarkerService {
    fn new(name: &'static str, hits: Arc<Mutex<Vec<&'static str>>>) -> Self {
        Self { name, hits }
    }
}

impl<ReqBody> Service<HttpRequest<ReqBody>> for MarkerService {
    type Response = Response<Full<Bytes>>;
    type Error = Infallible;
    type Future = Ready<std::result::Result<Response<Full<Bytes>>, Infallible>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: HttpRequest<ReqBody>) -> Self::Future {
        self.hits.lock().expect("hits").push(self.name);
        std::future::ready(Ok(Response::builder()
            .status(StatusCode::OK)
            .body(Full::from(Bytes::from_static(self.name.as_bytes())))
            .expect("response")))
    }
}

#[test]
fn test_service_builder_order_regression_for_response_extensions() {
    let request = HttpRequest::builder().uri("/bucket/archive.zip").body(()).expect("request");

    let mut broken_order = ServiceBuilder::new()
        .layer(PathCategoryInjectionLayer)
        .layer(ObserveCategoryLayer)
        .service(OkService);

    let broken_response = futures::executor::block_on(broken_order.call(request)).expect("response");
    assert_eq!(
        broken_response.headers().get("x-category-seen").and_then(|v| v.to_str().ok()),
        Some("false")
    );

    let request = HttpRequest::builder().uri("/bucket/archive.zip").body(()).expect("request");

    let mut fixed_order = ServiceBuilder::new()
        .layer(ObserveCategoryLayer)
        .layer(PathCategoryInjectionLayer)
        .service(OkService);

    let fixed_response = futures::executor::block_on(fixed_order.call(request)).expect("response");
    assert_eq!(
        fixed_response.headers().get("x-category-seen").and_then(|v| v.to_str().ok()),
        Some("true")
    );
}

#[test]
fn path_dispatch_service_identifies_rpc_prefix() {
    let hits = Arc::new(Mutex::new(Vec::new()));
    let service =
        PathDispatchService::new(MarkerService::new("external", Arc::clone(&hits)), MarkerService::new("internode", hits));

    assert!(PathDispatchService::<MarkerService, MarkerService>::is_internode_path(&format!(
        "{}/put_file_stream",
        crate::server::RPC_PREFIX
    )));
    assert!(!PathDispatchService::<MarkerService, MarkerService>::is_internode_path(
        "/bucket/object.txt"
    ));
    assert!(!PathDispatchService::<MarkerService, MarkerService>::is_internode_path("/rustfs/rpcx"));
    let _ = service;
}

#[tokio::test]
async fn path_dispatch_preserves_distinct_response_bodies() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("route listener");
    let address = listener.local_addr().expect("route address");
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (stream, _) = listener.accept().await.expect("route connection");
            let external = tower::service_fn(|_: HttpRequest<Incoming>| async {
                Ok::<_, Infallible>(
                    Response::builder()
                        .header("x-lane", "external")
                        .body(Full::new(Bytes::from_static(b"external body")))
                        .expect("external response"),
                )
            });
            let internode = tower::service_fn(|_: HttpRequest<Incoming>| async {
                let frames =
                    futures::stream::iter([Ok::<_, Infallible>(http_body::Frame::data(Bytes::from_static(b"rpc body")))]);
                Ok::<_, Infallible>(
                    Response::builder()
                        .status(201)
                        .header("x-lane", "internode")
                        .body(http_body_util::StreamBody::new(frames))
                        .expect("internode response"),
                )
            });
            hyper::server::conn::http1::Builder::new()
                .serve_connection(
                    TokioIo::new(stream),
                    TowerToHyperService::new(PathDispatchService::new(external, internode)),
                )
                .await
                .expect("route connection completion");
        }
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("route client");
    for (path, status, lane, body) in [
        ("/bucket/object", 200, "external", "external body"),
        ("/rustfs/rpc/example", 201, "internode", "rpc body"),
    ] {
        let response = client
            .get(format!("http://{address}{path}"))
            .header(http::header::CONNECTION, "close")
            .send()
            .await
            .expect("route response");
        assert_eq!(response.status().as_u16(), status);
        assert_eq!(response.headers()["x-lane"], lane);
        assert_eq!(response.bytes().await.expect("route body"), body.as_bytes());
    }
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("bounded route shutdown")
        .expect("route server");
}

// backlog#806-35: in-flight gauge must be adjusted exactly once per request.

#[derive(Clone, Copy)]
struct StatusService {
    status: StatusCode,
}

impl<ReqBody> Service<HttpRequest<ReqBody>> for StatusService {
    type Response = Response<Empty<Bytes>>;
    type Error = Infallible;
    type Future = Ready<std::result::Result<Response<Empty<Bytes>>, Infallible>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: HttpRequest<ReqBody>) -> Self::Future {
        std::future::ready(Ok(Response::builder().status(self.status).body(Empty::new()).expect("response")))
    }
}

#[derive(Clone, Copy)]
struct ErrService;

impl<ReqBody> Service<HttpRequest<ReqBody>> for ErrService {
    type Response = Response<Empty<Bytes>>;
    type Error = std::io::Error;
    type Future = Ready<std::result::Result<Response<Empty<Bytes>>, std::io::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: HttpRequest<ReqBody>) -> Self::Future {
        std::future::ready(Err(std::io::Error::other("simulated transport error")))
    }
}

/// All in-flight gauge assertions live in a single test so they run
/// sequentially: `ACTIVE_HTTP_REQUESTS` is a process-global static and no
/// other test in this binary touches it, so a single-threaded test avoids
/// cross-test races on the shared counter.
#[test]
fn in_flight_gauge_nets_to_zero_for_every_outcome() {
    // Guard in isolation: +1 on construct, -1 on drop.
    let base = active_http_requests();
    {
        let _guard = InFlightGuard::new();
        assert_eq!(active_http_requests(), base + 1, "guard must increment on construct");
    }
    assert_eq!(active_http_requests(), base, "guard must decrement on drop");

    // Drive the layer for a 2xx and a 5xx response. The 5xx is the crux of
    // backlog#806-35: under the old hook arithmetic it netted -1, not 0.
    for status in [StatusCode::OK, StatusCode::INTERNAL_SERVER_ERROR] {
        let before = active_http_requests();
        let mut svc = InFlightLayer.layer(StatusService { status });
        let req = HttpRequest::builder().body(Empty::<Bytes>::new()).expect("request");
        let response = futures::executor::block_on(svc.call(req)).expect("response");
        assert_eq!(response.status(), status);
        assert_eq!(active_http_requests(), before, "gauge must net to zero for {status}");
    }

    // No-response service error: guard still fires exactly once.
    let before = active_http_requests();
    let mut svc = InFlightLayer.layer(ErrService);
    let req = HttpRequest::builder().body(Empty::<Bytes>::new()).expect("request");
    let result = futures::executor::block_on(svc.call(req));
    assert!(result.is_err(), "ErrService must return an error");
    assert_eq!(active_http_requests(), before, "gauge must net to zero on service error");
}
#[cfg(feature = "http3")]
#[tokio::test]
#[serial_test::serial]
async fn http3_external_stack_enforces_readiness_keystone_context_and_rate_limit() -> http3::tests::TestResult {
    use crate::server::rate_limit::RateLimitQuota;
    use http3::tests::{client_endpoint, configs, connect, request};
    use rustfs_keystone::{KeystoneAuthProvider, KeystoneClient, KeystoneVersion};
    temp_env::async_with_vars(
        [
            ("NO_PROXY", Some("127.0.0.1,localhost")),
            ("no_proxy", Some("127.0.0.1,localhost")),
        ],
        async {
            let mock = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let auth_url = format!("http://{}", mock.local_addr()?);
            let mock_task = tokio::spawn(async move {
                let (socket, _) = mock.accept().await.expect("Keystone connection");
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        TokioIo::new(socket),
                        hyper::service::service_fn(|request: HttpRequest<Incoming>| async move {
                            assert_eq!(request.uri().path(), "/v3/auth/tokens");
                            let valid = request
                                .headers()
                                .get("x-subject-token")
                                .is_some_and(|value| value == "valid-token");
                            let mut response = Response::new(http_body_util::Full::new(Bytes::from_static(
                                br#"{"token":{"user":{"id":"user-id","name":"test-user"},"expires_at":"2099-01-01T00:00:00Z"}}"#,
                            )));
                            if !valid {
                                *response.status_mut() = http::StatusCode::UNAUTHORIZED;
                            }
                            response
                                .headers_mut()
                                .insert("content-type", HeaderValue::from_static("application/json"));
                            Ok::<_, std::convert::Infallible>(response)
                        }),
                    )
                    .await
                    .expect("Keystone mock");
            });
            let provider = Arc::new(KeystoneAuthProvider::new(
                KeystoneClient::new(
                    auth_url,
                    KeystoneVersion::V3,
                    None,
                    None,
                    None,
                    "Default".to_owned(),
                    true,
                    Duration::from_secs(5),
                ),
                10,
                Duration::from_secs(60),
                false,
            ));
            let readiness = Arc::new(GlobalReadiness::new());
            let server_readiness = readiness.clone();
            let rate = RateLimitLayer::new(
                Some(RateLimitQuota {
                    requests_per_minute: 1,
                    burst: 4,
                }),
                None,
                vec![],
            );
            let (config, cert) = configs()?;
            let (shutdown, receiver) = tokio::sync::broadcast::channel(1);
            let (endpoint, task) = http3::spawn(
                config,
                "127.0.0.1:0".parse()?,
                move |peer| {
                    let inner = tower::service_fn(move |request: HttpRequest<http3::RequestBody>| async move {
                        assert_eq!(request.version(), Version::HTTP_3);
                        assert_eq!(
                            request
                                .extensions()
                                .get::<Option<RemoteAddr>>()
                                .copied()
                                .flatten()
                                .expect("peer")
                                .0,
                            peer
                        );
                        let info = request.extensions().get::<ClientInfo>().expect("policy context");
                        assert_eq!(info.real_ip, peer.ip());
                        assert_eq!(info.forwarded_proto.as_deref(), Some("https"));
                        let identity = rustfs_keystone::KEYSTONE_CREDENTIALS
                            .try_with(Clone::clone)
                            .ok()
                            .flatten()
                            .map(|credentials| credentials.parent_user)
                            .unwrap_or_else(|| "anonymous".to_owned());
                        if request.headers().contains_key("x-auth-token") {
                            assert_eq!(identity, "keystone:user-id");
                        }
                        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Response::new(HybridBody::<
                            EdgeBody,
                            http_body_util::Empty<Bytes>,
                        >::Rest {
                            rest_body: EdgeBody::from(Bytes::from(identity)),
                        }))
                    });
                    let inner = Http3CoreService::new(inner);
                    Http3ExternalService::new(external_service_stack!(
                        inner,
                        Some(RemoteAddr(peer)),
                        None::<rustfs_trusted_proxies::TrustedProxyLayer>,
                        false,
                        Some(rate.clone()),
                        true,
                        server_readiness.clone(),
                        Some(provider.clone()),
                        HttpCompressionConfig::default(),
                        ServerContextSlot::new(),
                        Arc::default()
                    ))
                },
                0,
                Duration::from_secs(1),
                receiver,
            )?;
            let client_endpoint = client_endpoint(vec![cert])?;
            let (quic, mut client, driver) = connect(&client_endpoint, endpoint.local_addr()?).await?;
            let make_request = || HttpRequest::builder().uri("https://localhost/bucket/key").body(());
            assert_eq!(
                request(&mut client, make_request()?, Bytes::new()).await?.0,
                http::StatusCode::SERVICE_UNAVAILABLE
            );
            readiness.mark_stage(rustfs_common::SystemStage::FullReady);
            assert_eq!(
                request(
                    &mut client,
                    HttpRequest::builder()
                        .uri("https://localhost/bucket/key")
                        .header("x-auth-token", "invalid-token")
                        .body(())?,
                    Bytes::new()
                )
                .await?
                .0,
                http::StatusCode::UNAUTHORIZED
            );
            let (status, headers, body) = request(
                &mut client,
                HttpRequest::builder()
                    .uri("https://localhost/bucket/key")
                    .header("x-auth-token", "valid-token")
                    .header("x-forwarded-for", "203.0.113.1")
                    .body(())?,
                Bytes::new(),
            )
            .await?;
            assert_eq!(status, http::StatusCode::OK);
            assert_eq!(body, "keystone:user-id");
            assert!(headers.contains_key("x-amz-request-id"), "request context must survive HTTP/3 dispatch");
            assert_eq!(
                request(&mut client, make_request()?, Bytes::new()).await?.2,
                "anonymous",
                "Keystone task-local credentials must not leak between streams"
            );
            assert_eq!(
                request(&mut client, make_request()?, Bytes::new()).await?.0,
                http::StatusCode::TOO_MANY_REQUESTS
            );
            shutdown.send(())?;
            drop(client);
            quic.close(0u32.into(), b"test complete");
            tokio::time::timeout(Duration::from_secs(5), task).await??;
            driver.abort();
            mock_task.abort();
            Ok(())
        },
    )
    .await
}
#[cfg(feature = "http3")]
#[tokio::test]
async fn http3_upload_part_timeout_preserves_s3_error_and_other_streams() -> http3::tests::TestResult {
    use bytes::Buf;
    use http3::tests::{client_endpoint, configs, connect};
    let (config, cert) = configs()?;
    let readiness = Arc::new(GlobalReadiness::new());
    readiness.mark_stage(rustfs_common::SystemStage::FullReady);
    let edge = upload_part_timeout_edge(Duration::from_secs(1), Duration::from_secs(1));
    let (shutdown, receiver) = tokio::sync::broadcast::channel(1);
    let (endpoint, task) = http3::spawn(
        config,
        "127.0.0.1:0".parse()?,
        move |peer| {
            let inner = ServiceBuilder::new()
                .map_response(|response: Response<EdgeBody>| {
                    response.map(|rest_body| HybridBody::<EdgeBody, http_body_util::Empty<Bytes>>::Rest { rest_body })
                })
                .service(edge.clone());
            let inner = Http3CoreService::new(inner);
            Http3ExternalService::new(external_service_stack!(
                inner,
                Some(RemoteAddr(peer)),
                None::<rustfs_trusted_proxies::TrustedProxyLayer>,
                false,
                None::<RateLimitLayer>,
                true,
                readiness.clone(),
                None::<Arc<rustfs_keystone::KeystoneAuthProvider>>,
                HttpCompressionConfig::default(),
                ServerContextSlot::new(),
                Arc::default()
            ))
        },
        0,
        Duration::from_secs(1),
        receiver,
    )?;
    let client_endpoint = client_endpoint(vec![cert])?;
    let (quic, mut client, driver) = connect(&client_endpoint, endpoint.local_addr()?).await?;
    let mut stalled = client
        .send_request(
            HttpRequest::builder()
                .method("PUT")
                .uri("https://localhost/bucket/object?partNumber=1&uploadId=upload")
                .header("content-length", 1024)
                .body(())?,
        )
        .await?;
    stalled.send_data(Bytes::from_static(b"x")).await?;
    let response = tokio::time::timeout(Duration::from_secs(5), stalled.recv_response()).await??;
    assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
    let mut xml = Vec::new();
    while let Some(mut chunk) = stalled.recv_data().await? {
        xml.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
    }
    assert!(String::from_utf8(xml)?.contains("<Code>RequestTimeout</Code>"));
    let mut subsequent = client
        .send_request(
            HttpRequest::builder()
                .method("PUT")
                .uri("https://localhost/bucket/object?partNumber=1&uploadId=upload")
                .header("content-length", 0)
                .body(())?,
        )
        .await?;
    subsequent.finish().await?;
    let response = tokio::time::timeout(Duration::from_secs(5), subsequent.recv_response()).await??;
    assert_eq!(
        response.status(),
        http::StatusCode::OK,
        "timed-out uploads must not close unrelated HTTP/3 streams"
    );
    while subsequent.recv_data().await?.is_some() {}
    drop(stalled);
    drop(subsequent);
    shutdown.send(())?;
    drop(client);
    quic.close(0u32.into(), b"test complete");
    tokio::time::timeout(Duration::from_secs(5), task).await??;
    driver.abort();
    Ok(())
}
#[cfg(feature = "http3")]
struct SignedS3;

#[cfg(feature = "http3")]
#[async_trait::async_trait]
impl s3s::S3 for SignedS3 {
    async fn list_buckets(
        &self,
        req: s3s::S3Request<s3s::dto::ListBucketsInput>,
    ) -> s3s::S3Result<s3s::S3Response<s3s::dto::ListBucketsOutput>> {
        assert_eq!(req.credentials.expect("verified SigV4 credentials").access_key, "test-key");
        Ok(s3s::S3Response::new(s3s::dto::ListBucketsOutput {
            buckets: Some(vec![s3s::dto::Bucket {
                name: Some("http3-bucket".to_owned()),
                ..Default::default()
            }]),
            ..Default::default()
        }))
    }
}

#[cfg(feature = "http3")]
#[tokio::test]
async fn http3_s3_service_verifies_sigv4_before_dispatch() -> http3::tests::TestResult {
    use http3::tests::{client_endpoint, configs, connect, request};
    use s3s_sigv4::{
        AmzDate, EMPTY_STRING_SHA256_HASH, Payload, calculate_signature, create_canonical_request, create_string_to_sign,
    };
    let (config, cert) = configs()?;
    let mut builder = s3s::service::S3ServiceBuilder::new(SignedS3);
    builder.set_auth(s3s::auth::SimpleAuth::from_single("test-key", "test-secret"));
    let service = builder.build();
    let (shutdown, receiver) = tokio::sync::broadcast::channel(1);
    let (endpoint, task) = http3::spawn(
        config,
        "127.0.0.1:0".parse()?,
        move |_| service.clone(),
        0,
        Duration::from_secs(1),
        receiver,
    )?;
    let endpoint_client = client_endpoint(vec![cert])?;
    let (quic, mut client, driver) = connect(&endpoint_client, endpoint.local_addr()?).await?;
    let timestamp = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let date = AmzDate::parse(&timestamp)?;
    let canonical = create_canonical_request(
        "GET",
        "/",
        &[] as &[(&str, &str)],
        [
            ("host", "localhost"),
            ("x-amz-content-sha256", EMPTY_STRING_SHA256_HASH),
            ("x-amz-date", timestamp.as_str()),
        ],
        Payload::SingleChunk(EMPTY_STRING_SHA256_HASH),
    );
    let string_to_sign = create_string_to_sign(&canonical, &date, "us-east-1", "s3");
    let make_request = |secret| {
        let signature = calculate_signature(&string_to_sign, secret, &date, "us-east-1", "s3");
        HttpRequest::builder().uri("https://localhost/").header("host", "localhost")
            .header("x-amz-date", &timestamp).header("x-amz-content-sha256", EMPTY_STRING_SHA256_HASH)
            .header("authorization", format!("AWS4-HMAC-SHA256 Credential=test-key/{}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={signature}", date.fmt_date()))
            .body(())
    };
    let (status, _, body) = request(&mut client, make_request("wrong-secret")?, Bytes::new()).await?;
    assert_eq!(status, http::StatusCode::FORBIDDEN);
    assert!(String::from_utf8(body.to_vec())?.contains("SignatureDoesNotMatch"));
    let (status, _, body) = request(&mut client, make_request("test-secret")?, Bytes::new()).await?;
    assert_eq!(status, http::StatusCode::OK);
    assert!(String::from_utf8(body.to_vec())?.contains("<Name>http3-bucket</Name>"));
    shutdown.send(())?;
    drop(client);
    quic.close(0u32.into(), b"test complete");
    tokio::time::timeout(Duration::from_secs(5), task).await??;
    driver.abort();
    Ok(())
}

/// The external stack census: the service chain `external_service_stack!`
/// nests, outermost first, committed here on purpose rather than derived
/// from the macro so that a reorder, insertion or removal is a visible diff.
/// Optional layers (`option_layer`, `Either`) are listed because their type
/// is part of the chain whether or not the layer is installed at runtime.
/// The fixture's own inner service is not part of it. `legacy_compat` marks
/// the patch layers that `server::legacy_compat` still groups.
const EXTERNAL_STACK_CENSUS: [&str; 24] = [
    "AddExtension",                        // Option<RemoteAddr>
    "AddExtension",                        // SocketAddr (optional)
    "TrustedProxyMiddleware",              // TrustedProxyLayer (optional)
    "MapRequest",                          // HTTP/3 forwarded-proto normalisation
    "ExternalRequestContextService",       //
    "StsQueryApiCompatService",            // legacy_compat
    "EmptyBodyContentLengthCompatService", // legacy_compat
    "CatchPanic",                          //
    "RateLimitService",                    // optional
    "SsecTransportService",                // RUSTFS_SSE_C_REQUIRE_TLS
    "ReadinessGateService",                //
    "KeystoneAuthMiddleware",              //
    "InFlightService",                     // in-flight gauge guard
    "Trace",                               //
    "RequestLoggingService",               //
    "Compression",                         //
    "PathCategoryInjectionService",        // optional
    "IcebergRestErrorCompatService",       // legacy_compat
    "PostObjectLocationFixService",        // POST Object Location encoding
    "ConditionalCorsService",              //
    "RedirectService",                     // optional
    "BodylessStatusFixService",            // legacy_compat
    "HeadRequestBodyFixService",           // legacy_compat
    "PublicHealthEndpointService",         //
];

/// Walks a `type_name` string along its service chain: at every node the
/// last path segment before `<`, then the first generic argument (every
/// Tower service in the stack wraps its inner service there), descending
/// into the installed branch of an `Either` without listing it. Stops at
/// the fixture's `ServiceFn` or at an empty node.
fn render_stack_census(type_name: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut rest = type_name.trim();
    loop {
        let (head, args) = match rest.find('<') {
            Some(open) => (&rest[..open], Some(&rest[open + 1..])),
            None => (rest, None),
        };
        let name = head.rsplit("::").next().unwrap_or(head).trim();
        if name.is_empty() || name == "ServiceFn" {
            break;
        }
        if name != "Either" {
            names.push(name.to_owned());
        }
        let Some(args) = args else {
            break;
        };
        let mut depth = 0usize;
        let mut end = args.len();
        for (index, ch) in args.char_indices() {
            match ch {
                '<' => depth += 1,
                '>' if depth == 0 => {
                    end = index;
                    break;
                }
                '>' => depth -= 1,
                ',' if depth == 0 => {
                    end = index;
                    break;
                }
                _ => {}
            }
        }
        rest = args[..end].trim();
    }
    names
}

#[test]
fn census_walker_follows_the_inner_service_through_either_and_extra_generics() {
    let rendered = render_stack_census(
        "a::Outer<tower::util::either::Either<b::Opt<c::Mid<d::ServiceFn<e::{{closure}}>, f::Extra<g::Inner>>, h::X>, c::Mid<d::ServiceFn<e::{{closure}}>, f::Extra<g::Inner>>>, i::Y>",
    );
    assert_eq!(rendered, ["Outer", "Opt", "Mid"]);
}

#[test]
fn census_walker_rejects_shapes_that_are_not_a_chain() {
    assert_eq!(render_stack_census("a::Leaf"), ["Leaf"], "a bare type is a one-node chain");
    assert_eq!(
        render_stack_census("d::ServiceFn<e::{{closure}}>"),
        Vec::<String>::new(),
        "the fixture alone is empty"
    );
    assert_eq!(
        render_stack_census("tower::util::either::Either<d::ServiceFn<x>, y>"),
        Vec::<String>::new(),
        "Either is never listed"
    );
    assert_eq!(
        render_stack_census("a::Outer<"),
        ["Outer"],
        "an unterminated argument list ends the chain"
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MatrixVerdict {
    /// RustFS-owned / non-s3s middleware kept on the external stack.
    Keep,
    /// Retained outer-edge compatibility layer in `server::legacy_compat` still serving
    /// non-S3 or shared outer-edge responsibilities per T2.12 (`rustfs/backlog#2771`).
    KeepRetainedCompat,
}

const EXTERNAL_MIDDLEWARE_MATRIX: [(&str, MatrixVerdict); 24] = [
    ("AddExtension", MatrixVerdict::Keep),
    ("AddExtension", MatrixVerdict::Keep),
    ("TrustedProxyMiddleware", MatrixVerdict::Keep),
    ("MapRequest", MatrixVerdict::Keep),
    ("ExternalRequestContextService", MatrixVerdict::Keep),
    ("StsQueryApiCompatService", MatrixVerdict::KeepRetainedCompat),
    ("EmptyBodyContentLengthCompatService", MatrixVerdict::KeepRetainedCompat),
    ("CatchPanic", MatrixVerdict::Keep),
    ("RateLimitService", MatrixVerdict::Keep),
    ("SsecTransportService", MatrixVerdict::Keep),
    ("ReadinessGateService", MatrixVerdict::Keep),
    ("KeystoneAuthMiddleware", MatrixVerdict::Keep),
    ("InFlightService", MatrixVerdict::Keep),
    ("Trace", MatrixVerdict::Keep),
    ("RequestLoggingService", MatrixVerdict::Keep),
    ("Compression", MatrixVerdict::Keep),
    ("PathCategoryInjectionService", MatrixVerdict::Keep),
    ("IcebergRestErrorCompatService", MatrixVerdict::KeepRetainedCompat),
    ("PostObjectLocationFixService", MatrixVerdict::Keep),
    ("ConditionalCorsService", MatrixVerdict::Keep),
    ("RedirectService", MatrixVerdict::Keep),
    ("BodylessStatusFixService", MatrixVerdict::KeepRetainedCompat),
    ("HeadRequestBodyFixService", MatrixVerdict::KeepRetainedCompat),
    ("PublicHealthEndpointService", MatrixVerdict::Keep),
];

/// S3-only s3s patch layers deleted in T2.12 (`rustfs/backlog#2771`); none may reappear on the
/// external gateway stack.
const RETIRED_S3S_COMPAT_LAYERS: [&str; 5] = [
    "SigV4HeaderGuard",
    "S3ErrorMessageCompat",
    "DoubleSlashListBucketsCompat",
    "VirtualHostStyleHint",
    "ObjectAttributesEtagFix",
];

fn rendered_external_stack_census() -> Vec<String> {
    let inner = tower::service_fn(|_request: HttpRequest<Incoming>| async {
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Response::new(crate::server::hybrid::HybridBody::<
            s3s::Body,
            Empty<Bytes>,
        >::Rest {
            rest_body: s3s::Body::empty(),
        }))
    });
    let readiness = Arc::new(GlobalReadiness::new());
    let stack = external_service_stack!(
        inner,
        None::<RemoteAddr>,
        None::<rustfs_trusted_proxies::TrustedProxyLayer>,
        false,
        None::<RateLimitLayer>,
        false,
        readiness,
        None::<Arc<rustfs_keystone::KeystoneAuthProvider>>,
        HttpCompressionConfig::default(),
        ServerContextSlot::new(),
        Arc::default()
    );
    fn pin_request_type<S: Service<HttpRequest<Incoming>>>(_: &S) {}
    pin_request_type(&stack);
    render_stack_census(std::any::type_name_of_val(&stack))
}

#[test]
fn stack_census() {
    let rendered = rendered_external_stack_census();
    assert_eq!(
        rendered, EXTERNAL_STACK_CENSUS,
        "the external stack order drifted from the committed census"
    );
}

#[test]
fn middleware_matrix_census() {
    let rendered = rendered_external_stack_census();
    let matrix_names: Vec<&str> = EXTERNAL_MIDDLEWARE_MATRIX.iter().map(|(name, _)| *name).collect();
    assert_eq!(
        matrix_names, EXTERNAL_STACK_CENSUS,
        "T2.12 middleware matrix drifted from EXTERNAL_STACK_CENSUS"
    );
    assert_eq!(
        rendered, matrix_names,
        "real external_service_stack! expansion drifted from T2.12 middleware matrix"
    );
    assert_eq!(
        EXTERNAL_MIDDLEWARE_MATRIX.len(),
        baseline::MIDDLEWARE_LAYER_COUNT,
        "baseline::MIDDLEWARE_LAYER_COUNT must match the 24-layer T2.12 matrix"
    );

    let keep_count = EXTERNAL_MIDDLEWARE_MATRIX
        .iter()
        .filter(|(_, verdict)| *verdict == MatrixVerdict::Keep)
        .count();
    let retained_compat_count = EXTERNAL_MIDDLEWARE_MATRIX
        .iter()
        .filter(|(_, verdict)| *verdict == MatrixVerdict::KeepRetainedCompat)
        .count();
    assert_eq!(keep_count, 19);
    assert_eq!(retained_compat_count, 5);

    for retired in RETIRED_S3S_COMPAT_LAYERS {
        assert!(
            !rendered.iter().any(|layer| layer.contains(retired)),
            "retired s3s compat layer `{retired}` must not be mounted on the gateway stack: {rendered:?}"
        );
    }
}

#[tokio::test]
async fn internode_h2_reset_limit_tolerates_peer_reset_burst_while_external_remains_bounded() {
    async fn drive_pending_accept_resets(limit: usize, resets: usize) -> std::result::Result<http::StatusCode, String> {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind test listener");
        let addr = listener.local_addr().expect("local addr");
        let h2_params = Http2TransportParams {
            stream_window: rustfs_config::DEFAULT_H2_INITIAL_STREAM_WINDOW_SIZE,
            conn_window: rustfs_config::DEFAULT_H2_INITIAL_CONN_WINDOW_SIZE,
            max_frame_size: rustfs_config::DEFAULT_H2_MAX_FRAME_SIZE,
            max_header_list_size: rustfs_config::DEFAULT_H2_MAX_HEADER_LIST_SIZE,
            max_concurrent_streams: rustfs_config::DEFAULT_H2_MAX_CONCURRENT_STREAMS,
            keep_alive_interval_secs: rustfs_config::DEFAULT_H2_KEEP_ALIVE_INTERVAL,
            keep_alive_timeout_secs: rustfs_config::DEFAULT_H2_KEEP_ALIVE_TIMEOUT,
        };
        let builder = build_http_conn_builder(
            TokioExecutor::new(),
            rustfs_config::DEFAULT_HTTP1_HEADER_READ_TIMEOUT,
            rustfs_config::DEFAULT_HTTP1_MAX_BUF_SIZE,
            h2_params,
            limit,
        );
        let server_task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("accept client");
            let service = hyper::service::service_fn(|_req: HttpRequest<Incoming>| async move {
                Ok::<_, std::convert::Infallible>(Response::new(http_body_util::Full::new(Bytes::from_static(b"ok"))))
            });
            let _ = builder.serve_connection(TokioIo::new(socket), service).await;
        });

        let stream = TcpStream::connect(addr).await.expect("connect to test server");
        let (send_request, conn) = h2::client::Builder::new()
            .max_concurrent_reset_streams(4096)
            .handshake::<_, Bytes>(stream)
            .await
            .expect("h2 handshake");
        let conn_task = tokio::spawn(conn);

        // Queue >20 HEADERS + immediate RST_STREAM(CANCEL) frames back-to-back before
        // yielding to the server accept loop so they accumulate as pending-accept resets.
        for _ in 0..resets {
            let mut ready = match send_request.clone().ready().await {
                Ok(ready) => ready,
                Err(err) => {
                    drop(send_request);
                    let _ = server_task.await;
                    let _ = conn_task.await;
                    return Err(format!("{err:?}"));
                }
            };
            let req = HttpRequest::builder()
                .method(Method::POST)
                .uri("http://localhost/node_service.NodeService/ReadAll")
                .body(())
                .unwrap();
            match ready.send_request(req, true) {
                Ok((resp_fut, _)) => drop(resp_fut),
                Err(err) => {
                    drop(send_request);
                    let _ = server_task.await;
                    let _ = conn_task.await;
                    return Err(format!("{err:?}"));
                }
            }
        }

        tokio::time::sleep(Duration::from_millis(50)).await;

        let probe = async {
            let mut ready = send_request.clone().ready().await.map_err(|err| format!("{err:?}"))?;
            let req = HttpRequest::builder()
                .method(Method::GET)
                .uri("http://localhost/probe")
                .body(())
                .unwrap();
            let (resp_fut, _) = ready.send_request(req, true).map_err(|err| format!("{err:?}"))?;
            let resp = resp_fut.await.map_err(|err| format!("{err:?}"))?;
            Ok::<_, String>(resp.status())
        }
        .await;

        drop(send_request);
        let _ = tokio::time::timeout(Duration::from_secs(2), conn_task).await;
        server_task.abort();
        probe
    }

    let internode_result =
        drive_pending_accept_resets(rustfs_config::DEFAULT_H2_INTERNODE_MAX_PENDING_ACCEPT_RESET_STREAMS, 64).await;
    assert_eq!(
        internode_result,
        Ok(http::StatusCode::OK),
        "cluster peer connection must survive >20 pending-accept RST_STREAM bursts"
    );

    let external_result = drive_pending_accept_resets(rustfs_config::DEFAULT_H2_MAX_PENDING_ACCEPT_RESET_STREAMS, 64).await;
    assert!(
        external_result.is_err(),
        "external connection must still reject >20 pending-accept RST_STREAM bursts with GOAWAY(ENHANCE_YOUR_CALM)"
    );
}

#[test]
fn http_listener_socket_keepalive_policy() {
    let socket =
        socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, Some(socket2::Protocol::TCP)).expect("TCP socket");
    configure_listener_socket(&socket, 0).expect("configure listener socket");

    #[cfg(target_vendor = "apple")]
    {
        assert!(
            !socket.keepalive().expect("read listener SO_KEEPALIVE"),
            "Apple listening sockets must not enable TCP keepalive before accept"
        );
        assert_ne!(
            socket.tcp_keepalive_time().expect("read listener TCP_KEEPALIVE"),
            Duration::from_secs(60),
            "Apple listening sockets must not set TCP_KEEPALIVE before accept (triggers XNU <14 60s listener drop)"
        );
    }

    #[cfg(not(target_vendor = "apple"))]
    {
        assert!(
            socket.keepalive().expect("read listener SO_KEEPALIVE"),
            "non-Apple listening sockets should keep SO_KEEPALIVE enabled for inheritance"
        );
    }
}

#[tokio::test]
async fn http_accepted_socket_receives_tcp_keepalive() {
    let raw_listener =
        socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, Some(socket2::Protocol::TCP)).expect("TCP socket");
    configure_listener_socket(&raw_listener, 0).expect("configure listener socket");
    let bind_addr: SocketAddr = "127.0.0.1:0".parse().expect("loopback address");
    raw_listener.bind(&bind_addr.into()).expect("bind loopback listener");
    raw_listener.listen(16).expect("listen loopback listener");
    let listener = TcpListener::from_std(raw_listener.into()).expect("tokio listener");
    let addr = listener.local_addr().expect("listener address");

    let connect_task = tokio::spawn(async move { TcpStream::connect(addr).await });
    let (accepted, _) = listener.accept().await.expect("accept loopback connection");
    let _client = connect_task
        .await
        .expect("connect task join")
        .expect("connect loopback client");

    configure_accepted_socket(&accepted);
    let accepted_ref = SockRef::from(&accepted);

    assert!(
        accepted_ref.keepalive().expect("read accepted SO_KEEPALIVE"),
        "accepted connection must have SO_KEEPALIVE enabled"
    );

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        assert_eq!(
            accepted_ref.tcp_keepalive_time().expect("read accepted TCP_KEEPALIVE"),
            Duration::from_secs(60),
            "accepted connection must receive 60s TCP keepalive idle time"
        );
        assert_eq!(
            accepted_ref.tcp_keepalive_interval().expect("read accepted TCP_KEEPINTVL"),
            Duration::from_secs(5),
            "accepted connection must receive 5s TCP keepalive interval"
        );
        assert_eq!(
            accepted_ref.tcp_keepalive_retries().expect("read accepted TCP_KEEPCNT"),
            3,
            "accepted connection must receive 3 TCP keepalive retries"
        );
    }
}

#[test]
fn resolve_incoming_rpc_audience_rejects_missing_port_and_foreign_hosts_on_wildcard_bind() {
    let make_req = |authority: Option<&str>, uri_str: &str| {
        let mut req = Request::new(());
        if let Some(auth) = authority {
            req.extensions_mut().insert(RpcRequestAuthority(Some(auth.to_owned())));
        }
        let target = RpcRequestTarget {
            method: Method::POST,
            uri: uri_str.parse().expect("valid uri"),
        };
        (req, target)
    };

    // 1. Missing port on non-default local port 9000 must be rejected.
    let (req, target) = make_req(Some("127.0.0.1"), "/node_service.NodeService/Ping");
    assert!(
        resolve_incoming_rpc_audience(":::9000", &req, &target).is_err(),
        "missing port without matching default scheme port must be rejected"
    );
    let (req, target) = make_req(Some("127.0.0.1"), "http://127.0.0.1/node_service.NodeService/Ping");
    assert!(
        resolve_incoming_rpc_audience(":::9000", &req, &target).is_err(),
        "http default port 80 must not match local port 9000"
    );
    let (req, target) = make_req(Some("127.0.0.1"), "http://127.0.0.1/node_service.NodeService/Ping");
    assert_eq!(
        resolve_incoming_rpc_audience(":::80", &req, &target).expect("http default port 80 matches local port 80"),
        "127.0.0.1"
    );

    // 2. Arbitrary foreign peer host or non-local IP must be rejected on wildcard bind
    // (blocks cross-node v2 HMAC replay).
    let (req, target) = make_req(Some("peer-a.example:9000"), "/node_service.NodeService/Ping");
    assert!(
        resolve_incoming_rpc_audience("0.0.0.0:9000", &req, &target).is_err(),
        "foreign peer hostname must be rejected on wildcard bind"
    );
    let (req, target) = make_req(Some("198.51.100.7:9000"), "/node_service.NodeService/Ping");
    assert!(
        resolve_incoming_rpc_audience("0.0.0.0:9000", &req, &target).is_err(),
        "foreign non-local IP must be rejected on wildcard bind"
    );

    // 3. Verified local loopback alias is accepted on wildcard bind.
    let (req, target) = make_req(Some("127.0.0.1:9000"), "/node_service.NodeService/Ping");
    assert_eq!(
        resolve_incoming_rpc_audience("0.0.0.0:9000", &req, &target).expect("loopback local IP must be accepted"),
        "127.0.0.1:9000"
    );

    // 4. Explicitly staged promotion identity is accepted while staged and rejected once dropped.
    let staged_ctx = crate::storage_api::pool_reload::current_ctx();
    let staged_guard = staged_ctx.register_staged_local_identities(["promoted-node1.internal:9000".to_owned()]);
    let (req, target) = make_req(Some("promoted-node1.internal:9000"), "/node_service.NodeService/Ping");
    assert_eq!(
        resolve_incoming_rpc_audience("0.0.0.0:9000", &req, &target).expect("staged local promotion identity must be accepted"),
        "promoted-node1.internal:9000"
    );
    drop(staged_guard);
    let (req, target) = make_req(Some("promoted-node1.internal:9000"), "/node_service.NodeService/Ping");
    assert!(
        resolve_incoming_rpc_audience("0.0.0.0:9000", &req, &target).is_err(),
        "revoked staged promotion identity must be rejected again"
    );
}

#[tokio::test(start_paused = true)]
#[serial_test::serial]
async fn cutover_write_fence_is_isolated_per_server_context_slot_and_skips_control_plane() {
    use http_body_util::BodyExt as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tower::ServiceExt as _;

    let make_inner = |calls: Arc<AtomicUsize>| {
        tower::service_fn(move |_req: HttpRequest<Empty<Bytes>>| {
            let calls = Arc::clone(&calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                let mut resp = Response::new(EdgeBody::default());
                *resp.status_mut() = StatusCode::OK;
                Ok::<_, EdgeError>(resp)
            }
        })
    };

    let slot_a = ServerContextSlot::new();
    let slot_b = ServerContextSlot::new();
    let slot_unregistered = ServerContextSlot::new();
    crate::pool_reload::register_test_runtime_for_cutover_fence(Arc::clone(&slot_a));
    crate::pool_reload::register_test_runtime_for_cutover_fence(Arc::clone(&slot_b));

    let calls_a = Arc::new(AtomicUsize::new(0));
    let calls_b = Arc::new(AtomicUsize::new(0));
    let calls_u = Arc::new(AtomicUsize::new(0));
    let svc_a = TopologyCutoverWriteFenceService::new(make_inner(Arc::clone(&calls_a)), Arc::clone(&slot_a));
    let svc_b = TopologyCutoverWriteFenceService::new(make_inner(Arc::clone(&calls_b)), Arc::clone(&slot_b));
    let svc_u = TopologyCutoverWriteFenceService::new(make_inner(Arc::clone(&calls_u)), Arc::clone(&slot_unregistered));

    let make_req = |method: Method, uri: &str| {
        HttpRequest::builder()
            .method(method)
            .uri(uri)
            .body(Empty::<Bytes>::new())
            .expect("request")
    };

    // Fencing slot_a must fence S3 PUT on svc_a with 503 while leaving:
    // - GET reads on svc_a unfenced (zero-downtime reads)
    // - Admin control-plane POST on svc_a unfenced
    // - S3 PUT on svc_b (registered most recently) unfenced
    // - S3 PUT on svc_u (unregistered slot) unfenced
    crate::pool_reload::set_cutover_write_fence_for_test(&slot_a, true);

    let resp_a = svc_a
        .clone()
        .oneshot(make_req(Method::PUT, "/bucket/key"))
        .await
        .expect("svc_a put");
    assert_eq!(resp_a.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(resp_a.headers().get(http::header::RETRY_AFTER).and_then(|v| v.to_str().ok()), Some("1"));
    assert_eq!(
        resp_a.headers().get(http::header::CONNECTION).and_then(|v| v.to_str().ok()),
        Some("close")
    );
    let body_a = resp_a.into_body().collect().await.expect("collect body").to_bytes();
    let body_a = String::from_utf8_lossy(&body_a);
    assert!(body_a.contains("ServiceUnavailable"), "expected ServiceUnavailable XML: {body_a}");
    assert_eq!(calls_a.load(Ordering::SeqCst), 0, "fenced slot_a must not call inner S3 PUT");

    let resp_a_get = svc_a
        .clone()
        .oneshot(make_req(Method::GET, "/bucket/key"))
        .await
        .expect("svc_a get");
    assert_eq!(resp_a_get.status(), StatusCode::OK);
    assert_eq!(calls_a.load(Ordering::SeqCst), 1, "GET must never be fenced");

    let resp_a_admin = svc_a
        .clone()
        .oneshot(make_req(Method::POST, "/rustfs/admin/v3/pools/maintenance/exit"))
        .await
        .expect("svc_a admin post");
    assert_eq!(resp_a_admin.status(), StatusCode::OK);
    assert_eq!(calls_a.load(Ordering::SeqCst), 2, "control-plane admin POST must never be fenced");

    let resp_b = svc_b
        .clone()
        .oneshot(make_req(Method::PUT, "/bucket/key"))
        .await
        .expect("svc_b put");
    assert_eq!(resp_b.status(), StatusCode::OK, "unfenced slot_b must not be fenced by slot_a");
    assert_eq!(calls_b.load(Ordering::SeqCst), 1);

    let resp_u = svc_u
        .clone()
        .oneshot(make_req(Method::PUT, "/bucket/key"))
        .await
        .expect("svc_u put");
    assert_eq!(
        resp_u.status(),
        StatusCode::OK,
        "unregistered slot must not fall back to another instance's fence"
    );
    assert_eq!(calls_u.load(Ordering::SeqCst), 1);

    // Conversely, fencing slot_b must fence svc_b while leaving unfenced slot_a
    // and unregistered slot unaffected.
    crate::pool_reload::set_cutover_write_fence_for_test(&slot_a, false);
    crate::pool_reload::set_cutover_write_fence_for_test(&slot_b, true);

    let resp_a2 = svc_a
        .clone()
        .oneshot(make_req(Method::PUT, "/bucket/key"))
        .await
        .expect("svc_a2 put");
    assert_eq!(resp_a2.status(), StatusCode::OK, "unfenced slot_a must not be fenced by slot_b");
    assert_eq!(calls_a.load(Ordering::SeqCst), 3);

    let resp_b2 = svc_b
        .clone()
        .oneshot(make_req(Method::PUT, "/bucket/key"))
        .await
        .expect("svc_b2 put");
    assert_eq!(resp_b2.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(calls_b.load(Ordering::SeqCst), 1, "fenced slot_b must not invoke inner S3 PUT");

    let resp_u2 = svc_u
        .clone()
        .oneshot(make_req(Method::PUT, "/bucket/key"))
        .await
        .expect("svc_u2 put");
    assert_eq!(resp_u2.status(), StatusCode::OK);
    assert_eq!(calls_u.load(Ordering::SeqCst), 2);

    crate::pool_reload::unregister_runtime(&slot_a);
    crate::pool_reload::unregister_runtime(&slot_b);
}
