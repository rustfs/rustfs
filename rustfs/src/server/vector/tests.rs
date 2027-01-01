// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use http::{Method, StatusCode};
use http_body_util::{BodyExt, Empty, Full};
use std::num::NonZeroU64;
use tower::{Service, ServiceExt, service_fn};

fn gateway() -> VectorGateway {
    let slot = ServerContextSlot::new();
    assert!(slot.installed_app_context().is_none());
    assemble(
        VectorAssembly {
            server_ctx: slot,
            root_access_key: "vector-test-root".to_owned(),
            root_secret_key: "vector-test-root-secret".to_owned(),
            region: Some("us-east-1".to_owned()),
            body_read_timeout: Duration::from_secs(10),
        },
        ManifestIoLimits {
            max_manifest_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
            max_concurrent_reads: NonZeroUsize::new(4).unwrap(),
        },
        NonZeroUsize::new(3).unwrap(),
    )
    .expect("HTTP assembly precedes IAM installation")
}

fn signed_hint(service: &str) -> String {
    format!("AWS4-HMAC-SHA256 Credential=test/20261121/us-east-1/{service}/aws4_request, SignedHeaders=host, Signature=00")
}

#[test]
fn tags_paths_require_vector_signing_scope() {
    for method in [Method::GET, Method::POST, Method::DELETE] {
        for path in [
            "/tags/object",
            "/tags?tagging",
            "/tags/arn%3Aaws%3As3vectors%3Aus-east-1%3A%3Abucket%2Fexample",
        ] {
            for service in [None, Some("s3"), Some("s3vectors")] {
                let mut request = http::Request::builder().method(method.clone()).uri(path);
                if let Some(service) = service {
                    request = request.header(http::header::AUTHORIZATION, signed_hint(service));
                }
                assert_eq!(claims_vector_service(&request.body(()).unwrap()), service == Some("s3vectors"));
            }
        }
    }
}

#[test]
fn dispatch_uses_signing_scope_without_claiming_action_named_s3_objects() {
    for path in ["/CreateVectorBucket", "/QueryVectors", "/ListVectors"] {
        let request = http::Request::builder().method(Method::POST).uri(path).body(()).unwrap();
        assert!(!claims_vector_service(&request));
        let request = http::Request::builder().method(Method::GET).uri(path).body(()).unwrap();
        assert!(!claims_vector_service(&request));
    }
    for path in ["/ListVectors?uploadId=upload", "/CreateIndex?uploadId=upload"] {
        for service in ["s3", "s3vectors"] {
            let request = http::Request::builder()
                .method(Method::POST)
                .uri(path)
                .header(http::header::AUTHORIZATION, signed_hint(service))
                .body(())
                .unwrap();
            assert_eq!(claims_vector_service(&request), service == "s3vectors");
            let uri = format!("{path}&X-Amz-Credential=test%2F20261121%2Fus-east-1%2F{service}%2Faws4_request");
            let request = http::Request::builder().method(Method::POST).uri(uri).body(()).unwrap();
            assert_eq!(claims_vector_service(&request), service == "s3vectors");
        }
    }
    for (scope, expected) in [("s3", false), ("s3vectors", true), ("s3vectors-extra", false)] {
        let uri = format!("/tags/object?X-Amz-Credential=test%2F20261121%2Fus-east-1%2F{scope}%2Faws4_request");
        let request = http::Request::builder().uri(uri).body(()).unwrap();
        assert_eq!(claims_vector_service(&request), expected);
    }
}

#[test]
fn presigned_routing_uses_the_decoded_credential_name_and_scope() {
    for (name, service, expected) in [
        ("%58-Amz-Credential", "s3vectors", true),
        ("X-Amz-Credential", "s3%76ectors", true),
        ("%58-Amz-Credential", "%733", false),
        ("prefix", "s3%76ectors", false),
    ] {
        let uri = format!("/ListIndexes?{name}=test%2F20261121%2Fus-east-1%2F{service}%2Faws4_request");
        let request = http::Request::builder().uri(uri).body(()).unwrap();
        assert_eq!(claims_vector_service(&request), expected);
    }
}

#[test]
fn authorization_header_with_non_ascii_bytes_does_not_claim_vector_service() {
    for raw in [
        "AWS4-HMAC-SHA256 Credential=test/20261121/us-east-1/s3vectors/aws4_request, Signature=é".as_bytes(),
        "AWS4-HMAC-SHA256 Bad=é, Credential=test/20261121/us-east-1/s3vectors/aws4_request".as_bytes(),
        b"AWS4-HMAC-SHA256 Credential=test/20261121/us-east-1/s3vectors/aws4_request, Bad=\xff",
    ] {
        let mut request = http::Request::builder().uri("/ListVectorBuckets").body(()).unwrap();
        request
            .headers_mut()
            .insert(http::header::AUTHORIZATION, http::HeaderValue::from_bytes(raw).unwrap());
        assert!(!claims_vector_service(&request));
    }
}

#[tokio::test]
async fn pre_readiness_dispatch_returns_service_unavailable() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = calls.clone();
    let s3 = service_fn(move |_: http::Request<Empty<bytes::Bytes>>| {
        observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async { Ok::<_, crate::server::EdgeError>(http::Response::new(crate::server::EdgeBody::default())) }
    });
    let request = http::Request::builder()
        .method(Method::POST)
        .uri("/ListVectorBuckets")
        .header(http::header::AUTHORIZATION, signed_hint("s3vectors"))
        .body(Empty::new())
        .unwrap();
    let response = VectorDispatch::new(s3, Ok(gateway())).oneshot(request).await.unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()[http::header::CONTENT_TYPE], "application/json");
    assert_eq!(response.headers()["x-amzn-errortype"], "ServiceUnavailableException");
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["message"], "Vector service is unavailable");
}

#[tokio::test]
#[serial_test::serial]
async fn production_dispatch_routes_vector_requests_to_vector_gateway() {
    use futures::FutureExt;
    use rustfs_gateway::{
        Limits, WireRequest,
        sig::{AmzDate, PayloadMode, SigV4Signer, SigningCredentials, SigningRequest, SigningScope},
    };
    use sha2::{Digest as _, Sha256};

    let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
    let region = ambient
        .region()
        .get()
        .map(|r| r.to_string())
        .unwrap_or_else(|| rustfs_config::RUSTFS_REGION.to_owned());
    let context = Arc::new(crate::runtime_sources::AppContext::new(
        ambient.object_store(),
        ambient.iam(),
        ambient.kms(),
    ));
    assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
        access_key: "vector-test-root".to_owned(),
        secret_key: "vector-test-root-secret".to_owned(),
        status: "on".to_owned(),
        ..Default::default()
    }));
    let slot = ServerContextSlot::new();
    let vector = assemble(
        VectorAssembly {
            server_ctx: Arc::clone(&slot),
            root_access_key: "vector-test-root".to_owned(),
            root_secret_key: "vector-test-root-secret".to_owned(),
            region: Some(region.clone()),
            body_read_timeout: Duration::from_secs(10),
        },
        ManifestIoLimits {
            max_manifest_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
            max_concurrent_reads: NonZeroUsize::new(4).unwrap(),
        },
        NonZeroUsize::new(3).unwrap(),
    )
    .expect("valid VectorGateway assembly");
    assert!(slot.install(context));

    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = calls.clone();
    let s3 = service_fn(move |_: http::Request<Full<bytes::Bytes>>| {
        observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async { Ok::<_, crate::server::EdgeError>(http::Response::new(crate::server::EdgeBody::default())) }
    });

    let body = br#"{}"#;
    let mut headers = http::HeaderMap::new();
    headers.insert(http::header::HOST, http::HeaderValue::from_static("127.0.0.1:9000"));
    headers.insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("application/json"));
    let accepted = WireRequest::accept(
        http::Request::builder()
            .uri("/ListVectorBuckets")
            .header(http::header::HOST, "127.0.0.1:9000")
            .body(bytes::Bytes::new())
            .unwrap(),
        &Limits::default(),
    )
    .unwrap();
    let date = time::OffsetDateTime::now_utc()
        .format(&time::format_description::parse_borrowed::<2>("[year][month][day]T[hour][minute][second]Z").unwrap())
        .unwrap();
    let stamp = AmzDate::parse(&date).unwrap();
    let signed_post = |service, path: &str| {
        let scope = SigningScope::new(stamp.day(), &region, service).unwrap();
        let mut signer =
            SigV4Signer::new(SigningCredentials::new("vector-test-root", b"vector-test-root-secret").unwrap(), scope);
        let signing = SigningRequest::new(
            &Method::POST,
            path,
            "",
            &headers,
            accepted.host().raw_for_signing(),
            PayloadMode::ExactSha256(Sha256::digest(body).into()),
            stamp,
        );
        let signed = signer.sign_headers(&signing).unwrap();
        let mut request = http::Request::builder()
            .method(Method::POST)
            .uri(signed.target())
            .header(http::header::CONTENT_LENGTH, body.len());
        for (name, value) in signed.headers() {
            request = request.header(name, value);
        }
        request.body(Full::new(bytes::Bytes::from_static(body))).unwrap()
    };
    let mut request = signed_post(SigService::S3Vectors, "/ListVectorBuckets");
    request
        .extensions_mut()
        .insert(crate::app::storage_api::vector_usecase::RequestContext::fallback());

    let (release, wait) = tokio::sync::oneshot::channel::<()>();
    let vector = VectorGateway {
        service: tower::util::FutureService::new(
            async move {
                wait.await.expect("Vector readiness released by test");
                Ok(vector.service)
            }
            .shared(),
        ),
        server_ctx: vector.server_ctx,
    };
    let (release_s3, wait_s3) = tokio::sync::oneshot::channel::<()>();
    let s3 = tower::util::FutureService::new(Box::pin(async move {
        wait_s3.await.expect("S3 readiness released by test");
        Ok(s3)
    }));
    let mut dispatch = VectorDispatch::new(s3, Ok(vector));
    assert!(dispatch.ready().now_or_never().is_none(), "the dispatcher must preserve S3 backpressure");
    release_s3.send(()).expect("S3 readiness is still pending");
    let ready = dispatch
        .ready()
        .now_or_never()
        .expect("the dispatcher follows S3 readiness")
        .unwrap();
    let mut vector_response = std::pin::pin!(ready.call(request));
    assert!(futures::poll!(&mut vector_response).is_pending());
    for (scope, path) in [("s3", "/ordinary-bucket/object"), ("s3tables", "/buckets")] {
        let request = http::Request::builder()
            .uri(path)
            .header(http::header::AUTHORIZATION, signed_hint(scope))
            .body(Full::new(bytes::Bytes::new()))
            .unwrap();
        let response = dispatch
            .ready()
            .now_or_never()
            .expect("S3 and S3 Tables readiness is independent of Vector capacity")
            .unwrap()
            .call(request)
            .now_or_never()
            .expect("non-Vector requests reach the ready fallback")
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{scope}");
    }
    let response = dispatch
        .ready()
        .await
        .unwrap()
        .call(signed_post(SigService::S3, "/UpdateMetadataConfiguration"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    release.send(()).expect("Vector request is still waiting");
    let response = vector_response.await.unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[http::header::CONTENT_TYPE], "application/json");
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert!(value["vectorBuckets"].is_array());
}

#[tokio::test]
async fn vector_assembly_error_fails_closed_without_blocking_ordinary_s3() {
    let assembly_err = assemble(
        VectorAssembly {
            server_ctx: ServerContextSlot::new(),
            root_access_key: "vector-test-root".to_owned(),
            root_secret_key: "vector-test-root-secret".to_owned(),
            region: Some("invalid region".to_owned()),
            body_read_timeout: Duration::from_secs(10),
        },
        ManifestIoLimits {
            max_manifest_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
            max_concurrent_reads: NonZeroUsize::new(4).unwrap(),
        },
        NonZeroUsize::new(3).unwrap(),
    )
    .err()
    .expect("whitespace region must fail Vector assembly");

    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = calls.clone();
    let s3 = service_fn(move |_: http::Request<Empty<bytes::Bytes>>| {
        observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async {
            let mut response = http::Response::new(crate::server::EdgeBody::default());
            *response.status_mut() = StatusCode::ACCEPTED;
            Ok::<_, crate::server::EdgeError>(response)
        }
    });
    let mut dispatch = VectorDispatch::<_>::new(s3, Err(assembly_err));

    let vector_req = http::Request::builder()
        .method(Method::POST)
        .uri("/ListVectorBuckets")
        .header(http::header::AUTHORIZATION, signed_hint("s3vectors"))
        .body(Empty::new())
        .unwrap();
    let response = dispatch.ready().await.unwrap().call(vector_req).await.unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()[http::header::CONTENT_TYPE], "application/json");
    assert_eq!(response.headers()["x-amzn-errortype"], "ServiceUnavailableException");
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["message"], "Vector service is unavailable");

    let s3_req = http::Request::builder()
        .method(Method::GET)
        .uri("/ListVectorBuckets")
        .header(http::header::AUTHORIZATION, signed_hint("s3"))
        .body(Empty::new())
        .unwrap();
    let s3_response = dispatch.ready().await.unwrap().call(s3_req).await.unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(s3_response.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn ordinary_s3_request_preserves_method_uri_body_and_extensions() {
    #[derive(Clone, Debug, PartialEq)]
    struct Marker(u64);
    let s3 = service_fn(|request: http::Request<Full<bytes::Bytes>>| async move {
        assert_eq!(request.method(), Method::POST);
        assert_eq!(request.uri(), "/tags/object?uploads&partNumber=1");
        assert_eq!(request.headers()[http::header::AUTHORIZATION], signed_hint("s3"));
        assert_eq!(request.extensions().get::<Marker>(), Some(&Marker(42)));
        assert_eq!(request.into_body().collect().await.unwrap().to_bytes(), "ordinary S3 body");
        let mut response = http::Response::new(crate::server::EdgeBody::from(bytes::Bytes::from_static(b"S3 answer")));
        *response.status_mut() = StatusCode::ACCEPTED;
        Ok::<_, crate::server::EdgeError>(response)
    });
    let mut request = http::Request::builder()
        .method(Method::POST)
        .uri("/tags/object?uploads&partNumber=1")
        .header(http::header::AUTHORIZATION, signed_hint("s3"))
        .body(Full::new(bytes::Bytes::from_static(b"ordinary S3 body")))
        .unwrap();
    request.extensions_mut().insert(Marker(42));
    let mut dispatch = VectorDispatch::new(s3, Ok(gateway()));
    let response = dispatch.ready().await.unwrap().call(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), "S3 answer");
}

#[test]
fn s3_authorization_header_is_not_hijacked_by_s3vectors_query_param() {
    let request = http::Request::builder()
        .method(Method::GET)
        .uri("/bucket/object?X-Amz-Credential=test%2F20261121%2Fus-east-1%2Fs3vectors%2Faws4_request")
        .header(http::header::AUTHORIZATION, signed_hint("s3"))
        .body(())
        .unwrap();
    assert!(!claims_vector_service(&request));

    let bearer = http::Request::builder()
        .method(Method::GET)
        .uri("/bucket/object?X-Amz-Credential=test%2F20261121%2Fus-east-1%2Fs3vectors%2Faws4_request")
        .header(http::header::AUTHORIZATION, "Bearer some-token")
        .body(())
        .unwrap();
    assert!(!claims_vector_service(&bearer));
}

#[tokio::test]
async fn unsupported_keystone_identity_returns_rest_json_access_denied() {
    let response = unsupported_identity_response();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(response.headers()[http::header::CONTENT_TYPE], "application/json");
    assert_eq!(response.headers()["x-amzn-errortype"], "AccessDeniedException");
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["__type"], "AccessDeniedException");
    assert_eq!(value["message"], "Access denied");
}

#[tokio::test]
#[serial_test::serial]
async fn s3vectors_enable_env_kill_switch_returns_503_without_affecting_ordinary_s3() {
    temp_env::async_with_vars([(rustfs_config::ENV_S3VECTORS_ENABLE, Some("false"))], async {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = calls.clone();
        let s3 = service_fn(move |_: http::Request<Empty<bytes::Bytes>>| {
            observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async {
                let mut response = http::Response::new(crate::server::EdgeBody::default());
                *response.status_mut() = StatusCode::ACCEPTED;
                Ok::<_, crate::server::EdgeError>(response)
            }
        });
        let mut dispatch = VectorDispatch::new(s3, Ok(gateway()));

        let vector_req = http::Request::builder()
            .method(Method::POST)
            .uri("/ListVectorBuckets")
            .header(http::header::AUTHORIZATION, signed_hint("s3vectors"))
            .body(Empty::new())
            .unwrap();
        let response = dispatch.ready().await.unwrap().call(vector_req).await.unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[http::header::CONTENT_TYPE], "application/json");
        assert_eq!(response.headers()["x-amzn-errortype"], "ServiceUnavailableException");
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["__type"], "ServiceUnavailableException");
        assert_eq!(value["message"], "Vector service is unavailable");

        let s3_req = http::Request::builder()
            .method(Method::GET)
            .uri("/ListVectorBuckets")
            .header(http::header::AUTHORIZATION, signed_hint("s3"))
            .body(Empty::new())
            .unwrap();
        let s3_response = dispatch.ready().await.unwrap().call(s3_req).await.unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(s3_response.status(), StatusCode::ACCEPTED);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn vector_rpc_drain_covers_lock_handoffs_without_waiting_for_live_peers() {
    let start = tokio::time::Instant::now();
    let mut states = ["running", "draining", "draining"].into_iter();
    wait_for_peer_worker(|| std::future::ready(states.next().map(String::from))).await;
    assert_eq!(start.elapsed(), Duration::from_millis(300));

    let start = tokio::time::Instant::now();
    wait_for_peer_worker(|| std::future::ready(Some("running".to_owned()))).await;
    assert_eq!(start.elapsed(), Duration::from_millis(100));
    let start = tokio::time::Instant::now();
    wait_for_peer_worker(|| std::future::ready(None)).await;
    assert!(start.elapsed().is_zero(), "a peer without worker metadata does not delay shutdown");
}

#[tokio::test(start_paused = true)]
async fn vector_rpc_drain_keeps_the_last_worker_reachable_and_bounds_unresponsive_peers() {
    use tokio::time::Instant;
    let server = ServerContextSlot::new();
    let stopping = tokio_util::sync::CancellationToken::new();
    let owner = server.track_vector_worker(&stopping);
    stopping.cancel();
    let deadline = Instant::now() + Duration::from_secs(1);
    let peers = futures::future::join_all((0..3).map(|_| wait_for_peer_worker(|| std::future::ready(None))));
    let drain = drain_workers(&server, deadline, async {
        peers.await;
    });
    tokio::pin!(drain);
    assert!(futures::poll!(&mut drain).is_pending());
    tokio::time::advance(Duration::from_millis(250)).await;
    assert!(futures::poll!(&mut drain).is_pending());
    assert_eq!(server.vector_worker_status(), Some("draining"));
    drop(owner);
    drain.await;
    assert!(Instant::now() < deadline);
    assert_eq!(server.vector_worker_status(), None);

    let disabled = ServerContextSlot::new();
    drain_workers(&disabled, deadline, std::future::pending()).await;
    assert_eq!(Instant::now(), deadline);
}
