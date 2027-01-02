// Copyright 2026 RustFS Team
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

//! Refusal-matrix rows and live gateway-adapter routing/auth proofs for the 11 dedicated
//! S3 Express One Zone operations (`CreateSession`, `ListDirectoryBuckets`, `RenameObject`,
//! Inventory x4, Metrics x4).

use super::{
    ENV_S3_STACK, GATEWAY, MatrixRow, NO_POLICY_USER, Outcome, ROOT_ACCESS_KEY, USER_SECRET_KEY, anonymous_client, counted_since,
    create_bucket_in_the_store, create_user_without_a_policy, outcome, s3_client, s3_request_counts, with_environment,
};
use aws_sdk_s3::Client;
use aws_sdk_s3::config::interceptors::BeforeTransmitInterceptorContextMut;
use aws_sdk_s3::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_s3::error::BoxError;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketInfo, BucketType, CreateBucketConfiguration, DataRedundancy, InventoryConfiguration, InventoryDestination,
    InventoryFormat, InventoryFrequency, InventoryIncludedObjectVersions, InventoryS3BucketDestination, InventorySchedule,
    LocationInfo, LocationType, MetricsConfiguration, MetricsFilter, ServerSideEncryption, ServerSideEncryptionByDefault,
    ServerSideEncryptionConfiguration, ServerSideEncryptionRule, SessionMode,
};
use futures::future::BoxFuture;
use http_body_util::{BodyExt as _, Empty, Full};
use hyper_util::rt::TokioIo;
use rustfs::app::context::get_global_app_context;
use rustfs::embedded::RustFSServer;
use rustfs_gateway::sig::{
    AmzDate, PayloadMode, SessionToken, SigService, SigV4Signer, SigningCredentials, SigningRequest, SigningScope,
};
use rustfs_gateway::{Limits, WireRequest};
use rustfs_s3_ops::S3Operation;

pub(super) const MATRIX_BUCKET: &str = "gw-express--use1-az1--x-s3";
pub(super) const MATRIX_ZONE_ID: &str = "use1-az1";
/// Deterministic 32-byte base64 test key for AES-256 directory writes inside embedded tests.
pub(super) const MATRIX_SSE_MASTER_KEY: &str = "QkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkI=";
const INVENTORY_DEST_BUCKET: &str = "gw-express-inv-dest";
const INVENTORY_ID: &str = "express-matrix-inv";
const METRICS_ID: &str = "express-matrix-metrics";
const RENAME_SRC_KEY: &str = "rename-src";
const RENAME_DST_KEY: &str = "rename-dst";

pub(crate) const MATRIX: &[MatrixRow] = &[
    MatrixRow {
        operation: "ListDirectoryBuckets",
        metric: S3Operation::ListDirectoryBuckets,
        has_error_body: true,
        call: list_directory_buckets,
    },
    MatrixRow {
        operation: "CreateSession",
        metric: S3Operation::CreateSession,
        has_error_body: true,
        call: create_session,
    },
    MatrixRow {
        operation: "PutBucketInventoryConfiguration",
        metric: S3Operation::PutBucketInventoryConfiguration,
        has_error_body: true,
        call: put_bucket_inventory_configuration,
    },
    MatrixRow {
        operation: "GetBucketInventoryConfiguration",
        metric: S3Operation::GetBucketInventoryConfiguration,
        has_error_body: true,
        call: get_bucket_inventory_configuration,
    },
    MatrixRow {
        operation: "ListBucketInventoryConfigurations",
        metric: S3Operation::ListBucketInventoryConfigurations,
        has_error_body: true,
        call: list_bucket_inventory_configurations,
    },
    MatrixRow {
        operation: "DeleteBucketInventoryConfiguration",
        metric: S3Operation::DeleteBucketInventoryConfiguration,
        has_error_body: true,
        call: delete_bucket_inventory_configuration,
    },
    MatrixRow {
        operation: "PutBucketMetricsConfiguration",
        metric: S3Operation::PutBucketMetricsConfiguration,
        has_error_body: true,
        call: put_bucket_metrics_configuration,
    },
    MatrixRow {
        operation: "GetBucketMetricsConfiguration",
        metric: S3Operation::GetBucketMetricsConfiguration,
        has_error_body: true,
        call: get_bucket_metrics_configuration,
    },
    MatrixRow {
        operation: "ListBucketMetricsConfigurations",
        metric: S3Operation::ListBucketMetricsConfigurations,
        has_error_body: true,
        call: list_bucket_metrics_configurations,
    },
    MatrixRow {
        operation: "DeleteBucketMetricsConfiguration",
        metric: S3Operation::DeleteBucketMetricsConfiguration,
        has_error_body: true,
        call: delete_bucket_metrics_configuration,
    },
    MatrixRow {
        operation: "RenameObject",
        metric: S3Operation::RenameObject,
        has_error_body: true,
        call: rename_object,
    },
];

fn disable_express_auto_session() -> aws_sdk_s3::config::Builder {
    aws_sdk_s3::Config::builder().disable_s3_express_session_auth(true)
}

#[derive(Debug)]
struct ExpressControlHostInterceptor;

impl Intercept for ExpressControlHostInterceptor {
    fn name(&self) -> &'static str {
        "express-control-host"
    }

    fn modify_before_signing(
        &self,
        context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        context
            .request_mut()
            .headers_mut()
            .insert("host", "s3express-control.us-east-1.amazonaws.com");
        Ok(())
    }
}

#[derive(Debug)]
struct ExpressZonalHostInterceptor {
    bucket: &'static str,
    zone_id: &'static str,
}

impl Intercept for ExpressZonalHostInterceptor {
    fn name(&self) -> &'static str {
        "express-zonal-host"
    }

    fn modify_before_signing(
        &self,
        context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let req = context.request_mut();
        let host = format!("{}.s3express-{}.us-east-1.amazonaws.com", self.bucket, self.zone_id);
        req.headers_mut().insert("host", host);
        let bucket_prefix = format!("/{}", self.bucket);
        let current_uri = req.uri().to_owned();
        if let Some(scheme_end) = current_uri.find("://")
            && let Some(path_rel) = current_uri[scheme_end + 3..].find('/')
        {
            let path_start = scheme_end + 3 + path_rel;
            let (origin, path_and_query) = current_uri.split_at(path_start);
            if let Some(rest) = path_and_query.strip_prefix(&bucket_prefix) {
                let rewritten = if rest.is_empty() || rest.starts_with('?') {
                    format!("{origin}/{rest}")
                } else {
                    format!("{origin}{rest}")
                };
                req.set_uri(rewritten)?;
            }
        }
        Ok(())
    }
}

async fn create_directory_bucket(client: &Client, bucket: &str, zone: &str) {
    let cfg = CreateBucketConfiguration::builder()
        .location(
            LocationInfo::builder()
                .r#type(LocationType::AvailabilityZone)
                .name(zone)
                .build(),
        )
        .bucket(
            BucketInfo::builder()
                .r#type(BucketType::Directory)
                .data_redundancy(DataRedundancy::SingleAvailabilityZone)
                .build(),
        )
        .build();
    client
        .create_bucket()
        .bucket(bucket)
        .create_bucket_configuration(cfg)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("create directory bucket");
}

pub(super) async fn seed_matrix(root: &Client) {
    create_bucket_in_the_store(INVENTORY_DEST_BUCKET).await;
    create_directory_bucket(root, MATRIX_BUCKET, "use1-az1").await;
    root.put_object()
        .bucket(MATRIX_BUCKET)
        .key(RENAME_SRC_KEY)
        .body(ByteStream::from_static(b"rename-payload"))
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("seed rename source object");
}

fn list_directory_buckets<'a>(client: &'a Client, _bucket: &'a str) -> BoxFuture<'a, Outcome> {
    Box::pin(async move {
        outcome(
            client
                .list_directory_buckets()
                .customize()
                .config_override(
                    aws_sdk_s3::Config::builder()
                        .force_path_style(false)
                        .disable_s3_express_session_auth(true),
                )
                .interceptor(ExpressControlHostInterceptor)
                .send()
                .await,
        )
    })
}

fn create_session<'a>(client: &'a Client, _bucket: &'a str) -> BoxFuture<'a, Outcome> {
    Box::pin(async move {
        outcome(
            client
                .create_session()
                .bucket(MATRIX_BUCKET)
                .session_mode(SessionMode::ReadWrite)
                .customize()
                .config_override(disable_express_auto_session())
                .send()
                .await,
        )
    })
}

fn put_bucket_inventory_configuration<'a>(client: &'a Client, _bucket: &'a str) -> BoxFuture<'a, Outcome> {
    Box::pin(async move {
        let s3_dest = InventoryS3BucketDestination::builder()
            .bucket(format!("arn:aws:s3:::{INVENTORY_DEST_BUCKET}"))
            .format(InventoryFormat::Csv)
            .prefix("reports")
            .build()
            .expect("inventory s3 destination");
        let dest = InventoryDestination::builder().s3_bucket_destination(s3_dest).build();
        let schedule = InventorySchedule::builder()
            .frequency(InventoryFrequency::Daily)
            .build()
            .expect("inventory schedule");
        let cfg = InventoryConfiguration::builder()
            .id(INVENTORY_ID)
            .is_enabled(false)
            .destination(dest)
            .included_object_versions(InventoryIncludedObjectVersions::Current)
            .schedule(schedule)
            .build()
            .expect("inventory configuration");
        outcome(
            client
                .put_bucket_inventory_configuration()
                .bucket(MATRIX_BUCKET)
                .id(INVENTORY_ID)
                .inventory_configuration(cfg)
                .customize()
                .config_override(disable_express_auto_session())
                .send()
                .await,
        )
    })
}

fn get_bucket_inventory_configuration<'a>(client: &'a Client, _bucket: &'a str) -> BoxFuture<'a, Outcome> {
    Box::pin(async move {
        outcome(
            client
                .get_bucket_inventory_configuration()
                .bucket(MATRIX_BUCKET)
                .id(INVENTORY_ID)
                .customize()
                .config_override(disable_express_auto_session())
                .send()
                .await,
        )
    })
}

fn list_bucket_inventory_configurations<'a>(client: &'a Client, _bucket: &'a str) -> BoxFuture<'a, Outcome> {
    Box::pin(async move {
        outcome(
            client
                .list_bucket_inventory_configurations()
                .bucket(MATRIX_BUCKET)
                .customize()
                .config_override(disable_express_auto_session())
                .send()
                .await,
        )
    })
}

fn delete_bucket_inventory_configuration<'a>(client: &'a Client, _bucket: &'a str) -> BoxFuture<'a, Outcome> {
    Box::pin(async move {
        outcome(
            client
                .delete_bucket_inventory_configuration()
                .bucket(MATRIX_BUCKET)
                .id(INVENTORY_ID)
                .customize()
                .config_override(disable_express_auto_session())
                .send()
                .await,
        )
    })
}

fn put_bucket_metrics_configuration<'a>(client: &'a Client, _bucket: &'a str) -> BoxFuture<'a, Outcome> {
    Box::pin(async move {
        let cfg = MetricsConfiguration::builder()
            .id(METRICS_ID)
            .filter(MetricsFilter::Prefix("logs/".to_owned()))
            .build()
            .expect("metrics configuration");
        outcome(
            client
                .put_bucket_metrics_configuration()
                .bucket(MATRIX_BUCKET)
                .id(METRICS_ID)
                .metrics_configuration(cfg)
                .customize()
                .config_override(disable_express_auto_session())
                .send()
                .await,
        )
    })
}

fn get_bucket_metrics_configuration<'a>(client: &'a Client, _bucket: &'a str) -> BoxFuture<'a, Outcome> {
    Box::pin(async move {
        outcome(
            client
                .get_bucket_metrics_configuration()
                .bucket(MATRIX_BUCKET)
                .id(METRICS_ID)
                .customize()
                .config_override(disable_express_auto_session())
                .send()
                .await,
        )
    })
}

fn list_bucket_metrics_configurations<'a>(client: &'a Client, _bucket: &'a str) -> BoxFuture<'a, Outcome> {
    Box::pin(async move {
        outcome(
            client
                .list_bucket_metrics_configurations()
                .bucket(MATRIX_BUCKET)
                .customize()
                .config_override(disable_express_auto_session())
                .send()
                .await,
        )
    })
}

fn delete_bucket_metrics_configuration<'a>(client: &'a Client, _bucket: &'a str) -> BoxFuture<'a, Outcome> {
    Box::pin(async move {
        outcome(
            client
                .delete_bucket_metrics_configuration()
                .bucket(MATRIX_BUCKET)
                .id(METRICS_ID)
                .customize()
                .config_override(disable_express_auto_session())
                .send()
                .await,
        )
    })
}

fn rename_object<'a>(client: &'a Client, _bucket: &'a str) -> BoxFuture<'a, Outcome> {
    Box::pin(async move {
        outcome(
            client
                .rename_object()
                .bucket(MATRIX_BUCKET)
                .key(RENAME_DST_KEY)
                .rename_source(RENAME_SRC_KEY)
                .customize()
                .config_override(disable_express_auto_session())
                .interceptor(ExpressZonalHostInterceptor {
                    bucket: MATRIX_BUCKET,
                    zone_id: MATRIX_ZONE_ID,
                })
                .send()
                .await,
        )
    })
}

async fn send_raw_get(endpoint: &str, host: &str, path: &str) -> (u16, String) {
    let authority = endpoint.strip_prefix("http://").expect("http endpoint");
    let stream = tokio::net::TcpStream::connect(authority).await.expect("connect server");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = hyper::Request::builder()
        .method("GET")
        .uri(path)
        .header("host", host)
        .body(Empty::<bytes::Bytes>::new())
        .expect("build request");
    let resp = sender.send_request(req).await.expect("send request");
    let status = resp.status().as_u16();
    let body = resp.into_body().collect().await.expect("collect body").to_bytes();
    (status, String::from_utf8_lossy(&body).into_owned())
}

async fn create_readonly_express_user(access_key: &str, bucket_arn: &str, zone_id: &str) {
    create_user_without_a_policy(access_key).await;
    let document = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": ["s3express:CreateSession"],
            "Resource": [bucket_arn],
            "Condition": {
                "StringEquals": {
                    "s3express:SessionMode": "ReadOnly",
                    "s3express:LocationName": zone_id
                }
            }
        }]
    })
    .to_string();
    let policy = rustfs_policy::policy::Policy::parse_config(document.as_bytes()).expect("parse policy");
    let iam = get_global_app_context().expect("embedded server context").iam().handle();
    iam.set_policy(access_key, policy).await.expect("store policy");
    iam.policy_db_set(access_key, rustfs_iam::store::UserType::Reg, false, access_key)
        .await
        .expect("attach policy");
}

/// Every dedicated S3 Express operation serves root once under its own metric and refuses
/// anonymous, wrong-secret, unknown-key, and no-policy callers with 403 and request IDs.
async fn verify_express_refusal_matrix(server: RustFSServer) {
    let endpoint = server.endpoint();
    let root = s3_client(&endpoint, server.access_key(), server.secret_key());
    seed_matrix(&root).await;
    create_user_without_a_policy(NO_POLICY_USER).await;

    let refused = [
        ("anonymous", anonymous_client(&endpoint).await, "AccessDenied", false),
        (
            "wrong secret",
            s3_client(&endpoint, ROOT_ACCESS_KEY, "not-the-root-secret"),
            "SignatureDoesNotMatch",
            true,
        ),
        (
            "unknown key",
            s3_client(&endpoint, "gatewaystackunknown", USER_SECRET_KEY),
            "InvalidAccessKeyId",
            true,
        ),
        ("no policy", s3_client(&endpoint, NO_POLICY_USER, USER_SECRET_KEY), "AccessDenied", false),
    ];

    for row in MATRIX {
        let before = s3_request_counts();
        assert_eq!((row.call)(&root, MATRIX_BUCKET).await, Ok(()), "{} as root", row.operation);
        let counted = counted_since(&before);
        assert_eq!(counted.len(), 1, "{}: {counted:?}", row.operation);
        assert!(
            counted
                .iter()
                .all(|((_, label, outcome), total)| (*label, *outcome, *total) == (row.metric.as_str(), "2xx", 1)),
            "{}: {counted:?}",
            row.operation
        );

        for (caller, client, code, by_authentication) in &refused {
            let before = s3_request_counts();
            let refusal = (row.call)(client, MATRIX_BUCKET)
                .await
                .expect_err(&format!("{} must refuse {caller}", row.operation));
            let context = format!("{} as the {caller} caller: {refusal:?}", row.operation);
            assert_eq!(refusal.status, Some(403), "{context}");
            assert_eq!(refusal.code.as_deref(), Some(*code), "{context}");
            assert!(refusal.request_ids[0].is_some(), "missing x-amz-request-id: {context}");
            assert_eq!(refusal.request_ids[0], refusal.request_ids[1], "{context}");
            let counted = counted_since(&before);
            assert_eq!(counted.values().sum::<u64>(), 1, "counted once: {context} {counted:?}");
            assert!(counted.keys().all(|(_, _, outcome)| *outcome == "4xx"), "{context} {counted:?}");
            if *by_authentication {
                assert!(
                    counted.keys().all(|(_, label, _)| *label == "unknown"),
                    "auth refusal must not record an operation: {context} {counted:?}"
                );
            }
        }
    }

    server.shutdown().await;
}

/// Proves live RustFS gateway-adapter routing, operation-floor selection, ordinary + suffix-shaped
/// general-purpose bucket controls, negative wire protocol routing, and `s3express:SessionMode`
/// enforcement on direct IAM-signed zonal requests.
async fn verify_adapter_route_floors_controls_and_session_mode(server: RustFSServer) {
    const GP_CONTROL: &str = "control-gp-bucket";
    const LEGACY_SUFFIX_GP: &str = "legacy-gp--use1-az1--x-s3";
    const LIVE_DIR: &str = "live-dir--use1-az1--x-s3";
    const RO_USER: &str = "expressrouser";

    let endpoint = server.endpoint();
    let root = s3_client(&endpoint, server.access_key(), server.secret_key());

    // 1. Seed ordinary GP bucket, an existing suffix-shaped GP bucket, and a real directory bucket.
    create_bucket_in_the_store(GP_CONTROL).await;
    create_bucket_in_the_store(LEGACY_SUFFIX_GP).await;
    create_directory_bucket(&root, LIVE_DIR, "use1-az1").await;

    // 2. Positive signed regional operations using ordinary credentials on both GP controls.
    for bucket in [GP_CONTROL, LEGACY_SUFFIX_GP] {
        root.put_object()
            .bucket(bucket)
            .key("hello.txt")
            .body(ByteStream::from_static(b"regional-ok"))
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await
            .expect("put on general-purpose control bucket");
        let body = root
            .get_object()
            .bucket(bucket)
            .key("hello.txt")
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await
            .expect("get on general-purpose control bucket")
            .body
            .collect()
            .await
            .expect("body")
            .into_bytes();
        assert_eq!(body.as_ref(), b"regional-ok");
    }
    let listed = root
        .list_buckets()
        .send()
        .await
        .expect("positive signed regional ListBuckets");
    let names: Vec<_> = listed.buckets().iter().filter_map(|b| b.name()).collect();
    assert!(names.contains(&GP_CONTROL));
    assert!(names.contains(&LEGACY_SUFFIX_GP));
    assert!(
        !names.contains(&LIVE_DIR),
        "ordinary ListBuckets must not leak directory buckets: {names:?}"
    );

    // Real AWS SDK custom-endpoint ListDirectoryBuckets (plain Host: 127.0.0.1:<port>, no Express
    // control host override) alongside ordinary ListBuckets on the same custom endpoint.
    let dir_listed = root
        .list_directory_buckets()
        .customize()
        .config_override(
            aws_sdk_s3::Config::builder()
                .force_path_style(false)
                .disable_s3_express_session_auth(true),
        )
        .send()
        .await
        .expect("positive real-SDK custom-endpoint ListDirectoryBuckets");
    let dir_names: Vec<_> = dir_listed.buckets().iter().filter_map(|b| b.name()).collect();
    assert!(
        dir_names.contains(&LIVE_DIR),
        "custom-endpoint ListDirectoryBuckets must include {LIVE_DIR}, got {dir_names:?}"
    );
    assert!(
        !dir_names.contains(&GP_CONTROL) && !dir_names.contains(&LEGACY_SUFFIX_GP),
        "custom-endpoint ListDirectoryBuckets must not leak general-purpose buckets, got {dir_names:?}"
    );

    // 3. Negative wire protocol routing: malformed Express host shapes all fail closed (400) and
    //    addressing a general-purpose bucket over an Express Zonal host is rejected cleanly.
    for bad_host in [
        "bad_host.s3express-use1-az1.us-east-1.amazonaws.com",
        "b.s3express-control.us-east-1.amazonaws.com",
        "s3express-use1-az1.us-east-1.amazonaws.com",
        "a--z--x-s3.s3express-bad--zone.us-east-1.amazonaws.com",
        "mybucket--use1-az4--x-s3.s3express-control.us-east-1.s3.amazonaws.com",
    ] {
        let (bad_host_status, _) = send_raw_get(&endpoint, bad_host, "/").await;
        assert_eq!(bad_host_status, 400, "malformed Express hostname {bad_host} must fail closed with 400");
    }
    let (gp_on_express_status, _) = send_raw_get(
        &endpoint,
        &format!("{GP_CONTROL}.s3express-use1-az1.us-east-1.amazonaws.com"),
        "/hello.txt",
    )
    .await;
    assert!(
        matches!(gp_on_express_status, 400 | 403),
        "general-purpose bucket on Express zonal host must be refused, got {gp_on_express_status}"
    );

    // 4. Positive signed Express zonal operations & s3express:SessionMode enforcement on direct SigV4.
    root.put_object()
        .bucket(LIVE_DIR)
        .key("readable.txt")
        .body(ByteStream::from_static(b"express-data"))
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("root put on directory bucket");

    let dir_arn = format!("arn:aws:s3express:us-east-1:123456789012:bucket/{LIVE_DIR}");
    create_readonly_express_user(RO_USER, &dir_arn, "use1-az1").await;
    let ro_client = s3_client(&endpoint, RO_USER, USER_SECRET_KEY);

    // ReadOnly user CAN CreateSession(ReadOnly) and direct-SigV4 GetObject.
    ro_client
        .create_session()
        .bucket(LIVE_DIR)
        .session_mode(SessionMode::ReadOnly)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("ReadOnly user can create ReadOnly session");
    let ro_read = ro_client
        .get_object()
        .bucket(LIVE_DIR)
        .key("readable.txt")
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("ReadOnly user can direct-SigV4 GetObject")
        .body
        .collect()
        .await
        .expect("body")
        .into_bytes();
    assert_eq!(ro_read.as_ref(), b"express-data");

    // ReadOnly user MUST be denied CreateSession(ReadWrite), direct-SigV4 PutObject, and RenameObject.
    let rw_session_err = outcome(
        ro_client
            .create_session()
            .bucket(LIVE_DIR)
            .session_mode(SessionMode::ReadWrite)
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("ReadOnly user must not obtain ReadWrite session");
    assert_eq!(rw_session_err.status, Some(403));

    let direct_put_err = outcome(
        ro_client
            .put_object()
            .bucket(LIVE_DIR)
            .key("forbidden.txt")
            .body(ByteStream::from_static(b"nope"))
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("ReadOnly user must not bypass CreateSession via direct SigV4 PutObject");
    assert_eq!(direct_put_err.status, Some(403));

    let direct_rename_err = outcome(
        ro_client
            .rename_object()
            .bucket(LIVE_DIR)
            .key("renamed.txt")
            .rename_source("readable.txt")
            .customize()
            .config_override(disable_express_auto_session())
            .interceptor(ExpressZonalHostInterceptor {
                bucket: LIVE_DIR,
                zone_id: MATRIX_ZONE_ID,
            })
            .send()
            .await,
    )
    .expect_err("ReadOnly user must not bypass CreateSession via direct SigV4 RenameObject");
    assert_eq!(direct_rename_err.status, Some(403));

    server.shutdown().await;
}

async fn send_s3_signed_with_headers(
    endpoint: &str,
    method: http::Method,
    path: &str,
    access_key: &str,
    secret_key: &str,
    extra_headers: &[(&str, &str)],
    body: &'static [u8],
) -> (u16, String) {
    let authority = endpoint.strip_prefix("http://").expect("http endpoint");
    let stream = tokio::net::TcpStream::connect(authority).await.expect("connect server");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let probe = http::Request::builder()
        .method(method.clone())
        .uri(path)
        .header(http::header::HOST, authority)
        .body(bytes::Bytes::new())
        .expect("probe request");
    let accepted = WireRequest::accept(probe, &Limits::default()).expect("valid authority host");
    let stamp = AmzDate::parse(&chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string()).expect("valid amz date");
    let creds = SigningCredentials::new(access_key, secret_key.as_bytes()).expect("valid creds");
    let scope = SigningScope::new(stamp.day(), "us-east-1", SigService::S3).expect("valid scope");
    let mut signer = SigV4Signer::new(creds, scope);
    let mut headers = http::HeaderMap::new();
    headers.insert(http::header::HOST, http::HeaderValue::from_str(authority).expect("host header"));
    for (k, v) in extra_headers {
        headers.insert(
            http::HeaderName::from_bytes(k.as_bytes()).expect("valid header name"),
            http::HeaderValue::from_str(v).expect("valid header value"),
        );
    }
    let signing_req = SigningRequest::new(
        &method,
        path,
        "",
        &headers,
        accepted.host().raw_for_signing(),
        PayloadMode::Unsigned,
        stamp,
    );
    let signed = signer.sign_headers(&signing_req).expect("sign s3 request");

    let mut builder = hyper::Request::builder().method(method).uri(path);
    for (k, v) in signed.headers() {
        builder = builder.header(k, v);
    }
    let req = builder
        .body(Full::new(bytes::Bytes::from_static(body)))
        .expect("build s3 request");
    let resp = sender.send_request(req).await.expect("send s3 request");
    let status = resp.status().as_u16();
    let resp_body = resp.into_body().collect().await.expect("collect body").to_bytes();
    (status, String::from_utf8_lossy(&resp_body).into_owned())
}

async fn send_s3_control_signed(
    endpoint: &str,
    method: http::Method,
    path: &str,
    access_key: &str,
    secret_key: &str,
    body: &'static [u8],
) -> (u16, String) {
    let authority = endpoint.strip_prefix("http://").expect("http endpoint");
    let stream = tokio::net::TcpStream::connect(authority).await.expect("connect server");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let probe = http::Request::builder()
        .method(method.clone())
        .uri(path)
        .header(http::header::HOST, authority)
        .body(bytes::Bytes::new())
        .expect("probe request");
    let accepted = WireRequest::accept(probe, &Limits::default()).expect("valid authority host");
    let stamp = AmzDate::parse(&chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string()).expect("valid amz date");
    let creds = SigningCredentials::new(access_key, secret_key.as_bytes()).expect("valid creds");
    let scope = SigningScope::new(stamp.day(), "us-east-1", SigService::S3).expect("valid scope");
    let mut signer = SigV4Signer::new(creds, scope);
    let mut headers = http::HeaderMap::new();
    headers.insert(http::header::HOST, http::HeaderValue::from_str(authority).expect("host header"));
    headers.insert(
        http::HeaderName::from_static("x-amz-account-id"),
        http::HeaderValue::from_static("123456789012"),
    );
    let signing_req = SigningRequest::new(
        &method,
        path,
        "",
        &headers,
        accepted.host().raw_for_signing(),
        PayloadMode::Unsigned,
        stamp,
    );
    let signed = signer.sign_headers(&signing_req).expect("sign control request");

    let mut builder = hyper::Request::builder().method(method).uri(path);
    for (k, v) in signed.headers() {
        builder = builder.header(k, v);
    }
    let req = builder
        .body(Full::new(bytes::Bytes::from_static(body)))
        .expect("build control request");
    let resp = sender.send_request(req).await.expect("send control request");
    let status = resp.status().as_u16();
    let resp_body = resp.into_body().collect().await.expect("collect body").to_bytes();
    (status, String::from_utf8_lossy(&resp_body).into_owned())
}

async fn send_express_session_signed(
    endpoint: &str,
    method: http::Method,
    path: &str,
    session: &aws_sdk_s3::types::SessionCredentials,
    body: &'static [u8],
) -> (u16, String) {
    let authority = endpoint.strip_prefix("http://").expect("http endpoint");
    let stream = tokio::net::TcpStream::connect(authority).await.expect("connect server");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let probe = http::Request::builder()
        .method(method.clone())
        .uri(path)
        .header(http::header::HOST, authority)
        .body(bytes::Bytes::new())
        .expect("probe request");
    let accepted = WireRequest::accept(probe, &Limits::default()).expect("valid authority host");
    let stamp = AmzDate::parse(&chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string()).expect("valid amz date");
    let creds = SigningCredentials::new(session.access_key_id(), session.secret_access_key().as_bytes())
        .expect("valid session creds")
        .with_s3_express_session_token(SessionToken::new(session.session_token()).expect("valid session token"));
    let scope = SigningScope::new(stamp.day(), "us-east-1", SigService::S3Express).expect("valid scope");
    let mut signer = SigV4Signer::new(creds, scope);
    let mut headers = http::HeaderMap::new();
    headers.insert(http::header::HOST, http::HeaderValue::from_str(authority).expect("host header"));
    let signing_req = SigningRequest::new(
        &method,
        path,
        "",
        &headers,
        accepted.host().raw_for_signing(),
        PayloadMode::Unsigned,
        stamp,
    );
    let signed = signer.sign_headers(&signing_req).expect("sign session request");

    let mut builder = hyper::Request::builder().method(method).uri(path);
    for (k, v) in signed.headers() {
        builder = builder.header(k, v);
    }
    let req = builder
        .body(Full::new(bytes::Bytes::from_static(body)))
        .expect("build signed request");
    let resp = sender.send_request(req).await.expect("send signed request");
    let status = resp.status().as_u16();
    let resp_body = resp.into_body().collect().await.expect("collect body").to_bytes();
    (status, String::from_utf8_lossy(&resp_body).into_owned())
}

async fn attach_user_policy(user: &str, policy_name: &str, doc: serde_json::Value) {
    let policy = rustfs_policy::policy::Policy::parse_config(doc.to_string().as_bytes()).expect("parse policy");
    let iam = get_global_app_context().expect("embedded context").iam().handle();
    iam.set_policy(policy_name, policy).await.expect("store policy");
    iam.policy_db_set(user, rustfs_iam::store::UserType::Reg, false, policy_name)
        .await
        .expect("attach user policy");
}

async fn verify_express_kms_iam_copy_mpu_and_scoped_session(server: RustFSServer) {
    const KMS_KEY: &str = "express-cmk-1";
    const KMS_DIR: &str = "kms-dir--use1-az1--x-s3";
    const KMS_GP: &str = "kms-gp-bucket";

    let endpoint = server.endpoint();
    let root = s3_client(&endpoint, server.access_key(), server.secret_key());
    let context = get_global_app_context().expect("embedded server context");
    let kms = context.kms().handle();
    kms.reconfigure(rustfs_kms::config::KmsConfig::static_kms(
        KMS_KEY.to_owned(),
        base64_simd::STANDARD.encode_to_string([7_u8; 32]),
    ))
    .await
    .expect("configure static KMS");

    create_bucket_in_the_store(KMS_GP).await;
    create_directory_bucket(&root, KMS_DIR, MATRIX_ZONE_ID).await;

    let kms_enc_cfg = ServerSideEncryptionConfiguration::builder()
        .rules(
            ServerSideEncryptionRule::builder()
                .apply_server_side_encryption_by_default(
                    ServerSideEncryptionByDefault::builder()
                        .sse_algorithm(ServerSideEncryption::AwsKms)
                        .kms_master_key_id(KMS_KEY)
                        .build()
                        .expect("default sse"),
                )
                .bucket_key_enabled(true)
                .build(),
        )
        .build()
        .expect("enc cfg");
    root.put_bucket_encryption()
        .bucket(KMS_DIR)
        .server_side_encryption_configuration(kms_enc_cfg.clone())
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("enable SSE-KMS on directory bucket");

    // Seed SSE-KMS object and SSE-KMS multipart uploads in KMS_DIR and KMS_GP.
    root.put_object()
        .bucket(KMS_DIR)
        .key("secret.txt")
        .body(ByteStream::from_static(b"top-secret-kms-payload"))
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("root put SSE-KMS object");
    let dir_mpu_id = root
        .create_multipart_upload()
        .bucket(KMS_DIR)
        .key("mpu-obj")
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("root create SSE-KMS directory MPU")
        .upload_id()
        .expect("dir upload id")
        .to_owned();
    let gp_mpu_id = root
        .create_multipart_upload()
        .bucket(KMS_GP)
        .key("gp-mpu-obj")
        .send()
        .await
        .expect("root create GP MPU")
        .upload_id()
        .expect("gp upload id")
        .to_owned();

    let dir_arn = format!("arn:aws:s3express:us-east-1:123456789012:bucket/{KMS_DIR}");

    // 1. User WITHOUT kms:Decrypt must be denied on GetObject AND all 4 Copy/UploadPartCopy paths.
    create_user_without_a_policy("nodecryptuser").await;
    attach_user_policy(
        "nodecryptuser",
        "nodecrypt-pol",
        serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [
                { "Effect": "Allow", "Action": ["s3express:CreateSession"], "Resource": [&dir_arn] },
                { "Effect": "Allow", "Action": ["s3:*"], "Resource": [format!("arn:aws:s3:::{KMS_GP}"), format!("arn:aws:s3:::{KMS_GP}/*")] },
                { "Effect": "Allow", "Action": ["kms:GenerateDataKey"], "Resource": ["*"] }
            ]
        }),
    )
    .await;
    let no_decrypt = s3_client(&endpoint, "nodecryptuser", USER_SECRET_KEY);

    for (label, res) in [
        (
            "GetObject without kms:Decrypt",
            outcome(
                no_decrypt
                    .get_object()
                    .bucket(KMS_DIR)
                    .key("secret.txt")
                    .customize()
                    .config_override(disable_express_auto_session())
                    .send()
                    .await,
            ),
        ),
        (
            "CopyObject dir->dir without kms:Decrypt",
            outcome(
                no_decrypt
                    .copy_object()
                    .bucket(KMS_DIR)
                    .key("copy-dir.txt")
                    .copy_source(format!("{KMS_DIR}/secret.txt"))
                    .customize()
                    .config_override(disable_express_auto_session())
                    .send()
                    .await,
            ),
        ),
        (
            "CopyObject dir->GP without kms:Decrypt",
            outcome(
                no_decrypt
                    .copy_object()
                    .bucket(KMS_GP)
                    .key("copy-gp.txt")
                    .copy_source(format!("{KMS_DIR}/secret.txt"))
                    .send()
                    .await,
            ),
        ),
        (
            "UploadPartCopy dir->dir without kms:Decrypt",
            outcome(
                no_decrypt
                    .upload_part_copy()
                    .bucket(KMS_DIR)
                    .key("mpu-obj")
                    .upload_id(&dir_mpu_id)
                    .part_number(1)
                    .copy_source(format!("{KMS_DIR}/secret.txt"))
                    .customize()
                    .config_override(disable_express_auto_session())
                    .send()
                    .await,
            ),
        ),
        (
            "UploadPartCopy dir->GP without kms:Decrypt",
            outcome(
                no_decrypt
                    .upload_part_copy()
                    .bucket(KMS_GP)
                    .key("gp-mpu-obj")
                    .upload_id(&gp_mpu_id)
                    .part_number(1)
                    .copy_source(format!("{KMS_DIR}/secret.txt"))
                    .send()
                    .await,
            ),
        ),
    ] {
        let err = res.expect_err(label);
        assert_eq!(err.status, Some(403), "{label}: {err:?}");
    }

    // 2. User WITHOUT kms:GenerateDataKey must be denied on UploadPart, UploadPartCopy, AND
    //    PutObject(aws:kms) with no explicit KMS key header after DeleteBucketEncryption
    //    (lifetime_bound_kms_key enforcement).
    create_user_without_a_policy("nogenkeyuser").await;
    attach_user_policy(
        "nogenkeyuser",
        "nogenkey-pol",
        serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [
                { "Effect": "Allow", "Action": ["s3express:CreateSession"], "Resource": [&dir_arn] },
                { "Effect": "Allow", "Action": ["kms:Decrypt"], "Resource": ["*"] }
            ]
        }),
    )
    .await;
    let no_genkey = s3_client(&endpoint, "nogenkeyuser", USER_SECRET_KEY);

    let up_err = outcome(
        no_genkey
            .upload_part()
            .bucket(KMS_DIR)
            .key("mpu-obj")
            .upload_id(&dir_mpu_id)
            .part_number(1)
            .body(ByteStream::from_static(b"part-bytes"))
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("UploadPart without kms:GenerateDataKey must fail");
    assert_eq!(up_err.status, Some(403), "{up_err:?}");

    let upc_err = outcome(
        no_genkey
            .upload_part_copy()
            .bucket(KMS_DIR)
            .key("mpu-obj")
            .upload_id(&dir_mpu_id)
            .part_number(1)
            .copy_source(format!("{KMS_DIR}/secret.txt"))
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("UploadPartCopy without kms:GenerateDataKey must fail");
    assert_eq!(upc_err.status, Some(403), "{upc_err:?}");

    root.delete_bucket_encryption()
        .bucket(KMS_DIR)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("DeleteBucketEncryption");

    let bound_put_err = outcome(
        no_genkey
            .put_object()
            .bucket(KMS_DIR)
            .key("bound-check.txt")
            .server_side_encryption(ServerSideEncryption::AwsKms)
            .body(ByteStream::from_static(b"bound-key-bytes"))
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("PutObject(aws:kms) after DeleteBucketEncryption must still enforce lifetime_bound_kms_key");
    assert_eq!(bound_put_err.status, Some(403), "{bound_put_err:?}");

    // Re-enable SSE-KMS default for service-account & group session tests.
    root.put_bucket_encryption()
        .bucket(KMS_DIR)
        .server_side_encryption_configuration(kms_enc_cfg.clone())
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("re-enable SSE-KMS on directory bucket");

    // 3. Scoped Service Account (owned by a parent WITH kms:*, restricted by inline sessionPolicy
    //    to s3express:CreateSession ONLY) must NOT escalate to parent KMS permissions either
    //    directly or via an Express session token.
    create_user_without_a_policy("parentkmsuser").await;
    attach_user_policy(
        "parentkmsuser",
        "parentkms-pol",
        serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [
                { "Effect": "Allow", "Action": ["s3express:*"], "Resource": ["*"] },
                { "Effect": "Allow", "Action": ["kms:*"], "Resource": ["*"] }
            ]
        }),
    )
    .await;
    let iam = context.iam().handle();
    let sa_session_doc = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": ["s3express:CreateSession"],
            "Resource": [&dir_arn]
        }]
    })
    .to_string();
    let sa_policy = rustfs_policy::policy::Policy::parse_config(sa_session_doc.as_bytes()).expect("sa session policy");
    let (sa_cred, _) = iam
        .new_service_account(
            "parentkmsuser",
            None,
            rustfs_iam::sys::NewServiceAccountOpts {
                session_policy: Some(sa_policy),
                access_key: "scopedexprsa01".to_owned(),
                secret_key: USER_SECRET_KEY.to_owned(),
                name: None,
                description: None,
                expiration: None,
                allow_site_replicator_account: false,
                claims: None,
                status: None,
            },
        )
        .await
        .expect("create scoped service account");
    let sa_client = s3_client(&endpoint, &sa_cred.access_key, USER_SECRET_KEY);
    let sa_sess = sa_client
        .create_session()
        .bucket(KMS_DIR)
        .session_mode(SessionMode::ReadWrite)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("scoped SA can CreateSession")
        .credentials()
        .expect("session credentials")
        .clone();

    // Direct SigV4 by scoped SA: denied kms:GenerateDataKey & kms:Decrypt.
    assert_eq!(
        outcome(
            sa_client
                .put_object()
                .bucket(KMS_DIR)
                .key("sa-direct.txt")
                .body(ByteStream::from_static(b"nope"))
                .customize()
                .config_override(disable_express_auto_session())
                .send()
                .await
        )
        .expect_err("scoped SA direct PutObject must be denied")
        .status,
        Some(403)
    );
    // Express session token issued to scoped SA: STILL denied kms:GenerateDataKey & kms:Decrypt!
    let (sa_put_status, sa_put_body) =
        send_express_session_signed(&endpoint, http::Method::PUT, &format!("/{KMS_DIR}/sa-sess.txt"), &sa_sess, b"nope").await;
    assert_eq!(sa_put_status, 403, "scoped SA Express session PutObject must be denied: {sa_put_body}");
    let (sa_get_status, sa_get_body) =
        send_express_session_signed(&endpoint, http::Method::GET, &format!("/{KMS_DIR}/secret.txt"), &sa_sess, b"").await;
    assert_eq!(sa_get_status, 403, "scoped SA Express session GetObject must be denied: {sa_get_body}");

    // Non-Express S3 op (ListBuckets) carrying x-amz-s3session-token is refused 403 by the gateway floor.
    let (lb_status, lb_body) = send_express_session_signed(&endpoint, http::Method::GET, "/", &sa_sess, b"").await;
    assert_eq!(lb_status, 403, "ListBuckets must refuse x-amz-s3session-token: {lb_body}");

    // 4. IAM group KMS grant works across CreateSession, and an explicit group Deny takes effect immediately.
    create_user_without_a_policy("groupkmsuser").await;
    attach_user_policy(
        "groupkmsuser",
        "groupkms-express-pol",
        serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": ["s3express:CreateSession"],
                "Resource": [&dir_arn]
            }]
        }),
    )
    .await;
    let grp_allow_pol = rustfs_policy::policy::Policy::parse_config(
        serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": ["kms:GenerateDataKey", "kms:Decrypt"],
                "Resource": ["*"]
            }]
        })
        .to_string()
        .as_bytes(),
    )
    .expect("group allow policy");
    iam.set_policy("grp-kms-allow", grp_allow_pol)
        .await
        .expect("store group allow policy");
    iam.add_users_to_group("kms-allowed-grp", vec!["groupkmsuser".to_owned()])
        .await
        .expect("add user to allow group");
    iam.policy_db_set("kms-allowed-grp", rustfs_iam::store::UserType::Reg, true, "grp-kms-allow")
        .await
        .expect("attach allow policy to group");

    let grp_client = s3_client(&endpoint, "groupkmsuser", USER_SECRET_KEY);
    let grp_sess = grp_client
        .create_session()
        .bucket(KMS_DIR)
        .session_mode(SessionMode::ReadWrite)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("group user CreateSession")
        .credentials()
        .expect("group session creds")
        .clone();

    let (grp_put_status, grp_put_body) = send_express_session_signed(
        &endpoint,
        http::Method::PUT,
        &format!("/{KMS_DIR}/group-ok.txt"),
        &grp_sess,
        b"group-kms-payload",
    )
    .await;
    assert_eq!(
        grp_put_status, 200,
        "group-granted KMS PutObject via session must succeed: {grp_put_body}"
    );
    let (grp_get_status, grp_get_body) =
        send_express_session_signed(&endpoint, http::Method::GET, &format!("/{KMS_DIR}/group-ok.txt"), &grp_sess, b"").await;
    assert_eq!(
        grp_get_status, 200,
        "group-granted KMS GetObject via session must succeed: {grp_get_body}"
    );
    assert_eq!(grp_get_body, "group-kms-payload");

    // Add user to an explicit Deny kms:Decrypt group; the existing Express session must be denied immediately!
    let grp_deny_pol = rustfs_policy::policy::Policy::parse_config(
        serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Deny",
                "Action": ["kms:Decrypt"],
                "Resource": ["*"]
            }]
        })
        .to_string()
        .as_bytes(),
    )
    .expect("group deny policy");
    iam.set_policy("grp-kms-deny", grp_deny_pol)
        .await
        .expect("store group deny policy");
    iam.add_users_to_group("kms-denied-grp", vec!["groupkmsuser".to_owned()])
        .await
        .expect("add user to deny group");
    iam.policy_db_set("kms-denied-grp", rustfs_iam::store::UserType::Reg, true, "grp-kms-deny")
        .await
        .expect("attach deny policy to group");

    let (grp_denied_status, grp_denied_body) =
        send_express_session_signed(&endpoint, http::Method::GET, &format!("/{KMS_DIR}/group-ok.txt"), &grp_sess, b"").await;
    assert_eq!(
        grp_denied_status, 403,
        "group Deny kms:Decrypt must immediately block existing Express session: {grp_denied_body}"
    );

    // 5. Deleting a user MUST immediately invalidate their existing Express session (no fail-open on None).
    iam.delete_user("groupkmsuser", false).await.expect("delete groupkmsuser");
    let (deleted_put_status, deleted_put_body) = send_express_session_signed(
        &endpoint,
        http::Method::PUT,
        &format!("/{KMS_DIR}/after-delete.txt"),
        &grp_sess,
        b"blocked",
    )
    .await;
    assert_eq!(
        deleted_put_status, 403,
        "deleted IAM user must fail closed on existing Express session: {deleted_put_body}"
    );

    // 6. Active Service Account: works on S3 Control (not rejected as STS temp!), works on
    //    Express sessions, and immediately fails closed when its parent user is disabled.
    create_user_without_a_policy("saparentuser").await;
    attach_user_policy(
        "saparentuser",
        "saparent-full-pol",
        serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [
                { "Effect": "Allow", "Action": ["s3express:*"], "Resource": ["*"] },
                { "Effect": "Allow", "Action": ["kms:*"], "Resource": ["*"] }
            ]
        }),
    )
    .await;
    let (live_sa, _) = iam
        .new_service_account(
            "saparentuser",
            None,
            rustfs_iam::sys::NewServiceAccountOpts {
                session_policy: None,
                access_key: "liveexprsa01".to_owned(),
                secret_key: USER_SECRET_KEY.to_owned(),
                name: None,
                description: None,
                expiration: None,
                allow_site_replicator_account: false,
                claims: None,
                status: None,
            },
        )
        .await
        .expect("create live service account");
    let live_sa_client = s3_client(&endpoint, &live_sa.access_key, USER_SECRET_KEY);
    let live_sa_sess = live_sa_client
        .create_session()
        .bucket(KMS_DIR)
        .session_mode(SessionMode::ReadWrite)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("live SA CreateSession")
        .credentials()
        .expect("live SA session creds")
        .clone();
    let (sa_ok_status, sa_ok_body) =
        send_express_session_signed(&endpoint, http::Method::GET, &format!("/{KMS_DIR}/secret.txt"), &live_sa_sess, b"").await;
    assert_eq!(sa_ok_status, 200, "active SA session must succeed: {sa_ok_body}");

    // Disabling the SA's parent user must immediately fail closed on the existing SA Express session!
    iam.set_user_status("saparentuser", rustfs_madmin::AccountStatus::Disabled)
        .await
        .expect("disable SA parent user");
    let (sa_disabled_status, sa_disabled_body) =
        send_express_session_signed(&endpoint, http::Method::GET, &format!("/{KMS_DIR}/secret.txt"), &live_sa_sess, b"").await;
    assert_eq!(
        sa_disabled_status, 403,
        "disabled SA parent user must fail closed on existing Express session: {sa_disabled_body}"
    );
    iam.set_user_status("saparentuser", rustfs_madmin::AccountStatus::Enabled)
        .await
        .expect("re-enable SA parent user");

    // 7. S3 Control with Service Account + DeleteAccessPoint / recreate same name:
    //    SA must NOT be rejected with 400 InvalidToken; deleting AP revokes old sessions;
    //    recreating the same AP name must NOT be bricked by u64::MAX!
    const RECREATE_AP: &str = "recreate-ap--use1-az1--xa-s3";
    let ap_path = format!("/v20180820/accesspoint/{RECREATE_AP}");
    let ap_xml = format!("<CreateAccessPointRequest><Bucket>{KMS_DIR}</Bucket></CreateAccessPointRequest>");
    let ap_xml_bytes: &'static [u8] = Box::leak(ap_xml.into_bytes().into_boxed_slice());
    let (create_ap_status, create_ap_body) =
        send_s3_control_signed(&endpoint, http::Method::PUT, &ap_path, &live_sa.access_key, USER_SECRET_KEY, ap_xml_bytes).await;
    assert_eq!(
        create_ap_status, 200,
        "Service Account S3 Control CreateAccessPoint must succeed: {create_ap_body}"
    );
    let ap_sess_1 = live_sa_client
        .create_session()
        .bucket(RECREATE_AP)
        .session_mode(SessionMode::ReadWrite)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("CreateSession on first AP")
        .credentials()
        .expect("AP session 1 creds")
        .clone();
    let (ap1_ok_status, ap1_ok_body) =
        send_express_session_signed(&endpoint, http::Method::GET, &format!("/{RECREATE_AP}/secret.txt"), &ap_sess_1, b"").await;
    assert_eq!(ap1_ok_status, 200, "first AP session must succeed: {ap1_ok_body}");

    let (del_ap_status, del_ap_body) =
        send_s3_control_signed(&endpoint, http::Method::DELETE, &ap_path, &live_sa.access_key, USER_SECRET_KEY, b"").await;
    assert_eq!(del_ap_status, 200, "DeleteAccessPoint must succeed: {del_ap_body}");

    let (recreate_ap_status, recreate_ap_body) =
        send_s3_control_signed(&endpoint, http::Method::PUT, &ap_path, &live_sa.access_key, USER_SECRET_KEY, ap_xml_bytes).await;
    assert_eq!(recreate_ap_status, 200, "recreating same AP name must succeed: {recreate_ap_body}");

    let (ap1_revoked_status, ap1_revoked_body) =
        send_express_session_signed(&endpoint, http::Method::GET, &format!("/{RECREATE_AP}/secret.txt"), &ap_sess_1, b"").await;
    assert_eq!(
        ap1_revoked_status, 403,
        "old AP session must stay revoked after AP recreate: {ap1_revoked_body}"
    );

    let ap_sess_2 = live_sa_client
        .create_session()
        .bucket(RECREATE_AP)
        .session_mode(SessionMode::ReadWrite)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("CreateSession on recreated AP")
        .credentials()
        .expect("AP session 2 creds")
        .clone();
    let (ap2_ok_status, ap2_ok_body) =
        send_express_session_signed(&endpoint, http::Method::GET, &format!("/{RECREATE_AP}/secret.txt"), &ap_sess_2, b"").await;
    assert_eq!(
        ap2_ok_status, 200,
        "fresh session on recreated AP must succeed (never bricked by u64::MAX): {ap2_ok_body}"
    );

    // 8. Bidirectional SSE-KMS + Bucket Key CopyObject & UploadPartCopy (GP<->Directory):
    //    - GP->Dir enforces kms:Decrypt via pinned prepare_get_object_reader + bind_bucket_key_reader
    //    - Dir->GP routes through full GP PutObject / UploadPart usecases, encrypting destination
    //      SSE-KMS objects & MPU parts and preserving tags without corrupting encrypted GP MPUs!
    root.put_bucket_encryption()
        .bucket(KMS_GP)
        .server_side_encryption_configuration(kms_enc_cfg)
        .send()
        .await
        .expect("enable SSE-KMS + Bucket Key on GP bucket");
    root.put_object()
        .bucket(KMS_GP)
        .key("gp-secret.txt")
        .metadata("caption", "=?UTF-8?B?5Lit?=")
        .metadata("literal", "=?UTF-8?Q?=3D=3FUTF-8=3FB=3F5Lit=3F=3D?=")
        .body(ByteStream::from_static(b"gp-kms-bucket-key-body"))
        .send()
        .await
        .expect("put SSE-KMS object into GP bucket");

    let gp_to_dir_denied = outcome(
        no_decrypt
            .copy_object()
            .bucket(KMS_DIR)
            .key("gp-denied.txt")
            .copy_source(format!("{KMS_GP}/gp-secret.txt"))
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("GP->Dir CopyObject without kms:Decrypt must be denied");
    assert_eq!(gp_to_dir_denied.status, Some(403), "{gp_to_dir_denied:?}");

    root.copy_object()
        .bucket(KMS_DIR)
        .key("from-gp.txt")
        .copy_source(format!("{KMS_GP}/gp-secret.txt"))
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("root GP->Dir SSE-KMS CopyObject must succeed");
    let copied_to_dir = root
        .get_object()
        .bucket(KMS_DIR)
        .key("from-gp.txt")
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("get copied GP->Dir object")
        .body
        .collect()
        .await
        .expect("collect GP->Dir body")
        .into_bytes();
    assert_eq!(copied_to_dir.as_ref(), b"gp-kms-bucket-key-body");
    root.copy_object()
        .bucket(KMS_GP)
        .key("metadata-round-trip.txt")
        .copy_source(format!("{KMS_DIR}/from-gp.txt"))
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("copy metadata back to GP");
    let copied_back = root
        .head_object()
        .bucket(KMS_GP)
        .key("metadata-round-trip.txt")
        .send()
        .await
        .expect("read copied metadata");
    let copied_metadata = copied_back.metadata().expect("user metadata survived both copies");
    for (key, expected) in [("caption", "中"), ("literal", "=?UTF-8?B?5Lit?=")] {
        let text = rustfs_gateway_http::decode_metadata_value(&copied_metadata[key]).expect("response metadata");
        assert_eq!(text, expected, "{key}");
    }

    // Dir -> GP CopyObject must apply GP bucket default SSE-KMS + Bucket Key + requested checksum + tags
    // without post-commit duplicate Bucket-Key header 500!
    let expected_crc32 = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, b"top-secret-kms-payload")
        .expect("compute expected CRC32")
        .encoded;
    let dir_to_gp_copy = root
        .copy_object()
        .bucket(KMS_GP)
        .key("dir-to-gp-kms.txt")
        .copy_source(format!("{KMS_DIR}/secret.txt"))
        .checksum_algorithm(aws_sdk_s3::types::ChecksumAlgorithm::Crc32)
        .tagging_directive(aws_sdk_s3::types::TaggingDirective::Replace)
        .tagging("env=prod")
        .send()
        .await
        .expect("Dir->GP CopyObject through GP PutObject usecase with Bucket Key and CRC32");
    assert_eq!(
        dir_to_gp_copy.server_side_encryption(),
        Some(&ServerSideEncryption::AwsKms),
        "Dir->GP CopyObject must apply GP SSE-KMS"
    );
    // Note: static_kms reports `supports_bucket_keys() == false`, so `bucket_key_enabled()` is
    // None here; Bucket Key header de-duplication against `CopyObject::encode` +
    // `append_extra_headers` is verified directly in `s3_express::tests`.
    assert_eq!(
        dir_to_gp_copy.copy_object_result().and_then(|r| r.checksum_crc32()),
        Some(expected_crc32.as_str()),
        "Dir->GP CopyObject must compute and return the requested CRC32 checksum"
    );
    let dir_to_gp_head = root
        .head_object()
        .bucket(KMS_GP)
        .key("dir-to-gp-kms.txt")
        .checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled)
        .send()
        .await
        .expect("head Dir->GP checksummed object");
    assert_eq!(
        dir_to_gp_head.checksum_crc32(),
        Some(expected_crc32.as_str()),
        "HeadObject must return the persisted Dir->GP CRC32 checksum"
    );
    let dir_to_gp_body = root
        .get_object()
        .bucket(KMS_GP)
        .key("dir-to-gp-kms.txt")
        .send()
        .await
        .expect("get Dir->GP SSE-KMS object")
        .body
        .collect()
        .await
        .expect("collect Dir->GP body")
        .into_bytes();
    assert_eq!(dir_to_gp_body.as_ref(), b"top-secret-kms-payload");
    let dir_to_gp_tags = root
        .get_object_tagging()
        .bucket(KMS_GP)
        .key("dir-to-gp-kms.txt")
        .send()
        .await
        .expect("get Dir->GP tags");
    assert!(
        dir_to_gp_tags
            .tag_set()
            .iter()
            .any(|t| t.key() == "env" && t.value() == "prod"),
        "Dir->GP CopyObject must preserve replaced tags: {:?}",
        dir_to_gp_tags.tag_set()
    );

    // Dir -> GP CopyObject must strip forged client checksums, snowball auto-extract, and RDMA headers.
    let (forged_status, forged_body) = send_s3_signed_with_headers(
        &endpoint,
        http::Method::PUT,
        &format!("/{KMS_GP}/dir-to-gp-sanitized.txt"),
        ROOT_ACCESS_KEY,
        super::ROOT_SECRET_KEY,
        &[
            ("x-amz-copy-source", &format!("{KMS_DIR}/secret.txt")),
            ("x-amz-checksum-crc32", "AAAAAA=="),
            ("x-amz-meta-snowball-auto-extract", "true"),
            ("x-amz-snowball-auto-extract", "true"),
            ("x-amz-rdma-token", "forged-rdma-token"),
        ],
        b"",
    )
    .await;
    assert_eq!(
        forged_status, 200,
        "Dir->GP CopyObject with stripped forged headers must succeed: {forged_body}"
    );
    assert!(
        !forged_body.contains("AAAAAA=="),
        "Dir->GP CopyObject must never echo unverified client checksum headers: {forged_body}"
    );
    let sanitized_body = root
        .get_object()
        .bucket(KMS_GP)
        .key("dir-to-gp-sanitized.txt")
        .send()
        .await
        .expect("get sanitized Dir->GP object")
        .body
        .collect()
        .await
        .expect("collect sanitized Dir->GP body")
        .into_bytes();
    assert_eq!(sanitized_body.as_ref(), b"top-secret-kms-payload");

    // Dir -> GP UploadPartCopy into a checksummed SSE-KMS + Bucket-Key GP MPU must compute & validate
    // the part checksum and return Bucket Key enabled without post-commit duplicate header 500!
    let gp_kms_mpu = root
        .create_multipart_upload()
        .bucket(KMS_GP)
        .key("dir-to-gp-mpu-kms.txt")
        .checksum_algorithm(aws_sdk_s3::types::ChecksumAlgorithm::Crc32)
        .send()
        .await
        .expect("create checksummed SSE-KMS + Bucket-Key GP MPU")
        .upload_id()
        .expect("gp kms upload id")
        .to_owned();
    let upc = root
        .upload_part_copy()
        .bucket(KMS_GP)
        .key("dir-to-gp-mpu-kms.txt")
        .upload_id(&gp_kms_mpu)
        .part_number(1)
        .copy_source(format!("{KMS_DIR}/secret.txt"))
        .send()
        .await
        .expect("Dir->GP UploadPartCopy into checksummed SSE-KMS + Bucket-Key GP MPU");
    assert_eq!(
        upc.server_side_encryption(),
        Some(&ServerSideEncryption::AwsKms),
        "Dir->GP UploadPartCopy must apply GP SSE-KMS"
    );
    let part_crc32 = upc
        .copy_part_result()
        .and_then(|r| r.checksum_crc32())
        .expect("UploadPartCopy CRC32")
        .to_owned();
    assert_eq!(
        part_crc32, expected_crc32,
        "Dir->GP UploadPartCopy must compute the exact CRC32 required by the GP MPU"
    );
    let part_etag = upc
        .copy_part_result()
        .and_then(|r| r.e_tag())
        .expect("UploadPartCopy ETag")
        .to_owned();
    root.complete_multipart_upload()
        .bucket(KMS_GP)
        .key("dir-to-gp-mpu-kms.txt")
        .upload_id(&gp_kms_mpu)
        .multipart_upload(
            aws_sdk_s3::types::CompletedMultipartUpload::builder()
                .parts(
                    aws_sdk_s3::types::CompletedPart::builder()
                        .part_number(1)
                        .e_tag(part_etag)
                        .checksum_crc32(part_crc32)
                        .build(),
                )
                .build(),
        )
        .send()
        .await
        .expect("complete checksummed SSE-KMS + Bucket-Key GP MPU populated via Dir->GP UploadPartCopy");
    let mpu_body = root
        .get_object()
        .bucket(KMS_GP)
        .key("dir-to-gp-mpu-kms.txt")
        .send()
        .await
        .expect("decrypt completed SSE-KMS GP MPU")
        .body
        .collect()
        .await
        .expect("collect completed GP MPU body")
        .into_bytes();
    assert_eq!(mpu_body.as_ref(), b"top-secret-kms-payload");

    // 9. Federated/OIDC Service Accounts carrying VERIFIED_FEDERATED_POLICY_CLAIM whose virtual
    //    parent does not exist in built-in IAM `users` must succeed on BOTH live Express sessions
    //    AND S3 Control requests (never rejected 403 by `iam.check_key(virtual_parent)`).
    let fed_pol = rustfs_policy::policy::Policy::parse_config(
        serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [
                { "Effect": "Allow", "Action": ["s3express:*"], "Resource": ["*"] },
                { "Effect": "Allow", "Action": ["kms:*"], "Resource": ["*"] }
            ]
        })
        .to_string()
        .as_bytes(),
    )
    .expect("federated SA policy");
    iam.set_policy("fed-express-pol", fed_pol)
        .await
        .expect("store federated SA policy");
    let virtual_parent = "oidc-virtual-parent-99";
    assert!(
        iam.check_key(virtual_parent).await.expect("check virtual parent").0.is_none(),
        "virtual OIDC parent must not exist in built-in IAM users"
    );
    let fed_claims = std::collections::HashMap::from([
        ("iss".to_owned(), serde_json::json!("rustfs-oidc")),
        ("oidc_provider".to_owned(), serde_json::json!("test-idp")),
        ("sub".to_owned(), serde_json::json!("oidc-subject-99")),
        ("x-rustfs-internal-oidc-virtual-parent".to_owned(), serde_json::json!(virtual_parent)),
        ("x-rustfs-internal-federated-policy".to_owned(), serde_json::json!(true)),
        ("policy".to_owned(), serde_json::json!("fed-express-pol")),
    ]);
    let (fed_sa_cred, _) = iam
        .new_service_account(
            virtual_parent,
            None,
            rustfs_iam::sys::NewServiceAccountOpts {
                session_policy: None,
                access_key: "fedexprsa01".to_owned(),
                secret_key: USER_SECRET_KEY.to_owned(),
                name: None,
                description: None,
                expiration: None,
                allow_site_replicator_account: false,
                claims: Some(fed_claims),
                status: None,
            },
        )
        .await
        .expect("create verified federated service account");
    let fed_client = s3_client(&endpoint, &fed_sa_cred.access_key, USER_SECRET_KEY);
    let fed_sess = fed_client
        .create_session()
        .bucket(KMS_DIR)
        .session_mode(SessionMode::ReadWrite)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("federated SA CreateSession must succeed")
        .credentials()
        .expect("federated SA session creds")
        .clone();
    let (fed_get_status, fed_get_body) =
        send_express_session_signed(&endpoint, http::Method::GET, &format!("/{KMS_DIR}/secret.txt"), &fed_sess, b"").await;
    assert_eq!(
        fed_get_status, 200,
        "federated SA live Express session GetObject must succeed: {fed_get_body}"
    );
    assert_eq!(fed_get_body, "top-secret-kms-payload");
    let (fed_ctrl_status, fed_ctrl_body) = send_s3_control_signed(
        &endpoint,
        http::Method::GET,
        "/v20180820/accesspointfordirectory",
        &fed_sa_cred.access_key,
        USER_SECRET_KEY,
        b"",
    )
    .await;
    assert_eq!(
        fed_ctrl_status, 200,
        "federated SA S3 Control ListAccessPointsForDirectoryBuckets must succeed: {fed_ctrl_body}"
    );
    assert!(
        fed_ctrl_body.contains("ListAccessPointsForDirectoryBucketsResult"),
        "expected S3 Control XML payload: {fed_ctrl_body}"
    );

    // 10. Boundary intersection & parent Principal Deny enforcement on live Express stack:
    //     (a) Scoped SA, STS session, and bounded federated SA MUST NOT escape sessionPolicy /
    //         FEDERATED_POLICY_BOUNDARY_CLAIM via a directory bucket policy `Allow *`.
    //     (b) Inherited SA and STS session MUST NOT bypass explicit parent `Principal` `Deny`
    //         in either a directory bucket policy or a directory Access Point policy.
    let bp_allow_all = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": { "AWS": ["*"] },
            "Action": ["s3express:CreateSession"],
            "Resource": [&dir_arn]
        }]
    })
    .to_string();
    root.put_bucket_policy()
        .bucket(KMS_DIR)
        .policy(bp_allow_all)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("attach Allow * directory bucket policy");

    let narrow_session_pol = rustfs_policy::policy::Policy::parse_config(
        serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": ["s3express:ListAllMyDirectoryBuckets"],
                "Resource": ["*"]
            }]
        })
        .to_string()
        .as_bytes(),
    )
    .expect("narrow session policy");
    let (narrow_sa, _) = iam
        .new_service_account(
            "parentkmsuser",
            None,
            rustfs_iam::sys::NewServiceAccountOpts {
                session_policy: Some(narrow_session_pol.clone()),
                access_key: "narrowsa01".to_owned(),
                secret_key: USER_SECRET_KEY.to_owned(),
                name: None,
                description: None,
                expiration: None,
                allow_site_replicator_account: false,
                claims: None,
                status: None,
            },
        )
        .await
        .expect("create narrow scoped SA");
    let narrow_sa_client = s3_client(&endpoint, &narrow_sa.access_key, USER_SECRET_KEY);
    let narrow_sa_err = outcome(
        narrow_sa_client
            .create_session()
            .bucket(KMS_DIR)
            .session_mode(SessionMode::ReadWrite)
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("scoped SA excluding CreateSession must not escape via directory bucket policy");
    assert_eq!(narrow_sa_err.status, Some(403));
    assert_eq!(narrow_sa_err.code.as_deref(), Some("AccessDenied"));

    // Bounded federated SA carrying x-rustfs-internal-federated-boundary excluding CreateSession.
    let narrow_boundary_b64 =
        base64_simd::URL_SAFE_NO_PAD.encode_to_string(serde_json::to_vec(&narrow_session_pol).expect("serialize boundary"));
    let bounded_fed_claims = std::collections::HashMap::from([
        ("iss".to_owned(), serde_json::json!("rustfs-oidc")),
        ("oidc_provider".to_owned(), serde_json::json!("test-idp")),
        ("sub".to_owned(), serde_json::json!("oidc-subject-bounded")),
        ("x-rustfs-internal-oidc-virtual-parent".to_owned(), serde_json::json!(virtual_parent)),
        ("x-rustfs-internal-federated-policy".to_owned(), serde_json::json!(true)),
        ("policy".to_owned(), serde_json::json!("fed-express-pol")),
        ("x-rustfs-internal-federated-boundary".to_owned(), serde_json::json!(narrow_boundary_b64)),
    ]);
    let (bounded_fed_sa, _) = iam
        .new_service_account(
            virtual_parent,
            None,
            rustfs_iam::sys::NewServiceAccountOpts {
                session_policy: None,
                access_key: "boundedfedsa01".to_owned(),
                secret_key: USER_SECRET_KEY.to_owned(),
                name: None,
                description: None,
                expiration: None,
                allow_site_replicator_account: false,
                claims: Some(bounded_fed_claims),
                status: None,
            },
        )
        .await
        .expect("create bounded federated SA");
    let bounded_fed_client = s3_client(&endpoint, &bounded_fed_sa.access_key, USER_SECRET_KEY);
    let bounded_fed_err = outcome(
        bounded_fed_client
            .create_session()
            .bucket(KMS_DIR)
            .session_mode(SessionMode::ReadWrite)
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("bounded federated SA must not escape FEDERATED_POLICY_BOUNDARY_CLAIM via bucket policy");
    assert_eq!(bounded_fed_err.status, Some(403));
    assert_eq!(bounded_fed_err.code.as_deref(), Some("AccessDenied"));

    // STS session carrying narrow sessionPolicy excluding CreateSession (bound to parent's live sts_generation).
    let root_creds = context.action_credentials().get().expect("root creds");
    let sts_secret = root_creds.secret_key.as_str();
    let parent_identity = iam
        .check_key("parentkmsuser")
        .await
        .expect("lookup parentkmsuser")
        .0
        .expect("parentkmsuser exists");
    let exp_ts = (time::OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp();
    let mut narrow_sts_meta = std::collections::HashMap::from([
        ("parent".to_owned(), serde_json::json!("parentkmsuser")),
        ("exp".to_owned(), serde_json::json!(exp_ts)),
        (rustfs_iam::sys::SESSION_POLICY_NAME.to_owned(), serde_json::json!(narrow_boundary_b64)),
    ]);
    let mut narrow_sts =
        rustfs_policy::auth::get_new_credentials_with_metadata(&narrow_sts_meta, sts_secret).expect("mint narrow STS");
    narrow_sts.parent_user = "parentkmsuser".to_owned();
    iam.set_temp_user_from_parent(&narrow_sts, &parent_identity.credentials)
        .await
        .expect("store narrow STS");
    let narrow_sts_client = aws_sdk_s3::Client::from_conf(
        aws_sdk_s3::Config::builder()
            .endpoint_url(&endpoint)
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .force_path_style(true)
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                &narrow_sts.access_key,
                &narrow_sts.secret_key,
                Some(narrow_sts.session_token.clone()),
                None,
                "sts-narrow",
            ))
            .build(),
    );
    let narrow_sts_err = outcome(
        narrow_sts_client
            .create_session()
            .bucket(KMS_DIR)
            .session_mode(SessionMode::ReadWrite)
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("STS session excluding CreateSession must not escape via directory bucket policy");
    assert_eq!(narrow_sts_err.status, Some(403));
    assert_eq!(narrow_sts_err.code.as_deref(), Some("AccessDenied"));

    // Inherited SA and unbounded STS session of `parentkmsuser` MUST honor parent Principal Deny
    // in BOTH directory bucket policy AND directory access point policy.
    let (inherited_sa, _) = iam
        .new_service_account(
            "parentkmsuser",
            None,
            rustfs_iam::sys::NewServiceAccountOpts {
                session_policy: None,
                access_key: "inhersa01".to_owned(),
                secret_key: USER_SECRET_KEY.to_owned(),
                name: None,
                description: None,
                expiration: None,
                allow_site_replicator_account: false,
                claims: None,
                status: None,
            },
        )
        .await
        .expect("create inherited SA");
    let inherited_sa_client = s3_client(&endpoint, &inherited_sa.access_key, USER_SECRET_KEY);

    narrow_sts_meta.remove(rustfs_iam::sys::SESSION_POLICY_NAME);
    let mut open_sts =
        rustfs_policy::auth::get_new_credentials_with_metadata(&narrow_sts_meta, sts_secret).expect("mint unbounded STS");
    open_sts.parent_user = "parentkmsuser".to_owned();
    iam.set_temp_user_from_parent(&open_sts, &parent_identity.credentials)
        .await
        .expect("store unbounded STS");
    let open_sts_client = aws_sdk_s3::Client::from_conf(
        aws_sdk_s3::Config::builder()
            .endpoint_url(&endpoint)
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .force_path_style(true)
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                &open_sts.access_key,
                &open_sts.secret_key,
                Some(open_sts.session_token.clone()),
                None,
                "sts-open",
            ))
            .build(),
    );

    // Attach directory bucket policy explicitly denying `parentkmsuser`.
    let bp_deny_parent = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Deny",
            "Principal": { "AWS": ["parentkmsuser"] },
            "Action": ["s3express:*"],
            "Resource": [&dir_arn]
        }]
    })
    .to_string();
    root.put_bucket_policy()
        .bucket(KMS_DIR)
        .policy(bp_deny_parent)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("attach parent Deny directory bucket policy");

    let sa_bp_deny = outcome(
        inherited_sa_client
            .create_session()
            .bucket(KMS_DIR)
            .session_mode(SessionMode::ReadWrite)
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("inherited SA must honor directory bucket policy Deny naming parent");
    assert_eq!(sa_bp_deny.status, Some(403));
    assert_eq!(sa_bp_deny.code.as_deref(), Some("AccessDenied"));

    let sts_bp_deny = outcome(
        open_sts_client
            .create_session()
            .bucket(KMS_DIR)
            .session_mode(SessionMode::ReadWrite)
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("STS session must honor directory bucket policy Deny naming parent");
    assert_eq!(sts_bp_deny.status, Some(403));
    assert_eq!(sts_bp_deny.code.as_deref(), Some("AccessDenied"));

    // Remove bucket policy -> positive control: both inherited SA and STS session now succeed.
    root.delete_bucket_policy()
        .bucket(KMS_DIR)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("delete directory bucket policy");
    inherited_sa_client
        .create_session()
        .bucket(KMS_DIR)
        .session_mode(SessionMode::ReadWrite)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("inherited SA succeeds once parent bucket Deny is removed");
    open_sts_client
        .create_session()
        .bucket(KMS_DIR)
        .session_mode(SessionMode::ReadWrite)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("STS session succeeds once parent bucket Deny is removed");

    // Create a directory Access Point with an AP policy explicitly denying `parentkmsuser`.
    let ap_name = format!("denyparentap--{MATRIX_ZONE_ID}--xa-s3");
    let create_ap_xml: &'static [u8] = Box::leak(
        format!("<CreateAccessPointRequest><Bucket>{KMS_DIR}</Bucket></CreateAccessPointRequest>")
            .into_bytes()
            .into_boxed_slice(),
    );
    let (ap_status, ap_body) = send_s3_control_signed(
        &endpoint,
        http::Method::PUT,
        &format!("/v20180820/accesspoint/{ap_name}"),
        &root_creds.access_key,
        &root_creds.secret_key,
        create_ap_xml,
    )
    .await;
    assert_eq!(ap_status, 200, "create directory AP: {ap_body}");
    let ap_arn = format!("arn:aws:s3express:us-east-1:123456789012:accesspoint/{ap_name}");
    let ap_policy_json = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": { "AWS": ["*"] },
                "Action": ["s3express:CreateSession"],
                "Resource": [&ap_arn]
            },
            {
                "Effect": "Deny",
                "Principal": { "AWS": ["parentkmsuser"] },
                "Action": ["s3express:*"],
                "Resource": [&ap_arn]
            }
        ]
    })
    .to_string();
    let ap_policy_xml_escaped = ap_policy_json
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;");
    let put_ap_pol_xml: &'static [u8] = Box::leak(
        format!("<PutAccessPointPolicyRequest><Policy>{ap_policy_xml_escaped}</Policy></PutAccessPointPolicyRequest>")
            .into_bytes()
            .into_boxed_slice(),
    );
    let (ap_pol_status, ap_pol_body) = send_s3_control_signed(
        &endpoint,
        http::Method::PUT,
        &format!("/v20180820/accesspoint/{ap_name}/policy"),
        &root_creds.access_key,
        &root_creds.secret_key,
        put_ap_pol_xml,
    )
    .await;
    assert_eq!(ap_pol_status, 200, "put AP policy: {ap_pol_body}");

    // Duplicate <Policy> carrying distinct valid proposed policy must fail closed with 400 MalformedXML
    // and leave the previously stored AP policy intact (verified via GetAccessPointPolicy).
    let proposed_ap_policy_json = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Sid": "ProposedReplacementMustNotPersist",
            "Effect": "Allow",
            "Principal": { "AWS": ["*"] },
            "Action": ["s3express:CreateSession"],
            "Resource": [&ap_arn]
        }]
    })
    .to_string();
    let proposed_ap_policy_escaped = proposed_ap_policy_json
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;");
    let dup_ap_pol_xml: &'static [u8] = Box::leak(
        format!(
            "<PutAccessPointPolicyRequest><Policy>{proposed_ap_policy_escaped}</Policy><Policy>{proposed_ap_policy_escaped}</Policy></PutAccessPointPolicyRequest>"
        )
        .into_bytes()
        .into_boxed_slice(),
    );
    let (dup_pol_status, dup_pol_body) = send_s3_control_signed(
        &endpoint,
        http::Method::PUT,
        &format!("/v20180820/accesspoint/{ap_name}/policy"),
        &root_creds.access_key,
        &root_creds.secret_key,
        dup_ap_pol_xml,
    )
    .await;
    assert_eq!(dup_pol_status, 400, "duplicate <Policy> must return 400: {dup_pol_body}");
    assert!(
        dup_pol_body.contains("<Code>MalformedXML</Code>"),
        "expected MalformedXML: {dup_pol_body}"
    );
    let (get_pol_status, get_pol_body) = send_s3_control_signed(
        &endpoint,
        http::Method::GET,
        &format!("/v20180820/accesspoint/{ap_name}/policy"),
        &root_creds.access_key,
        &root_creds.secret_key,
        b"",
    )
    .await;
    assert_eq!(get_pol_status, 200, "GetAccessPointPolicy after rejected update: {get_pol_body}");
    let persisted_ap_policy =
        rustfs_s3express::control::parse_access_point_policy_xml(get_pol_body.as_bytes()).expect("parse persisted AP policy XML");
    assert_eq!(
        persisted_ap_policy, ap_policy_json,
        "rejected duplicate <Policy> must not overwrite persisted AP policy"
    );
    assert!(!persisted_ap_policy.contains("ProposedReplacementMustNotPersist"));

    // Literal tag key/value round-trip (significant surrounding whitespace + XML entities) and pre/post state check
    // on malformed TagResource carrying a distinct valid tag alongside duplicate <Key>.
    let encoded_ap_arn = ap_arn.replace(':', "%3A").replace('/', "%2F");
    let tag_path = format!("/v20180820/tags/{encoded_ap_arn}");
    let tag_xml = br#"<TagResourceRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Tags><Tag><Key>  env &amp; tier  </Key><Value>  &quot;prod&quot;  </Value></Tag><Tag><Key> ws-only </Key><Value>   </Value></Tag></Tags></TagResourceRequest>"#;
    let (tag_status, tag_body) = send_s3_control_signed(
        &endpoint,
        http::Method::POST,
        &tag_path,
        &root_creds.access_key,
        &root_creds.secret_key,
        tag_xml,
    )
    .await;
    assert_eq!(tag_status, 204, "TagResource with surrounding whitespace & entities: {tag_body}");

    let (list_tags_status, list_tags_body) = send_s3_control_signed(
        &endpoint,
        http::Method::GET,
        &tag_path,
        &root_creds.access_key,
        &root_creds.secret_key,
        b"",
    )
    .await;
    assert_eq!(list_tags_status, 200, "ListTagsForResource: {list_tags_body}");
    let roundtripped_tags =
        rustfs_s3express::control::parse_tag_resource_xml(list_tags_body.as_bytes()).expect("parse ListTagsForResource XML");
    assert_eq!(roundtripped_tags.get("  env & tier  ").map(String::as_str), Some("  \"prod\"  "));
    assert_eq!(roundtripped_tags.get(" ws-only ").map(String::as_str), Some("   "));

    let dup_tag_xml = br#"<TagResourceRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Tags><Tag><Key>mutated-key</Key><Value>must-not-persist</Value></Tag><Tag><Key>a</Key><Key>b</Key><Value>v</Value></Tag></Tags></TagResourceRequest>"#;
    let (dup_tag_status, dup_tag_body) = send_s3_control_signed(
        &endpoint,
        http::Method::POST,
        &tag_path,
        &root_creds.access_key,
        &root_creds.secret_key,
        dup_tag_xml,
    )
    .await;
    assert_eq!(dup_tag_status, 400, "duplicate <Key> must return 400: {dup_tag_body}");
    assert!(
        dup_tag_body.contains("<Code>MalformedXML</Code>"),
        "expected MalformedXML: {dup_tag_body}"
    );
    let (post_dup_tags_status, post_dup_tags_body) = send_s3_control_signed(
        &endpoint,
        http::Method::GET,
        &tag_path,
        &root_creds.access_key,
        &root_creds.secret_key,
        b"",
    )
    .await;
    assert_eq!(
        post_dup_tags_status, 200,
        "ListTagsForResource after rejected TagResource: {post_dup_tags_body}"
    );
    let post_dup_tags = rustfs_s3express::control::parse_tag_resource_xml(post_dup_tags_body.as_bytes())
        .expect("parse post-rejection ListTagsForResource XML");
    assert_eq!(
        post_dup_tags, roundtripped_tags,
        "rejected TagResource must preserve exact pre-existing tags"
    );

    // Literal-whitespace PutAccessPointScope + rejected duplicate <Scope> pre/post state check +
    // signed session allow/deny authorization controls tying parsed literal scope directly to authz.
    let scope_path = format!("/v20180820/accesspoint/{ap_name}/scope");
    let lit_scope_xml = br#"<PutAccessPointScopeRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Scope><Permissions><Permission>GetObject</Permission><Permission>PutObject</Permission></Permissions><Prefixes><Prefix>  lit &amp; dir/</Prefix></Prefixes></Scope></PutAccessPointScopeRequest>"#;
    let (put_scope_status, put_scope_body) = send_s3_control_signed(
        &endpoint,
        http::Method::PUT,
        &scope_path,
        &root_creds.access_key,
        &root_creds.secret_key,
        lit_scope_xml,
    )
    .await;
    assert_eq!(put_scope_status, 200, "PutAccessPointScope literal prefix: {put_scope_body}");
    let (get_scope_status, get_scope_body) = send_s3_control_signed(
        &endpoint,
        http::Method::GET,
        &scope_path,
        &root_creds.access_key,
        &root_creds.secret_key,
        b"",
    )
    .await;
    assert_eq!(get_scope_status, 200, "GetAccessPointScope: {get_scope_body}");
    let persisted_scope = rustfs_s3express::control::parse_access_point_scope_xml(get_scope_body.as_bytes())
        .expect("parse GetAccessPointScope XML");
    assert_eq!(persisted_scope.permissions, vec!["GetObject", "PutObject"]);
    assert_eq!(persisted_scope.prefixes, vec!["  lit & dir/"]);

    let dup_scope_xml = br#"<PutAccessPointScopeRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Scope><Permissions><Permission>DeleteObject</Permission></Permissions><Prefixes><Prefix>other/</Prefix></Prefixes></Scope><Scope><Permissions><Permission>GetObject</Permission></Permissions></Scope></PutAccessPointScopeRequest>"#;
    let (dup_scope_status, dup_scope_body) = send_s3_control_signed(
        &endpoint,
        http::Method::PUT,
        &scope_path,
        &root_creds.access_key,
        &root_creds.secret_key,
        dup_scope_xml,
    )
    .await;
    assert_eq!(dup_scope_status, 400, "duplicate <Scope> must return 400: {dup_scope_body}");
    assert!(
        dup_scope_body.contains("<Code>MalformedXML</Code>"),
        "expected MalformedXML: {dup_scope_body}"
    );
    let (post_scope_status, post_scope_body) = send_s3_control_signed(
        &endpoint,
        http::Method::GET,
        &scope_path,
        &root_creds.access_key,
        &root_creds.secret_key,
        b"",
    )
    .await;
    assert_eq!(post_scope_status, 200, "GetAccessPointScope after rejected update: {post_scope_body}");
    let post_scope = rustfs_s3express::control::parse_access_point_scope_xml(post_scope_body.as_bytes())
        .expect("parse post-rejection GetAccessPointScope XML");
    assert_eq!(
        post_scope, persisted_scope,
        "rejected PutAccessPointScope must leave persisted literal scope unchanged"
    );

    let ap_lit_sess = root
        .create_session()
        .bucket(&ap_name)
        .session_mode(SessionMode::ReadWrite)
        .customize()
        .config_override(disable_express_auto_session())
        .send()
        .await
        .expect("create session on literal-scoped directory AP")
        .credentials
        .expect("session credentials");
    let (lit_put_status, lit_put_body) = send_express_session_signed(
        &endpoint,
        http::Method::PUT,
        &format!("/{ap_name}/%20%20lit%20%26%20dir/allowed.txt"),
        &ap_lit_sess,
        b"literal-scope-ok",
    )
    .await;
    assert_eq!(
        lit_put_status, 200,
        "PutObject matching literal leading-space prefix must be allowed: {lit_put_body}"
    );
    let (lit_get_status, lit_get_body) = send_express_session_signed(
        &endpoint,
        http::Method::GET,
        &format!("/{ap_name}/%20%20lit%20%26%20dir/allowed.txt"),
        &ap_lit_sess,
        b"",
    )
    .await;
    assert_eq!(lit_get_status, 200, "GetObject matching literal prefix must succeed: {lit_get_body}");
    assert_eq!(lit_get_body, "literal-scope-ok");
    let (trimmed_put_status, trimmed_put_body) = send_express_session_signed(
        &endpoint,
        http::Method::PUT,
        &format!("/{ap_name}/lit%20%26%20dir/no-leading-space.txt"),
        &ap_lit_sess,
        b"must-be-denied",
    )
    .await;
    assert_eq!(
        trimmed_put_status, 403,
        "PutObject omitting literal leading spaces must be denied: {trimmed_put_body}"
    );
    let (del_denied_status, del_denied_body) = send_express_session_signed(
        &endpoint,
        http::Method::DELETE,
        &format!("/{ap_name}/%20%20lit%20%26%20dir/allowed.txt"),
        &ap_lit_sess,
        b"",
    )
    .await;
    assert_eq!(
        del_denied_status, 403,
        "DeleteObject from rejected duplicate <Scope> must remain denied: {del_denied_body}"
    );

    let sa_ap_deny = outcome(
        inherited_sa_client
            .create_session()
            .bucket(&ap_name)
            .session_mode(SessionMode::ReadWrite)
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("inherited SA must honor AP policy Deny naming parent");
    assert_eq!(sa_ap_deny.status, Some(403));
    assert_eq!(sa_ap_deny.code.as_deref(), Some("AccessDenied"));

    let sts_ap_deny = outcome(
        open_sts_client
            .create_session()
            .bucket(&ap_name)
            .session_mode(SessionMode::ReadWrite)
            .customize()
            .config_override(disable_express_auto_session())
            .send()
            .await,
    )
    .expect_err("STS session must honor AP policy Deny naming parent");
    assert_eq!(sts_ap_deny.status, Some(403));
    assert_eq!(sts_ap_deny.code.as_deref(), Some("AccessDenied"));

    server.shutdown().await;
}

#[test]
fn express_kms_iam_copy_mpu_and_scoped_session_security() {
    with_environment(
        vec![
            (ENV_S3_STACK, GATEWAY),
            ("RUSTFS_ZONE_ID", Some(MATRIX_ZONE_ID)),
            ("RUSTFS_SSE_S3_MASTER_KEY", Some(MATRIX_SSE_MASTER_KEY)),
            (rustfs_config::ENV_RUSTFS_KMS_ENFORCE_SSE_KEY_POLICY, Some("true")),
            (rustfs_config::ENV_RUSTFS_SSE_KMS_BUCKET_KEYS_ENABLE, Some("true")),
        ],
        verify_express_kms_iam_copy_mpu_and_scoped_session,
    );
}

#[test]
fn express_refusal_matrix_holds_on_the_gateway_stack() {
    with_environment(
        vec![
            (ENV_S3_STACK, GATEWAY),
            ("RUSTFS_ZONE_ID", Some(MATRIX_ZONE_ID)),
            ("RUSTFS_SSE_S3_MASTER_KEY", Some(MATRIX_SSE_MASTER_KEY)),
        ],
        verify_express_refusal_matrix,
    );
}

#[test]
fn express_get_and_head_preserve_stored_utf8_content_type() {
    with_environment(
        vec![
            (ENV_S3_STACK, GATEWAY),
            ("RUSTFS_ZONE_ID", Some(MATRIX_ZONE_ID)),
            ("RUSTFS_SSE_S3_MASTER_KEY", Some(MATRIX_SSE_MASTER_KEY)),
        ],
        |server| async move {
            let root = s3_client(&server.endpoint(), server.access_key(), server.secret_key());
            create_directory_bucket(&root, MATRIX_BUCKET, MATRIX_ZONE_ID).await;
            super::object_read::assert_utf8_content_type(&server, MATRIX_BUCKET).await;
            server.shutdown().await;
        },
    );
}

#[test]
fn express_adapter_route_floor_and_general_bucket_controls() {
    with_environment(
        vec![
            (ENV_S3_STACK, GATEWAY),
            ("RUSTFS_ZONE_ID", Some(MATRIX_ZONE_ID)),
            ("RUSTFS_SSE_S3_MASTER_KEY", Some(MATRIX_SSE_MASTER_KEY)),
        ],
        verify_adapter_route_floors_controls_and_session_mode,
    );
}
