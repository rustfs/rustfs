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
    LocationInfo, LocationType, MetricsConfiguration, MetricsFilter, SessionMode,
};
use futures::future::BoxFuture;
use http_body_util::{BodyExt as _, Empty};
use hyper_util::rt::TokioIo;
use rustfs::app::context::get_global_app_context;
use rustfs::embedded::RustFSServer;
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

    // 3. Negative wire protocol routing: malformed Express host fails closed (400) and addressing
    //    a general-purpose bucket over an Express Zonal host is rejected cleanly.
    let (bad_host_status, _) = send_raw_get(&endpoint, "bad_host.s3express-use1-az1.us-east-1.amazonaws.com", "/").await;
    assert_eq!(bad_host_status, 400, "malformed Express hostname must fail closed with 400");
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
            .send()
            .await,
    )
    .expect_err("ReadOnly user must not bypass CreateSession via direct SigV4 RenameObject");
    assert_eq!(direct_rename_err.status, Some(403));

    server.shutdown().await;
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
