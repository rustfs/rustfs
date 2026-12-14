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

//! JetStream stream validation integration tests for the NATS target.
//!
//! The ignored tests require a running NATS server with JetStream enabled. To run locally:
//!
//!     docker run -d --name rustfs-nats-test -p 4222:4222 nats:2 -js
//!     cargo test -p rustfs-targets --test nats_jetstream_validation_integration -- --ignored
//!
//! Override the server URL with RUSTFS_TEST_NATS_URL. Each live test uses a unique stream name and
//! subject. Only the test harness provisions streams, mirroring the operator role.

use async_nats::jetstream::ErrorCode;
use async_nats::jetstream::context::GetStreamErrorKind;
use async_nats::jetstream::stream::Config;
use rustfs_targets::target::TargetType;
use rustfs_targets::target::nats::NATSArgs;
use rustfs_targets::{TargetError, check_nats_server_available};
use std::time::Duration;
use uuid::Uuid;

fn server_url() -> String {
    std::env::var("RUSTFS_TEST_NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_string())
}

fn jetstream_args(stream_name: &str) -> NATSArgs {
    NATSArgs {
        enable: true,
        address: server_url(),
        subject: format!("rustfs.events.{stream_name}"),
        username: String::new(),
        password: String::new(),
        token: String::new(),
        credentials_file: String::new(),
        tls_ca: String::new(),
        tls_client_cert: String::new(),
        tls_client_key: String::new(),
        tls_required: false,
        queue_dir: std::env::temp_dir().join(stream_name).to_string_lossy().into_owned(),
        queue_limit: 0,
        jetstream_enable: Some(true),
        jetstream_stream_name: Some(stream_name.to_string()),
        jetstream_ack_timeout_secs: Some(30),
        target_type: TargetType::NotifyEvent,
    }
}

fn assert_configuration_error(err: TargetError, expected: &str) {
    let TargetError::Configuration(message) = err else {
        panic!("expected configuration error {expected:?}, got {err:?}");
    };
    assert_eq!(message, expected);
}

async fn provision_stream(stream_name: &str, subject: &str, duplicate_window: Duration) {
    let client = async_nats::connect(server_url()).await.expect("connect to NATS");
    let context = async_nats::jetstream::new(client);
    // Clear any leftover from a prior aborted run. Absent is fine, so the result is dropped.
    let _ = context.delete_stream(stream_name).await;
    context
        .create_stream(Config {
            name: stream_name.to_string(),
            subjects: vec![subject.to_string()],
            duplicate_window,
            ..Default::default()
        })
        .await
        .expect("provision the stream");
}

async fn remove_stream(stream_name: &str) {
    let client = async_nats::connect(server_url()).await.expect("connect to NATS");
    let context = async_nats::jetstream::new(client);
    // Best-effort teardown. A failure to delete does not fail the test, so the result is dropped.
    let _ = context.delete_stream(stream_name).await;
}

#[tokio::test]
async fn relative_queue_dir_fails_before_stream_validation() {
    let mut args = jetstream_args("RUSTFS_TEST");
    args.validate().expect("the JetStream fixture should pass local validation");
    args.queue_dir = "relative-queue".to_string();
    let err = check_nats_server_available(&args)
        .await
        .expect_err("a relative queue directory must fail before connecting");
    assert_configuration_error(err, "NATS queue directory must be an absolute path");
}

#[tokio::test]
#[ignore = "requires a live NATS JetStream server (see module docs; RUSTFS_TEST_NATS_URL overrides)"]
async fn missing_stream_fails_the_health_check() {
    let stream_name = format!("RUSTFS_TEST_{}", Uuid::new_v4().simple());
    let args = jetstream_args(&stream_name);
    // The health check maps all lookup failures to the same error. Confirm the broker reports a missing stream.
    let client = async_nats::connect(server_url()).await.expect("connect to NATS");
    let context = async_nats::jetstream::new(client);
    let lookup = context.get_stream(&stream_name).await.expect_err("the stream must be absent");
    assert!(
        matches!(lookup.kind(), GetStreamErrorKind::JetStream(err) if err.error_code() == ErrorCode::STREAM_NOT_FOUND),
        "expected stream not found, got {lookup:?}"
    );

    let err = check_nats_server_available(&args)
        .await
        .expect_err("a missing stream fails the health check");
    assert_configuration_error(err, "configured JetStream stream is unavailable");
}

#[tokio::test]
#[ignore = "requires a live NATS JetStream server (see module docs; RUSTFS_TEST_NATS_URL overrides)"]
async fn valid_stream_passes_the_health_check() {
    let stream_name = format!("RUSTFS_TEST_{}", Uuid::new_v4().simple());
    let args = jetstream_args(&stream_name);
    provision_stream(&stream_name, &args.subject, Duration::from_secs(300)).await;
    let result = check_nats_server_available(&args).await;
    remove_stream(&stream_name).await;
    result.expect("a pre-provisioned writable stream passes the health check");
}

#[tokio::test]
#[ignore = "requires a live NATS JetStream server (see module docs; RUSTFS_TEST_NATS_URL overrides)"]
async fn stream_not_capturing_the_subject_fails_the_health_check() {
    let stream_name = format!("RUSTFS_TEST_{}", Uuid::new_v4().simple());
    // The stream binds a different subject than the target publishes to.
    let args = jetstream_args(&stream_name);
    provision_stream(&stream_name, &format!("rustfs.other.{stream_name}"), Duration::from_secs(300)).await;
    let result = check_nats_server_available(&args).await;
    remove_stream(&stream_name).await;
    let err = result.expect_err("a stream that does not capture the subject fails the health check");
    assert_configuration_error(err, "configured JetStream stream does not capture the subject");
}

#[tokio::test]
#[ignore = "requires a live NATS JetStream server (see module docs; RUSTFS_TEST_NATS_URL overrides)"]
async fn too_small_duplicate_window_fails_the_health_check() {
    let stream_name = format!("RUSTFS_TEST_{}", Uuid::new_v4().simple());
    let args = jetstream_args(&stream_name);
    // Below the worst-case retry lifetime at the default ack timeout.
    provision_stream(&stream_name, &args.subject, Duration::from_secs(60)).await;
    let result = check_nats_server_available(&args).await;
    remove_stream(&stream_name).await;
    let err = result.expect_err("a too-small duplicate window fails the health check");
    assert_configuration_error(err, "configured JetStream stream duplicate window is too small for the retry lifetime");
}
