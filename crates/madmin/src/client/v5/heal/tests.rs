// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::test_support::TestServer;
use proptest::prelude::*;

const NAME: &str = "healJobs/00000000-0000-4000-8000-000000000001";
const REQUEST: &str = "00000000-0000-4000-8000-000000000002";
const ETAG: &str = r#""aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa""#;
const ACCEPTED: &str = r#"{
    "name":"healJobs/00000000-0000-4000-8000-000000000001",
    "bucket":"assets", "prefix":"目录/a + %2F/", "progress":{"state":"ACCEPTED"},
    "etag":"\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\""
}"#;
const PAGE: &str = r#"{
    "name":"healJobs/00000000-0000-4000-8000-000000000001",
    "bucket":"assets", "prefix":"目录/a + %2F/",
    "progress":{"state":"RUNNING","completed":"18446744073709551615"},
    "etag":"\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"",
    "items":[{"field":"items[0]","reason":"HEAL_RESULTS_TRUNCATED"}],
    "nextPageToken":"next_page"
}"#;

fn client(server: &TestServer) -> AdminClient {
    AdminClient::new(&format!("http://{}", server.addr), "test-access", "test-secret")
        .expect("loopback endpoint")
        .with_api_prefix("/proxy/rustfs/admin/")
        .with_session_token("test-session")
}

fn signed_json(server: &TestServer, resource: &str, query: &str) -> Value {
    assert_eq!(server.request_count(), 1);
    let request = server.recorded();
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, format!("/proxy/rustfs/admin/v5/{resource}"));
    assert_eq!(request.query, query);
    assert_eq!(request.header("content-type").as_deref(), Some("application/json"));
    assert_eq!(request.header("x-amz-security-token").as_deref(), Some("test-session"));
    let hash = rustfs_signer::request_signature_v4::payload_sha256(request.body.as_bytes());
    assert_eq!(request.header("x-amz-content-sha256"), Some(hash));
    assert!(
        request
            .header("authorization")
            .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256 "))
    );
    serde_json::from_str(&request.body).expect("signed JSON")
}

#[tokio::test]
async fn create_heal_job_signs_the_literal_target_and_never_sends_v3_controls() {
    let server = TestServer::spawn(ACCEPTED, 200).await;
    let opts = HealOpts {
        recursive: true,
        scan_mode: HealScanMode::Deep,
        pool: Some(0),
        set: Some(1),
        ..Default::default()
    };
    let result = client(&server)
        .create_heal_job_v5(Some("assets"), Some("目录/a + %2F/"), &opts, true, Some(REQUEST))
        .await
        .expect("admitted job");
    assert_eq!(result.name, NAME);
    assert_eq!(result.progress.state, "ACCEPTED");
    assert!(result.items.is_none());
    assert!(result.delete_recovery_dry_run_discovered.is_none());
    let body = signed_json(&server, "healJobs", &format!("requestId={REQUEST}"));
    assert_eq!(
        body,
        json!({
            "bucket":"assets","prefix":"目录/a + %2F/","forceStart":true,
            "options":{"recursive":true,"dryRun":false,"remove":false,"recreate":false,"scanMode":2,
                "updateParity":false,"nolock":false,"pool":0,"set":1}
        })
    );
}

#[test]
fn root_and_bucket_omit_unknown_scan_mode_and_null_selectors() {
    for bucket in [None, Some("assets")] {
        let body = create_body(bucket, None, &HealOpts::default(), false).expect("root or bucket heal");
        assert_eq!(body.get("bucket").and_then(Value::as_str), bucket);
        assert!(body.get("prefix").is_none());
        for field in ["pool", "set", "scanMode"] {
            assert!(body["options"].get(field).is_none(), "{field}");
        }
    }
}

#[tokio::test]
async fn get_heal_job_distinguishes_progress_from_a_page_and_preserves_the_cursor() {
    let server = TestServer::spawn(ACCEPTED, 200).await;
    let job = client(&server).get_heal_job_v5(NAME, None, None).await.expect("progress");
    assert!(job.items.is_none());
    assert!(server.recorded().query.is_empty());
    let server = TestServer::spawn(PAGE, 200).await;
    let job = client(&server)
        .get_heal_job_v5(NAME, Some(1), Some("page_2-abc"))
        .await
        .expect("window");
    assert_eq!(job.progress.completed, Some(u64::MAX));
    assert_eq!(job.progress.total, None);
    assert_eq!(job.items.expect("redacted findings")[0].reason, "HEAL_RESULTS_TRUNCATED");
    assert_eq!(job.next_page_token.as_deref(), Some("next_page"));
    let request = server.recorded();
    assert_eq!(request.method, "GET");
    assert_eq!(request.path, format!("/proxy/rustfs/admin/v5/{NAME}"));
    assert_eq!(request.query, "pageSize=1&pageToken=page_2-abc");
    assert!(
        request
            .header("authorization")
            .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256 "))
    );
    assert!(request.body.is_empty());
}

#[test]
fn dry_run_discovery_is_an_optional_decimal_count_independent_of_progress() {
    let mut page: Value = serde_json::from_str(PAGE).expect("fixture");
    page["items"] = json!([{"field":"items[0]", "reason":"HEAL_RESULT_RECORDED"}]);
    page["deleteRecoveryDryRunDiscovered"] = json!("2");
    let job: HealJob = serde_json::from_value(page.clone()).expect("dry run");
    assert_eq!(job.delete_recovery_dry_run_discovered, Some(2));
    assert_eq!(job.progress.completed, Some(u64::MAX));
    page["deleteRecoveryDryRunDiscovered"] = json!("02");
    assert!(serde_json::from_value::<HealJob>(page).is_err());
}

#[tokio::test]
async fn cancel_heal_job_posts_the_exact_generation_and_request_id() {
    let server = TestServer::spawn(r#"{"accepted":true,"state":"CANCELLED"}"#, 200).await;
    let receipt = client(&server)
        .cancel_heal_job_v5(NAME, ETAG, Some(REQUEST))
        .await
        .expect("cancel receipt");
    assert!(receipt.accepted);
    assert_eq!(receipt.state.as_deref(), Some("CANCELLED"));
    assert_eq!(
        signed_json(&server, &format!("{NAME}:cancel"), ""),
        json!({"etag":ETAG,"requestId":REQUEST})
    );
}

#[tokio::test]
async fn v5_heal_rejects_legacy_tokens_bad_generations_and_incomplete_selectors_locally() {
    let server = TestServer::spawn("{}", 200).await;
    let client = client(&server);
    for name in [
        "legacy-token",
        REQUEST,
        "healJobs/../v3/heal/",
        "healJobs/00000000-0000-1000-8000-000000000001",
    ] {
        assert!(client.get_heal_job_v5(name, None, None).await.is_err());
        assert!(client.cancel_heal_job_v5(name, ETAG, None).await.is_err());
    }
    assert!(client.cancel_heal_job_v5(NAME, "\"old\"", None).await.is_err());
    assert!(client.cancel_heal_job_v5(NAME, ETAG, Some("bad")).await.is_err());
    assert!(client.get_heal_job_v5(NAME, None, Some("")).await.is_err());
    let opts = HealOpts::default();
    assert!(
        client
            .create_heal_job_v5(None, None, &opts, false, Some("legacy"))
            .await
            .is_err()
    );
    assert!(
        client
            .create_heal_job_v5(None, Some("prefix"), &opts, false, None)
            .await
            .is_err()
    );
    for opts in [
        HealOpts {
            pool: Some(1),
            ..Default::default()
        },
        HealOpts {
            no_lock: true,
            ..Default::default()
        },
    ] {
        assert!(client.create_heal_job_v5(None, None, &opts, false, None).await.is_err());
    }
    assert!(
        client
            .with_api_prefix("/minio/admin")
            .create_heal_job_v5(None, None, &opts, false, None)
            .await
            .is_err()
    );
    assert_eq!(server.request_count(), 0);
}

#[tokio::test]
async fn v5_heal_refuses_mismatched_names_targets_and_incomplete_responses() {
    let server = TestServer::spawn(ACCEPTED, 200).await;
    assert!(matches!(
        client(&server)
            .get_heal_job_v5(&format!("healJobs/{REQUEST}"), None, None)
            .await,
        Err(AdminClientError::Decode { .. })
    ));
    assert!(matches!(
        client(&server).get_heal_job_v5(NAME, Some(1), None).await,
        Err(AdminClientError::Decode { .. })
    ));
    assert!(matches!(
        client(&server)
            .create_heal_job_v5(None, None, &HealOpts::default(), false, None)
            .await,
        Err(AdminClientError::Decode { .. })
    ));
    let server = TestServer::spawn("{}", 200).await;
    assert!(matches!(
        client(&server).cancel_heal_job_v5(NAME, ETAG, None).await,
        Err(AdminClientError::Decode { .. })
    ));
}

#[tokio::test]
async fn heal_control_never_retries_redirects_denials_conflicts_or_unavailability() {
    for status in [307, 403, 404, 409, 412, 503] {
        let server = TestServer::spawn_with_headers("{}", status, "Location: /rustfs/admin/v3/heal/\r\n").await;
        let client = client(&server);
        assert!(
            matches!(client.create_heal_job_v5(None,None,&HealOpts::default(),true,Some(REQUEST)).await,Err(AdminClientError::HttpStatus{status:code,..}) if code==status)
        );
        assert_eq!(server.request_count(), 1);
        assert!(
            matches!(client.get_heal_job_v5(NAME,None,None).await,Err(AdminClientError::HttpStatus{status:code,..}) if code==status)
        );
        assert_eq!(server.request_count(), 2);
        assert!(
            matches!(client.cancel_heal_job_v5(NAME,ETAG,None).await,Err(AdminClientError::HttpStatus{status:code,..}) if code==status)
        );
        assert_eq!(server.request_count(), 3);
    }
}

proptest! {
    #[test]
    fn control_selectors_cannot_extend_a_job_route(suffix in ".{1,50}", size in 0..90usize) {
        let extended = format!("{NAME}{suffix}");
        prop_assert!(!job_name(&extended));
        let tag = format!("\"{}\"", "F".repeat(size));
        prop_assert_eq!(valid_digest_etag(&tag),size == 64);
        prop_assert!(!uuid_v4(&suffix) || suffix.len()==36);
    }
}

#[tokio::test]
async fn named_heal_methods_preserve_target_and_cancel_only_the_observed_generation() {
    let replies = [ACCEPTED, PAGE, ACCEPTED, r#"{"accepted":true,"state":"CANCELLED"}"#];
    let server = TestServer::sequence(replies.into_iter().map(|v| (v.to_owned(), 200, String::new())).collect()).await;
    let sdk = client(&server);
    let (bucket, prefix) = (Some("assets"), Some("目录/a + %2F/"));
    let created = sdk
        .heal_start(bucket, prefix, &HealOpts::default(), false)
        .await
        .expect("create");
    assert!(uuid_v4(server.recorded().query.strip_prefix("requestId=").expect("request ID")));
    let page = sdk
        .heal_status_since(bucket, prefix, &created.name, Some("a+/="))
        .await
        .expect("page");
    assert_eq!(page.next_page_token.as_deref(), Some("next_page"));
    assert_eq!(server.recorded().query, "pageSize=100&pageToken=a%2B%2F%3D");
    assert!(sdk.heal_stop(bucket, prefix, Some(NAME)).await.expect("cancel").accepted);
    let b: Value = serde_json::from_str(&server.recorded().body).expect("cancel body");
    assert_eq!(b["etag"], ETAG);
    assert!(sdk.heal_stop(bucket, prefix, None).await.is_err());
    assert_eq!(server.request_count(), 4);
}
