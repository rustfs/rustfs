// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::test_support::TestServer;
use proptest::prelude::*;

const NAME: &str = "operations/scanner-reset-00000000-0000-4000-8000-000000000001";
const REQUEST: &str = "00000000-0000-4000-8000-000000000002";
const ETAG: &str = r#""aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa""#;
const ACCEPTED: &str = r#"{
 "name":"operations/scanner-reset-00000000-0000-4000-8000-000000000001",
 "done":false,"metadata":{"target":"scanner","state":"RUNNING","resultsAvailable":false,"cancelable":false}
}"#;
const PREVIEW: &str = r#"{
 "name":"operations/scanner-preview-00000000-0000-4000-8000-000000000001","done":true,
 "metadata":{"target":"scanner","state":"SUCCEEDED","resultsAvailable":false,"cancelable":false,"validateOnly":true},
 "response":{"name":"usageRecoveryIntents/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff","state":"VALIDATED"}
}"#;

fn client(server: &TestServer) -> AdminClient {
    AdminClient::new(&format!("http://{}", server.addr), "test-access", "test-secret")
        .unwrap()
        .with_api_prefix("/proxy/rustfs/admin/")
        .with_session_token("test-session")
}

fn body(server: &TestServer, action: &str) -> Value {
    assert_eq!(server.request_count(), 1);
    let request = server.recorded();
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, format!("/proxy/rustfs/admin/v5/scanner:{action}"));
    assert!(request.query.is_empty());
    assert_eq!(request.header("content-type").as_deref(), Some("application/json"));
    assert_eq!(request.header("x-amz-security-token").as_deref(), Some("test-session"));
    assert_eq!(
        request.header("x-amz-content-sha256"),
        Some(rustfs_signer::request_signature_v4::payload_sha256(request.body.as_bytes()))
    );
    assert!(
        request
            .header("authorization")
            .is_some_and(|header| header.starts_with("AWS4-HMAC-SHA256 "))
    );
    serde_json::from_str(&request.body).unwrap()
}

#[tokio::test]
async fn cycle_and_usage_resets_sign_different_bodies_and_return_pending_operations() {
    let cycle = TestServer::spawn(ACCEPTED, 200).await;
    let job = client(&cycle)
        .reset_scanner_cycle_v5(ETAG, "refresh", Some(REQUEST))
        .await
        .unwrap();
    assert_eq!(job.name, NAME);
    assert!(job.outcome.is_none());
    assert_eq!(body(&cycle, "resetCycle"), json!({"etag":ETAG,"reason":"refresh","requestId":REQUEST}));
    let usage = TestServer::spawn(ACCEPTED, 200).await;
    let job = client(&usage)
        .reset_scanner_usage_v5(ETAG, "rebuild", false, None)
        .await
        .unwrap();
    assert_eq!(job.state, "RUNNING");
    assert!(job.outcome.is_none());
    assert_eq!(body(&usage, "resetUsage"), json!({"etag":ETAG,"reason":"rebuild","validateOnly":false}));
}

#[tokio::test]
async fn validation_never_exposes_a_pollable_job_or_a_committed_recovery_intent() {
    let server = TestServer::spawn(PREVIEW, 200).await;
    let api = client(&server);
    let reply = api
        .reset_scanner_usage_v5(ETAG, "preview", true, Some(REQUEST))
        .await
        .unwrap();
    assert!(matches!(reply.outcome, Some(ScannerResetOutcome::Validated)));
    assert!(api.get_scanner_reset_operation_v5(&reply.name).await.is_err());
    assert_eq!(
        body(&server, "resetUsage"),
        json!({"validateOnly":true,"requestId":REQUEST,"reason":"preview","etag":ETAG})
    );
    assert!(api.reset_scanner_usage_v5(ETAG, "rebuild", false, None).await.is_err());
    assert!(api.reset_scanner_cycle_v5(ETAG, "reset", None).await.is_err());
}

#[tokio::test]
async fn polling_is_read_only_and_checks_the_returned_name() {
    let server = TestServer::spawn(ACCEPTED, 200).await;
    let api = client(&server);
    assert_eq!(api.get_scanner_reset_operation_v5(NAME).await.unwrap().name, NAME);
    let request = server.recorded();
    assert_eq!(request.method, "GET");
    assert_eq!(request.path, format!("/proxy/rustfs/admin/v5/{NAME}"));
    assert!(request.query.is_empty() && request.body.is_empty());
    assert!(
        api.get_scanner_reset_operation_v5(&format!("operations/scanner-reset-{REQUEST}"))
            .await
            .is_err()
    );
    assert_eq!(server.request_count(), 2);
}

#[test]
fn outcomes_do_not_confuse_a_failed_reset_with_a_typed_response() {
    let mut v: Value = serde_json::from_str(ACCEPTED).unwrap();
    let check = |value: &Value, kind| serde_json::from_value::<Operation>(value.clone()).unwrap().checked(kind);
    v["done"] = json!(true);
    v["metadata"]["state"] = json!("SUCCEEDED");
    assert!(check(&v, Reset::Poll).is_err());
    v["response"] = json!({"name":"scanner","state":"DISABLED","etag":ETAG});
    assert!(matches!(check(&v,Reset::Cycle).unwrap().outcome,Some(ScannerResetOutcome::Cycle(scanner)) if scanner.etag==ETAG));
    assert!(check(&v, Reset::Usage).is_err());
    let id = "f".repeat(64);
    v["response"] = json!({"name":format!("usageRecoveryIntents/{id}"),"state":"COMPLETED"});
    assert!(
        matches!(check(&v,Reset::Usage).unwrap().outcome,Some(ScannerResetOutcome::Usage{intent_id,intent}) if intent_id==id && intent.state=="COMPLETED")
    );
    assert!(check(&v, Reset::Cycle).is_err());
    v["response"]["state"] = json!("VALIDATED");
    assert!(check(&v, Reset::Poll).is_err());
    v["metadata"]["state"] = json!("FAILED");
    v["error"] = json!({"code":14,"message":"Scanner reset could not be confirmed."});
    assert!(check(&v, Reset::Poll).is_err());
    v.as_object_mut().unwrap().remove("response");
    assert!(matches!(
        check(&v, Reset::Poll).unwrap().outcome,
        Some(ScannerResetOutcome::Failed { code: 14, .. })
    ));
    v["metadata"]["target"] = json!("another");
    assert!(check(&v, Reset::Poll).is_err());
}

#[tokio::test]
async fn malformed_inputs_do_not_make_requests_and_errors_never_retry() {
    let server = TestServer::spawn(ACCEPTED, 200).await;
    let api = client(&server);
    assert!(api.reset_scanner_usage_v5("bad", "work", false, None).await.is_err());
    assert!(api.reset_scanner_usage_v5(ETAG, "  ", true, None).await.is_err());
    assert!(api.reset_scanner_cycle_v5(ETAG, "work", Some("bad")).await.is_err());
    assert!(
        api.get_scanner_reset_operation_v5("operations/scanner-reset-../scanner")
            .await
            .is_err()
    );
    assert_eq!(server.request_count(), 0);
    for status in [307, 403, 404, 409, 503] {
        let server =
            TestServer::spawn_with_headers("{}", status, "Location: /rustfs/admin/v3/scanner/cycle-state/reset\r\n").await;
        let result = client(&server)
            .reset_scanner_usage_v5(ETAG, "verify", false, Some(REQUEST))
            .await;
        assert!(matches!(result,Err(AdminClientError::HttpStatus{status:s,..}) if s==status));
        assert_eq!(server.request_count(), 1);
    }
}

proptest! {
    #[test]
    fn reason_limit_counts_utf8_bytes(reason in ".*", count in 0..520usize){
        prop_assert_eq!(reset_input(ETAG,&reason,None).is_ok(), !reason.trim().is_empty() && reason.len()<=512 && !reason.chars().any(char::is_control));
        prop_assert_eq!(reset_input(ETAG,&"é".repeat(count),Some(REQUEST)).is_ok(),(1..=256).contains(&count));
    }
}

#[tokio::test]
async fn named_resets_read_the_scanner_once_and_submit_conditional_operations() {
    for usage in [true, false] {
        let scanner = json!({"name":"scanner","etag":ETAG,"state":"RUNNING"});
        let server = TestServer::sequence(vec![
            (scanner.to_string(), 200, String::new()),
            (ACCEPTED.into(), 202, String::new()),
        ])
        .await;
        let sdk = client(&server);
        let operation = if usage {
            sdk.scanner_usage_state_accept_full_rebuild_intent(REQUEST).await
        } else {
            sdk.scanner_cycle_state_reset_full_rescan().await
        }
        .expect("operation");
        assert_eq!(operation.name, NAME);
        assert_eq!(server.request_count(), 2);
        let sent = server.recorded();
        assert!(sent.path.ends_with(if usage {
            "/v5/scanner:resetUsage"
        } else {
            "/v5/scanner:resetCycle"
        }));
        let input: Value = serde_json::from_str(&sent.body).expect("signed request");
        assert_eq!(input["etag"], ETAG);
        if usage {
            assert_eq!(input["requestId"], REQUEST);
        }
    }
}
