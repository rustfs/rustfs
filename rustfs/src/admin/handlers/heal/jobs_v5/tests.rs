// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

#[tokio::test]
async fn heal_jobs_reject_wrong_verbs_before_admission_or_lookup() {
    use crate::admin::operation::test_support::TestRequest;
    for (method, handler) in [
        (http::Method::GET, &CreateHealJobV5Handler as &dyn Operation),
        (http::Method::POST, &GetHealJobV5Handler),
        (http::Method::GET, &CancelHealJobV5Handler),
    ] {
        let req = TestRequest::new(method, "/rustfs/admin/v5/healJobs").build();
        let result = handler.call(req, Params::new()).await;
        assert!(matches!(result,Err(error) if error.code() == &rustfs_s3_types::S3ErrorCode::MethodNotAllowed));
    }
}

fn input(src: &str) -> Option<HealInitParams> {
    serde_json::from_str::<Create>(src).ok()?.normalize().ok()
}

#[test]
fn heal_forms_preserve_root_bucket_and_literal_prefix_semantics() {
    for (src, path, recursive) in [
        (r#"{}"#, "", true),
        (r#"{"bucket":"bucket"}"#, "bucket", true),
        (r#"{"bucket":"bucket","prefix":"/a%2Fb"}"#, "bucket//a%2Fb", false),
        (
            r#"{"bucket":"bucket","prefix":"目录/","options":{"recursive":true}}"#,
            "bucket/目录/",
            true,
        ),
    ] {
        let hip = input(src).expect("accepted target");
        let request = build_heal_channel_request(&hip);
        assert_eq!(request.recursive, Some(recursive));
        assert_eq!(request.no_lock, Some(false));
        assert_eq!(encode_heal_control_path(&hip.bucket, &hip.obj_prefix), path);
    }
    let set = build_heal_channel_request(
        &input(r#"{"options":{"pool":0,"set":1,"scanMode":2,"dryRun":true},"forceStart":true}"#).expect("set"),
    );
    assert_eq!((set.pool_index, set.set_index), (Some(0), Some(1)));
    assert_eq!(set.scan_mode, Some(HealScanMode::Deep));
    assert_eq!(set.dry_run, Some(true));
    assert_eq!(set.remove_corrupted, Some(false));
    assert!(set.force_start);
}

#[test]
fn heal_selectors_cannot_silently_widen_the_requested_scope() {
    for raw in [
        r#"{"pool":null}"#,
        r#"{"set":null}"#,
        r#"{"pool":null,"set":null}"#,
        r#"{"pool":0,"set":null}"#,
        r#"{"pool":null,"set":0}"#,
        r#"{"pool":-1,"set":0}"#,
        r#"{"pool":0,"set":1.0}"#,
        r#"{"pool":"0","set":0}"#,
        r#"{"pool":0,"set":0,"p\u006fol":1}"#,
        r#"{"scanMode":"01"}"#,
        r#"{"scanMode":"+2"}"#,
        r#"{"scanMode":null}"#,
        r#"{"scanMode":1.0}"#,
    ] {
        assert!(input(&format!(r#"{{"options":{raw}}}"#)).is_none(), "accepted {raw}");
    }
    for (raw, expected) in [
        (json!(1), HealScanMode::Normal),
        (json!("1"), HealScanMode::Normal),
        (json!("normal"), HealScanMode::Normal),
        (json!("Normal"), HealScanMode::Normal),
        (json!(2), HealScanMode::Deep),
        (json!("2"), HealScanMode::Deep),
        (json!("deep"), HealScanMode::Deep),
        (json!("Deep"), HealScanMode::Deep),
    ] {
        let src = json!({"options":{"pool":0,"set":0,"scanMode":raw}});
        let options = input(&src.to_string()).expect("canonical selectors").hs;
        assert_eq!((options.pool, options.set, options.scan_mode), (Some(0), Some(0), expected));
    }
    for old in [r#"{"pool":null,"set":null}"#, r#"{"scanMode":"01"}"#] {
        assert!(serde_json::from_str::<HealOpts>(old).is_ok());
    }
}

#[test]
fn heal_jobs_reject_legacy_controls_bad_selectors_and_unknown_fields() {
    for src in [
        r#"{"prefix":"path"}"#,
        r#"{"bucket":""}"#,
        r#"{"bucket":null}"#,
        r#"{"bucket":"bucket","prefix":"../x"}"#,
        r#"{"options":null}"#,
        r#"{"options":[]}"#,
        r#"{"options":{"pool":0}}"#,
        r#"{"options":{"scanMode":0}}"#,
        r#"{"options":{"set":0}}"#,
        r#"{"options":{"nolock":true}}"#,
        r#"{"options":{"readRepair":true}}"#,
        r#"{"options":{"recursive":true,"recursive":false}}"#,
        r#"{"clientToken":"old"}"#,
        r#"{"forceStop":true}"#,
        r#"{"requestId":"in-body"}"#,
    ] {
        assert!(input(src).is_none(), "accepted {src}");
    }
    for query in [
        "pageToken=one&pageToken=two",
        "sinceSeq=1",
        "pageSize=3&pageSize=3",
        "requestId=1",
        "pageToken=%gg",
    ] {
        assert!(parse_query::<Page>(Some(query)).is_err());
    }
    assert!(parse_query::<CreateQuery>(Some("forceStart=true")).is_err());
    assert!(parse_query::<CreateQuery>(Some("requestId=a&requestId=b")).is_err());
    assert!(serde_json::from_str::<Cancel>(r#"{"etag":"etag","requestId":null}"#).is_err());
    assert!(serde_json::from_str::<Cancel>(r#"{"etag":"etag","forceStop":true}"#).is_err());
    assert!(serde_json::from_str::<Cancel>("{}").is_err());
}

#[test]
fn coordinator_cancellation_marker_is_not_a_new_legacy_field() {
    for (source, expected) in [
        (r#"{"summary":"stopped","cancelled":true}"#, State::Cancelled),
        (r#"{"summary":"stopped"}"#, State::Failed),
        (r#"{"summary":"finished"}"#, State::Succeeded),
        (
            r#"{"summary":"stopped","outcome":{"execution":{"state":"completed_with_errors"}}}"#,
            State::Partial,
        ),
    ] {
        let payload: HealTaskStatusPayload = serde_json::from_str(source).expect("internal report");
        assert_eq!(State::from_report(&payload).expect("projection"), expected);
        let v3 = super::super::encode_heal_task_status(payload, String::new(), HealOpts::default()).expect("v3 status");
        let wire: Value = serde_json::from_slice(&v3).expect("v3 JSON");
        assert!(wire.get("cancelled").is_none());
        assert_eq!(wire["summary"], if expected == State::Succeeded { "finished" } else { "stopped" });
    }
    let inconsistent = HealTaskStatusPayload {
        summary: "running".into(),
        cancelled: true,
        ..Default::default()
    };
    assert!(State::from_report(&inconsistent).is_err());
}

proptest! {
    #[test]
    fn heal_prefix_is_byte_bounded_and_never_decoded_twice(prefix in ".{0,1080}") {
        let request = Create { bucket:Some("bucket".into()), prefix:Some(prefix.clone()), ..Default::default() };
        if let Ok(valid) = request.normalize() {
            prop_assert!(!prefix.is_empty() && prefix.len() <= 1024 && !prefix.contains('\0'));
            prop_assert_eq!(valid.obj_prefix,prefix);
        }
    }

    #[test]
    fn heal_scan_mode_string_matches_the_contract(mode in ".{0,24}") {
        let body=json!({"options":{"scanMode":mode}}).to_string();
        prop_assert_eq!(input(&body).is_some(), matches!(mode.as_str(), "1"|"2"|"normal"|"Normal"|"deep"|"Deep"));
    }

    #[test]
    fn malformed_heal_controls_never_accept_a_legacy_client_token(raw in ".{0,224}") {
        let body=json!({"clientToken":raw,"options":{"recursive":true}}).to_string();
        prop_assert!(input(&body).is_none());
        if let Ok(Some(id)) = request_id(Some(&raw)) {
            prop_assert_eq!(id.get_version(),Some(uuid::Version::Random));
            prop_assert_eq!(id.to_string(),raw);
        }
    }
}

#[test]
fn stale_path_token_needs_exact_confirmation_before_reporting_a_missing_job() {
    use rustfs_s3_types::S3ErrorCode;
    let mut response = HealChannelResponse {
        request_id: Uuid::new_v4().to_string(),
        success: false,
        data: None,
        error: Some(INVALID_HEAL_CLIENT_TOKEN.into()),
    };
    assert!(token_mismatch(&response));
    for message in [INVALID_HEAL_CLIENT_TOKEN, "peer unavailable", "notFound", "AccessDenied"] {
        response.error = Some(message.into());
        assert_eq!(token_mismatch(&response), message == INVALID_HEAL_CLIENT_TOKEN);
        assert_eq!(
            status_payload(&response).expect_err("not confirmed").code(),
            &S3ErrorCode::ServiceUnavailable
        );
    }
    response.error = None;
    response.success = true;
    response.data = Some(br#"{"summary":"notFound"}"#.to_vec());
    assert!(!token_mismatch(&response));
    assert_eq!(status_payload(&response).expect_err("confirmed expired").code(), &S3ErrorCode::NoSuchKey);
}
