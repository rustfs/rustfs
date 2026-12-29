// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use proptest::prelude::*;
use rustfs_s3_types::S3ErrorCode;

#[test]
fn profile_commands_reject_unsupported_kinds_ambiguous_fields_and_invalid_ids() {
    for body in [
        json!({"kind":"CPU","duration":"1s"}),
        json!({"kind":"threads","duration":"1s"}),
        json!({"kind":"THREADS","duration":1}),
        json!({"kind":"THREADS","duration":"1s","target":"peer"}),
        json!({"kind":"THREADS","duration":"1s","requestId":Uuid::new_v4()}),
    ] {
        assert!(
            serde_json::from_value::<Create>(body)
                .ok()
                .and_then(|input| input.duration().ok())
                .is_none()
        );
    }
    assert!(serde_json::from_str::<Create>(r#"{"kind":"THREADS","duration":"2s","duration":"1s"}"#).is_err());
    assert!(parse_query::<CreateQuery>(Some("requestId=x&requestId=y")).is_err());
    assert!(parse_query::<CreateQuery>(Some("kind=CPU")).is_err());
    let etag = revision(Uuid::new_v4(), "owner", Uuid::new_v4());
    assert!(valid_etag(&etag));
    assert!(serde_json::from_value::<Stop>(json!({"etag":etag,"requestId":Uuid::new_v4()})).is_ok());
    for invalid in [
        json!(null),
        json!(Uuid::nil()),
        json!("wrong"),
        json!("B953F371-9337-485B-88E7-55EA90BA3143"),
    ] {
        assert!(serde_json::from_value::<Stop>(json!({"etag":etag,"requestId":invalid})).is_err());
    }
}

proptest! {
    #[test]
    fn profile_duration_is_canonical_and_bounded(raw in prop_oneof![any::<String>(), "[+0-9.]{0,4}s", (0_u8..=31).prop_map(|n| format!("{n}s"))]) {
        let input = Create { kind: "THREADS".to_owned(), duration: raw.clone() };
        let expected = (1..=30).find(|n| raw == format!("{n}s")).map(StdDuration::from_secs);
        prop_assert_eq!(input.duration().ok(), expected);
    }
}

#[tokio::test]
async fn profile_commands_require_authenticated_posts() {
    for (path, handler) in [
        ("/rustfs/admin/v5/profiles", &CreateProfileV5Handler as &dyn Operation),
        (
            "/rustfs/admin/v5/profiles/b953f371-9337-485b-88e7-55ea90ba3143:stop",
            &StopProfileV5Handler,
        ),
    ] {
        for (method, expected) in [
            (Method::GET, S3ErrorCode::MethodNotAllowed),
            (Method::POST, S3ErrorCode::AccessDenied),
        ] {
            let denied = handler.call(TestRequest::new(method, path).build(), Params::new()).await;
            assert!(matches!(denied, Err(error) if error.code() == &expected));
        }
    }
}

#[cfg(target_has_atomic = "64")]
#[tokio::test(start_paused = true)]
async fn real_thread_capture_stops_early_or_at_deadline_and_fences_the_previous_generation() {
    let deployment = Uuid::new_v4();
    let owner = "a".repeat(64);
    let snapshot = || SESSION.lock().unwrap().clone().expect("live sample");
    let run = |seconds| {
        start(
            deployment,
            owner.clone(),
            RuntimeThreadSampler::reserve().unwrap(),
            StdDuration::from_secs(seconds),
        )
        .unwrap()
    };
    assert_eq!(status(deployment, &owner, true).unwrap()["state"], "IDLE");
    let first = run(30);
    assert!(matches!(RuntimeThreadSampler::reserve(), Err(ProfileError::Busy)));
    let current = snapshot();
    assert_eq!(first["state"], "RUNNING");
    assert_eq!(first["kind"], "THREADS");
    assert_eq!(status(deployment, &owner, true).unwrap()["profile"], current.reference());
    assert!(status(deployment, "other", true).unwrap().get("profile").is_none());
    assert_eq!(status(Uuid::new_v4(), &owner, true).unwrap()["state"], "IDLE");
    assert_eq!(status(deployment, &owner, false).unwrap()["state"], "NOT_SUPPORTED");
    assert!(!current.owned(deployment, "other", current.id));
    assert!(!current.owned(deployment, &owner, Uuid::new_v4()));
    let data = current.clone().finish().await.unwrap();
    assert_eq!(current.clone().finish().await.unwrap(), data);
    let value: Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(value["scope"], "TOKIO_RUNTIME");
    assert_eq!(value["workerCount"], tokio::runtime::Handle::current().metrics().num_workers());
    let samples = value["samples"].as_array().unwrap();
    assert_eq!(samples.len(), 2);
    for sample in samples {
        assert_eq!(sample["workers"].as_array().unwrap().len(), value["workerCount"]);
        assert!(sample["workers"][0]["parkCount"].is_u64());
        assert!(sample["workers"][0]["busyDurationMicros"].is_u64());
    }
    assert!(!value.to_string().contains(&owner));
    assert_eq!(current.state(), "STOPPED");
    let second = run(1);
    let mut replacement = snapshot();
    assert_ne!(first["etag"], second["etag"]);
    assert_ne!(first["name"], second["name"]);
    forget(current.id);
    assert_eq!(snapshot().id, replacement.id);
    tokio::time::advance(StdDuration::from_secs(1)).await;
    tokio::time::timeout(StdDuration::from_secs(1), replacement.result.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replacement.state(), "STOPPED");
    assert_eq!(status(deployment, &owner, true).unwrap()["profile"], replacement.reference());
    tokio::time::advance(LIFETIME.unsigned_abs()).await;
    assert!(
        tokio::time::timeout(StdDuration::from_secs(1), replacement.result.changed())
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(status(deployment, &owner, true).unwrap()["state"], "IDLE");
}
