// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use rustfs_kms::backup::ExternalDependencyMismatch;

#[test]
fn local_restore_requires_a_plan_and_explicit_confirmations() {
    let input = json!({
        "bundle":"backup.1", "observedGeneration":u64::MAX.to_string(), "planId":"b".repeat(64),
        "confirmBackupId":"backup.1", "confirmConflictPolicy":"restore-into-empty-target"
    });
    serde_json::from_value::<Apply>(input.clone()).unwrap().validate().unwrap();
    for key in ["bundle", "confirmBackupId", "confirmConflictPolicy", "planId"] {
        let mut missing = input.clone();
        missing.as_object_mut().unwrap().remove(key);
        assert!(serde_json::from_value::<Apply>(missing).is_err(), "{key}");
    }
    for (field, invalid) in [
        ("confirmBackupId", "../other"),
        ("confirmConflictPolicy", "fail"),
        ("planId", ""),
        ("upload", "uploads/other"),
    ] {
        let mut edited = input.clone();
        edited[field] = json!(invalid);
        assert!(!serde_json::from_value::<Apply>(edited).is_ok_and(|apply| apply.validate().is_ok()));
    }
    assert!(serde_json::from_value::<Preview>(json!({"bundle":"local","observedGeneration":null})).is_err());
    assert!(serde_json::from_value::<Abort>(json!({"confirmTargetKeyDir":"/target","force":true})).is_err());
    assert!(serde_json::from_str::<Abort>(r#"{"confirmTargetKeyDir":"a","confirmTargetKeyDir":"b"}"#).is_err());
    assert!(serde_json::from_value::<Create>(json!({"backupId":null})).is_err());
}

#[test]
fn local_recovery_views_omit_verifiers_and_backend_errors() {
    let view = views::preview(
        KmsRestoreDryRunResponse {
            report: RestoreDryRunReport {
                backup_id: "local".into(),
                target_deployment_identity: "target".into(),
                blockers: vec![],
                conflicts: vec![],
                external_mismatches: vec![ExternalDependencyMismatch {
                    dependency: "external root".into(),
                    expected: "first-private-value".into(),
                    observed: "second-private-value".into(),
                }],
            },
            config_comparison: None,
        },
        None,
    );
    assert!(view.get("planId").is_none());
    assert_eq!(view["report"]["externalMismatches"][0]["dependency"], "external root");
    assert!(!view.to_string().contains("private-value"));
    let status = views::status(KmsBackupStatusResponse {
        service_status: "Error(private-value)".into(),
        backend: None,
        responsibility: None,
        export_supported: false,
        deployment_identity: None,
        backup_root: None,
        backup_kek_configured: false,
        backup_kek_id: None,
        backup_kek_version: None,
        target_key_dir: None,
        unavailable_reason: Some("private-value".into()),
    });
    assert_eq!(status["serviceStatus"], "Error");
    assert!(!status.to_string().contains("private-value"));
}

#[tokio::test]
async fn local_writes_report_their_outcome_after_the_http_waiter_is_dropped() {
    for failed in [false, true] {
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, resume) = tokio::sync::oneshot::channel();
        let (record, audit) = tokio::sync::oneshot::channel();
        let write = async move {
            started.send(()).unwrap();
            resume.await.unwrap();
            if failed {
                Err(precondition())
            } else {
                owned_json_response(StatusCode::OK, &json!({"aborted":true}))
            }
        };
        let waiter = tokio::spawn(audited_write(write, move |class| record.send(class).unwrap()));
        ready.await.unwrap();
        waiter.abort();
        assert!(matches!(waiter.await, Err(error) if error.is_cancelled()));
        release.send(()).unwrap();
        assert_eq!(audit.await.unwrap(), failed.then_some("operation_failed"));
    }
}

proptest! {
    #[test]
    fn preview_admits_only_local_names_and_canonical_generations(
        name in prop_oneof!["[a-zA-Z0-9._-]{0,130}", "(?s).{0,140}"],
        generation in prop_oneof![any::<u64>().prop_map(|n| n.to_string()), "[0-9]{0,24}", "(?s).{0,24}"]
    ) {
        let body = json!({"bundle":name,"observedGeneration":generation});
        let input: Preview = serde_json::from_value(body).unwrap();
        let valid = !name.is_empty() && !name.starts_with('.') && name.len() <= 128
            && name.bytes().all(|c| c.is_ascii_alphanumeric() || b"-._".contains(&c))
            && generation.parse::<u64>().is_ok_and(|n| n.to_string() == generation);
        prop_assert_eq!(input.request().is_ok(),valid);
    }
}
