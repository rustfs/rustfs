// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use rustfs_s3_types::s3_error;
use rustfs_site_replication::{SiteReplicationRepairFamilyStatus, SiteReplicationRepairSiteStatus};

fn prepare(value: Value) -> S3Result<SiteRepairSelection> {
    serde_json::from_value::<Request>(value)
        .map_err(|_| s3_error!(InvalidArgument))?
        .prepare(Uuid::from_u128(1), [1; 32])
}

#[test]
fn repair_scope_is_nonempty_strict_and_not_implicit_all() {
    let original = json!({"sites":["east"],"buckets":["photos"],"validateOnly":true});
    assert!(prepare(original.clone()).is_ok());
    for delta in [
        json!({"sites":[]}),
        json!({"sites":["east","replicationSites/east"]}),
        json!({"sites":["replicationSites/../west"]}),
        json!({"sites":[Uuid::from_u128(1)]}),
        json!({"buckets":null}),
        json!({"buckets":[]}),
        json!({"buckets":["photos","buckets/photos"]}),
        json!({"buckets":["photos/2026"]}),
        json!({"requestId":null}),
        json!({"requestId":Uuid::nil()}),
        json!({"validateOnly":"false"}),
        json!({"preflightToken":"extra"}),
    ] {
        let mut request = original.clone();
        request.as_object_mut().unwrap().extend(delta.as_object().unwrap().clone());
        assert!(prepare(request).is_err());
    }
    assert!(prepare(json!({"sites":["east"]})).is_err());
    assert!(serde_json::from_str::<Request>(r#"{"sites":["east"],"sites":["west"],"validateOnly":false}"#).is_err());
}

#[test]
fn repair_request_identity_binds_caller_deployment_and_canonical_selection() {
    let id = Uuid::new_v4();
    let a = prepare(json!({"sites":["east","west"],"buckets":["photos","notes"],"validateOnly":false,"requestId":id})).unwrap();
    let b=prepare(json!({"buckets":["buckets/notes","photos"],"sites":["west","replicationSites/east"],"validateOnly":false,"requestId":id})).unwrap();
    assert_eq!(a.binding, b.binding);
    let operation_id = a.binding.operation_id().to_string();
    let op = SiteReplicationRepairOperation {
        operation_id: operation_id.clone(),
        binding: Some(a.binding.clone()),
        status: "success".into(),
        ..Default::default()
    };
    let ledger = SiteReplicationRepairState {
        operations: [(operation_id.clone(), op)].into(),
    };
    let op = replay(&ledger, &b.binding).unwrap().unwrap();
    let now = OffsetDateTime::now_utc();
    assert!(belongs(&operation_id, op, a.binding.deployment, &[1; 32], now));
    assert!(!belongs(&operation_id, op, Uuid::new_v4(), &[1; 32], now));
    assert!(!belongs(&operation_id, op, a.binding.deployment, &[2; 32], now));
    assert!(!belongs("unrelated", op, a.binding.deployment, &[1; 32], now));
    let mut expired = op.clone();
    expired.completed_at = Some(now - TERMINAL_RETENTION);
    assert!(!belongs(&operation_id, &expired, a.binding.deployment, &[1; 32], now));
    for changed in [
        json!({"sites":["east","west"],"validateOnly":false,"requestId":id}),
        json!({"sites":["west"],"buckets":["photos","notes"],"validateOnly":false,"requestId":id}),
        json!({"sites":["east","west"],"buckets":["photos","notes"],"validateOnly":true,"requestId":id}),
    ] {
        let second = prepare(changed).unwrap();
        assert_eq!(second.binding.operation_id(), a.binding.operation_id());
        assert_eq!(replay(&ledger, &second.binding).unwrap_err().status_code(), Some(StatusCode::CONFLICT));
    }
}

#[test]
fn site_repair_reports_progress_without_private_checkpoint_fields() {
    let binding = prepare(json!({"sites":["east","west"],"validateOnly":false}))
        .unwrap()
        .binding;
    let mut op = SiteReplicationRepairOperation {
        operation_id: binding.operation_id().to_string(),
        binding: Some(binding),
        status: "partial".into(),
        plan_token: "private-plan".into(),
        preflight_token: "private-token".into(),
        ..Default::default()
    };
    for (site, succeeded) in [("east", 1), ("west", 0)] {
        let family = SiteReplicationRepairFamilyStatus {
            planned: 1,
            succeeded,
            failed: 1 - succeeded,
            errors: vec!["private-error".into()],
            ..Default::default()
        };
        op.sites.insert(
            site.into(),
            SiteReplicationRepairSiteStatus {
                deployment_id: site.into(),
                name: "private-label".into(),
                families: [("bucket".into(), family)].into(),
            },
        );
    }
    let result = render_operation(&op).unwrap();
    assert!(result.get("error").is_none());
    assert!(!result.to_string().contains("private"));
    assert_eq!(result["metadata"]["state"], "PARTIAL");
    assert_eq!(result["response"]["sites"][0]["state"], "SUCCEEDED");
    assert_eq!(result["response"]["sites"][1]["failed"], "1");
    assert_eq!(site_rows(&op, true).unwrap()[0]["state"], "VALIDATED");
    op.status = "failed".into();
    let failed = render_operation(&op).unwrap();
    assert!(failed.get("response").is_none());
    assert_eq!(failed["error"]["details"][1]["site"], "replicationSites/west");
    assert!(!failed.to_string().contains("private"));
}

proptest! {
    #[test]
    fn never_accept_empty_or_segmented_site_references(site in ".{0,260}"){
        let name=format!("replicationSites/{site}/child");
        let result=prepare(json!({"sites":[name],"validateOnly":false}));
        prop_assert!(result.is_err());
    }
}
