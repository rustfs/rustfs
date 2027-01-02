// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use rustfs_site_replication::{
    SITE_REPLICATION_REPAIR_BUCKET_METADATA_FAMILY, SiteReplicationRepairFamilyStatus, SiteReplicationRepairSiteStatus,
    prepare_site_replication_repair_retry, report_buckets_left_out,
};

const FIRST: &str = "008b651e-ebaf-4c32-8388-2ef4451e57b3";
const SECOND: &str = "98a90c19-e001-460f-8119-983fb0015627";

#[test]
fn only_one_exact_peer_selector_is_allowed() {
    assert_eq!(filter(None).unwrap(), None);
    for query in ["site=west", "site=replicationSites%2Fwest"] {
        assert_eq!(filter(Some(query)).unwrap().as_deref(), Some("west"));
    }
    for query in [
        "site=",
        "site=%2e%2e",
        "site=west%5Cfoo",
        "site=west&site=east",
        "site=replicationSites%2Fwest%2Fx",
        "site=%ff",
        "site=%",
        "local=true",
        "operation-id=x",
    ] {
        assert!(filter(Some(query)).is_err(), "{query}");
    }
    assert!(filter(Some(&format!("site={}", "a".repeat(256)))).is_err());
}

#[test]
fn metadata_is_an_opaque_topology_revision_not_an_inventory() {
    let mut state = SiteReplicationState::default();
    let remote = PeerInfo {
        deployment_id: "west".into(),
        name: "same".into(),
        endpoint: "https://private.invalid".into(),
        ca_cert_pem: "private-ca".into(),
        ..Default::default()
    };
    state.peers.insert("west".into(), remote.clone());
    state.peers.insert(
        "east".into(),
        PeerInfo {
            deployment_id: "east".into(),
            name: "same".into(),
            ..Default::default()
        },
    );
    assert!(selected(&state, "same").is_err());
    let mut info = build_sr_peer_state_info(&state, &remote);
    assert!(peer_metadata(selected(&state, "east").unwrap(), &info).is_err());
    let metadata = peer_metadata(&remote, &info).unwrap();
    assert_eq!(metadata.as_object().unwrap().len(), 3);
    assert_eq!(metadata["name"], "siteReplication/metadata");
    assert_eq!(metadata["revision"].as_str().unwrap().len(), 66);
    assert!(!metadata.to_string().contains("private"));
    info.buckets.insert("private-bucket".into(), Default::default());
    assert_eq!(metadata_document(&info).unwrap()["revision"], metadata["revision"]);
    info.state.peers.get_mut("west").unwrap().name = "renamed".into();
    assert_ne!(metadata_document(&info).unwrap()["revision"], metadata["revision"]);
}

fn repair(id: &str, status: &str) -> SiteReplicationRepairOperation {
    let mut op = SiteReplicationRepairOperation {
        operation_id: id.into(),
        preflight_token: "private-approval".into(),
        plan_token: "private-plan".into(),
        status: status.into(),
        updated_at: Some(OffsetDateTime::UNIX_EPOCH),
        ..Default::default()
    };
    for (site, succeeded, failed) in [("east", 2, 0), ("west", 1, 1)] {
        let family = SiteReplicationRepairFamilyStatus {
            planned: 2,
            succeeded,
            failed,
            errors: vec!["private-backend".into()],
            ..Default::default()
        };
        op.sites.insert(
            site.into(),
            SiteReplicationRepairSiteStatus {
                deployment_id: site.into(),
                name: "private-label".into(),
                families: [("buckets".into(), family)].into(),
            },
        );
    }
    op
}

#[test]
fn repair_selection_prefers_active_work_and_matches_exact_deployment() {
    let mut active = repair(FIRST, "running");
    active.sites.remove("west");
    let mut ledger = SiteReplicationRepairState {
        operations: [(SECOND.into(), repair(SECOND, "partial")), (FIRST.into(), active)].into(),
    };
    assert_eq!(latest(&ledger, None).unwrap().unwrap().operation_id, FIRST);
    assert_eq!(latest(&ledger, Some("west")).unwrap().unwrap().operation_id, SECOND);
    assert!(latest(&ledger, Some("private-label")).unwrap().is_none());
    ledger.operations.get_mut(FIRST).unwrap().status = "success".into();
    assert_eq!(latest(&ledger, None).unwrap().unwrap().operation_id, SECOND);
    ledger.operations.get_mut(SECOND).unwrap().operation_id = FIRST.into();
    assert!(latest(&ledger, None).is_err());
    assert!(valid_operation_id("00000000-0000-0000-0000-000000000001"));
    assert!(!valid_operation_id(&FIRST.to_uppercase()));
    assert!(!valid_operation_id("other"));
}

#[test]
fn repair_progress_is_scoped_and_omits_raw_task_errors_and_tokens() {
    let op = repair(FIRST, "partial");
    let all = repair_status(true, Some(&op), None).unwrap();
    let east = repair_status(true, Some(&op), Some("east")).unwrap();
    let west = repair_status(true, Some(&op), Some("west")).unwrap();
    assert_eq!(all["progress"]["total"], "4");
    assert_eq!(all["progress"]["completed"], "3");
    assert_eq!(east["progress"]["state"], "SUCCEEDED");
    assert!(east["progress"].get("lastError").is_none());
    assert_eq!(west["progress"]["state"], "PARTIAL");
    assert_eq!(west["progress"]["completed"], "1");
    assert_eq!(west["progress"]["total"], "2");
    assert_eq!(west["progress"]["lastError"]["reason"], "REPAIR_FAILED");
    let result = render_operation(&op).unwrap();
    assert_eq!(all["operation"], result["name"]);
    assert_eq!(result["done"], true);
    assert_eq!(result["metadata"]["state"], "PARTIAL");
    assert_eq!(result["response"]["completed"], "3");
    assert_eq!(result["response"]["failed"], "1");
    for doc in [all, east, west, result] {
        assert!(!doc.to_string().contains("private"));
    }
    assert_eq!(repair_status(true, None, None).unwrap()["progress"]["state"], "IDLE");
    let disabled = repair_status(false, Some(&op), None).unwrap();
    assert_eq!(disabled["progress"]["state"], "DISABLED");
    assert!(disabled.get("operation").is_none());
}

/// A bucket whose metadata cannot be read has no task, so it is in no plan. The other sites may have got all the rest.
#[test]
fn a_repair_that_left_buckets_out_is_partial_and_stays_readable() {
    let unreadable = std::collections::BTreeSet::from(["private-bucket".to_string()]);
    for family in ["buckets", SITE_REPLICATION_REPAIR_BUCKET_METADATA_FAMILY] {
        let mut op = repair(FIRST, "success");
        op.sites.remove("west");
        let site = op.sites.get_mut("east").unwrap();
        let delivered = site.families.remove("buckets").unwrap();
        site.families.insert(family.into(), delivered);
        report_buckets_left_out(&mut op, &unreadable);
        let stored = serde_json::to_vec(&op).unwrap();
        let mut op: SiteReplicationRepairOperation = serde_json::from_slice(&stored).unwrap();

        let result = render_operation(&op).unwrap();
        assert_eq!(result["metadata"]["state"], "PARTIAL", "{family}");
        assert_eq!(
            (&result["response"]["completed"], &result["response"]["failed"]),
            (&json!("2"), &json!("1"))
        );
        let row = &site_rows(&op, false).unwrap()[0];
        assert_eq!(
            (&row["state"], &row["planned"], &row["failed"]),
            (&json!("PARTIAL"), &json!("3"), &json!("1"))
        );
        for site in [None, Some("east")] {
            let status = repair_status(true, Some(&op), site).unwrap();
            assert_eq!(status["progress"]["state"], "PARTIAL");
            assert_eq!(status["progress"]["total"], "3");
            assert!(!status.to_string().contains("private"));
        }
        prepare_site_replication_repair_retry(&mut op);
        let retried = Totals::read(&op, None).unwrap();
        assert_eq!((retried.planned, retried.failed), (2, 0), "the next attempt counts them again");
    }
}

#[test]
fn unknown_or_inconsistent_repairs_never_report_success() {
    for (raw, expected) in [("running", "RUNNING"), ("future", "UNKNOWN"), ("success", "UNKNOWN")] {
        let result = render_operation(&repair(FIRST, raw)).unwrap();
        assert_eq!(result["metadata"]["state"], expected);
        assert_eq!(result["done"], false);
        assert!(result.get("response").is_none());
    }
    let failed = render_operation(&repair(FIRST, "failed")).unwrap();
    assert_eq!(failed["error"]["code"], 13);
    assert!(failed.get("response").is_none());
    let mut op = repair(FIRST, "success");
    op.sites.remove("west");
    assert_eq!(render_operation(&op).unwrap()["response"]["failed"], "0");
    op.sites.get_mut("east").unwrap().families.get_mut("buckets").unwrap().failed = usize::MAX;
    assert!(render_operation(&op).is_err());
    let mut op = repair(FIRST, "partial");
    op.sites.get_mut("east").unwrap().families.get_mut("buckets").unwrap().planned = usize::MAX;
    assert!(render_operation(&op).is_err());
    op.sites.get_mut("west").unwrap().deployment_id = "east".into();
    assert!(repair_status(true, Some(&op), Some("west")).is_err());
}

#[test]
fn removal_requires_the_compatible_contract_at_every_site() {
    let ok = br#"{"contractVersion":2,"durableCleanup":true,"allPeers":true,"extra":true}"#;
    assert_eq!(unsupported(StatusCode::OK, ok), None);
    assert_eq!(unsupported(StatusCode::NOT_FOUND, ok), Some("UNSUPPORTED"));
    assert_eq!(unsupported(StatusCode::FORBIDDEN, ok), Some("UNAVAILABLE"));
    for raw in [
        r#"{"contractVersion":2,"durableCleanup":true}"#,
        r#"{"contractVersion":2,"durableCleanup":true,"allPeers":false}"#,
        r#"{"contractVersion":2,"durableCleanup":true,"allPeers":true,"allPeers":false}"#,
        r#"{"contractVersion":1,"durableCleanup":true,"allPeers":true}"#,
        r#"{"contractVersion":2,"durableCleanup":false}"#,
        r#"{"contractVersion":2,"durableCleanup":"true"}"#,
        r#"{"contractVersion":2,"contractVersion":2,"durableCleanup":true}"#,
        "{}",
        "invalid",
    ] {
        assert!(unsupported(StatusCode::OK, raw.as_bytes()).is_some());
    }
    let all = capabilities([]);
    assert_eq!(all["supported"], true);
    assert!(all.get("blockers").is_none());
    let partial = capabilities(["UNAVAILABLE", "UNSUPPORTED", "UNAVAILABLE"]);
    assert_eq!(partial["supported"], false);
    assert_eq!(partial["blockers"].as_array().unwrap().len(), 2);
}

proptest! {
    #[test]
    fn malformed_peer_input_never_broadens_a_query(raw in ".{0,64}",tail in proptest::collection::vec(any::<u8>(),0..128)) {
        let query=format!("site=replicationSites%2Fwest%2F{raw}");
        prop_assert!(filter(Some(&query)).is_err());
        let mut body=b"{invalid".to_vec();
        body.extend(tail);
        prop_assert!(unsupported(StatusCode::OK,&body).is_some());
    }
}
