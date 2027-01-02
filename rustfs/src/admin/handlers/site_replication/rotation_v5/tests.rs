// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::{StateCommit, applied_join_response, finish_rotation, parse_peer_join_response, superseded_join_response};
use super::*;
use proptest::prelude::*;

fn request(sites: &[&str]) -> Request {
    Request {
        sites: sites.iter().map(ToString::to_string).collect(),
        etag: format!("\"{}\"", "a".repeat(64)),
        request_id: Some(Uuid::new_v4().to_string()),
    }
}

fn topology(local: Uuid) -> SiteReplicationState {
    let mut state = SiteReplicationState {
        service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.into(),
        service_account_parent: "private-parent".into(),
        ..Default::default()
    };
    for id in [local.to_string(), "east".into(), "west".into()] {
        state.peers.insert(
            id.clone(),
            PeerInfo {
                name: id.clone(),
                endpoint: format!("https://{id}.invalid"),
                deployment_id: id,
                ..Default::default()
            },
        );
    }
    state
}

fn pending() -> (SiteReplicationState, Rotation, String, PeerInfo) {
    let local = Uuid::new_v4();
    let mut state = topology(local);
    let here = state.peers[&local.to_string()].clone();
    let command = request(&["east", "west"]).prepare(local, [7; 32]).unwrap();
    let key = Uuid::new_v4().to_string();
    state.rotation_receipts.insert(key.clone(), command.receipt.clone());
    state.pending_rotation = Some(PendingRotation {
        id: key.clone(),
        new_secret_key: "private-new".into(),
        secret_candidates: vec!["private-old".into()],
        peers: state.peers.clone(),
        ..Default::default()
    });
    (state, command, key, here)
}

#[test]
fn rotation_requires_current_etag_and_each_remote_exactly_once() {
    let local = Uuid::new_v4();
    let mut state = topology(local);
    let command = request(&["replicationSites/east", "west"]).prepare(local, [7; 32]).unwrap();
    let tag = json!(command.etag);
    assert!(command.validate_topology(&state, &tag).is_ok());
    let also_local = request(&["west", &local.to_string(), "east"])
        .prepare(local, [7; 32])
        .unwrap();
    assert_eq!(command.receipt.digest, also_local.receipt.digest);
    assert!(command.validate_topology(&state, &json!("old")).is_err());
    assert!(
        request(&["east"])
            .prepare(local, [7; 32])
            .unwrap()
            .validate_topology(&state, &tag)
            .is_err()
    );
    assert!(
        request(&["east", "other"])
            .prepare(local, [7; 32])
            .unwrap()
            .validate_topology(&state, &tag)
            .is_err()
    );
    for item in [
        request(&[]),
        request(&[&local.to_string()]),
        request(&["east", "replicationSites/east"]),
        request(&["../secret"]),
        request(&["replicationSites/.."]),
    ] {
        assert!(item.prepare(local, [7; 32]).is_err());
    }
    state.pending_rotation = Some(PendingRotation::default());
    assert!(command.validate_topology(&state, &tag).is_err());
    state.pending_rotation = None;
    state.pending_remove = Some(Default::default());
    assert!(command.validate_topology(&state, &tag).is_err());
}

#[test]
fn only_matching_applied_acknowledgements_complete_the_admitted_rotation() {
    let (mut state, command, key, here) = pending();
    let peer = state.peers["east"].clone();
    assert!(confirmed(&applied_join_response(peer.clone(), String::new()), &peer));
    assert!(!confirmed(&superseded_join_response(peer.clone()), &peer));
    assert!(!confirmed(&applied_join_response(here.clone(), String::new()), &peer));
    assert!(!confirmed(&parse_peer_join_response(b"", peer.clone()).unwrap(), &peer));
    let running = command.replay(&state).unwrap().unwrap();
    assert_eq!(running["metadata"]["state"], "RUNNING");
    assert!(running.get("response").is_none());
    state
        .pending_rotation
        .as_mut()
        .unwrap()
        .acked_deployment_ids
        .insert("east".into());
    assert!(matches!(finish_rotation(&mut state, &key, &here), StateCommit::Unchanged(false)));
    assert!(state.rotation_receipts[&key].completed_at.is_none());
    state
        .pending_rotation
        .as_mut()
        .unwrap()
        .acked_deployment_ids
        .insert("west".into());
    assert!(matches!(finish_rotation(&mut state, "other", &here), StateCommit::Unchanged(false)));
    assert!(matches!(finish_rotation(&mut state, &key, &here), StateCommit::Changed(true)));
    assert!(state.pending_rotation.is_none());
    let finished = command.replay(&state).unwrap().unwrap();
    assert_eq!(finished["metadata"]["state"], "SUCCEEDED");
    assert_eq!(finished["response"]["state"], "ROTATED");
    assert_eq!(finished["done"], true);
    let loaded = parse_site_replication_state(&serde_json::to_vec(&state).unwrap()).unwrap();
    assert_eq!(command.replay(&loaded).unwrap().unwrap(), finished);
    for output in [
        running.to_string(),
        finished.to_string(),
        serde_json::to_string(&loaded.rotation_receipts).unwrap(),
    ] {
        for private in ["private-parent", "private-new", "private-old", "secret_key", "https://"] {
            assert!(!output.contains(private));
        }
    }
}

#[test]
fn rotation_receipt_checks_arguments_owner_and_deployment_and_never_infers_completion() {
    let (mut state, mut command, key, _) = pending();
    let receipt = &command.receipt;
    assert!(find(&state, Uuid::new_v4(), &receipt.owner, receipt.request_id).is_none());
    assert!(find(&state, receipt.deployment, &[6; 32], receipt.request_id).is_none());
    assert!(!expired(receipt, receipt.admitted_at + TERMINAL_RETENTION));
    state.pending_rotation = None;
    let unknown = command.replay(&state).unwrap().unwrap();
    assert_eq!(unknown["metadata"]["state"], "UNKNOWN");
    assert_eq!(unknown["done"], false);
    command.receipt.digest = [4; 32];
    assert!(command.replay(&state).is_err());
    let duplicate = state.rotation_receipts[&key].clone();
    state.rotation_receipts.insert(Uuid::new_v4().to_string(), duplicate);
    assert!(parse_site_replication_state(&serde_json::to_vec(&state).unwrap()).is_err());
}

#[test]
fn a_rotation_that_ends_with_a_removal_is_done_and_succeeds_only_for_the_sites_that_stay() {
    for (stays, status) in [(true, "SUCCEEDED"), (false, "FAILED")] {
        let (mut state, command, key, _) = pending();
        assert!(state.end_rotation_with_removal(stays).is_some());
        let loaded = parse_site_replication_state(&serde_json::to_vec(&state).unwrap()).unwrap();
        let operation = command.replay(&loaded).unwrap().unwrap();
        assert_eq!(operation["metadata"]["state"], status);
        assert_eq!(operation["done"], true);
        assert_eq!((operation.get("response").is_some(), operation.get("error").is_some()), (stays, !stays));
        assert!(expired(
            &loaded.rotation_receipts[&key],
            OffsetDateTime::now_utc() + TERMINAL_RETENTION + time::Duration::minutes(1)
        ));
    }
    let (mut state, _, key, _) = pending();
    state.rotation_receipts.get_mut(&key).unwrap().abandoned = true;
    assert!(parse_site_replication_state(&serde_json::to_vec(&state).unwrap()).is_err());
}

#[test]
fn older_site_state_has_no_rotation_receipts_and_preserves_the_legacy_pending_record() {
    let (mut state, _, key, here) = pending();
    state.rotation_receipts.clear();
    let legacy = serde_json::to_vec(&state).unwrap();
    assert!(!String::from_utf8_lossy(&legacy).contains("rotation_receipts"));
    let mut loaded = parse_site_replication_state(&legacy).unwrap();
    assert!(loaded.rotation_receipts.is_empty());
    let pending = loaded.pending_rotation.as_mut().unwrap();
    pending.acked_deployment_ids.extend(["east".to_owned(), "west".to_owned()]);
    assert!(matches!(finish_rotation(&mut loaded, &key, &here), StateCommit::Changed(true)));
    assert!(loaded.pending_rotation.is_none());
    assert!(loaded.rotation_receipts.is_empty());
}

proptest! {
    #[test]
    fn site_rotation_rejects_untrusted_ids_and_malformed_request_bodies(raw in ".{0,260}", bytes in proptest::collection::vec(any::<u8>(),0..512)){
        let local=Uuid::new_v4();
        if let Ok(command)=request(&[&raw]).prepare(local,[1;32]){
            let id=command.remote.first().unwrap();
            prop_assert_eq!(resource_id(id).ok(),Some(id.as_str()));
            prop_assert_eq!(id.as_str(),raw.strip_prefix("replicationSites/").unwrap_or(&raw));
        }
        if let Ok(body)=serde_json::from_slice::<Request>(&bytes){
            let _=body.prepare(local,[1;32]);
        }
    }
}
