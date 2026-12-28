// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::PeerInfo;
use super::*;
use proptest::prelude::*;
use rustfs_site_replication::finish_site_removal;

fn fixture() -> (Uuid, SiteReplicationState, Value) {
    let local = Uuid::new_v4();
    let mut state = SiteReplicationState::default();
    for id in [local.to_string(), "west".into(), "east".into()] {
        state.peers.insert(
            id.clone(),
            PeerInfo {
                name: "same-display-name".into(),
                endpoint: format!("https://{id}.example.test"),
                deployment_id: id,
                ..Default::default()
            },
        );
    }
    let view = health_v5::topology(&state, &Default::default()).unwrap();
    (local, state, view)
}

fn preview(view: &Value) -> Request {
    Request {
        sites: vec!["replicationSites/west".into()],
        etag: view["etag"].as_str().unwrap().into(),
        validate_only: true,
        request_id: Some(Uuid::new_v4().to_string()),
        plan_id: None,
    }
}

#[test]
fn ordinary_removal_previews_are_owner_and_revision_bound_and_identify_deployments() {
    let (local, state, view) = fixture();
    let cmd = preview(&view).prepare(local, [1; 32]).unwrap();
    let plan = cmd.plan(&state, local, &view).unwrap();
    assert_eq!(plan.removed, BTreeSet::from(["west".into()]));
    assert!(plan.decommissioned.is_empty());
    let token = confirmation(&plan, "fixture", &cmd.owner, &cmd.etag).unwrap();
    assert_eq!(token.len(), 43);
    assert_ne!(token, confirmation(&plan, "fixture", &[2; 32], &cmd.etag).unwrap());
    assert_ne!(token, confirmation(&plan, "fixture", &cmd.owner, "different").unwrap());
    assert!(cmd.plan(&state, local, &json!({"etag":"new"})).is_err());
    let mut renamed = state.clone();
    renamed.peers.get_mut("west").unwrap().name = "renamed".into();
    let revised = health_v5::topology(&renamed, &Default::default()).unwrap();
    assert!(cmd.plan(&renamed, local, &revised).is_err());
    assert!(state.ordinary_removals.is_empty());
    assert!(state.pending_remove_v2.is_none());
}

#[test]
fn ordinary_removal_owns_only_its_original_plan_and_requires_all_cleanup_acks() {
    let (local, mut state, view) = fixture();
    let plan = preview(&view)
        .prepare(local, [1; 32])
        .unwrap()
        .plan(&state, local, &view)
        .unwrap();
    let token = confirmation(&plan, "fixture", &[1; 32], view["etag"].as_str().unwrap()).unwrap();
    let mut body = preview(&view);
    body.validate_only = false;
    body.plan_id = Some(token.clone());
    let mut cmd = body.prepare(local, [1; 32]).unwrap();
    assert!(cmd.bind(&mut state, plan.clone(), local, "mismatch").is_err());
    assert!(state.peers.contains_key("west"));
    let key = cmd.bind(&mut state, plan, local, &token).unwrap();
    let mut response = health_v5::topology(&state, &Default::default()).unwrap();
    response["removalProtocol"] = json!(PROTOCOL);
    state.ordinary_removals.get_mut(&key).unwrap().response = response;
    let op = render(&state, &key, &state.ordinary_removals[&key], true).unwrap();
    assert_eq!(op["metadata"]["state"], "RUNNING");
    assert!(op.get("response").is_none());
    let mut recovered: SiteReplicationState = serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
    assert!(find(&recovered, local, &[2; 32], cmd.id).is_none());
    assert!(find(&recovered, Uuid::new_v4(), &cmd.owner, cmd.id).is_none());
    let pending = recovered.pending_remove_v2.as_mut().unwrap();
    pending.local_cleanup_complete = true;
    pending.commit_decided = true;
    pending.committed_peers.insert("east".into());
    assert!(finish_site_removal(&mut recovered, &key).is_err());
    recovered
        .pending_remove_v2
        .as_mut()
        .unwrap()
        .committed_peers
        .insert("west".into());
    finish_site_removal(&mut recovered, &key).unwrap();
    let (saved, receipt) = cmd.existing(&recovered, local).unwrap().unwrap();
    let completed = render(&recovered, saved, receipt, false).unwrap();
    assert_eq!(completed["name"], op["name"]);
    assert_eq!(completed["metadata"]["state"], "SUCCEEDED");
    assert_eq!(completed["response"]["sitesStatus"]["state"], "PERMISSION_DENIED");
    assert!(completed["response"]["sites"].as_array().unwrap().is_empty());
    assert!(!completed.to_string().contains("same-display-name"));
    assert_eq!(
        render(&recovered, saved, receipt, true).unwrap()["response"]["sites"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    cmd.digest = [0; 32];
    assert_eq!(cmd.existing(&recovered, local).unwrap_err().status_code(), Some(StatusCode::CONFLICT));
}

#[test]
fn ordinary_removal_never_accepts_force_or_an_unconfirmed_site() {
    let (local, _, view) = fixture();
    let original = json!({"sites":["west"],"etag":view["etag"],"validateOnly":true});
    for delta in [
        json!({"sites":[]}),
        json!({"sites":[local]}),
        json!({"sites":["west","replicationSites/west"]}),
        json!({"sites":["west/other"]}),
        json!({"etag":""}),
        json!({"force":true}),
        json!({"validateOnly":false}),
        json!({"validateOnly":false,"planId":"bad"}),
        json!({"validateOnly":true,"planId":"a".repeat(43)}),
        json!({"requestId":null}),
        json!({"requestId":Uuid::nil()}),
        json!({"planId":null}),
    ] {
        let mut value = original.clone();
        value.as_object_mut().unwrap().extend(delta.as_object().unwrap().clone());
        if let Ok(request) = serde_json::from_value::<Request>(value) {
            assert!(request.prepare(local, [1; 32]).is_err());
        }
    }
    assert!(validate_participant(SITE_REPLICATOR_SERVICE_ACCOUNT, Some("west"), Some("west")).is_ok());
    assert!(validate_participant("operator", Some("west"), Some("west")).is_err());
    assert!(validate_participant(SITE_REPLICATOR_SERVICE_ACCOUNT, None, None).is_err());
    assert!(validate_participant(SITE_REPLICATOR_SERVICE_ACCOUNT, Some("west"), Some("east")).is_err());
}

proptest! {
    #[test]
    fn ordinary_removal_only_accepts_canonical_confirmation_format(plan in ".{0,55}"){
        let mut req=Request{
            sites:vec!["east".into()],etag:format!("\"{}\"", "a".repeat(64)),validate_only:false,
            plan_id:None,request_id:None,
        };
        let valid=plan.len()==43 && plan.bytes().all(|b|b.is_ascii_alphanumeric() || b==b'-' || b==b'_');
        req.plan_id=Some(plan);
        prop_assert_eq!(req.prepare(Uuid::from_u128(1),[0;32]).is_ok(),valid);
    }
}
