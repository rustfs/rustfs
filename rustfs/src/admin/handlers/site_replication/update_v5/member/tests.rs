// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;

fn state() -> SiteReplicationState {
    let mut state = SiteReplicationState {
        service_account_access_key: "internal".into(),
        name: "east".into(),
        ..Default::default()
    };
    for id in ["east", "west"] {
        state.peers.insert(
            id.into(),
            PeerInfo {
                deployment_id: id.into(),
                name: id.into(),
                endpoint: format!("https://{id}.example.org"),
                sync_state: SyncStatus::Enable,
                ..Default::default()
            },
        );
    }
    state
}

fn patch(view: &Value, id: &str, fields: Value) -> Patch {
    let name = format!("replicationSites/{id}");
    let mut body = json!({"etag":row(view,&name).unwrap()["etag"],"name":name});
    body.as_object_mut().unwrap().extend(fields.as_object().unwrap().clone());
    serde_json::from_value(body).unwrap()
}

#[test]
fn member_patch_rejects_unmasked_fields_aliases_and_invalid_options() {
    let state = state();
    let view = health_v5::topology(&state, &BTreeMap::new()).unwrap();
    let body = patch(&view, "east", json!({"displayName":"alpha","options":{"sync":"DISABLED"}}));
    body.validate("east", "options,displayName").unwrap();
    assert!(body.validate("west", "options,displayName").is_err());
    for bad in [
        "",
        "options",
        "displayName,options,",
        "options,displayName,displayName",
        "options,displayName,name",
    ] {
        assert!(body.validate("east", bad).is_err());
    }
    for origin in [
        "http://u:p@site.invalid",
        "https://x.example/sub",
        "https://x.example/?query",
        "ftp://host",
        "//host",
        "",
    ] {
        assert!(
            patch(&view, "west", json!({"s3Endpoint":origin}))
                .validate("west", "s3Endpoint")
                .is_err()
        );
    }
    for bad in [
        json!({}),
        json!({"sync":"unknown"}),
        json!({"bandwidthSet":true}),
        json!({"bandwidthSet":false,"bandwidthLimitPerBucket":"1"}),
        json!({"bandwidthSet":true,"bandwidthLimitPerBucket":"01"}),
    ] {
        assert!(
            patch(&view, "west", json!({"options":bad}))
                .prepare("west", &state, &BTreeMap::new())
                .is_err()
        );
    }
    for bad in [
        json!(null),
        json!({"skipTlsVerify":true}),
        json!({"sync":null}),
        json!([true]),
    ] {
        assert!(serde_json::from_value::<Patch>(json!({"etag":"x","name":"site","options":bad})).is_err());
    }
    for valid in ["https://east.example.org", "https://east.example.org:443"] {
        let changed = patch(&view, "west", json!({"s3Endpoint":valid}));
        changed.validate("west", "s3Endpoint").unwrap();
        assert!(changed.prepare("west", &state, &BTreeMap::new()).is_err());
    }
}

#[test]
fn member_update_preserves_other_sites_and_uses_the_same_generation_for_the_single_delivery_and_response() {
    let mut state = state();
    let bindings = BTreeMap::new();
    let view = health_v5::topology(&state, &bindings).unwrap();
    let body = patch(
        &view,
        "east",
        json!({"displayName":"alpha","options":{"sync":"DISABLED","bandwidthLimitPerBucket":"70000","bandwidthSet":true}}),
    );
    let incoming = body.prepare("east", &state, &bindings).unwrap();
    let (next, work) = stage(&mut state, incoming, "east".into(), &bindings).unwrap();
    let Work::Edit(task) = work else { panic!("unexpected endpoint refresh") };
    assert_eq!(task.peers[task.member.unwrap()].deployment_id, "east");
    assert_eq!(task.generation, state.edit_generation);
    assert_eq!(state.retry_queue.len(), 1);
    assert_eq!(state.retry_queue[0].edit_generation, Some(task.generation));
    assert_eq!(state.name, "alpha");
    assert!(state.is_named_in(["east"]), "a site that missed the rename still knows the old name");
    assert_eq!(state.peers["east"].default_bandwidth.limit, 70000);
    assert_eq!(state.peers["west"].default_bandwidth.limit, 0);
    assert_eq!(state.peers["west"].sync_state, SyncStatus::Enable);
    let limited = body.result(&next, false).unwrap();
    assert_eq!(limited["detailsStatus"]["state"], "PERMISSION_DENIED");
    assert!(limited.get("s3Endpoint").is_none());
    assert!(limited.get("options").is_none());
    assert_eq!(limited["state"], "DISABLED");
    let full = body.result(&next, true).unwrap();
    assert_eq!(full["displayName"], "alpha");
    assert_eq!(full["options"]["bandwidthLimitPerBucket"], "70000");
    assert!(!full.to_string().contains("west"));
    assert!(!limited.to_string().contains("west"));
    assert!(body.prepare("east", &state, &bindings).is_err());
    assert_eq!(next, health_v5::topology(&state, &bindings).unwrap());
}

#[test]
fn single_site_etag_changes_on_local_and_received_aba_but_ignores_health() {
    let mut state = state();
    let tag = |state: &SiteReplicationState| health_v5::topology(state, &BTreeMap::new()).unwrap()["sites"][0]["etag"].clone();
    let original = tag(&state);
    state.updated_at = Some(OffsetDateTime::now_utc());
    assert_eq!(tag(&state), original);
    next_peer_edit_generation(&mut state);
    let local = tag(&state);
    assert_ne!(local, original);
    state.applied_edit_generations.insert("west".into(), 777);
    assert_ne!(tag(&state), local);
}

#[test]
fn staged_origin_is_visible_for_confirmation_but_only_the_verified_pair_can_be_promoted() {
    let mut state = state();
    let id = Uuid::new_v4();
    let remote = id.to_string();
    let mut west = state.peers.remove("west").unwrap();
    west.deployment_id = remote.clone();
    state.peers.insert(remote.clone(), west);
    let binding: SiteAdminEndpoint = serde_json::from_value(json!({
        "deployment_id":id,"revision":2,"data_origin":"https://new.example.org","admin_origin":"https://control.example.org"
    }))
    .unwrap();
    let bindings = BTreeMap::from([(id, binding)]);
    assert!(health_v5::topology(&state, &bindings).is_err());
    let view = health_v5::registered_topology(&state, &bindings).unwrap();
    let item = row(&view, &format!("replicationSites/{id}")).unwrap();
    assert_eq!(item["options"]["pendingS3Endpoint"], "https://new.example.org");
    assert_eq!(item["s3Endpoint"], "https://west.example.org:443");
    for bad in [
        json!({"displayName":"new"}),
        json!({"s3Endpoint":"https://other.example.org"}),
        json!({"s3Endpoint":"https://new.example.org","adminEndpoint":"https://other.example.org"}),
    ] {
        assert!(patch(&view, &remote, bad).prepare(&remote, &state, &bindings).is_err());
    }
    let body = patch(
        &view,
        &remote,
        json!({"s3Endpoint":"https://new.example.org","adminEndpoint":"https://control.example.org"}),
    );
    let incoming = body.prepare(&remote, &state, &bindings).unwrap();
    let (expected, work) = stage(&mut state, incoming, "east".into(), &bindings).unwrap();
    assert!(matches!(work, Work::Refresh(_)));
    assert_eq!(state.peers[&remote].endpoint, "https://west.example.org");
    assert_eq!(state.pending_endpoint_refresh.as_ref().unwrap().peer.endpoint, "https://new.example.org");
    assert_eq!(body.result(&expected, true).unwrap()["s3Endpoint"], "https://new.example.org:443");
}

proptest! {
    #[test]
    fn malformed_site_member_updates_cannot_extend_the_mask_or_inject_fields(raw in ".{0,270}", bytes in proptest::collection::vec(any::<u8>(),0..300)){
        let state=state();
        let view=health_v5::topology(&state,&BTreeMap::new()).unwrap();
        let body=patch(&view,"east",json!({"displayName":"west-2"}));
        prop_assert_eq!(body.validate("east",&raw).is_ok(),raw=="displayName");
        if let Ok(patch)=serde_json::from_slice::<Patch>(&bytes){
            let _=patch.validate("east",&raw);
        }
    }
}
