// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::{PeerInfo, adopt_add_commit_state};
use super::*;
use proptest::prelude::*;
use rustfs_s3_types::s3_error;

fn input_site(name: &str) -> Value {
    json!({"displayName":name,"s3Endpoint":format!("https://{name}.invalid"),"adminEndpoint":format!("https://admin-{name}.invalid"),
        "credentials":{"accessKey":"private-access","secretKey":"private-value"}})
}

fn request(sites: Vec<Value>) -> Value {
    json!({"sites":sites,"etag":format!("\"{}\"","c".repeat(64)), "requestId":Uuid::new_v4()})
}

fn prepare(raw: Value) -> S3Result<(input::Request, [u8; 32])> {
    let mut req: input::Request = serde_json::from_value(raw).map_err(|_| s3_error!(InvalidArgument))?;
    let (_, digest) = req.prepare("test-signing-key")?;
    Ok((req, digest))
}

fn binding(name: &str, id: Uuid, revision: u64) -> SiteAdminEndpoint {
    serde_json::from_value(json!({"deployment_id":id,"revision":revision,
        "data_origin":format!("https://{name}.invalid:443"),"admin_origin":format!("https://admin-{name}.invalid:443")}))
    .unwrap()
}

fn receipt() -> SiteAdditionReceipt {
    SiteAdditionReceipt {
        deployment: Uuid::new_v4(),
        owner: [1; 32],
        request_id: Uuid::new_v4(),
        digest: [8; 32],
        process: *PROCESS,
        admitted_at: OffsetDateTime::now_utc(),
        completed_at: None,
        service_account_ready: false,
        joined: 0,
        synchronized: 0,
        remote_count: 1,
        topology_committed: false,
        succeeded: false,
        response: json!({"name":"siteReplication","enabled":false,"sites":[{"displayName":"private-site"}],"replicateIlmExpiry":true}),
    }
}

#[test]
fn add_rejects_positional_or_ambiguous_inputs_and_hashes_private_fields() {
    let east = input_site("east");
    let west = input_site("west");
    let (_, digest) = prepare(request(vec![east.clone(), west.clone()])).unwrap();
    assert_eq!(prepare(request(vec![west.clone(), east.clone()])).unwrap().1, digest);
    for field in ["accessKey", "secretKey", "dataCaCertPem"] {
        let mut changed = east.clone();
        changed["credentials"][field] = json!("changed");
        let other = prepare(request(vec![changed, west.clone()])).unwrap().1;
        assert_ne!(other, digest);
    }
    for bad in [
        json!([
            "east",
            "https://east.invalid",
            "https://admin-east.invalid",
            east["credentials"]
        ]),
        json!({"displayName":"east","s3Endpoint":"https://east.invalid","adminEndpoint":"https://admin-east.invalid","credentials":["a","b"]}),
    ] {
        assert!(prepare(request(vec![bad])).is_err());
    }
    for (field, value) in [
        ("skipTlsVerify", json!(true)),
        ("displayName", json!(" bad ")),
        ("adminEndpoint", east["s3Endpoint"].clone()),
        ("s3Endpoint", json!("https://user@site.invalid")),
        ("s3Endpoint", json!("https://east.invalid/path")),
        ("credentials", json!(null)),
    ] {
        let mut bad = east.clone();
        bad[field] = value;
        assert!(prepare(request(vec![bad])).is_err());
    }
    assert!(prepare(request(vec![east.clone(), east])).is_err());
    assert!(prepare(request(vec![])).is_err());
}

#[test]
fn add_only_extends_the_verified_topology_and_pins_both_origins() {
    let (local, east, west) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    let mut registrations = BTreeMap::from([
        (local, binding("home", local, 1)),
        (east, binding("east", east, 1)),
        (west, binding("west", west, 1)),
    ]);
    let mut state = SiteReplicationState::default();
    for (id, name) in [(local, "home"), (east, "east")] {
        state.peers.insert(
            id.to_string(),
            PeerInfo {
                name: name.to_owned(),
                endpoint: format!("https://{name}.invalid"),
                deployment_id: id.to_string(),
                ..Default::default()
            },
        );
    }
    let bind = |list, reg: &RegistrationTable| prepare(request(list)).unwrap().0.bind(local, &state, reg);
    let (pins, sites) = bind(vec![input_site("east"), input_site("west")], &registrations).unwrap();
    assert_eq!(sites.len(), 2);
    assert_eq!(pins.len(), 3);
    assert!(check_bindings(&pins, &registrations).is_ok());
    for incomplete in [vec![input_site("east")], vec![input_site("west")]] {
        assert!(bind(incomplete, &registrations).is_err());
    }
    for field in ["displayName", "adminEndpoint"] {
        let mut old = input_site("east");
        old[field] = if field == "displayName" {
            json!("other")
        } else {
            json!("https://other.invalid")
        };
        assert!(bind(vec![old, input_site("west")], &registrations).is_err());
    }
    registrations.insert(west, binding("west", west, 2));
    assert!(check_bindings(&pins, &registrations).is_err());
    registrations.remove(&local);
    assert!(bind(vec![input_site("east"), input_site("west")], &registrations).is_err());
}

#[test]
fn joining_stays_pending_after_topology_commit_until_finish() {
    let mut state = SiteReplicationState::default();
    let mut joining = receipt();
    joining.service_account_ready = true;
    joining.joined = joining.remote_count;
    joining.topology_committed = true;
    state.additions.insert("join".into(), joining.clone());
    assert!(has_running_addition(&state));

    joining.completed_at = Some(joining.admitted_at);
    state.additions.insert("join".into(), joining.clone());
    assert!(!has_running_addition(&state));

    joining.completed_at = None;
    joining.process = Uuid::new_v4();
    state.additions.insert("join".into(), joining);
    assert!(!has_running_addition(&state));
}

#[test]
fn add_receipt_survives_the_join_commit_without_inventing_acknowledgements() {
    let key = Uuid::new_v4().to_string();
    let mut r = receipt();
    assert_eq!(render(&r, true).unwrap()["metadata"]["state"], "RUNNING");
    r.process = Uuid::new_v4();
    let unknown = render(&r, true).unwrap();
    assert_eq!(unknown["metadata"]["state"], "UNKNOWN");
    assert_eq!(unknown["done"], false);
    r.completed_at = Some(r.admitted_at);
    let failed = render(&r, true).unwrap();
    assert!(failed.get("response").is_none());
    assert_eq!(failed["metadata"]["state"], "FAILED");
    r.service_account_ready = true;
    r.joined = 1;
    let mut state = SiteReplicationState::default();
    state.additions.insert(key.clone(), r.clone());
    adopt_add_commit_state(&mut state, SiteReplicationState::default(), &PeerInfo::default());
    let loaded = parse_site_replication_state(&serde_json::to_vec(&state).unwrap()).unwrap();
    assert!(find(&loaded, r.deployment, &[2; 32], r.request_id).is_none());
    assert!(find(&loaded, Uuid::new_v4(), &r.owner, r.request_id).is_none());
    let (_, saved) = find(&loaded, r.deployment, &r.owner, r.request_id).unwrap();
    assert!(check_receipt(saved, &r.digest).is_ok());
    assert!(check_receipt(saved, &[7; 32]).is_err());
    let partial = render(saved, false).unwrap();
    assert_eq!(partial["metadata"]["state"], "PARTIAL");
    assert_eq!(partial["response"]["addProgress"]["joinedCount"], 1);
    assert_eq!(partial["response"]["addProgress"]["synchronizedCount"], 0);
    assert_eq!(partial["response"]["addProgress"]["topologyCommitted"], false);
    assert_eq!(partial["response"]["sitesStatus"]["state"], "PERMISSION_DENIED");
    assert!(!partial.to_string().contains("private-site"));
    assert!(partial["response"].get("replicateIlmExpiry").is_none());
    r.succeeded = true;
    state.additions.insert(key.clone(), r.clone());
    assert!(parse_site_replication_state(&serde_json::to_vec(&state).unwrap()).is_err());
    r.synchronized = 1;
    r.topology_committed = true;
    state.additions.insert(key.clone(), r);
    let full = parse_site_replication_state(&serde_json::to_vec(&state).unwrap()).unwrap();
    assert_eq!(render(&full.additions[&key], true).unwrap()["metadata"]["state"], "SUCCEEDED");
}

proptest! {
    #[test]
    fn add_refuses_opaque_or_nested_endpoint_suffixes(suffix in "[a-z0-9]{1,30}", sep in prop::sample::select(vec!["/","?","#"])) {
        let mut site=input_site("east");
        site["adminEndpoint"]=json!(format!("https://east.invalid{sep}{suffix}"));
        prop_assert!(prepare(request(vec![site])).is_err());
    }
}

#[test]
fn join_checks_the_signed_destination_before_an_initial_or_deferred_write() {
    let here = Uuid::new_v4().to_string();
    let other = Uuid::new_v4().to_string();
    assert!(verify_join_destination("initial-sync=true", None).is_ok());
    for prefix in ["", "initial-sync=true&"] {
        let query = format!("{prefix}expectedDeploymentId={here}");
        assert!(verify_join_destination(&query, Some(&here)).is_ok());
        assert!(verify_join_destination(&query, Some(&other)).is_err());
        assert!(verify_join_destination(&query, None).is_err());
        assert!(verify_join_destination(&format!("{query}&expectedDeploymentId={here}"), Some(&here)).is_err());
    }
}
