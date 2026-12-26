// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::{
    init_bucket_metadata_sys,
    test_support::{isolated_store_over_temp_disks, open_store_over_temp_disks},
};
use proptest::prelude::*;

fn request(sites: Vec<String>, duration: &str) -> Request {
    Request {
        sites,
        duration: duration.into(),
        request_id: None,
    }
}

#[test]
fn only_distinct_remote_deployments_and_bounded_durations_are_accepted() {
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let sites = vec![first.to_string(), format!("replicationSites/{second}")];
    let (id, measurement) = request(sites.clone(), "0.100s").validate().unwrap();
    let (retry, canonical) = request(vec![second.to_string(), first.to_string()], "0.100000000s")
        .validate()
        .unwrap();
    assert_ne!(id, retry);
    assert_eq!(measurement.digest(), canonical.digest());
    assert_eq!(measurement.nanos, MIN_NS);
    assert_eq!(duration_ns("5.000000000s"), Some(MAX_NS));
    for bad in [
        "0s",
        "-0.1s",
        "00.1s",
        "1.s",
        "0.099999999s",
        "1.0000000000s",
        "1e0s",
        "1 s",
        " 1s",
        "5.000000001s",
        "1h",
        "∞s",
    ] {
        assert!(duration_ns(bad).is_none(), "{bad}");
    }
    for invalid in [
        vec![],
        vec![String::from("west")],
        vec![Uuid::nil().to_string()],
        vec![first.to_string(), format!("replicationSites/{first}")],
        (0..=MAX_SITES).map(|_| Uuid::new_v4().to_string()).collect(),
    ] {
        assert!(request(invalid, "1s").validate().is_err());
    }
    let mut invalid = request(sites, "1s");
    invalid.request_id = Some(Uuid::nil().to_string());
    assert!(invalid.validate().is_err());
    for raw in [
        r#"{"sites":[],"duration":"1s","requestId":null}"#,
        r#"{"sites":[],"duration":"1s","unknown":true}"#,
        r#"{"sites":[],"sites":[],"duration":"1s"}"#,
        r#"{"sites":[],"duration":1}"#,
    ] {
        assert!(serde_json::from_str::<Request>(raw).is_err());
    }
    let mut state = SiteReplicationState::default();
    let local = Uuid::new_v4();
    for site in [local, first, second] {
        state.peers.insert(
            site.to_string(),
            PeerInfo {
                deployment_id: site.to_string(),
                ..Default::default()
            },
        );
    }
    assert_eq!(measurement.peers(&state, local).unwrap().len(), 2);
    assert!(measurement.peers(&state, first).is_err());
    state.peers.remove(&second.to_string());
    assert!(measurement.peers(&state, local).is_err());
    state.peers.get_mut(&first.to_string()).unwrap().deployment_id = second.to_string();
    assert!(measurement.peers(&state, local).is_err());
}

#[tokio::test]
async fn network_admission_has_one_winner_and_replays_the_exact_terminal_sample_after_reopen() {
    let (dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let id = Uuid::new_v4();
    let key = Key::new(store.id, [1; 32], id);
    let first = Record::new(key, [2; 32]);
    let second = Record::new(key, [3; 32]);
    let (a, b) = tokio::join!(first.admit(&store), second.admit(&store));
    assert_ne!(a.is_ok(), b.is_ok());
    let (digest, other) = if a.is_ok() { ([2; 32], [3; 32]) } else { ([3; 32], [2; 32]) };
    let (pending, tag) = key.read(&store).await.unwrap().unwrap();
    assert_eq!(pending.replay(digest).unwrap()["done"], false);
    assert!(pending.replay(other).is_err());
    assert!(Key::new(store.id, [0; 32], id).read(&store).await.unwrap().is_none());
    let (stale, old_tag) = key.read(&store).await.unwrap().unwrap();
    let peer = Uuid::new_v4();
    let result = pending
        .finish(
            &store,
            tag,
            Some(vec![Sample {
                site: peer,
                latency_ns: 1_500_123,
            }]),
        )
        .await
        .unwrap();
    assert_eq!(
        result["response"],
        json!({"samples":[{"site":format!("replicationSites/{peer}"),"latency":"0.001500123s"}]})
    );
    assert_eq!(result["metadata"]["state"], "SUCCEEDED");
    assert!(result.get("error").is_none());
    assert!(stale.finish(&store, old_tag, None).await.is_err());
    let reopened = open_store_over_temp_disks(&dirs).await;
    init_bucket_metadata_sys(reopened.clone(), Vec::new()).await;
    let (stored, _) = key.read(&reopened).await.unwrap().unwrap();
    assert_eq!(stored.replay(digest).unwrap(), result);
    assert!(stored.replay(other).is_err());
    assert_eq!(list_ids(reopened.clone(), &[1; 32], None, None).await.unwrap().0, vec![id]);
    assert!(list_ids(reopened.clone(), &[0; 32], None, None).await.unwrap().0.is_empty());
    let failed = Record::new(Key::new(store.id, [1; 32], Uuid::new_v4()), digest);
    let tag = failed.admit(&reopened).await.unwrap();
    let failure = failed.finish(&reopened, tag, None).await.unwrap();
    assert_eq!(failure["metadata"]["state"], "FAILED");
    assert_eq!(failure["error"]["code"], 14);
    assert!(failure.get("response").is_none());
}

proptest! {
    #[test]
    fn accepted_durations_are_bounded_and_peer_ids_have_one_canonical_form(raw in ".{0,96}") {
        if let Some(nanos)=duration_ns(&raw) {
            prop_assert!((MIN_NS..=MAX_NS).contains(&nanos));
            let canonical=format!("{}.{:09}s",nanos/1_000_000_000,nanos%1_000_000_000);
            prop_assert_eq!(duration_ns(&canonical),Some(nanos));
        }
        if let Ok(site)=site_id(&raw) {
            let expected=site.to_string();
            prop_assert_eq!(raw.strip_prefix("replicationSites/").unwrap_or(&raw),expected);
        }
    }
}
