// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use rustfs_madmin::{PeerInfo, SyncStatus};
pub use rustfs_replication::is_derived_deployment_id;
use rustfs_s3_types::{S3Result, s3_error};
use std::collections::{BTreeMap, BTreeSet};
use url::Url;
use uuid::Uuid;

pub(crate) fn has_http_scheme(endpoint: &str) -> bool {
    endpoint.get(..7).is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
        || endpoint
            .get(..8)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
}

fn trim_endpoint(endpoint: &str) -> &str {
    let mut trimmed = endpoint.trim();
    loop {
        let next = trimmed.trim_end_matches('/').trim_end();
        if next.len() == trimmed.len() {
            return trimmed;
        }
        trimmed = next;
    }
}

fn parse_endpoint_authority(lowered_trimmed: &str) -> Option<(String, String, Option<u16>)> {
    if lowered_trimmed.is_empty() || lowered_trimmed == "http:" || lowered_trimmed == "https:" {
        return None;
    }
    let candidate = if has_http_scheme(lowered_trimmed) {
        lowered_trimmed.to_string()
    } else if lowered_trimmed.starts_with('/') {
        return None;
    } else {
        format!("http://{lowered_trimmed}")
    };

    let url = Url::parse(&candidate).ok()?;
    let scheme = url.scheme().to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        return None;
    }
    let host = url.host_str().filter(|h| !h.is_empty())?.to_ascii_lowercase();
    let port = url.port_or_known_default();
    let canonical = match port {
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    };
    let reparsed = Url::parse(&canonical).ok()?;
    if reparsed.host_str().filter(|h| !h.is_empty())?.to_ascii_lowercase() != host || reparsed.port_or_known_default() != port {
        return None;
    }
    Some((scheme, host, port))
}

pub fn canonical_endpoint(endpoint: &str) -> String {
    let lowered = trim_endpoint(endpoint).to_ascii_lowercase();
    parse_endpoint_authority(&lowered)
        .map(|(scheme, host, port)| match port {
            Some(port) => format!("{scheme}://{host}:{port}"),
            None => format!("{scheme}://{host}"),
        })
        .unwrap_or(lowered)
}

pub fn site_identity_key(endpoint: &str) -> String {
    let lowered = trim_endpoint(endpoint).to_ascii_lowercase();
    parse_endpoint_authority(&lowered)
        .map(|(_, host, port)| match port {
            Some(port) => format!("{host}:{port}"),
            None => host,
        })
        .unwrap_or(lowered)
}

/// Fallback deployment ID for a peer that reported none. UUIDv5 over the
/// canonical endpoint: the ID is persisted in site-replication state and
/// broadcast to peers, so it must be identical across Rust toolchains
/// (`DefaultHasher` is not) and across spellings of the same endpoint.
pub fn deployment_id_for_endpoint(endpoint: &str) -> String {
    Uuid::new_v5(&Uuid::NAMESPACE_URL, canonical_endpoint(endpoint).as_bytes()).to_string()
}

pub fn same_identity_endpoint(left: &str, right: &str) -> bool {
    site_identity_key(left) == site_identity_key(right)
}

/// Keep the real deployment IDs in `known` when `incoming`, the snapshot of a
/// site that never learned them, still lists the same addresses under derived
/// ones. An ID that the snapshot lists itself is not assigned a second time:
/// that deployment moved, and its former address can belong to another one. The
/// entries keep their old keys: index them by ID afterwards.
pub fn keep_known_deployment_ids(known: &BTreeMap<String, PeerInfo>, incoming: &mut BTreeMap<String, PeerInfo>) {
    let listed: BTreeSet<String> = incoming.values().map(|peer| peer.deployment_id.clone()).collect();
    for peer in incoming.values_mut() {
        if (peer.deployment_id.is_empty() || is_derived_deployment_id(&peer.deployment_id))
            && let Some(real) = known.values().find(|known| {
                !is_derived_deployment_id(&known.deployment_id)
                    && !listed.contains(&known.deployment_id)
                    && same_identity_endpoint(&known.endpoint, &peer.endpoint)
            })
        {
            peer.deployment_id.clone_from(&real.deployment_id);
        }
    }
}

pub fn mark_unknown_peer_sync_enabled(peers: &mut BTreeMap<String, PeerInfo>) {
    for peer in peers.values_mut() {
        if peer.sync_state == SyncStatus::Unknown {
            peer.sync_state = SyncStatus::Enable;
        }
    }
}

pub fn is_https_endpoint(endpoint: &str) -> bool {
    canonical_endpoint(endpoint).starts_with("https://")
}

fn merge_identity_peer(existing: PeerInfo, incoming: PeerInfo) -> PeerInfo {
    let existing_https = is_https_endpoint(&existing.endpoint);
    let incoming_https = is_https_endpoint(&incoming.endpoint);
    let mut merged = if incoming_https && !existing_https {
        incoming.clone()
    } else {
        existing.clone()
    };
    let fallback = if merged.deployment_id == incoming.deployment_id {
        existing
    } else {
        incoming
    };

    if merged.deployment_id.is_empty() {
        merged.deployment_id = fallback.deployment_id;
    }
    if merged.name.is_empty() {
        merged.name = fallback.name;
    }
    if merged.api_version.is_none() {
        merged.api_version = fallback.api_version;
    }
    merged.replicate_ilm_expiry |= fallback.replicate_ilm_expiry;
    merged
}

/// Index persisted peers by deployment ID, deriving missing IDs from data
/// endpoints. A TLS upgrade can replace an alias but never a real identity.
///
/// # Errors
/// A missing data endpoint or conflicting deployment bindings must be resolved
/// before rewriting state. Existing IDs can own rules, retries and edit fences.
pub fn normalize_persisted_peers(peers: BTreeMap<String, PeerInfo>) -> S3Result<BTreeMap<String, PeerInfo>> {
    let mut endpoints_by_id = BTreeMap::new();
    let mut peers_by_endpoint = BTreeMap::<String, (PeerInfo, Option<String>)>::new();
    for mut peer in peers.into_values() {
        let endpoint = site_identity_key(&peer.endpoint);
        if endpoint.is_empty() {
            return Err(s3_error!(InternalError, "missing persisted site data endpoint"));
        }
        let fallback = deployment_id_for_endpoint(&peer.endpoint);
        if peer.deployment_id.is_empty() {
            peer.deployment_id.clone_from(&fallback);
        }
        // Remember whether the original record supplied a real ID before a
        // TLS alias changes the endpoint used to recognize placeholders.
        let mut real_id = (peer.deployment_id != fallback).then(|| peer.deployment_id.clone());
        if let Some(previous) = endpoints_by_id.insert(peer.deployment_id.clone(), endpoint.clone())
            && previous != endpoint
        {
            return Err(s3_error!(InternalError, "persisted site deployment ID has conflicting data endpoints"));
        }
        if let Some((existing, previous)) = peers_by_endpoint.remove(&endpoint) {
            if let (Some(left), Some(right)) = (&previous, &real_id)
                && left != right
            {
                return Err(s3_error!(InternalError, "persisted site data endpoint has conflicting deployment IDs"));
            }
            real_id = previous.or(real_id);
            peer = merge_identity_peer(existing, peer);
        }
        peers_by_endpoint.insert(endpoint, (peer, real_id));
    }
    Ok(peers_by_endpoint
        .into_values()
        .map(|(mut peer, real_id)| {
            if let Some(id) = real_id {
                peer.deployment_id = id;
            }
            (peer.deployment_id.clone(), crate::normalize_peer_info(peer))
        })
        .collect())
}

pub fn normalize_peer_map_by_identity_with<F>(peers: BTreeMap<String, PeerInfo>, mut normalize: F) -> BTreeMap<String, PeerInfo>
where
    F: FnMut(PeerInfo) -> PeerInfo,
{
    let mut peers_by_identity = BTreeMap::<String, PeerInfo>::new();
    for (_, peer) in peers {
        let normalized_peer = normalize(peer);
        let identity = site_identity_key(&normalized_peer.endpoint);
        if let Some(existing) = peers_by_identity.remove(&identity) {
            peers_by_identity.insert(identity, normalize(merge_identity_peer(existing, normalized_peer)));
        } else {
            peers_by_identity.insert(identity, normalized_peer);
        }
    }

    let mut normalized = BTreeMap::<String, PeerInfo>::new();
    for (_, mut peer) in peers_by_identity {
        if peer.deployment_id.is_empty() {
            peer.deployment_id = deployment_id_for_endpoint(&peer.endpoint);
        }

        let mut deployment_id = peer.deployment_id.clone();
        if let Some(existing) = normalized.get(&deployment_id)
            && site_identity_key(&existing.endpoint) != site_identity_key(&peer.endpoint)
        {
            deployment_id = format!("{deployment_id}-{}", deployment_id_for_endpoint(&peer.endpoint));
            peer.deployment_id = deployment_id.clone();
        }

        if let Some(existing) = normalized.get(&deployment_id).cloned() {
            normalized.insert(deployment_id, normalize(merge_identity_peer(existing, peer)));
        } else {
            normalized.insert(deployment_id, peer);
        }
    }

    normalized
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ConfigObjectWriteTx, SITE_REPLICATION_STATE_PATH, SiteReplicationRetryEvent, SiteReplicationState,
        parse_site_replication_state, persist_site_replication_state_no_lock,
    };
    use async_trait::async_trait;
    use rustfs_madmin::{BucketBandwidth, SyncStatus};
    use rustfs_s3_types::S3ErrorCode;
    use tokio::sync::Mutex;

    // A bucket target stored before endpoints were normalized may carry its
    // scheme; prefixing another one produced `https://https://...`.
    #[test]
    fn bucket_target_endpoint_honours_a_stored_scheme_prefix() {
        use crate::hooks::{bucket_target_endpoint_parts, bucket_target_matches_peer_parts};

        assert_eq!(
            bucket_target_endpoint_parts(true, "peer.example.com:9000"),
            "https://peer.example.com:9000"
        );
        assert_eq!(
            bucket_target_endpoint_parts(false, "https://peer.example.com:9000/"),
            "https://peer.example.com:9000"
        );
        assert_eq!(
            bucket_target_endpoint_parts(true, "HTTP://peer.example.com"),
            "http://peer.example.com:80"
        );
        let site = peer("site-b", "https://peer.example.com:9000");
        assert!(bucket_target_matches_peer_parts("", true, "https://peer.example.com:9000", &site));
        assert!(bucket_target_matches_peer_parts("", true, "peer.example.com:9000", &site));
    }

    fn peer(name: &str, endpoint: &str) -> PeerInfo {
        PeerInfo {
            name: name.to_string(),
            endpoint: endpoint.to_string(),
            deployment_id: name.to_string(),
            sync_state: SyncStatus::Unknown,
            default_bandwidth: BucketBandwidth::default(),
            replicate_ilm_expiry: false,
            object_naming_mode: String::new(),
            skip_tls_verify: false,
            ca_cert_pem: String::new(),
            api_version: None,
        }
    }

    /// B8 red-light: the fallback deployment ID must be a toolchain-stable
    /// UUIDv5 over the canonical endpoint — `DefaultHasher` output is not
    /// guaranteed stable across Rust releases, yet the ID is persisted in
    /// site-replication state and broadcast to peers.
    #[test]
    fn deployment_id_for_endpoint_is_stable_uuid_v5_over_canonical_endpoint() {
        let endpoint = "https://node-a.example.com:9000";
        let id = deployment_id_for_endpoint(endpoint);
        let parsed = uuid::Uuid::parse_str(&id).expect("fallback deployment ID must be a UUID");
        assert_eq!(parsed.get_version_num(), 5, "fallback deployment ID must be UUIDv5");
        // Deterministic for the same endpoint and for spelling variants that
        // share a canonical form; distinct endpoints stay distinct.
        assert_eq!(id, deployment_id_for_endpoint(endpoint));
        assert_eq!(id, deployment_id_for_endpoint(" HTTPS://Node-A.Example.Com:9000/ "));
        assert_ne!(id, deployment_id_for_endpoint("https://node-b.example.com:9000"));
    }

    #[test]
    fn canonical_endpoint_accepts_case_insensitive_scheme() {
        assert_eq!(
            canonical_endpoint(" HTTPS://Node-A.Example.Com:9000/ "),
            "https://node-a.example.com:9000"
        );
    }

    #[test]
    fn site_identity_key_accepts_case_insensitive_scheme() {
        assert_eq!(site_identity_key("HTTPS://Node-A.Example.Com:9000/"), "node-a.example.com:9000");
        assert!(same_identity_endpoint(
            "HTTPS://Node-A.Example.Com:9000/",
            "http://node-a.example.com:9000"
        ));
    }

    #[test]
    fn normalize_peer_map_deduplicates_case_insensitive_scheme() {
        let peers = BTreeMap::from([
            ("remote-http".to_string(), peer("remote-http", "http://node-a.example.com:9000")),
            ("remote-https".to_string(), peer("remote-https", "HTTPS://Node-A.Example.Com:9000/")),
        ]);

        let normalized = normalize_peer_map_by_identity_with(peers, |peer| peer);

        assert_eq!(normalized.len(), 1);
        let peer = normalized.values().next().expect("normalized peer should exist");
        assert_eq!(peer.endpoint, "HTTPS://Node-A.Example.Com:9000/");
        assert_eq!(peer.deployment_id, "remote-https");
    }

    #[test]
    fn normalize_peer_map_backfills_metadata_when_https_peer_wins() {
        let peers = BTreeMap::from([
            (
                "remote-http".to_string(),
                PeerInfo {
                    api_version: Some("v1".to_string()),
                    replicate_ilm_expiry: true,
                    skip_tls_verify: true,
                    ca_cert_pem: "fallback-ca".to_string(),
                    ..peer("remote-http", "http://node-a.example.com:9000")
                },
            ),
            (
                "remote-https".to_string(),
                PeerInfo {
                    name: String::new(),
                    deployment_id: String::new(),
                    ..peer("remote-https", "https://node-a.example.com:9000")
                },
            ),
        ]);

        let normalized = normalize_peer_map_by_identity_with(peers, |peer| peer);

        assert_eq!(normalized.len(), 1);
        let peer = normalized.values().next().expect("normalized peer should exist");
        assert_eq!(peer.endpoint, "https://node-a.example.com:9000");
        assert_eq!(peer.name, "remote-http");
        assert_eq!(peer.deployment_id, "remote-http");
        assert_eq!(peer.api_version.as_deref(), Some("v1"));
        assert!(peer.replicate_ilm_expiry);
        assert!(!peer.skip_tls_verify);
        assert_eq!(peer.ca_cert_pem, "");
    }

    #[test]
    fn normalize_peer_map_generates_missing_deployment_id() {
        let endpoint = "https://node-a.example.com:9000";
        let peers = BTreeMap::from([(
            "remote".to_string(),
            PeerInfo {
                deployment_id: String::new(),
                ..peer("remote", endpoint)
            },
        )]);

        let normalized = normalize_peer_map_by_identity_with(peers, |peer| peer);

        let expected_deployment_id = deployment_id_for_endpoint(endpoint);
        assert!(normalized.contains_key(&expected_deployment_id));
        assert_eq!(normalized[&expected_deployment_id].deployment_id, expected_deployment_id);
    }

    #[test]
    fn normalize_peer_map_suffixes_colliding_deployment_id_for_distinct_identity() {
        let first = peer("shared", "https://node-a.example.com:9000");
        let second_endpoint = "https://node-b.example.com:9000";
        let second = PeerInfo {
            deployment_id: "shared".to_string(),
            ..peer("remote-b", second_endpoint)
        };
        let peers = BTreeMap::from([("first".to_string(), first), ("second".to_string(), second)]);

        let normalized = normalize_peer_map_by_identity_with(peers, |peer| peer);

        let expected_second_id = format!("shared-{}", deployment_id_for_endpoint(second_endpoint));
        assert_eq!(normalized.len(), 2);
        assert!(normalized.contains_key("shared"));
        assert!(normalized.contains_key(&expected_second_id));
        assert_eq!(normalized[&expected_second_id].deployment_id, expected_second_id);
    }

    #[derive(Default)]
    struct StateTx(Mutex<Option<Vec<u8>>>, Option<Vec<u8>>);

    #[async_trait]
    impl crate::ConfigObjectReadTx for StateTx {
        async fn read_no_lock(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
            ConfigObjectWriteTx::read_no_lock(self, path).await
        }
    }

    #[async_trait]
    impl ConfigObjectWriteTx for StateTx {
        async fn read_no_lock(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
            if path == crate::admin_endpoint::ENDPOINTS_PATH {
                return Ok(self.1.clone());
            }
            assert_eq!(path, SITE_REPLICATION_STATE_PATH);
            Ok(self.0.lock().await.clone())
        }

        async fn save_no_lock(&self, path: &str, data: Vec<u8>) -> Result<(), String> {
            assert_eq!(path, SITE_REPLICATION_STATE_PATH);
            *self.0.lock().await = Some(data);
            Ok(())
        }

        async fn delete_no_lock(&self, path: &str) -> Result<(), String> {
            assert_eq!(path, SITE_REPLICATION_STATE_PATH);
            *self.0.lock().await = None;
            Ok(())
        }
    }

    fn conflicting_states() -> [SiteReplicationState; 4] {
        let first = "http://one.example:9000";
        let second = "https://two.example:9000";
        [
            (peer("shared", first), peer("shared", second)),
            (peer("one", first), peer("two", "HTTPS://ONE.example:9000/")),
            (peer("", first), peer(&deployment_id_for_endpoint(first), second)),
            (peer("one", first), peer("", "")),
        ]
        .map(|(a, b)| SiteReplicationState {
            peers: BTreeMap::from([("a".into(), a), ("b".into(), b)]),
            ..Default::default()
        })
    }

    #[test]
    fn persisted_identity_conflicts_stop_loading_instead_of_merging_or_renaming_peers() {
        for state in conflicting_states() {
            let bytes = serde_json::to_vec(&state).expect("serialize conflicting peers");
            let error = parse_site_replication_state(&bytes).expect_err("ambiguous peer identity must block the load");
            assert_eq!(error.code(), &S3ErrorCode::InternalError);
        }
    }

    #[tokio::test]
    async fn persisted_identity_conflicts_neither_overwrite_nor_clear_the_previous_state() {
        let original = serde_json::to_vec(&SiteReplicationState::default()).expect("serialize original");
        let tx = StateTx(Mutex::new(Some(original.clone())), None);
        for state in conflicting_states() {
            let error = persist_site_replication_state_no_lock(&tx, state)
                .await
                .expect_err("ambiguous peer identity must block the commit");
            assert_eq!(error.code(), &S3ErrorCode::InternalError);
            assert_eq!(tx.0.lock().await.as_ref(), Some(&original));
        }
    }

    const OWNER: &str = "f6866ffd-1b86-4f2c-ad40-353ea4fb08ec";

    fn registered_state(peers: BTreeMap<String, PeerInfo>) -> (StateTx, SiteReplicationState) {
        let state = SiteReplicationState {
            peers,
            retry_queue: vec![SiteReplicationRetryEvent {
                peer_endpoint: "http://data.example:9000".into(),
                retry_count: 3,
                edit_generation: Some(51),
                ..Default::default()
            }],
            applied_edit_generations: BTreeMap::from([(OWNER.into(), 50)]),
            edit_generation: 51,
            ..Default::default()
        };
        let registry = serde_json::to_vec(&serde_json::json!({
            (OWNER): {
                "deployment_id": OWNER, "revision": 1,
                "data_origin": "http://data.example:9000",
                "admin_origin": "https://admin.example:9001"
            }
        }))
        .expect("management registration");
        let bytes = serde_json::to_vec(&state).expect("state");
        (StateTx(Mutex::new(Some(bytes)), Some(registry)), state)
    }

    #[tokio::test]
    async fn registered_identity_rejects_missing_or_wrong_ids_on_load_and_before_mutation() {
        for id in ["", "a19d8262-7a0d-48df-858d-5606221fb8a3"] {
            let (tx, state) = registered_state(BTreeMap::from([
                ("legacy".into(), peer(id, "HTTPS://DATA.example:9000/")),
                ("local".into(), peer("local", "http://local.example:9000")),
            ]));
            if id.is_empty() {
                let mut legacy = serde_json::to_value(&state).expect("legacy state");
                legacy["peers"]["legacy"]
                    .as_object_mut()
                    .expect("peer")
                    .remove("deploymentID");
                *tx.0.lock().await = Some(serde_json::to_vec(&legacy).expect("missing deployment ID"));
            }
            let bytes = tx.0.lock().await.clone();
            assert!(crate::state::load_site_replication_state_no_lock(&tx).await.is_err());
            assert!(crate::state::load_site_replication_state_no_lock_write(&tx).await.is_err());
            assert_eq!(*tx.0.lock().await, bytes);
        }
    }

    #[tokio::test]
    async fn registered_identity_distinguishes_an_unreadable_registry_from_no_registration() {
        let (mut tx, state) = registered_state(BTreeMap::from([("legacy".into(), peer("", "http://data.example:9000"))]));
        let bytes = tx.0.lock().await.clone();
        tx.1 = Some(b"{".to_vec());
        assert!(crate::state::load_site_replication_state_no_lock(&tx).await.is_err());
        assert!(persist_site_replication_state_no_lock(&tx, state).await.is_err());
        assert_eq!(*tx.0.lock().await, bytes);
        tx.1 = None;
        let legacy = crate::state::load_site_replication_state_no_lock(&tx)
            .await
            .expect("legacy peer");
        assert!(
            legacy
                .peers
                .contains_key(&deployment_id_for_endpoint("http://data.example:9000"))
        );
    }

    #[tokio::test]
    async fn registered_identity_rejects_reassignment_before_overwrite_or_delete() {
        let (tx, mut state) = registered_state(BTreeMap::from([
            ("legacy".into(), peer(OWNER, "http://data.example:9000")),
            ("local".into(), peer("local", "http://local.example:9000")),
        ]));
        let bytes = tx.0.lock().await.clone();
        state.peers.get_mut("legacy").expect("registered peer").deployment_id.clear();
        assert!(persist_site_replication_state_no_lock(&tx, state.clone()).await.is_err());
        state.peers.remove("local");
        assert!(persist_site_replication_state_no_lock(&tx, state).await.is_err());
        assert_eq!(*tx.0.lock().await, bytes);
    }

    #[tokio::test]
    async fn registered_identity_allows_tls_aliases_real_id_moves_and_unregistered_legacy_peers() {
        let tls = "https://DATA.example:9000/";
        let legacy = "http://legacy.example:9000";
        let (tx, _) = registered_state(BTreeMap::from([
            ("plain".into(), peer(OWNER, "http://data.example:9000")),
            ("tls".into(), peer(&deployment_id_for_endpoint(tls), tls)),
            ("legacy".into(), peer("", legacy)),
        ]));
        let mut state = crate::state::load_site_replication_state_no_lock(&tx)
            .await
            .expect("compatible peers");
        assert_eq!(state.peers[OWNER].endpoint, tls);
        assert_eq!(state.peers[&deployment_id_for_endpoint(legacy)].endpoint, legacy);
        state.peers.get_mut(OWNER).expect("owner").endpoint = "https://moved.example:9000".into();
        persist_site_replication_state_no_lock(&tx, state)
            .await
            .expect("same owner may move");
        let after = crate::state::load_site_replication_state_no_lock(&tx)
            .await
            .expect("moved peer");
        assert_eq!(after.peers[OWNER].endpoint, "https://moved.example:9000");
        assert_eq!(after.applied_edit_generations[OWNER], 50);
        assert_eq!(after.retry_queue[0].retry_count, 3);
    }

    #[test]
    fn persisted_identity_accepts_a_tls_upgrade_without_downgrading_a_real_id() {
        let https = "HTTPS://SITE.example:9000/";
        for placeholder in [String::new(), deployment_id_for_endpoint(https), "real".into()] {
            for (plain_key, tls_key) in [("a", "b"), ("b", "a")] {
                let mut tls = peer("remote", https);
                tls.deployment_id = placeholder.clone();
                tls.ca_cert_pem = "site CA".into();
                let state = SiteReplicationState {
                    peers: BTreeMap::from([
                        (plain_key.into(), peer("real", "http://site.example:9000")),
                        (tls_key.into(), tls),
                    ]),
                    applied_edit_generations: BTreeMap::from([("real".into(), 42)]),
                    ..Default::default()
                };
                let bytes = serde_json::to_vec(&state).expect("serialize legacy TLS aliases");
                let loaded = parse_site_replication_state(&bytes).expect("legitimate TLS aliases");
                assert_eq!(loaded.peers.len(), 1);
                let winner = loaded.peers.get("real").expect("retain the real deployment ID");
                assert_eq!(winner.deployment_id, "real");
                assert_eq!(winner.endpoint, https);
                assert_eq!(winner.ca_cert_pem, "site CA");
                assert_eq!(loaded.applied_edit_generations["real"], 42);
            }
        }
    }

    #[tokio::test]
    async fn persisted_identity_upgrade_is_stable_and_preserves_data_endpoints_and_delivery_state() {
        let remote = "HTTP://DATA.example:9000/";
        let id = deployment_id_for_endpoint("http://data.example:9000");
        let original = SiteReplicationState {
            peers: BTreeMap::from([
                ("legacy-index".into(), peer("", remote)),
                ("real".into(), peer("real", "https://local.example:9000")),
            ]),
            retry_queue: vec![SiteReplicationRetryEvent {
                peer_endpoint: remote.into(),
                retry_count: 3,
                edit_generation: Some(51),
                ..Default::default()
            }],
            applied_edit_generations: BTreeMap::from([("real".into(), 42), (id.clone(), 50)]),
            edit_generation: 51,
            ..Default::default()
        };
        let mut legacy = serde_json::to_value(&original).expect("serialize legacy state");
        legacy["peers"]["legacy-index"]
            .as_object_mut()
            .expect("peer")
            .remove("deploymentID");
        let mut bytes = serde_json::to_vec(&legacy).expect("serialize legacy peer without an ID");
        let tx = StateTx::default();
        for round in 0..2 {
            let state = parse_site_replication_state(&bytes).expect("load legacy or upgraded state");
            assert_eq!(state.peers[&id].deployment_id, id);
            assert_eq!(state.peers[&id].endpoint, remote);
            assert_eq!(state.peers["real"].deployment_id, "real");
            assert_eq!(state.edit_generation, original.edit_generation);
            assert_eq!(state.applied_edit_generations, original.applied_edit_generations);
            assert_eq!(serde_json::to_value(&state.retry_queue).expect("retry queue"), legacy["retry_queue"]);
            persist_site_replication_state_no_lock(&tx, state)
                .await
                .expect("persist upgraded peers");
            let saved = tx
                .read_no_lock(SITE_REPLICATION_STATE_PATH)
                .await
                .expect("read")
                .expect("state saved");
            if round == 1 {
                assert_eq!(saved, bytes, "a second upgrade must not rewrite any persisted identity");
            }
            bytes = saved;
        }
    }

    #[test]
    fn canonical_endpoint_and_identity_key_are_idempotent_on_malformed_inputs() {
        let fuzz_crash = "//\n\x00Pe///Node-00.EXAMPLE.c:o0m9\x06\x070\u{95}\x030\x0f\x02//\x04\x07\n/";
        for sample in [
            fuzz_crash,
            "http://bad:port /",
            "http://bad:port / / \n/",
            "//example.com/",
            "http:///only-path",
            "https://",
            "HTTPS:///",
            "   /   ",
        ] {
            let canon1 = canonical_endpoint(sample);
            let canon2 = canonical_endpoint(&canon1);
            assert_eq!(canon1, canon2, "canonical_endpoint must be idempotent for {sample:?}");
            assert_eq!(
                site_identity_key(sample),
                site_identity_key(&canon1),
                "canonical_endpoint must preserve site_identity_key for {sample:?}"
            );
        }
    }
}
