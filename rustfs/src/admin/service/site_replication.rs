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

use crate::admin::runtime_sources::{AppContext, current_app_context, current_object_store_handle_for_context};
use crate::admin::storage_api::error::Error as StorageError;
use crate::site_replication::identity::{mark_unknown_peer_sync_enabled, normalize_persisted_peers};
use crate::site_replication::state_lock::{SITE_REPLICATION_STATE_PATH, with_site_replication_state_lock_on};
use crate::storage::storage_api::{read_config_no_lock, save_config_no_lock};
use rustfs_madmin::PeerInfo;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_site_replication::admin_endpoint::{ENDPOINTS_PATH, RegisteredDataOrigins};
use serde_json::{Map, Value};
use tracing::info;

const SYNC_STATE_INITIALIZED_FIELD: &str = "sync_state_initialized";

fn normalize_peers_map(
    peers: &Map<String, Value>,
    initialize_sync_state: bool,
    registry: Option<&[u8]>,
) -> S3Result<Map<String, Value>> {
    let mut valid_peers = std::collections::BTreeMap::<String, PeerInfo>::new();
    let mut normalized = Map::new();

    for (key, value) in peers {
        match serde_json::from_value::<PeerInfo>(value.clone()) {
            Ok(peer) => {
                // Preserve the original keys until all deployment IDs have been checked.
                valid_peers.insert(key.clone(), peer);
            }
            Err(_) => {
                normalized.insert(key.clone(), value.clone());
            }
        }
    }

    let mut deduped_by_deployment = normalize_persisted_peers(valid_peers)?;
    RegisteredDataOrigins::from_config(registry)?.validate(&deduped_by_deployment)?;
    if initialize_sync_state && deduped_by_deployment.len() > 1 {
        mark_unknown_peer_sync_enabled(&mut deduped_by_deployment);
    }

    for (key, peer) in deduped_by_deployment {
        let value = serde_json::to_value(peer).map_err(|_| s3_error!(InternalError, "serialize site replication peer failed"))?;
        if normalized.insert(key, value).is_some() {
            return Err(s3_error!(InternalError, "persisted site deployment ID conflicts with an unreadable peer"));
        }
    }
    Ok(normalized)
}

fn normalize_site_replication_state_json(data: &[u8], registry: Option<&[u8]>) -> S3Result<Option<Vec<u8>>> {
    let mut state: Value =
        serde_json::from_slice(data).map_err(|_| s3_error!(InternalError, "invalid site replication state"))?;
    let Some(obj) = state.as_object_mut() else {
        return Ok(None);
    };

    let before = obj.get("peers").and_then(|v| v.as_object()).map(|v| v.len()).unwrap_or(0);

    let sync_state_initialized = obj
        .get(SYNC_STATE_INITIALIZED_FIELD)
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let Some(peers_obj) = obj.get("peers").and_then(|v| v.as_object()) else {
        return Ok(None);
    };
    let normalized_peers = normalize_peers_map(peers_obj, !sync_state_initialized, registry)?;
    if normalized_peers == *peers_obj && sync_state_initialized {
        return Ok(None);
    }

    let after = normalized_peers.len();
    obj.insert("peers".to_string(), Value::Object(normalized_peers));
    obj.insert(SYNC_STATE_INITIALIZED_FIELD.to_string(), Value::Bool(true));
    let normalized =
        serde_json::to_vec(&state).map_err(|_| s3_error!(InternalError, "serialize normalized site replication state failed"))?;
    info!(
        event = "site_replication_state_normalized",
        component = "admin",
        subsystem = "site_replication",
        peers_before = before,
        peers_after = after,
        sync_state_migrated = !sync_state_initialized,
        "site replication state normalized"
    );
    Ok(Some(normalized))
}

/// Reload persisted site-replication state.
///
/// Validate and normalize stored peers under the state lock. An ambiguous
/// identity aborts the reload without replacing the original state.
pub async fn reload_site_replication_runtime_state_for_context(context: Option<&AppContext>) -> S3Result<()> {
    let Some(store) = current_object_store_handle_for_context(context) else {
        return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
    };

    // The whole read -> normalize -> save is one RMW: run it inside the
    // shared state transaction boundary (P1-15) so a cluster-wide reload
    // fan-out cannot overwrite a concurrent state writer. IO must be the
    // no-lock variants — the boundary already holds the object lock.
    let lock_store = store.clone();
    with_site_replication_state_lock_on(lock_store, move |write_guard| async move {
        match read_config_no_lock(store.clone(), SITE_REPLICATION_STATE_PATH).await {
            Ok(data) => {
                let registry = match read_config_no_lock(store.clone(), ENDPOINTS_PATH).await {
                    Ok(bytes) => Some(bytes),
                    Err(StorageError::ConfigNotFound) => None,
                    Err(_) => return Err(s3_error!(InternalError, "failed to read registered site data endpoints")),
                };
                if let Some(normalized) = normalize_site_replication_state_json(&data, registry.as_deref())? {
                    save_config_no_lock(store, SITE_REPLICATION_STATE_PATH, normalized, &write_guard)
                        .await
                        .map_err(|e| {
                            S3Error::with_message(
                                S3ErrorCode::InternalError,
                                format!("normalize site replication state failed: {e}"),
                            )
                        })?;
                }
                Ok(())
            }
            Err(StorageError::ConfigNotFound) => Ok(()),
            Err(err) => Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                format!("failed to load site replication state: {err}"),
            )),
        }
    })
    .await
}

pub async fn reload_site_replication_runtime_state() -> S3Result<()> {
    let context = current_app_context();
    reload_site_replication_runtime_state_for_context(context.as_deref()).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer_value(name: &str, endpoint: &str, deployment_id: &str) -> Value {
        serde_json::json!({
            "name": name,
            "endpoint": endpoint,
            "deploymentID": deployment_id,
            "sync": "unknown",
            "defaultbandwidth": {},
            "replicate-ilm-expiry": false,
            "objectNamingMode": "",
            "apiVersion": "1"
        })
    }

    #[test]
    fn test_normalize_state_json_deduplicates_http_https_peer() {
        let data = serde_json::to_vec(&serde_json::json!({
            "name": "local",
            "peers": {
                "remote-http": peer_value("remote", "http://node-a.example.com:9000", "remote-http"),
                "remote-https": peer_value("remote", "https://node-a.example.com:9000/", "")
            }
        }))
        .unwrap();

        let normalized = normalize_site_replication_state_json(&data, None)
            .unwrap()
            .expect("state should be normalized");
        let value: Value = serde_json::from_slice(&normalized).unwrap();
        let peers = value.get("peers").and_then(Value::as_object).unwrap();

        assert_eq!(peers.len(), 1);
        assert_eq!(peers["remote-http"]["deploymentID"], "remote-http");
        let endpoint = peers
            .values()
            .next()
            .and_then(|peer| peer.get("endpoint"))
            .and_then(Value::as_str)
            .unwrap();
        assert!(endpoint.starts_with("https://"));
    }

    #[test]
    fn test_normalize_state_json_is_idempotent_and_preserves_delivery_state() {
        let endpoint = "HTTP://DATA.example.com:9000/";
        let id = crate::site_replication::identity::deployment_id_for_endpoint(endpoint);
        let original = serde_json::json!({
            "name": "local",
            "peers": {
                "legacy-index": peer_value("remote", endpoint, ""),
                "local": peer_value("local", "https://local.example.com:9000", "local")
            },
            "retry_queue": [{"peer_endpoint": endpoint, "retry_count": 3, "edit_generation": 51}],
            "edit_generation": 51,
            "applied_edit_generations": {"local": 42}
        });
        let data = serde_json::to_vec(&original).expect("serialize legacy state");
        let first = normalize_site_replication_state_json(&data, None)
            .expect("upgrade")
            .expect("missing deployment ID should be pinned");
        let upgraded: Value = serde_json::from_slice(&first).expect("upgraded state");
        assert_eq!(upgraded["peers"][&id]["endpoint"], endpoint);
        assert_eq!(upgraded["peers"][&id]["deploymentID"], id);
        for field in ["retry_queue", "edit_generation", "applied_edit_generations"] {
            assert_eq!(upgraded[field], original[field]);
        }
        assert!(
            normalize_site_replication_state_json(&first, None)
                .expect("second upgrade")
                .is_none()
        );
    }

    #[test]
    fn test_normalize_state_json_tolerates_malformed_peer_entries() {
        let data = serde_json::to_vec(&serde_json::json!({
            "name": "local",
            "peers": {
                "broken": {"endpoint": 123},
                "remote": peer_value("remote", "https://node-a.example.com:9000", "remote")
            }
        }))
        .unwrap();

        let normalized = normalize_site_replication_state_json(&data, None).unwrap();
        let out = normalized.unwrap_or(data);
        let value: Value = serde_json::from_slice(&out).unwrap();
        let peers = value.get("peers").and_then(Value::as_object).unwrap();

        assert!(peers.contains_key("broken"));
        assert!(!peers.is_empty());
    }

    #[test]
    fn test_normalize_state_json_rejects_conflicting_identities_before_rewriting() {
        for other in [
            peer_value("remote-b", "https://node-b.example.com:9000", "dup"),
            peer_value("remote-b", "http://NODE-A.example.com:9000/", "different"),
            serde_json::json!({"endpoint": 123}),
        ] {
            let data = serde_json::to_vec(&serde_json::json!({
                "peers": {
                    "peer-a": peer_value("remote-a", "https://node-a.example.com:9000", "dup"),
                    "dup": other
                }
            }))
            .expect("serialize conflicting peers");
            let error = normalize_site_replication_state_json(&data, None).expect_err("reload must fail before saving");
            assert_eq!(error.code(), &S3ErrorCode::InternalError);
        }
    }

    #[test]
    fn test_normalize_state_json_protects_registered_identity_even_without_a_rewrite() {
        let owner = "f6866ffd-1b86-4f2c-ad40-353ea4fb08ec";
        let registry = serde_json::to_vec(&serde_json::json!({
            (owner): {
                "deployment_id": owner, "revision": 1,
                "data_origin": "http://data.example:9000",
                "admin_origin": "https://admin.example:9001"
            }
        }))
        .expect("registration");
        for id in ["", "a19d8262-7a0d-48df-858d-5606221fb8a3", owner] {
            let data = serde_json::to_vec(&serde_json::json!({
                "peers": {"legacy": peer_value("remote", "http://DATA.example:9000/", id)},
                "retry_queue": [{"retry_count": 3}]
            }))
            .expect("legacy state");
            let canonical = normalize_site_replication_state_json(&data, None)
                .expect("legacy normalization")
                .expect("rewrite");
            if id == owner {
                assert!(
                    normalize_site_replication_state_json(&canonical, Some(&registry))
                        .expect("matching owner")
                        .is_none()
                );
            } else {
                for input in [&data, &canonical] {
                    let error = normalize_site_replication_state_json(input, Some(&registry)).expect_err("wrong owner");
                    assert_eq!(error.code(), &S3ErrorCode::InternalError);
                }
            }
        }
    }

    #[test]
    fn test_normalize_state_json_migrates_legacy_unknown_sync_state() {
        let data = serde_json::to_vec(&serde_json::json!({
            "name": "local",
            "peers": {
                "local": peer_value("local", "https://local.example.com", "local"),
                "remote": peer_value("remote", "https://remote.example.com", "remote")
            }
        }))
        .expect("serialize legacy state");

        let normalized = normalize_site_replication_state_json(&data, None)
            .expect("normalize legacy state")
            .expect("legacy state should be migrated");
        let value: Value = serde_json::from_slice(&normalized).expect("parse normalized state");
        let peers = value.get("peers").and_then(Value::as_object).expect("normalized peers");

        assert_eq!(value.get(SYNC_STATE_INITIALIZED_FIELD), Some(&Value::Bool(true)));
        assert!(
            peers
                .values()
                .all(|peer| peer.get("sync").and_then(Value::as_str) == Some("enable"))
        );
    }

    #[test]
    fn test_normalize_state_json_preserves_initialized_pending_sync_state() {
        let data = serde_json::to_vec(&serde_json::json!({
            "name": "local",
            (SYNC_STATE_INITIALIZED_FIELD): true,
            "peers": {
                "local": peer_value("local", "https://local.example.com", "local"),
                "remote": peer_value("remote", "https://remote.example.com", "remote")
            }
        }))
        .expect("serialize pending state");

        let normalized = normalize_site_replication_state_json(&data, None)
            .expect("normalize pending state")
            .expect("pending state should receive canonical peer fields");
        let value: Value = serde_json::from_slice(&normalized).expect("parse normalized pending state");
        let peers = value.get("peers").and_then(Value::as_object).expect("normalized peers");

        assert_eq!(value.get(SYNC_STATE_INITIALIZED_FIELD), Some(&Value::Bool(true)));
        assert!(
            peers
                .values()
                .all(|peer| peer.get("sync").and_then(Value::as_str) == Some("unknown"))
        );
    }
}
