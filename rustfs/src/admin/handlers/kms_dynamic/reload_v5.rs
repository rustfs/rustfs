// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A node's KMS publication and the shared document have independent revisions.
//! Only the coordinator checks the caller's publication. Every participant
//! checks the exact same persisted generation under its object read lock.

use super::{
    AppContext, ECStore, KMS_CONFIG_PATH, KmsConfig, StorageError, current_notification_system_for_context,
    decode_persisted_kms_config, kms_config_is_unchanged, kms_reload_is_already_current, open_persisted_kms_config,
};
use crate::admin::handlers::{admin_v5::supports_revisioned_writes, upload_v5::canonical_id};
use crate::admin::runtime_sources::ServerContextSlot;
use crate::admin::storage_api::runtime::EndpointServerPools;
use crate::storage::rpc::node_service::heal::heal_topology_fingerprint;
use crate::storage::storage_api::{
    RUSTFS_META_BUCKET, StorageObjectOptions, contract::namespace::NamespaceLocking as _, ecstore_config::com,
    ecstore_object::WriteCommitGuard, get_lock_acquire_timeout, sign_tonic_rpc_response_proof, verify_tonic_rpc_response_proof,
};
use rustfs_kms::{KmsError, KmsServiceManager, service_manager::KmsAdminWriteGuard};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;
use zeroize::Zeroizing;

const RELOAD_LOCK: &str = "config/kms-reload-v5.lock";

fn unavailable() -> KmsError {
    KmsError::backend_error("KMS reload unavailable")
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::admin::handlers) struct Revision([u8; 32]);

impl Revision {
    // Never return this digest to a peer or client. The public status fingerprint
    // omits credentials, so it cannot distinguish a credentials-only change.
    fn new(document: &[u8], etag: &str, data_dir: Option<Uuid>, modified: Option<i128>) -> Self {
        let mut digest = Sha256::new();
        digest.update(Sha256::digest(document));
        digest.update(Sha256::digest(etag.as_bytes()));
        digest.update(data_dir.unwrap_or_default().as_bytes());
        digest.update(modified.unwrap_or_default().to_be_bytes());
        Self(digest.finalize().into())
    }
}

async fn read(store: &Arc<ECStore>, no_lock: bool) -> Result<(Revision, Zeroizing<Vec<u8>>), KmsError> {
    let (document, info) = com::read_config_limited_preserve_empty_with_metadata_opts(
        store.clone(),
        KMS_CONFIG_PATH,
        &StorageObjectOptions {
            no_lock,
            ..Default::default()
        },
        rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE,
    )
    .await
    .map_err(|err| match err {
        StorageError::ConfigNotFound => KmsError::invalid_operation("no persisted KMS configuration"),
        _ => unavailable(),
    })?;
    let document = Zeroizing::new(document);
    let etag = info.etag.filter(|value| !value.is_empty()).ok_or_else(unavailable)?;
    let revision = Revision::new(&document, &etag, info.data_dir, info.mod_time.map(|time| time.unix_timestamp_nanos()));
    Ok((revision, document))
}

fn decode(document: &[u8]) -> Result<KmsConfig, KmsError> {
    let (clear, _) = open_persisted_kms_config(document, rustfs_kms::config_secret::config_secret_from_env().as_deref())
        .map_err(|_| unavailable())?;
    let (config, _) = decode_persisted_kms_config(&Zeroizing::new(clear)).map_err(|_| unavailable())?;
    Ok(config)
}

// Bind the acknowledgement to a fresh challenge as well as the target. The
// request proof and response proof use separate domains to reject reflection.
struct Target<'a> {
    deployment: Uuid,
    topology: &'a str,
    member: &'a str,
    revision: Revision,
    challenge: Uuid,
}

fn proof_bytes(proof: &str) -> Option<[u8; 32]> {
    if proof.len() != 64 {
        return None;
    }
    let mut bytes = [0; 32];
    faster_hex::hex_decode(proof.as_bytes(), &mut bytes).ok()?;
    Some(bytes)
}

impl Target<'_> {
    fn body(&self, domain: &str) -> Option<Vec<u8>> {
        serde_json::to_vec(&(domain, self.deployment, self.topology, self.member, self.revision.0, self.challenge)).ok()
    }

    fn sign(&self, domain: &str) -> Option<String> {
        let mac = sign_tonic_rpc_response_proof(&self.body(domain)?).ok()?;
        Some(faster_hex::hex_string(&mac))
    }

    fn verify(&self, domain: &str, proof: &str) -> bool {
        let Some(body) = self.body(domain) else { return false };
        proof_bytes(proof).is_some_and(|bytes| verify_tonic_rpc_response_proof(&body, &bytes).is_ok())
    }
}

const APPLY: &str = "rustfs.kms.reload.v5.apply";
const ACK: &str = "rustfs.kms.reload.v5.ack";

/// Take the local lifecycle lock before the file read lock, just like Configure.
/// A failed candidate never replaces a healthy publication. Recheck the owner
/// after building a candidate and immediately before publishing it.
async fn apply(
    store: &Arc<ECStore>,
    guard: &mut KmsAdminWriteGuard<'_>,
    manager: &KmsServiceManager,
    accepts: impl Fn(Revision) -> bool,
) -> Result<Option<Revision>, KmsError> {
    let lock = store
        .new_ns_lock(RUSTFS_META_BUCKET, KMS_CONFIG_PATH)
        .await
        .map_err(|_| unavailable())?;
    let owner = lock
        .get_read_lock(get_lock_acquire_timeout())
        .await
        .map_err(|_| unavailable())?;
    let (revision, document) = read(store, true).await?;
    let current = || !owner.is_lock_lost() && !owner.is_released() && accepts(revision);
    if !current() {
        return Err(unavailable());
    }
    let config = decode(&document)?;
    let same = manager
        .get_config()
        .await
        .is_some_and(|active| kms_config_is_unchanged(&active, &config));
    if !kms_reload_is_already_current(guard.admin_snapshot(false).status, same) {
        guard
            .configure_with_persistence(config, true, || async {
                if !current() || read(store, true).await?.0 != revision || !current() {
                    return Err(unavailable());
                }
                Ok(())
            })
            .await?;
    }
    // Losing the lock after publication leaves local success intact, but it
    // cannot authorize peer work or a positive acknowledgement.
    Ok(current().then_some(revision))
}

pub(in crate::admin::handlers) struct Coordinator {
    owner: WriteCommitGuard,
    endpoints: Arc<EndpointServerPools>,
    fingerprint: String,
}

impl Coordinator {
    /// Serialize initiators across nodes before taking any lifecycle lock.
    /// Receivers never acquire this lock, and calls to peers hold no local
    /// lifecycle or configuration-object locks.
    pub(in crate::admin::handlers) async fn acquire(store: &Arc<ECStore>) -> Option<Self> {
        if !supports_revisioned_writes(store) {
            return None;
        }
        let endpoints = store.instance_endpoint_snapshot()?;
        let fingerprint = heal_topology_fingerprint(&endpoints).ok()?;
        let lock = store.new_ns_lock(RUSTFS_META_BUCKET, RELOAD_LOCK).await.ok()?;
        let owner = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout()).await.ok()?;
        Some(Self {
            owner,
            endpoints,
            fingerprint,
        })
    }

    pub(in crate::admin::handlers) fn current(&self, store: &ECStore) -> bool {
        !self.owner.is_lock_lost()
            && supports_revisioned_writes(store)
            && store
                .instance_endpoint_snapshot()
                .is_some_and(|current| Arc::ptr_eq(&current, &self.endpoints))
    }

    pub(in crate::admin::handlers) async fn reload(
        &self,
        store: &Arc<ECStore>,
        guard: &mut KmsAdminWriteGuard<'_>,
        manager: &KmsServiceManager,
    ) -> Result<Option<Revision>, KmsError> {
        apply(store, guard, manager, |_| self.current(store)).await
    }

    pub(in crate::admin::handlers) async fn confirm(
        &self,
        app: &AppContext,
        store: &Arc<ECStore>,
        revision: Revision,
        publication: Uuid,
    ) -> bool {
        let Some(notification) = current_notification_system_for_context(Some(app)) else { return false };
        let current = || {
            self.current(store)
                && Arc::ptr_eq(&app.object_store(), store)
                && app.kms().handle().admin_snapshot(false).revision == publication
        };
        if !current() || !read(store, false).await.is_ok_and(|(live, _)| live == revision) {
            return false;
        }
        let confirmed = notification
            .confirm_admin_v5_peers(&self.endpoints, |peer| async move {
                let target = Target {
                    deployment: store.id,
                    topology: &self.fingerprint,
                    member: &peer.grid_host,
                    revision,
                    challenge: Uuid::new_v4(),
                };
                let Some(proof) = target.sign(APPLY) else { return false };
                let Ok(Some(response)) = peer.reload_kms_v5(target.challenge, proof).await else { return false };
                target.verify(ACK, &response)
            })
            .await;
        confirmed && read(store, false).await.is_ok_and(|(live, _)| live == revision) && current()
    }
}

pub(crate) fn install(slot: &ServerContextSlot) {
    slot.install_kms_reload(supports_revisioned_writes, |slot, challenge, proof| {
        Box::pin(reload_peer(slot, challenge, proof))
    });
}

/// Called only after the authenticated SignalService body has been verified.
/// An uninstalled server must never fall through to a process-global instance.
async fn reload_peer(slot: &ServerContextSlot, challenge: &str, proof: &str) -> Option<String> {
    let challenge = canonical_id(challenge)?;
    proof_bytes(proof)?;
    let app = slot.installed_app_context()?;
    let store = app.object_store();
    let _pin = store.try_pin_topology()?;
    let endpoints = store.instance_endpoint_snapshot()?;
    let topology = heal_topology_fingerprint(&endpoints).ok()?;
    let nodes = endpoints.get_nodes();
    let mut local = nodes.iter().filter(|node| node.is_local);
    let member = &local.next()?.grid_host;
    if nodes.len() < 2 || local.next().is_some() || !supports_revisioned_writes(&store) {
        return None;
    }
    let target = |revision| Target {
        deployment: store.id,
        topology: &topology,
        member,
        revision,
        challenge,
    };
    let manager = app.kms().handle();
    let mut guard = manager.admin_write().await;
    let revision = apply(&store, &mut guard, &manager, |revision| {
        slot.installed_app_context().is_some_and(|live| Arc::ptr_eq(&app, &live))
            && store
                .instance_endpoint_snapshot()
                .is_some_and(|live| Arc::ptr_eq(&endpoints, &live))
            && supports_revisioned_writes(&store)
            && target(revision).verify(APPLY, proof)
    })
    .await
    .ok()??;
    target(revision).sign(ACK)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::gating_test_env::{run_isolated_root_test, run_large_stack_test};
    use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
    use proptest::prelude::*;
    use rustfs_kms::KmsServiceStatus;

    #[test]
    fn reload_proofs_bind_the_exact_generation_member_deployment_and_challenge() {
        run_isolated_root_test("kms-reload-proof", || async {
            assert!(rustfs_credentials::set_global_rpc_secret(Uuid::new_v4().to_string()).is_ok());
            let dir = Uuid::new_v4();
            let revision = Revision::new(b"original", "etag", Some(dir), Some(1));
            let target = Target {
                deployment: Uuid::new_v4(),
                topology: "topology",
                member: "member",
                revision,
                challenge: Uuid::new_v4(),
            };
            let apply = target.sign(APPLY).expect("application proof");
            assert!(target.verify(APPLY, &apply));
            assert!(!target.verify(ACK, &apply));
            let ack = target.sign(ACK).expect("acknowledgement");
            assert!(target.verify(ACK, &ack));
            for changed in [
                Target {
                    deployment: Uuid::new_v4(),
                    ..target
                },
                Target {
                    topology: "different",
                    ..target
                },
                Target {
                    member: "different",
                    ..target
                },
                Target {
                    challenge: Uuid::new_v4(),
                    ..target
                },
                Target {
                    revision: Revision::new(b"changed", "etag", Some(dir), Some(1)),
                    ..target
                },
                Target {
                    revision: Revision::new(b"original", "etag", Some(Uuid::new_v4()), Some(1)),
                    ..target
                },
            ] {
                assert!(!changed.verify(APPLY, &apply));
                assert!(!changed.verify(ACK, &ack));
            }
        });
    }

    #[test]
    fn reload_rechecks_the_persisted_revision_and_recovers_an_inactive_service() {
        run_large_stack_test("kms-reload-conditional", || async {
            let (_dirs, store) = isolated_store_over_temp_disks().await;
            let keys = tempfile::tempdir().expect("local keys");
            let config = KmsConfig::local(keys.path().to_owned()).with_insecure_development_defaults();
            let persist = |bytes| super::super::save_admin_config(store.clone(), KMS_CONFIG_PATH, bytes);
            persist(serde_json::to_vec(&config).unwrap()).await.unwrap();
            let (revision, _) = read(&store, false).await.unwrap();
            let manager = KmsServiceManager::new();
            manager.record_initialization_error("unavailable at startup").await;
            let mut guard = manager.admin_write().await;
            let before = guard.admin_snapshot(false).revision;
            let checks = std::sync::atomic::AtomicUsize::new(0);
            let lost = apply(&store, &mut guard, &manager, |_| {
                checks.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0
            })
            .await;
            assert!(lost.is_err());
            assert_eq!(guard.admin_snapshot(false).revision, before);
            let accepted = |observed| observed == revision;
            assert!(apply(&store, &mut guard, &manager, accepted).await.unwrap() == Some(revision));
            let published = guard.admin_snapshot(false);
            assert_eq!(published.status, KmsServiceStatus::Running);
            assert_ne!(published.revision, before);
            assert!(apply(&store, &mut guard, &manager, accepted).await.unwrap() == Some(revision));
            assert_eq!(guard.admin_snapshot(false).revision, published.revision);
            guard.stop().await.unwrap();
            assert!(apply(&store, &mut guard, &manager, accepted).await.unwrap() == Some(revision));
            let restarted = guard.admin_snapshot(false);
            assert_eq!(restarted.status, KmsServiceStatus::Running);
            assert_ne!(restarted.revision, published.revision);
            let mut changed = config;
            changed.enable_cache = !changed.enable_cache;
            persist(serde_json::to_vec(&changed).unwrap()).await.unwrap();
            assert!(apply(&store, &mut guard, &manager, accepted).await.is_err());
            assert_eq!(guard.admin_snapshot(false).revision, restarted.revision);
            persist(b"invalid".to_vec()).await.unwrap();
            assert!(apply(&store, &mut guard, &manager, |_| true).await.is_err());
            assert_eq!(guard.admin_snapshot(false).revision, restarted.revision);
        });
    }

    proptest! {
        #[test]
        fn reload_proof_is_exactly_one_mac(raw in ".{0,130}", mac in any::<[u8; 32]>()) {
            prop_assert_eq!(proof_bytes(&raw).is_some(), raw.len() == 64 && raw.bytes().all(|byte| byte.is_ascii_hexdigit()));
            let wire = faster_hex::hex_string(&mac);
            prop_assert_eq!(proof_bytes(&wire), Some(mac));
            prop_assert!(proof_bytes(&wire[1..]).is_none());
            prop_assert!(proof_bytes(&(wire + "0")).is_none());
        }
    }
}
