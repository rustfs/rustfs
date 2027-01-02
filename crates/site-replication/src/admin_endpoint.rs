// Copyright 2026 RustFS Team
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

use crate::host::{BoxedAny, ConfigLockError, ConfigObjectReadTx, ConfigObjectWriteTx, SiteReplicationHost};
use crate::identity::site_identity_key;
use crate::state::{SiteReplicationState, parse_site_replication_state};
use crate::state_lock::SITE_REPLICATION_STATE_PATH;
use crate::transport::PeerConnection;
use crate::{EVENT_ADMIN_SITE_REPLICATION_STATE, LOG_COMPONENT_ADMIN, LOG_SUBSYSTEM_SITE_REPLICATION};
use rustfs_madmin::PeerInfo;
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::num::NonZeroU64;
use tracing::info;
use uuid::Uuid;

/// Stored independently of PeerInfo so older nodes can save the topology
/// without dropping a registered management endpoint.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SiteAdminEndpoint {
    deployment_id: Uuid,
    revision: NonZeroU64,
    data_origin: String,
    admin_origin: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    admin_ca_cert_pem: String,
}

impl SiteAdminEndpoint {
    /// The deployment identity proven on the two registered endpoints.
    pub fn deployment_id(&self) -> Uuid {
        self.deployment_id
    }

    /// The canonical S3 origin proven at registration.
    pub fn data_origin(&self) -> &str {
        &self.data_origin
    }

    /// The canonical management origin proven at registration.
    pub fn admin_origin(&self) -> &str {
        &self.admin_origin
    }

    pub fn revision(&self) -> u64 {
        self.revision.get()
    }

    /// Returns the management transport for this peer's current data origin.
    ///
    /// # Errors
    ///
    /// Returns a precondition failure if the peer identity or data origin has
    /// changed, or an error if either origin no longer satisfies transport policy.
    pub fn admin_connection(&self, peer: &PeerInfo) -> S3Result<PeerConnection> {
        if Uuid::parse_str(&peer.deployment_id).ok() != Some(self.deployment_id) {
            return Err(s3_error!(
                PreconditionFailed,
                "site replication peer does not match the management registration"
            ));
        }
        let data = PeerConnection::try_from(peer)?;
        if data.endpoint() != self.data_origin {
            return Err(s3_error!(
                PreconditionFailed,
                "site replication data endpoint changed since management verification"
            ));
        }
        self.management_connection()
    }

    /// Resolves the registered management origin without a topology snapshot.
    ///
    /// # Errors
    /// Returns an error if the origin no longer satisfies transport policy.
    pub fn management_connection(&self) -> S3Result<PeerConnection> {
        Ok(PeerConnection::new(&self.admin_origin, false, &self.admin_ca_cert_pem)?
            .for_deployment(self.deployment_id.to_string(), self.revision()))
    }
}

/// Signed header used to request confirmation of a data endpoint's deployment.
pub const EXPECTED_DEPLOYMENT_ID: &str = "x-rustfs-expected-deployment-id";

/// Response header confirming the requested deployment on the data endpoint.
pub const SOURCE_DEPLOYMENT_ID: &str = "x-rustfs-source-deployment-id";

/// Configuration object containing the deployment-keyed management registry.
pub const ENDPOINTS_PATH: &str = "config/site-replication/admin-endpoints.json";

/// An independent high-water mark lets a missing registry fail closed without
/// breaking single-address peers, including legacy peers with real UUIDs.
pub const REQUIRED_REVISIONS_PATH: &str = "config/site-replication/admin-required-revisions.json";

type RequiredRevisions = BTreeMap<Uuid, NonZeroU64>;

fn decode_required_revisions(bytes: Option<&[u8]>) -> S3Result<RequiredRevisions> {
    let Some(bytes) = bytes else {
        return Ok(BTreeMap::new());
    };
    let revisions: RequiredRevisions =
        serde_json::from_slice(bytes).map_err(|_| s3_error!(InternalError, "invalid site replication management revisions"))?;
    if revisions.contains_key(&Uuid::nil()) {
        return Err(s3_error!(InternalError, "invalid site replication deployment ID"));
    }
    Ok(revisions)
}

fn require_revision(binding: Option<&SiteAdminEndpoint>, required: NonZeroU64) -> S3Result<()> {
    if binding.is_none_or(|b| b.revision < required) {
        return Err(s3_error!(
            PreconditionFailed,
            "site replication management registration is missing or stale; required revision {}",
            required
        ));
    }
    Ok(())
}

fn merge_revisions(required: &mut RequiredRevisions, bindings: &BTreeMap<Uuid, SiteAdminEndpoint>) -> bool {
    let mut changed = false;
    for (id, binding) in bindings {
        if required.get(id).is_none_or(|revision| *revision < binding.revision) {
            required.insert(*id, binding.revision);
            changed = true;
        }
    }
    changed
}

async fn stored_revisions(tx: &dyn ConfigObjectWriteTx) -> S3Result<RequiredRevisions> {
    let saved = tx
        .read_no_lock(REQUIRED_REVISIONS_PATH)
        .await
        .map_err(|_| s3_error!(InternalError, "failed to read site replication management revisions"))?;
    decode_required_revisions(saved.as_deref())
}

async fn save_revisions(tx: &dyn ConfigObjectWriteTx, required: &RequiredRevisions) -> S3Result<()> {
    let bytes = serde_json::to_vec(required)
        .map_err(|_| s3_error!(InternalError, "failed to serialize site replication management revisions"))?;
    tx.save_no_lock(REQUIRED_REVISIONS_PATH, bytes)
        .await
        .map_err(|_| s3_error!(InternalError, "failed to save site replication management revisions"))
}

/// Capture registrations written by peers predating revision tracking. Skip
/// the write lock on steady-state reconciliation and on single-address sites.
///
/// # Errors
/// Returns an error if storage is unavailable or either record is invalid.
pub async fn migrate_site_admin_revisions(host: &'static dyn SiteReplicationHost) -> S3Result<()> {
    let bytes = host.read_config(ENDPOINTS_PATH).await.map_err(config_error)?;
    let bindings = decode_endpoints(bytes.as_deref())?;
    if bindings.is_empty() {
        return Ok(());
    }
    let saved = host.read_config(REQUIRED_REVISIONS_PATH).await.map_err(config_error)?;
    let mut preview = decode_required_revisions(saved.as_deref())?;
    if !merge_revisions(&mut preview, &bindings) {
        return Ok(());
    }
    // The preview ran without a lock. Merge what is registered now: a floor for
    // a registration that has been replaced since would block every topology write.
    with_registration_write(host, |tx| async move {
        let bindings = stored_endpoints(tx.registry.as_ref()).await?;
        let mut current = stored_revisions(tx.revisions.as_ref()).await?;
        if merge_revisions(&mut current, &bindings) {
            save_revisions(tx.revisions.as_ref(), &current).await?;
        }
        Ok(())
    })
    .await
}

/// The objects a registration write works on, each under its own held lock.
struct RegistrationTx {
    topology: Box<dyn ConfigObjectReadTx>,
    registry: Box<dyn ConfigObjectWriteTx>,
    revisions: Box<dyn ConfigObjectWriteTx>,
}

// Registration writes and floor migration share the topology read lock with
// in-flight deliveries, excluding a concurrent topology commit. The registry
// is always locked before the revision object, and each write uses its own
// namespace's commit guard.
async fn with_registration_write<F, Fut>(host: &'static dyn SiteReplicationHost, operation: F) -> S3Result<()>
where
    F: FnOnce(RegistrationTx) -> Fut + Send + 'static,
    Fut: Future<Output = S3Result<()>> + Send + 'static,
{
    crate::state_lock::with_site_replication_read_tx(host, move |topology| async move {
        host.with_config_write_lock(
            ENDPOINTS_PATH.to_owned(),
            Box::new(move |registry| {
                Box::pin(async move {
                    host.with_config_write_lock(
                        REQUIRED_REVISIONS_PATH.to_owned(),
                        Box::new(move |revisions| {
                            Box::pin(async move {
                                operation(RegistrationTx {
                                    topology,
                                    registry,
                                    revisions,
                                })
                                .await?;
                                Ok(Box::new(()) as BoxedAny)
                            })
                        }),
                    )
                    .await
                    .map_err(config_error)?
                })
            }),
        )
        .await
        .map_err(config_error)??;
        Ok(())
    })
    .await
}

// Never check the topology against the registry here: repairing a lost
// registry must remain possible.
async fn stored_topology(tx: &dyn ConfigObjectReadTx) -> S3Result<SiteReplicationState> {
    let saved = tx
        .read_no_lock(SITE_REPLICATION_STATE_PATH)
        .await
        .map_err(|_| s3_error!(InternalError, "failed to read site replication state"))?;
    saved
        .as_deref()
        .map_or_else(|| Ok(Default::default()), parse_site_replication_state)
}

async fn stored_endpoints(tx: &dyn ConfigObjectWriteTx) -> S3Result<BTreeMap<Uuid, SiteAdminEndpoint>> {
    let saved = tx
        .read_no_lock(ENDPOINTS_PATH)
        .await
        .map_err(|_| s3_error!(InternalError, "failed to read site replication management endpoint"))?;
    decode_endpoints(saved.as_deref())
}

fn decode_endpoints(bytes: Option<&[u8]>) -> S3Result<BTreeMap<Uuid, SiteAdminEndpoint>> {
    let Some(bytes) = bytes else {
        return Ok(BTreeMap::new());
    };
    let bindings: BTreeMap<Uuid, SiteAdminEndpoint> = serde_json::from_slice(bytes)
        .map_err(|_| s3_error!(InternalError, "invalid persisted site replication management endpoints"))?;
    if bindings
        .iter()
        .any(|(id, binding)| id.is_nil() || *id != binding.deployment_id)
    {
        return Err(s3_error!(
            InternalError,
            "site replication management registration has the wrong deployment ID"
        ));
    }
    Ok(bindings)
}

/// The verified owners and bindings from one registry read. Topology validation
/// and retry delivery must agree on the registration they observed.
pub struct RegisteredDataOrigins {
    owners: BTreeMap<String, Uuid>,
    bindings: BTreeMap<Uuid, SiteAdminEndpoint>,
}

impl RegisteredDataOrigins {
    /// Decode the registry once and index its data addresses.
    ///
    /// # Errors
    /// Invalid registrations or conflicting owners make the snapshot unusable.
    pub fn from_config(bytes: Option<&[u8]>) -> S3Result<Self> {
        let bindings = decode_endpoints(bytes)?;
        let owners = Self::index_bindings(&bindings)?;
        Ok(Self { owners, bindings })
    }

    fn index_bindings(bindings: &BTreeMap<Uuid, SiteAdminEndpoint>) -> S3Result<BTreeMap<String, Uuid>> {
        let mut owners = BTreeMap::new();
        for (&id, binding) in bindings {
            let address = site_identity_key(binding.data_origin());
            if address.is_empty() || owners.insert(address, id).is_some() {
                return Err(s3_error!(InternalError, "invalid or conflicting registered site data endpoints"));
            }
        }
        Ok(owners)
    }

    pub(crate) async fn check_revision_floors(&self, tx: &dyn ConfigObjectWriteTx) -> S3Result<()> {
        require_all_revisions(&self.bindings, stored_revisions(tx).await?)
    }

    pub(crate) fn into_endpoint(self, required: Option<&[u8]>, id: Uuid) -> S3Result<Option<SiteAdminEndpoint>> {
        checked_endpoint(self.bindings, required, id)
    }

    /// Check normalized peers after merging TLS aliases. An unregistered
    /// destination remains valid for legacy peers and explicit endpoint moves.
    ///
    /// # Errors
    /// An address with a verified owner cannot be assigned another identity.
    pub fn validate(&self, peers: &BTreeMap<String, PeerInfo>) -> S3Result<()> {
        if self.owners.is_empty() {
            return Ok(());
        }
        for peer in peers.values() {
            if let Some(&owner) = self.owners.get(&site_identity_key(&peer.endpoint))
                && Uuid::parse_str(&peer.deployment_id).ok() != Some(owner)
            {
                return Err(s3_error!(InternalError, "registered site data endpoint has conflicting deployment IDs"));
            }
        }
        Ok(())
    }
}

fn config_error(error: ConfigLockError) -> S3Error {
    match error {
        ConfigLockError::NotInit => s3_error!(InternalError, "site replication storage is not initialized"),
        ConfigLockError::Storage { s3_error, .. } => s3_error,
    }
}

/// Reads the endpoint registered for a deployment. Only peers without a
/// registration history can fall back to the single-address protocol.
///
/// # Errors
///
/// Returns an error if the config object cannot be read or decoded.
pub async fn load_site_admin_endpoint(
    host: &dyn SiteReplicationHost,
    deployment_id: Uuid,
) -> S3Result<Option<SiteAdminEndpoint>> {
    let required = host.read_config(REQUIRED_REVISIONS_PATH).await.map_err(config_error)?;
    let bytes = host.read_config(ENDPOINTS_PATH).await.map_err(config_error)?;
    site_admin_endpoint_from_config(bytes.as_deref(), required.as_deref(), deployment_id)
}

/// Decodes a registry read by a caller using an explicit storage context.
///
/// # Errors
/// Returns an error for malformed records or a missing or stale registration.
pub fn site_admin_endpoint_from_config(
    bytes: Option<&[u8]>,
    required: Option<&[u8]>,
    deployment_id: Uuid,
) -> S3Result<Option<SiteAdminEndpoint>> {
    checked_endpoint(decode_endpoints(bytes)?, required, deployment_id)
}

fn checked_endpoint(
    mut bindings: BTreeMap<Uuid, SiteAdminEndpoint>,
    required: Option<&[u8]>,
    deployment_id: Uuid,
) -> S3Result<Option<SiteAdminEndpoint>> {
    let binding = bindings.remove(&deployment_id);
    if let Some(revision) = decode_required_revisions(required)?.get(&deployment_id) {
        require_revision(binding.as_ref(), *revision)?;
    }
    Ok(binding)
}

/// Reads a consistent snapshot for operations that validate several peers.
///
/// # Errors
/// Returns an error if the registry cannot be read or decoded.
pub async fn load_site_admin_endpoints(host: &dyn SiteReplicationHost) -> S3Result<BTreeMap<Uuid, SiteAdminEndpoint>> {
    let read = || async {
        let required = host.read_config(REQUIRED_REVISIONS_PATH).await.map_err(config_error)?;
        let bytes = host.read_config(ENDPOINTS_PATH).await.map_err(config_error)?;
        checked_endpoints(bytes.as_deref(), required.as_deref())
    };
    // No lock covers both reads. If a registration is replaced between them, the
    // old floor no longer finds its registration, so look twice before failing.
    match read().await {
        Ok(bindings) => Ok(bindings),
        Err(_) => read().await,
    }
}

fn checked_endpoints(bytes: Option<&[u8]>, required: Option<&[u8]>) -> S3Result<BTreeMap<Uuid, SiteAdminEndpoint>> {
    let bindings = decode_endpoints(bytes)?;
    require_all_revisions(&bindings, decode_required_revisions(required)?)?;
    Ok(bindings)
}

fn require_all_revisions(bindings: &BTreeMap<Uuid, SiteAdminEndpoint>, required: RequiredRevisions) -> S3Result<()> {
    for (id, revision) in required {
        require_revision(bindings.get(&id), revision)?;
    }
    Ok(())
}

/// Finds the optional registration for the requested S3 connection before add
/// has discovered the deployment ID.
///
/// # Errors
/// Returns an error if the registry cannot be read or decoded.
pub async fn find_site_admin_endpoint(
    host: &dyn SiteReplicationHost,
    data: &PeerConnection,
) -> S3Result<Option<SiteAdminEndpoint>> {
    Ok(load_site_admin_endpoints(host)
        .await?
        .into_values()
        .find(|binding| binding.data_origin == data.endpoint()))
}

/// Saves an operator-supplied management endpoint after the caller has
/// authenticated and independently probed both origins. A revision of zero
/// means the deployment must have no prior registration or reserved revision.
///
/// A site that lost its data answers at its old address as a new deployment.
/// The probes prove that, so the registration replaces the one of a deployment
/// that is no longer in the group. A member keeps its address until it is
/// removed, and this site keeps its own until it registers another one.
///
/// # Errors
///
/// Returns an error if either origin fails policy, the probed identities
/// disagree with the peer, the expected revision is stale, the data address
/// belongs to this site or another member, or storage fails.
pub async fn save_verified_site_admin_endpoint(
    host: &'static dyn SiteReplicationHost,
    peer: &PeerInfo,
    admin_origin: &str,
    admin_ca_cert_pem: &str,
    data_deployment: Uuid,
    admin_deployment: Uuid,
    expected_revision: u64,
) -> S3Result<u64> {
    let deployment_id = Uuid::parse_str(&peer.deployment_id)
        .ok()
        .filter(|id| !id.is_nil())
        .ok_or_else(|| s3_error!(InvalidRequest, "site replication management registration requires a valid deployment ID"))?;
    if data_deployment != deployment_id || admin_deployment != deployment_id {
        return Err(s3_error!(PreconditionFailed, "site replication endpoint deployment IDs do not match"));
    }
    let data = PeerConnection::try_from(peer)?;
    let admin = PeerConnection::new(admin_origin, false, admin_ca_cert_pem)?;
    let next = expected_revision
        .checked_add(1)
        .and_then(NonZeroU64::new)
        .ok_or_else(|| s3_error!(PreconditionFailed, "site replication management endpoint revision is exhausted"))?;
    let endpoint = SiteAdminEndpoint {
        deployment_id,
        revision: next,
        data_origin: data.endpoint().to_owned(),
        admin_origin: admin.endpoint().to_owned(),
        admin_ca_cert_pem: admin.ca_cert_pem,
    };
    with_registration_write(host, move |tx| async move {
        let topology = stored_topology(tx.topology.as_ref()).await?;
        let local = host.current_deployment_id().and_then(|id| Uuid::parse_str(&id).ok());
        save_endpoint_under_lock(tx.registry.as_ref(), tx.revisions.as_ref(), &topology, local, expected_revision, endpoint).await
    })
    .await?;
    Ok(next.get())
}

/// The deployments whose registration the group still relies on: its members,
/// and the peers that a durable removal started with and may have to reach. A
/// legacy removal does not count, because a site that lost its data can never
/// confirm it.
fn peers_in_use(state: &SiteReplicationState) -> impl Iterator<Item = (Option<Uuid>, &PeerInfo)> {
    let removal = state
        .pending_remove_v2
        .iter()
        .flat_map(|pending| pending.plan.original_peers.values());
    state
        .peers
        .values()
        .chain(removal)
        .map(|peer| (Uuid::parse_str(&peer.deployment_id).ok(), peer))
}

async fn save_endpoint_under_lock(
    tx: &dyn ConfigObjectWriteTx,
    revisions: &dyn ConfigObjectWriteTx,
    topology: &SiteReplicationState,
    local: Option<Uuid>,
    expected_revision: u64,
    endpoint: SiteAdminEndpoint,
) -> S3Result<()> {
    let deployment_id = endpoint.deployment_id;
    let mut bindings = stored_endpoints(tx).await?;
    let mut required = stored_revisions(revisions).await?;
    // Retain previously registered peers even if an older writer rewrites the
    // registry. Never lower the floor when recovering a missing registration.
    merge_revisions(&mut required, &bindings);
    let current = required.get(&deployment_id).map_or(0, |rev| rev.get());
    if current != expected_revision {
        return Err(s3_error!(PreconditionFailed, "site replication management endpoint revision changed"));
    }
    let address = site_identity_key(endpoint.data_origin());
    let owner = bindings
        .values()
        .find(|binding| binding.deployment_id != deployment_id && site_identity_key(binding.data_origin()) == address)
        .map(SiteAdminEndpoint::deployment_id);
    // This site needs its own registration even outside a group, and a member
    // needs its registration even if it is moving to another address.
    let own_address = owner.is_some() && owner == local;
    if own_address
        || peers_in_use(topology).any(|(id, peer)| {
            id != Some(deployment_id) && ((owner.is_some() && id == owner) || site_identity_key(&peer.endpoint) == address)
        })
    {
        return Err(s3_error!(
            PreconditionFailed,
            "site replication data origin is registered to this site or to another deployment that the group still uses; \
             register this site at its new address or complete the removal of that deployment first"
        ));
    }
    if let Some(retired) = owner {
        bindings.remove(&retired);
    }
    required.insert(deployment_id, endpoint.revision);
    bindings.insert(deployment_id, endpoint);
    // A floor without its registration blocks every topology write until that
    // deployment registers again, which a retired one never does. Keep it only
    // for this site and for the deployments that the group relies on.
    required.retain(|id, _| {
        bindings.contains_key(id) || local == Some(*id) || peers_in_use(topology).any(|(peer, _)| peer == Some(*id))
    });
    RegisteredDataOrigins::index_bindings(&bindings)?;
    let bytes = serde_json::to_vec(&bindings)
        .map_err(|_| s3_error!(InternalError, "failed to serialize site replication management endpoint"))?;
    // A crash after reserving the revision blocks fallback. A fresh, verified
    // registration can resume from that revision.
    save_revisions(revisions, &required).await?;
    tx.save_no_lock(ENDPOINTS_PATH, bytes)
        .await
        .map_err(|_| s3_error!(InternalError, "failed to save site replication management endpoint"))?;
    if let Some(retired) = owner {
        info!(
            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
            result = "management_registration_replaced",
            deployment_id = %deployment_id,
            retired_deployment_id = %retired,
            "admin site replication state"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::removal::{PendingRemoveV2, SiteRemovalPlan};
    use crate::state::PendingRemove;
    use crate::tests::TEST_HOST;
    use async_trait::async_trait;
    use rustfs_s3_types::S3ErrorCode;
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Mutex;

    #[derive(Default)]
    struct ConfigTx(Mutex<Option<Vec<u8>>>, AtomicBool);

    #[async_trait]
    impl ConfigObjectWriteTx for ConfigTx {
        async fn read_no_lock(&self, _path: &str) -> Result<Option<Vec<u8>>, String> {
            Ok(self.0.lock().await.clone())
        }

        async fn save_no_lock(&self, _path: &str, data: Vec<u8>) -> Result<(), String> {
            if self.1.load(Ordering::Relaxed) {
                return Err("injected write failure".to_owned());
            }
            *self.0.lock().await = Some(data);
            Ok(())
        }

        async fn delete_no_lock(&self, _path: &str) -> Result<(), String> {
            *self.0.lock().await = None;
            Ok(())
        }
    }

    fn group(members: &[(Uuid, &str)]) -> BTreeMap<String, PeerInfo> {
        members
            .iter()
            .map(|(id, endpoint)| {
                let peer = PeerInfo {
                    deployment_id: id.to_string(),
                    endpoint: (*endpoint).to_owned(),
                    ..Default::default()
                };
                (peer.deployment_id.clone(), peer)
            })
            .collect()
    }

    fn topology(members: &[(Uuid, &str)]) -> SiteReplicationState {
        SiteReplicationState {
            peers: group(members),
            ..Default::default()
        }
    }

    fn decommissioning(original_peers: BTreeMap<String, PeerInfo>) -> SiteReplicationState {
        SiteReplicationState {
            pending_remove_v2: Some(PendingRemoveV2 {
                plan: SiteRemovalPlan {
                    id: Uuid::new_v4().to_string(),
                    coordinator: String::new(),
                    original_peers,
                    removed: Default::default(),
                    decommissioned: Default::default(),
                    topology_at: time::OffsetDateTime::UNIX_EPOCH,
                    base_fingerprint: String::new(),
                },
                coordinator: true,
                access_key: String::new(),
                secret_candidates: Vec::new(),
                cleaned_peers: Default::default(),
                committed_peers: Default::default(),
                local_cleanup_complete: false,
                commit_decided: false,
            }),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn rejects_registration_when_either_probe_observes_another_deployment() {
        let deployment_id = Uuid::new_v4();
        let wrong_deployment = Uuid::new_v4();
        let peer = PeerInfo {
            deployment_id: deployment_id.to_string(),
            endpoint: "https://data.example.com:9000".into(),
            ..Default::default()
        };
        for (data_deployment, admin_deployment) in [(deployment_id, wrong_deployment), (wrong_deployment, deployment_id)] {
            let error = save_verified_site_admin_endpoint(
                &TEST_HOST,
                &peer,
                "https://admin.example.com:9001",
                "",
                data_deployment,
                admin_deployment,
                0,
            )
            .await
            .expect_err("deployment mismatch must fail before acquiring the storage lock");
            assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed);
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn management_pool_is_scoped_to_the_verified_deployment_and_revision() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        async fn remote_socket(binding: &SiteAdminEndpoint) -> String {
            let connection = binding.management_connection().expect("registered origin");
            let client = crate::site_replication_client_for(&TEST_HOST, &connection)
                .await
                .expect("peer client");
            client
                .get(connection.endpoint())
                .send()
                .await
                .expect("request")
                .text()
                .await
                .expect("socket address")
        }

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.expect("test listener");
        let mut binding = SiteAdminEndpoint {
            deployment_id: Uuid::new_v4(),
            revision: NonZeroU64::MIN,
            data_origin: "https://data.example.com".to_owned(),
            admin_origin: format!("http://{}", listener.local_addr().expect("listener address")),
            admin_ca_cert_pem: String::new(),
        };
        // Echo the connecting socket on a persistent connection so reuse is observable on the wire.
        let server = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            while let Ok((socket, peer)) = listener.accept().await {
                connections.spawn(async move {
                    let response = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{peer}", peer.to_string().len());
                    let mut reader = BufReader::new(socket);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.is_ok_and(|len| len > 0) {
                        if line == "\r\n" && reader.get_mut().write_all(response.as_bytes()).await.is_err() {
                            break;
                        }
                        line.clear();
                    }
                });
            }
        });
        temp_env::async_with_vars([(crate::ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
            let first = remote_socket(&binding).await;
            assert_eq!(first, remote_socket(&binding).await, "unchanged registration should reuse its connection");
            binding.revision = NonZeroU64::new(2).expect("new registration");
            let second = remote_socket(&binding).await;
            assert_ne!(first, second, "a replacement registration cannot inherit the old socket");
            binding.deployment_id = Uuid::new_v4();
            let third = remote_socket(&binding).await;
            assert_ne!(second, third, "another deployment must have its own pool");
            let generation = crate::SiteReplicationHost::current_outbound_tls_generation(&TEST_HOST).0;
            crate::tests::set_test_outbound_tls_generation(generation + 1);
            let rotated = remote_socket(&binding).await;
            let reused = remote_socket(&binding).await;
            crate::tests::set_test_outbound_tls_generation(generation);
            assert_ne!(third, rotated, "reloading trust must replace the pool");
            assert_eq!(rotated, reused);
        })
        .await;
        server.abort();
    }

    #[test]
    fn topology_requires_both_local_and_remote_registration_floors_but_not_legacy_peers() {
        let local = Uuid::new_v4();
        let remote = Uuid::new_v4();
        let revisions = serde_json::to_vec(&BTreeMap::from([(local, 2), (remote, 3)])).expect("revision floors");
        let binding = |deployment_id, revision, name: &str| SiteAdminEndpoint {
            deployment_id,
            revision: NonZeroU64::new(revision).expect("revision"),
            data_origin: format!("https://{name}.example.com"),
            admin_origin: format!("https://admin-{name}.example.com"),
            admin_ca_cert_pem: String::new(),
        };
        let registry = |a, b| {
            let mut entries = BTreeMap::new();
            if let Some(revision) = a {
                entries.insert(local, binding(local, revision, "local"));
            }
            if let Some(revision) = b {
                entries.insert(remote, binding(remote, revision, "remote"));
            }
            serde_json::to_vec(&entries).expect("registry")
        };
        for table in [
            None,
            Some(registry(None, Some(3))),
            Some(registry(Some(2), None)),
            Some(registry(Some(1), Some(3))),
            Some(registry(Some(2), Some(2))),
        ] {
            let error = checked_endpoints(table.as_deref(), Some(&revisions))
                .err()
                .expect("lost or stale registration must reject topology writes");
            assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed);
        }

        assert!(checked_endpoints(None, None).expect("legacy installation").is_empty());
        let mixed = registry(None, Some(3));
        let only_remote = serde_json::to_vec(&BTreeMap::from([(remote, 3)])).expect("one registered peer");
        assert_eq!(
            checked_endpoints(Some(&mixed), Some(&only_remote))
                .expect("legacy local peer")
                .len(),
            1
        );
        assert_eq!(
            checked_endpoints(Some(&registry(Some(2), Some(4))), Some(&revisions))
                .expect("restored")
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn lost_registration_never_restores_legacy_routing_or_resets_the_revision() {
        let tx = ConfigTx::default();
        let revisions = ConfigTx::default();
        let topology = SiteReplicationState::default();
        let id = Uuid::new_v4();
        let legacy = Uuid::new_v4();
        let endpoint = |revision| SiteAdminEndpoint {
            deployment_id: id,
            revision: NonZeroU64::new(revision).expect("fixture revision"),
            data_origin: "https://data.example.com".into(),
            admin_origin: "https://admin.example.com".into(),
            admin_ca_cert_pem: String::new(),
        };
        save_endpoint_under_lock(&tx, &revisions, &topology, None, 0, endpoint(1))
            .await
            .expect("register");
        let first = tx.read_no_lock(ENDPOINTS_PATH).await.expect("first registry");
        let old_bindings = decode_endpoints(first.as_deref()).expect("previous registry");
        let mut upgraded = RequiredRevisions::new();
        assert!(merge_revisions(&mut upgraded, &old_bindings));
        assert!(!merge_revisions(&mut upgraded, &old_bindings));
        assert_eq!(upgraded[&id].get(), 1);
        save_endpoint_under_lock(&tx, &revisions, &topology, None, 1, endpoint(2))
            .await
            .expect("rotate");
        let floor = revisions
            .read_no_lock(REQUIRED_REVISIONS_PATH)
            .await
            .expect("required revisions");
        let mut latest = decode_required_revisions(floor.as_deref()).expect("newer revision");
        assert!(!merge_revisions(&mut latest, &old_bindings), "stale migration must not undo rotation");
        assert_eq!(latest[&id].get(), 2);
        for registry in [None, Some(b"{}".as_slice()), first.as_deref()] {
            let error = site_admin_endpoint_from_config(registry, floor.as_deref(), id)
                .err()
                .expect("missing or rolled-back entry");
            assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed);
            assert!(
                site_admin_endpoint_from_config(registry, floor.as_deref(), legacy)
                    .expect("unrelated legacy peer")
                    .is_none()
            );
        }
        tx.delete_no_lock(ENDPOINTS_PATH).await.expect("lose registry");
        assert!(
            save_endpoint_under_lock(&tx, &revisions, &topology, None, 0, endpoint(1))
                .await
                .is_err()
        );
        assert!(tx.read_no_lock(ENDPOINTS_PATH).await.expect("unchanged registry").is_none());
        save_endpoint_under_lock(&tx, &revisions, &topology, None, 2, endpoint(3))
            .await
            .expect("verified recovery");
        let restored = tx.read_no_lock(ENDPOINTS_PATH).await.expect("restored registry");
        let floor = revisions
            .read_no_lock(REQUIRED_REVISIONS_PATH)
            .await
            .expect("updated revisions");
        assert_eq!(
            site_admin_endpoint_from_config(restored.as_deref(), floor.as_deref(), id)
                .expect("read recovery")
                .expect("registered peer")
                .revision(),
            3
        );
    }

    #[test]
    fn corrupt_registration_history_never_enables_legacy_routing() {
        let id = Uuid::new_v4();
        for history in [
            "null".to_owned(),
            format!(r#"{{"{id}":0}}"#),
            format!(r#"{{"{}":1}}"#, Uuid::nil()),
            format!(r#"{{"{id}":18446744073709551616}}"#),
        ] {
            assert!(site_admin_endpoint_from_config(None, Some(history.as_bytes()), id).is_err());
        }
        assert!(
            site_admin_endpoint_from_config(None, None, id)
                .expect("no prior registration")
                .is_none()
        );
    }

    #[tokio::test]
    async fn registered_identity_reserves_the_data_address_across_tls_changes() {
        let tx = ConfigTx::default();
        let revisions = ConfigTx::default();
        let owner = Uuid::new_v4();
        let topology = topology(&[(owner, "http://data.example.com:9000")]);
        let endpoint = |deployment_id, revision, scheme: &str| SiteAdminEndpoint {
            deployment_id,
            revision: NonZeroU64::new(revision).expect("nonzero revision"),
            data_origin: format!("{scheme}://data.example.com:9000"),
            admin_origin: "https://admin.example.com:9001".into(),
            admin_ca_cert_pem: String::new(),
        };
        save_endpoint_under_lock(&tx, &revisions, &topology, None, 0, endpoint(owner, 1, "http"))
            .await
            .expect("initial registration");
        let original = tx.read_no_lock(ENDPOINTS_PATH).await.expect("registration");
        let floors = stored_revisions(&revisions).await.expect("revisions");
        let conflict = save_endpoint_under_lock(&tx, &revisions, &topology, None, 0, endpoint(Uuid::new_v4(), 1, "https"))
            .await
            .expect_err("a TLS alias does not prove a new owner");
        assert_eq!(conflict.code(), &S3ErrorCode::PreconditionFailed);
        assert_eq!(tx.read_no_lock(ENDPOINTS_PATH).await.expect("unchanged"), original);
        assert_eq!(stored_revisions(&revisions).await.expect("unchanged revisions"), floors);

        save_endpoint_under_lock(&tx, &revisions, &topology, None, 1, endpoint(owner, 2, "https"))
            .await
            .expect("the original owner can upgrade to TLS");
        let bytes = tx.read_no_lock(ENDPOINTS_PATH).await.expect("updated registration");
        RegisteredDataOrigins::from_config(bytes.as_deref()).expect("registry is still readable");
        let updated = decode_endpoints(bytes.as_deref()).expect("verified origins");
        assert_eq!(updated[&owner].revision(), 2);
        assert_eq!(updated[&owner].data_origin(), "https://data.example.com:9000");
    }

    #[tokio::test]
    async fn a_new_deployment_takes_an_address_only_after_the_group_let_it_go() {
        const ADDRESS: &str = "https://data.example.com:9000";
        const PLAIN: &str = "http://data.example.com:9000";
        const ELSEWHERE: &str = "https://moved.example.com:9000";
        let (lost, rebuilt) = (Uuid::new_v4(), Uuid::new_v4());
        let endpoint = |deployment_id, revision| SiteAdminEndpoint {
            deployment_id,
            revision: NonZeroU64::new(revision).expect("nonzero revision"),
            data_origin: ADDRESS.into(),
            admin_origin: "https://admin.example.com:9001".into(),
            admin_ca_cert_pem: String::new(),
        };
        let original_peers = group(&[(lost, ADDRESS)]);
        let decommission = decommissioning(original_peers.clone());
        // A lost site never confirms this removal, which stays recorded until the next add.
        let unconfirmed_removal = SiteReplicationState {
            pending_remove: Some(PendingRemove {
                original_peers,
                ..Default::default()
            }),
            ..Default::default()
        };
        for (case, registered, topology, local, allowed) in [
            ("member", true, topology(&[(lost, ADDRESS)]), None, false),
            ("member without a registration", false, topology(&[(lost, ADDRESS)]), None, false),
            ("unregistered member without TLS", false, topology(&[(lost, PLAIN)]), None, false),
            ("member that is moving away", true, topology(&[(lost, ELSEWHERE)]), None, false),
            ("pending decommission", true, decommission, None, false),
            ("this site outside a group", true, SiteReplicationState::default(), Some(lost), false),
            ("unconfirmed removal", true, unconfirmed_removal, None, true),
            ("removed", true, SiteReplicationState::default(), None, true),
        ] {
            let (tx, revisions) = (ConfigTx::default(), ConfigTx::default());
            if registered {
                save_endpoint_under_lock(&tx, &revisions, &topology, local, 0, endpoint(lost, 1))
                    .await
                    .expect(case);
            }
            let before = (tx.0.lock().await.clone(), revisions.0.lock().await.clone());
            let result = save_endpoint_under_lock(&tx, &revisions, &topology, local, 0, endpoint(rebuilt, 1)).await;
            let after = (tx.0.lock().await.clone(), revisions.0.lock().await.clone());
            if allowed {
                result.expect(case);
                let bindings = checked_endpoints(after.0.as_deref(), after.1.as_deref()).expect("no orphaned floor");
                assert!(bindings.keys().eq([&rebuilt]), "{case}");
            } else {
                assert_eq!(result.expect_err(case).code(), &S3ErrorCode::PreconditionFailed, "{case}");
                assert_eq!(after, before, "{case}");
            }
        }
    }

    #[tokio::test]
    async fn an_interrupted_replacement_can_be_repeated() {
        let (lost, rebuilt, rebuilt_again) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let topology = SiteReplicationState::default();
        let endpoint = |deployment_id, revision| SiteAdminEndpoint {
            deployment_id,
            revision: NonZeroU64::new(revision).expect("nonzero revision"),
            data_origin: "https://data.example.com:9000".into(),
            admin_origin: "https://admin.example.com:9001".into(),
            admin_ca_cert_pem: String::new(),
        };
        // The site may even be rebuilt once more before anybody repeats the request.
        for (next, reserved) in [(rebuilt, 1), (rebuilt_again, 0)] {
            let (tx, revisions) = (ConfigTx::default(), ConfigTx::default());
            save_endpoint_under_lock(&tx, &revisions, &topology, None, 0, endpoint(lost, 1))
                .await
                .expect("register");
            // The revision is reserved first, then the registry write fails.
            tx.1.store(true, Ordering::Relaxed);
            save_endpoint_under_lock(&tx, &revisions, &topology, None, 0, endpoint(rebuilt, 1))
                .await
                .expect_err("interrupted replacement");
            tx.1.store(false, Ordering::Relaxed);
            let floor = revisions.0.lock().await.clone();
            assert!(checked_endpoints(tx.0.lock().await.as_deref(), floor.as_deref()).is_err());
            save_endpoint_under_lock(&tx, &revisions, &topology, None, reserved, endpoint(next, reserved + 1))
                .await
                .expect("repeat from the reserved revision");
            let registry = tx.0.lock().await.clone();
            let floor = revisions.0.lock().await.clone();
            let bindings = checked_endpoints(registry.as_deref(), floor.as_deref()).expect("complete registry");
            assert!(bindings.keys().eq([&next]));
            assert_eq!(bindings[&next].revision(), reserved + 1);
        }
    }

    #[tokio::test]
    async fn a_lost_registry_still_fails_closed_for_the_group_and_this_site() {
        let (local, member, leaving) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let (stranger, joining) = (Uuid::new_v4(), Uuid::new_v4());
        let topology = SiteReplicationState {
            peers: group(&[(member, "https://member.example.com")]),
            ..decommissioning(group(&[(leaving, "https://leaving.example.com")]))
        };
        let (tx, revisions) = (ConfigTx::default(), ConfigTx::default());
        *revisions.0.lock().await =
            Some(serde_json::to_vec(&BTreeMap::from([(local, 1), (member, 1), (leaving, 1), (stranger, 1)])).expect("floors"));
        let endpoint = SiteAdminEndpoint {
            deployment_id: joining,
            revision: NonZeroU64::MIN,
            data_origin: "https://joining.example.com".into(),
            admin_origin: "https://admin-joining.example.com".into(),
            admin_ca_cert_pem: String::new(),
        };
        save_endpoint_under_lock(&tx, &revisions, &topology, Some(local), 0, endpoint)
            .await
            .expect("register");
        let floors = stored_revisions(&revisions).await.expect("floors");
        assert_eq!(
            floors.into_keys().collect::<BTreeSet<_>>(),
            BTreeSet::from([local, member, leaving, joining])
        );
    }

    #[tokio::test]
    async fn persists_both_origins_and_fences_stale_updates() {
        let tx = ConfigTx::default();
        let revisions = ConfigTx::default();
        let deployment_id = Uuid::new_v4();
        let peer = PeerInfo {
            deployment_id: deployment_id.to_string(),
            endpoint: "https://data.example.com:9000".into(),
            ..Default::default()
        };
        let topology = topology(&[(deployment_id, &peer.endpoint)]);
        let endpoint = |revision, admin_origin: &str| SiteAdminEndpoint {
            deployment_id,
            revision: NonZeroU64::new(revision).expect("nonzero fixture revision"),
            data_origin: peer.endpoint.clone(),
            admin_origin: admin_origin.into(),
            admin_ca_cert_pem: String::new(),
        };
        assert!(decode_endpoints(None).expect("legacy registration is absent").is_empty());
        save_endpoint_under_lock(&tx, &revisions, &topology, None, 0, endpoint(1, "https://admin.example.com:9001"))
            .await
            .expect("save initial registration");
        let stale = save_endpoint_under_lock(&tx, &revisions, &topology, None, 0, endpoint(1, "https://other.example.com:9001"))
            .await
            .expect_err("stale registration must fail");
        assert_eq!(stale.code(), &S3ErrorCode::PreconditionFailed);

        let bytes = tx.read_no_lock(ENDPOINTS_PATH).await.expect("read persisted bytes");
        let stored = decode_endpoints(bytes.as_deref())
            .expect("decode persisted bytes")
            .remove(&deployment_id)
            .expect("registration was persisted");
        assert_eq!(stored.revision(), 1);
        assert_eq!(
            stored.admin_connection(&peer).expect("management connection").endpoint(),
            "https://admin.example.com:9001"
        );
        assert_eq!(
            PeerConnection::try_from(&peer).expect("data connection").endpoint(),
            "https://data.example.com:9000"
        );

        let conflicting = SiteAdminEndpoint {
            deployment_id: Uuid::new_v4(),
            ..endpoint(1, "https://elsewhere.example.com:9001")
        };
        assert_eq!(
            save_endpoint_under_lock(&tx, &revisions, &topology, None, 0, conflicting)
                .await
                .unwrap_err()
                .code(),
            &S3ErrorCode::PreconditionFailed
        );
        let wrong_peer = PeerInfo {
            deployment_id: Uuid::new_v4().to_string(),
            ..peer.clone()
        };
        assert_eq!(
            stored
                .admin_connection(&wrong_peer)
                .expect_err("deployment ID changed")
                .code(),
            &S3ErrorCode::PreconditionFailed
        );
        let changed = PeerInfo {
            endpoint: "https://new-data.example.com:9000".into(),
            ..peer
        };
        assert_eq!(
            stored.admin_connection(&changed).expect_err("data address changed").code(),
            &S3ErrorCode::PreconditionFailed
        );
    }
}
