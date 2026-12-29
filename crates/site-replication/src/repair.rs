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

use super::*;
use futures::FutureExt as _;
use rustfs_s3_types::s3_error;

pub const SITE_REPLICATION_REPAIR_STATE_PATH: &str = "config/site-replication/repair-state.json";

// A pre-v5 process rewriting its own history must not discard caller bindings.
pub const SITE_REPLICATION_SCOPED_REPAIR_PATH: &str = "config/site-replication/repair-v5-state.json";
pub const SITE_REPLICATION_REPAIR_EXECUTION_LOCK_PATH: &str = "config/site-replication/repair-execution.lock";

pub const SITE_REPLICATION_REPAIR_OPERATION_LIMIT: usize = 32;

pub const SITE_REPLICATION_REPAIR_IAM_FAMILY: &str = "iam";

pub const SITE_REPLICATION_REPAIR_BUCKET_FAMILY: &str = "bucket";

pub const SITE_REPLICATION_REPAIR_BUCKET_METADATA_FAMILY: &str = "bucket-metadata";

pub const SITE_REPLICATION_REPAIR_REPLICATION_FAMILY: &str = "replication";

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SiteReplicationRepairState {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub operations: BTreeMap<String, SiteReplicationRepairOperation>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SiteReplicationRepairOperation {
    pub operation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding: Option<SiteRepairBinding>,
    pub preflight_token: String,
    pub plan_token: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub sites: BTreeMap<String, SiteReplicationRepairSiteStatus>,
    #[serde(default, with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    pub created_at: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SiteReplicationRepairSiteStatus {
    pub deployment_id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub families: BTreeMap<String, SiteReplicationRepairFamilyStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SiteReplicationRepairFamilyStatus {
    pub planned: usize,
    pub succeeded: usize,
    pub failed: usize,
    /// Those of `failed` that have no task and are not in `planned`: buckets whose metadata this site could not read.
    #[serde(default)]
    pub left_out: usize,
    #[serde(default)]
    pub retry_events: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tasks: Vec<SiteReplicationRepairTaskStatus>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SiteReplicationRepairTaskStatus {
    pub task_id: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SiteReplicationRepairRequest {
    pub mode: SiteReplicationRepairMode,
    #[serde(default)]
    pub preflight_token: Option<String>,
    #[serde(default)]
    pub operation_id: Option<String>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum SiteReplicationRepairMode {
    DryRun,
    Execute,
}

/// Attribution lives in the same durable record as the task checkpoints.
/// Never persist the caller credential or the request's bucket inventory.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SiteRepairBinding {
    pub deployment: Uuid,
    pub owner: [u8; 32],
    pub request_id: Uuid,
    pub digest: [u8; 32],
    pub bucket_scoped: bool,
}

impl SiteRepairBinding {
    pub fn operation_id(&self) -> Uuid {
        let namespace = Uuid::new_v5(&self.deployment, &self.owner);
        Uuid::new_v5(&namespace, self.request_id.as_bytes())
    }
}

pub struct SiteRepairSelection {
    pub binding: SiteRepairBinding,
    pub sites: BTreeSet<String>,
    pub buckets: Option<BTreeSet<String>>,
}

pub struct ScopedRepairAdmission {
    pub selection: SiteRepairSelection,
    /// Recheck the live caller after waiting for the shared execution lock.
    pub authorize: BoxFuture<'static, S3Result<()>>,
}

pub struct SiteReplicationRepairExecutionRequest {
    pub local_peer: PeerInfo,
    pub preflight_token: String,
    pub operation_id: String,
    pub signing_key: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SiteReplicationRepairPreflight {
    pub mode: &'static str,
    pub status: &'static str,
    pub preflight_token: String,
    pub retry_events: usize,
    pub sites: BTreeMap<String, SiteReplicationRepairSiteStatus>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SiteReplicationRepairOperationResponse {
    pub mode: &'static str,
    pub operation_id: String,
    pub status: String,
    pub sites: BTreeMap<String, SiteReplicationRepairSiteResponse>,
    #[serde(with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    pub created_at: Option<OffsetDateTime>,
    #[serde(with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<OffsetDateTime>,
    #[serde(with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<OffsetDateTime>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SiteReplicationRepairSiteResponse {
    pub deployment_id: String,
    pub name: String,
    pub families: BTreeMap<String, SiteReplicationRepairFamilyResponse>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SiteReplicationRepairFamilyResponse {
    pub planned: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub retry_events: usize,
    pub tasks: Vec<SiteReplicationRepairTaskStatus>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,
}

fn parse_repair_state_result(raw: Result<Option<Vec<u8>>, String>) -> S3Result<SiteReplicationRepairState> {
    match raw {
        Ok(Some(data)) => serde_json::from_slice(&data).map_err(|e| {
            S3Error::with_message(S3ErrorCode::InternalError, format!("invalid site replication repair state: {e}"))
        }),
        Ok(None) => Ok(SiteReplicationRepairState::default()),
        Err(err) => Err(S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("failed to load site replication repair state: {err}"),
        )),
    }
}

fn save_site_replication_repair_state_to_tx<'a>(
    tx: &'a dyn ConfigObjectWriteTx,
    path: &'static str,
    state: &'a SiteReplicationRepairState,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let data = serde_json::to_vec(state)
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize repair state failed: {e}")))?;
        tx.save_no_lock(path, data)
            .await
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("save repair state failed: {e}")))
    })
}

fn map_repair_lock_error(err: ConfigLockError) -> S3Error {
    match err {
        ConfigLockError::NotInit => S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()),
        ConfigLockError::Storage { detail, .. } => {
            S3Error::with_message(S3ErrorCode::InternalError, format!("lock repair state failed: {detail}"))
        }
    }
}

pub fn read_site_replication_repair_state(
    host: &'static dyn SiteReplicationHost,
) -> BoxFuture<'static, S3Result<SiteReplicationRepairState>> {
    read_repair_ledger(host, SITE_REPLICATION_REPAIR_STATE_PATH)
}

pub fn read_scoped_repair_state(
    host: &'static dyn SiteReplicationHost,
) -> BoxFuture<'static, S3Result<SiteReplicationRepairState>> {
    read_repair_ledger(host, SITE_REPLICATION_SCOPED_REPAIR_PATH)
}

fn read_repair_ledger(
    host: &'static dyn SiteReplicationHost,
    path: &'static str,
) -> BoxFuture<'static, S3Result<SiteReplicationRepairState>> {
    Box::pin(async move {
        let op: ConfigReadLockOp = Box::new(move |tx| {
            async move {
                let state = parse_repair_state_result(tx.read_no_lock(path).await)?;
                Ok(Box::new(state) as BoxedAny)
            }
            .boxed()
        });
        let boxed = host
            .with_config_read_lock(path.to_string(), op)
            .await
            .map_err(map_repair_lock_error)??;
        boxed
            .downcast::<SiteReplicationRepairState>()
            .map(|value| *value)
            .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "repair state lock type mismatch"))
    })
}

pub fn update_site_replication_repair_state<T, F>(
    host: &'static dyn SiteReplicationHost,
    update: F,
) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(&mut SiteReplicationRepairState) -> S3Result<T> + Send + 'static,
{
    update_repair_ledger(host, SITE_REPLICATION_REPAIR_STATE_PATH, update)
}

fn update_repair_ledger<T, F>(
    host: &'static dyn SiteReplicationHost,
    path: &'static str,
    update: F,
) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(&mut SiteReplicationRepairState) -> S3Result<T> + Send + 'static,
{
    Box::pin(async move {
        let op: ConfigWriteLockOp = Box::new(move |tx| {
            async move {
                let mut state = parse_repair_state_result(tx.read_no_lock(path).await)?;
                let result = update(&mut state)?;
                save_site_replication_repair_state_to_tx(tx.as_ref(), path, &state).await?;
                Ok(Box::new(result) as BoxedAny)
            }
            .boxed()
        });
        let boxed = host
            .with_config_write_lock(path.to_string(), op)
            .await
            .map_err(map_repair_lock_error)??;
        boxed
            .downcast::<T>()
            .map(|value| *value)
            .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "repair state update type mismatch"))
    })
}

pub enum SiteReplicationRepairTask<'a> {
    Iam(&'a SRIAMItem),
    BucketMake(&'a str),
    BucketMetadata(&'a SRBucketMeta),
    Replication(&'a str),
}

impl SiteReplicationRepairTask<'_> {
    pub fn family(&self) -> &'static str {
        match self {
            Self::Iam(_) => SITE_REPLICATION_REPAIR_IAM_FAMILY,
            Self::BucketMake(_) => SITE_REPLICATION_REPAIR_BUCKET_FAMILY,
            Self::BucketMetadata(_) => SITE_REPLICATION_REPAIR_BUCKET_METADATA_FAMILY,
            Self::Replication(_) => SITE_REPLICATION_REPAIR_REPLICATION_FAMILY,
        }
    }

    pub fn path(&self) -> &str {
        match self {
            Self::Iam(_) => "/rustfs/admin/peer/v5/siteReplication/iamItem",
            Self::BucketMake(path) | Self::Replication(path) => path,
            Self::BucketMetadata(_) => "/rustfs/admin/peer/v5/siteReplication/bucketMetadata",
        }
    }

    pub fn id(&self) -> S3Result<String> {
        let payload = match self {
            Self::Iam(item) => canonical_json_vec(item),
            Self::BucketMake(_) | Self::Replication(_) => serde_json::to_vec(&serde_json::json!({})),
            Self::BucketMetadata(item) => canonical_json_vec(item),
        }
        .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize repair task failed: {err}")))?;
        let mut digest = Sha256::new();
        digest.update(self.family().as_bytes());
        digest.update([0]);
        digest.update(self.path().as_bytes());
        digest.update([0]);
        digest.update(payload);
        Ok(URL_SAFE_NO_PAD.encode_to_string(digest.finalize()))
    }

    // A repair can span several registration changes. Keep the batch pinned
    // to its original revision and let the checkpoint drive the next attempt.
    pub(crate) async fn send_if_current(
        &self,
        host: &'static dyn SiteReplicationHost,
        peer: &PeerInfo,
        transport: &PeerTransport,
        access_key: &str,
        secret_key: &str,
    ) -> S3Result<()> {
        if !send_retry_task_if_peer_current(host, peer, self, transport, access_key, secret_key).await? {
            return Err(s3_error!(PreconditionFailed, "site replication peer changed during repair"));
        }
        Ok(())
    }

    pub fn send<'a>(
        &'a self,
        host: &'static dyn SiteReplicationHost,
        transport: &'a PeerTransport,
        access_key: &'a str,
        secret_key: &'a str,
    ) -> BoxFuture<'a, S3Result<Vec<u8>>> {
        Box::pin(async move {
            match self {
                Self::Iam(item) => {
                    PeerAdminRequest::put(host, &transport.connection, self.path(), access_key)
                        .with_client(&transport.client)
                        .send(secret_key, *item)
                        .await
                }
                Self::BucketMetadata(item) => {
                    PeerAdminRequest::put(host, &transport.connection, self.path(), access_key)
                        .with_client(&transport.client)
                        .send(secret_key, *item)
                        .await
                }
                Self::BucketMake(_) | Self::Replication(_) => {
                    PeerAdminRequest::put(host, &transport.connection, self.path(), access_key)
                        .with_client(&transport.client)
                        .send(secret_key, &serde_json::json!({}))
                        .await
                }
            }
        })
    }
}

pub fn site_replication_repair_tasks(plan: &SiteReplicationBootstrapPlan) -> Vec<(usize, SiteReplicationRepairTask<'_>)> {
    let mut tasks = Vec::with_capacity(
        plan.iam_items.len() + plan.bucket_make_ops.len() + plan.bucket_items.len() + plan.bucket_configure_ops.len(),
    );
    tasks.extend(
        plan.iam_items
            .iter()
            .enumerate()
            .map(|(index, item)| (index, SiteReplicationRepairTask::Iam(item))),
    );
    tasks.extend(
        plan.bucket_make_ops
            .iter()
            .enumerate()
            .map(|(index, path)| (index, SiteReplicationRepairTask::BucketMake(path))),
    );
    tasks.extend(
        plan.bucket_items
            .iter()
            .enumerate()
            .map(|(index, item)| (index, SiteReplicationRepairTask::BucketMetadata(item))),
    );
    tasks.extend(
        plan.bucket_configure_ops
            .iter()
            .enumerate()
            .map(|(index, path)| (index, SiteReplicationRepairTask::Replication(path))),
    );
    tasks
}

pub fn site_replication_repair_plan_token(state: &SiteReplicationState, plan: &SiteReplicationBootstrapPlan) -> S3Result<String> {
    let mut digest = Sha256::new();
    let snapshot = serde_json::to_vec(&(
        &state.name,
        &state.service_account_access_key,
        &state.peers,
        state.updated_at,
        state.sync_state_initialized,
    ))
    .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize repair snapshot failed: {err}")))?;
    digest.update(snapshot);
    for (_, task) in site_replication_repair_tasks(plan) {
        digest.update(task.id()?.as_bytes());
    }
    Ok(URL_SAFE_NO_PAD.encode_to_string(digest.finalize()))
}

pub fn site_replication_repair_preflight_token(
    state: &SiteReplicationState,
    plan: &SiteReplicationBootstrapPlan,
    signing_key: &[u8],
) -> S3Result<String> {
    if signing_key.is_empty() {
        return Err(S3Error::with_message(
            S3ErrorCode::InternalError,
            "repair signing key is empty".to_string(),
        ));
    }
    let mut digest = <Hmac<Sha256> as hmac::digest::KeyInit>::new_from_slice(signing_key)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "invalid repair signing key".to_string()))?;
    digest.update(b"rustfs:site-replication:repair-preflight:v1\0");
    digest.update(site_replication_repair_plan_token(state, plan)?.as_bytes());
    for event in state
        .retry_queue
        .iter()
        .filter(|event| retry_event_replayed_by_bootstrap(event))
    {
        digest.update(event.id.as_bytes());
        digest.update(&[0]);
        digest.update(event.peer_deployment_id.as_bytes());
        digest.update(&[0]);
        digest.update(event.path.as_bytes());
        digest.update(&[0]);
    }
    Ok(URL_SAFE_NO_PAD.encode_to_string(digest.finalize().into_bytes()))
}

pub fn site_replication_repair_task_checkpoint_id(
    signing_key: &[u8],
    peer_deployment_id: &str,
    task: &SiteReplicationRepairTask<'_>,
) -> S3Result<String> {
    let mut digest = <Hmac<Sha256> as hmac::digest::KeyInit>::new_from_slice(signing_key)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "invalid repair signing key".to_string()))?;
    digest.update(b"rustfs:site-replication:repair-task:v1\0");
    digest.update(peer_deployment_id.as_bytes());
    digest.update(&[0]);
    digest.update(task.id()?.as_bytes());
    Ok(URL_SAFE_NO_PAD.encode_to_string(digest.finalize().into_bytes()))
}

pub fn site_replication_repair_sites(
    state: &SiteReplicationState,
    local_peer: &PeerInfo,
    plan: &SiteReplicationBootstrapPlan,
    signing_key: &[u8],
) -> S3Result<BTreeMap<String, SiteReplicationRepairSiteStatus>> {
    repair_sites_for(state, local_peer, plan, signing_key, None)
}

fn repair_sites_for(
    state: &SiteReplicationState,
    local_peer: &PeerInfo,
    plan: &SiteReplicationBootstrapPlan,
    signing_key: &[u8],
    selected: Option<&BTreeSet<String>>,
) -> S3Result<BTreeMap<String, SiteReplicationRepairSiteStatus>> {
    let mut planned = BTreeMap::new();
    let mut family_paths = BTreeMap::<String, BTreeSet<String>>::new();
    for (_, task) in site_replication_repair_tasks(plan) {
        let family = task.family().to_string();
        let family_status = planned
            .entry(task.family().to_string())
            .or_insert_with(SiteReplicationRepairFamilyStatus::default);
        family_status.planned += 1;
        family_paths.entry(family).or_default().insert(task.path().to_string());
    }

    let mut sites = BTreeMap::new();
    for peer in state.peers.values().filter(|peer| {
        peer.deployment_id != local_peer.deployment_id
            && !same_identity_endpoint(&peer.endpoint, &local_peer.endpoint)
            && selected.is_none_or(|ids| ids.contains(&peer.deployment_id))
    }) {
        let mut families = planned.clone();
        for (_, task) in site_replication_repair_tasks(plan) {
            let family = families
                .get_mut(task.family())
                .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "repair task family is missing".to_string()))?;
            family.tasks.push(SiteReplicationRepairTaskStatus {
                task_id: site_replication_repair_task_checkpoint_id(signing_key, &peer.deployment_id, &task)?,
                status: "planned".to_string(),
                error: None,
            });
        }
        for (family, status) in &mut families {
            status.retry_events = state
                .retry_queue
                .iter()
                .filter(|event| {
                    event.peer_deployment_id == peer.deployment_id
                        && retry_event_replayed_by_bootstrap(event)
                        && family_paths.get(family).is_some_and(|paths| paths.contains(&event.path))
                })
                .count();
        }
        sites.insert(
            peer.deployment_id.clone(),
            SiteReplicationRepairSiteStatus {
                deployment_id: peer.deployment_id.clone(),
                name: peer.name.clone(),
                families,
            },
        );
    }
    Ok(sites)
}

/// Resolve a selected bucket directly. A bucket repair never loads IAM
/// credentials or creates checkpoints for any unselected bucket or site.
pub async fn selected_site_repair_plan(
    host: &'static dyn SiteReplicationHost,
    state: &SiteReplicationState,
    local: &PeerInfo,
    selection: &SiteRepairSelection,
    signing_key: &[u8],
) -> S3Result<(SiteReplicationBootstrapPlan, BTreeMap<String, SiteReplicationRepairSiteStatus>)> {
    if !state.enabled()
        || state.removal_pending()
        || state.pending_rotation.is_some()
        || pending_endpoint_refresh(state).is_some()
        || state.service_account_access_key.is_empty()
        || selection.binding.deployment.to_string() != local.deployment_id
        || !state.peers.contains_key(&local.deployment_id)
        || selection.binding.bucket_scoped != selection.buckets.is_some()
        || selection.sites.is_empty()
        || selection.buckets.as_ref().is_some_and(BTreeSet::is_empty)
    {
        return Err(s3_error!(InvalidRequest, "invalid site repair scope or unavailable topology"));
    }
    for id in &selection.sites {
        let peer = state.peers.get(id).ok_or_else(|| s3_error!(NoSuchResource))?;
        if *id == local.deployment_id || peer.deployment_id != *id || same_identity_endpoint(&peer.endpoint, &local.endpoint) {
            return Err(s3_error!(InvalidArgument));
        }
    }
    let plan = if let Some(names) = &selection.buckets {
        let mut info = build_sr_peer_state_info(state, local);
        for name in names {
            let bucket = crate::hooks::site_replication_bucket_info(host, name)
                .await?
                .ok_or_else(|| s3_error!(NoSuchBucket))?;
            info.buckets.insert(name.clone(), bucket);
        }
        site_replication_bootstrap_plan(&info, &SiteReplicationIamCredentials::default())?
    } else {
        let info = build_sr_info(host, state, local).await?;
        build_site_replication_bootstrap_plan(host, &info).await?
    };
    let sites = repair_sites_for(state, local, &plan, signing_key, Some(&selection.sites))?;
    if sites.len() != selection.sites.len() {
        return Err(s3_error!(InvalidRequest));
    }
    Ok((plan, sites))
}

pub fn update_site_replication_repair_task(
    operation: &mut SiteReplicationRepairOperation,
    deployment_id: &str,
    family: &str,
    family_index: usize,
    result: Result<(), &str>,
) -> S3Result<()> {
    let site = operation
        .sites
        .get_mut(deployment_id)
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "repair operation site is missing".to_string()))?;
    let family_status = site
        .families
        .get_mut(family)
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "repair operation family is missing".to_string()))?;
    if family_status.succeeded != family_index {
        return Err(S3Error::with_message(
            S3ErrorCode::InternalError,
            "repair operation task checkpoint is invalid".to_string(),
        ));
    }
    let task_status = family_status.tasks.get_mut(family_index).ok_or_else(|| {
        S3Error::with_message(S3ErrorCode::InternalError, "repair operation task checkpoint is missing".to_string())
    })?;
    family_status.failed = 0;
    family_status.errors.clear();
    match result {
        Ok(()) => {
            family_status.succeeded = family_status.succeeded.saturating_add(1);
            task_status.status = "succeeded".to_string();
            task_status.error = None;
        }
        Err(error) => {
            let error = classify_site_replication_repair_error(error).to_string();
            family_status.failed = 1;
            family_status.errors.push(error.clone());
            task_status.status = "failed".to_string();
            task_status.error = Some(error);
        }
    }
    Ok(())
}

pub fn site_replication_repair_task_pending(
    operation: &SiteReplicationRepairOperation,
    deployment_id: &str,
    family: &str,
    family_index: usize,
) -> S3Result<bool> {
    let site = operation
        .sites
        .get(deployment_id)
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "repair operation site is missing".to_string()))?;
    let family = site
        .families
        .get(family)
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "repair operation family is missing".to_string()))?;
    if family.succeeded > family_index {
        return Ok(false);
    }
    if family.succeeded < family_index {
        return Ok(false);
    }
    Ok(family.failed == 0)
}

pub fn prepare_site_replication_repair_retry(operation: &mut SiteReplicationRepairOperation) {
    for family in operation.sites.values_mut().flat_map(|site| site.families.values_mut()) {
        family.failed = 0;
        family.left_out = 0;
        family.errors.clear();
        for task in &mut family.tasks {
            match task.status.as_str() {
                "succeeded" => task.status = "skipped".to_string(),
                "failed" => {
                    task.status = "planned".to_string();
                    task.error = None;
                }
                _ => {}
            }
        }
    }
}

pub fn classify_site_replication_repair_error(error: &str) -> &'static str {
    let error = error.to_ascii_lowercase();
    if error.contains("accessdenied")
        || error.contains("signaturedoesnotmatch")
        || error.contains("unauthorized")
        || error.contains("forbidden")
        || error.contains("401")
        || error.contains("403")
    {
        "authorization-failed"
    } else if error.contains("timeout") {
        "remote-timeout"
    } else if error.contains("dns") {
        "remote-dns-failed"
    } else if error.contains("tls") || error.contains("certificate") {
        "remote-tls-failed"
    } else if error.contains("connect") {
        "remote-connect-failed"
    } else {
        "remote-operation-failed"
    }
}

pub fn summarize_site_replication_repair_operation(operation: &mut SiteReplicationRepairOperation) {
    let failed = operation
        .sites
        .values()
        .flat_map(|site| site.families.values())
        .any(|family| family.failed > 0);
    let complete = operation
        .sites
        .values()
        .all(|site| site.families.values().all(|family| family.succeeded == family.planned));
    operation.status = if complete {
        "success"
    } else if failed {
        "partial"
    } else {
        "running"
    }
    .to_string();
    operation.updated_at = Some(OffsetDateTime::now_utc());
    operation.completed_at = complete.then_some(OffsetDateTime::now_utc());
}

/// A repair cannot send what it cannot read here. It has not succeeded then.
pub fn report_buckets_left_out(operation: &mut SiteReplicationRepairOperation, buckets: &BTreeSet<String>) {
    if buckets.is_empty() {
        return;
    }
    operation.status = "partial".to_string();
    operation.completed_at = None;
    for site in operation.sites.values_mut() {
        let family = site
            .families
            .entry(SITE_REPLICATION_REPAIR_BUCKET_METADATA_FAMILY.to_string())
            .or_default();
        family.failed += buckets.len();
        family.left_out += buckets.len();
        let unreadable = buckets
            .iter()
            .take(10)
            .map(|bucket| format!("bucket metadata cannot be read: {bucket}"));
        family.errors.extend(unreadable);
    }
}

/// The entries for many buckets that `operation` makes up for: those of every peer that has received
/// all tasks of a repair that was not limited to some buckets.
pub(crate) fn repaired_bucket_entries<'a>(
    state: &'a SiteReplicationState,
    operation: &SiteReplicationRepairOperation,
) -> Vec<(&'a PeerInfo, &'a SiteReplicationRetryEvent)> {
    if operation.binding.as_ref().is_some_and(|binding| binding.bucket_scoped) {
        return Vec::new();
    }
    let delivered = |site: &SiteReplicationRepairSiteStatus| {
        site.families
            .values()
            .all(|family| family.failed == 0 && family.succeeded == family.planned)
    };
    operation
        .sites
        .iter()
        .filter(|(_, site)| delivered(site))
        .filter_map(|(deployment_id, _)| state.peers.get(deployment_id))
        .flat_map(|peer| {
            state
                .retry_queue
                .iter()
                .filter(|event| {
                    retry_event_matches(event, peer, SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH)
                        || retry_event_matches(event, peer, SITE_REPLICATION_RETRY_UNKNOWN_BUCKETS_PATH)
                })
                .map(move |event| (peer, event))
        })
        .collect()
}

pub fn site_replication_repair_operation_response(
    operation: &SiteReplicationRepairOperation,
) -> SiteReplicationRepairOperationResponse {
    SiteReplicationRepairOperationResponse {
        mode: "execute",
        operation_id: operation.operation_id.clone(),
        status: operation.status.clone(),
        sites: operation
            .sites
            .iter()
            .map(|(deployment_id, site)| {
                (
                    deployment_id.clone(),
                    SiteReplicationRepairSiteResponse {
                        deployment_id: site.deployment_id.clone(),
                        name: site.name.clone(),
                        families: site
                            .families
                            .iter()
                            .map(|(family, status)| {
                                (
                                    family.clone(),
                                    SiteReplicationRepairFamilyResponse {
                                        planned: status.planned,
                                        succeeded: status.succeeded,
                                        failed: status.failed,
                                        retry_events: status.retry_events,
                                        tasks: status.tasks.clone(),
                                        errors: status.errors.clone(),
                                    },
                                )
                            })
                            .collect(),
                    },
                )
            })
            .collect(),
        created_at: operation.created_at,
        updated_at: operation.updated_at,
        completed_at: operation.completed_at,
    }
}

pub fn prune_site_replication_repair_operations(operations: &mut BTreeMap<String, SiteReplicationRepairOperation>) {
    while operations.len() > SITE_REPLICATION_REPAIR_OPERATION_LIMIT {
        let Some(oldest) = operations
            .iter()
            .filter(|(_, operation)| operation.status == "success")
            .min_by_key(|(_, operation)| operation.created_at)
            .map(|(id, _)| id.clone())
        else {
            break;
        };
        operations.remove(&oldest);
    }
}

pub fn persist_site_replication_repair_operation<'a>(
    host: &'static dyn SiteReplicationHost,
    operation: &'a SiteReplicationRepairOperation,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let operation = operation.clone();
        let path = if operation.binding.is_some() {
            SITE_REPLICATION_SCOPED_REPAIR_PATH
        } else {
            SITE_REPLICATION_REPAIR_STATE_PATH
        };
        update_repair_ledger(host, path, move |state| {
            if let Some(existing) = state.operations.get(&operation.operation_id)
                && (existing.binding != operation.binding
                    || !constant_time_eq(&existing.preflight_token, &operation.preflight_token))
            {
                return Err(S3Error::with_message(
                    S3ErrorCode::ClientTokenConflict,
                    "repair operation ID is already bound to a different preflight".to_string(),
                ));
            }
            state.operations.insert(operation.operation_id.clone(), operation);
            prune_site_replication_repair_operations(&mut state.operations);
            Ok(())
        })
        .await
    })
}

pub fn persist_site_replication_repair_task<'a>(
    host: &'static dyn SiteReplicationHost,
    operation: &'a SiteReplicationRepairOperation,
    peer: &'a PeerInfo,
    family: &'a str,
    path: &'a str,
    left_out: bool,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        persist_site_replication_repair_operation(host, operation).await?;
        if operation.binding.as_ref().is_some_and(|binding| binding.bucket_scoped) {
            // Retry entries may coalesce many buckets into one peer-level
            // snapshot. A scoped repair cannot settle or expand that queue.
            return Ok(());
        }

        let family_status = operation
            .sites
            .get(&peer.deployment_id)
            .and_then(|site| site.families.get(family))
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "repair task status is missing".to_string()))?;
        let failure = (family_status.failed > 0).then(|| {
            family_status
                .errors
                .first()
                .cloned()
                .unwrap_or_else(|| "remote-operation-failed".to_string())
        });
        let peer = peer.clone();
        let path = path.to_string();
        update_site_replication_state(host, move |state| {
            match failure.as_deref() {
                Some(error) => {
                    upsert_site_replication_retry_event(&mut state.retry_queue, &peer, &path, error, None)?;
                }
                None => {
                    settle_repaired_site_replication_retry_events(state, &peer, &path, left_out);
                }
            }
            Ok(())
        })
        .await
    })
}

pub fn admit_site_replication_repair_operation(
    repair_state: &mut SiteReplicationRepairState,
    operation_id: String,
    supplied_token: &str,
    candidate: SiteReplicationRepairOperation,
) -> S3Result<SiteReplicationRepairOperation> {
    if let Some(existing) = repair_state.operations.get(&operation_id) {
        if existing.binding != candidate.binding {
            return Err(s3_error!(ClientTokenConflict, "repair request identity changed"));
        }
        if !constant_time_eq(&existing.preflight_token, supplied_token) {
            return Err(S3Error::with_message(
                S3ErrorCode::ClientTokenConflict,
                "repair operation ID is already bound to a different preflight".to_string(),
            ));
        }
        if !constant_time_eq(&existing.plan_token, &candidate.plan_token) {
            return Err(S3Error::with_message(
                S3ErrorCode::PreconditionFailed,
                "site replication repair plan changed after partial execution".to_string(),
            ));
        }
        return Ok(existing.clone());
    }
    if repair_state
        .operations
        .values()
        .any(|operation| operation.status == "running")
    {
        return Err(S3Error::with_message(
            S3ErrorCode::ClientTokenConflict,
            "another site replication repair is active".to_string(),
        ));
    }
    if candidate.binding.is_some() {
        let now = OffsetDateTime::now_utc();
        repair_state
            .operations
            .retain(|_, op| op.binding.is_none() || op.completed_at.is_none_or(|end| now - end < time::Duration::days(30)));
        if repair_state.operations.values().filter(|op| op.binding.is_some()).count() >= SITE_REPLICATION_REPAIR_OPERATION_LIMIT {
            return Err(s3_error!(ServiceUnavailable, "the scoped repair ledger is full"));
        }
    }
    repair_state.operations.insert(operation_id, candidate.clone());
    prune_site_replication_repair_operations(&mut repair_state.operations);
    Ok(candidate)
}

pub fn execute_site_replication_repair(
    host: &'static dyn SiteReplicationHost,
    request: SiteReplicationRepairExecutionRequest,
) -> BoxFuture<'static, S3Result<(StatusCode, HeaderMap, rustfs_s3_types::Body)>> {
    execute_site_repair_selection(host, request, None)
}

pub fn execute_site_repair_selection(
    host: &'static dyn SiteReplicationHost,
    request: SiteReplicationRepairExecutionRequest,
    selection: Option<ScopedRepairAdmission>,
) -> BoxFuture<'static, S3Result<(StatusCode, HeaderMap, rustfs_s3_types::Body)>> {
    Box::pin(async move {
        if !host.is_storage_ready() {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        }
        let read_op: ConfigReadLockOp = Box::new(move |_read_tx| {
            async move {
                let write_op: ConfigWriteLockOp = Box::new(move |_write_tx| {
                    async move {
                        let resp = execute_selected_repair_locked(host, request, selection).await?;
                        Ok(Box::new(resp) as BoxedAny)
                    }
                    .boxed()
                });
                let boxed = host
                    .with_config_write_lock(SITE_REPLICATION_REPAIR_EXECUTION_LOCK_PATH.to_string(), write_op)
                    .await
                    .map_err(|_| {
                        S3Error::with_message(
                            S3ErrorCode::ClientTokenConflict,
                            "another site replication repair is active".to_string(),
                        )
                    })??;
                Ok(boxed)
            }
            .boxed()
        });
        let boxed = host
            .with_config_read_lock(SITE_REMOVE_V2_ADMISSION_LOCK.to_string(), read_op)
            .await
            .map_err(|_| s3_error!(ClientTokenConflict, "site decommission admission is unavailable"))??;
        boxed
            .downcast::<(StatusCode, HeaderMap, rustfs_s3_types::Body)>()
            .map(|value| *value)
            .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "repair execution lock type mismatch"))
    })
}

pub fn execute_site_replication_repair_locked(
    host: &'static dyn SiteReplicationHost,
    request: SiteReplicationRepairExecutionRequest,
) -> BoxFuture<'static, S3Result<(StatusCode, HeaderMap, rustfs_s3_types::Body)>> {
    execute_selected_repair_locked(host, request, None)
}

// A durable checkpoint can still have pending siblings. Only the final
// summary may advertise a terminal v5 result to concurrent readers.
fn checkpoint_progress(operation: &mut SiteReplicationRepairOperation) {
    if operation.binding.is_some() {
        operation.updated_at = Some(OffsetDateTime::now_utc());
    } else {
        summarize_site_replication_repair_operation(operation);
    }
}

fn execute_selected_repair_locked(
    host: &'static dyn SiteReplicationHost,
    mut request: SiteReplicationRepairExecutionRequest,
    selection: Option<ScopedRepairAdmission>,
) -> BoxFuture<'static, S3Result<(StatusCode, HeaderMap, rustfs_s3_types::Body)>> {
    Box::pin(async move {
        let state = load_site_replication_state(host).await?;
        if state.pending_remove_v2.is_some() || !state.enabled() || state.service_account_access_key.is_empty() {
            return Err(s3_error!(InvalidRequest, "site replication is not configured"));
        }
        let (path, other) = if selection.is_some() {
            (SITE_REPLICATION_SCOPED_REPAIR_PATH, SITE_REPLICATION_REPAIR_STATE_PATH)
        } else {
            (SITE_REPLICATION_REPAIR_STATE_PATH, SITE_REPLICATION_SCOPED_REPAIR_PATH)
        };
        // The two ledgers still share the execution lock and operation namespace.
        let other_state = read_repair_ledger(host, other).await?;
        if other_state.operations.contains_key(&request.operation_id)
            || other_state.operations.values().any(|op| op.status == "running")
        {
            return Err(s3_error!(ClientTokenConflict, "a repair in another scope conflicts with this request"));
        }
        let repair_state = read_repair_ledger(host, path).await?;
        let (selection, authorize) = match selection {
            Some(admission) => (Some(admission.selection), Some(admission.authorize)),
            None => (None, None),
        };
        let binding = selection.as_ref().map(|scope| scope.binding.clone());
        if let Some(existing) = repair_state.operations.get(&request.operation_id) {
            if existing.binding != binding {
                return Err(s3_error!(ClientTokenConflict, "repair request identity changed"));
            }
            if binding.is_some() && existing.status == "success" {
                return json_response(StatusCode::OK, &site_replication_repair_operation_response(existing));
            }
        }
        let (plan, sites) = if let Some(scope) = &selection {
            if scope.binding.operation_id().to_string() != request.operation_id {
                return Err(s3_error!(InvalidArgument));
            }
            request.local_peer = state
                .peers
                .get(&scope.binding.deployment.to_string())
                .ok_or_else(|| s3_error!(InvalidRequest))?
                .clone();
            selected_site_repair_plan(host, &state, &request.local_peer, scope, request.signing_key.as_bytes()).await?
        } else {
            let info = build_sr_info(host, &state, &request.local_peer).await?;
            let plan = build_site_replication_bootstrap_plan(host, &info).await?;
            let sites = site_replication_repair_sites(&state, &request.local_peer, &plan, request.signing_key.as_bytes())?;
            (plan, sites)
        };
        let plan_token = site_replication_repair_plan_token(&state, &plan)?;
        let preflight_token = site_replication_repair_preflight_token(&state, &plan, request.signing_key.as_bytes())?;
        if binding.is_some() {
            // v5 binds the request identity and resolves its own preflight
            // under the same execution lock. Retrying never widens the plan.
            request.preflight_token = repair_state
                .operations
                .get(&request.operation_id)
                .map_or_else(|| preflight_token.clone(), |existing| existing.preflight_token.clone());
        }
        if let Some(existing) = repair_state.operations.get(&request.operation_id) {
            if !constant_time_eq(&existing.preflight_token, &request.preflight_token) {
                return Err(S3Error::with_message(
                    S3ErrorCode::ClientTokenConflict,
                    "repair operation ID is already bound to a different preflight".to_string(),
                ));
            }
            if existing.status == "success" {
                return json_response(StatusCode::OK, &site_replication_repair_operation_response(existing));
            }
            if !constant_time_eq(&existing.plan_token, &plan_token) {
                return Err(S3Error::with_message(
                    S3ErrorCode::PreconditionFailed,
                    "site replication repair plan changed after partial execution".to_string(),
                ));
            }
        } else if !constant_time_eq(&request.preflight_token, &preflight_token) {
            return Err(S3Error::with_message(
                S3ErrorCode::PreconditionFailed,
                "site replication repair preflight is stale".to_string(),
            ));
        }

        let scoped = binding.is_some();
        let mut attempted = repair_state
            .operations
            .get(&request.operation_id)
            .is_some_and(|op| op.status != "failed");
        // Resolve prerequisites before creating a potentially unresumable claim.
        let service_account_secret_key = site_replicator_service_account_secret(host, &state.service_account_access_key).await?;
        if let Some(check) = authorize {
            check.await?;
        }
        let now = OffsetDateTime::now_utc();
        let candidate = SiteReplicationRepairOperation {
            operation_id: request.operation_id.clone(),
            binding,
            preflight_token,
            plan_token,
            status: "running".to_string(),
            sites,
            created_at: Some(now),
            updated_at: Some(now),
            completed_at: None,
        };
        let supplied_token = request.preflight_token;
        let operation_id = request.operation_id;
        let mut operation = update_repair_ledger(host, path, move |repair_state| {
            admit_site_replication_repair_operation(repair_state, operation_id, &supplied_token, candidate)
        })
        .await?;
        if operation.status == "success" {
            return json_response(StatusCode::OK, &site_replication_repair_operation_response(&operation));
        }

        prepare_site_replication_repair_retry(&mut operation);
        operation.status = "running".to_string();
        operation.completed_at = None;
        operation.updated_at = Some(OffsetDateTime::now_utc());
        persist_site_replication_repair_operation(host, &operation).await?;

        let tasks = site_replication_repair_tasks(&plan);
        let left_out = !plan.unreadable_buckets.is_empty();
        for peer in state.peers.values().filter(|peer| {
            peer.deployment_id != request.local_peer.deployment_id
                && !same_identity_endpoint(&peer.endpoint, &request.local_peer.endpoint)
        }) {
            if operation
                .sites
                .get(&peer.deployment_id)
                .is_none_or(|site| site.families.values().all(|family| family.succeeded == family.planned))
            {
                continue;
            }
            let verified =
                PeerTransport::for_replay(host, peer, &state.service_account_access_key, &service_account_secret_key).await;
            let transport = match verified {
                Ok(transport) => transport,
                Err(err) => {
                    let error = err.to_string();
                    for (family_index, task) in &tasks {
                        if !site_replication_repair_task_pending(&operation, &peer.deployment_id, task.family(), *family_index)? {
                            continue;
                        }
                        update_site_replication_repair_task(
                            &mut operation,
                            &peer.deployment_id,
                            task.family(),
                            *family_index,
                            Err(&error),
                        )?;
                        checkpoint_progress(&mut operation);
                        persist_site_replication_repair_task(host, &operation, peer, task.family(), task.path(), left_out)
                            .await?;
                    }
                    continue;
                }
            };

            for (family_index, task) in &tasks {
                if !site_replication_repair_task_pending(&operation, &peer.deployment_id, task.family(), *family_index)? {
                    continue;
                }
                attempted = true;
                let result = task
                    .send_if_current(host, peer, &transport, &state.service_account_access_key, &service_account_secret_key)
                    .await;
                let error = result.err().map(|err| err.to_string());
                update_site_replication_repair_task(
                    &mut operation,
                    &peer.deployment_id,
                    task.family(),
                    *family_index,
                    match error.as_deref() {
                        Some(error) => Err(error),
                        None => Ok(()),
                    },
                )?;
                checkpoint_progress(&mut operation);
                persist_site_replication_repair_task(host, &operation, peer, task.family(), task.path(), left_out).await?;
            }
        }

        summarize_site_replication_repair_operation(&mut operation);
        report_buckets_left_out(&mut operation, &plan.unreadable_buckets);
        for (peer, event) in repaired_bucket_entries(&state, &operation) {
            // An entry that has changed since the state was read owes the peer more than was sent.
            dequeue_observed_site_replication_retry_event(host, peer, event).await;
        }
        if scoped && operation.status == "partial" {
            // The ordinary retry queue owns unfiltered failures. A bucket-only
            // request that never reached a peer has no such side effect.
            if !attempted && operation.binding.as_ref().is_some_and(|binding| binding.bucket_scoped) {
                operation.status = "failed".to_owned();
            }
            operation.completed_at = operation.updated_at;
        }
        persist_site_replication_repair_operation(host, &operation).await?;
        json_response(StatusCode::OK, &site_replication_repair_operation_response(&operation))
    })
}

#[cfg(test)]
mod scoped_tests {
    use super::*;

    fn receipt() -> SiteReplicationRepairOperation {
        let binding = SiteRepairBinding {
            deployment: Uuid::new_v4(),
            owner: [1; 32],
            request_id: Uuid::new_v4(),
            digest: [2; 32],
            bucket_scoped: true,
        };
        SiteReplicationRepairOperation {
            operation_id: binding.operation_id().to_string(),
            binding: Some(binding),
            preflight_token: "approval".into(),
            plan_token: "plan".into(),
            status: "success".into(),
            completed_at: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        }
    }

    #[test]
    fn scoped_checkpoints_exclude_unselected_peers_and_bucket_only_plans_omit_iam() {
        let mut state = SiteReplicationState::default();
        for id in ["local", "east", "west"] {
            state.peers.insert(
                id.to_owned(),
                PeerInfo {
                    deployment_id: id.to_owned(),
                    endpoint: format!("https://{id}.example.com"),
                    ..Default::default()
                },
            );
        }
        let local = &state.peers["local"];
        let mut info = build_sr_peer_state_info(&state, local);
        info.buckets.insert(
            "photos".into(),
            SRBucketInfo {
                bucket: "photos".into(),
                created_at: Some(OffsetDateTime::UNIX_EPOCH),
                ..Default::default()
            },
        );
        let plan = site_replication_bootstrap_plan(&info, &SiteReplicationIamCredentials::default()).unwrap();
        assert!(plan.iam_items.is_empty());
        assert_eq!(plan.bucket_make_ops.len(), 1);
        assert!(plan.bucket_make_ops[0].contains("createdAt="));
        let sites = repair_sites_for(&state, local, &plan, b"test-signing-key", Some(&BTreeSet::from(["east".into()]))).unwrap();
        assert_eq!(sites.len(), 1);
        let families = &sites["east"].families;
        assert!(!families.contains_key(SITE_REPLICATION_REPAIR_IAM_FAMILY));
        assert_eq!(families[SITE_REPLICATION_REPAIR_BUCKET_FAMILY].planned, 1);
        assert_eq!(families[SITE_REPLICATION_REPAIR_REPLICATION_FAMILY].planned, 1);
        assert_eq!(
            site_replication_repair_sites(&state, local, &plan, b"test-signing-key")
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn scoped_repair_cannot_be_resumed_as_a_legacy_or_changed_request() {
        let operation = receipt();
        let id = operation.operation_id.clone();
        let mut state = SiteReplicationRepairState {
            operations: BTreeMap::from([(id.clone(), operation.clone())]),
        };
        let before = serde_json::to_vec(&state).unwrap();
        let mut changed = operation.clone();
        changed.binding.as_mut().unwrap().digest = [3; 32];
        let mut legacy = operation.clone();
        legacy.binding = None;
        assert!(serde_json::to_value(&legacy).unwrap().get("binding").is_none());
        for invalid in [changed, legacy] {
            let result = admit_site_replication_repair_operation(&mut state, id.clone(), "approval", invalid);
            assert_eq!(result.unwrap_err().code(), &S3ErrorCode::ClientTokenConflict);
        }
        assert_eq!(serde_json::to_vec(&state).unwrap(), before);
        let restored: SiteReplicationRepairState = serde_json::from_slice(&before).unwrap();
        assert_eq!(restored.operations[&id].binding, operation.binding);
    }

    #[test]
    fn scoped_checkpoint_is_not_a_terminal_result_until_the_last_peer() {
        let mut op = receipt();
        op.status = "running".into();
        op.completed_at = None;
        checkpoint_progress(&mut op);
        assert_eq!(op.status, "running");
        assert!(op.completed_at.is_none());
        assert!(op.updated_at.is_some());
        summarize_site_replication_repair_operation(&mut op);
        assert_eq!(op.status, "success");
    }

    #[test]
    fn scoped_repair_history_preserves_unexpired_receipts_and_reclaims_expired_slots() {
        let mut state = SiteReplicationRepairState::default();
        for _ in 0..SITE_REPLICATION_REPAIR_OPERATION_LIMIT {
            let op = receipt();
            state.operations.insert(op.operation_id.clone(), op);
        }
        let next = receipt();
        let id = next.operation_id.clone();
        let err = admit_site_replication_repair_operation(&mut state, id.clone(), "approval", next.clone()).unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::ServiceUnavailable);
        let oldest = state.operations.keys().next().unwrap().clone();
        state.operations.get_mut(&oldest).unwrap().completed_at = Some(OffsetDateTime::UNIX_EPOCH);
        admit_site_replication_repair_operation(&mut state, id.clone(), "approval", next).unwrap();
        assert_eq!(state.operations.len(), SITE_REPLICATION_REPAIR_OPERATION_LIMIT);
        assert!(state.operations.contains_key(&id));
        assert!(!state.operations.contains_key(&oldest));
    }
}
