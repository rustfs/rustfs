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
    state: &'a SiteReplicationRepairState,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let data = serde_json::to_vec(state)
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize repair state failed: {e}")))?;
        tx.save_no_lock(SITE_REPLICATION_REPAIR_STATE_PATH, data)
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
    Box::pin(async move {
        let op: ConfigReadLockOp = Box::new(move |tx| {
            async move {
                let state = parse_repair_state_result(tx.read_no_lock(SITE_REPLICATION_REPAIR_STATE_PATH).await)?;
                Ok(Box::new(state) as BoxedAny)
            }
            .boxed()
        });
        let boxed = host
            .with_config_read_lock(SITE_REPLICATION_REPAIR_STATE_PATH.to_string(), op)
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
    Box::pin(async move {
        let op: ConfigWriteLockOp = Box::new(move |tx| {
            async move {
                let mut state = parse_repair_state_result(tx.read_no_lock(SITE_REPLICATION_REPAIR_STATE_PATH).await)?;
                let result = update(&mut state)?;
                save_site_replication_repair_state_to_tx(tx.as_ref(), &state).await?;
                Ok(Box::new(result) as BoxedAny)
            }
            .boxed()
        });
        let boxed = host
            .with_config_write_lock(SITE_REPLICATION_REPAIR_STATE_PATH.to_string(), op)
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
            Self::Iam(_) => "/rustfs/admin/v3/site-replication/peer/iam-item",
            Self::BucketMake(path) | Self::Replication(path) => path,
            Self::BucketMetadata(_) => "/rustfs/admin/v3/site-replication/peer/bucket-meta",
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
        peer.deployment_id != local_peer.deployment_id && !same_identity_endpoint(&peer.endpoint, &local_peer.endpoint)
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
        update_site_replication_repair_state(host, move |state| {
            if let Some(existing) = state.operations.get(&operation.operation_id)
                && !constant_time_eq(&existing.preflight_token, &operation.preflight_token)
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
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        persist_site_replication_repair_operation(host, operation).await?;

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
                    dequeue_site_replication_retry_events_including_escalated(&mut state.retry_queue, &peer, &path);
                    // A repair is the operator's accountability transfer for the
                    // possibly-unreplayed deletions too; keeping the records
                    // without their entry would strand them forever (the drain
                    // only visits queued entries).
                    if collapsed_retry_queue_path(&path) == Some(SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH) {
                        clear_iam_deletion_replays_for_peer(state, &peer);
                    }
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
    repair_state.operations.insert(operation_id, candidate.clone());
    prune_site_replication_repair_operations(&mut repair_state.operations);
    Ok(candidate)
}

pub fn execute_site_replication_repair(
    host: &'static dyn SiteReplicationHost,
    request: SiteReplicationRepairExecutionRequest,
) -> BoxFuture<'static, S3Result<(StatusCode, HeaderMap, rustfs_s3_types::Body)>> {
    Box::pin(async move {
        if !host.is_storage_ready() {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        }
        let read_op: ConfigReadLockOp = Box::new(move |_read_tx| {
            async move {
                let write_op: ConfigWriteLockOp = Box::new(move |_write_tx| {
                    async move {
                        let resp = execute_site_replication_repair_locked(host, request).await?;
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
    Box::pin(async move {
        let state = load_site_replication_state(host).await?;
        if state.pending_remove_v2.is_some() || !state.enabled() || state.service_account_access_key.is_empty() {
            return Err(s3_error!(InvalidRequest, "site replication is not configured"));
        }
        let info = build_sr_info(host, &state, &request.local_peer).await?;
        let plan = build_site_replication_bootstrap_plan(host, &info).await?;
        let plan_token = site_replication_repair_plan_token(&state, &plan)?;
        let preflight_token = site_replication_repair_preflight_token(&state, &plan, request.signing_key.as_bytes())?;
        let sites = site_replication_repair_sites(&state, &request.local_peer, &plan, request.signing_key.as_bytes())?;

        let repair_state = read_site_replication_repair_state(host).await?;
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

        let now = OffsetDateTime::now_utc();
        let candidate = SiteReplicationRepairOperation {
            operation_id: request.operation_id.clone(),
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
        let mut operation = update_site_replication_repair_state(host, move |repair_state| {
            admit_site_replication_repair_operation(repair_state, operation_id, &supplied_token, candidate)
        })
        .await?;
        if operation.status == "success" {
            return json_response(StatusCode::OK, &site_replication_repair_operation_response(&operation));
        }

        let service_account_secret_key = site_replicator_service_account_secret(host, &state.service_account_access_key).await?;
        prepare_site_replication_repair_retry(&mut operation);
        operation.status = "running".to_string();
        operation.completed_at = None;
        operation.updated_at = Some(OffsetDateTime::now_utc());
        persist_site_replication_repair_operation(host, &operation).await?;

        let tasks = site_replication_repair_tasks(&plan);
        for peer in state.peers.values().filter(|peer| {
            peer.deployment_id != request.local_peer.deployment_id
                && !same_identity_endpoint(&peer.endpoint, &request.local_peer.endpoint)
        }) {
            if operation
                .sites
                .get(&peer.deployment_id)
                .is_some_and(|site| site.families.values().all(|family| family.succeeded == family.planned))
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
                        summarize_site_replication_repair_operation(&mut operation);
                        persist_site_replication_repair_task(host, &operation, peer, task.family(), task.path()).await?;
                    }
                    continue;
                }
            };

            for (family_index, task) in &tasks {
                if !site_replication_repair_task_pending(&operation, &peer.deployment_id, task.family(), *family_index)? {
                    continue;
                }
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
                summarize_site_replication_repair_operation(&mut operation);
                persist_site_replication_repair_task(host, &operation, peer, task.family(), task.path()).await?;
            }
        }

        summarize_site_replication_repair_operation(&mut operation);
        persist_site_replication_repair_operation(host, &operation).await?;
        json_response(StatusCode::OK, &site_replication_repair_operation_response(&operation))
    })
}
