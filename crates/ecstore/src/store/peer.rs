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
use crate::bucket::utils::has_bad_path_component;
use crate::disk::error::{DiskError, Result as DiskResult};
use crate::disk::{DeleteOptions, Disk, RenameDataGuards, RenameDataResp};
use crate::runtime::instance::{InstanceContext, NamespaceCommitGuard};
use crate::runtime::sources as runtime_sources;
use crate::services::tier::{
    tier::TIER_MUTATION_PEER_RPC_TIMEOUT,
    tier_mutation_peer::{TierMutationPeerOutcome, TierMutationPeerResult, handle_tier_mutation_peer_request},
};
use rustfs_io_metrics::{
    PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_ADMIT, PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_LOCAL_RENAME,
    PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_LOOKUP, PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_OVERHEAD,
    PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_TOTAL,
};
use tracing::{debug, error};

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_DISK_STARTUP: &str = "disk_startup";
const EVENT_LOCAL_DISK_ID_PREWARM_SKIPPED: &str = "local_disk_id_prewarm_skipped";
const EVENT_LOCK_CLIENT_INITIALIZATION_FAILED: &str = "lock_client_initialization_failed";

/// An instance-bound capability for internal writes before ECStore/IAM startup.
/// Its private context and volume checks cannot be replaced by a caller guard.
#[derive(Clone)]
pub struct BootstrapLocalTarget {
    ctx: Arc<InstanceContext>,
}

impl BootstrapLocalTarget {
    pub fn new(ctx: Arc<InstanceContext>) -> Self {
        Self { ctx }
    }

    pub fn is_for_store(&self, store: &ECStore) -> bool {
        Arc::ptr_eq(&self.ctx, &store.ctx)
    }

    pub fn is_startup_formats_ready(&self) -> bool {
        self.ctx.is_startup_formats_ready()
    }

    /// Replay an authenticated Tier Commit on this listener's startup store.
    /// The store becomes eligible only once its pool metadata and local
    /// initialization are complete. The usual durable commit proof still applies.
    ///
    /// Returns `None` when the storage owner is unavailable within the existing
    /// peer RPC budget, or the peer handler outcome once the replay is dispatched.
    pub async fn replay_tier_commit_at_startup(
        &self,
        protocol_version: u32,
        mutation_id: Uuid,
        canonical_payload: &[u8],
    ) -> Option<TierMutationPeerResult<TierMutationPeerOutcome>> {
        let store = tokio::time::timeout(TIER_MUTATION_PEER_RPC_TIMEOUT, self.ctx.wait_for_startup_tier_commit_store())
            .await
            .ok()??;
        Some(
            handle_tier_mutation_peer_request(
                store,
                protocol_version,
                rustfs_protos::TierMutationRpcPhase::Commit,
                mutation_id,
                canonical_payload,
            )
            .await,
        )
    }

    /// Wake the standby pool-join loop immediately once `pool.bin` has been committed.
    pub fn notify_pool_join_wakeup(&self) {
        self.ctx.notify_pool_join_wakeup();
    }

    /// Atomically publish a format control file on this bootstrap instance.
    ///
    /// # Errors
    /// Returns a disk error for an unsupported path, unavailable local endpoint,
    /// publication failure, or failed durability barrier.
    pub fn write_local_format_control<'a>(
        &'a self,
        disk_ref: &'a str,
        path: &'a str,
        data: bytes::Bytes,
    ) -> futures::future::BoxFuture<'a, DiskResult<()>> {
        Box::pin(async move { write_local_format_control_with_ctx(&self.ctx, disk_ref, path, data).await })
    }

    pub async fn rename_local_data(
        &self,
        disk_ref: &str,
        source: (&str, &str),
        fi: &FileInfo,
        destination: (&str, &str),
        scanner_token: Option<Uuid>,
    ) -> DiskResult<RenameDataResp> {
        if scanner_token.is_some() {
            return Err(DiskError::other("bootstrap rename cannot use a scanner publication lease"));
        }
        validate_bootstrap_volume(source.0)?;
        validate_bootstrap_volume(destination.0)?;
        rename_local_data_with_ctx(&self.ctx, disk_ref, source, fi, destination, RenameDataGuards::default()).await
    }

    pub async fn undo_local_write(
        &self,
        disk_ref: &str,
        volume: &str,
        path: &str,
        fi: FileInfo,
        opts: DeleteOptions,
    ) -> DiskResult<()> {
        validate_bootstrap_volume(volume)?;
        undo_local_write_with_ctx(&self.ctx, disk_ref, volume, path, fi, opts).await
    }
}

fn validate_bootstrap_volume(volume: &str) -> DiskResult<()> {
    // Prefix membership alone permits aliases such as .rustfs.sys/../bucket.
    // Validate both raw rename volumes before any disk lookup or admission.
    if has_bad_path_component(volume) || !is_meta_bucketname(volume) {
        return Err(DiskError::FileAccessDenied);
    }
    Ok(())
}

impl ECStore {
    /// Atomically publish a format control file on this storage instance.
    ///
    /// # Errors
    /// Returns a disk error for an unsupported path, unavailable local endpoint,
    /// publication failure, or failed durability barrier.
    pub fn write_local_format_control<'a>(
        &'a self,
        disk_ref: &'a str,
        path: &'a str,
        data: bytes::Bytes,
    ) -> futures::future::BoxFuture<'a, DiskResult<()>> {
        Box::pin(async move { write_local_format_control_with_ctx(&self.ctx, disk_ref, path, data).await })
    }

    /// Resolve a quota lease against this request's captured storage instance.
    pub fn quota_mutation_fence_disk<'a>(&'a self, disk_ref: &'a str) -> futures::future::BoxFuture<'a, DiskResult<DiskStore>> {
        Box::pin(async move {
            let (disk, id) = local_disk_candidate(&self.ctx, disk_ref).await?;
            let _owner = admit_local_disk(&self.ctx, &disk, id, false, None).await?;
            Ok(disk)
        })
    }

    pub fn write_local_metadata_at_incarnation<'a>(
        self: &'a Arc<Self>,
        disk_ref: &'a str,
        target: (&'a str, &'a str),
        fi: FileInfo,
        expected: Uuid,
    ) -> futures::future::BoxFuture<'a, DiskResult<()>> {
        Box::pin(async move {
            if crate::disk::remote_io_admission::active() {
                local_disk_candidate(&self.ctx, disk_ref).await?;
            }
            let disk_ref = disk_ref.to_owned();
            let path = target.1.to_owned();
            self.run_bucket_heal_at_incarnation(target.0, expected, &Default::default(), move |store, volume, _| async move {
                let (disk, id) = match local_disk_candidate(&store.ctx, &disk_ref).await {
                    Ok(candidate) => candidate,
                    Err(err) => return Ok(Err(err)),
                };
                let _owner = match admit_local_disk(&store.ctx, &disk, id, true, Some(&volume)).await {
                    Ok(owner) => owner,
                    Err(err) => return Ok(Err(err)),
                };
                Ok(disk.write_metadata("", &volume, &path, fi).await)
            })
            .await
            .map_err(|error| DiskError::other(error.to_string()))?
        })
    }

    pub fn delete_local_path_at_incarnation<'a>(
        self: &'a Arc<Self>,
        disk_ref: &'a str,
        target: (&'a str, &'a str),
        opts: DeleteOptions,
        expected: Uuid,
    ) -> futures::future::BoxFuture<'a, DiskResult<()>> {
        Box::pin(async move {
            if crate::disk::remote_io_admission::active() {
                local_disk_candidate(&self.ctx, disk_ref).await?;
            }
            let disk_ref = disk_ref.to_owned();
            let path = target.1.to_owned();
            self.run_bucket_heal_at_incarnation(target.0, expected, &Default::default(), move |store, volume, _| async move {
                let (disk, id) = match local_disk_candidate(&store.ctx, &disk_ref).await {
                    Ok(candidate) => candidate,
                    Err(err) => return Ok(Err(err)),
                };
                let owner = match admit_local_disk(&store.ctx, &disk, id, true, Some(&volume)).await {
                    Ok(owner) => owner,
                    Err(err) => return Ok(Err(err)),
                };
                let scope = super::bucket_heal_scope(&volume).ok_or_else(|| StorageError::other("missing bucket heal scope"))?;
                scope.check()?;
                Ok(disk
                    .delete_with_namespace_owner(&volume, &path, opts, Some(Arc::new((scope, owner))))
                    .await)
            })
            .await
            .map_err(|error| DiskError::other(error.to_string()))?
        })
    }

    pub fn delete_local_version_at_incarnation<'a>(
        self: &'a Arc<Self>,
        disk_ref: &'a str,
        target: (&'a str, &'a str),
        fi: FileInfo,
        force_del_marker: bool,
        opts: DeleteOptions,
        expected: Uuid,
    ) -> futures::future::BoxFuture<'a, DiskResult<()>> {
        Box::pin(async move {
            if expected.is_nil()
                || (opts.undo_write && opts.expected_overwrite.is_none() && opts.original_overwrite.is_none())
                || ((opts.expected_overwrite.is_some() || opts.original_overwrite.is_some())
                    && (!opts.undo_write || force_del_marker))
                || self.ctx.lock_manager().is_disabled()
            {
                return Err(DiskError::other("invalid incarnation-bound heal deletion"));
            }
            if crate::disk::remote_io_admission::active() {
                local_disk_candidate(&self.ctx, disk_ref).await?;
            }
            if opts.expected_overwrite.is_some() || opts.original_overwrite.is_some() {
                let disk_ref = disk_ref.to_owned();
                let path = target.1.to_owned();
                return self
                    .run_bucket_heal_at_incarnation(target.0, expected, &Default::default(), move |store, volume, _| async move {
                        let (disk, id) = match local_disk_candidate(&store.ctx, &disk_ref).await {
                            Ok(candidate) => candidate,
                            Err(err) => return Ok(Err(err)),
                        };
                        let owner = match admit_local_disk(&store.ctx, &disk, id, true, Some(&volume)).await {
                            Ok(owner) => owner,
                            Err(err) => return Ok(Err(err)),
                        };
                        let scope = super::bucket_heal_scope(&volume)
                            .ok_or_else(|| StorageError::other("missing overwrite repair scope"))?;
                        scope.check()?;
                        Ok(disk
                            .undo_write_with_namespace_owner(&volume, &path, fi, opts, Some(Arc::new((scope, owner))))
                            .await)
                    })
                    .await
                    .map_err(|error| DiskError::other(error.to_string()))?;
            }
            let fence = Arc::new(
                self.acquire_bucket_incarnation_fence(target.0, expected)
                    .await
                    .map_err(|error| DiskError::other(error.to_string()))?,
            );
            let (disk, id) = local_disk_candidate(&self.ctx, disk_ref).await?;
            let owner = admit_local_disk(&self.ctx, &disk, id, true, Some(target.0)).await?;
            if fence.is_lock_lost() {
                return Err(DiskError::other("bucket heal incarnation fence was lost"));
            }
            disk.delete_version_with_namespace_owner(
                target.0,
                target.1,
                fi,
                force_del_marker,
                opts,
                Some(Arc::new((fence, owner))),
            )
            .await
        })
    }

    /// Target-side admission for an incarnation-bound heal rename. The physical
    /// namespace operations retain the lifecycle owner after RPC cancellation.
    pub fn rename_local_data_at_incarnation<'a>(
        &'a self,
        disk_ref: &'a str,
        source: (&'a str, &'a str),
        fi: &'a FileInfo,
        destination: (&'a str, &'a str),
        expected: Uuid,
    ) -> futures::future::BoxFuture<'a, DiskResult<RenameDataResp>> {
        Box::pin(async move {
            if expected.is_nil() || self.ctx.lock_manager().is_disabled() {
                return Err(DiskError::other(
                    "incarnation-bound rename requires namespace locking and a non-nil identity",
                ));
            }
            let bucket = if destination.0 == RUSTFS_META_BUCKET {
                super::heal::bucket_metadata_owner(destination.1).ok_or(DiskError::FileAccessDenied)?
            } else {
                destination.0
            };
            let guard = Arc::new(
                self.acquire_bucket_incarnation_fence(bucket, expected)
                    .await
                    .map_err(|error| DiskError::other(error.to_string()))?,
            );
            if guard.is_lock_lost() {
                return Err(DiskError::other("bucket heal incarnation fence was lost"));
            }
            let transaction = if destination.0 == RUSTFS_META_BUCKET {
                // The receiver must retain the config fence after an RPC timeout.
                // A delayed request must also reject a newer config in the same
                // bucket incarnation before publishing its older repair payload.
                let transaction =
                    crate::bucket::metadata_sys::acquire_bucket_metadata_transaction_read_lock_in(&self.ctx, bucket)
                        .await
                        .map_err(|error| DiskError::other(error.to_string()))?;
                let (current, _) = self
                    .get_pool_info_for_delete_marker(
                        destination.0,
                        destination.1,
                        &ObjectOptions {
                            no_lock: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(|error| DiskError::other(error.to_string()))?;
                let current = current.object_info;
                if transaction.is_lock_lost()
                    || guard.is_lock_lost()
                    || fi.mod_time.is_none()
                    || current.mod_time != fi.mod_time
                    || current.data_dir != fi.data_dir
                    || current.size != fi.size
                    || current.etag != fi.get_etag()
                {
                    return Err(DiskError::FileAccessDenied);
                }
                Some(transaction)
            } else {
                None
            };
            rename_local_data_with_ctx(
                &self.ctx,
                disk_ref,
                source,
                fi,
                destination,
                RenameDataGuards {
                    external_guard: Some(Arc::new((guard, transaction))),
                    ..Default::default()
                },
            )
            .await
        })
    }

    /// Execute on this instance's active local disk through the physical owner.
    /// A verified scanner publication uses the receiver's background disk admission.
    pub async fn rename_local_data(
        &self,
        disk_ref: &str,
        source: (&str, &str),
        fi: &FileInfo,
        destination: (&str, &str),
        scanner_token: Option<Uuid>,
    ) -> DiskResult<RenameDataResp> {
        let external_guard: Option<Arc<dyn Send + Sync>> = if let Some(token) = scanner_token {
            Some(
                self.acquire_scanner_publication_lease_guard_for_rename(token, destination.0, destination.1)
                    .await
                    .map_err(|err| DiskError::other(err.to_string()))? as Arc<dyn Send + Sync>,
            )
        } else {
            None
        };
        let rename = rename_local_data_with_ctx(
            &self.ctx,
            disk_ref,
            source,
            fi,
            destination,
            RenameDataGuards {
                scanner_publication_lease_token: scanner_token,
                external_guard,
                ..Default::default()
            },
        );
        if scanner_token.is_some() {
            crate::disk::with_background_disk_io(tokio_util::sync::CancellationToken::new(), rename).await
        } else {
            rename.await
        }
    }

    /// Recovery stays bound to this admitted instance even after RPC cancellation.
    pub fn recover_local_multipart_source<'a>(
        &'a self,
        disk_ref: &'a str,
        request: crate::disk::multipart_source::MultipartSourceRequest,
    ) -> futures::future::BoxFuture<'a, DiskResult<crate::disk::multipart_source::MultipartSourceResponse>> {
        Box::pin(async move {
            request.validate()?;
            let (disk, id) = local_disk_candidate(&self.ctx, disk_ref).await?;
            let owner = admit_local_disk(&self.ctx, &disk, id, request.operation.is_mutation(), None).await?;
            let Disk::Local(wrapper) = disk.as_ref() else {
                return Err(DiskError::DiskNotFound);
            };
            wrapper
                .get_disk()
                .bind_multipart_proof_authority(&self.ctx.multipart_proof_verification_context())?;
            let owner = owner.map(|owner| owner as Arc<dyn Send + Sync>);
            wrapper.recover_multipart_source_with_namespace_owner(request, owner).await
        })
    }

    pub fn recover_local_multipart_source_v2<'a>(
        &'a self,
        disk_ref: &'a str,
        request: crate::disk::multipart_source::MultipartSourceV2Request,
    ) -> futures::future::BoxFuture<'a, DiskResult<crate::disk::multipart_source::MultipartSourceV2Response>> {
        Box::pin(async move {
            request.validate()?;
            let (disk, id) = local_disk_candidate(&self.ctx, disk_ref).await?;
            let owner = admit_local_disk(&self.ctx, &disk, id, request.operation.is_mutation(), None).await?;
            let Disk::Local(wrapper) = disk.as_ref() else {
                return Err(DiskError::DiskNotFound);
            };
            wrapper
                .get_disk()
                .bind_multipart_proof_authority(&self.ctx.multipart_proof_verification_context())?;
            let owner = owner.map(|owner| owner as Arc<dyn Send + Sync>);
            wrapper.recover_multipart_source_v2_with_namespace_owner(request, owner).await
        })
    }

    pub async fn undo_local_write(
        &self,
        disk_ref: &str,
        volume: &str,
        path: &str,
        fi: FileInfo,
        opts: DeleteOptions,
    ) -> DiskResult<()> {
        undo_local_write_with_ctx(&self.ctx, disk_ref, volume, path, fi, opts).await
    }
}

// The optional ID is a cold lookup to cache only after final admission.
async fn write_local_format_control_with_ctx(
    ctx: &Arc<InstanceContext>,
    disk_ref: &str,
    path: &str,
    data: bytes::Bytes,
) -> DiskResult<()> {
    crate::disk::validate_format_control_path(path)?;
    let (disk, id) = local_disk_candidate(ctx, disk_ref).await?;
    let _owner = admit_local_disk(ctx, &disk, id, false, None).await?;
    disk.write_format_control(path, data).await
}

async fn local_disk_candidate(ctx: &Arc<InstanceContext>, disk_ref: &str) -> DiskResult<(DiskStore, Option<Uuid>)> {
    local_disk_candidate_with_admission(ctx, disk_ref, RpcDiskAdmission::Immediate).await
}

#[derive(Clone, Copy)]
enum RpcDiskAdmission {
    Immediate,
    ScannerPreflight,
}

fn bare_local_path_for_promoted_disk_ref(ctx: &InstanceContext, disk_ref: &str) -> Option<String> {
    if !(disk_ref.starts_with("http://") || disk_ref.starts_with("https://")) {
        return None;
    }
    let parsed = url::Url::parse(disk_ref).ok()?;
    let local_port = runtime_sources::rustfs_port();
    let port = parsed.port_or_known_default()?;
    if port != local_port {
        return None;
    }
    let host = parsed.host_str()?;
    if !ctx.matches_verified_local_authority(host, port, local_port) {
        return None;
    }
    let bare_path = parsed.path();
    if bare_path.is_empty() || bare_path == "/" {
        return None;
    }
    Some(bare_path.to_string())
}

async fn local_disk_candidate_with_admission(
    ctx: &Arc<InstanceContext>,
    disk_ref: &str,
    admission: RpcDiskAdmission,
) -> DiskResult<(DiskStore, Option<Uuid>)> {
    let map = ctx.local_disk_map();
    let path_disk = {
        let guard = map.read().await;
        guard.get(disk_ref).and_then(Option::as_ref).cloned().or_else(|| {
            bare_local_path_for_promoted_disk_ref(ctx, disk_ref).and_then(|bare_path| {
                guard
                    .get(&bare_path)
                    .and_then(Option::as_ref)
                    .filter(|disk| disk.endpoint().get_type() == EndpointType::Path)
                    .cloned()
            })
        })
    };
    if let Some(disk) = path_disk {
        admit_rpc_disk(&disk, admission).await?;
        return Ok((disk, None));
    }
    let disk_id = Uuid::parse_str(disk_ref).map_err(|_| DiskError::DiskNotFound)?;
    let cached_path = ctx.local_disk_id_map().read().await.get(&disk_id).cloned();
    if let Some(path) = cached_path {
        let cached_disk = map.read().await.get(&path).and_then(Option::as_ref).cloned();
        if let Some(disk) = cached_disk
            && matches!(disk.as_ref(), Disk::Local(_))
        {
            admit_rpc_disk(&disk, admission).await?;
            if disk.get_disk_id().await? == Some(disk_id) {
                return Ok((disk, None));
            }
        }
    }
    if crate::disk::remote_io_admission::active() {
        return Err(DiskError::Io(std::io::Error::from(std::io::ErrorKind::WouldBlock)));
    }
    let disks: Vec<_> = map.read().await.values().filter_map(Clone::clone).collect();
    // Disk identity may perform format I/O. No registry guard spans this await.
    for disk in disks {
        if matches!(disk.as_ref(), Disk::Local(_)) && disk.get_disk_id().await.ok().flatten() == Some(disk_id) {
            return Ok((disk, Some(disk_id)));
        }
    }
    Err(DiskError::DiskNotFound)
}

async fn local_scanner_disk_candidate(ctx: &Arc<InstanceContext>, disk_ref: &str) -> DiskResult<(DiskStore, Option<Uuid>)> {
    let (disk, id) = local_disk_candidate_with_admission(ctx, disk_ref, RpcDiskAdmission::ScannerPreflight).await?;
    // A queued preflight must not resume on a replaced or quarantined attachment.
    admit_local_disk(ctx, &disk, id, false, None).await?;
    Ok((disk, id))
}

async fn admit_rpc_disk(disk: &DiskStore, admission: RpcDiskAdmission) -> DiskResult<()> {
    use crate::disk::remote_io_admission;
    if remote_io_admission::active() {
        let binding = disk
            .physical_admission()
            .ok_or_else(|| DiskError::Io(std::io::Error::from(std::io::ErrorKind::WouldBlock)))?;
        match admission {
            RpcDiskAdmission::Immediate => remote_io_admission::admit(&binding),
            RpcDiskAdmission::ScannerPreflight => remote_io_admission::admit_scanner_preflight(&binding).await,
        }
        .map_err(DiskError::Io)?;
    }
    Ok(())
}

async fn admit_local_disk(
    ctx: &Arc<InstanceContext>,
    disk: &DiskStore,
    disk_id: Option<Uuid>,
    mutates_namespace: bool,
    bucket: Option<&str>,
) -> DiskResult<Option<Arc<NamespaceCommitGuard>>> {
    if !matches!(disk.as_ref(), Disk::Local(_)) {
        return Err(DiskError::DiskNotFound);
    }
    let map = ctx.local_disk_map();
    let active = map.read().await;
    if !active
        .get(&disk.endpoint().to_string())
        .and_then(Option::as_ref)
        .is_some_and(|current| Arc::ptr_eq(current, disk))
    {
        return Err(DiskError::DiskNotFound);
    }
    // Preserve registry -> ID-cache lock order; no filesystem I/O under either.
    if let Some(disk_id) = disk_id {
        ctx.local_disk_id_map()
            .write()
            .await
            .insert(disk_id, disk.endpoint().to_string());
    }
    // Admission linearizes under the registry read: replacement/quarantine
    // before this point rejects; later changes do not revoke physical I/O.
    Ok(mutates_namespace.then(|| match bucket {
        Some(bucket) => ctx.begin_namespace_commit_for_bucket(bucket),
        None => ctx.begin_namespace_commit(),
    }))
}

async fn rename_local_data_with_ctx(
    ctx: &Arc<InstanceContext>,
    disk_ref: &str,
    source: (&str, &str),
    fi: &FileInfo,
    destination: (&str, &str),
    mut guards: RenameDataGuards,
) -> DiskResult<RenameDataResp> {
    let handler_started = rustfs_io_metrics::put_stage_timer();
    let lookup_started = rustfs_io_metrics::put_stage_timer();
    let (disk, disk_id) = local_disk_candidate(ctx, disk_ref).await?;
    let lookup_ms = lookup_started.map(|started| started.elapsed().as_secs_f64() * 1000.0);
    if let Some(duration_ms) = lookup_ms {
        rustfs_io_metrics::record_put_object_stage_duration(PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_LOOKUP, duration_ms);
    }
    let mutates_namespace = !is_meta_bucketname(source.0) || !is_meta_bucketname(destination.0);
    let admit_started = rustfs_io_metrics::put_stage_timer();
    let owner = admit_local_disk(
        ctx,
        &disk,
        disk_id,
        mutates_namespace,
        Some(if !is_meta_bucketname(destination.0) {
            destination.0
        } else {
            source.0
        }),
    )
    .await?;
    if source.0 == crate::disk::RUSTFS_META_MULTIPART_BUCKET {
        let Disk::Local(wrapper) = disk.as_ref() else {
            return Err(DiskError::DiskNotFound);
        };
        wrapper
            .get_disk()
            .bind_multipart_proof_authority(&ctx.multipart_proof_verification_context())?;
    }
    let admit_ms = admit_started.map(|started| started.elapsed().as_secs_f64() * 1000.0);
    if let Some(duration_ms) = admit_ms {
        rustfs_io_metrics::record_put_object_stage_duration(PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_ADMIT, duration_ms);
    }
    guards.namespace_owner = owner.as_ref().map(|owner| owner.clone() as Arc<dyn Send + Sync>);
    let local_rename_started = rustfs_io_metrics::put_stage_timer();
    let result = disk
        .rename_data_borrowed_with_fence_observed(source.0, source.1, fi, destination.0, destination.1, guards)
        .await
        .result;
    let local_rename_ms = local_rename_started.map(|started| started.elapsed().as_secs_f64() * 1000.0);
    if let Some(duration_ms) = local_rename_ms {
        rustfs_io_metrics::record_put_object_stage_duration(PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_LOCAL_RENAME, duration_ms);
    }
    drop(owner);
    if let Some(handler_started) = handler_started {
        let handler_ms = handler_started.elapsed().as_secs_f64() * 1000.0;
        rustfs_io_metrics::record_put_object_stage_duration(PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_TOTAL, handler_ms);
        let child_ms = lookup_ms.unwrap_or(0.0) + admit_ms.unwrap_or(0.0) + local_rename_ms.unwrap_or(0.0);
        let overhead_ms = (handler_ms - child_ms).max(0.0);
        rustfs_io_metrics::record_put_object_stage_duration(PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_OVERHEAD, overhead_ms);
    }
    result
}

async fn undo_local_write_with_ctx(
    ctx: &Arc<InstanceContext>,
    disk_ref: &str,
    volume: &str,
    path: &str,
    fi: FileInfo,
    opts: DeleteOptions,
) -> DiskResult<()> {
    if !opts.undo_write {
        return Err(DiskError::other("target undo requires undo_write"));
    }
    let (disk, disk_id) = local_disk_candidate(ctx, disk_ref).await?;
    let owner = admit_local_disk(ctx, &disk, disk_id, !is_meta_bucketname(volume), Some(volume)).await?;
    let physical_owner = owner.as_ref().map(|owner| owner.clone() as Arc<dyn Send + Sync>);
    let result = disk
        .undo_write_with_namespace_owner(volume, path, fi, opts, physical_owner)
        .await;
    drop(owner);
    result
}

async fn remember_local_disk_id(disk: &DiskStore) -> Option<Uuid> {
    remember_local_disk_id_with_instance_ctx(&crate::runtime::global::current_ctx(), disk).await
}

async fn remember_local_disk_id_with_instance_ctx(instance_ctx: &Arc<InstanceContext>, disk: &DiskStore) -> Option<Uuid> {
    let disk_id = disk.get_disk_id().await.ok().flatten()?;
    record_local_disk_id_if_active(instance_ctx, disk, disk_id)
        .await
        .then_some(disk_id)
}

async fn record_local_disk_id_if_active(instance_ctx: &Arc<InstanceContext>, disk: &DiskStore, disk_id: Uuid) -> bool {
    let endpoint = disk.endpoint().to_string();
    let local_disk_map = instance_ctx.local_disk_map();
    let local_disks = local_disk_map.read().await;
    let Some(active_disk) = local_disks.get(&endpoint).and_then(Option::as_ref) else {
        return false;
    };
    if !Arc::ptr_eq(active_disk, disk) {
        return false;
    }

    // Lock order is local_disk_map -> local_disk_id_map so quarantine is the
    // linearization point for rejecting an in-flight stale disk snapshot.
    instance_ctx.local_disk_id_map().write().await.insert(disk_id, endpoint);
    true
}

pub async fn find_local_disk(disk_path: &str) -> Option<DiskStore> {
    runtime_sources::local_disk_by_path(disk_path).await
}

pub async fn find_local_disk_by_ref(disk_ref: &str) -> Option<DiskStore> {
    if let Some(disk) = find_local_disk(disk_ref).await {
        let _ = remember_local_disk_id(&disk).await;
        return Some(disk);
    }

    let current_ctx = crate::runtime::global::current_ctx();
    if let Some(bare_path) = bare_local_path_for_promoted_disk_ref(&current_ctx, disk_ref)
        && let Some(disk) = find_local_disk(&bare_path).await
        && disk.endpoint().get_type() == EndpointType::Path
    {
        let _ = remember_local_disk_id(&disk).await;
        return Some(disk);
    }

    let Ok(disk_id) = Uuid::parse_str(disk_ref) else {
        return None;
    };

    if let Some(disk_path) = runtime_sources::local_disk_path_by_id(&disk_id).await
        && let Some(disk) = find_local_disk(&disk_path).await
    {
        return Some(disk);
    }

    for disk in all_local_disk().await {
        if remember_local_disk_id(&disk).await == Some(disk_id) {
            return Some(disk);
        }
    }

    None
}

/// Resolve and admit an authenticated RPC's target before its storage locks.
/// Unknown UUID mappings defer background work instead of probing unrelated disks.
pub async fn find_local_disk_by_ref_for_rpc(disk_ref: &str) -> DiskResult<Option<DiskStore>> {
    use crate::disk::remote_io_admission;

    if !remote_io_admission::active() {
        return Ok(find_local_disk_by_ref(disk_ref).await);
    }
    let (disk, _) = local_disk_candidate(&crate::runtime::global::current_ctx(), disk_ref).await?;
    Ok(Some(disk))
}

/// Resolve an authenticated namespace scan before its storage locks, waiting for
/// initial background capacity. The caller must bound the wait with a deadline.
/// Cancellation returns queued capacity; unknown or replaced targets are rejected.
pub async fn find_local_disk_by_ref_for_scanner_rpc(disk_ref: &str) -> DiskResult<Option<DiskStore>> {
    if !crate::disk::remote_io_admission::active() {
        return Ok(find_local_disk_by_ref(disk_ref).await);
    }
    let (disk, _) = local_scanner_disk_candidate(&crate::runtime::global::current_ctx(), disk_ref).await?;
    Ok(Some(disk))
}

/// Resolve the target from the verified listener's instance and acquire any background admission.
#[cfg(feature = "internode-transport")]
pub async fn external_rpc_disk(ctx: &Arc<InstanceContext>, disk_ref: &str) -> DiskResult<DiskStore> {
    let (disk, id) = local_disk_candidate(ctx, disk_ref).await?;
    admit_local_disk(ctx, &disk, id, false, None).await?;
    Ok(disk)
}

pub async fn all_local_disk_path() -> Vec<String> {
    runtime_sources::local_disk_paths().await
}

pub async fn all_local_disk() -> Vec<DiskStore> {
    runtime_sources::local_disks().await
}

pub fn prewarm_local_disk_id_map() -> futures::future::BoxFuture<'static, ()> {
    Box::pin(async move { prewarm_local_disk_id_map_with_instance_ctx(&crate::runtime::global::current_ctx()).await })
}

/// Prewarm the disk-id map of an explicit instance context (Phase 5 follow-up,
/// backlog#1052): startup passes the context whose disk map it just populated
/// instead of resolving the process-level default.
pub fn prewarm_local_disk_id_map_with_instance_ctx(instance_ctx: &Arc<InstanceContext>) -> futures::future::BoxFuture<'_, ()> {
    Box::pin(async move {
        let disks: Vec<DiskStore> = instance_ctx
            .local_disk_map()
            .read()
            .await
            .values()
            .filter_map(|v| v.as_ref().cloned())
            .collect();
        for disk in disks {
            if let Err(err) = disk.get_disk_id().await {
                debug!(
                    event = EVENT_LOCAL_DISK_ID_PREWARM_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_STARTUP,
                    disk_endpoint = %disk.endpoint(),
                    error = %err,
                    "Skipped local disk id prewarm"
                );
                continue;
            }

            let _ = remember_local_disk_id_with_instance_ctx(instance_ctx, &disk).await;
        }
    })
}

pub fn init_local_disks(endpoint_pools: EndpointServerPools) -> futures::future::BoxFuture<'static, Result<()>> {
    Box::pin(async move { init_local_disks_with_instance_ctx(&crate::runtime::global::current_ctx(), endpoint_pools).await })
}

/// Register the pools' local disks into an explicit instance context (Phase 5
/// follow-up, backlog#1052). The legacy [`init_local_disks`] entry resolves the
/// process-level default context; startup paths that own a context pass it here
/// so a future second instance's disks cannot leak into the first one's registry.
pub fn init_local_disks_with_instance_ctx(
    instance_ctx: &Arc<InstanceContext>,
    endpoint_pools: EndpointServerPools,
) -> futures::future::BoxFuture<'_, Result<()>> {
    Box::pin(async move {
        let opt = &DiskOption {
            cleanup: true,
            health_check: true,
        };

        runtime_sources::initialize_local_disk_maps(instance_ctx, endpoint_pools, opt).await
    })
}

/// Refresh local disks for a live topology hot-reload without running
/// destructive startup cleanup on active disks.
pub fn refresh_local_disks_for_topology_reload(
    instance_ctx: &Arc<InstanceContext>,
    endpoint_pools: EndpointServerPools,
) -> futures::future::BoxFuture<'_, Result<()>> {
    Box::pin(async move { runtime_sources::refresh_local_disk_maps_for_reload(instance_ctx, endpoint_pools).await })
}

/// Narrow active `local_disk_set_drives` to `prefix_pools` during staged rolling
/// multi-pool expansion while keeping appended-pool local drives open in
/// `local_disk_map` for internode format RPCs.
pub async fn stage_prefix_local_disks_preserving_rpc_map(
    instance_ctx: &Arc<InstanceContext>,
    prefix_pools: EndpointServerPools,
) -> Result<()> {
    runtime_sources::stage_prefix_local_disks_preserving_rpc_map(instance_ctx, prefix_pools).await
}

fn remote_lock_peer_addr(endpoint: &Endpoint) -> String {
    let grid_host = endpoint.grid_host();
    if !grid_host.is_empty() {
        grid_host
    } else {
        endpoint.url.to_string()
    }
}

fn build_lock_clients_map(endpoint_pools: &EndpointServerPools) -> HashMap<String, Arc<dyn LockClient>> {
    let mut unique_endpoints: HashMap<String, &Endpoint> = HashMap::new();

    for pool_eps in endpoint_pools.as_ref().iter() {
        for ep in pool_eps.endpoints.as_ref().iter() {
            unique_endpoints.insert(ep.host_port(), ep);
        }
    }

    let mut clients = HashMap::new();
    let existing_map = runtime_sources::global_lock_clients();
    let existing_local = runtime_sources::global_lock_client();
    let mut local_client_handle = existing_local.clone();

    for (key, endpoint) in unique_endpoints {
        if endpoint.is_local {
            let local_client = local_client_handle
                .get_or_insert_with(|| Arc::new(LocalClient::new()) as Arc<dyn LockClient>)
                .clone();

            if existing_local.is_none()
                && let Err(e) = runtime_sources::set_primary_lock_client(local_client.clone())
            {
                debug!(
                    event = EVENT_LOCK_CLIENT_INITIALIZATION_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_STARTUP,
                    error = ?e,
                    reason = "global_lock_client_already_set",
                    "Skipped global lock client publication"
                );
            }

            clients.insert(key, local_client);
        } else if let Some(existing_remote) = existing_map.as_ref().and_then(|map| map.get(&key)).cloned() {
            clients.insert(key, existing_remote);
        } else {
            clients.insert(key, Arc::new(RemoteClient::new(remote_lock_peer_addr(endpoint))) as Arc<dyn LockClient>);
        }
    }

    clients
}

/// Build a staged lock-client map for `endpoint_pools` without mutating
/// the active lock-client registry until atomic hot-reload cutover.
pub(super) fn build_staged_lock_clients_map(endpoint_pools: &EndpointServerPools) -> HashMap<String, Arc<dyn LockClient>> {
    build_lock_clients_map(endpoint_pools)
}

pub fn init_lock_clients(endpoint_pools: EndpointServerPools) {
    let clients = build_lock_clients_map(&endpoint_pools);

    // Store the lock clients map globally
    if runtime_sources::set_lock_clients(clients).is_err() {
        error!(
            event = EVENT_LOCK_CLIENT_INITIALIZATION_FAILED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_DISK_STARTUP,
            reason = "set_global_lock_clients_failed",
            "Failed to initialize lock clients"
        );
    }
}

/// Atomically refresh the global lock clients map during a live topology reload,
/// preserving the existing primary `LocalClient` so active local locks remain
/// visible across the topology transition.
pub fn refresh_lock_clients(endpoint_pools: EndpointServerPools) {
    let clients = build_lock_clients_map(&endpoint_pools);
    runtime_sources::replace_lock_clients(clients);
}

fn endpoint_rpc_authority(endpoint: &Endpoint) -> Option<String> {
    let host = endpoint.url.host_str()?;
    let host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    Some(match endpoint.url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host,
    })
}

pub(super) fn resolve_local_peer_name(endpoint_pools: &EndpointServerPools, host: &str, port: &str) -> String {
    for endpoints in endpoint_pools.as_ref() {
        for endpoint in endpoints.endpoints.as_ref() {
            if endpoint.get_type() == EndpointType::Url
                && endpoint.is_local
                && let Some(authority) = endpoint_rpc_authority(endpoint)
            {
                return authority;
            }
        }
    }

    if !host.is_empty() {
        let formatted_host = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]")
        } else {
            host.to_string()
        };
        return format!("{formatted_host}:{port}");
    }

    format!("127.0.0.1:{port}")
}

pub(super) async fn init_local_peer(endpoint_pools: &EndpointServerPools, host: &str, port: &str) {
    let resolved = resolve_local_peer_name(endpoint_pools, host, port);
    runtime_sources::set_local_node_name(resolved).await;
}

async fn get_disk_infos_with<'a, D, F, Fut>(disks: &'a [Option<D>], mut fetch: F) -> Vec<Option<DiskInfo>>
where
    F: FnMut(&'a D) -> Fut,
    Fut: std::future::Future<Output = DiskResult<DiskInfo>>,
{
    let mut futures = Vec::with_capacity(disks.len());
    for disk_op in disks {
        let fut = disk_op.as_ref().map(&mut fetch);
        futures.push(async move {
            match fut {
                Some(fut) => fut.await.ok(),
                None => None,
            }
        });
    }
    join_all(futures).await
}

pub fn get_disk_infos(disks: &[Option<DiskStore>]) -> futures::future::BoxFuture<'_, Vec<Option<DiskInfo>>> {
    Box::pin(async move {
        get_disk_infos_with(disks, |disk| async move {
            let opts = DiskInfoOptions::default();
            disk.disk_info(&opts).await
        })
        .await
    })
}

/// Like [`get_disk_infos`], but each drive's capacity comes from a fresh
/// filesystem reading instead of the drive's own short-lived cache. A fresh
/// reading has no inode or identity fields, so those come from the ordinary one.
pub(crate) fn get_disk_infos_with_fresh_capacity(
    disks: &[Option<DiskStore>],
) -> futures::future::BoxFuture<'_, Vec<Option<DiskInfo>>> {
    Box::pin(async move {
        get_disk_infos_with(disks, |disk| async move {
            let opts = DiskInfoOptions::default();
            let fresh_opts = DiskInfoOptions {
                fresh_capacity: true,
                ..Default::default()
            };
            let (info, fresh) = tokio::try_join!(disk.disk_info(&opts), disk.disk_info(&fresh_opts))?;
            Ok(with_fresh_capacity(info, fresh))
        })
        .await
    })
}

fn with_fresh_capacity(info: DiskInfo, fresh: DiskInfo) -> DiskInfo {
    DiskInfo {
        total: fresh.total,
        free: fresh.free,
        used: fresh.used,
        fresh_capacity: fresh.fresh_capacity,
        ..info
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::disk::new_disk;
    use crate::layout::endpoints::{Endpoints, PoolEndpoints};

    fn single_local_disk_pools(dir: &std::path::Path) -> EndpointServerPools {
        let mut endpoint = Endpoint::try_from(dir.to_str().expect("temp dir path should be utf-8")).expect("local endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);

        EndpointServerPools(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 1,
            endpoints: Endpoints::from(vec![endpoint]),
            cmd_line: "instance-ctx-disk-registry-test".to_string(),
            platform: "test".to_string(),
        }])
    }

    #[cfg(feature = "internode-transport")]
    #[tokio::test]
    async fn peer_transport_only_resolves_the_listeners_own_storage() {
        let first = Arc::new(InstanceContext::new());
        let second = Arc::new(InstanceContext::new());
        let dir = tempfile::tempdir().expect("local disk");
        let id = Uuid::new_v4();
        let disk = target_disk(&first, dir.path(), id).await;
        for reference in [disk.endpoint().to_string(), id.to_string()] {
            let found = super::external_rpc_disk(&first, &reference)
                .await
                .expect("first instance owns the disk");
            assert!(Arc::ptr_eq(&found, &disk));
            assert!(matches!(
                super::external_rpc_disk(&second, &reference).await,
                Err(DiskError::DiskNotFound)
            ));
        }
    }

    async fn target_disk(ctx: &Arc<InstanceContext>, root: &std::path::Path, id: Uuid) -> DiskStore {
        let mut format = crate::layout::format::FormatV3::new(1, 1);
        format.erasure.this = id;
        format.erasure.sets[0][0] = id;
        let meta = root.join(crate::disk::RUSTFS_META_BUCKET);
        tokio::fs::create_dir_all(&meta).await.expect("create format volume");
        tokio::fs::write(
            meta.join(crate::disk::FORMAT_CONFIG_FILE),
            serde_json::to_vec(&format).expect("encode format"),
        )
        .await
        .expect("write real disk identity");
        let mut endpoint = Endpoint::try_from(root.to_str().expect("UTF-8 root")).expect("endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let disk = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("open real local disk");
        assert_eq!(disk.get_disk_id().await.expect("read disk format identity"), Some(id));
        ctx.local_disk_map()
            .write()
            .await
            .insert(disk.endpoint().to_string(), Some(disk.clone()));
        disk
    }

    fn target_file_info(object: &str, version: Uuid, body: &'static [u8]) -> FileInfo {
        let mut fi = FileInfo::new(object, 1, 0);
        fi.erasure.index = 1;
        fi.version_id = Some(version);
        fi.mod_time = Some(OffsetDateTime::now_utc());
        fi.size = i64::try_from(body.len()).expect("fixture length");
        fi.parts = vec![rustfs_filemeta::ObjectPartInfo {
            number: 1,
            size: body.len(),
            actual_size: fi.size,
            ..Default::default()
        }];
        fi.data = Some(bytes::Bytes::from_static(body));
        fi.set_inline_data();
        fi
    }

    async fn seed_target(disk: &DiskStore, volume: &str, object: &str, fi: FileInfo) -> Vec<u8> {
        let dir = disk.path().join(volume);
        tokio::fs::create_dir_all(&dir).await.expect("real fixture volume");
        disk.write_metadata(volume, volume, object, fi.clone())
            .await
            .expect("seed real metadata");
        let read = disk
            .read_version(
                volume,
                volume,
                object,
                &fi.version_id.expect("fixture version").to_string(),
                &crate::disk::ReadOptions {
                    read_data: true,
                    ..Default::default()
                },
            )
            .await
            .expect("read fixture before mutation");
        assert_eq!(read.data, fi.data, "fixture must contain readable inline bytes");
        tokio::fs::read(dir.join(object).join(crate::disk::STORAGE_FORMAT_FILE))
            .await
            .expect("seeded metadata bytes")
    }

    #[tokio::test]
    async fn target_uuid_lookup_binds_real_disk_and_owner_to_one_instance() {
        for warm in [false, true] {
            let ctx_a = Arc::new(InstanceContext::new());
            let ctx_b = Arc::new(InstanceContext::new());
            let a = tempfile::tempdir().expect("A root");
            let b = tempfile::tempdir().expect("B root");
            let id = Uuid::new_v4();
            let disk_a = target_disk(&ctx_a, a.path(), id).await;
            let disk_b = target_disk(&ctx_b, b.path(), id).await;
            if warm {
                assert!(record_local_disk_id_if_active(&ctx_a, &disk_a, id).await);
                assert!(record_local_disk_id_if_active(&ctx_b, &disk_b, id).await);
            }
            let version = Uuid::new_v4();
            let fi = target_file_info("destination", version, b"new-A");
            for disk in [&disk_a, &disk_b] {
                seed_target(disk, "target-bucket", "staged", fi.clone()).await;
            }
            let b_before = seed_target(
                &disk_b,
                "target-bucket",
                "destination",
                target_file_info("destination", version, b"old-B"),
            )
            .await;
            let store = super::super::tests::build_store_with_ctx(ctx_a.clone());
            store
                .rename_local_data(&id.to_string(), ("target-bucket", "staged"), &fi, ("target-bucket", "destination"), None)
                .await
                .expect("rename on A");
            let read = disk_a
                .read_version(
                    "target-bucket",
                    "target-bucket",
                    "destination",
                    &version.to_string(),
                    &crate::disk::ReadOptions {
                        read_data: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("read committed A");
            assert_eq!(read.data, fi.data, "warm={warm}");
            assert_eq!(
                tokio::fs::read(b.path().join("target-bucket/destination/xl.meta"))
                    .await
                    .expect("B metadata"),
                b_before
            );
            assert!(b.path().join("target-bucket/staged/xl.meta").exists());
            assert!(ctx_a.namespace_commit_generation() > 0);
            assert_eq!(ctx_b.namespace_commit_generation(), 0);
            assert!(!ctx_a.namespace_commits_pending());
            assert!(!ctx_b.namespace_commits_pending());
            assert_eq!(ctx_a.local_disk_id_map().read().await.get(&id), Some(&disk_a.endpoint().to_string()));
        }
    }

    #[tokio::test]
    async fn target_admission_rejects_removed_quarantined_and_replaced_arcs() {
        let ctx = Arc::new(InstanceContext::new());
        let root = tempfile::tempdir().expect("root");
        let disk = target_disk(&ctx, root.path(), Uuid::new_v4()).await;
        let endpoint = disk.endpoint().to_string();
        for state in ["removed", "quarantined", "replaced"] {
            let replacement = new_disk(
                &disk.endpoint(),
                &DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await
            .expect("separate active Arc");
            let map = ctx.local_disk_map();
            let mut entries = map.write().await;
            match state {
                "removed" => {
                    entries.remove(&endpoint);
                }
                "quarantined" => {
                    entries.insert(endpoint.clone(), None);
                }
                _ => {
                    entries.insert(endpoint.clone(), Some(replacement));
                }
            }
            drop(entries);
            assert!(
                matches!(admit_local_disk(&ctx, &disk, None, true, None).await, Err(DiskError::DiskNotFound)),
                "{state}"
            );
            assert!(!ctx.namespace_commits_pending());
            assert_eq!(ctx.namespace_commit_generation(), 0);
        }
    }

    #[tokio::test]
    async fn remote_background_target_lookup_defers_before_io_and_reuses_multi_phase_admission() {
        use crate::disk::{RemoteBackgroundIo, with_remote_background_io};
        use rustfs_concurrency::adaptive::{
            AdaptiveAdmission, FeedbackController, FeedbackObservation, NodeAdmission, ResourcePressure,
        };
        use std::num::NonZeroU16;

        let ctx = Arc::new(InstanceContext::new());
        let root = tempfile::tempdir().expect("target directory");
        let id = Uuid::new_v4();
        let disk = target_disk(&ctx, root.path(), id).await;
        disk.make_volume("bucket").await.expect("fixture volume");
        let gate = AdaptiveAdmission::new(NonZeroU16::MIN, 0);
        disk.physical_admission()
            .expect("local binding")
            .set_test_capacity(vec![gate.clone()])
            .expect("physical device");
        let node = NodeAdmission::new(NonZeroU16::MIN);
        node.update(
            &mut FeedbackController::new(),
            Some(FeedbackObservation {
                generation: 1,
                max_concurrency: 1,
                pressure: ResourcePressure::Unknown,
                completed_units: None,
            }),
        );
        let path = disk.endpoint().to_string();
        with_remote_background_io(Some(RemoteBackgroundIo::new(node.clone())), async {
            assert!(
                matches!(disk.read_all("bucket", "object").await,
                Err(DiskError::Io(error)) if error.kind() == std::io::ErrorKind::WouldBlock),
                "no implicit target admission"
            );
            assert!(
                matches!(local_disk_candidate(&ctx, &path).await,
                Err(DiskError::Io(error)) if error.kind() == std::io::ErrorKind::WouldBlock),
                "closed receiver capacity"
            );
            gate.set_limit(1);
            assert!(
                matches!(local_disk_candidate(&ctx, &id.to_string()).await,
                Err(DiskError::Io(error)) if error.kind() == std::io::ErrorKind::WouldBlock),
                "cold UUID cannot probe unrelated disks"
            );
            assert_eq!([node.snapshot().active, gate.snapshot().active], [0, 0]);
            let (selected, _) = local_disk_candidate(&ctx, &path).await.expect("select known local path");
            assert!(Arc::ptr_eq(&selected, &disk));
            for body in [b"first phase".as_slice(), b"second phase".as_slice()] {
                disk.write_all("bucket", "object", bytes::Bytes::copy_from_slice(body))
                    .await
                    .expect("write phase");
                let (again, _) = local_disk_candidate(&ctx, &path)
                    .await
                    .expect("repeat target resolution at capacity one");
                assert_eq!(again.read_all("bucket", "object").await.expect("read phase").as_ref(), body);
                assert_eq!([node.snapshot().active, gate.snapshot().active], [1, 1]);
            }
        })
        .await;
        assert_eq!([node.snapshot().active, gate.snapshot().active], [0, 0]);
        assert_eq!([node.completed(), gate.completed()], [Some(1), Some(1)]);
        assert!(record_local_disk_id_if_active(&ctx, &disk, id).await);
        let replacement = target_disk(&ctx, root.path(), Uuid::new_v4()).await;
        replacement
            .physical_admission()
            .expect("replacement binding")
            .set_test_capacity(vec![gate.clone()])
            .expect("replacement device");
        with_remote_background_io(Some(RemoteBackgroundIo::new(node.clone())), async {
            assert!(
                matches!(local_disk_candidate(&ctx, &id.to_string()).await,
                Err(DiskError::Io(error)) if error.kind() == std::io::ErrorKind::WouldBlock),
                "stale UUID must not resolve replacement data"
            );
        })
        .await;
        assert_eq!([node.snapshot().active, gate.snapshot().active], [0, 0]);
        assert_eq!(
            [node.completed(), gate.completed()],
            [Some(1), Some(1)],
            "identity checks alone are not work completion"
        );
    }

    #[tokio::test]
    async fn namespace_target_lookup_waits_for_busy_preflight_capacity() {
        use crate::disk::{RemoteBackgroundIo, with_remote_background_io};
        use rustfs_concurrency::adaptive::{
            AdaptiveAdmission, FeedbackController, FeedbackObservation, NodeAdmission, ResourcePressure,
        };
        use std::num::NonZeroU16;

        let ctx = Arc::new(InstanceContext::new());
        let root = tempfile::tempdir().expect("scanner target directory");
        let disk = target_disk(&ctx, root.path(), Uuid::new_v4()).await;
        let gate = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        disk.physical_admission()
            .expect("local binding")
            .set_test_capacity(vec![gate.clone()])
            .expect("physical device");
        let node = NodeAdmission::new(NonZeroU16::MIN);
        node.update(
            &mut FeedbackController::new(),
            Some(FeedbackObservation {
                generation: 1,
                max_concurrency: 1,
                pressure: ResourcePressure::Unknown,
                completed_units: None,
            }),
        );
        let held = gate.try_acquire().expect("concurrent scanner operation");
        let path = disk.endpoint().to_string();
        with_remote_background_io(Some(RemoteBackgroundIo::new(node.clone())), async {
            let lookup = local_scanner_disk_candidate(&ctx, &path);
            tokio::pin!(lookup);
            assert!(
                futures_util::poll!(lookup.as_mut()).is_pending(),
                "a namespace preflight must wait for busy capacity before storage locks, not fail the bucket"
            );
            assert_eq!(node.snapshot().active, 0, "waiting for the disk must not reserve node capacity");
            drop(held);
            let (selected, _) = tokio::time::timeout(std::time::Duration::from_secs(5), lookup)
                .await
                .expect("capacity release wakes namespace preflight")
                .expect("namespace target admission");
            assert!(Arc::ptr_eq(&selected, &disk));
            assert_eq!([node.snapshot().active, gate.snapshot().active], [1, 1]);
        })
        .await;
        assert_eq!([node.snapshot().active, gate.snapshot().active], [0, 0]);
        assert_eq!([node.completed(), gate.completed()], [Some(0), Some(0)]);
    }

    #[tokio::test]
    async fn namespace_target_wait_rejects_quarantined_or_replaced_disk() {
        use crate::disk::{RemoteBackgroundIo, with_remote_background_io};
        use rustfs_concurrency::adaptive::{
            AdaptiveAdmission, FeedbackController, FeedbackObservation, NodeAdmission, ResourcePressure,
        };
        use std::num::NonZeroU16;

        for replace in [false, true] {
            let ctx = Arc::new(InstanceContext::new());
            let root = tempfile::tempdir().expect("target directory");
            let id = Uuid::new_v4();
            let disk = target_disk(&ctx, root.path(), id).await;
            assert!(record_local_disk_id_if_active(&ctx, &disk, id).await);
            let replacement = if replace {
                let replacement = target_disk(&ctx, root.path(), id).await;
                ctx.local_disk_map()
                    .write()
                    .await
                    .insert(disk.endpoint().to_string(), Some(disk.clone()));
                Some(replacement)
            } else {
                None
            };
            let gate = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
            disk.physical_admission()
                .expect("local binding")
                .set_test_capacity(vec![gate.clone()])
                .expect("physical device");
            let node = NodeAdmission::new(NonZeroU16::MIN);
            node.update(
                &mut FeedbackController::new(),
                Some(FeedbackObservation {
                    generation: 1,
                    max_concurrency: 1,
                    pressure: ResourcePressure::Unknown,
                    completed_units: None,
                }),
            );
            let held = gate.try_acquire().expect("busy disk");
            // Both lookup forms must revalidate the registry after queueing.
            let disk_ref = if replace {
                id.to_string()
            } else {
                disk.endpoint().to_string()
            };
            with_remote_background_io(Some(RemoteBackgroundIo::new(node.clone())), async {
                let lookup = local_scanner_disk_candidate(&ctx, &disk_ref);
                tokio::pin!(lookup);
                assert!(futures_util::poll!(&mut lookup).is_pending());
                if let Some(replacement) = replacement {
                    assert!(!Arc::ptr_eq(&replacement, &disk));
                    ctx.local_disk_map()
                        .write()
                        .await
                        .insert(disk.endpoint().to_string(), Some(replacement));
                } else {
                    ctx.local_disk_map().write().await.insert(disk.endpoint().to_string(), None);
                }
                drop(held);
                assert!(matches!(lookup.await, Err(DiskError::DiskNotFound)));
            })
            .await;
            assert_eq!([node.snapshot().active, gate.snapshot().active], [0, 0]);
            assert_eq!([node.completed(), gate.completed()], [Some(0), Some(0)]);
        }
    }

    #[tokio::test]
    async fn target_uuid_cache_cannot_admit_a_different_format_at_the_same_path() {
        let ctx = Arc::new(InstanceContext::new());
        let root = tempfile::tempdir().expect("root");
        let old_id = Uuid::new_v4();
        let old = target_disk(&ctx, root.path(), old_id).await;
        assert!(record_local_disk_id_if_active(&ctx, &old, old_id).await);
        let replacement_id = Uuid::new_v4();
        let replacement = target_disk(&ctx, root.path(), replacement_id).await;
        assert!(!Arc::ptr_eq(&old, &replacement));
        assert!(matches!(
            local_disk_candidate(&ctx, &old_id.to_string()).await,
            Err(DiskError::DiskNotFound)
        ));
        let (candidate, verified) = local_disk_candidate(&ctx, &replacement_id.to_string())
            .await
            .expect("replacement UUID");
        assert!(Arc::ptr_eq(&candidate, &replacement));
        assert_eq!(verified, Some(replacement_id));
        assert!(!ctx.namespace_commits_pending());
    }

    #[tokio::test]
    async fn bootstrap_rejects_user_volumes_aliases_and_scanner_tokens_without_mutation() {
        let ctx = Arc::new(InstanceContext::new());
        let root = tempfile::tempdir().expect("root");
        let disk = target_disk(&ctx, root.path(), Uuid::new_v4()).await;
        let target = BootstrapLocalTarget::new(ctx.clone());
        let fi = target_file_info("destination", Uuid::new_v4(), b"body");
        let user_before = seed_target(&disk, "victim", "staged", fi.clone()).await;
        let meta_before = seed_target(&disk, ".rustfs.sys/tmp", "staged", fi.clone()).await;
        for invalid in [
            "victim",
            ".rustfs.sys/../victim",
            ".rustfs.sys/./tmp",
            ".rustfs.sys/ .. /victim",
            ".rustfs.sys\\..\\victim",
            ".minio.sys/../victim",
        ] {
            for (src, dst) in [(invalid, ".rustfs.sys/tmp"), (".rustfs.sys/tmp", invalid)] {
                assert!(
                    target
                        .rename_local_data(&disk.endpoint().to_string(), (src, "staged"), &fi, (dst, "destination"), None)
                        .await
                        .is_err(),
                    "src={src}, dst={dst}"
                );
            }
            assert!(
                target
                    .undo_local_write(
                        &disk.endpoint().to_string(),
                        invalid,
                        "staged",
                        fi.clone(),
                        DeleteOptions {
                            undo_write: true,
                            ..Default::default()
                        }
                    )
                    .await
                    .is_err(),
                "{invalid}"
            );
        }
        assert!(
            target
                .rename_local_data(
                    &disk.endpoint().to_string(),
                    (".rustfs.sys/tmp", "staged"),
                    &fi,
                    (".rustfs.sys/tmp", "destination"),
                    Some(Uuid::new_v4())
                )
                .await
                .is_err()
        );
        assert_eq!(
            tokio::fs::read(root.path().join("victim/staged/xl.meta"))
                .await
                .expect("user source"),
            user_before
        );
        assert_eq!(
            tokio::fs::read(root.path().join(".rustfs.sys/tmp/staged/xl.meta"))
                .await
                .expect("metadata source"),
            meta_before
        );
        assert!(!root.path().join("victim/destination").exists());
        assert!(!root.path().join(".rustfs.sys/tmp/destination").exists());
        assert_eq!(ctx.namespace_commit_generation(), 0);
        assert!(!ctx.namespace_commits_pending());
    }

    #[tokio::test]
    async fn bootstrap_allows_internal_multisegment_rename_without_namespace_owner() {
        for volume in [".rustfs.sys/tmp", ".rustfs.sys/multipart", ".minio.sys/config"] {
            let ctx = Arc::new(InstanceContext::new());
            let root = tempfile::tempdir().expect("root");
            let disk = target_disk(&ctx, root.path(), Uuid::new_v4()).await;
            let body = b"internal-CAS-body";
            let mut fi = target_file_info("destination", Uuid::new_v4(), body);
            let source = if volume == crate::disk::RUSTFS_META_MULTIPART_BUCKET {
                // MPI remains a valid internal bootstrap volume, but its source
                // must obey the real initial-head and part-generation protocol.
                let authority = ctx
                    .bind_multipart_proof_topology(&single_local_disk_pools(root.path()))
                    .expect("complete actual local bootstrap topology");
                crate::disk::multipart_source::bind_multipart_proof_snapshot(&[Some(disk.clone())], &authority)
                    .expect("bootstrap MPI handle belongs to this instance");
                tokio::fs::create_dir_all(root.path().join(volume))
                    .await
                    .expect("MPI fixture volume");
                let hash = rustfs_utils::crypto::hex_sha256(format!("{volume}/destination").as_bytes(), str::to_owned);
                let path = format!("{hash}/{}x{}", Uuid::new_v4(), fi.mod_time.unwrap().unix_timestamp_nanos());
                let original_dir = Uuid::new_v4();
                let mut initial = FileInfo::new("destination", 1, 0);
                initial.erasure.index = 1;
                initial.version_id = fi.version_id;
                initial.mod_time = fi.mod_time;
                initial.data_dir = Some(original_dir);
                initial.fresh = true;
                crate::disk::multipart_source::mark_native_source(&mut initial);
                rustfs_utils::http::insert_str(&mut initial.metadata, "multipart-bucket", volume.to_string());
                rustfs_utils::http::insert_str(&mut initial.metadata, "multipart-object", "destination".to_string());
                disk.write_metadata(volume, volume, &path, initial)
                    .await
                    .expect("publish the unique real MPI initial head");
                let mut completed = disk
                    .read_version(
                        volume,
                        volume,
                        &path,
                        &fi.version_id.unwrap().to_string(),
                        &crate::disk::ReadOptions::default(),
                    )
                    .await
                    .expect("capture the persisted initial source");
                let condition = crate::disk::multipart_source::capture_source_condition(
                    volume,
                    "destination",
                    &path,
                    &completed,
                    Uuid::new_v4(),
                )
                .expect("capture the actual native source condition");
                completed.size = body.len() as i64;
                completed.add_object_part(
                    1,
                    "bootstrap-part".to_string(),
                    body.len(),
                    completed.mod_time,
                    body.len() as i64,
                    None,
                    None,
                );
                let data_path = format!("{path}/{original_dir}/part.1");
                disk.write_all(volume, &data_path, bytes::Bytes::from_static(body))
                    .await
                    .expect("stage the actual MPI part");
                disk.write_all(
                    volume,
                    &format!("{data_path}.meta"),
                    completed.parts[0]
                        .marshal_msg()
                        .expect("encode native selected part generation")
                        .into(),
                )
                .await
                .expect("stage the actual native part metadata");
                completed.data_dir = Some(Uuid::new_v4());
                rustfs_utils::http::remove_str(&mut completed.metadata, "multipart-bucket");
                rustfs_utils::http::remove_str(&mut completed.metadata, "multipart-object");
                crate::disk::multipart_source::strip_native_controls(&mut completed.metadata);
                condition
                    .attach(&mut completed)
                    .expect("attach native publication precondition");
                fi = completed;
                path
            } else {
                seed_target(&disk, volume, "staged", fi.clone()).await;
                "staged".to_string()
            };
            let response = BootstrapLocalTarget::new(ctx.clone())
                .rename_local_data(&disk.endpoint().to_string(), (volume, &source), &fi, (volume, "destination"), None)
                .await
                .expect("legitimate bootstrap metadata write");
            if volume == crate::disk::RUSTFS_META_MULTIPART_BUCKET {
                response
                    .multipart_source
                    .as_ref()
                    .expect("real native MPI publication proof")
                    .verify_with_authority(&ctx.multipart_proof_verification_context())
                    .expect("native bootstrap proof must verify");
                assert!(
                    !root
                        .path()
                        .join(volume)
                        .join(&source)
                        .join(crate::disk::STORAGE_FORMAT_FILE)
                        .exists(),
                    "native MPI publication must consume the canonical source head"
                );
            }
            let read = disk
                .read_version(
                    volume,
                    volume,
                    "destination",
                    &fi.version_id.expect("version").to_string(),
                    &crate::disk::ReadOptions {
                        read_data: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("read bootstrap result");
            if volume == crate::disk::RUSTFS_META_MULTIPART_BUCKET {
                assert!(!read.inline_data(), "native MPI metadata must not carry an inline marker");
                // read_data may prefetch a small legacy-shaped part. Inspect
                // the raw persisted map rather than mistaking that cache for inline storage.
                let raw = disk
                    .read_all(volume, "destination/xl.meta")
                    .await
                    .expect("read actual committed xl.meta");
                let metadata = rustfs_filemeta::FileMeta::load(&raw).expect("decode actual committed metadata");
                assert_eq!(metadata.versions.len(), 1, "bootstrap MPI must publish exactly one version");
                assert_eq!(metadata.data.entries().expect("validate the actual inline map"), 0);
                assert!(
                    metadata
                        .data
                        .find(&fi.version_id.expect("version").to_string())
                        .expect("inspect this version's inline key")
                        .is_none(),
                    "the committed version must have no inline payload"
                );
                let persisted = rustfs_filemeta::get_file_info(
                    &raw,
                    volume,
                    "destination",
                    &fi.version_id.expect("version").to_string(),
                    rustfs_filemeta::FileInfoOpts {
                        data: true,
                        include_free_versions: false,
                        include_part_checksums: true,
                    },
                )
                .expect("decode FI directly without legacy part read-ahead");
                assert!(
                    !persisted.inline_data() && persisted.data.is_none(),
                    "raw metadata must remain parts-backed"
                );
                assert_eq!(persisted.data_dir, fi.data_dir);
                if let Some(prefetched) = &read.data {
                    assert_eq!(
                        prefetched.as_ref(),
                        body,
                        "compatibility read-ahead must contain the complete physical part bytes"
                    );
                }
                assert_eq!(read.size, body.len() as i64);
                assert_eq!(read.data_dir, fi.data_dir);
                let committed_part = format!("destination/{}/part.1", fi.data_dir.unwrap());
                assert_eq!(
                    disk.read_all(volume, &committed_part)
                        .await
                        .expect("read committed native part bytes")
                        .as_ref(),
                    body
                );
            } else {
                assert_eq!(read.data, fi.data);
            }
            assert_eq!(ctx.namespace_commit_generation(), 0);
            assert!(!ctx.namespace_commits_pending());
        }
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn target_user_source_to_internal_destination_retains_owner_after_cancellation() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        use futures::FutureExt;
        use std::time::Duration;

        let ctx = Arc::new(InstanceContext::new());
        let root = tempfile::tempdir().expect("source-volume root");
        let disk = target_disk(&ctx, root.path(), Uuid::new_v4()).await;
        let store = super::super::tests::build_store_with_ctx(ctx.clone());
        let version = Uuid::new_v4();
        let fi = target_file_info("object", version, b"user-source-inline-body");
        fi.validate_for_metadata_read().expect("valid real inline metadata");
        let source_before = seed_target(&disk, "photos", "object", fi.clone()).await;
        assert!(!source_before.is_empty());
        tokio::fs::create_dir_all(root.path().join(crate::disk::RUSTFS_META_TMP_BUCKET))
            .await
            .expect("internal staging volume");
        let destination = disk
            .get_object_path_for_io_if_local(crate::disk::RUSTFS_META_TMP_BUCKET, "object")
            .expect("local disk")
            .expect("actual destination object key");
        let destination_metadata = destination.join(crate::disk::STORAGE_FORMAT_FILE);
        assert!(!destination_metadata.exists());
        assert!(!ctx.namespace_commits_pending());
        let generation = ctx.namespace_commit_generation();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let _hook = hooks::install(&destination_metadata, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        });
        let disk_ref = disk.endpoint().to_string();
        let rename_fi = fi.clone();
        let mut rename = tokio::spawn(async move {
            store
                .rename_local_data(
                    &disk_ref,
                    ("photos", "object"),
                    &rename_fi,
                    (crate::disk::RUSTFS_META_TMP_BUCKET, "object"),
                    None,
                )
                .await
        });
        let mut entered = false;
        let mut joined = false;
        let observations = std::panic::AssertUnwindSafe(async {
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::select! {
                    result = &mut rename => {
                        joined = true;
                        panic!("rename completed before prepared publication: {result:?}");
                    }
                    result = entered_rx => {
                        result.expect("real prepared rename must enter");
                        entered = true;
                    }
                }
            })
            .await
            .expect("bounded physical entry");
            let at_entry = (ctx.namespace_commits_pending(), ctx.namespace_commit_generation());
            let Disk::Local(wrapper) = disk.as_ref() else {
                panic!("fixture must use a local disk");
            };
            assert!(!wrapper.background_io_active_for_tests(), "an ordinary rename stays foreground");
            assert!(!rename.is_finished(), "caller must still await the paused physical rename");
            rename.abort();
            let cancelled = tokio::time::timeout(Duration::from_secs(5), &mut rename)
                .await
                .expect("caller cancellation must finish while physical publication is paused");
            joined = true;
            let after_cancel = (ctx.namespace_commits_pending(), ctx.namespace_commit_generation());
            (at_entry, after_cancel, cancelled)
        })
        .catch_unwind()
        .await;

        // Release on every observation failure. Pending alone is not a drain
        // oracle: the implementation under test can fail to create the owner.
        drop(release_tx);
        if !joined {
            rename.abort();
            joined = tokio::time::timeout(Duration::from_secs(5), &mut rename).await.is_ok();
        }
        let physical_drained = tokio::time::timeout(Duration::from_secs(10), hooks::drain_namespace_key(&destination)).await;
        let owner_drained = tokio::time::timeout(Duration::from_secs(10), async {
            while ctx.namespace_commits_pending() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        if !entered || !joined || physical_drained.is_err() || owner_drained.is_err() {
            // Without proven physical entry/drain, keep the root instead of
            // deleting files that a detached local executor may still use.
            let retained = root.keep();
            eprintln!("source-volume cleanup incomplete: entered={entered}, joined={joined}, retained={retained:?}");
            if let Err(panic) = observations {
                std::panic::resume_unwind(panic);
            }
            panic!("source-volume physical cleanup did not finish: retained={retained:?}");
        }
        let (at_entry, after_cancel, cancelled) = match observations {
            Ok(observations) => observations,
            Err(panic) => std::panic::resume_unwind(panic),
        };
        let latest = tokio::time::timeout(
            Duration::from_secs(5),
            disk.read_version(
                crate::disk::RUSTFS_META_TMP_BUCKET,
                crate::disk::RUSTFS_META_TMP_BUCKET,
                "object",
                "",
                &crate::disk::ReadOptions {
                    read_data: true,
                    ..Default::default()
                },
            ),
        )
        .await;
        let source =
            tokio::time::timeout(Duration::from_secs(5), tokio::fs::read(root.path().join("photos/object/xl.meta"))).await;
        let after_drain = (ctx.namespace_commits_pending(), ctx.namespace_commit_generation());
        assert!(cancelled.expect_err("caller must return cancellation").is_cancelled());
        let latest = latest
            .expect("latest read must finish")
            .expect("late physical commit must be readable");
        assert_eq!(latest.data, fi.data);
        assert_eq!(latest.version_id, Some(version));
        assert_eq!(
            source
                .expect("source observation must finish")
                .expect_err("user source metadata must have moved")
                .kind(),
            std::io::ErrorKind::NotFound
        );
        assert_eq!(
            (at_entry, after_cancel, after_drain),
            ((true, generation + 1), (true, generation + 1), (false, generation + 2)),
            "a real user source mutation must remain counted through its cancelled caller and physical drain"
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn target_rename_cancellation_retains_real_namespace_and_scanner_owners() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        let ctx = Arc::new(InstanceContext::new());
        let sibling = Arc::new(InstanceContext::new());
        let root = tempfile::tempdir().expect("root");
        let disk = target_disk(&ctx, root.path(), Uuid::new_v4()).await;
        let store = super::super::tests::build_store_with_ctx(ctx.clone());
        let fi = target_file_info("destination", Uuid::new_v4(), b"physically-owned");
        seed_target(&disk, "target-bucket", "staged", fi.clone()).await;
        let (token, _) = store
            .acquire_scanner_publication_lease(0, crate::runtime::instance::SCANNER_PUBLICATION_LEASE_TTL)
            .await
            .expect("real scanner token in A");
        let destination = disk
            .get_object_path_for_io_if_local("target-bucket", "destination/xl.meta")
            .expect("local disk")
            .expect("destination IO path");
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let _hook = hooks::install(&destination, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        });
        let disk_ref = disk.endpoint().to_string();
        let mut rename = Box::pin(store.rename_local_data(
            &disk_ref,
            ("target-bucket", "staged"),
            &fi,
            ("target-bucket", "destination"),
            Some(token),
        ));
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::select! {
                result = &mut rename => panic!("rename completed before physical pause: {result:?}"),
                entered = entered_rx => entered.expect("physical rename entered"),
            }
        })
        .await
        .expect("bounded physical entry");
        let Disk::Local(wrapper) = disk.as_ref() else {
            panic!("fixture must use a local disk");
        };
        assert!(
            wrapper.background_io_active_for_tests(),
            "a verified scanner publication must retain background admission on the receiving disk"
        );
        drop(rename);
        assert!(
            wrapper.background_io_active_for_tests(),
            "native publication keeps admission after RPC cancellation"
        );
        assert!(
            !store.scanner_data_usage_publication_blocked().await,
            "a pending namespace commit is not a local publication barrier"
        );
        assert!(ctx.namespace_commits_pending());
        assert!(!sibling.namespace_commits_pending());
        // The pending physical rename owns the namespace commit, which is
        // ordinary namespace activity and no longer fences another scanner
        // admission on the same token.
        drop(
            store
                .acquire_scanner_publication_lease_guard(token)
                .await
                .expect("a pending ordinary rename does not fence another scanner admission"),
        );
        assert!(store.release_scanner_publication_lease(token).await, "remove registered token");
        let gate = ctx.data_movement_operation_gate();
        assert!(
            gate.clone().try_write_owned().is_err(),
            "physical operation still owns the scanner read guard"
        );
        drop(release_tx);
        let _drained = tokio::time::timeout(std::time::Duration::from_secs(10), gate.write_owned())
            .await
            .expect("physical tail must release scanner guard");
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while ctx.namespace_commits_pending() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("namespace owner drains");
        let read = disk
            .read_version(
                "target-bucket",
                "target-bucket",
                "destination",
                &fi.version_id.expect("version").to_string(),
                &crate::disk::ReadOptions {
                    read_data: true,
                    ..Default::default()
                },
            )
            .await
            .expect("read actual late commit");
        assert_eq!(read.data, fi.data);
        assert!(ctx.namespace_commit_generation() >= 2);
        assert_eq!(sibling.namespace_commit_generation(), 0);
    }

    #[tokio::test]
    async fn target_ready_rejects_unknown_foreign_released_and_expired_scanner_tokens() {
        let ctx = Arc::new(InstanceContext::new());
        let other = Arc::new(InstanceContext::new());
        let store = super::super::tests::build_store_with_ctx(ctx.clone());
        let other_store = super::super::tests::build_store_with_ctx(other);
        let root = tempfile::tempdir().expect("root");
        let disk = target_disk(&ctx, root.path(), Uuid::new_v4()).await;
        let fi = target_file_info("destination", Uuid::new_v4(), b"unchanged");
        let before = seed_target(&disk, "target-bucket", "staged", fi.clone()).await;
        let ttl = crate::runtime::instance::SCANNER_PUBLICATION_LEASE_TTL;
        let (foreign, _) = other_store.acquire_scanner_publication_lease(0, ttl).await.expect("B token");
        let (released, _) = store.acquire_scanner_publication_lease(0, ttl).await.expect("A token");
        assert!(store.release_scanner_publication_lease(released).await);
        let (valid, _) = store.acquire_scanner_publication_lease(0, ttl).await.expect("new A token");
        for token in [Uuid::new_v4(), foreign, released] {
            assert!(
                store
                    .rename_local_data(
                        &disk.endpoint().to_string(),
                        ("target-bucket", "staged"),
                        &fi,
                        ("target-bucket", "destination"),
                        Some(token)
                    )
                    .await
                    .is_err()
            );
        }
        tokio::time::pause();
        tokio::time::advance(ttl + std::time::Duration::from_secs(1)).await;
        tokio::time::resume();
        assert!(
            store
                .rename_local_data(
                    &disk.endpoint().to_string(),
                    ("target-bucket", "staged"),
                    &fi,
                    ("target-bucket", "destination"),
                    Some(valid)
                )
                .await
                .is_err(),
            "expired real token"
        );
        let _ = other_store.release_scanner_publication_lease(foreign).await;
        assert_eq!(
            tokio::fs::read(root.path().join("target-bucket/staged/xl.meta"))
                .await
                .expect("source bytes"),
            before
        );
        assert!(!root.path().join("target-bucket/destination").exists());
        assert!(!ctx.namespace_commits_pending());
    }

    #[tokio::test]
    async fn observational_lease_renames_only_the_observed_usage_object() {
        let ctx = Arc::new(InstanceContext::new());
        let root = tempfile::tempdir().expect("target root");
        let disk = target_disk(&ctx, root.path(), Uuid::new_v4()).await;
        let store = super::super::tests::build_store_with_ctx(ctx.clone());
        let disk_ref = disk.endpoint().to_string();
        let volume = crate::disk::RUSTFS_META_BUCKET;
        let observed_path = format!(
            "{}/{}",
            crate::disk::BUCKET_META_PREFIX,
            rustfs_data_usage::DATA_USAGE_OBSERVED_OBJECT_NAME
        );
        let source_path = format!("{}/.staged-observation", crate::disk::BUCKET_META_PREFIX);
        let fi = target_file_info(&observed_path, Uuid::new_v4(), b"non-authoritative");
        seed_target(&disk, volume, &source_path, fi.clone()).await;

        let pending = ctx.begin_namespace_commit();
        let (token, generation) = store
            .acquire_scanner_publication_lease_with_purpose(0, crate::runtime::instance::SCANNER_PUBLICATION_LEASE_TTL, true)
            .await
            .expect("observational lease should permit a pending namespace commit");
        let error = store
            .rename_local_data(&disk_ref, (volume, &source_path), &fi, (volume, "buckets/.usage.v2.json"), Some(token))
            .await
            .expect_err("observational token must not authorize the authoritative usage path");
        assert!(error.to_string().contains("observed usage publication"));
        assert!(root.path().join(volume).join(&source_path).join("xl.meta").exists());

        store
            .rename_local_data(&disk_ref, (volume, &source_path), &fi, (volume, &observed_path), Some(token))
            .await
            .expect("observational token may rename only the observed usage key");
        assert!(
            store
                .validate_scanner_publication_lease_with_purpose(token, generation, true)
                .await
                .is_ok(),
            "namespace commits do not invalidate the movement-only observation lease"
        );
        let wrong_purpose = store
            .validate_scanner_publication_lease_with_purpose(token, generation, false)
            .await
            .expect_err("the same token must not validate as authoritative");
        assert!(wrong_purpose.to_string().contains("purpose"));
        drop(pending);
        assert!(store.release_scanner_publication_lease(token).await);
        let observed = disk
            .read_version(
                volume,
                volume,
                &observed_path,
                &fi.version_id.expect("fixture version").to_string(),
                &crate::disk::ReadOptions {
                    read_data: true,
                    ..Default::default()
                },
            )
            .await
            .expect("observed metadata should be present");
        assert_eq!(observed.data.as_deref(), Some(&b"non-authoritative"[..]));
    }

    #[tokio::test]
    async fn completed_namespace_commit_keeps_scanner_target_admission() {
        use futures::FutureExt;
        use std::time::{Duration, Instant};
        use tokio::time::timeout;

        let ttl = crate::runtime::instance::SCANNER_PUBLICATION_LEASE_TTL;
        let ctx = Arc::new(InstanceContext::new());
        let root = tempfile::tempdir().expect("target root");
        let user_volume = "target-bucket";
        let metadata_volume = ".rustfs.sys/tmp";
        let setup = std::panic::AssertUnwindSafe(timeout(ttl / 2, async {
            let disk = target_disk(&ctx, root.path(), Uuid::new_v4()).await;
            let old_time = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("fixed fixture modtime");
            let new_time = old_time + time::Duration::seconds(1);
            let mut user_old = target_file_info("destination", Uuid::new_v4(), b"user-before-scan");
            let mut user_new = target_file_info("destination", Uuid::new_v4(), b"user-after-scan");
            let mut metadata_old = target_file_info("destination", Uuid::new_v4(), b"metadata-before-stale-admission");
            let mut metadata_new = target_file_info("destination", Uuid::new_v4(), b"metadata-from-stale-scan");
            user_old.mod_time = Some(old_time);
            metadata_old.mod_time = Some(old_time);
            user_new.mod_time = Some(new_time);
            metadata_new.mod_time = Some(new_time);
            seed_target(&disk, user_volume, "destination", user_old).await;
            seed_target(&disk, user_volume, "staged", user_new.clone()).await;
            let metadata_before = seed_target(&disk, metadata_volume, "destination", metadata_old.clone()).await;
            seed_target(&disk, metadata_volume, "staged", metadata_new.clone()).await;
            (disk, user_new, metadata_old, metadata_new, metadata_before)
        }))
        .catch_unwind()
        .await;
        let (disk, user_new, metadata_old, metadata_new, metadata_before) = match setup {
            Ok(Ok(setup)) => setup,
            Ok(Err(error)) => {
                let retained = root.keep();
                panic!("fixture initialization must finish before lease acquisition: {error}; retained={retained:?}");
            }
            Err(panic) => {
                let retained = root.keep();
                eprintln!("fixture setup panicked; retained={retained:?}");
                std::panic::resume_unwind(panic);
            }
        };
        let store = super::super::tests::build_store_with_ctx(ctx.clone());
        let disk_ref = disk.endpoint().to_string();
        let metadata_path = root.path().join(metadata_volume).join("destination/xl.meta");
        let read_options = crate::disk::ReadOptions {
            read_data: true,
            ..Default::default()
        };
        let namespace_before = ctx.namespace_commit_generation();
        let namespace_completed = namespace_before.checked_add(2).expect("one begin and one physical drain");
        let movement_before = ctx.data_movement_generation();
        let operation_epoch_before = ctx.data_movement_operation_epoch();
        let mut acquired_token = None;

        // Use real monotonic time: expiry must not supply a false rejection.
        let started = Instant::now();
        let observations = std::panic::AssertUnwindSafe(timeout(ttl / 2, async {
            assert!(!ctx.namespace_commits_pending(), "all fixture writes precede the baseline");
            let (token, generation) = store
                .acquire_scanner_publication_lease(movement_before, ttl)
                .await
                .expect("precondition: acquire a real current lease");
            acquired_token = Some(token);
            assert_eq!(generation, movement_before);
            store
                .validate_scanner_publication_lease(token, movement_before)
                .await
                .expect("precondition: validate succeeds before the ordinary commit");
            drop(
                store
                    .acquire_scanner_publication_lease_guard(token)
                    .await
                    .expect("precondition: actual target guard lookup accepts the live token"),
            );
            assert_eq!(ctx.namespace_commit_generation(), namespace_before);
            store
                .rename_local_data(&disk_ref, (user_volume, "staged"), &user_new, (user_volume, "destination"), None)
                .await
                .expect("precondition: complete a real ordinary rename after the successful lease checks");
            let ordinary = disk
                .read_version(user_volume, user_volume, "destination", "", &read_options)
                .await
                .expect("precondition: read latest ordinary committed body");
            assert_eq!(ordinary.data, user_new.data);
            assert_eq!(ordinary.version_id, user_new.version_id);
            while ctx.namespace_commits_pending() {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                ctx.namespace_commit_generation(),
                namespace_completed,
                "ordinary physical owner must fully drain"
            );
            assert_eq!(ctx.data_movement_generation(), movement_before);
            assert_eq!(ctx.data_movement_operation_epoch(), operation_epoch_before);

            // Collect both admissions and the physical result before asserting
            // rejection, so the first failure cannot hide the second entrypoint.
            let stale_validate = store.validate_scanner_publication_lease(token, movement_before).await;
            let target_rename = store
                .rename_local_data(
                    &disk_ref,
                    (metadata_volume, "staged"),
                    &metadata_new,
                    (metadata_volume, "destination"),
                    Some(token),
                )
                .await;
            let metadata_latest = disk
                .read_version(metadata_volume, metadata_volume, "destination", "", &read_options)
                .await;
            let metadata_after = tokio::fs::read(&metadata_path).await;
            let user_latest = disk
                .read_version(user_volume, user_volume, "destination", "", &read_options)
                .await;
            let final_state = (
                ctx.namespace_commits_pending(),
                ctx.namespace_commit_generation(),
                ctx.data_movement_generation(),
                ctx.data_movement_operation_epoch(),
            );
            (stale_validate, target_rename, metadata_latest, metadata_after, user_latest, final_state)
        }))
        .catch_unwind()
        .await;
        let observed_after = started.elapsed();
        // A table release does not drain an independently owned metadata call.
        // Collect every release outcome before checking either ownership chain.
        let cleanup = std::panic::AssertUnwindSafe(async {
            let mut releases = Vec::new();
            if let Some(token) = acquired_token {
                releases.push(
                    std::panic::AssertUnwindSafe(timeout(Duration::from_secs(5), store.release_scanner_publication_lease(token)))
                        .catch_unwind()
                        .await,
                );
            }
            let movement_guard = timeout(Duration::from_secs(5), ctx.data_movement_operation_gate().write_owned()).await;
            let namespace_drained = timeout(Duration::from_secs(5), async {
                while ctx.namespace_commits_pending() {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            let drained = releases.iter().all(|release| matches!(release, Ok(Ok(_))))
                && movement_guard.is_ok()
                && namespace_drained.is_ok();
            #[cfg(not(windows))]
            let drained = {
                use crate::disk::os::prepared_publication_test_hooks as hooks;

                let mut keys_drained = true;
                for volume in [user_volume, metadata_volume] {
                    // The physical lease uses the actual IO object directory,
                    // including descriptor-rooted aliases, not its xl.meta file.
                    let key_drained = match disk.get_object_path_for_io_if_local(volume, "destination") {
                        Some(Ok(path)) => timeout(Duration::from_secs(5), hooks::drain_namespace_key(&path))
                            .await
                            .is_ok(),
                        _ => false,
                    };
                    keys_drained &= key_drained;
                }
                drained && keys_drained
            };
            drop(movement_guard);
            if let Some(panic) = releases.into_iter().find_map(|release| release.err()) {
                std::panic::resume_unwind(panic);
            }
            drained
        })
        .catch_unwind()
        .await;
        // Generic cancelled IO cannot be proved drained by a namespace key.
        // Retain on any failed observation, even if best-effort cleanup succeeds.
        if !matches!(&observations, Ok(Ok((_, _, Ok(_), Ok(_), Ok(_), _)))) || !matches!(&cleanup, Ok(true)) {
            let retained = root.keep();
            eprintln!("fixture observations or physical cleanup incomplete; retained={retained:?}");
        }
        let observations = match observations {
            Ok(result) => result.expect("fixture timed out before complete observations; not a namespace rejection result"),
            Err(panic) => std::panic::resume_unwind(panic),
        };
        match cleanup {
            Ok(drained) => assert!(drained, "fixture physical cleanup must finish before deleting its root"),
            Err(panic) => std::panic::resume_unwind(panic),
        }
        assert!(
            observed_after < ttl,
            "fixture lease expired before observation: elapsed={observed_after:?}, ttl={ttl:?}"
        );
        assert!(
            observed_after < ttl / 2,
            "fixture exceeded its half-TTL observation budget: {observed_after:?}"
        );
        let (stale_validate, target_rename, metadata_latest, metadata_after, user_latest, final_state) = observations;
        let metadata_latest = metadata_latest.expect("observation: latest metadata must remain decodable");
        let metadata_after = metadata_after.expect("observation: read raw destination xl.meta");
        let user_latest = user_latest.expect("observation: latest ordinary body must remain decodable");
        let metadata_changed = metadata_after != metadata_before;
        let latest_is_staged = metadata_latest.version_id == metadata_new.version_id && metadata_latest.data == metadata_new.data;
        eprintln!(
            "namespace admission observation: stale_validate={stale_validate:?}, target_rename={:?}, metadata_changed={metadata_changed}, latest_is_staged={latest_is_staged}, latest_version={:?}, latest_body={:?}, final_state={final_state:?}, elapsed={observed_after:?}, ttl={ttl:?}",
            target_rename.as_ref().map(|_| ()),
            metadata_latest.version_id,
            metadata_latest.data,
        );
        assert_eq!(final_state, (false, namespace_completed, movement_before, operation_epoch_before));
        assert_eq!(user_latest.data, user_new.data);
        assert_eq!(user_latest.version_id, user_new.version_id);
        // An ordinary commit that completed after the lease was granted is
        // namespace activity the scanner certifies per bucket; it is not a
        // reason to withhold the scanner-owned metadata rename.
        assert!(
            stale_validate.is_ok() && target_rename.is_ok(),
            "a completed ordinary commit must keep both admissions: validate={stale_validate:?}, target={:?}, metadata_changed={metadata_changed}",
            target_rename.as_ref().map(|_| ()),
        );
        assert!(metadata_changed, "the admitted target publishes the staged metadata");
        assert!(latest_is_staged, "latest metadata must be the published one");
        assert_ne!(metadata_latest.data, metadata_old.data);
    }

    #[tokio::test]
    async fn scanner_lease_allows_real_metadata_publication_after_an_ordinary_write() {
        use futures::FutureExt;
        use std::time::Duration;
        use tokio::time::timeout;

        let ctx = Arc::new(InstanceContext::new());
        let store = super::super::tests::build_store_with_ctx(ctx.clone());
        let root = tempfile::tempdir().expect("target root");
        let ttl = crate::runtime::instance::SCANNER_PUBLICATION_LEASE_TTL;
        let user_volume = "target-bucket";
        let metadata_volume = ".rustfs.sys/tmp";
        let setup = std::panic::AssertUnwindSafe(timeout(ttl / 2, async {
            let disk = target_disk(&ctx, root.path(), Uuid::new_v4()).await;
            let user_new = target_file_info("destination", Uuid::new_v4(), b"completed-user-write");
            let mut metadata_old = target_file_info("destination", Uuid::new_v4(), b"old-metadata");
            let mut metadata_new = target_file_info("destination", Uuid::new_v4(), b"metadata-from-renewed-scan");
            metadata_old.mod_time = Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("fixed old time"));
            metadata_new.mod_time = metadata_old.mod_time.map(|old| old + time::Duration::seconds(1));
            seed_target(&disk, user_volume, "staged", user_new.clone()).await;
            let metadata_before = seed_target(&disk, metadata_volume, "destination", metadata_old).await;
            seed_target(&disk, metadata_volume, "staged", metadata_new.clone()).await;
            (disk, user_new, metadata_new, metadata_before)
        }))
        .catch_unwind()
        .await;
        let (disk, user_new, metadata_new, metadata_before) = match setup {
            Ok(Ok(setup)) => setup,
            Ok(Err(error)) => {
                let retained = root.keep();
                panic!("fixture initialization must finish before lease acquisition: {error}; retained={retained:?}");
            }
            Err(panic) => {
                let retained = root.keep();
                eprintln!("fixture setup panicked; retained={retained:?}");
                std::panic::resume_unwind(panic);
            }
        };
        let disk_ref = disk.endpoint().to_string();
        let movement_generation = ctx.data_movement_generation();
        let namespace_generation = store.scanner_namespace_mutation_generation();
        let read_options = crate::disk::ReadOptions {
            read_data: true,
            ..Default::default()
        };
        let mut tokens = Vec::new();
        let result = std::panic::AssertUnwindSafe(timeout(ttl / 2, async {
            let (old_token, _) = store
                .acquire_scanner_publication_lease(movement_generation, ttl)
                .await
                .expect("original lease");
            tokens.push(old_token);
            store
                .rename_local_data(&disk_ref, (user_volume, "staged"), &user_new, (user_volume, "destination"), None)
                .await
                .expect("ordinary namespace write");
            while ctx.namespace_commits_pending() {
                tokio::task::yield_now().await;
            }
            assert_eq!(ctx.namespace_commit_generation(), 2);
            assert_eq!(ctx.data_movement_generation(), movement_generation);
            let user_latest = disk
                .read_version(user_volume, user_volume, "destination", "", &read_options)
                .await
                .expect("latest ordinary committed object");
            assert_eq!(user_latest.version_id, user_new.version_id);
            assert_eq!(user_latest.data, user_new.data);
            store
                .validate_scanner_publication_lease(old_token, movement_generation)
                .await
                .expect("an ordinary write after the grant does not stale the lease");
            assert_eq!(
                ctx.scanner_publication_lease_generations(old_token).await,
                Some((
                    movement_generation,
                    Some(namespace_generation),
                    crate::runtime::instance::ScannerPublicationLeasePurpose::Authoritative,
                )),
                "validation must not refresh or discard the lease"
            );
            let (fresh_token, fresh_generation) = store
                .acquire_scanner_publication_lease(movement_generation, ttl)
                .await
                .expect("a new scan can acquire a current lease after the completed write");
            tokens.push(fresh_token);
            store
                .validate_scanner_publication_lease(fresh_token, fresh_generation)
                .await
                .expect("fresh lease validates");
            store
                .rename_local_data(
                    &disk_ref,
                    (metadata_volume, "staged"),
                    &metadata_new,
                    (metadata_volume, "destination"),
                    Some(fresh_token),
                )
                .await
                .expect("fresh lease authorizes real internal metadata publication");
            let latest = disk
                .read_version(metadata_volume, metadata_volume, "destination", "", &read_options)
                .await
                .expect("latest published metadata");
            let raw = tokio::fs::read(root.path().join(metadata_volume).join("destination/xl.meta"))
                .await
                .expect("raw published metadata");
            assert_eq!(latest.version_id, metadata_new.version_id);
            assert_eq!(latest.data, metadata_new.data);
            assert_ne!(raw, metadata_before);
            assert!(!ctx.namespace_commits_pending());
            assert_eq!(
                ctx.namespace_commit_generation(),
                2,
                "internal metadata does not mutate the user namespace"
            );
            assert_eq!(ctx.data_movement_generation(), movement_generation);
        }))
        .catch_unwind()
        .await;
        // A table release does not drain an independently owned metadata call.
        // Collect every release outcome before checking either ownership chain.
        let cleanup = std::panic::AssertUnwindSafe(async {
            let mut releases = Vec::new();
            for token in tokens {
                releases.push(
                    std::panic::AssertUnwindSafe(timeout(Duration::from_secs(5), store.release_scanner_publication_lease(token)))
                        .catch_unwind()
                        .await,
                );
            }
            let movement_guard = timeout(Duration::from_secs(5), ctx.data_movement_operation_gate().write_owned()).await;
            let namespace_drained = timeout(Duration::from_secs(5), async {
                while ctx.namespace_commits_pending() {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            let drained = releases.iter().all(|release| matches!(release, Ok(Ok(_))))
                && movement_guard.is_ok()
                && namespace_drained.is_ok();
            #[cfg(not(windows))]
            let drained = {
                use crate::disk::os::prepared_publication_test_hooks as hooks;

                let mut keys_drained = true;
                for volume in [user_volume, metadata_volume] {
                    // The physical lease uses the actual IO object directory,
                    // including descriptor-rooted aliases, not its xl.meta file.
                    let key_drained = match disk.get_object_path_for_io_if_local(volume, "destination") {
                        Some(Ok(path)) => timeout(Duration::from_secs(5), hooks::drain_namespace_key(&path))
                            .await
                            .is_ok(),
                        _ => false,
                    };
                    keys_drained &= key_drained;
                }
                drained && keys_drained
            };
            drop(movement_guard);
            if let Some(panic) = releases.into_iter().find_map(|release| release.err()) {
                std::panic::resume_unwind(panic);
            }
            drained
        })
        .catch_unwind()
        .await;
        // Generic cancelled IO cannot be proved drained by a namespace key.
        // Retain on any failed observation, even if best-effort cleanup succeeds.
        if !matches!(&result, Ok(Ok(()))) || !matches!(&cleanup, Ok(true)) {
            let retained = root.keep();
            eprintln!("fixture observations or physical cleanup incomplete; retained={retained:?}");
        }
        match result {
            Ok(result) => result.expect("publication must finish before the original lease can expire"),
            Err(panic) => std::panic::resume_unwind(panic),
        }
        match cleanup {
            Ok(drained) => assert!(drained, "fixture physical cleanup must finish before deleting its root"),
            Err(panic) => std::panic::resume_unwind(panic),
        }
        assert!(ctx.data_movement_operation_gate().try_write_owned().is_ok());
    }

    #[cfg(not(windows))]
    #[tokio::test]
    #[serial_test::serial]
    async fn target_ordinary_timeout_keeps_its_physical_namespace_owner() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        // Allow real fixture I/O to finish under load. Expire the operation
        // with virtual time only after its physical publication is paused.
        temp_env::async_with_vars([(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("60"))], async {
            let ctx = Arc::new(InstanceContext::new());
            let store = super::super::tests::build_store_with_ctx(ctx.clone());
            let root = tempfile::tempdir().expect("root");
            let disk = target_disk(&ctx, root.path(), Uuid::new_v4()).await;
            let fi = target_file_info("destination", Uuid::new_v4(), b"timed-out-physical-commit");
            seed_target(&disk, "target-bucket", "staged", fi.clone()).await;
            let path = disk
                .get_object_path_for_io_if_local("target-bucket", "destination/xl.meta")
                .expect("local")
                .expect("destination IO path");
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let _hook = hooks::install(&path, move || {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            });
            let disk_ref = disk.endpoint().to_string();
            let mut rename = Box::pin(store.rename_local_data(
                &disk_ref,
                ("target-bucket", "staged"),
                &fi,
                ("target-bucket", "destination"),
                None,
            ));
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::select! {
                    result = &mut rename => panic!("completed before physical pause: {result:?}"),
                    entered = entered_rx => entered.expect("physical entry"),
                }
            })
            .await
            .expect("bounded entry");
            tokio::time::pause();
            tokio::time::advance(std::time::Duration::from_secs(61)).await;
            tokio::time::resume();
            let result = tokio::time::timeout(std::time::Duration::from_secs(5), &mut rename)
                .await
                .expect("ordinary deadline remains enabled");
            assert!(matches!(result, Err(DiskError::Timeout)), "{result:?}");
            drop(rename);
            assert!(ctx.namespace_commits_pending(), "timeout is not a physical drain");
            drop(release_tx);
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while ctx.namespace_commits_pending() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("late physical owner drains");
            let read = disk
                .read_version(
                    "target-bucket",
                    "target-bucket",
                    "destination",
                    &fi.version_id.expect("version").to_string(),
                    &crate::disk::ReadOptions {
                        read_data: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("read actual timeout tail");
            assert_eq!(read.data, fi.data);
        })
        .await;
    }

    #[test]
    fn endpoint_rpc_authority_preserves_port_and_ipv6_brackets() {
        let endpoint = Endpoint::try_from("https://127.0.0.1:9001/d1").expect("URL endpoint");
        assert_eq!(endpoint_rpc_authority(&endpoint).as_deref(), Some("127.0.0.1:9001"));

        let endpoint = Endpoint::try_from("https://[::1]:9002/d1").expect("IPv6 URL endpoint");
        assert_eq!(endpoint_rpc_authority(&endpoint).as_deref(), Some("[::1]:9002"));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn init_local_peer_publishes_complete_rpc_authority() {
        let previous = rustfs_common::get_global_local_node_name().await;
        let mut endpoint = Endpoint::try_from("https://127.0.0.1:9001/d1").expect("URL endpoint");
        endpoint.is_local = true;
        let endpoint_pools = EndpointServerPools(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 1,
            endpoints: Endpoints::from(vec![endpoint]),
            cmd_line: "rpc-authority-test".to_string(),
            platform: "test".to_string(),
        }]);

        let host = String::new();
        let port = "9000".to_string();
        init_local_peer(&endpoint_pools, &host, &port).await;
        assert_eq!(rustfs_common::try_get_global_local_node_name().as_deref(), Some("127.0.0.1:9001"));
        rustfs_common::set_global_local_node_name(&previous).await;
    }

    // Phase 5 follow-up (backlog#1052): registering local disks through the
    // ctx-explicit entry writes the passed context's registry only — the
    // process bootstrap context (and any other instance) stays clean, so a
    // future second server's disks cannot leak into the first one's registry.
    #[tokio::test]
    async fn init_local_disks_with_instance_ctx_isolates_disk_registry() {
        let temp_dir = tempfile::tempdir().expect("create temp disk dir");
        let endpoint_pools = single_local_disk_pools(temp_dir.path());
        let instance_ctx = Arc::new(InstanceContext::new());

        init_local_disks_with_instance_ctx(&instance_ctx, endpoint_pools)
            .await
            .expect("local disks should register into the passed context");

        let registered: Vec<String> = instance_ctx.local_disk_map().read().await.keys().cloned().collect();
        assert_eq!(registered.len(), 1, "the passed context must hold exactly the one local disk");
        assert_eq!(
            instance_ctx.local_disk_set_drives().read().await.len(),
            1,
            "the passed context must hold the pool/set/drive layout"
        );

        let bootstrap = crate::runtime::instance::bootstrap_ctx();
        let bootstrap_map = bootstrap.local_disk_map();
        let bootstrap_map = bootstrap_map.read().await;
        let sibling = InstanceContext::new();
        for key in &registered {
            assert!(
                !bootstrap_map.contains_key(key),
                "bootstrap context must not absorb a disk registered into an explicit context"
            );
            assert!(
                !sibling.local_disk_map().read().await.contains_key(key),
                "a sibling context must not observe another instance's disks"
            );
        }
    }

    #[tokio::test]
    async fn stale_local_disk_snapshot_cannot_repopulate_the_id_registry() {
        let temp_dir = tempfile::tempdir().expect("create temp disk dir");
        let endpoint_pools = single_local_disk_pools(temp_dir.path());
        let instance_ctx = Arc::new(InstanceContext::new());
        init_local_disks_with_instance_ctx(&instance_ctx, endpoint_pools)
            .await
            .expect("local disk should be registered");
        let disk = instance_ctx
            .local_disk_map()
            .read()
            .await
            .values()
            .find_map(|disk| disk.clone())
            .expect("registered local disk");
        let endpoint = disk.endpoint().to_string();
        let disk_id = Uuid::new_v4();

        let local_disk_map = instance_ctx.local_disk_map();
        let mut quarantine = local_disk_map.write().await;
        let replacement = new_disk(
            &disk.endpoint(),
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("replacement disk should initialize");
        assert!(!Arc::ptr_eq(&disk, &replacement));
        let task_ctx = instance_ctx.clone();
        let task_disk = disk.clone();
        let remember = tokio::spawn(async move { record_local_disk_id_if_active(&task_ctx, &task_disk, disk_id).await });
        tokio::task::yield_now().await;
        quarantine.insert(endpoint.clone(), Some(replacement.clone()));
        drop(quarantine);

        assert!(!remember.await.expect("stale lookup task should complete"));
        assert!(!instance_ctx.local_disk_id_map().read().await.contains_key(&disk_id));
        let active = instance_ctx
            .local_disk_map()
            .read()
            .await
            .get(&endpoint)
            .cloned()
            .flatten()
            .expect("replacement disk should remain registered");
        assert!(Arc::ptr_eq(&active, &replacement));
        assert!(record_local_disk_id_if_active(&instance_ctx, &replacement, disk_id).await);
        assert_eq!(instance_ctx.local_disk_id_map().read().await.get(&disk_id), Some(&endpoint));
    }

    #[test]
    fn fresh_capacity_replaces_only_capacity_fields() {
        let info = DiskInfo {
            total: 100,
            free: 60,
            used: 40,
            free_inodes: 7,
            used_inodes: 3,
            id: Some(uuid::Uuid::from_u128(1)),
            ..Default::default()
        };
        let fresh = DiskInfo {
            total: 100,
            free: 1,
            used: 99,
            fresh_capacity: true,
            ..Default::default()
        };

        let merged = with_fresh_capacity(info, fresh);
        assert_eq!((merged.total, merged.free, merged.used), (100, 1, 99));
        assert!(merged.fresh_capacity);
        assert_eq!((merged.free_inodes, merged.used_inodes), (7, 3), "placement checks inode headroom");
        assert_eq!(merged.id, Some(uuid::Uuid::from_u128(1)));
    }

    #[tokio::test]
    async fn get_disk_infos_queries_disks_in_parallel() {
        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let disks = vec![Some(0usize), None, Some(1usize), Some(2usize), Some(3usize)];
        let infos = tokio::time::timeout(
            Duration::from_secs(2),
            get_disk_infos_with(&disks, |idx| {
                let idx = *idx;
                let barrier = Arc::clone(&barrier);
                async move {
                    if idx == 3 {
                        return Err(DiskError::DiskNotFound);
                    }
                    barrier.wait().await;
                    Ok(DiskInfo {
                        endpoint: format!("disk-{idx}"),
                        ..Default::default()
                    })
                }
            }),
        )
        .await
        .expect("get_disk_infos must query disks concurrently rather than sequentially");

        assert_eq!(infos.len(), 5);
        assert_eq!(infos[0].as_ref().map(|info| info.endpoint.as_str()), Some("disk-0"));
        assert!(infos[1].is_none());
        assert_eq!(infos[2].as_ref().map(|info| info.endpoint.as_str()), Some("disk-1"));
        assert_eq!(infos[3].as_ref().map(|info| info.endpoint.as_str()), Some("disk-2"));
        assert!(infos[4].is_none());
    }

    #[tokio::test]
    async fn bare_local_path_promotion_rejects_foreign_host_and_admits_verified_local_identity() {
        let temp_dir = tempfile::tempdir().expect("create temp disk dir");
        let endpoint_pools = single_local_disk_pools(temp_dir.path());
        let instance_ctx = Arc::new(InstanceContext::new());
        init_local_disks_with_instance_ctx(&instance_ctx, endpoint_pools)
            .await
            .expect("local disk should be registered");
        let bare_path = temp_dir.path().to_str().expect("utf-8 temp path");
        let local_port = runtime_sources::rustfs_port();

        // A same-path URL owned by a foreign peer hostname or non-local IP must NEVER
        // resolve to this node's local Path disk, even when the port matches `rustfs_port()`.
        let foreign_host_url = format!("http://foreign-peer.example:{local_port}{bare_path}");
        assert!(
            bare_local_path_for_promoted_disk_ref(&instance_ctx, &foreign_host_url).is_none(),
            "foreign peer hostname must not fall back to local Path disk"
        );
        assert!(
            matches!(local_disk_candidate(&instance_ctx, &foreign_host_url).await, Err(DiskError::DiskNotFound)),
            "local_disk_candidate must reject same-path URL for foreign peer host"
        );

        let foreign_ip_url = format!("http://198.51.100.42:{local_port}{bare_path}");
        assert!(
            bare_local_path_for_promoted_disk_ref(&instance_ctx, &foreign_ip_url).is_none(),
            "foreign non-local IP must not fall back to local Path disk"
        );

        let wrong_port = if local_port == 9000 { 9001 } else { 9000 };
        let wrong_port_url = format!("http://127.0.0.1:{wrong_port}{bare_path}");
        assert!(
            bare_local_path_for_promoted_disk_ref(&instance_ctx, &wrong_port_url).is_none(),
            "mismatched port must not fall back to local Path disk"
        );

        // Once this node's promoted hostname is explicitly staged during Path->URL reload,
        // the exact staged host+port resolves to the local Path disk; dropping the guard
        // revokes that alias immediately.
        let staged_host = "promoted-node1.internal";
        let staged_url = format!("http://{staged_host}:{local_port}{bare_path}");
        assert!(bare_local_path_for_promoted_disk_ref(&instance_ctx, &staged_url).is_none());
        let staged_guard = instance_ctx.register_staged_local_identities([format!("{staged_host}:{local_port}")]);
        assert_eq!(
            bare_local_path_for_promoted_disk_ref(&instance_ctx, &staged_url).as_deref(),
            Some(bare_path)
        );
        let (admitted_disk, _) = local_disk_candidate(&instance_ctx, &staged_url)
            .await
            .expect("staged local promotion identity must admit local Path disk");
        assert_eq!(admitted_disk.endpoint().get_type(), EndpointType::Path);
        assert_eq!(admitted_disk.endpoint().get_file_path(), bare_path);
        drop(staged_guard);
        assert!(
            bare_local_path_for_promoted_disk_ref(&instance_ctx, &staged_url).is_none(),
            "dropping staged promotion guard must revoke staged alias"
        );

        // A verified local loopback IP matching `local_port` is also admitted while in Path mode.
        let loopback_url = format!("http://127.0.0.1:{local_port}{bare_path}");
        assert_eq!(
            bare_local_path_for_promoted_disk_ref(&instance_ctx, &loopback_url).as_deref(),
            Some(bare_path)
        );
    }

    #[test]
    fn remote_lock_peer_addr_strips_disk_path_to_share_control_channel() {
        let ep = Endpoint::try_from("http://node02:9000/data/rustfs2").expect("valid URL endpoint");
        assert_eq!(remote_lock_peer_addr(&ep), "http://node02:9000");
        assert_eq!(remote_lock_peer_addr(&ep), ep.grid_host());

        let v6_ep = Endpoint::try_from("https://[fd00::2]:9000/data/rustfs4").expect("valid IPv6 endpoint");
        assert_eq!(remote_lock_peer_addr(&v6_ep), "https://[fd00::2]:9000");
    }
}
