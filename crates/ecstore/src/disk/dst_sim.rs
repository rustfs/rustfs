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

//! Production `DiskAPI` adapter over [`rustfs_dst_runtime::disk::SimDiskIo`].
//!
//! Enables real `SetDisks` / `ECStore` erasure coding, SIMD Reed-Solomon,
//! HighwayHash256S bitrot framing, `xl.meta` `FileMeta`,recoverable deletes,
//! and production `HealOperations::heal_object` to execute deterministically
//! over in-memory crash-consistent drives with offline/EIO/`ENOSPC`, silent
//! bitrot, and ALICE `CrashSemantics::DirtySubsetAndSectorTear` power-loss
//! crashes.

#![cfg(feature = "dst")]

use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::io::{Cursor, Error as IoError, ErrorKind};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{
    Arc, Mutex, RwLock,
    atomic::{AtomicU32, Ordering},
};
use std::task::{Context, Poll};

use bytes::Bytes;
use rustfs_dst_faults::crash::{CrashPoint, CrashRegistry};
use rustfs_dst_runtime::{
    disk::{CrashSemantics, DiskError as SimErr, DiskFaultConfig, DiskIo, SimDiskIo},
    rng::{RngSource, SimRng},
};
use rustfs_filemeta::{
    FileInfo, FileInfoOpts, FileMeta, MetaCacheEntry, MetacacheWriter, ObjectPartInfo, RawFileInfo, ValidationMode, get_file_info,
};
use rustfs_madmin::info_commands::DiskMetrics;
use rustfs_utils::{
    HashAlgorithm,
    path::{SLASH_SEPARATOR, path_join_buf},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use tokio::io::AsyncWrite;
use uuid::Uuid;

use crate::bucket::utils::is_meta_bucketname;
use crate::cluster::rpc::peer_s3_client::S3PeerSys;
use crate::core::{
    pools::{PoolMeta, PoolMetaSaveGate},
    sets::Sets,
};
use crate::disk::{
    BoundedDeleteRecoveryDiscovery, BoundedDeleteRecoveryInspection, BoundedDeleteRecoverySettlement,
    BoundedDeleteRecoverySettlementReply, CHECK_PART_FILE_CORRUPT, CHECK_PART_FILE_NOT_FOUND, CHECK_PART_SUCCESS,
    CHECK_PART_UNKNOWN, CheckPartsResp, ConditionalFileUpdate, DELETE_RECOVERY_PROTOCOL_VERSION, DataDirDeleteStatus,
    DeleteOptions, DeleteRecoveryAction, DeleteRecoveryCursor, DeleteRecoveryDigest, DeleteRecoveryInspection,
    DeleteRecoveryJournal, DeleteRecoveryPage, DeleteRecoverySettlementOutcome, DeleteRecoveryState,
    DeleteRecoveryVersionIdentity, DeleteTransactionId, Disk, DiskAPI, DiskInfo, DiskInfoOptions, DiskLocation, DiskStore,
    FORMAT_CONFIG_FILE, FileInfoVersions, FileReader, FileWriter, GuardedFileInfoVersions, OldCurrentSize,
    PART_TRANSACTION_NEW_META, PART_TRANSACTION_OLD_META, PART_TRANSACTION_ROLLBACK, PartTransactionAction, RUSTFS_META_BUCKET,
    RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_TMP_BUCKET, ReadMultipleReq, ReadMultipleResp, ReadOptions, RenameDataResp,
    STORAGE_FORMAT_FILE, STORAGE_FORMAT_FILE_BACKUP, ScanGuard, UpdateMetadataOpts, VolumeInfo, WalkDirOptions,
    conv_part_err_to_int,
    endpoint::Endpoint,
    error::{DiskError, Error, Result},
    format::FormatV3,
    part_transaction_path, validate_delete_recovery_options, validate_format_control_path,
};
use crate::erasure::coding::{self, bitrot_verify};
use crate::layout::endpoints::{EndpointServerPools, Endpoints, PoolEndpoints};
use crate::runtime::instance::InstanceContext;
use crate::set_disk::SetDisks;
use crate::store::{ECStore, init_format::save_format_file};

const DST_DELETE_TX_DIR: &str = ".rustfs.sys/dst-del-tx";
const DEFAULT_SIM_CAPACITY_BYTES: u64 = 10 * 1024 * 1024 * 1024;
const DST_APPEND_DIRECTORY_SYNC_CACHE_LIMIT: usize = 4096;

fn sim_to_io_err(err: SimErr) -> IoError {
    match err {
        SimErr::NotFound(m) => IoError::new(ErrorKind::NotFound, m),
        SimErr::Offline => IoError::new(ErrorKind::NotConnected, "sim disk offline"),
        SimErr::NoSpace => IoError::new(ErrorKind::StorageFull, "sim disk full (ENOSPC)"),
        SimErr::InvalidPath(m) => IoError::new(ErrorKind::InvalidInput, m),
        SimErr::AlreadyExists(m) => IoError::new(ErrorKind::AlreadyExists, m),
        SimErr::Io(m) => IoError::other(m),
    }
}

fn map_sim_err(err: SimErr) -> Error {
    match err {
        SimErr::NotFound(_) => DiskError::FileNotFound,
        SimErr::Offline => DiskError::DiskNotFound,
        SimErr::NoSpace => DiskError::DiskFull,
        SimErr::InvalidPath(_) => DiskError::InvalidPath,
        SimErr::AlreadyExists(msg) => DiskError::Io(IoError::new(ErrorKind::AlreadyExists, msg)),
        SimErr::Io(msg) => DiskError::Io(IoError::other(msg)),
    }
}

fn map_volume_sim_err(err: SimErr) -> Error {
    match err {
        SimErr::NotFound(_) => DiskError::VolumeNotFound,
        other => map_sim_err(other),
    }
}

fn clean_rel(s: &str) -> &str {
    s.trim_matches('/')
}

fn join_vol_path(volume: &str, path: &str) -> Result<String> {
    let v = clean_rel(volume);
    if v.is_empty() || v.split('/').any(|seg| seg == "..") {
        return Err(DiskError::InvalidPath);
    }
    let p = clean_rel(path);
    if p.split('/').any(|seg| seg == "..") {
        return Err(DiskError::InvalidPath);
    }
    if p.is_empty() {
        Ok(v.to_string())
    } else {
        Ok(format!("{v}/{p}"))
    }
}

/// Async buffered writer staging bytes into `SimDiskIo`'s volatile page cache.
///
/// Matches real OS `open(O_CREAT|O_WRONLY)` + `write()` semantics: file bytes
/// remain dirty (`dirty_data = true`) until an explicit `fsync_file` barrier.
type SyncSimWriteFut = Pin<Box<dyn std::future::Future<Output = std::result::Result<(), SimErr>> + Send>>;

struct SimBufferedWriter {
    sim: SimDiskIo,
    rel_path: String,
    buf: Vec<u8>,
    dirty: bool,
    pending_write: std::sync::Mutex<Option<SyncSimWriteFut>>,
}

impl SimBufferedWriter {
    fn new(sim: SimDiskIo, rel_path: String, initial: Vec<u8>) -> Self {
        Self {
            sim,
            rel_path,
            buf: initial,
            dirty: false,
            pending_write: std::sync::Mutex::new(None),
        }
    }

    fn poll_commit(&mut self, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let mut guard = self.pending_write.lock().unwrap_or_else(|p| p.into_inner());
        if guard.is_none() && self.dirty {
            let sim = self.sim.clone();
            let path = self.rel_path.clone();
            let data = Bytes::from(self.buf.clone());
            *guard = Some(Box::pin(async move { sim.write_file(&path, data).await }));
        }
        if let Some(fut) = guard.as_mut() {
            match fut.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(res) => {
                    *guard = None;
                    res.map_err(sim_to_io_err)?;
                    self.dirty = false;
                }
            }
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for SimBufferedWriter {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, src: &[u8]) -> Poll<std::io::Result<usize>> {
        if self.sim.is_offline() {
            return Poll::Ready(Err(IoError::new(ErrorKind::NotConnected, "sim disk offline")));
        }
        let has_pending = self.pending_write.lock().unwrap_or_else(|p| p.into_inner()).is_some();
        if has_pending {
            match self.poll_commit(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) => {}
            }
        }
        self.buf.extend_from_slice(src);
        self.dirty = true;
        Poll::Ready(Ok(src.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.poll_commit(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.poll_commit(cx)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SimDeleteTxRecord {
    state: DeleteRecoveryState,
    journal: DeleteRecoveryJournal,
    backup_xl: Option<Vec<u8>>,
}

/// Deterministic simulated disk implementing production [`DiskAPI`] directly
/// on top of [`SimDiskIo`].
#[derive(Clone)]
pub struct DstSimDisk {
    node_id: String,
    pool_idx: usize,
    set_idx: usize,
    disk_idx: usize,
    endpoint: Endpoint,
    virtual_root: PathBuf,
    disk_id: Arc<RwLock<Option<Uuid>>>,
    sim: SimDiskIo,
    crash_registry: CrashRegistry,
    scanning: Arc<AtomicU32>,
    delete_tx_lock: Arc<tokio::sync::Mutex<()>>,
    cas_lock: Arc<tokio::sync::Mutex<()>>,
    configured_capacity: Arc<RwLock<Option<u64>>>,
    multipart_proof_authority: Arc<RwLock<Option<crate::disk::multipart_source::ProofVerificationContext>>>,
    append_directory_synced: Arc<Mutex<HashSet<String>>>,
}

impl Debug for DstSimDisk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DstSimDisk")
            .field("node_id", &self.node_id)
            .field("pool_idx", &self.pool_idx)
            .field("set_idx", &self.set_idx)
            .field("disk_idx", &self.disk_idx)
            .field("virtual_root", &self.virtual_root)
            .field("online", &!self.sim.is_offline())
            .finish()
    }
}

impl DstSimDisk {
    pub(crate) async fn is_bucket_directory_empty(&self, volume: &str) -> Result<bool> {
        self.ensure_online()?;
        match self.sim.stat(clean_rel(volume)).await {
            Ok(st) if !st.is_dir => return Ok(false),
            Ok(_) => {}
            Err(SimErr::NotFound(_)) => return Ok(true),
            Err(err) => return Err(map_sim_err(err)),
        }
        let mut directories = vec![String::new()];
        while let Some(directory) = directories.pop() {
            for entry in self.list_dir("", volume, &directory, -1).await? {
                if !entry.ends_with('/') {
                    return Ok(false);
                }
                directories.push(format!("{directory}{entry}"));
            }
        }
        Ok(true)
    }

    pub fn new(node_id: impl Into<String>, pool_idx: usize, set_idx: usize, disk_idx: usize, seed: u64) -> Self {
        let node = node_id.into();
        let derived_seed = seed
            ^ ((pool_idx as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15))
            ^ ((set_idx as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9))
            ^ ((disk_idx as u64).wrapping_mul(0x94D0_49BB_1331_11EB));
        Self::with_crash_registry(node, pool_idx, set_idx, disk_idx, SimRng::from_seed(derived_seed), CrashRegistry::new())
    }

    pub fn with_crash_registry(
        node_id: impl Into<String>,
        pool_idx: usize,
        set_idx: usize,
        disk_idx: usize,
        rng: SimRng,
        crash_registry: CrashRegistry,
    ) -> Self {
        let node = node_id.into();
        let virtual_path = format!("/dst-sim/{node}/pool{pool_idx}-set{set_idx}-disk{disk_idx}");
        let mut endpoint = Endpoint::try_from(virtual_path.as_str()).expect("valid dst-sim virtual path endpoint");
        endpoint.set_pool_index(pool_idx);
        endpoint.set_set_index(set_idx);
        endpoint.set_disk_index(disk_idx);
        let sim_id = format!("{node}:d{disk_idx}");
        Self {
            node_id: node,
            pool_idx,
            set_idx,
            disk_idx,
            endpoint,
            virtual_root: PathBuf::from(virtual_path),
            disk_id: Arc::new(RwLock::new(None)),
            sim: SimDiskIo::new(sim_id, rng),
            crash_registry,
            scanning: Arc::new(AtomicU32::new(0)),
            delete_tx_lock: Arc::new(tokio::sync::Mutex::new(())),
            cas_lock: Arc::new(tokio::sync::Mutex::new(())),
            configured_capacity: Arc::new(RwLock::new(None)),
            multipart_proof_authority: Arc::new(RwLock::new(None)),
            append_directory_synced: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    pub(crate) fn bind_multipart_proof_authority(
        &self,
        authority: &crate::disk::multipart_source::ProofVerificationContext,
    ) -> Result<()> {
        let mut guard = self.multipart_proof_authority.write().unwrap_or_else(|p| p.into_inner());
        *guard = Some(authority.clone());
        Ok(())
    }

    pub fn sim(&self) -> &SimDiskIo {
        &self.sim
    }

    pub fn crash_registry(&self) -> &CrashRegistry {
        &self.crash_registry
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn disk_index(&self) -> usize {
        self.disk_idx
    }

    pub fn set_online(&self, online: bool) {
        self.sim.set_offline(!online);
    }

    pub fn set_offline(&self, offline: bool) {
        self.sim.set_offline(offline);
    }

    pub fn set_capacity_bytes(&self, capacity_bytes: Option<u64>) {
        if let Ok(mut guard) = self.configured_capacity.write() {
            *guard = capacity_bytes;
        }
        self.sim.set_capacity_bytes(capacity_bytes);
    }

    pub fn set_faults(&self, faults: DiskFaultConfig) {
        if let Ok(mut guard) = self.configured_capacity.write() {
            *guard = faults.capacity_bytes;
        }
        self.sim.set_faults(faults);
    }

    pub fn set_crash_semantics(&self, semantics: CrashSemantics) {
        self.sim.set_crash_semantics(semantics);
    }

    pub fn crash_and_reboot(&self) {
        self.sim.crash_and_reboot();
        self.append_directory_synced
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
    }

    pub fn crash_and_reboot_alice(&self) {
        self.sim.crash_and_reboot_alice();
        self.append_directory_synced
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
    }

    fn invalidate_append_directory_synced(&self, rel_path: &str) {
        let prefix = format!("{rel_path}/");
        let mut synced = self
            .append_directory_synced
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !synced.is_empty() {
            synced.retain(|cached| cached != rel_path && !cached.starts_with(&prefix));
        }
    }

    pub fn inject_bitrot(&self, rel_path: &str) -> bool {
        self.sim.inject_bitrot(rel_path)
    }

    pub fn inject_tail_truncate(&self, rel_path: &str, trim_bytes: usize) -> bool {
        self.sim.inject_tail_truncate(rel_path, trim_bytes)
    }

    fn ensure_online(&self) -> Result<()> {
        if self.sim.is_offline() {
            Err(DiskError::DiskNotFound)
        } else {
            Ok(())
        }
    }

    fn check_crash_point(&self, point: CrashPoint, volume: &str, key: &str) -> Result<()> {
        let trimmed_key = clean_rel(key);
        let full_key = format!("{}/{trimmed_key}", clean_rel(volume));
        let fired = self
            .crash_registry
            .take_if_armed_on_drive(point, trimmed_key, &self.node_id, self.disk_idx)
            || self
                .crash_registry
                .take_if_armed_on_drive(point, &full_key, &self.node_id, self.disk_idx);
        if fired {
            self.crash_and_reboot();
            return Err(DiskError::FaultyDisk);
        }
        Ok(())
    }

    /// Persist directory entries from root `""` down through every component of `dir_path`
    /// so newly created intermediate directories survive `SimDiskIo::crash_and_reboot`
    /// (including ALICE `DirtySubsetAndSectorTear`).
    async fn fsync_parent_chain(&self, dir_path: &str) -> Result<()> {
        self.sim.fsync_dir("").await.map_err(map_sim_err)?;
        let cleaned = clean_rel(dir_path);
        if cleaned.is_empty() {
            return Ok(());
        }
        let mut cur = String::new();
        for seg in cleaned.split('/').filter(|s| !s.is_empty()) {
            if !cur.is_empty() {
                cur.push('/');
            }
            cur.push_str(seg);
            self.sim.fsync_dir(&cur).await.map_err(map_sim_err)?;
        }
        Ok(())
    }

    async fn ensure_volume_exists(&self, volume: &str) -> Result<()> {
        let vol = clean_rel(volume);
        if vol.is_empty() {
            return Err(DiskError::InvalidPath);
        }
        if is_meta_bucketname(vol) {
            self.sim.create_dir_all(vol).await.map_err(map_sim_err)?;
            return Ok(());
        }
        match self.sim.stat(vol).await {
            Ok(st) if st.is_dir => Ok(()),
            Ok(_) => Err(DiskError::VolumeNotFound),
            Err(e) => Err(map_volume_sim_err(e)),
        }
    }

    async fn write_durable_file(&self, rel_path: &str, data: Bytes) -> Result<()> {
        let parent = rel_path.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
        if !parent.is_empty() {
            self.sim.create_dir_all(parent).await.map_err(map_sim_err)?;
        }
        let tmp_name = format!(".dst-tmp-{}", Uuid::new_v4());
        let tmp_path = if parent.is_empty() {
            tmp_name
        } else {
            format!("{parent}/{tmp_name}")
        };
        self.sim.write_file(&tmp_path, data).await.map_err(map_sim_err)?;
        self.sim.fsync_file(&tmp_path).await.map_err(map_sim_err)?;
        self.sim.rename(&tmp_path, rel_path).await.map_err(map_sim_err)?;
        self.fsync_parent_chain(parent).await?;
        Ok(())
    }

    fn load_filemeta_preserving_inline(raw: &[u8]) -> Result<FileMeta> {
        let (mut fm, inline_buf) = FileMeta::load_with_borrowed_inline_data(raw)?;
        if !inline_buf.is_empty() {
            fm.data.update(inline_buf);
        }
        Ok(fm)
    }

    fn delete_tx_path(volume: &str, tx: Uuid) -> Result<String> {
        let vol = clean_rel(volume);
        if vol.is_empty() || vol.split('/').any(|seg| seg == "..") {
            return Err(DiskError::InvalidPath);
        }
        Ok(format!("{DST_DELETE_TX_DIR}/{vol}/{tx}.json"))
    }

    async fn read_live_versions_and_digest(
        &self,
        volume: &str,
        object: &str,
    ) -> Result<(Option<Bytes>, Option<DeleteRecoveryDigest>, Vec<DeleteRecoveryVersionIdentity>)> {
        let xl_path = join_vol_path(volume, &format!("{}/{STORAGE_FORMAT_FILE}", clean_rel(object)))?;
        match self.sim.read_file(&xl_path).await {
            Ok(bytes) => {
                let digest: DeleteRecoveryDigest = Sha256::digest(&bytes).into();
                let fm = Self::load_filemeta_preserving_inline(&bytes)?;
                let versions = fm.get_file_info_versions(volume, object, true)?;
                let mut out = Vec::with_capacity(versions.versions.len());
                for fi in versions.versions {
                    out.push(DeleteRecoveryVersionIdentity::from_file_info(fi)?);
                }
                Ok((Some(bytes), Some(digest), out))
            }
            Err(SimErr::NotFound(_)) => Ok((None, None, Vec::new())),
            Err(e) => Err(map_sim_err(e)),
        }
    }

    fn compute_delete_inspection_fingerprint(
        tx: Uuid,
        object: &str,
        state: DeleteRecoveryState,
        journal: &Option<DeleteRecoveryJournal>,
        current_digest: Option<DeleteRecoveryDigest>,
        current_versions: &[DeleteRecoveryVersionIdentity],
        backup_digest: Option<DeleteRecoveryDigest>,
    ) -> DeleteRecoveryDigest {
        // Hash deterministic fields directly (avoiding `FileInfo::metadata` `HashMap`
        // `RandomState` iteration order nondeterminism across JSON deserializations!).
        let journal_sig = journal.as_ref().map(|j| {
            (
                j.protocol_version,
                &j.volume,
                &j.object,
                j.transaction,
                j.bucket_incarnation,
                j.original_digest,
                j.target_digest,
                &j.data_dirs,
                &j.deleted_versions,
                &j.predecessors,
            )
        });
        let encoded =
            serde_json::to_vec(&(tx, object, state, journal_sig, current_digest, current_versions.len(), backup_digest))
                .unwrap_or_default();
        Sha256::digest(encoded).into()
    }

    async fn load_delete_tx_record(&self, volume: &str, tx: Uuid) -> Result<Option<SimDeleteTxRecord>> {
        let tx_path = Self::delete_tx_path(volume, tx)?;
        match self.sim.read_file(&tx_path).await {
            Ok(bytes) => {
                let rec: SimDeleteTxRecord = serde_json::from_slice(&bytes).map_err(|_| DiskError::FileCorrupt)?;
                Ok(Some(rec))
            }
            Err(SimErr::NotFound(_)) => Ok(None),
            Err(e) => Err(map_sim_err(e)),
        }
    }

    async fn save_delete_tx_record(&self, volume: &str, tx: Uuid, rec: &SimDeleteTxRecord) -> Result<()> {
        let tx_path = Self::delete_tx_path(volume, tx)?;
        let encoded = serde_json::to_vec(rec).map_err(Error::other)?;
        self.write_durable_file(&tx_path, Bytes::from(encoded)).await
    }

    async fn remove_delete_tx_record(&self, volume: &str, tx: Uuid) -> Result<()> {
        let tx_path = Self::delete_tx_path(volume, tx)?;
        match self.sim.remove_file(&tx_path).await {
            Ok(()) | Err(SimErr::NotFound(_)) => {}
            Err(e) => return Err(map_sim_err(e)),
        }
        let parent = tx_path.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
        if !parent.is_empty() {
            let _ = self.sim.fsync_dir(parent).await;
        }
        Ok(())
    }

    async fn inspect_delete_tx_inner(&self, volume: &str, object: &str, transaction: Uuid) -> Result<DeleteRecoveryInspection> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let record = self.load_delete_tx_record(volume, transaction).await?;
        let (_, current_digest, current_versions) = self.read_live_versions_and_digest(volume, object).await?;
        let (state, journal, backup_digest) = match record {
            Some(rec) if rec.journal.object == object => {
                let bkp_digest = rec.backup_xl.as_ref().map(|b| Sha256::digest(b).into());
                (rec.state, Some(rec.journal), bkp_digest)
            }
            _ => (DeleteRecoveryState::Absent, None, None),
        };
        let fingerprint = Self::compute_delete_inspection_fingerprint(
            transaction,
            object,
            state,
            &journal,
            current_digest,
            &current_versions,
            backup_digest,
        );
        Ok(DeleteRecoveryInspection {
            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
            id: DeleteTransactionId {
                object: object.to_string(),
                transaction,
            },
            state,
            journal,
            current_digest,
            current_versions,
            backup_digest,
            rollback_data_complete: true,
            commit_data_safe: true,
            explicit_delete_safe: true,
            fingerprint,
        })
    }

    async fn apply_delete_requests_to_live(
        &self,
        volume: &str,
        object: &str,
        requests: &[FileInfo],
        force_del_marker: bool,
    ) -> Result<(Option<Vec<u8>>, Option<Bytes>, Vec<Uuid>, Vec<DeleteRecoveryVersionIdentity>)> {
        let obj_dir = join_vol_path(volume, object)?;
        let xl_path = format!("{obj_dir}/{STORAGE_FORMAT_FILE}");
        let (old_raw_bytes, _, original_versions) = self.read_live_versions_and_digest(volume, object).await?;
        let old_vec = old_raw_bytes.as_ref().map(|b| b.to_vec());

        let mut fm = match &old_raw_bytes {
            Some(raw) => Self::load_filemeta_preserving_inline(raw)?,
            None => FileMeta::new(),
        };
        let before_dirs: HashSet<Uuid> = fm
            .get_data_dirs()
            .unwrap_or_default()
            .into_iter()
            .flatten()
            .filter(|id| !id.is_nil())
            .collect();

        let had_live = old_raw_bytes.is_some();
        for fi in requests {
            let is_del_marker = (fi.deleted && fi.mark_deleted) || (force_del_marker && fi.deleted);
            if is_del_marker {
                fm.add_version(fi.clone())?;
            } else if had_live {
                let _ = fm.delete_version(fi)?;
            }
        }

        let after_dirs: HashSet<Uuid> = fm
            .get_data_dirs()
            .unwrap_or_default()
            .into_iter()
            .flatten()
            .filter(|id| !id.is_nil())
            .collect();
        let removed_data_dirs: Vec<Uuid> = before_dirs.difference(&after_dirs).copied().collect();

        let target_bytes = if fm.versions.is_empty() {
            match self.sim.remove_file(&xl_path).await {
                Ok(()) => {
                    let _ = self.fsync_parent_chain(&obj_dir).await;
                }
                Err(SimErr::NotFound(_)) => {}
                Err(e) => return Err(map_sim_err(e)),
            }
            None
        } else {
            let marshaled = Bytes::from(fm.marshal_msg()?);
            self.write_durable_file(&xl_path, marshaled.clone()).await?;
            Some(marshaled)
        };

        Ok((old_vec, target_bytes, removed_data_dirs, original_versions))
    }

    async fn cleanup_empty_ancestors(&self, volume: &str, object: &str) {
        let vol = clean_rel(volume);
        let mut cur = match join_vol_path(volume, object) {
            Ok(p) => p,
            Err(_) => return,
        };
        while cur != vol && cur.starts_with(vol) {
            let is_empty = self.sim.list_dir(&cur).await.is_ok_and(|entries| entries.is_empty());
            if !is_empty {
                break;
            }
            if self.sim.remove_dir_all(&cur).await.is_err() {
                break;
            }
            self.invalidate_append_directory_synced(&cur);
            let parent = cur.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
            if !parent.is_empty() {
                let _ = self.sim.fsync_dir(parent).await;
            }
            cur = parent.to_string();
        }
    }

    async fn scan_walk_recursive<W: AsyncWrite + Unpin + Send>(
        &self,
        bucket: &str,
        rel_dir: &str,
        opts: &WalkDirOptions,
        out: &mut MetacacheWriter<&mut W>,
        objs_returned: &mut i32,
    ) -> Result<bool> {
        let full_dir = join_vol_path(bucket, rel_dir)?;
        let entries = match self.sim.list_dir(&full_dir).await {
            Ok(e) => e,
            Err(SimErr::NotFound(_)) => {
                if rel_dir == clean_rel(&opts.base_dir) && opts.report_notfound {
                    return Err(DiskError::FileNotFound);
                }
                return Ok(false);
            }
            Err(e) => return Err(map_sim_err(e)),
        };

        // Check if `rel_dir` itself is an object containing `xl.meta`
        if !rel_dir.is_empty() && entries.iter().any(|e| e == STORAGE_FORMAT_FILE) {
            let xl_path = format!("{full_dir}/{STORAGE_FORMAT_FILE}");
            if let Ok(bytes) = self.sim.read_file(&xl_path).await {
                let mut skip_deleted = false;
                if !opts.incl_deleted
                    && let Ok(fi) = get_file_info(
                        &bytes,
                        bucket,
                        rel_dir,
                        "",
                        FileInfoOpts {
                            data: false,
                            include_free_versions: false,
                            include_part_checksums: false,
                        },
                    )
                    && fi.deleted
                {
                    skip_deleted = true;
                }
                let forward_ok = opts.forward_to.as_deref().is_none_or(|fwd| rel_dir >= clean_rel(fwd));
                let leaf_ok = opts
                    .identifier_tree_leaf
                    .as_deref()
                    .is_none_or(|leaf| crate::disk::identifier_tree_leaf_matches(&opts.base_dir, leaf, rel_dir));

                if !skip_deleted && forward_ok && leaf_ok {
                    if opts.limit > 0 && *objs_returned >= opts.limit {
                        return Ok(true);
                    }
                    let entry = MetaCacheEntry {
                        name: rel_dir.to_string(),
                        metadata: bytes.to_vec(),
                        ..Default::default()
                    };
                    out.write_obj(&entry).await.map_err(Error::other)?;
                    *objs_returned += 1;
                }
            }
        }

        // Collect known `data_dir` UUIDs in `rel_dir` so we don't descend into shard folders
        let mut data_dirs_to_skip = HashSet::new();
        if entries.iter().any(|e| e == STORAGE_FORMAT_FILE) {
            let xl_path = format!("{full_dir}/{STORAGE_FORMAT_FILE}");
            if let Ok(bytes) = self.sim.read_file(&xl_path).await
                && let Ok(fm) = FileMeta::load(&bytes)
                && let Ok(dds) = fm.get_data_dirs()
            {
                for dd in dds.into_iter().flatten() {
                    data_dirs_to_skip.insert(dd.to_string());
                }
            }
        }

        for name in entries {
            if name == STORAGE_FORMAT_FILE
                || name == STORAGE_FORMAT_FILE_BACKUP
                || name.starts_with('.')
                || data_dirs_to_skip.contains(&name)
            {
                continue;
            }
            if rel_dir == clean_rel(&opts.base_dir)
                && let Some(fp) = opts.filter_prefix.as_deref()
                && !fp.is_empty()
                && !name.starts_with(fp)
            {
                continue;
            }
            let child_rel = if rel_dir.is_empty() {
                name.clone()
            } else {
                format!("{rel_dir}/{name}")
            };
            let child_full = format!("{full_dir}/{name}");
            let Ok(st) = self.sim.stat(&child_full).await else {
                continue;
            };
            if !st.is_dir {
                continue;
            }

            if opts.recursive {
                if Box::pin(self.scan_walk_recursive(bucket, &child_rel, opts, out, objs_returned)).await? {
                    return Ok(true);
                }
            } else {
                // Non-recursive: check if child_rel has xl.meta directly, otherwise emit directory prefix
                let child_xl = format!("{child_full}/{STORAGE_FORMAT_FILE}");
                if let Ok(bytes) = self.sim.read_file(&child_xl).await {
                    if opts.limit > 0 && *objs_returned >= opts.limit {
                        return Ok(true);
                    }
                    let entry = MetaCacheEntry {
                        name: child_rel,
                        metadata: bytes.to_vec(),
                        ..Default::default()
                    };
                    out.write_obj(&entry).await.map_err(Error::other)?;
                    *objs_returned += 1;
                } else {
                    if opts.limit > 0 && *objs_returned >= opts.limit {
                        return Ok(true);
                    }
                    let entry = MetaCacheEntry {
                        name: format!("{child_rel}{SLASH_SEPARATOR}"),
                        ..Default::default()
                    };
                    out.write_obj(&entry).await.map_err(Error::other)?;
                    *objs_returned += 1;
                }
            }
        }

        Ok(false)
    }
}

#[async_trait::async_trait]
impl DiskAPI for DstSimDisk {
    fn to_string(&self) -> String {
        self.virtual_root.to_string_lossy().into_owned()
    }

    async fn is_online(&self) -> bool {
        !self.sim.is_offline()
    }

    fn is_local(&self) -> bool {
        true
    }

    fn host_name(&self) -> String {
        self.node_id.clone()
    }

    fn endpoint(&self) -> Endpoint {
        self.endpoint.clone()
    }

    async fn close(&self) -> Result<()> {
        Ok(())
    }

    async fn get_disk_id(&self) -> Result<Option<Uuid>> {
        self.ensure_online()?;
        let cached = *self.disk_id.read().unwrap_or_else(|p| p.into_inner());
        Ok(cached)
    }

    async fn set_disk_id(&self, id: Option<Uuid>) -> Result<()> {
        *self.disk_id.write().unwrap_or_else(|p| p.into_inner()) = id;
        Ok(())
    }

    fn path(&self) -> PathBuf {
        self.virtual_root.clone()
    }

    fn get_disk_location(&self) -> DiskLocation {
        DiskLocation {
            pool_idx: Some(self.pool_idx),
            set_idx: Some(self.set_idx),
            disk_idx: Some(self.disk_idx),
        }
    }

    async fn make_volume(&self, volume: &str) -> Result<()> {
        self.ensure_online()?;
        let vol = clean_rel(volume);
        if vol.is_empty() || vol.split('/').any(|seg| seg == "..") {
            return Err(DiskError::InvalidPath);
        }
        if self.sim.stat(vol).await.is_ok() {
            return Err(DiskError::VolumeExists);
        }
        self.sim.create_dir_all(vol).await.map_err(map_sim_err)?;
        self.fsync_parent_chain(vol).await?;
        Ok(())
    }

    async fn make_volumes(&self, volumes: Vec<&str>) -> Result<()> {
        for v in volumes {
            match self.make_volume(v).await {
                Ok(()) | Err(DiskError::VolumeExists) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    async fn list_volumes(&self) -> Result<Vec<VolumeInfo>> {
        self.ensure_online()?;
        let entries = self.sim.list_dir("").await.map_err(map_sim_err)?;
        let mut out = Vec::new();
        for name in entries {
            if name.starts_with('.') {
                continue;
            }
            if let Ok(st) = self.sim.stat(&name).await
                && st.is_dir
            {
                out.push(VolumeInfo {
                    name,
                    created: Some(OffsetDateTime::UNIX_EPOCH),
                });
            }
        }
        Ok(out)
    }

    async fn stat_volume(&self, volume: &str) -> Result<VolumeInfo> {
        self.ensure_online()?;
        let vol = clean_rel(volume);
        match self.sim.stat(vol).await {
            Ok(st) if st.is_dir => Ok(VolumeInfo {
                name: vol.to_string(),
                created: Some(OffsetDateTime::UNIX_EPOCH),
            }),
            Ok(_) => Err(DiskError::VolumeNotFound),
            Err(e) => Err(map_volume_sim_err(e)),
        }
    }

    async fn delete_volume(&self, volume: &str, force_delete: bool) -> Result<()> {
        self.ensure_online()?;
        let vol = clean_rel(volume);
        let st = self.sim.stat(vol).await.map_err(map_volume_sim_err)?;
        if !st.is_dir {
            return Err(DiskError::VolumeNotFound);
        }
        if !force_delete {
            let children = self.sim.list_dir(vol).await.map_err(map_sim_err)?;
            if !children.is_empty() {
                return Err(DiskError::VolumeNotEmpty);
            }
        }
        self.invalidate_append_directory_synced(vol);
        self.sim.remove_dir_all(vol).await.map_err(map_sim_err)?;
        self.sim.fsync_dir("").await.map_err(map_sim_err)?;
        Ok(())
    }

    async fn walk_dir<W: AsyncWrite + Unpin + Send>(&self, opts: WalkDirOptions, wr: &mut W) -> Result<()> {
        self.ensure_online()?;
        self.ensure_volume_exists(&opts.bucket).await?;
        let mut out = MetacacheWriter::new(wr);
        let mut objs_returned = 0;
        let base_dir = clean_rel(&opts.base_dir).to_string();
        let limit_reached = self
            .scan_walk_recursive(&opts.bucket, &base_dir, &opts, &mut out, &mut objs_returned)
            .await?;
        out.close_with_limit_reached(limit_reached).await.map_err(Error::other)?;
        Ok(())
    }

    async fn delete_version(
        &self,
        volume: &str,
        path: &str,
        fi: FileInfo,
        force_del_marker: bool,
        _opts: DeleteOptions,
    ) -> Result<()> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let (_, _, removed_data_dirs, _) = self
            .apply_delete_requests_to_live(volume, path, std::slice::from_ref(&fi), force_del_marker)
            .await?;
        let obj_dir = join_vol_path(volume, path)?;
        for dd in removed_data_dirs {
            let dd_path = format!("{obj_dir}/{dd}");
            let _ = self.sim.remove_dir_all(&dd_path).await;
        }
        if self.sim.stat(&obj_dir).await.is_ok() {
            let _ = self.sim.fsync_dir(&obj_dir).await;
        }
        self.cleanup_empty_ancestors(volume, path).await;
        Ok(())
    }

    async fn delete_versions(&self, volume: &str, versions: Vec<FileInfoVersions>, opts: DeleteOptions) -> Vec<Option<Error>> {
        let mut out = Vec::with_capacity(versions.len());
        for group in versions {
            let mut group_err = None;
            for fi in group.versions {
                if let Err(e) = self.delete_version(volume, &group.name, fi, false, opts.clone()).await {
                    group_err = Some(e);
                    break;
                }
            }
            out.push(group_err);
        }
        out
    }

    async fn delete_paths(&self, volume: &str, paths: &[String]) -> Result<()> {
        self.ensure_online()?;
        for p in paths {
            self.delete(
                volume,
                p,
                DeleteOptions {
                    recursive: true,
                    immediate: true,
                    ..Default::default()
                },
            )
            .await?;
        }
        Ok(())
    }

    async fn delete_version_recoverable(
        &self,
        volume: &str,
        object: &str,
        file_info: FileInfo,
        force_del_marker: bool,
        opts: DeleteOptions,
    ) -> Result<()> {
        validate_delete_recovery_options(&opts)?;
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let tx = opts.old_data_dir.ok_or(DiskError::FileCorrupt)?;
        let _guard = self.delete_tx_lock.lock().await;

        let (backup_xl, target_bytes, data_dirs, original_versions) = self
            .apply_delete_requests_to_live(volume, object, std::slice::from_ref(&file_info), force_del_marker)
            .await?;

        let original_digest = backup_xl.as_ref().map(|b| Sha256::digest(b).into());
        let target_digest = target_bytes.as_ref().map(|b| Sha256::digest(b).into());
        let journal = DeleteRecoveryJournal {
            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
            volume: volume.to_string(),
            object: object.to_string(),
            transaction: tx,
            bucket_incarnation: opts.delete_recovery_bucket_incarnation,
            original_digest,
            target_digest,
            data_dirs,
            deleted_versions: vec![file_info.version_id.unwrap_or_default()],
            requests: vec![file_info],
            original_versions,
            predecessors: Vec::new(),
        };
        let record = SimDeleteTxRecord {
            state: DeleteRecoveryState::NewPrepared,
            journal,
            backup_xl,
        };
        self.save_delete_tx_record(volume, tx, &record).await
    }

    async fn delete_versions_recoverable(
        &self,
        volume: &str,
        versions: Vec<FileInfoVersions>,
        opts: DeleteOptions,
    ) -> Vec<Option<DiskError>> {
        let mut out = Vec::with_capacity(versions.len());
        for group in versions {
            let mut group_err = None;
            for fi in group.versions {
                if let Err(e) = self
                    .delete_version_recoverable(volume, &group.name, fi, false, opts.clone())
                    .await
                {
                    group_err = Some(e);
                    break;
                }
            }
            out.push(group_err);
        }
        out
    }

    async fn supports_guarded_delete_versions(&self) -> Result<()> {
        Ok(())
    }

    async fn delete_versions_guarded_recoverable(
        &self,
        volume: &str,
        versions: Vec<GuardedFileInfoVersions>,
        opts: DeleteOptions,
    ) -> Vec<Option<DiskError>> {
        let plain: Vec<FileInfoVersions> = versions.into_iter().map(|g| g.group).collect();
        self.delete_versions_recoverable(volume, plain, opts).await
    }

    async fn has_delete_transaction_evidence(&self, volume: &str, object: &str) -> Result<bool> {
        let disc = self.discover_delete_transactions_bounded(volume, object, 16).await?;
        Ok(!disc.transactions.is_empty())
    }

    async fn discover_delete_transactions_bounded(
        &self,
        volume: &str,
        object: &str,
        max_entries: u32,
    ) -> Result<BoundedDeleteRecoveryDiscovery> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let tx_root = format!("{DST_DELETE_TX_DIR}/{}", clean_rel(volume));
        let entries = match self.sim.list_dir(&tx_root).await {
            Ok(e) => e,
            Err(SimErr::NotFound(_)) => {
                return Ok(BoundedDeleteRecoveryDiscovery {
                    transactions: Vec::new(),
                    visited: 0,
                    complete: true,
                });
            }
            Err(e) => return Err(map_sim_err(e)),
        };

        let mut transactions = Vec::new();
        let mut visited = 0u32;
        for entry in entries {
            if visited >= max_entries {
                return Ok(BoundedDeleteRecoveryDiscovery {
                    transactions,
                    visited,
                    complete: false,
                });
            }
            visited += 1;
            let Some(hex_id) = entry.strip_suffix(".json") else {
                continue;
            };
            let Ok(tx) = Uuid::parse_str(hex_id) else {
                continue;
            };
            if let Some(rec) = self.load_delete_tx_record(volume, tx).await?
                && rec.journal.object == object
            {
                transactions.push(DeleteTransactionId {
                    object: object.to_string(),
                    transaction: tx,
                });
            }
        }

        Ok(BoundedDeleteRecoveryDiscovery {
            transactions,
            visited,
            complete: true,
        })
    }

    async fn discover_delete_transactions(
        &self,
        volume: &str,
        object: Option<&str>,
        _cursor: Option<DeleteRecoveryCursor>,
        limit: u32,
    ) -> Result<DeleteRecoveryPage> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let tx_root = format!("{DST_DELETE_TX_DIR}/{}", clean_rel(volume));
        let entries = match self.sim.list_dir(&tx_root).await {
            Ok(e) => e,
            Err(SimErr::NotFound(_)) => {
                return Ok(DeleteRecoveryPage {
                    transactions: Vec::new(),
                    next: None,
                });
            }
            Err(e) => return Err(map_sim_err(e)),
        };
        let mut transactions = Vec::new();
        for entry in entries {
            if transactions.len() >= limit as usize {
                break;
            }
            let Some(hex_id) = entry.strip_suffix(".json") else {
                continue;
            };
            let Ok(tx) = Uuid::parse_str(hex_id) else {
                continue;
            };
            if let Some(rec) = self.load_delete_tx_record(volume, tx).await?
                && object.is_none_or(|target| rec.journal.object == target)
            {
                transactions.push(DeleteTransactionId {
                    object: rec.journal.object,
                    transaction: tx,
                });
            }
        }
        Ok(DeleteRecoveryPage {
            transactions,
            next: None,
        })
    }

    async fn inspect_delete_transaction(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
    ) -> Result<DeleteRecoveryInspection> {
        let _guard = self.delete_tx_lock.lock().await;
        self.inspect_delete_tx_inner(volume, object, transaction).await
    }

    async fn inspect_delete_transaction_bounded(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        _max_entries: u32,
    ) -> Result<BoundedDeleteRecoveryInspection> {
        let inspection = self.inspect_delete_transaction(volume, object, transaction).await?;
        Ok(BoundedDeleteRecoveryInspection { inspection, visited: 1 })
    }

    async fn settle_delete_transaction(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        expected_fingerprint: DeleteRecoveryDigest,
        action: DeleteRecoveryAction,
    ) -> Result<DeleteRecoveryInspection> {
        let _guard = self.delete_tx_lock.lock().await;
        let current = self.inspect_delete_tx_inner(volume, object, transaction).await?;
        if current.fingerprint != expected_fingerprint {
            return Err(DiskError::OutdatedXLMeta);
        }

        let obj_dir = join_vol_path(volume, object)?;
        let xl_path = format!("{obj_dir}/{STORAGE_FORMAT_FILE}");

        match action {
            DeleteRecoveryAction::PublishCommit => {
                if let Some(mut rec) = self.load_delete_tx_record(volume, transaction).await? {
                    rec.state = DeleteRecoveryState::QuorumCommitted;
                    self.save_delete_tx_record(volume, transaction, &rec).await?;
                }
            }
            DeleteRecoveryAction::DiscardLegacyOnDisk { .. }
            | DeleteRecoveryAction::DiscardLegacyGroupOnDisk { .. }
            | DeleteRecoveryAction::AdoptMarkerAfterPurge { .. }
            | DeleteRecoveryAction::AdoptHistoricalMarker { .. }
            | DeleteRecoveryAction::RollbackMarkersAfterPurge { .. }
            | DeleteRecoveryAction::FinishReplacedMarker { .. }
            | DeleteRecoveryAction::FinishSupersededMarker { .. } => {
                return Err(DiskError::UnsupportedDisk);
            }
            DeleteRecoveryAction::AdoptCommit { authority } => {
                let (backup_xl, _, _, _) = self
                    .apply_delete_requests_to_live(volume, object, &authority.requests, false)
                    .await?;
                let rec = SimDeleteTxRecord {
                    state: DeleteRecoveryState::QuorumCommitted,
                    journal: *authority,
                    backup_xl,
                };
                self.save_delete_tx_record(volume, transaction, &rec).await?;
            }
            DeleteRecoveryAction::FinishCommit => {
                if let Some(mut rec) = self.load_delete_tx_record(volume, transaction).await? {
                    for dd in &rec.journal.data_dirs {
                        let dd_path = format!("{obj_dir}/{dd}");
                        let _ = self.sim.remove_dir_all(&dd_path).await;
                    }
                    if rec.journal.target_digest.is_none() {
                        let _ = self.sim.remove_file(&xl_path).await;
                    }
                    if self.sim.stat(&obj_dir).await.is_ok() {
                        let _ = self.sim.fsync_dir(&obj_dir).await;
                    }
                    rec.state = DeleteRecoveryState::CommitFinished;
                    self.save_delete_tx_record(volume, transaction, &rec).await?;
                }
            }
            DeleteRecoveryAction::FinalizeCommit | DeleteRecoveryAction::DiscardLegacy => {
                self.remove_delete_tx_record(volume, transaction).await?;
                self.cleanup_empty_ancestors(volume, object).await;
            }
            DeleteRecoveryAction::Rollback => {
                if let Some(rec) = self.load_delete_tx_record(volume, transaction).await? {
                    match rec.backup_xl {
                        Some(old_bytes) => {
                            self.write_durable_file(&xl_path, Bytes::from(old_bytes)).await?;
                        }
                        None => {
                            let _ = self.sim.remove_file(&xl_path).await;
                            if self.sim.stat(&obj_dir).await.is_ok() {
                                let _ = self.sim.fsync_dir(&obj_dir).await;
                            }
                        }
                    }
                }
                self.remove_delete_tx_record(volume, transaction).await?;
                self.cleanup_empty_ancestors(volume, object).await;
            }
        }

        self.inspect_delete_tx_inner(volume, object, transaction).await
    }

    async fn settle_delete_transaction_bounded(
        &self,
        volume: &str,
        request: BoundedDeleteRecoverySettlement,
        _namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<BoundedDeleteRecoverySettlementReply> {
        let inspection = self
            .settle_delete_transaction(volume, &request.object, request.transaction, request.expected_fingerprint, request.action)
            .await?;
        Ok(BoundedDeleteRecoverySettlementReply {
            outcome: DeleteRecoverySettlementOutcome::Inspected(Box::new(inspection)),
            visited: 1,
        })
    }

    async fn write_metadata(&self, _org_volume: &str, volume: &str, path: &str, fi: FileInfo) -> Result<()> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let obj_dir = join_vol_path(volume, path)?;
        let xl_path = format!("{obj_dir}/{STORAGE_FORMAT_FILE}");

        let mut fm = match self.sim.read_file(&xl_path).await {
            Ok(existing) => Self::load_filemeta_preserving_inline(&existing).unwrap_or_else(|_| FileMeta::new()),
            Err(SimErr::NotFound(_)) => FileMeta::new(),
            Err(e) => return Err(map_sim_err(e)),
        };
        fm.add_version(fi)?;
        let encoded = Bytes::from(fm.marshal_msg()?);

        let tmp_dir = format!("{RUSTFS_META_TMP_BUCKET}/{}", Uuid::new_v4());
        let tmp_xl = format!("{tmp_dir}/{STORAGE_FORMAT_FILE}");
        self.sim.create_dir_all(&tmp_dir).await.map_err(map_sim_err)?;
        self.sim.write_file(&tmp_xl, encoded).await.map_err(map_sim_err)?;
        self.sim.fsync_file(&tmp_xl).await.map_err(map_sim_err)?;

        self.check_crash_point(CrashPoint::MetaWriteAfterTmpBeforeRename, volume, path)?;

        self.sim.create_dir_all(&obj_dir).await.map_err(map_sim_err)?;
        self.sim.rename(&tmp_xl, &xl_path).await.map_err(map_sim_err)?;
        self.fsync_parent_chain(&obj_dir).await?;
        let _ = self.sim.remove_dir_all(&tmp_dir).await;
        Ok(())
    }

    async fn update_metadata(&self, volume: &str, path: &str, fi: FileInfo, opts: &UpdateMetadataOpts) -> Result<()> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let obj_dir = join_vol_path(volume, path)?;
        let xl_path = format!("{obj_dir}/{STORAGE_FORMAT_FILE}");
        let raw = match self.sim.read_file(&xl_path).await {
            Ok(b) => b,
            Err(SimErr::NotFound(_)) if fi.version_id.is_some() => return Err(DiskError::FileVersionNotFound),
            Err(e) => return Err(map_sim_err(e)),
        };
        let mut fm = Self::load_filemeta_preserving_inline(&raw)?;
        if let Some(patch) = &opts.audited_replica_patch {
            if !fm.apply_replica_metadata_patch(volume, path, fi.version_id, patch)? {
                return Ok(());
            }
        } else {
            fm.update_object_version_with_opts(fi, opts.replace_user_metadata)?;
        }
        let encoded = Bytes::from(fm.marshal_msg()?);
        if opts.no_persistence {
            self.sim.write_file(&xl_path, encoded).await.map_err(map_sim_err)?;
            Ok(())
        } else {
            self.write_durable_file(&xl_path, encoded).await
        }
    }

    async fn read_version(
        &self,
        org_volume: &str,
        volume: &str,
        path: &str,
        version_id: &str,
        opts: &ReadOptions,
    ) -> Result<FileInfo> {
        self.ensure_online()?;
        if !org_volume.is_empty() && org_volume != volume {
            self.ensure_volume_exists(org_volume).await?;
        }
        self.ensure_volume_exists(volume).await?;
        let raw = match self.read_xl(volume, path, opts.read_data).await {
            Ok(r) => r,
            Err(DiskError::FileNotFound) if !version_id.is_empty() => return Err(DiskError::FileVersionNotFound),
            Err(e) => return Err(e),
        };
        let mut fi = get_file_info(
            &raw.buf,
            volume,
            path,
            version_id,
            FileInfoOpts {
                data: opts.read_data,
                include_free_versions: opts.incl_free_versions,
                include_part_checksums: false,
            },
        )?;
        fi.validate_for_metadata_read()?;
        if fi.is_canonical_delete_marker() {
            return Ok(fi);
        }
        if opts.read_data && (fi.data.as_ref().is_some_and(|d| !d.is_empty()) || fi.size == 0) {
            if fi.inline_data() {
                return Ok(fi);
            }
            if fi.size == 0 || fi.version_id.is_none_or(|v| v.is_nil()) {
                fi.set_inline_data();
                return Ok(fi);
            }
            if let Some(part) = fi.parts.first() {
                let part_rel = path_join_buf(&[
                    clean_rel(path),
                    fi.data_dir.map_or_else(String::new, |d| d.to_string()).as_str(),
                    &format!("part.{}", part.number),
                ]);
                let full_part = join_vol_path(volume, &part_rel)?;
                if self.sim.stat(&full_part).await.is_err() {
                    fi.set_inline_data();
                    return Ok(fi);
                }
            }
            fi.data = None;
        }
        Ok(fi)
    }

    async fn read_xl(&self, volume: &str, path: &str, _read_data: bool) -> Result<RawFileInfo> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let obj_dir = join_vol_path(volume, path)?;
        let xl_path = if obj_dir.ends_with(&format!("/{STORAGE_FORMAT_FILE}")) {
            obj_dir
        } else {
            format!("{obj_dir}/{STORAGE_FORMAT_FILE}")
        };
        let bytes = self.sim.read_file(&xl_path).await.map_err(map_sim_err)?;
        Ok(RawFileInfo { buf: bytes.to_vec() })
    }

    async fn read_metadata(&self, volume: &str, path: &str) -> Result<Bytes> {
        let raw = self.read_xl(volume, path, false).await?;
        Ok(Bytes::from(raw.buf))
    }

    /// Production atomic commit path (`LocalDisk::rename_data` equivalent) over `SimDiskIo`:
    ///
    /// 1. Load existing `dst_dir/xl.meta` (if present) preserving inline blobs for older versions,
    ///    and compute `old_current_size` & `has_old_data_dir`.
    /// 2. Merge `file_info` via `xlmeta.add_version` and serialize `new_meta_bytes`.
    /// 3. For non-inline erasure objects, `fsync_file` every `part.N` in `src_data`, move
    ///    `src_data -> dst_data`, and `fsync_dir` `dst_data` + `dst_dir` **before** committing
    ///    `xl.meta` (preventing ALICE out-of-order directory persistence from ever exposing an
    ///    `xl.meta` pointing to a non-durable `data_dir`).
    /// 4. Check `CrashPoint::RenameAfterDataRename`, stage & `fsync_file` `xl.meta.bkp` (when
    ///    overwriting), check `CrashPoint::RenameAfterBackupBeforeMetaCommit`, stage & `fsync_file`
    ///    `src_dir/xl.meta`, atomically `rename` to `dst_dir/xl.meta`, check
    ///    `CrashPoint::RenameAfterMetaCommit`, and `fsync_parent_chain(&dst_dir)`.
    async fn rename_data(
        &self,
        src_volume: &str,
        src_path: &str,
        file_info: FileInfo,
        dst_volume: &str,
        dst_path: &str,
    ) -> Result<RenameDataResp> {
        self.ensure_online()?;
        self.ensure_volume_exists(src_volume).await?;
        self.ensure_volume_exists(dst_volume).await?;

        let src_dir = join_vol_path(src_volume, src_path)?;
        let dst_dir = join_vol_path(dst_volume, dst_path)?;
        let dst_meta = format!("{dst_dir}/{STORAGE_FORMAT_FILE}");
        let bkp_meta = format!("{src_dir}/{STORAGE_FORMAT_FILE_BACKUP}");
        let src_meta = format!("{src_dir}/{STORAGE_FORMAT_FILE}");

        let existing_raw = match self.sim.read_file(&dst_meta).await {
            Ok(b) => Some(b),
            Err(SimErr::NotFound(_)) => None,
            Err(e) => return Err(map_sim_err(e)),
        };

        let mut xlmeta = FileMeta::new();
        let mut has_old_data_dir = None;
        let mut rollback_data_dir = None;
        let old_current_size = match &existing_raw {
            None => Some(OldCurrentSize::Absent),
            Some(old_bytes) => {
                if let Ok(loaded) = Self::load_filemeta_preserving_inline(old_bytes) {
                    xlmeta = loaded;
                    let vid = file_info.version_id.unwrap_or_default();
                    has_old_data_dir = xlmeta.find_unshared_data_dir_for_version(Some(vid));
                    rollback_data_dir = has_old_data_dir.or_else(|| {
                        xlmeta
                            .has_decodable_version(Some(vid))
                            .then(|| crate::disk::local::inline_metadata_rollback_dir(vid, &xlmeta))
                    });
                    if let Some(old_dd) = has_old_data_dir {
                        let _ = xlmeta.data.remove_two(vid, old_dd);
                    }
                }
                match get_file_info(
                    old_bytes,
                    dst_volume,
                    dst_path,
                    "",
                    FileInfoOpts {
                        data: false,
                        include_free_versions: false,
                        include_part_checksums: false,
                    },
                ) {
                    Ok(cur) => Some(OldCurrentSize::Present(if cur.deleted { 0 } else { cur.size })),
                    Err(_) => Some(OldCurrentSize::Absent),
                }
            }
        };

        xlmeta.add_version(file_info.clone())?;
        let new_meta_bytes = Bytes::from(xlmeta.marshal_msg()?);

        self.sim.create_dir_all(&src_dir).await.map_err(map_sim_err)?;
        self.sim.create_dir_all(&dst_dir).await.map_err(map_sim_err)?;

        let multipart_pub_identity = if src_volume == RUSTFS_META_MULTIPART_BUCKET {
            crate::disk::multipart_source::publication_identity(&file_info)?
        } else {
            None
        };
        let has_external_parts =
            !file_info.inline_data() && file_info.data.as_ref().is_none_or(|d| d.is_empty()) && file_info.size > 0;
        if has_external_parts
            && let Some(data_dir) = file_info.data_dir
            && !data_dir.is_nil()
        {
            let src_data_dir = multipart_pub_identity
                .as_ref()
                .map(|p| p.lineage.original_data_dir)
                .unwrap_or(data_dir);
            let src_data = format!("{src_dir}/{src_data_dir}");
            let dst_data = format!("{dst_dir}/{data_dir}");
            if self.sim.stat(&src_data).await.is_ok() {
                let staged_parts = self.sim.list_dir(&src_data).await.map_err(map_sim_err)?;
                for part in staged_parts {
                    let part_file = format!("{src_data}/{part}");
                    if let Ok(st) = self.sim.stat(&part_file).await
                        && !st.is_dir
                    {
                        self.sim.fsync_file(&part_file).await.map_err(map_sim_err)?;
                    }
                }
                self.sim.fsync_dir(&src_data).await.map_err(map_sim_err)?;
                if self.sim.stat(&dst_data).await.is_ok() {
                    let _ = self.sim.remove_dir_all(&dst_data).await;
                }
                self.sim.rename(&src_data, &dst_data).await.map_err(map_sim_err)?;
                self.sim.fsync_dir(&dst_data).await.map_err(map_sim_err)?;
                self.fsync_parent_chain(&dst_dir).await?;
            }
        } else {
            // Ensure ancestor directories of `dst_dir` are durable before publishing `xl.meta`
            self.fsync_parent_chain(&dst_dir).await?;
        }

        self.check_crash_point(CrashPoint::RenameAfterDataRename, dst_volume, dst_path)?;

        if let Some(old_bytes) = existing_raw {
            self.sim.write_file(&bkp_meta, old_bytes).await.map_err(map_sim_err)?;
            self.sim.fsync_file(&bkp_meta).await.map_err(map_sim_err)?;
        }

        self.check_crash_point(CrashPoint::RenameAfterBackupBeforeMetaCommit, dst_volume, dst_path)?;

        self.sim.write_file(&src_meta, new_meta_bytes).await.map_err(map_sim_err)?;
        self.sim.fsync_file(&src_meta).await.map_err(map_sim_err)?;
        self.sim.rename(&src_meta, &dst_meta).await.map_err(map_sim_err)?;

        self.check_crash_point(CrashPoint::RenameAfterMetaCommit, dst_volume, dst_path)?;

        self.fsync_parent_chain(&dst_dir).await?;
        let _ = self.sim.remove_file(&bkp_meta).await;
        if src_volume == RUSTFS_META_TMP_BUCKET {
            let _ = self.sim.remove_dir_all(&src_dir).await;
        }

        let multipart_source = if src_volume == RUSTFS_META_MULTIPART_BUCKET {
            let publication = crate::disk::multipart_source::publication_identity(&file_info)?;
            let authority = self
                .multipart_proof_authority
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            if let (Some(publication), Some(authority)) = (publication, authority) {
                let disk_id = self
                    .disk_id
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .ok_or(DiskError::InconsistentDisk)?;
                let undo_capability = crate::disk::multipart_source::MultipartUndoCapability::new();
                let snapshot = crate::disk::multipart_source::MultipartSourceSnapshot {
                    disk_id,
                    physical_slot: self.disk_idx,
                    lineage: publication.lineage.clone(),
                    generation: publication.source_generation,
                    revision: 1,
                    phase: crate::disk::multipart_source::MultipartSourcePhase::ConsumedUnsealed,
                    state_sha256: [0; 32],
                    head_sha256: None,
                    inventory_sha256: [0; 32],
                    capability_sha256: Some(undo_capability.digest()),
                    publication: Some(publication.clone()),
                };
                let proof = crate::disk::multipart_source::MultipartSourceProof::issue(
                    &authority,
                    crate::disk::multipart_source::MultipartProofKind::Published,
                    Uuid::new_v4(),
                    None,
                    snapshot,
                )?;
                Some(Box::new(crate::disk::multipart_source::MultipartPublicationResult {
                    publication,
                    proof,
                    undo_capability,
                }))
            } else {
                None
            }
        } else {
            None
        };

        Ok(RenameDataResp {
            old_data_dir: has_old_data_dir,
            rollback_data_dir,
            cleanup_data_dir: has_old_data_dir,
            old_current_size,
            old_current_source_checked: true,
            multipart_source,
            ..Default::default()
        })
    }

    async fn list_dir(&self, _origvolume: &str, volume: &str, dir_path: &str, count: i32) -> Result<Vec<String>> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let rel = join_vol_path(volume, dir_path)?;
        let entries = self.sim.list_dir(&rel).await.map_err(map_sim_err)?;
        let mut out = Vec::with_capacity(entries.len());
        for name in entries {
            if count > 0 && out.len() >= count as usize {
                break;
            }
            let child = format!("{rel}/{name}");
            let formatted = match self.sim.stat(&child).await {
                Ok(st) if st.is_dir => format!("{name}{SLASH_SEPARATOR}"),
                _ => name,
            };
            out.push(formatted);
        }
        Ok(out)
    }

    async fn read_file(&self, volume: &str, path: &str) -> Result<FileReader> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let rel = join_vol_path(volume, path)?;
        let data = self.sim.read_file(&rel).await.map_err(map_sim_err)?;
        Ok(Box::new(Cursor::new(data)))
    }

    async fn read_file_stream(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<FileReader> {
        let slice = self.read_file_mmap_copy(volume, path, offset, length).await?;
        Ok(Box::new(Cursor::new(slice)))
    }

    async fn read_file_mmap_copy(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<Bytes> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let rel = join_vol_path(volume, path)?;
        let data = self.sim.read_file(&rel).await.map_err(map_sim_err)?;
        let end = offset.checked_add(length).ok_or(DiskError::FileCorrupt)?;
        if end > data.len() {
            return Err(DiskError::FileCorrupt);
        }
        Ok(data.slice(offset..end))
    }

    async fn append_file(&self, volume: &str, path: &str) -> Result<FileWriter> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let rel = join_vol_path(volume, path)?;
        let existing = match self.sim.read_file(&rel).await {
            Ok(b) => b.to_vec(),
            Err(SimErr::NotFound(_)) => {
                self.sim.write_file(&rel, Bytes::new()).await.map_err(map_sim_err)?;
                Vec::new()
            }
            Err(e) => return Err(map_sim_err(e)),
        };
        Ok(Box::new(SimBufferedWriter::new(self.sim.clone(), rel, existing)))
    }

    async fn create_file(&self, origvolume: &str, volume: &str, path: &str, file_size: i64) -> Result<FileWriter> {
        self.ensure_online()?;
        if !origvolume.is_empty() && origvolume != volume {
            self.ensure_volume_exists(origvolume).await?;
        }
        self.ensure_volume_exists(volume).await?;
        if file_size > 0
            && let Some(cap) = *self.configured_capacity.read().unwrap_or_else(|p| p.into_inner())
            && self.sim.used_bytes().saturating_add(file_size as u64) > cap
        {
            return Err(DiskError::DiskFull);
        }
        let rel = join_vol_path(volume, path)?;
        self.sim.write_file(&rel, Bytes::new()).await.map_err(map_sim_err)?;
        let cap_hint = usize::try_from(file_size).ok().unwrap_or(0).min(1024 * 1024);
        Ok(Box::new(SimBufferedWriter::new(self.sim.clone(), rel, Vec::with_capacity(cap_hint))))
    }

    async fn rename_file(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str) -> Result<()> {
        self.ensure_online()?;
        let src = join_vol_path(src_volume, src_path)?;
        let dst = join_vol_path(dst_volume, dst_path)?;
        let dst_parent = dst.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
        if !dst_parent.is_empty() {
            self.sim.create_dir_all(dst_parent).await.map_err(map_sim_err)?;
        }
        self.sim.rename(&src, &dst).await.map_err(map_sim_err)
    }

    async fn rename_file_durable(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str) -> Result<()> {
        self.ensure_online()?;
        let src = join_vol_path(src_volume, src_path)?;
        let dst = join_vol_path(dst_volume, dst_path)?;
        let dst_parent = dst.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
        if !dst_parent.is_empty() {
            self.sim.create_dir_all(dst_parent).await.map_err(map_sim_err)?;
        }
        self.sim.fsync_file(&src).await.map_err(map_sim_err)?;
        self.sim.rename(&src, &dst).await.map_err(map_sim_err)?;
        self.fsync_parent_chain(dst_parent).await
    }

    async fn prepare_part_transaction(
        &self,
        src_volume: &str,
        src_path: &str,
        dst_volume: &str,
        dst_path: &str,
        meta: Bytes,
    ) -> Result<()> {
        self.ensure_online()?;
        let part = ObjectPartInfo::unmarshal(&meta)?;
        let src = join_vol_path(src_volume, src_path)?;
        let dst = join_vol_path(dst_volume, dst_path)?;
        let dst_meta = format!("{dst}.meta");
        let txn_dir = join_vol_path(dst_volume, &part_transaction_path(dst_path))?;
        self.sim.create_dir_all(&txn_dir).await.map_err(map_sim_err)?;

        // Snapshot existing committed data/meta (or record explicit absence markers)
        match self.sim.read_file(&dst).await {
            Ok(old_data) => {
                self.write_durable_file(&format!("{txn_dir}/old.data"), old_data).await?;
            }
            Err(SimErr::NotFound(_)) => {
                self.write_durable_file(&format!("{txn_dir}/old.data.absent"), Bytes::new())
                    .await?;
            }
            Err(e) => return Err(map_sim_err(e)),
        }
        match self.sim.read_file(&dst_meta).await {
            Ok(old_meta) => {
                self.write_durable_file(&format!("{txn_dir}/{PART_TRANSACTION_OLD_META}"), old_meta)
                    .await?;
            }
            Err(SimErr::NotFound(_)) => {
                self.write_durable_file(&format!("{txn_dir}/old.meta.absent"), Bytes::new())
                    .await?;
            }
            Err(e) => return Err(map_sim_err(e)),
        }

        // Stage incoming part payload (and optional shard integrity proof) inside txn_dir
        let new_data = self.sim.read_file(&src).await.map_err(map_sim_err)?;
        self.write_durable_file(&format!("{txn_dir}/new.data"), new_data).await?;
        if let Some(integrity) = part.integrity {
            let proof_name = integrity.file_name();
            let src_parent = src.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
            let src_proof = if src_parent.is_empty() {
                proof_name.clone()
            } else {
                format!("{src_parent}/{proof_name}")
            };
            if let Ok(proof_bytes) = self.sim.read_file(&src_proof).await {
                self.write_durable_file(&format!("{txn_dir}/{proof_name}"), proof_bytes)
                    .await?;
            }
        }
        self.write_durable_file(&format!("{txn_dir}/{PART_TRANSACTION_NEW_META}"), meta)
            .await?;
        self.fsync_parent_chain(&txn_dir).await
    }

    async fn rename_part(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str, meta: Bytes) -> Result<()> {
        self.ensure_online()?;
        let part = ObjectPartInfo::unmarshal(&meta).ok();
        let src = join_vol_path(src_volume, src_path)?;
        let dst = join_vol_path(dst_volume, dst_path)?;
        let dst_parent = dst.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
        if !dst_parent.is_empty() {
            self.sim.create_dir_all(dst_parent).await.map_err(map_sim_err)?;
        }
        let txn_dir = join_vol_path(dst_volume, &part_transaction_path(dst_path))?;
        let prepared_data = format!("{txn_dir}/new.data");
        if self.sim.stat(&prepared_data).await.is_ok() {
            self.sim.fsync_file(&prepared_data).await.map_err(map_sim_err)?;
            self.sim.rename(&prepared_data, &dst).await.map_err(map_sim_err)?;
            let _ = self.sim.remove_file(&src).await;
        } else {
            self.sim.fsync_file(&src).await.map_err(map_sim_err)?;
            self.sim.rename(&src, &dst).await.map_err(map_sim_err)?;
        }
        if let Some(integrity) = part.and_then(|p| p.integrity) {
            let proof_name = integrity.file_name();
            let dst_proof = if dst_parent.is_empty() {
                proof_name.clone()
            } else {
                format!("{dst_parent}/{proof_name}")
            };
            let txn_proof = format!("{txn_dir}/{proof_name}");
            if self.sim.stat(&txn_proof).await.is_ok() {
                let _ = self.sim.rename(&txn_proof, &dst_proof).await;
            } else {
                let src_parent = src.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
                let src_proof = if src_parent.is_empty() {
                    proof_name
                } else {
                    format!("{src_parent}/{proof_name}")
                };
                if self.sim.stat(&src_proof).await.is_ok() {
                    let _ = self.sim.rename(&src_proof, &dst_proof).await;
                }
            }
        }
        let meta_path = format!("{dst}.meta");
        self.write_durable_file(&meta_path, meta).await
    }

    async fn settle_part_transaction(&self, volume: &str, path: &str, action: PartTransactionAction) -> Result<()> {
        self.ensure_online()?;
        let dst = join_vol_path(volume, path)?;
        let dst_meta = format!("{dst}.meta");
        let txn_dir = join_vol_path(volume, &part_transaction_path(path))?;
        if self.sim.stat(&txn_dir).await.is_err() {
            return Ok(());
        }
        match action {
            PartTransactionAction::Commit => {}
            PartTransactionAction::Rollback => {
                let _ = self
                    .write_durable_file(&format!("{txn_dir}/{PART_TRANSACTION_ROLLBACK}"), Bytes::new())
                    .await;
                let old_data = format!("{txn_dir}/old.data");
                if self.sim.stat(&old_data).await.is_ok() {
                    self.sim.rename(&old_data, &dst).await.map_err(map_sim_err)?;
                } else if self.sim.stat(&format!("{txn_dir}/old.data.absent")).await.is_ok() {
                    let _ = self.sim.remove_file(&dst).await;
                }
                let old_meta = format!("{txn_dir}/{PART_TRANSACTION_OLD_META}");
                if self.sim.stat(&old_meta).await.is_ok() {
                    self.sim.rename(&old_meta, &dst_meta).await.map_err(map_sim_err)?;
                } else if self.sim.stat(&format!("{txn_dir}/old.meta.absent")).await.is_ok() {
                    let _ = self.sim.remove_file(&dst_meta).await;
                }
            }
        }
        match self.sim.remove_dir_all(&txn_dir).await {
            Ok(()) | Err(SimErr::NotFound(_)) => {}
            Err(e) => return Err(map_sim_err(e)),
        }
        if let Some((parent, _)) = txn_dir.rsplit_once('/') {
            let _ = self.fsync_parent_chain(parent).await;
        }
        Ok(())
    }

    async fn delete(&self, volume: &str, path: &str, opt: DeleteOptions) -> Result<()> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let rel = join_vol_path(volume, path)?;
        self.invalidate_append_directory_synced(&rel);
        let st = match self.sim.stat(&rel).await {
            Ok(st) => st,
            Err(SimErr::NotFound(_)) => return Err(DiskError::FileNotFound),
            Err(e) => return Err(map_sim_err(e)),
        };
        if st.is_dir {
            if opt.recursive || opt.orphan_data_dir {
                self.sim.remove_dir_all(&rel).await.map_err(map_sim_err)?;
            } else {
                let children = self.sim.list_dir(&rel).await.map_err(map_sim_err)?;
                if !children.is_empty() {
                    return Err(DiskError::VolumeNotEmpty);
                }
                self.sim.remove_dir_all(&rel).await.map_err(map_sim_err)?;
            }
        } else {
            self.sim.remove_file(&rel).await.map_err(map_sim_err)?;
        }
        let parent = rel.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
        if !parent.is_empty() && self.sim.stat(parent).await.is_ok() {
            let _ = self.sim.fsync_dir(parent).await;
        }
        self.cleanup_empty_ancestors(volume, parent.strip_prefix(clean_rel(volume)).unwrap_or(""))
            .await;
        Ok(())
    }

    async fn delete_data_dir(&self, volume: &str, path: &str, opts: DeleteOptions) -> Result<DataDirDeleteStatus> {
        let mut del_opts = opts;
        del_opts.recursive = true;
        match self.delete(volume, path, del_opts).await {
            Ok(()) | Err(DiskError::FileNotFound) => Ok(DataDirDeleteStatus::Deleted),
            Err(e) => Err(e),
        }
    }

    async fn verify_file(&self, volume: &str, path: &str, fi: &FileInfo) -> Result<CheckPartsResp> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;

        let erasure = &fi.erasure;
        let codec_erasure = coding::Erasure::try_new_with_options(
            erasure.data_blocks,
            erasure.parity_blocks,
            erasure.block_size,
            fi.uses_legacy_checksum,
        )
        .map_err(DiskError::from)?;
        fi.validate(ValidationMode::RequireErasure)?;
        let frame_size = crate::object_api::persisted_ec_read_quantum(
            &fi.metadata,
            codec_erasure.block_size,
            codec_erasure.data_shards,
            codec_erasure.shard_size(),
        )
        .map_err(|_| DiskError::FileCorrupt)?
        .unwrap_or_else(|| codec_erasure.shard_size());

        let mut resp = CheckPartsResp {
            results: vec![CHECK_PART_UNKNOWN; fi.parts.len()],
        };

        for (i, part) in fi.parts.iter().enumerate() {
            let checksum_info = erasure.get_checksum_info(part.number);
            let checksum_algo = if fi.uses_legacy_checksum && checksum_info.algorithm == HashAlgorithm::HighwayHash256S {
                HashAlgorithm::HighwayHash256SLegacy
            } else {
                checksum_info.algorithm
            };
            let part_rel = path_join_buf(&[
                clean_rel(path),
                &fi.data_dir.map_or_else(String::new, |dir| dir.to_string()),
                &format!("part.{}", part.number),
            ]);
            let full_part = join_vol_path(volume, &part_rel)?;
            let err: Option<Error> = match self.sim.read_file(&full_part).await {
                Ok(raw_bytes) => {
                    let file_size = raw_bytes.len();
                    let logical_shard_size = codec_erasure.shard_file_size(part.size as i64) as usize;
                    bitrot_verify(Cursor::new(raw_bytes), file_size, logical_shard_size, checksum_algo, frame_size)
                        .await
                        .err()
                        .map(|_| DiskError::FileCorrupt)
                }
                Err(e) => Some(map_sim_err(e)),
            };
            resp.results[i] = conv_part_err_to_int(&err);
        }

        Ok(resp)
    }

    async fn check_parts(&self, volume: &str, path: &str, fi: &FileInfo) -> Result<CheckPartsResp> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let layout = fi.validate(ValidationMode::RequireErasure)?.ok_or(DiskError::FileCorrupt)?;
        let mut resp = CheckPartsResp {
            results: vec![CHECK_PART_UNKNOWN; fi.parts.len()],
        };
        for (i, part) in fi.parts.iter().enumerate() {
            let part_rel = path_join_buf(&[
                clean_rel(path),
                &fi.data_dir.map_or_else(String::new, |dir| dir.to_string()),
                &format!("part.{}", part.number),
            ]);
            let full_part = join_vol_path(volume, &part_rel)?;
            match self.sim.stat(&full_part).await {
                Ok(st) => {
                    if st.is_dir {
                        resp.results[i] = CHECK_PART_FILE_NOT_FOUND;
                        continue;
                    }
                    let expected_size = layout.shard_file_size(part.size).ok_or(DiskError::FileCorrupt)?;
                    let expected_size = u64::try_from(expected_size).map_err(|_| DiskError::FileCorrupt)?;
                    resp.results[i] = if st.size < expected_size {
                        CHECK_PART_FILE_CORRUPT
                    } else {
                        CHECK_PART_SUCCESS
                    };
                }
                Err(e) => {
                    let mapped = Some(map_sim_err(e));
                    resp.results[i] = conv_part_err_to_int(&mapped);
                }
            }
        }
        Ok(resp)
    }

    async fn read_parts(&self, bucket: &str, paths: &[String]) -> Result<Vec<ObjectPartInfo>> {
        self.ensure_online()?;
        self.ensure_volume_exists(bucket).await?;
        let mut out = Vec::with_capacity(paths.len());
        for p in paths {
            let meta_rel = if p.ends_with(".meta") {
                join_vol_path(bucket, p)?
            } else {
                format!("{}.meta", join_vol_path(bucket, p)?)
            };
            let raw = self.sim.read_file(&meta_rel).await.map_err(map_sim_err)?;
            let info = ObjectPartInfo::unmarshal(&raw)?;
            out.push(info);
        }
        Ok(out)
    }

    async fn read_multiple(&self, req: ReadMultipleReq) -> Result<Vec<ReadMultipleResp>> {
        self.ensure_online()?;
        let mut out = Vec::with_capacity(req.files.len());
        let mut found = 0usize;
        for f in &req.files {
            let rel_in_bucket = if req.prefix.is_empty() {
                f.clone()
            } else {
                format!("{}/{}", clean_rel(&req.prefix), clean_rel(f))
            };
            let mut resp = ReadMultipleResp {
                bucket: req.bucket.clone(),
                prefix: req.prefix.clone(),
                file: f.clone(),
                ..Default::default()
            };
            match self.read_all(&req.bucket, &rel_in_bucket).await {
                Ok(bytes) => {
                    found += 1;
                    if req.max_size > 0 && bytes.len() > req.max_size {
                        resp.exists = true;
                        resp.error = format!("max size ({}) exceeded: {}", req.max_size, bytes.len());
                        out.push(resp);
                        break;
                    }
                    resp.exists = true;
                    resp.data = bytes.to_vec();
                    resp.mod_time = Some(OffsetDateTime::UNIX_EPOCH);
                    out.push(resp);
                    if req.max_results > 0 && found >= req.max_results {
                        break;
                    }
                }
                Err(DiskError::FileNotFound) if req.abort404 => {
                    resp.exists = false;
                    out.push(resp);
                    break;
                }
                Err(e) => {
                    resp.exists = false;
                    resp.error = e.to_string();
                    out.push(resp);
                }
            }
        }
        Ok(out)
    }

    async fn write_all(&self, volume: &str, path: &str, data: Bytes) -> Result<()> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let rel = join_vol_path(volume, path)?;
        self.write_durable_file(&rel, data).await
    }

    async fn append_file_synced(&self, volume: &str, path: &str, data: Bytes) -> Result<()> {
        super::local::validate_append_scope(&self.virtual_root, &self.virtual_root, volume, path)?;
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let rel = join_vol_path(volume, path)?;
        let directories_synced = self
            .append_directory_synced
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(&rel);
        self.sim.append_file(&rel, data).await.map_err(map_sim_err)?;
        self.check_crash_point(CrashPoint::AppendAfterWriteBeforeFsync, volume, path)?;
        self.sim.fsync_file(&rel).await.map_err(map_sim_err)?;
        if !directories_synced {
            let parent = rel.rsplit_once('/').map(|(parent, _)| parent).unwrap_or("");
            self.fsync_parent_chain(parent).await?;
            let mut synced = self
                .append_directory_synced
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if synced.len() >= DST_APPEND_DIRECTORY_SYNC_CACHE_LIMIT {
                synced.clear();
            }
            synced.insert(rel);
        }
        Ok(())
    }

    async fn write_format_control(&self, path: &str, data: Bytes) -> Result<()> {
        validate_format_control_path(path)?;
        let parsed = FormatV3::try_from(data.as_ref()).map_err(|_| DiskError::CorruptedFormat)?;
        self.write_all(RUSTFS_META_BUCKET, path, data).await?;
        if path == FORMAT_CONFIG_FILE && !parsed.erasure.this.is_nil() {
            self.set_disk_id(Some(parsed.erasure.this)).await?;
        }
        Ok(())
    }

    async fn read_all(&self, volume: &str, path: &str) -> Result<Bytes> {
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let rel = join_vol_path(volume, path)?;
        self.sim.read_file(&rel).await.map_err(map_sim_err)
    }

    async fn compare_and_update_file(
        &self,
        volume: &str,
        path: &str,
        expected: Option<Bytes>,
        replacement: Option<Bytes>,
    ) -> Result<ConditionalFileUpdate> {
        let _cas_guard = self.cas_lock.lock().await;
        self.ensure_online()?;
        self.ensure_volume_exists(volume).await?;
        let rel = join_vol_path(volume, path)?;
        let current = match self.sim.read_file(&rel).await {
            Ok(b) => Some(b),
            Err(SimErr::NotFound(_)) => None,
            Err(e) => return Err(map_sim_err(e)),
        };
        match (&current, &expected) {
            (None, Some(_)) => return Ok(ConditionalFileUpdate::Missing),
            (cur, exp) if cur != exp => return Ok(ConditionalFileUpdate::Mismatch),
            _ => {}
        }
        match replacement {
            Some(bytes) => self.write_durable_file(&rel, bytes).await?,
            None => {
                match self.sim.remove_file(&rel).await {
                    Ok(()) | Err(SimErr::NotFound(_)) => {}
                    Err(e) => return Err(map_sim_err(e)),
                }
                let parent = rel.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
                if !parent.is_empty() && self.sim.stat(parent).await.is_ok() {
                    self.sim.fsync_dir(parent).await.map_err(map_sim_err)?;
                }
            }
        }
        Ok(ConditionalFileUpdate::Updated)
    }

    async fn disk_info(&self, _opts: &DiskInfoOptions) -> Result<DiskInfo> {
        self.ensure_online()?;
        let total = (*self.configured_capacity.read().unwrap_or_else(|p| p.into_inner())).unwrap_or(DEFAULT_SIM_CAPACITY_BYTES);
        let used = self.sim.used_bytes();
        let free = total.saturating_sub(used);
        let disk_id = *self.disk_id.read().unwrap_or_else(|p| p.into_inner());
        Ok(DiskInfo {
            total,
            free,
            used,
            used_inodes: 0,
            free_inodes: 1_000_000,
            major: 0,
            minor: 0,
            nr_requests: 128,
            fs_type: "simfs-dst".to_string(),
            root_disk: false,
            healing: false,
            scanning: self.scanning.load(Ordering::Acquire) > 0,
            endpoint: self.endpoint.to_string(),
            mount_path: self.virtual_root.to_string_lossy().into_owned(),
            physical_device_ids: vec![format!("simdev-{}-{}", self.node_id, self.disk_idx)],
            id: disk_id,
            rotational: false,
            metrics: DiskMetrics::default(),
            error: String::new(),
            fresh_capacity: true,
        })
    }

    fn start_scan(&self) -> ScanGuard {
        self.scanning.fetch_add(1, Ordering::AcqRel);
        ScanGuard(Arc::clone(&self.scanning))
    }
}

/// Complete multi-drive production [`SetDisks`] erasure set backed by [`DstSimDisk`]s.
pub struct DstSimSetFixture {
    pub set_disks: Arc<SetDisks>,
    pub disks: Vec<DiskStore>,
    pub sim_disks: Vec<DstSimDisk>,
    pub format: FormatV3,
    pub crash_registry: CrashRegistry,
    pub instance_ctx: Arc<InstanceContext>,
}

impl DstSimSetFixture {
    /// Reboot all simulated drives under their configured [`CrashSemantics`]
    /// (e.g., ALICE `CrashSemantics::DirtySubsetAndSectorTear`) and invalidate
    /// `SetDisks`'s in-memory GET metadata cache so subsequent reads observe
    /// the post-power-loss media state directly from disk.
    pub fn crash_and_reboot_all(&self) {
        for sim in &self.sim_disks {
            sim.crash_and_reboot();
        }
        self.invalidate_set_caches();
    }

    /// Clear `SetDisks`'s ephemeral in-memory GET metadata cache so tests inspect
    /// physical on-disk `xl.meta` and bitrot-framed `part.N` shards directly.
    pub fn invalidate_set_caches(&self) {
        self.set_disks.invalidate_metadata_cache_for_dst();
    }
}

/// Build [`crate::object_api::ObjectOptions`] suitable for driving a standalone
/// [`SetDisks`] erasure set in DST without requiring a global `ECStore`
/// `BucketMetadataSys` singleton (`ObjectLockConfigState::ConfirmedAbsent`,
/// `WriteCompletion::TailDrained`).
pub fn dst_object_options() -> crate::object_api::ObjectOptions {
    crate::object_api::ObjectOptions {
        write_completion: crate::object_api::WriteCompletion::TailDrained,
        object_lock_config_snapshot: Some(Arc::new(crate::object_api::ObjectLockConfigSnapshot::new(
            crate::bucket::metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
        ))),
        ..Default::default()
    }
}

/// Build an isolated, formatted production [`SetDisks`] erasure set over
/// `drive_count` deterministic [`DstSimDisk`] drives seeded from `seed`.
pub async fn make_dst_sim_set_disks(
    seed: u64,
    drive_count: usize,
    parity_count: usize,
    capacity_bytes: Option<u64>,
) -> Result<DstSimSetFixture> {
    let instance_ctx = Arc::new(InstanceContext::default());
    let crash_registry = CrashRegistry::new();
    let root_rng = SimRng::from_seed(seed);
    let mut format = FormatV3::new(1, drive_count);
    // Derive deterministic deployment & drive UUIDs from `seed` so identical seeds
    // yield bit-identical cluster topologies and shard distributions.
    format.id = root_rng.gen_uuid_v4();
    for slot_id in format.erasure.sets[0].iter_mut().take(drive_count) {
        let mut id = root_rng.gen_uuid_v4();
        if id.is_nil() {
            id = Uuid::from_u128(1);
        }
        *slot_id = id;
    }

    let mut sim_disks = Vec::with_capacity(drive_count);
    let mut disk_stores = Vec::with_capacity(drive_count);
    let mut opt_disks = Vec::with_capacity(drive_count);
    let mut endpoints = Vec::with_capacity(drive_count);

    for disk_idx in 0..drive_count {
        let drive_rng = root_rng.fork(&format!("dst-drive:{disk_idx}"));
        let sim_disk = DstSimDisk::with_crash_registry("dst-node0", 0, 0, disk_idx, drive_rng, crash_registry.clone());
        if let Some(cap) = capacity_bytes {
            sim_disk.set_capacity_bytes(Some(cap));
        }

        // Pre-create and fsync system directories on each simulated drive
        for sys_dir in [
            RUSTFS_META_BUCKET,
            RUSTFS_META_TMP_BUCKET,
            RUSTFS_META_MULTIPART_BUCKET,
            ".rustfs.sys/buckets",
            DST_DELETE_TX_DIR,
        ] {
            sim_disk.sim().create_dir_all(sys_dir).await.map_err(map_sim_err)?;
            sim_disk.fsync_parent_chain(sys_dir).await?;
        }

        let endpoint = sim_disk.endpoint();
        let store: DiskStore = Arc::new(Disk::Sim(Box::new(sim_disk.clone())));

        let mut disk_format = format.clone();
        disk_format.erasure.this = format.erasure.sets[0][disk_idx];
        save_format_file(&Some(store.clone()), &Some(disk_format)).await?;

        endpoints.push(endpoint);
        sim_disks.push(sim_disk);
        opt_disks.push(Some(store.clone()));
        disk_stores.push(store);
    }

    let topology = crate::layout::endpoints::EndpointServerPools(vec![crate::layout::endpoints::PoolEndpoints {
        legacy: false,
        set_count: 1,
        drives_per_set: drive_count,
        endpoints: endpoints.clone().into(),
        cmd_line: String::new(),
        platform: "dst-sim".into(),
    }]);
    let authority = instance_ctx.bind_multipart_proof_topology(&topology).map_err(Error::other)?;
    crate::disk::multipart_source::bind_multipart_proof_snapshot(&opt_disks, &authority)?;

    let set_disks = SetDisks::new_with_instance_ctx(
        format!("dst-sim-seed-{seed}"),
        Arc::new(tokio::sync::RwLock::new(opt_disks)),
        drive_count,
        parity_count,
        0,
        0,
        endpoints,
        format.clone(),
        Vec::new(),
        instance_ctx.clone(),
    )
    .await;

    Ok(DstSimSetFixture {
        set_disks,
        disks: disk_stores,
        sim_disks,
        format,
        crash_registry,
        instance_ctx,
    })
}

/// Complete multi-pool production [`ECStore`] backed by real [`Sets`] /
/// [`SetDisks`] pools over deterministic [`DstSimDisk`] drives.
pub struct DstSimMultiPoolFixture {
    pub store: Arc<ECStore>,
    pub pool_set_disks: Vec<Arc<SetDisks>>,
    pub pool_disks: Vec<Vec<DiskStore>>,
    pub pool_sim_disks: Vec<Vec<DstSimDisk>>,
    pub pool_formats: Vec<FormatV3>,
    pub crash_registry: CrashRegistry,
    pub instance_ctx: Arc<InstanceContext>,
}

impl DstSimMultiPoolFixture {
    /// Configure the power-loss crash semantics across every drive in every pool.
    pub fn set_crash_semantics_all(&self, semantics: CrashSemantics) {
        for pool in &self.pool_sim_disks {
            for sim in pool {
                sim.set_crash_semantics(semantics);
            }
        }
    }

    /// Clear ephemeral GET metadata caches across every [`SetDisks`] in every pool.
    pub fn invalidate_all_set_caches(&self) {
        for set in self.store.all_set_disks() {
            set.invalidate_metadata_cache_for_dst();
        }
    }

    /// Reboot all simulated drives in `pool_idx` under their configured
    /// [`CrashSemantics`] and invalidate all set metadata caches.
    pub fn crash_and_reboot_pool(&self, pool_idx: usize) {
        if let Some(pool) = self.pool_sim_disks.get(pool_idx) {
            for sim in pool {
                sim.crash_and_reboot();
            }
        }
        self.invalidate_all_set_caches();
    }

    /// Reboot every simulated drive across all pools under their configured
    /// [`CrashSemantics`] and invalidate all set metadata caches.
    pub fn crash_and_reboot_all(&self) {
        for pool in &self.pool_sim_disks {
            for sim in pool {
                sim.crash_and_reboot();
            }
        }
        self.invalidate_all_set_caches();
    }
}

/// Build an isolated, formatted multi-pool production [`ECStore`] over
/// `pool_count` pools, each backed by `drives_per_pool` deterministic
/// [`DstSimDisk`] drives seeded from `seed`.
pub async fn make_dst_sim_ecstore(
    seed: u64,
    pool_count: usize,
    drives_per_pool: usize,
    parity_count: usize,
    capacity_bytes: Option<u64>,
) -> crate::error::Result<DstSimMultiPoolFixture> {
    if pool_count == 0 || drives_per_pool == 0 {
        return Err(crate::error::Error::other(
            "make_dst_sim_ecstore requires pool_count >= 1 and drives_per_pool >= 1",
        ));
    }

    let instance_ctx = Arc::new(InstanceContext::new());
    let crash_registry = CrashRegistry::new();
    let root_rng = SimRng::from_seed(seed);
    let mut deployment_id = root_rng.gen_uuid_v4();
    if deployment_id.is_nil() {
        deployment_id = Uuid::from_u128(1);
    }

    let mut pool_configs = Vec::with_capacity(pool_count);
    let mut pool_formats = Vec::with_capacity(pool_count);
    let mut pool_opt_disks = Vec::with_capacity(pool_count);
    let mut pool_disks = Vec::with_capacity(pool_count);
    let mut pool_sim_disks = Vec::with_capacity(pool_count);

    for pool_idx in 0..pool_count {
        let mut format = FormatV3::new(1, drives_per_pool);
        format.id = deployment_id;
        for (slot_idx, slot_id) in format.erasure.sets[0].iter_mut().take(drives_per_pool).enumerate() {
            let mut id = root_rng.gen_uuid_v4();
            if id.is_nil() {
                id = Uuid::from_u128(((pool_idx as u128 + 1) << 32) | (slot_idx as u128 + 1));
            }
            *slot_id = id;
        }

        let mut sim_disks = Vec::with_capacity(drives_per_pool);
        let mut disk_stores = Vec::with_capacity(drives_per_pool);
        let mut opt_disks = Vec::with_capacity(drives_per_pool);
        let mut endpoints = Vec::with_capacity(drives_per_pool);
        let node_id = format!("dst-pool{pool_idx}");

        for disk_idx in 0..drives_per_pool {
            let drive_rng = root_rng.fork(&format!("dst-pool{pool_idx}-drive{disk_idx}"));
            let sim_disk =
                DstSimDisk::with_crash_registry(node_id.clone(), pool_idx, 0, disk_idx, drive_rng, crash_registry.clone());
            if let Some(cap) = capacity_bytes {
                sim_disk.set_capacity_bytes(Some(cap));
            }

            for sys_dir in [
                RUSTFS_META_BUCKET,
                RUSTFS_META_TMP_BUCKET,
                RUSTFS_META_MULTIPART_BUCKET,
                ".rustfs.sys/buckets",
                DST_DELETE_TX_DIR,
            ] {
                sim_disk
                    .sim()
                    .create_dir_all(sys_dir)
                    .await
                    .map_err(map_sim_err)
                    .map_err(crate::error::Error::from)?;
                sim_disk
                    .fsync_parent_chain(sys_dir)
                    .await
                    .map_err(crate::error::Error::from)?;
            }

            let endpoint = sim_disk.endpoint();
            let store: DiskStore = Arc::new(Disk::Sim(Box::new(sim_disk.clone())));

            let mut disk_format = format.clone();
            disk_format.erasure.this = format.erasure.sets[0][disk_idx];
            save_format_file(&Some(store.clone()), &Some(disk_format))
                .await
                .map_err(crate::error::Error::from)?;

            endpoints.push(endpoint);
            sim_disks.push(sim_disk);
            opt_disks.push(Some(store.clone()));
            disk_stores.push(store);
        }

        pool_configs.push(PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: drives_per_pool,
            endpoints: Endpoints::from(endpoints),
            cmd_line: format!("dst-sim-pool-{pool_idx}"),
            platform: "dst-sim".into(),
        });
        pool_formats.push(format);
        pool_opt_disks.push(opt_disks);
        pool_disks.push(disk_stores);
        pool_sim_disks.push(sim_disks);
    }

    let endpoint_pools = EndpointServerPools(pool_configs.clone());
    let authority = instance_ctx
        .bind_multipart_proof_topology(&endpoint_pools)
        .map_err(crate::error::Error::other)?;
    for opt_disks in &pool_opt_disks {
        crate::disk::multipart_source::bind_multipart_proof_snapshot(opt_disks, &authority).map_err(crate::error::Error::from)?;
    }

    let mut pools = Vec::with_capacity(pool_count);
    let mut pool_set_disks = Vec::with_capacity(pool_count);
    let mut disk_map = HashMap::with_capacity(pool_count);

    for pool_idx in 0..pool_count {
        let sets = Sets::new_with_instance_ctx(
            pool_opt_disks[pool_idx].clone(),
            &pool_configs[pool_idx],
            &pool_formats[pool_idx],
            pool_idx,
            parity_count,
            Arc::clone(&instance_ctx),
        )
        .await?;
        pool_set_disks.push(Arc::clone(&sets.disk_set[0]));
        pools.push(sets);
        disk_map.insert(pool_idx, pool_opt_disks[pool_idx].clone());
    }

    let peer_sys = S3PeerSys::new_with_instance_ctx(&endpoint_pools, Arc::clone(&instance_ctx));
    let mut pool_meta = PoolMeta::new(&pools, &PoolMeta::default())?;
    pool_meta.dont_save = true;

    let store = Arc::new(ECStore {
        id: deployment_id,
        disk_map,
        pools,
        peer_sys,
        pool_meta: tokio::sync::RwLock::new(pool_meta),
        rebalance_meta: tokio::sync::RwLock::new(None),
        decommission_cancelers: tokio::sync::RwLock::new(vec![None; pool_count]),
        start_gate: tokio::sync::Mutex::new(()),
        pool_meta_save_gate: PoolMetaSaveGate::default(),
        ctx: Arc::clone(&instance_ctx),
        bucket_fence_registry: std::sync::Arc::default(),
        bucket_validation: Default::default(),
    });

    instance_ctx.set_deployment_id(deployment_id);
    instance_ctx.set_endpoints(endpoint_pools);
    instance_ctx.mark_startup_formats_ready();
    instance_ctx.set_live_store(&store);
    crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;

    Ok(DstSimMultiPoolFixture {
        store,
        pool_set_disks,
        pool_disks,
        pool_sim_disks,
        pool_formats,
        crash_registry,
        instance_ctx,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn sim_buffered_writer_retains_dirty_state_after_failed_flush() {
        let disk = DstSimDisk::new("node0", 0, 0, 0, 0x1234);
        disk.make_volume("bkt").await.expect("make_volume");

        let mut writer = disk.create_file("", "bkt", "obj.bin", -1).await.expect("create_file");
        writer.write_all(&[0xAB; 64]).await.expect("buffer write");

        // Cap capacity below buffered payload size so flush fails inside poll_commit with ENOSPC
        disk.set_capacity_bytes(Some(16));
        let flush_err = writer.flush().await.expect_err("flush must fail under ENOSPC");
        assert_eq!(flush_err.kind(), ErrorKind::StorageFull);

        // A subsequent shutdown while still out of space MUST NOT silently report Ok(())
        let shutdown_err = writer
            .shutdown()
            .await
            .expect_err("shutdown must retry dirty buffer and surface ENOSPC");
        assert_eq!(shutdown_err.kind(), ErrorKind::StorageFull);

        // Once space is restored, retrying flush/shutdown commits the buffered bytes cleanly
        disk.set_capacity_bytes(Some(4096));
        writer.shutdown().await.expect("shutdown should succeed after space recovery");
        let persisted = disk.read_all("bkt", "obj.bin").await.expect("read_all");
        assert_eq!(persisted.as_ref(), &[0xAB; 64]);
    }

    #[tokio::test]
    async fn compare_and_update_file_serializes_concurrent_cas_racers() {
        let disk = DstSimDisk::new("node0", 0, 0, 0, 0x5678);
        disk.make_volume("cas-bkt").await.expect("make_volume");
        let initial = Bytes::from_static(b"gen-0");
        assert_eq!(
            disk.compare_and_update_file("cas-bkt", "state.json", None, Some(initial.clone()))
                .await
                .expect("seed cas"),
            ConditionalFileUpdate::Updated
        );

        let mut tasks = Vec::new();
        for idx in 0..16u8 {
            let d = disk.clone();
            let exp = initial.clone();
            let next = Bytes::from(vec![b'g', idx]);
            tasks.push(tokio::spawn(async move {
                d.compare_and_update_file("cas-bkt", "state.json", Some(exp), Some(next))
                    .await
                    .expect("cas call")
            }));
        }

        let mut updated = 0usize;
        let mut mismatch = 0usize;
        for t in tasks {
            match t.await.expect("join") {
                ConditionalFileUpdate::Updated => updated += 1,
                ConditionalFileUpdate::Mismatch => mismatch += 1,
                other => panic!("unexpected CAS outcome: {other:?}"),
            }
        }
        assert_eq!(updated, 1, "strict CAS linearizability allows exactly one winner");
        assert_eq!(mismatch, 15);
    }

    #[tokio::test]
    async fn volume_and_delete_tx_paths_allow_dotdot_substrings_but_reject_parent_segments() {
        let disk = DstSimDisk::new("node0", 0, 0, 0, 0x9ABC);
        disk.make_volume("my..valid..vol")
            .await
            .expect("volume containing '..' substring should succeed");
        let tx = Uuid::from_u128(42);
        assert!(DstSimDisk::delete_tx_path("my..valid..vol", tx).is_ok());

        assert!(matches!(disk.make_volume("..").await, Err(DiskError::InvalidPath)));
        assert!(matches!(disk.make_volume("a/../b").await, Err(DiskError::InvalidPath)));
        assert!(matches!(DstSimDisk::delete_tx_path("../escape", tx), Err(DiskError::InvalidPath)));
    }

    #[tokio::test]
    async fn append_file_synced_resyncs_recreated_chain_and_clears_cache_on_crash() {
        let disk = DstSimDisk::new("node0", 0, 0, 0, 0x1357);
        disk.make_volume("bkt").await.expect("make_volume");
        let path = "a/b/segment.bin";
        let rel = "bkt/a/b/segment.bin";
        disk.append_file_synced("bkt", path, Bytes::from_static(b"first"))
            .await
            .expect("first append");
        assert!(
            disk.append_directory_synced
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .contains(rel)
        );
        disk.delete("bkt", path, DeleteOptions::default())
            .await
            .expect("delete segment and prune empty ancestors");
        assert!(
            !disk
                .append_directory_synced
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .contains(rel),
            "deleting and pruning the path must invalidate its synced directory cache"
        );
        disk.append_file_synced("bkt", path, Bytes::from_static(b"second"))
            .await
            .expect("recreate segment after delete");
        disk.crash_and_reboot();
        assert_eq!(
            disk.read_all("bkt", path).await.expect("recreated segment survives reboot"),
            Bytes::from_static(b"second")
        );
        assert!(
            disk.append_directory_synced
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_empty(),
            "crash_and_reboot must invalidate the synced directory cache"
        );
        disk.append_file_synced("bkt", path, Bytes::from_static(b"third"))
            .await
            .expect("append after crash");
        disk.crash_and_reboot_alice();
        assert!(
            disk.append_directory_synced
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_empty(),
            "crash_and_reboot_alice must invalidate the synced directory cache"
        );
        disk.append_file_synced("bkt", path, Bytes::from_static(b"fourth"))
            .await
            .expect("append before injected crash point");
        disk.crash_registry()
            .arm_on_drive(CrashPoint::AppendAfterWriteBeforeFsync, path, "node0", 0);
        assert!(matches!(
            disk.append_file_synced("bkt", path, Bytes::from_static(b"crashed")).await,
            Err(DiskError::FaultyDisk)
        ));
        assert!(
            disk.append_directory_synced
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_empty(),
            "crash point reboot must invalidate the synced directory cache"
        );
    }

    #[tokio::test]
    async fn append_file_synced_models_append_paths_torn_tails_and_crash_points() {
        let disk = DstSimDisk::new("node0", 0, 0, 0, 0x2468);
        disk.make_volume("bkt").await.expect("make_volume");
        disk.append_file_synced("bkt", "segment.bin", Bytes::from_static(b"head"))
            .await
            .expect("first append");
        disk.append_file_synced("bkt", "segment.bin", Bytes::from_static(b"-tail"))
            .await
            .expect("second append");
        assert_eq!(
            disk.read_all("bkt", "segment.bin").await.expect("read appended segment"),
            Bytes::from_static(b"head-tail")
        );
        assert!(matches!(
            disk.append_file_synced(RUSTFS_META_MULTIPART_BUCKET, "part.1", Bytes::from_static(b"x"))
                .await,
            Err(DiskError::ConditionalDeleteConflict)
        ));

        disk.crash_registry()
            .arm_on_drive(CrashPoint::AppendAfterWriteBeforeFsync, "crashed.bin", "node0", 0);
        assert!(matches!(
            disk.append_file_synced("bkt", "crashed.bin", Bytes::from_static(b"unsynced"))
                .await,
            Err(DiskError::FaultyDisk)
        ));
        assert!(matches!(disk.read_all("bkt", "crashed.bin").await, Err(DiskError::FileNotFound)));

        disk.set_faults(DiskFaultConfig {
            torn_write_prob: 1.0,
            ..Default::default()
        });
        assert!(
            disk.append_file_synced("bkt", "segment.bin", Bytes::from_static(b"-torn"))
                .await
                .is_err()
        );
        let torn = disk.read_all("bkt", "segment.bin").await.expect("read torn append");
        assert!(torn.starts_with(b"head-tail"));
        assert!(torn.len() > b"head-tail".len());
        assert!(torn.len() < b"head-tail-torn".len());

        assert!(
            disk.append_file_synced("bkt", "retry.bin", Bytes::from_static(b"first"))
                .await
                .is_err()
        );
        disk.set_faults(DiskFaultConfig::default());
        disk.append_file_synced("bkt", "retry.bin", Bytes::from_static(b"-second"))
            .await
            .expect("retry after failed creation should succeed");
        disk.crash_and_reboot();
        let retried = disk
            .read_all("bkt", "retry.bin")
            .await
            .expect("acknowledged retry must survive reboot");
        assert!(retried.ends_with(b"-second"));
    }
}
