// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Admission and observation of one caller-independent native allocation.
//! An uncertain installation is observed, never restarted on another pool.

use super::*;
use crate::store::AdminMultipartInstallation;

use crate::disk::local::admin_installation::{Descriptor, EPOCH, LAYOUT, Layout, PartClaimError, Phase};

impl Layout {
    fn matches(&self, allocation: Uuid, set: &SetDisks) -> Result<bool> {
        Ok(self.allocation == allocation
            && !allocation.is_nil()
            && self.deployment == set.format.id
            && !self.deployment.is_nil()
            && self.pool == set.pool_index
            && self.set == set.set_index
            && self.eligible.len() == self.disks.len()
            && self.disks.as_slice() == set.cohort_disk_ids()?
            && self.disks.iter().all(|id| !id.is_nil())
            && self.disks.iter().collect::<HashSet<_>>().len() == self.disks.len())
    }
}

impl SetDisks {
    /// The caller already holds the bucket fence. Keep the existing upload
    /// cleanup lock from inspection through the end of the initial write.
    pub(super) async fn admit_admin_installation(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
        disks: &mut [Option<DiskStore>],
        metadata: &mut HashMap<String, String>,
    ) -> Result<ObjectLockDiagGuard> {
        let allocation = opts
            .admin_multipart_allocation
            .filter(|id| !id.is_nil())
            .ok_or(Error::CorruptedBackend)?;
        if opts.data_movement || opts.no_lock || opts.expected_bucket_incarnation_id.is_none() || opts.mod_time.is_none() {
            return Err(Error::CorruptedBackend);
        }
        let guard = self
            .acquire_multipart_upload_write_lock("admin_multipart_install", bucket, object, upload_id, opts)
            .await?
            .ok_or(Error::ErasureWriteQuorum)?;
        let path = Self::validated_multipart_upload_path(bucket, object, upload_id, false)?;
        let cohort = self.cohort_disk_ids()?;
        if disks.len() != cohort.len() || Self::has_multipart_aborted_marker(disks, &path, self.default_write_quorum()).await {
            return Err(Error::ErasureWriteQuorum);
        }
        // Only a confirmed empty slot with its original disk identity can
        // participate. A timeout does not demonstrate absence.
        let eligible = join_all(disks.iter().zip(cohort).map(|(disk, expected)| {
            let path = &path;
            async move {
                let Some(disk) = disk else { return Ok(false) };
                if disk.get_disk_id().await.ok().flatten() != Some(*expected) {
                    return Ok(false);
                }
                match disk.list_dir("", RUSTFS_META_MULTIPART_BUCKET, path, 1).await {
                    Err(DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound) => Ok(true),
                    Ok(_) => Err(Error::ErasureWriteQuorum),
                    Err(_) => Ok(false),
                }
            }
        }))
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
        let layout = Layout {
            allocation,
            deployment: self.format.id,
            pool: self.pool_index,
            set: self.set_index,
            disks: cohort.to_vec(),
            eligible,
        };
        if !layout.matches(allocation, self)? {
            return Err(Error::CorruptedBackend);
        }
        for (disk, eligible) in disks.iter_mut().zip(&layout.eligible) {
            if !eligible {
                *disk = None;
            }
        }
        insert_str(metadata, LAYOUT, serde_json::to_string(&layout).map_err(Error::other)?);
        fence_commit_on_lock_loss(Some(&guard), "admin_multipart_admission", &path)?;
        Ok(guard)
    }

    /// The ordinary S3 allocation rolls back metadata below quorum. An Admin
    /// allocation must instead retain its original descriptor and every
    /// acknowledged slot across interruption.
    pub(super) async fn prepare_admin_installation(
        &self,
        bucket: &str,
        path: &str,
        disks: &[Option<DiskStore>],
        initial: &FileInfo,
        guard: &ObjectLockDiagGuard,
    ) -> Result<()> {
        let layout = Layout::from_info(initial)?;
        let id = layout.allocation;
        let descriptor = Descriptor {
            phase: Phase::Prepared,
            claimed_parts: Default::default(),
            path: path.to_owned(),
            initial: serde_json::to_string(initial).map_err(Error::other)?,
        };
        let votes = join_all(disks.iter().map(|disk| {
            let descriptor = &descriptor;
            async move {
                let disk = disk.as_ref()?;
                descriptor.save(disk.as_ref(), id, None).await.ok()?;
                Some(descriptor.clone())
            }
        }))
        .await;
        let quorum = initial.write_quorum(self.default_write_quorum());
        if votes.iter().flatten().count() < quorum {
            return Err(Error::ErasureWriteQuorum);
        }
        fence_commit_on_lock_loss(Some(guard), "admin_multipart_prepare", path)?;
        #[cfg(test)]
        if STOP_AFTER_PREPARE.try_with(|_| ()).is_ok() {
            return Err(Error::ErasureWriteQuorum);
        }
        issue_slots(bucket, path, disks, &votes, initial, &layout).await;
        Ok(())
    }

    pub(crate) async fn reserve_admin_descriptors(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        initial: &str,
        opts: &ObjectOptions,
    ) -> Result<()> {
        let id = opts.admin_multipart_allocation.ok_or(Error::CorruptedBackend)?;
        let incarnation = opts.expected_bucket_incarnation_id.ok_or(Error::CorruptedBackend)?;
        let path = Self::validated_multipart_upload_path(bucket, object, upload_id, false)?;
        let record = Descriptor {
            phase: Phase::Prepared,
            claimed_parts: Default::default(),
            path: path.clone(),
            initial: initial.to_owned(),
        };
        let fi = record.info()?;
        let layout = Layout::from_info(&fi)?;
        let quorum = fi.write_quorum(self.default_write_quorum());
        if !layout.matches(id, self)?
            || fi.mod_time != opts.mod_time
            || !fi.fresh
            || !fi.parts.is_empty()
            || fi.size != 0
            || !is_initial_native_source(&fi)?
            || !multipart_bucket_incarnation_matches(&fi.metadata, incarnation)
            || recorded_multipart_owner(&fi.metadata, bucket, object).is_none()
            || quorum <= layout.disks.len() / 2
        {
            return Err(Error::CorruptedBackend);
        }
        let guard = self
            .acquire_multipart_upload_write_lock("admin_multipart_reserve", bucket, object, upload_id, opts)
            .await?
            .ok_or(Error::ErasureWriteQuorum)?;
        let disks = self.get_disks_internal().await;
        if disks.len() != layout.disks.len() || Self::has_multipart_aborted_marker(&disks, &path, quorum).await {
            return Err(Error::ErasureWriteQuorum);
        }
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        fence_commit_on_lock_loss(Some(&guard), "admin_multipart_reserve", &path)?;
        let votes = join_all(disks.iter().enumerate().map(|(slot, disk)| {
            let (record, layout) = (&record, &layout);
            async move {
                let disk = disk.as_ref()?;
                #[cfg(test)]
                if slot >= 2 && STOP_AFTER_PREPARE.try_with(|_| ()).is_ok() {
                    return None;
                }
                if !layout.eligible[slot]
                    || disk.get_disk_id().await.ok().flatten() != Some(layout.disks[slot])
                    || !matches!(
                        disk.list_dir("", RUSTFS_META_MULTIPART_BUCKET, &record.path, 1).await,
                        Err(DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound)
                    )
                {
                    return None;
                }
                // Re-enter the CAS even on replay, so a previous rename whose
                // directory sync was interrupted cannot count as durable.
                if record.save(disk.as_ref(), id, None).await.is_err() {
                    record.save(disk.as_ref(), id, Some(record)).await.ok()?;
                }
                Some(())
            }
        }))
        .await;
        if votes.iter().flatten().count() < quorum {
            return Err(Error::ErasureWriteQuorum);
        }
        fence_commit_on_lock_loss(Some(&guard), "admin_multipart_reserved", &path)
    }

    async fn admin_descriptors(&self, disks: &[Option<DiskStore>], path: &str, id: Uuid) -> Result<Vec<Option<Descriptor>>> {
        let ids = self.cohort_disk_ids()?;
        if ids.len() != disks.len() {
            return Err(Error::CorruptedBackend);
        }
        let records = join_all(disks.iter().zip(ids).map(|(disk, expected)| async move {
            let disk = disk.as_ref()?;
            if disk.get_disk_id().await.ok().flatten() != Some(*expected) {
                return None;
            }
            Descriptor::read(disk.as_ref(), id).await.ok()
        }))
        .await;
        if let Some(first) = records.iter().flatten().next()
            && records.iter().flatten().any(|r| r.path != path || r.initial != first.initial)
        {
            return Err(Error::CorruptedBackend);
        }
        Ok(records)
    }

    pub(crate) async fn confirm_admin_installation(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
        expected_initial: Option<&str>,
    ) -> Result<AdminMultipartInstallation> {
        let id = opts.admin_multipart_allocation.ok_or(Error::CorruptedBackend)?;
        let incarnation = opts.expected_bucket_incarnation_id.ok_or(Error::CorruptedBackend)?;
        let guard = self
            .acquire_multipart_upload_write_lock("admin_multipart_confirm", bucket, object, upload_id, opts)
            .await?
            .ok_or(Error::ErasureWriteQuorum)?;
        let path = Self::validated_multipart_upload_path(bucket, object, upload_id, false)?;
        let disks = self.get_disks_internal().await;
        let mut records = self.admin_descriptors(&disks, &path, id).await?;
        let Some(first) = records.iter().flatten().next() else {
            return Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()));
        };
        if expected_initial.is_some_and(|expected| expected != first.initial) {
            return Err(Error::CorruptedBackend);
        }
        let initial = first.info()?;
        let layout = Layout::from_info(&initial)?;
        let quorum = initial.write_quorum(self.default_write_quorum());
        if !layout.matches(id, self)?
            || layout.disks.len() != disks.len()
            || initial.mod_time != opts.mod_time
            || !multipart_bucket_incarnation_matches(&initial.metadata, incarnation)
            || recorded_multipart_owner(&initial.metadata, bucket, object).is_none()
            || initial.size != 0
            || !initial.parts.is_empty()
            || !initial.fresh
            || !is_initial_native_source(&initial)?
            || quorum <= disks.len() / 2
            || records.iter().flatten().count() < quorum
            || Self::has_multipart_aborted_marker(&disks, &path, quorum).await
        {
            return Err(Error::ErasureWriteQuorum);
        }
        let inspect = || {
            self.check_multipart_upload_path_exists_with_disks(
                &disks,
                bucket,
                object,
                upload_id,
                &path,
                MultipartMetadataQuorum::Write,
                false,
            )
        };
        let mut observed = inspect().await;
        if observed.is_err() && !records.iter().flatten().any(|r| matches!(r.phase, Phase::Closed(_))) {
            // Never replay a consumed admission. A still-issued but delayed
            // attempt must lose its disk CAS before a successor may install.
            ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
            fence_commit_on_lock_loss(Some(&guard), "admin_multipart_resume", &path)?;
            issue_slots(bucket, &path, &disks, &records, &initial, &layout).await;
            records = self.admin_descriptors(&disks, &path, id).await?;
            observed = inspect().await;
        }
        let (selected, observations) = observed.map_err(|err| to_object_err(err, vec![bucket, object, upload_id]))?;
        if observations.len() != disks.len()
            || selected.data_dir != initial.data_dir
            || selected.mod_time != initial.mod_time
            || selected.version_id != initial.version_id
            || selected.metadata != initial.metadata
            || selected.erasure.distribution != initial.erasure.distribution
            || selected.erasure.data_blocks != initial.erasure.data_blocks
            || selected.erasure.parity_blocks != initial.erasure.parity_blocks
            || selected.erasure.block_size != initial.erasure.block_size
            || selected.size != 0
            || !selected.parts.is_empty()
            || !is_initial_native_source(&selected)?
        {
            return Err(Error::ErasureWriteQuorum);
        }
        let source = capture_source_condition(bucket, object, &path, &selected, id)?;
        let installed = observations
            .iter()
            .zip(&records)
            .enumerate()
            .map(|(slot, (head, record))| {
                layout.eligible[slot]
                    && record
                        .as_ref()
                        .is_some_and(|r| matches!(r.phase, Phase::Consumed | Phase::Closed(true)))
                    && initial_source_slot_matches(&selected, slot, head)
            })
            .collect::<Vec<_>>();
        if installed.iter().filter(|ok| **ok).count() < quorum {
            return Err(Error::ErasureWriteQuorum);
        }
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        fence_commit_on_lock_loss(Some(&guard), "admin_multipart_confirm", &path)?;
        let sealed = join_all(
            disks
                .iter()
                .zip(&records)
                .zip(&installed)
                .map(|((disk, record), present)| async move {
                    let (disk, record) = (disk.as_ref()?, record.as_ref()?);
                    match record.phase {
                        Phase::Closed(_) => Some(()),
                        _ => record.transition(disk.as_ref(), id, Phase::Closed(*present)).await.ok(),
                    }
                }),
        )
        .await;
        let installed = confirmed_slots(installed, sealed, quorum)?;
        fence_commit_on_lock_loss(Some(&guard), "admin_multipart_sealed", &path)?;
        Ok(AdminMultipartInstallation {
            upload_id: upload_id.to_owned(),
            pool: layout.pool,
            set: layout.set,
            write_quorum: quorum,
            data_dir: source.lineage.original_data_dir,
            version_id: source.lineage.original_version_id,
            source_digest: source.lineage.digest()?,
            disks: layout.disks,
            eligible: layout.eligible,
            installed,
        })
    }

    /// Request and native commit locks are separate. A durable majority of
    /// sealed slots and exact absence are required before a retry re-opens its payload.
    pub(crate) async fn admin_part_available(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
        part: usize,
    ) -> Result<bool> {
        let id = opts.admin_multipart_allocation.ok_or(Error::CorruptedBackend)?;
        let incarnation = opts.expected_bucket_incarnation_id.ok_or(Error::CorruptedBackend)?;
        let path = Self::validated_multipart_upload_path(bucket, object, upload_id, false)?;
        let disks = self.get_disks_internal().await;
        let records = self.admin_descriptors(&disks, &path, id).await?;
        let Some(first) = records.iter().flatten().next() else { return Ok(false) };
        let initial = first.info()?;
        let layout = Layout::from_info(&initial)?;
        let quorum = initial.write_quorum(self.default_write_quorum());
        Ok(layout.matches(id, self)?
            && initial.mod_time == opts.mod_time
            && quorum > disks.len() / 2
            && multipart_bucket_incarnation_matches(&initial.metadata, incarnation)
            && recorded_multipart_owner(&initial.metadata, bucket, object).is_some()
            && records.iter().flatten().filter(|r| r.phase == Phase::Closed(true)).count() >= quorum
            && !Self::has_multipart_aborted_marker(&disks, &path, quorum).await
            && part_absent(&disks, &layout, &path, &initial, part).await)
    }

    /// Called while holding both the upload and ordinal commit guards. Every
    /// possible second write quorum intersects the first durable claim.
    pub(super) async fn claim_admin_part(&self, path: &str, info: &FileInfo, input: &ObjectPartInfo) -> Result<()> {
        let part = input.number;
        let checksum = input.checksums.as_ref().and_then(|values| values.get("SHA256"));
        let identity = match checksum {
            Some(value) if value.len() == 44 => format!("{}:{value}", input.actual_size),
            // Older internal tools can supply a native test part with no
            // SHA-256. It is admitted once but is never eligible for replay.
            None => Uuid::new_v4().to_string(),
            _ => return Err(Error::PartMissingOrCorrupt),
        };
        let layout = Layout::from_info(info)?;
        let id = layout.allocation;
        let disks = self.get_disks_internal().await;
        let quorum = info.write_quorum(self.default_write_quorum());
        if !layout.matches(id, self)? || quorum <= disks.len() / 2 {
            return Err(Error::CorruptedBackend);
        }
        let records = self.admin_descriptors(&disks, path, id).await?;
        let first_record = records.iter().flatten().next().ok_or(Error::ErasureWriteQuorum)?;
        let expected_initial = first_record.initial.as_str();
        let first = first_record.info()?;
        if first.data_dir != info.data_dir || first.mod_time != info.mod_time || first.version_id != info.version_id {
            return Err(Error::CorruptedBackend);
        }
        // Both locks are still held. Neither a previous visible part nor
        // an unsettled shard transaction may be overwritten on restart.
        if records.iter().flatten().any(|r| r.claimed_parts.contains_key(&part))
            && (records
                .iter()
                .flatten()
                .any(|r| r.claimed_parts.get(&part).is_some_and(|saved| *saved != identity))
                || !part_absent(&disks, &layout, path, info, part).await)
        {
            return Err(Error::PreconditionFailed);
        }
        enum ClaimOutcome {
            Claimed,
            Conflict,
            Failed,
        }
        const MAX_CAS_RETRIES: usize = 64;
        let outcomes = join_all(
            disks
                .iter()
                .zip(&records)
                .zip(&layout.disks)
                .map(|((disk, record), expected_disk_id)| {
                    let identity = &identity;
                    async move {
                        let (Some(disk), Some(record)) = (disk.as_ref(), record.as_ref()) else {
                            return ClaimOutcome::Failed;
                        };
                        let mut current = record.clone();
                        for attempt in 0..MAX_CAS_RETRIES {
                            match current.claim_part(disk.as_ref(), id, part, identity).await {
                                Ok(()) => return ClaimOutcome::Claimed,
                                Err(PartClaimError::IdentityConflict) => return ClaimOutcome::Conflict,
                                Err(err @ (PartClaimError::CasConflict | PartClaimError::LockBusy)) => {
                                    if attempt + 1 == MAX_CAS_RETRIES {
                                        return ClaimOutcome::Failed;
                                    }
                                    if matches!(err, PartClaimError::LockBusy) {
                                        let delay_ms = ((attempt as u64 + 1) * 2 + (part as u64 % 5)).min(15);
                                        tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                                    } else {
                                        tokio::task::yield_now().await;
                                    }
                                    if disk.get_disk_id().await.ok().flatten() != Some(*expected_disk_id) {
                                        return ClaimOutcome::Failed;
                                    }
                                    let Ok(reloaded) = Descriptor::read(disk.as_ref(), id).await else {
                                        return ClaimOutcome::Failed;
                                    };
                                    if reloaded.path != path || reloaded.initial != expected_initial {
                                        return ClaimOutcome::Failed;
                                    }
                                    current = reloaded;
                                }
                                Err(PartClaimError::InvalidState | PartClaimError::Io) => return ClaimOutcome::Failed,
                            }
                        }
                        ClaimOutcome::Failed
                    }
                }),
        )
        .await;
        if outcomes.iter().any(|outcome| matches!(outcome, ClaimOutcome::Conflict)) {
            return Err(Error::PreconditionFailed);
        }
        if outcomes
            .iter()
            .filter(|outcome| matches!(outcome, ClaimOutcome::Claimed))
            .count()
            < quorum
        {
            return Err(Error::ErasureWriteQuorum);
        }
        Ok(())
    }

    /// Recovery is entirely native. The private descriptor identifies the
    /// original cohort and layout; it is never authority to recreate a head.
    pub(crate) async fn recover_admin_publication_source(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        source_digest: [u8; 32],
        opts: &ObjectOptions,
    ) -> Result<bool> {
        use crate::set_disk::core::multipart_source::{AdminSourceBinding, recover_admin_source};
        let allocation = opts.admin_multipart_allocation.ok_or(Error::CorruptedBackend)?;
        let incarnation = opts.expected_bucket_incarnation_id.ok_or(Error::CorruptedBackend)?;
        let attempt = opts
            .admin_publication_id
            .filter(|v| !v.is_nil())
            .ok_or(Error::CorruptedBackend)?;
        let path = Self::validated_multipart_upload_path(bucket, object, upload_id, false)?;
        // The same lock order as ordinary CompleteMultipartUpload.
        let target = self
            .acquire_write_lock_diag("admin_multipart_recover", bucket, object)
            .await?;
        let guard = self
            .acquire_multipart_upload_write_lock("admin_multipart_recover", bucket, object, upload_id, opts)
            .await?
            .ok_or(Error::ErasureWriteQuorum)?;
        let disks = self.get_disks_internal().await;
        let records = self.admin_descriptors(&disks, &path, allocation).await?;
        let Some(first) = records.iter().flatten().next() else { return Ok(false) };
        let initial = first.info()?;
        let layout = Layout::from_info(&initial)?;
        let quorum = initial.write_quorum(self.default_write_quorum());
        if !layout.matches(allocation, self)?
            || initial.mod_time != opts.mod_time
            || quorum <= disks.len() / 2
            || records.iter().flatten().filter(|r| r.phase == Phase::Closed(true)).count() < quorum
            || !multipart_bucket_incarnation_matches(&initial.metadata, incarnation)
            || recorded_multipart_owner(&initial.metadata, bucket, object).is_none()
            || Self::has_multipart_aborted_marker(&disks, &path, quorum).await
        {
            return Err(Error::ErasureWriteQuorum);
        }
        let held = || {
            ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
            fence_commit_on_lock_loss(Some(&target), "admin_multipart_recover", object)?;
            fence_commit_on_lock_loss(Some(&guard), "admin_multipart_recover", &path)
        };
        held()?;
        let authority = self.multipart_proof_verification_context();
        let geometry = SourceGeometry::from_erasure(&initial.erasure);
        let binding = AdminSourceBinding {
            ids: &layout.disks,
            attempt,
            digest: source_digest,
        };
        let recovery = Box::pin(recover_admin_source(&disks, &geometry, (bucket, object, &path), &authority, binding)).await?;
        if !matches!(recovery, SourceRecovery::Active | SourceRecovery::Activated) {
            return Err(Error::ErasureWriteQuorum);
        }
        let (source, _) = self
            .check_upload_id_exists_with_opts(bucket, object, upload_id, true, opts)
            .await?;
        if source.data_dir != initial.data_dir
            || source.mod_time != initial.mod_time
            || !multipart_bucket_incarnation_matches(&source.metadata, incarnation)
            || capture_source_condition(bucket, object, &path, &source, attempt)?
                .lineage
                .digest()?
                != source_digest
        {
            return Err(Error::CorruptedBackend);
        }
        held()?;
        Ok(true)
    }

    pub(crate) async fn admin_abort_confirmed(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
    ) -> Result<bool> {
        let id = opts.admin_multipart_allocation.ok_or(Error::CorruptedBackend)?;
        let incarnation = opts.expected_bucket_incarnation_id.ok_or(Error::CorruptedBackend)?;
        let path = Self::validated_multipart_upload_path(bucket, object, upload_id, false)?;
        let guard = self
            .acquire_multipart_upload_write_lock("admin_multipart_abort", bucket, object, upload_id, opts)
            .await?
            .ok_or(Error::ErasureWriteQuorum)?;
        let disks = self.get_disks_internal().await;
        let records = self.admin_descriptors(&disks, &path, id).await?;
        let Some(record) = records.iter().flatten().next() else { return Ok(false) };
        let initial = record.info()?;
        let layout = Layout::from_info(&initial)?;
        let quorum = initial.write_quorum(self.default_write_quorum());
        if !layout.matches(id, self)?
            || initial.mod_time != opts.mod_time
            || quorum <= disks.len() / 2
            || records.iter().flatten().count() < quorum
            || !multipart_bucket_incarnation_matches(&initial.metadata, incarnation)
            || recorded_multipart_owner(&initial.metadata, bucket, object).is_none()
        {
            return Err(Error::ErasureWriteQuorum);
        }
        if !Self::has_multipart_aborted_marker(&disks, &path, quorum).await {
            return Ok(false);
        }
        // Positive committed native marker, not a missing upload. Finish only
        // the exact retired roots under the same bucket and upload fences.
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        fence_commit_on_lock_loss(Some(&guard), "admin_multipart_abort", &path)?;
        if !Self::all_disks_missing_upload_path(&disks, &path).await {
            Self::write_aborted_marker_and_sweep_parts(&disks, &path, quorum).await?;
        }
        fence_commit_on_lock_loss(Some(&guard), "admin_multipart_abort", &path)?;
        Ok(true)
    }
}

// A closed empty slot cannot substitute for an installed slot whose close
// failed. Only their intersection is allowed to admit parts.
fn confirmed_slots(mut installed: Vec<bool>, sealed: Vec<Option<()>>, quorum: usize) -> Result<Vec<bool>> {
    if installed.len() != sealed.len() || quorum <= installed.len() / 2 {
        return Err(Error::ErasureWriteQuorum);
    }
    for (confirmed, close) in installed.iter_mut().zip(sealed) {
        *confirmed &= close.is_some();
    }
    if installed.iter().filter(|ok| **ok).count() < quorum {
        return Err(Error::ErasureWriteQuorum);
    }
    Ok(installed)
}

async fn part_absent(disks: &[Option<DiskStore>], layout: &Layout, path: &str, initial: &FileInfo, part: usize) -> bool {
    let Some(dir) = initial.data_dir.filter(|v| !v.is_nil()) else { return false };
    if !(1..=10_000).contains(&part) || layout.disks.len() != disks.len() {
        return false;
    }
    let data = format!("{path}/{dir}/part.{part}");
    let metadata = format!("{data}.meta");
    let transaction = crate::disk::part_transaction_path(&data);
    let probes = join_all(disks.iter().enumerate().map(|(slot, disk)| {
        let (data, metadata, transaction) = (&data, &metadata, &transaction);
        async move {
            if !layout.eligible[slot] {
                return true;
            }
            let Some(disk) = disk else { return false };
            if disk.get_disk_id().await.ok().flatten() != Some(layout.disks[slot]) {
                return false;
            }
            for name in [data, metadata] {
                if !matches!(
                    disk.read_file(RUSTFS_META_MULTIPART_BUCKET, name).await,
                    Err(DiskError::FileNotFound | DiskError::PathNotFound)
                ) {
                    return false;
                }
            }
            matches!(
                disk.list_dir("", RUSTFS_META_MULTIPART_BUCKET, transaction, 1).await,
                Err(DiskError::FileNotFound | DiskError::PathNotFound)
            )
        }
    }))
    .await;
    probes.into_iter().all(std::convert::identity)
}

async fn issue_slots(
    bucket: &str,
    path: &str,
    disks: &[Option<DiskStore>],
    records: &[Option<Descriptor>],
    initial: &FileInfo,
    layout: &Layout,
) {
    let epoch = Uuid::new_v4();
    join_all(
        disks
            .iter()
            .zip(records)
            .enumerate()
            .map(|(slot, (disk, record))| async move {
                let (Some(disk), Some(record)) = (disk, record) else { return };
                if !layout.eligible[slot]
                    || !matches!(record.phase, Phase::Prepared | Phase::Issued(_))
                    || disk.get_disk_id().await.ok().flatten() != Some(layout.disks[slot])
                    || !matches!(
                        disk.list_dir("", RUSTFS_META_MULTIPART_BUCKET, path, 1).await,
                        Err(DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound)
                    )
                {
                    return;
                }
                let Some(index) = initial.erasure.distribution.get(slot) else { return };
                if record
                    .transition(disk.as_ref(), layout.allocation, Phase::Issued(epoch))
                    .await
                    .is_err()
                {
                    return;
                }
                let mut fi = initial.clone();
                fi.erasure.index = *index;
                insert_str(&mut fi.metadata, EPOCH, epoch.to_string());
                let _ = disk.write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, path, fi).await;
            }),
    )
    .await;
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static STOP_AFTER_PREPARE: ();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admin_multipart_installation_requires_a_common_installed_and_closed_quorum() {
        let initial = vec![true, true, true, false];
        let mismatch = vec![Some(()), Some(()), None, Some(())];
        assert!(confirmed_slots(initial.clone(), mismatch, 3).is_err());
        assert_eq!(
            confirmed_slots(initial.clone(), vec![Some(()), Some(()), Some(()), None], 3).unwrap(),
            initial
        );
    }
}
