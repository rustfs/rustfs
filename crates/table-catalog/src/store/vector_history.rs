// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;

// Vector tokens name exactly one receipt. The generation must decrease on each
// edge, so even a cyclic or truncated chain cannot produce a partial proof.
fn predecessor(current: &mut TableEntry, log: &CommitLogEntry) -> TableCatalogStoreResult<()> {
    if log.status == CommitLogStatus::Failed || !table_matches_committed_log(current, log) {
        return Err(maintenance_error("Vector history binding contradicts its successor"));
    }
    let binding = log
        .vector_commit_binding
        .as_ref()
        .ok_or_else(|| maintenance_error("Vector history record has no binding"))?;
    if let Some(mutation) = &log.vector_resource_mutation {
        if mutation.kind() == VectorResourceMutationKind::Enroll {
            current.version = 3;
        }
        current.state = mutation.expected_state().clone();
        current.vector_index_definition = Some(mutation.expected_definition().clone());
        current.vector_maintenance_binding = mutation.expected_maintenance().cloned();
    }
    current.version_token.clone_from(&log.expected_version_token);
    current.metadata_location.clone_from(&log.previous_metadata_location);
    current.generation = binding.expected_generation;
    let head = current
        .vector_head_binding
        .as_mut()
        .ok_or_else(|| maintenance_error("missing Vector head"))?;
    head.metadata = binding
        .expected_metadata
        .clone()
        .ok_or_else(|| maintenance_error("missing predecessor metadata"))?;
    head.descriptor = binding
        .expected_descriptor
        .clone()
        .ok_or_else(|| maintenance_error("missing predecessor descriptor"))?;
    Ok(())
}

fn canonical_token(log: &CommitLogEntry) -> String {
    if log
        .vector_resource_mutation
        .as_ref()
        .is_some_and(|m| m.kind() == VectorResourceMutationKind::Delete)
    {
        format!("delete-{}", log.commit_id)
    } else {
        format!("vector-{}", table_catalog_path_hash(&log.commit_id))
    }
}

impl<B: TableCatalogObjectBackend> ObjectTableCatalogStore<B> {
    pub(super) fn read_vector_receipt<'a>(
        &'a self,
        entry: &'a TableEntry,
        key: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<(CommitLogEntry, Option<OffsetDateTime>)>> {
        Box::pin(async move {
            let metadata = self
                .backend
                .object_metadata(self.catalog_bucket(), key)
                .await?
                .ok_or_else(|| maintenance_error("missing Vector history receipt"))?;
            if metadata.size > VECTOR_MAINTENANCE_RECORD_MAX_BYTES as u64 {
                return Err(TableCatalogStoreError::Unavailable("CapacityExceeded: maintenance history bytes".into()));
            }
            let object = self
                .backend
                .read_object_limited(self.catalog_bucket(), key, VECTOR_MAINTENANCE_RECORD_MAX_BYTES)
                .await?
                .ok_or_else(|| maintenance_error("missing Vector history receipt"))?;
            let log: CommitLogEntry = serde_json::from_slice(&object.data).map_err(|e| maintenance_error(&e.to_string()))?;
            object::validate_commit_log_entry_object(&self.paths, key, &entry.table_bucket, &entry.table_id, &log)?;
            Ok((log, object.mod_time))
        })
    }

    pub(in crate::store) fn walk_vector_history<'a>(
        &'a self,
        entry: &'a TableEntry,
        mut visit: impl FnMut(&CommitLogEntry, Option<OffsetDateTime>) -> TableCatalogStoreResult<()> + Send + 'a,
    ) -> BoxFuture<'a, TableCatalogStoreResult<CatalogCommittedVersion>> {
        Box::pin(async move {
            if self.paths.scope != CatalogScope::Vector {
                return Err(maintenance_error("Vector history requires Vector scope"));
            }
            CatalogHead::from_vector_entry(entry)?;
            let mut cursor = entry.clone();
            let prefix = self.paths.commit_log_entries_prefix(&entry.table_bucket, &entry.table_id);
            while cursor.generation > 1 {
                let key = if let Some(digest) = cursor.version_token.strip_prefix("vector-") {
                    crate::model::decode_catalog_digest(digest)?;
                    format!("{prefix}{digest}.json")
                } else if let Some(id) = cursor.version_token.strip_prefix("delete-") {
                    self.paths.commit_log_entry_path(&entry.table_bucket, &entry.table_id, id)
                } else {
                    return Err(maintenance_error("Vector history is incomplete"));
                };
                let (log, time) = self.read_vector_receipt(entry, &key).await?;
                if log.new_version_token != canonical_token(&log) {
                    return Err(maintenance_error("Vector history has an inconsistent receipt token"));
                }
                predecessor(&mut cursor, &log)?;
                visit(&log, time)?;
            }
            let initial = match cursor.version {
                2 => {
                    cursor.generation == 1
                        && cursor.state == TableCatalogEntryState::Active
                        && !cursor.version_token.starts_with("vector-")
                        && !cursor.version_token.starts_with("delete-")
                }
                _ => is_initial_vector_history_state(
                    cursor.version,
                    cursor.generation,
                    cursor.vector_maintenance_binding.as_ref(),
                    &cursor.state,
                    &cursor.version_token,
                ),
            };
            if !initial {
                return Err(maintenance_error("Vector history has no active initial version"));
            }
            let first = cursor
                .vector_head_binding
                .ok_or_else(|| maintenance_error("missing initial Vector head"))?;
            CatalogCommittedVersion::new(
                CatalogMetadataRef::try_from(&first.metadata)?,
                CatalogFormatDescriptor::try_from(&first.descriptor)?,
                None,
            )
        })
    }

    // Check unpublished work independently of the authoritative chain. Only one
    // decoded receipt and one listing page are resident at a time. A GC caller
    // must also prove that every committed receipt belongs to the chain.
    pub(super) fn visit_vector_receipts<'a>(
        &'a self,
        entry: &'a TableEntry,
        mut visit: impl FnMut(CommitLogEntry) -> TableCatalogStoreResult<()> + Send + 'a,
    ) -> BoxFuture<'a, TableCatalogStoreResult<bool>> {
        Box::pin(async move {
            if self.paths.scope != CatalogScope::Vector {
                return Err(maintenance_error("Vector history requires Vector scope"));
            }
            let prefix = self.paths.commit_log_entries_prefix(&entry.table_bucket, &entry.table_id);
            let limit = NonZeroUsize::new(64).ok_or_else(|| maintenance_error("invalid history page size"))?;
            let mut after = None;
            let mut unknown = 0usize;
            let mut committed = 0u64;
            let mut staged = false;
            loop {
                let page = self
                    .backend
                    .list_catalog_objects_page(self.catalog_bucket(), &prefix, after.as_deref(), limit)
                    .await?;
                validate_maintenance_page(&page, &prefix, after.as_deref(), limit.get())?;
                for item in page.objects {
                    if item.key.len() > 4096 {
                        return Err(TableCatalogStoreError::Unavailable(
                            "CapacityExceeded: maintenance history entries".into(),
                        ));
                    }
                    after = Some(item.key.clone());
                    if !item.key.ends_with(".json") {
                        unknown += 1;
                        if unknown > VECTOR_RETIREMENT_MAX_REFERENCES {
                            return Err(TableCatalogStoreError::Unavailable(
                                "CapacityExceeded: maintenance history entries".into(),
                            ));
                        }
                        continue;
                    }
                    if item.version_id.is_some() || item.delete_marker {
                        return Err(maintenance_error("maintenance commit list has a versioned record"));
                    }
                    let (log, _) = self.read_vector_receipt(entry, &item.key).await?;
                    if log.status != CommitLogStatus::Failed
                        && (log.new_version_token.starts_with("vector-") || log.new_version_token.starts_with("delete-"))
                        && log.new_version_token != canonical_token(&log)
                    {
                        return Err(maintenance_error("Vector history has ambiguous predecessors"));
                    }
                    match log.status {
                        CommitLogStatus::Committed => {
                            committed = committed
                                .checked_add(1)
                                .ok_or_else(|| maintenance_error("Vector history count overflow"))?
                        }
                        CommitLogStatus::Staged => staged = true,
                        CommitLogStatus::Failed => {}
                    }
                    visit(log)?;
                }
                if !page.is_truncated {
                    return Ok(staged || committed.checked_add(1) != Some(entry.generation));
                }
            }
        })
    }

    pub(super) fn vector_gc_versions<'a>(
        &'a self,
        entry: &'a TableEntry,
        snapshot: &'a VectorMaintenanceResourceSnapshot,
        page: &'a mut Vec<(CatalogObjectKey, TableCatalogObjectMetadata)>,
        mut finalized: Option<&'a mut BTreeMap<String, OffsetDateTime>>,
        limit: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<(Vec<CatalogCommittedVersion>, Option<usize>)>> {
        Box::pin(async move {
            let mut retired = BTreeMap::new();
            let mut remaining = limit;
            let mut reuse_evidence = false;
            if let Some(binding) = &snapshot.maintenance {
                self.visit_vector_retirements(&snapshot.resource, binding, |authorization| {
                    reuse_evidence |= authorization.has_deleted_evidence_for(snapshot);
                    for target in &authorization.targets {
                        if authorization.delete_intent_ref.is_none() && target.object_key.ends_with(".manifest") {
                            let identity = (Sha256::digest(target.object_key.as_bytes()), target.body_revision);
                            let facts = (target.content_length, target.etag.as_deref().map(Sha256::digest));
                            if retired.insert(identity, facts).is_none() {
                                let bytes = std::mem::size_of_val(&(identity, facts));
                                remaining = remaining.checked_sub(bytes).ok_or_else(|| {
                                    TableCatalogStoreError::Unavailable("CapacityExceeded: Vector retirement identities".into())
                                })?;
                            }
                        }
                        page.retain(|(key, meta)| {
                            key.as_str() != target.object_key || meta.body_revision != Some(target.body_revision)
                        });
                    }
                    Ok(())
                })
                .await?;
            }
            let retired_bytes = limit - remaining;
            let mut versions = Vec::new();
            let mut identities = BTreeMap::new();
            let mut retain = |version: CatalogCommittedVersion, time: Option<OffsetDateTime>| {
                let reference = version.metadata();
                let key = reference.object_key().as_str();
                if let Some(revision) = reference.body_revision()
                    && let Some((length, etag)) = retired.get(&(Sha256::digest(key.as_bytes()), revision.as_uuid()))
                    && reference.content_length() == *length
                    && reference.etag().is_none_or(|value| Some(Sha256::digest(value)) == *etag)
                {
                    return Ok(());
                }
                if let Some(index) = identities.get(key).copied() {
                    let previous: &CatalogCommittedVersion = &versions[index];
                    if previous.metadata() != reference || previous.format_descriptor() != version.format_descriptor() {
                        return Err(TableCatalogStoreError::Conflict(
                            "committed manifest path has conflicting object identities".into(),
                        ));
                    }
                    return Ok(());
                }
                charge_version(
                    &mut remaining,
                    key,
                    reference.etag(),
                    version.commit_id().map(CatalogCommitId::as_str),
                    version.format_descriptor().payload().len(),
                )?;
                if let (Some(id), Some(time), Some(times)) = (version.commit_id(), time, finalized.as_deref_mut()) {
                    times.insert(id.as_str().to_owned(), time);
                }
                identities.insert(key.to_owned(), versions.len());
                versions.push(version);
                Ok(())
            };
            let initial = self
                .walk_vector_history(entry, |log, time| {
                    retain(candidate_version(log)?, time.filter(|_| log.status == CommitLogStatus::Committed))
                })
                .await?;
            retain(initial, None)?;
            // Only the returned roots survive this walk. A reused deletion proof
            // and an empty discovery page both skip candidate collection.
            let candidate_budget = (!reuse_evidence && !page.is_empty()).then_some(remaining + retired_bytes);
            Ok((versions, candidate_budget))
        })
    }
}

impl VectorRetirementAuthorizationV1 {
    pub(super) fn has_deleted_evidence_for(&self, snapshot: &VectorMaintenanceResourceSnapshot) -> bool {
        snapshot.state == VectorMaintenanceResourceState::Deleted
            && self.delete_intent_ref.is_some()
            && snapshot.head.as_ref() == Some(&self.base_head)
    }
}

// Include both metadata references and the keys retained by the GC indexes.
fn charge_version(
    remaining: &mut usize,
    key: &str,
    etag: Option<&str>,
    commit_id: Option<&str>,
    payload_bytes: usize,
) -> TableCatalogStoreResult<()> {
    let bytes = std::mem::size_of::<CatalogCommittedVersion>()
        .saturating_add(payload_bytes)
        .saturating_add(3 * key.len() + 2 * etag.map_or(0, str::len))
        .saturating_add(2 * commit_id.map_or(0, str::len));
    *remaining = remaining
        .checked_sub(bytes)
        .ok_or_else(|| TableCatalogStoreError::Unavailable("CapacityExceeded: live Vector versions".into()))?;
    Ok(())
}

pub(super) fn charge_candidate(remaining: &mut usize, log: &CommitLogEntry) -> TableCatalogStoreResult<()> {
    let binding = log
        .vector_commit_binding
        .as_ref()
        .ok_or_else(|| maintenance_error("Vector receipt has no binding"))?;
    // Receipt validation already checked canonical base64. Avoid allocating a
    // second descriptor payload during the GC budget check.
    let payload_bytes = base64_simd::STANDARD
        .decoded_length(binding.descriptor.payload_base64.as_bytes())
        .map_err(|_| maintenance_error("invalid Vector descriptor payload"))?;
    charge_version(
        remaining,
        &binding.candidate_metadata.object_key,
        binding.candidate_metadata.etag.as_deref(),
        Some(&log.commit_id),
        payload_bytes,
    )
}

pub(super) fn candidate_version(log: &CommitLogEntry) -> TableCatalogStoreResult<CatalogCommittedVersion> {
    let binding = log
        .vector_commit_binding
        .as_ref()
        .ok_or_else(|| maintenance_error("Vector receipt has no binding"))?;
    CatalogCommittedVersion::new(
        CatalogMetadataRef::try_from(&binding.candidate_metadata)?,
        CatalogFormatDescriptor::try_from(&binding.descriptor)?,
        Some(CatalogCommitId::try_new(log.commit_id.clone())?),
    )
}

// Even JSON-escaped 4 KiB keys and 4 KiB ETags fit in a single capped
// maintenance object at this page size. A page can never contain more pages.
const REFERENCES_PER_PAGE: usize = 256;
const MAX_RETIREMENT_EVIDENCE_BYTES: u64 = 64 * 1024 * 1024;

fn charge_evidence_page(remaining: &mut u64, length: u64) -> TableCatalogStoreResult<()> {
    if length > VECTOR_MAINTENANCE_RECORD_MAX_BYTES as u64 || length > *remaining {
        return Err(TableCatalogStoreError::Unavailable("CapacityExceeded: live retirement evidence".into()));
    }
    *remaining -= length;
    Ok(())
}

impl VectorRetirementEvidenceV1 {
    // A leaf can be left behind before its root exists. Keep new leaves separate
    // from standalone evidence, which always needs a published authorization.
    pub(super) const PAGE_DIR: &'static str = "evidence-pages";

    pub(super) fn is_page(&self) -> bool {
        self.pages.is_empty() && (1..=REFERENCES_PER_PAGE).contains(&self.reference_count())
    }

    pub(super) fn valid_object_path(prefix: &str, key: &str, sha: &str) -> bool {
        key == format!("{prefix}{}/{sha}.json", Self::PAGE_DIR) || key == format!("{prefix}evidence/{sha}.json")
    }

    async fn encode_pages(&mut self, guard: &VectorCatalogOperationGuard) -> TableCatalogStoreResult<Vec<Box<[u8]>>> {
        // Consume the input as we encode it. Check the exact wire size, including
        // repeated headers and JSON escaping, before writing any immutable object.
        let mut budget = MAX_RETIREMENT_EVIDENCE_BYTES;
        let mut pages = Vec::new();
        let mut history = std::mem::take(&mut self.history_refs).into_iter();
        let mut protected = std::mem::take(&mut self.protected_refs).into_iter();
        let mut unresolved = std::mem::take(&mut self.unresolved_refs).into_iter();
        let mut page = self.clone();
        while history.len() + protected.len() + unresolved.len() > 0 {
            guard.check_held()?;
            page.history_refs = history.by_ref().take(REFERENCES_PER_PAGE).collect();
            let remaining = REFERENCES_PER_PAGE - page.history_refs.len();
            page.protected_refs = protected.by_ref().take(remaining).collect();
            page.unresolved_refs = unresolved.by_ref().take(remaining - page.protected_refs.len()).collect();
            let bytes = encode_vector_maintenance_record(&page)?;
            charge_evidence_page(&mut budget, bytes.len() as u64)?;
            pages.push(bytes.into_boxed_slice());
            tokio::task::yield_now().await;
        }
        Ok(pages)
    }

    pub(super) fn validate_pages(&self, prefix: &str) -> TableCatalogStoreResult<()> {
        let mut remaining = MAX_RETIREMENT_EVIDENCE_BYTES;
        for page in &self.pages {
            if !Self::valid_object_path(prefix, &page.object_key, &page.content_sha256) {
                return Err(maintenance_error("invalid retirement evidence page path"));
            }
            charge_evidence_page(&mut remaining, page.content_length)?;
        }
        Ok(())
    }

    pub(super) fn add_page(&mut self, bytes: &[u8]) -> TableCatalogStoreResult<()> {
        let page = decode_vector_maintenance_record::<Self>(bytes)?;
        if !page.is_page()
            || self.resource != page.resource
            || self.base_head != page.base_head
            || self.delete_intent_ref != page.delete_intent_ref
            || self.retention != page.retention
        {
            return Err(maintenance_error("retirement evidence page binding changed"));
        }
        self.history_refs.extend(page.history_refs);
        self.protected_refs.extend(page.protected_refs);
        self.unresolved_refs.extend(page.unresolved_refs);
        Ok(())
    }
}

impl<B: TableCatalogObjectBackend> ObjectTableCatalogStore<B> {
    async fn write_retirement_evidence_object(
        &self,
        guard: &VectorCatalogOperationGuard,
        prefix: &str,
        bytes: Vec<u8>,
    ) -> TableCatalogStoreResult<CatalogMetadataRef> {
        guard.check_held()?;
        let sha = CatalogContentSha256::digest(&bytes).to_hex();
        self.maintenance_write_immutable(guard.resource_identity(), format!("{prefix}/{sha}.json"), bytes, &guard.inner.fence)
            .await
    }

    pub(super) fn persist_retirement_evidence<'a>(
        &'a self,
        guard: &'a VectorCatalogOperationGuard,
        mut evidence: VectorRetirementEvidenceV1,
    ) -> BoxFuture<'a, TableCatalogStoreResult<CatalogMetadataRef>> {
        Box::pin(async move {
            let prefix = self.paths.vector_maintenance_prefix(guard.resource_identity())?;
            if evidence.reference_count() > REFERENCES_PER_PAGE {
                let pages = evidence.encode_pages(guard).await?;
                // A retry reuses any identical pages left by interrupted I/O. Never
                // roll them back here, as another root can reference the same pages.
                let page_prefix = format!("{prefix}{}", VectorRetirementEvidenceV1::PAGE_DIR);
                for bytes in pages {
                    let saved = self
                        .write_retirement_evidence_object(guard, &page_prefix, bytes.into_vec())
                        .await?;
                    evidence.pages.push((&saved).into());
                }
            }
            evidence.validate_pages(&prefix)?;
            self.write_retirement_evidence_object(
                guard,
                &format!("{prefix}evidence"),
                encode_vector_maintenance_record(&evidence)?,
            )
            .await
        })
    }

    pub(super) fn load_retirement_evidence<'a>(
        &'a self,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, TableCatalogStoreResult<VectorRetirementEvidenceV1>> {
        Box::pin(async move {
            let mut evidence = decode_vector_maintenance_record::<VectorRetirementEvidenceV1>(bytes)?;
            let prefix = self.paths.vector_maintenance_prefix(&evidence.resource.identity()?)?;
            evidence.validate_pages(&prefix)?;
            for reference in std::mem::take(&mut evidence.pages) {
                let object = self.maintenance_read_ref(&CatalogMetadataRef::try_from(&reference)?).await?;
                evidence.add_page(&object.data)?;
            }
            evidence.validate_logical()?;
            Ok(evidence)
        })
    }
}
