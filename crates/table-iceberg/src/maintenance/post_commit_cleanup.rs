// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use crate::store::TableCommitLockPublication;
use crate::store::object::{ensure_table_maintenance_publication_held, table_maintenance_mutation_fence};
use crate::*;
use futures::{StreamExt, stream};

const LOG_COMPONENT_TABLE_CATALOG: &str = "table_catalog";
const LOG_SUBSYSTEM_MAINTENANCE: &str = "maintenance";
const EVENT_TABLE_METADATA_DELETE: &str = "table_metadata_delete";

/// Caller authorization for cleanup. Implementations keep denials local to this operation.
#[async_trait::async_trait]
pub trait PostCommitMetadataCleanupAuthorizer: Send + Sync {
    async fn authorize_candidate_read(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<()>;
    async fn authorize_candidate_delete(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<()>;
}

/// Authorization for maintenance work already authorized by its caller.
pub struct PreauthorizedMetadataCleanupAuthorizer;

#[async_trait::async_trait]
impl PostCommitMetadataCleanupAuthorizer for PreauthorizedMetadataCleanupAuthorizer {
    async fn authorize_candidate_read(&self, _bucket: &str, _object: &str) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn authorize_candidate_delete(&self, _bucket: &str, _object: &str) -> TableCatalogStoreResult<()> {
        Ok(())
    }
}

/// Limits the candidate count, total read bytes, and concurrency of inline cleanup.
#[derive(Debug, Clone, Copy)]
pub struct PostCommitMetadataCleanupBudget {
    pub batch_size: usize,
    pub max_read_bytes: usize,
    pub concurrency: usize,
}

impl PostCommitMetadataCleanupBudget {
    pub const INLINE: Self = Self {
        batch_size: 16,
        max_read_bytes: 4 * 1024 * 1024,
        concurrency: 4,
    };
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct PostCommitMetadataCleanupOutcome {
    pub inspected: usize,
    pub deleted: usize,
    pub read_bytes: usize,
    pub remaining: bool,
}

struct CleanupCandidates {
    objects: Vec<String>,
    denied: bool,
}

impl CleanupCandidates {
    async fn authorize(bucket: &str, objects: Vec<String>, authorizer: &dyn PostCommitMetadataCleanupAuthorizer) -> Self {
        let mut candidates = Self {
            objects: Vec::new(),
            denied: false,
        };
        for object in objects {
            if authorizer.authorize_candidate_delete(bucket, &object).await.is_ok()
                && authorizer.authorize_candidate_read(bucket, &object).await.is_ok()
            {
                candidates.objects.push(object);
            } else {
                warn_metadata_cleanup(bucket, Some(&object), "authorization_denied");
                candidates.denied = true;
            }
        }
        candidates
    }
}

pub(crate) fn warn_metadata_cleanup(bucket: &str, object: Option<&str>, result: &str) {
    tracing::warn!(
        event = EVENT_TABLE_METADATA_DELETE,
        component = LOG_COMPONENT_TABLE_CATALOG,
        subsystem = LOG_SUBSYSTEM_MAINTENANCE,
        result,
        warehouse = bucket,
        object = object.unwrap_or_default(),
        "Post-commit metadata cleanup"
    );
}

struct MetadataCleanupBatch<'a, B> {
    backend: &'a B,
    publication: &'a (dyn TableCommitPublication + Sync),
    entry: &'a TableEntry,
    current_metadata: serde_json::Value,
    direct_retained: BTreeSet<String>,
    protected_snapshot_ids: BTreeSet<i64>,
    fence: TableCatalogObjectMutationFence,
}

impl<B: TableCatalogObjectBackend> MetadataCleanupBatch<'_, B> {
    async fn apply(
        &self,
        candidates: &CleanupCandidates,
        budget: PostCommitMetadataCleanupBudget,
    ) -> TableCatalogStoreResult<PostCommitMetadataCleanupOutcome> {
        let mut outcome = PostCommitMetadataCleanupOutcome::default();
        let bucket = self.entry.table_bucket.as_str();
        let mut eligible = Vec::with_capacity(candidates.objects.len());
        for object in &candidates.objects {
            if !self.direct_retained.contains(object) && is_valid_table_metadata_location_for_entry(self.entry, object) {
                eligible.push(object.clone());
            }
        }
        let stats = stream::iter(eligible.into_iter().map(|object| async move {
            ensure_table_maintenance_publication_held(Some(self.publication), self.entry, "before metadata stat")?;
            self.fence.ensure_held()?;
            let stat = self.backend.object_metadata(bucket, &object).await;
            self.fence.ensure_held()?;
            Ok::<_, TableCatalogStoreError>((object, stat))
        }))
        .buffered(budget.concurrency)
        .collect::<Vec<_>>()
        .await;

        let mut admitted = Vec::new();
        let mut remaining_bytes = budget.max_read_bytes;
        for stat in stats {
            let (object, stat) = stat?;
            let meta = match stat {
                Ok(Some(meta)) => meta,
                Ok(None) | Err(TableCatalogStoreError::NotFound(_) | TableCatalogStoreError::Invalid(_)) => continue,
                Err(_) => {
                    warn_metadata_cleanup(bucket, Some(&object), "stat_failed");
                    outcome.remaining = true;
                    continue;
                }
            };
            let Some((size, etag)) = usize::try_from(meta.size)
                .ok()
                .filter(|size| *size <= TABLE_METADATA_JSON_MAX_SIZE)
                .and_then(|size| Some((size, meta.etag?)))
            else {
                continue;
            };
            if size > remaining_bytes {
                outcome.remaining = true;
                break;
            }
            remaining_bytes -= size;
            admitted.push((object, size, etag));
        }

        let results = stream::iter(admitted.into_iter().map(|(object, size, stat_etag)| async move {
            let mut result = PostCommitMetadataCleanupOutcome {
                inspected: 1,
                ..Default::default()
            };
            ensure_table_maintenance_publication_held(Some(self.publication), self.entry, "before metadata read")?;
            self.fence.ensure_held()?;
            let candidate = self.backend.read_object_limited(bucket, &object, size).await;
            self.fence.ensure_held()?;
            let candidate = match candidate {
                Ok(Some(candidate)) => candidate,
                Ok(None) | Err(TableCatalogStoreError::NotFound(_) | TableCatalogStoreError::Invalid(_)) => return Ok(result),
                Err(_) => {
                    warn_metadata_cleanup(bucket, Some(&object), "read_failed");
                    result.remaining = true;
                    return Ok(result);
                }
            };
            result.read_bytes = candidate.data.len();
            let Some(etag) = candidate.etag else { return Ok(result) };
            if etag != stat_etag {
                result.remaining = true;
                return Ok(result);
            }
            let location = object.clone();
            let metadata = tokio::task::spawn_blocking(move || decode_table_metadata_json(&location, &candidate.data))
                .await
                .map_err(|err| TableCatalogStoreError::Internal(format!("metadata cleanup parser task failed: {err}")))?;
            let Ok(metadata) = metadata else { return Ok(result) };
            if !metadata_candidate_is_eligible_for_delete(
                self.entry,
                &object,
                &metadata,
                &self.direct_retained,
                &self.protected_snapshot_ids,
            ) {
                return Ok(result);
            }
            ensure_table_maintenance_publication_held(Some(self.publication), self.entry, "before metadata deletion")?;
            let deleted = self
                .backend
                .delete_object_if_match_fenced(bucket, &object, &etag, &self.fence)
                .await;
            ensure_table_maintenance_publication_held(Some(self.publication), self.entry, "after metadata deletion")?;
            self.fence.ensure_held()?;
            match deleted {
                Ok(()) => result.deleted = 1,
                Err(
                    TableCatalogStoreError::NotFound(_)
                    | TableCatalogStoreError::Conflict(_)
                    | TableCatalogStoreError::Invalid(_),
                ) => {}
                Err(_) => {
                    warn_metadata_cleanup(bucket, Some(&object), "delete_failed");
                    result.remaining = true;
                }
            }
            Ok::<_, TableCatalogStoreError>(result)
        }))
        .buffered(budget.concurrency)
        .collect::<Vec<_>>()
        .await;
        for result in results {
            let result = result?;
            outcome.inspected += result.inspected;
            outcome.deleted += result.deleted;
            outcome.read_bytes += result.read_bytes;
            outcome.remaining |= result.remaining;
        }
        Ok(outcome)
    }
}

async fn lock_cleanup_table<B: TableCatalogObjectBackend>(
    store: &ObjectTableCatalogStore<B>,
    publication: &TableCommitLockPublication<'_, B>,
    bucket: &str,
    namespace: &Namespace,
    table: &IdentifierSegment,
) -> TableCatalogStoreResult<Option<TableEntry>> {
    // The maintenance publication owns the bucket permit before the catalog and table write locks.
    store.ensure_no_active_table_rename(bucket).await?;
    let table_path = store.paths.table_entry_path(bucket, namespace, table);
    let guard = store.backend.acquire_write_lock(store.catalog_bucket(), &table_path).await?;
    publication.attach_catalog_write_guard(guard)?;
    publication.prepare(bucket, &namespace.public_name(), table.as_str()).await?;
    Ok(store
        .read_table_with_etag_unlocked(bucket, namespace, table)
        .await?
        .map(|(entry, _)| entry))
}

async fn locked_metadata_cleanup_batch<'a, B: TableCatalogObjectBackend>(
    store: &'a ObjectTableCatalogStore<B>,
    publication: &'a (dyn TableCommitPublication + Sync),
    entry: &'a TableEntry,
) -> TableCatalogStoreResult<MetadataCleanupBatch<'a, B>> {
    let fence = table_maintenance_mutation_fence(Some(publication), entry)?
        .ok_or_else(|| TableCatalogStoreError::Internal("metadata cleanup requires storage fencing".into()))?;
    let current_object = table_catalog_object_key_from_location(&entry.table_bucket, &entry.metadata_location)
        .filter(|key| is_valid_table_metadata_location_for_entry(entry, key))
        .ok_or_else(|| TableCatalogStoreError::Conflict("metadata cleanup head is outside the metadata directory".into()))?;
    let current_metadata = read_table_metadata_value(&store.backend, &entry.table_bucket, &current_object)
        .await?
        .ok_or_else(|| TableCatalogStoreError::NotFound("metadata cleanup head is missing".into()))?;
    if table_metadata_uuid(&current_metadata)? != entry.table_uuid {
        return Err(TableCatalogStoreError::Conflict("metadata cleanup head belongs to another table".into()));
    }
    let direct_retained = table_metadata_direct_retained_locations(entry, &current_metadata);
    let protected_snapshot_ids = protected_ref_snapshot_ids(&current_metadata);
    Ok(MetadataCleanupBatch {
        backend: &store.backend,
        publication,
        entry,
        current_metadata,
        direct_retained,
        protected_snapshot_ids,
        fence,
    })
}

/// Attempts one inline batch. Periodic metadata maintenance can reclaim the remainder.
pub(crate) async fn cleanup_dropped_metadata<'a, B: TableCatalogObjectBackend>(
    store: &'a ObjectTableCatalogStore<B>,
    expected: &'a TableEntry,
    mut dropped: Vec<String>,
    authorizer: &'a (dyn PostCommitMetadataCleanupAuthorizer + 'a),
) -> TableCatalogStoreResult<PostCommitMetadataCleanupOutcome> {
    if dropped.is_empty() {
        return Ok(PostCommitMetadataCleanupOutcome::default());
    }
    let bucket = &expected.table_bucket;
    let namespace = parse_namespace_for_store(&expected.namespace)?;
    let table = parse_table_for_store(&expected.table)?;
    let budget = PostCommitMetadataCleanupBudget::INLINE;
    let overflowed = dropped.len() > budget.batch_size;
    dropped.truncate(budget.batch_size);
    let candidates = CleanupCandidates::authorize(bucket, dropped, authorizer).await;
    let deferred = overflowed || candidates.denied;
    if candidates.objects.is_empty() {
        return Ok(PostCommitMetadataCleanupOutcome {
            remaining: true,
            ..Default::default()
        });
    }

    let publication = store.metadata_maintenance_publication(bucket).await?;
    let _completion = TableCommitPublicationCompletion::new(&publication);
    let Some(live) = lock_cleanup_table(store, &publication, bucket, &namespace, &table).await? else {
        return Ok(PostCommitMetadataCleanupOutcome::default());
    };
    if live.state != TableCatalogEntryState::Active
        || live.table_id != expected.table_id
        || live.table_uuid != expected.table_uuid
    {
        return Ok(PostCommitMetadataCleanupOutcome::default());
    }
    store.ensure_exclusive_metadata_cleanup_scope(&live, true).await?;
    let mut batch = locked_metadata_cleanup_batch(store, &publication, &live).await?;
    // Recompute retention from the live head, including after version changes.
    if !metadata_delete_after_commit_enabled(&batch.current_metadata) {
        return Ok(PostCommitMetadataCleanupOutcome::default());
    }
    // Never scan unbounded commit history on the write path. Periodic maintenance
    // also checks legacy receipts immediately before deleting any candidate.
    let Some(replay_inputs) = store
        .legacy_commit_metadata_locations(&live, std::num::NonZeroUsize::new(128))
        .await?
    else {
        return Ok(PostCommitMetadataCleanupOutcome {
            remaining: true,
            ..Default::default()
        });
    };
    batch.direct_retained.extend(replay_inputs);
    let mut outcome = batch.apply(&candidates, budget).await?;
    outcome.remaining |= deferred;
    Ok(outcome)
}
