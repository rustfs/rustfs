// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use crate::store::TableCommitLockPublication;
use crate::store::object::{ensure_table_maintenance_publication_held, table_maintenance_mutation_fence};
use crate::*;
use futures::{StreamExt, stream};

const LOG_COMPONENT_TABLE_CATALOG: &str = "table_catalog";
const LOG_SUBSYSTEM_MAINTENANCE: &str = "maintenance";
const EVENT_TABLE_METADATA_DELETE: &str = "table_metadata_delete";
const BACKLOG_INLINE_AUTH_LIMIT: usize = 64;

/// Caller authorization for cleanup. Implementations keep denials local to this operation.
#[async_trait::async_trait]
pub trait PostCommitMetadataCleanupAuthorizer: Send + Sync {
    /// Indicates that this instance can act under maintenance or delegated authority.
    fn is_preauthorized(&self) -> bool {
        false
    }

    async fn authorize_candidate_read(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<()>;
    async fn authorize_candidate_delete(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<()>;
}

/// Authorization for maintenance work already authorized by its caller.
pub struct PreauthorizedMetadataCleanupAuthorizer;

#[async_trait::async_trait]
impl PostCommitMetadataCleanupAuthorizer for PreauthorizedMetadataCleanupAuthorizer {
    fn is_preauthorized(&self) -> bool {
        true
    }

    async fn authorize_candidate_read(&self, _bucket: &str, _object: &str) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn authorize_candidate_delete(&self, _bucket: &str, _object: &str) -> TableCatalogStoreResult<()> {
        Ok(())
    }
}

/// Limits one cleanup batch. Maintenance can admit one oversized object to make progress.
#[derive(Debug, Clone, Copy)]
pub struct PostCommitMetadataCleanupBudget {
    pub batch_size: usize,
    pub max_inline_candidates: usize,
    pub max_read_bytes: usize,
    pub concurrency: usize,
}

impl PostCommitMetadataCleanupBudget {
    pub const INLINE: Self = Self {
        batch_size: 16,
        max_inline_candidates: 16,
        max_read_bytes: 4 * 1024 * 1024,
        concurrency: 4,
    };
    pub const MAINTENANCE: Self = Self {
        batch_size: 64,
        max_inline_candidates: 16,
        max_read_bytes: 16 * 1024 * 1024,
        concurrency: 4,
    };

    fn validate(self) -> TableCatalogStoreResult<NonZeroUsize> {
        NonZeroUsize::new(self.batch_size)
            .filter(|_| self.concurrency > 0 && self.max_read_bytes > 0)
            .ok_or_else(|| TableCatalogStoreError::Invalid("metadata cleanup budget must be positive".into()))
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct PostCommitMetadataCleanupOutcome {
    pub inspected: usize,
    pub deleted: usize,
    pub read_bytes: usize,
    pub remaining: bool,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct TableMetadataCleanupBacklogDrainResult {
    pub inspected: usize,
    pub deleted: usize,
    pub read_bytes: usize,
    pub remaining: bool,
}

struct CleanupCandidates {
    objects: Vec<String>,
    authorized: Vec<bool>,
}

impl CleanupCandidates {
    async fn authorize(bucket: &str, objects: Vec<String>, authorizer: &(dyn PostCommitMetadataCleanupAuthorizer + '_)) -> Self {
        let mut authorized = Vec::with_capacity(objects.len());
        for object in &objects {
            authorized.push(authorize_candidate(bucket, object, authorizer).await);
        }
        Self { objects, authorized }
    }
}

async fn authorize_candidate(bucket: &str, object: &str, authorizer: &(dyn PostCommitMetadataCleanupAuthorizer + '_)) -> bool {
    let result = async {
        authorizer.authorize_candidate_delete(bucket, object).await?;
        authorizer.authorize_candidate_read(bucket, object).await
    }
    .await;
    if result.is_err() {
        warn_metadata_cleanup(bucket, Some(object), "authorization_denied");
    }
    result.is_ok()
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

fn retry_backoff_seconds(attempts: u16) -> i64 {
    let shift = u32::from(attempts.saturating_sub(1)).min(16);
    BACKLOG_RETRY_INITIAL_BACKOFF_SECONDS
        .saturating_mul(1_i64 << shift)
        .min(BACKLOG_RETRY_MAX_BACKOFF_SECONDS)
}

fn enqueue_deferred_retries(
    deferred_retries: &mut Vec<TableMetadataCleanupRetry>,
    retryable: Vec<String>,
    now_unix: i64,
) -> (bool, Vec<String>) {
    let mut added = false;
    let mut overflow = Vec::new();
    for key in retryable {
        if deferred_retries.iter().any(|entry| entry.key == key) {
            continue;
        }
        if deferred_retries.len() >= BACKLOG_MAX_EXPLICIT_CANDIDATES {
            overflow.push(key);
            continue;
        }
        deferred_retries.push(TableMetadataCleanupRetry {
            key,
            attempts: 1,
            next_retry_after_unix_seconds: now_unix.saturating_add(retry_backoff_seconds(1)),
        });
        added = true;
    }
    (added, overflow)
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

#[derive(Default)]
struct CleanupProgress {
    processed: usize,
    inspected: usize,
    deleted: usize,
    read_bytes: usize,
    retryable: Vec<String>,
}

enum CandidateStat {
    Skip,
    Ready(TableCatalogObjectMetadata),
    Retryable,
}

enum DeleteOutcome {
    Deleted,
    Skipped,
    Retryable(String),
}

impl<B: TableCatalogObjectBackend> MetadataCleanupBatch<'_, B> {
    async fn apply(
        &self,
        candidates: &CleanupCandidates,
        budget: PostCommitMetadataCleanupBudget,
        defer_oversized_single: bool,
    ) -> TableCatalogStoreResult<CleanupProgress> {
        let mut progress = CleanupProgress::default();
        let mut deletable: Vec<(String, String)> = Vec::new();
        let bucket = self.entry.table_bucket.as_str();
        let mut admitted_bytes = 0;
        let mut deferred = false;
        for (objects, authorized) in candidates
            .objects
            .chunks(budget.concurrency)
            .zip(candidates.authorized.chunks(budget.concurrency))
        {
            let mut chunk = Vec::with_capacity(objects.len());
            for (object, allowed) in objects.iter().zip(authorized) {
                chunk.push((object.clone(), *allowed));
            }
            let stats = stream::iter(chunk.into_iter().map(|(object, allowed)| async move {
                if !allowed
                    || self.direct_retained.contains(&object)
                    || !is_valid_table_metadata_location_for_entry(self.entry, &object)
                {
                    return Ok((object, CandidateStat::Skip));
                }
                ensure_table_maintenance_publication_held(Some(self.publication), self.entry, "before metadata stat")?;
                self.fence.ensure_held()?;
                let stat = match self.backend.object_metadata(bucket, &object).await {
                    Ok(Some(meta)) => CandidateStat::Ready(meta),
                    Ok(None) | Err(TableCatalogStoreError::NotFound(_) | TableCatalogStoreError::Invalid(_)) => {
                        CandidateStat::Skip
                    }
                    Err(_) => {
                        warn_metadata_cleanup(bucket, Some(&object), "stat_failed");
                        CandidateStat::Retryable
                    }
                };
                self.fence.ensure_held()?;
                Ok::<_, TableCatalogStoreError>((object, stat))
            }))
            .buffered(budget.concurrency)
            .collect::<Vec<_>>()
            .await;
            let mut wave: Vec<(String, usize, String)> = Vec::with_capacity(objects.len());
            for stat in stats {
                let (object, stat) = stat?;
                let meta = match stat {
                    CandidateStat::Ready(meta) => meta,
                    CandidateStat::Skip => {
                        progress.processed += 1;
                        continue;
                    }
                    CandidateStat::Retryable => {
                        progress.processed += 1;
                        progress.retryable.push(object);
                        continue;
                    }
                };
                let Some((size, etag)) = usize::try_from(meta.size)
                    .ok()
                    .filter(|size| *size <= TABLE_METADATA_JSON_MAX_SIZE)
                    .and_then(|size| Some((size, meta.etag?)))
                else {
                    progress.processed += 1;
                    continue;
                };
                if size > budget.max_read_bytes.saturating_sub(admitted_bytes) {
                    deferred = true;
                    if wave.is_empty() && progress.inspected == 0 && !defer_oversized_single {
                        wave.push((object, size, etag));
                        progress.processed += 1;
                    }
                    break;
                }
                wave.push((object, size, etag));
                admitted_bytes += size;
                progress.processed += 1;
            }
            let read = stream::iter(wave.into_iter().map(|(object, size, etag)| async move {
                ensure_table_maintenance_publication_held(Some(self.publication), self.entry, "before metadata read")?;
                self.fence.ensure_held()?;
                let result = self.backend.read_object_limited(bucket, &object, size).await;
                self.fence.ensure_held()?;
                Ok::<_, TableCatalogStoreError>((object, etag, result))
            }))
            .buffered(budget.concurrency)
            .collect::<Vec<_>>()
            .await;
            progress.inspected += read.len();
            for result in read {
                let (object, stat_etag, result) = result?;
                let candidate = match result {
                    Ok(Some(candidate)) => candidate,
                    Ok(None) | Err(TableCatalogStoreError::NotFound(_) | TableCatalogStoreError::Invalid(_)) => continue,
                    Err(_) => {
                        warn_metadata_cleanup(bucket, Some(&object), "read_failed");
                        progress.retryable.push(object);
                        continue;
                    }
                };
                progress.read_bytes += candidate.data.len();
                let Some(etag) = candidate.etag.filter(|etag| *etag == stat_etag) else {
                    continue;
                };
                let location = object.clone();
                let metadata = tokio::task::spawn_blocking(move || decode_table_metadata_json(&location, &candidate.data))
                    .await
                    .map_err(|err| TableCatalogStoreError::Internal(format!("metadata cleanup parser task failed: {err}")))?;
                let Ok(metadata) = metadata else {
                    continue;
                };
                if metadata_candidate_is_eligible_for_delete(
                    self.entry,
                    &object,
                    &metadata,
                    &self.direct_retained,
                    &self.protected_snapshot_ids,
                ) {
                    deletable.push((object, etag));
                }
            }
            if deferred {
                break;
            }
        }

        let results = stream::iter(deletable.into_iter().map(|(object, etag)| async move {
            ensure_table_maintenance_publication_held(Some(self.publication), self.entry, "before metadata deletion")?;
            let deleted = self
                .backend
                .delete_object_if_match_fenced(bucket, &object, &etag, &self.fence)
                .await;
            ensure_table_maintenance_publication_held(Some(self.publication), self.entry, "after metadata deletion")?;
            self.fence.ensure_held()?;
            Ok::<_, TableCatalogStoreError>(match deleted {
                Ok(()) => DeleteOutcome::Deleted,
                Err(
                    TableCatalogStoreError::NotFound(_)
                    | TableCatalogStoreError::Conflict(_)
                    | TableCatalogStoreError::Invalid(_),
                ) => DeleteOutcome::Skipped,
                Err(_) => {
                    warn_metadata_cleanup(bucket, Some(&object), "delete_failed");
                    DeleteOutcome::Retryable(object)
                }
            })
        }))
        .buffered(budget.concurrency)
        .collect::<Vec<_>>()
        .await;
        for result in results {
            match result? {
                DeleteOutcome::Deleted => progress.deleted += 1,
                DeleteOutcome::Skipped => {}
                DeleteOutcome::Retryable(object) => progress.retryable.push(object),
            }
        }
        Ok(progress)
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

async fn read_backlog<B: TableCatalogObjectBackend>(
    store: &ObjectTableCatalogStore<B>,
    bucket: &str,
    path: &str,
) -> TableCatalogStoreResult<Option<(TableMetadataCleanupBacklog, Option<String>)>> {
    let Some(object) = store
        .backend
        .read_object_limited(store.catalog_bucket(), path, TABLE_CATALOG_BACKUP_MAX_MAINTENANCE_OBJECT_SIZE)
        .await?
    else {
        return Ok(None);
    };
    let backlog = serde_json::from_slice(&object.data)
        .map_err(|err| TableCatalogStoreError::Invalid(format!("invalid metadata cleanup backlog: {err}")))?;
    store.paths.validate_metadata_cleanup_backlog(bucket, path, &backlog)?;
    Ok(Some((backlog, object.etag)))
}

async fn put_backlog<B: TableCatalogObjectBackend>(
    store: &ObjectTableCatalogStore<B>,
    path: &str,
    backlog: &TableMetadataCleanupBacklog,
    precondition: TableCatalogPutPrecondition,
    fence: &TableCatalogObjectMutationFence,
) -> TableCatalogStoreResult<()> {
    store
        .paths
        .validate_metadata_cleanup_backlog(&backlog.table_bucket, path, backlog)?;
    let data = serde_json::to_vec(backlog)
        .map_err(|err| TableCatalogStoreError::Internal(format!("failed to serialize metadata cleanup backlog: {err}")))?;
    store
        .backend
        .put_object_fenced(store.catalog_bucket(), path, data, precondition, fence)
        .await
}

async fn read_backlog_page<B: TableCatalogObjectBackend>(
    store: &ObjectTableCatalogStore<B>,
    owner: &TableMetadataCleanupBacklog,
    path: &str,
) -> TableCatalogStoreResult<Option<(TableMetadataCleanupBacklogPage, String)>> {
    let Some(object) = store
        .backend
        .read_object_limited(store.catalog_bucket(), path, TABLE_CATALOG_BACKUP_MAX_MAINTENANCE_OBJECT_SIZE)
        .await?
    else {
        return Ok(None);
    };
    let page: TableMetadataCleanupBacklogPage = serde_json::from_slice(&object.data)
        .map_err(|err| TableCatalogStoreError::Invalid(format!("invalid metadata cleanup backlog page: {err}")))?;
    store
        .paths
        .validate_metadata_cleanup_backlog_page(&owner.table_bucket, path, &page)?;
    if page.table_uuid != owner.table_uuid {
        return Err(TableCatalogStoreError::Conflict("metadata cleanup backlog page identity changed".into()));
    }
    Ok(Some((page, backlog_etag(object.etag)?)))
}

async fn put_backlog_page<B: TableCatalogObjectBackend>(
    store: &ObjectTableCatalogStore<B>,
    path: &str,
    page: &TableMetadataCleanupBacklogPage,
    precondition: TableCatalogPutPrecondition,
    fence: &TableCatalogObjectMutationFence,
) -> TableCatalogStoreResult<()> {
    store
        .paths
        .validate_metadata_cleanup_backlog_page(&page.table_bucket, path, page)?;
    let data = serde_json::to_vec(page)
        .map_err(|err| TableCatalogStoreError::Internal(format!("failed to serialize metadata cleanup backlog page: {err}")))?;
    store
        .backend
        .put_object_fenced(store.catalog_bucket(), path, data, precondition, fence)
        .await
}

fn backlog_etag(etag: Option<String>) -> TableCatalogStoreResult<String> {
    etag.ok_or_else(|| TableCatalogStoreError::Conflict("metadata cleanup backlog has no ETag".into()))
}

/// Cleans up one inline batch and durably hands off remaining candidates under the same fence.
pub(crate) async fn cleanup_dropped_metadata<'a, B: TableCatalogObjectBackend>(
    store: &'a ObjectTableCatalogStore<B>,
    expected: &'a TableEntry,
    dropped: Vec<String>,
    authorizer: &'a (dyn PostCommitMetadataCleanupAuthorizer + 'a),
) -> TableCatalogStoreResult<PostCommitMetadataCleanupOutcome> {
    if dropped.is_empty() {
        return Ok(PostCommitMetadataCleanupOutcome::default());
    }
    let bucket = &expected.table_bucket;
    let namespace = parse_namespace_for_store(&expected.namespace)?;
    let table = parse_table_for_store(&expected.table)?;
    let budget = PostCommitMetadataCleanupBudget::INLINE;
    let inline_count = dropped.len().min(budget.max_inline_candidates).min(budget.batch_size);
    let mut inline = dropped;
    let mut later = inline.split_off(inline_count);
    let candidates = CleanupCandidates::authorize(bucket, inline, authorizer).await;
    if !candidates.authorized.contains(&true) {
        return Ok(PostCommitMetadataCleanupOutcome::default());
    }
    let mut authorization = TableMetadataCleanupAuthorization::Authorized;
    let preauthorized = authorizer.is_preauthorized();
    if !preauthorized && later.len() <= BACKLOG_INLINE_AUTH_LIMIT {
        let mut allowed = Vec::with_capacity(later.len());
        for object in later {
            if authorize_candidate(bucket, &object, authorizer).await {
                allowed.push(object);
            }
        }
        later = allowed;
    } else if !preauthorized && let Some(first) = later.first() {
        if authorize_candidate(bucket, first, authorizer).await {
            authorization = TableMetadataCleanupAuthorization::RequiresMaintenanceOrCallerAuth;
        } else {
            later.clear();
        }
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
    let batch = locked_metadata_cleanup_batch(store, &publication, &live).await?;
    // Recompute retention from the live head on every batch, including after version changes.
    if !metadata_delete_after_commit_enabled(&batch.current_metadata) {
        return Ok(PostCommitMetadataCleanupOutcome::default());
    }
    let progress = batch.apply(&candidates, budget, true).await?;
    let mut outcome = PostCommitMetadataCleanupOutcome {
        inspected: progress.inspected,
        read_bytes: progress.read_bytes,
        deleted: progress.deleted,
        remaining: false,
    };
    let valid_pending = |object: &String| {
        !batch.direct_retained.contains(object)
            && is_valid_table_metadata_location_for_entry(&live, object)
            && CatalogObjectKey::try_new(object.clone()).is_ok()
    };
    let pending: Vec<_> = candidates
        .objects
        .into_iter()
        .zip(candidates.authorized)
        .skip(progress.processed)
        .filter(|(_, allowed)| *allowed)
        .map(|(object, _)| object)
        .chain(later)
        .filter(valid_pending)
        .collect();
    let inline_retryable: Vec<_> = progress.retryable.into_iter().filter(valid_pending).collect();
    if pending.is_empty() && inline_retryable.is_empty() {
        return Ok(outcome);
    }

    let path = store
        .paths
        .table_maintenance_metadata_cleanup_backlog_path(bucket, &namespace, &table, &live.table_id);
    let (mut backlog, precondition) = match read_backlog(store, bucket, &path).await? {
        Some((backlog, etag)) if backlog.matches_table(&live) => {
            (backlog, TableCatalogPutPrecondition::IfMatch(backlog_etag(etag)?))
        }
        Some(_) => return Err(TableCatalogStoreError::Conflict("metadata cleanup backlog identity changed".into())),
        None => (
            TableMetadataCleanupBacklog {
                version: TABLE_CATALOG_ENTRY_VERSION,
                table_bucket: bucket.clone(),
                namespace: live.namespace.clone(),
                table: live.table.clone(),
                table_id: live.table_id.clone(),
                table_uuid: live.table_uuid.clone(),
                authorization,
                pending_candidates: Vec::new(),
                pending_pages: Vec::new(),
                deferred_retries: Vec::new(),
            },
            TableCatalogPutPrecondition::IfAbsent,
        ),
    };
    if authorization == TableMetadataCleanupAuthorization::RequiresMaintenanceOrCallerAuth {
        backlog.authorization = authorization;
    }
    let (_, overflow) = enqueue_deferred_retries(
        &mut backlog.deferred_retries,
        inline_retryable,
        OffsetDateTime::now_utc().unix_timestamp(),
    );
    let mut seen: BTreeSet<_> = backlog.pending_candidates.iter().cloned().collect();
    let mut pending = pending
        .into_iter()
        .chain(overflow)
        .filter(|object| seen.insert(object.clone()));
    let free_slots = BACKLOG_MAX_EXPLICIT_CANDIDATES - backlog.pending_candidates.len();
    backlog.pending_candidates.extend(pending.by_ref().take(free_slots));
    let mut pending = pending.peekable();
    let mut pages = Vec::new();
    while pending.peek().is_some() {
        if backlog.pending_pages.len() + pages.len() == BACKLOG_MAX_PAGES {
            return Err(TableCatalogStoreError::Invalid("metadata cleanup backlog page limit exceeded".into()));
        }
        let mut page = TableMetadataCleanupBacklogPage {
            version: TABLE_CATALOG_ENTRY_VERSION,
            page_id: Uuid::new_v4().to_string(),
            table_bucket: backlog.table_bucket.clone(),
            namespace: backlog.namespace.clone(),
            table: backlog.table.clone(),
            table_id: backlog.table_id.clone(),
            table_uuid: backlog.table_uuid.clone(),
            candidates: Vec::new(),
        };
        let header_size = serde_json::to_vec(&page)
            .map_err(|err| TableCatalogStoreError::Internal(format!("failed to serialize metadata cleanup page header: {err}")))?
            .len();
        // Leave room for longer owner names after a rename and for JSON escaping in candidate keys.
        let max_key_bytes = TABLE_CATALOG_BACKUP_MAX_MAINTENANCE_OBJECT_SIZE
            .saturating_sub(header_size + 2 * (Namespace::MAX_LEN + IdentifierSegment::MAX_LEN));
        let mut key_bytes = 0;
        for _ in 0..BACKLOG_PAGE_MAX_CANDIDATES {
            let Some(key) = pending.peek() else { break };
            let encoded_bytes = key.len() + key.matches('"').count() + 3;
            if key_bytes + encoded_bytes > max_key_bytes {
                break;
            }
            key_bytes += encoded_bytes;
            page.candidates.extend(pending.next());
        }
        if page.candidates.is_empty() {
            return Err(TableCatalogStoreError::Invalid(
                "metadata cleanup candidate cannot fit in a backlog page".into(),
            ));
        }
        pages.push(page);
    }
    for page in pages {
        let page_path = store.paths.table_maintenance_metadata_cleanup_backlog_page_path(
            bucket,
            &namespace,
            &table,
            &live.table_id,
            &page.page_id,
        );
        put_backlog_page(store, &page_path, &page, TableCatalogPutPrecondition::IfAbsent, &batch.fence).await?;
        backlog.pending_pages.push(page.page_id);
    }
    put_backlog(store, &path, &backlog, precondition, &batch.fence).await?;
    outcome.remaining = true;
    Ok(outcome)
}

pub(crate) async fn get_backlog<'a, B: TableCatalogObjectBackend>(
    store: &'a ObjectTableCatalogStore<B>,
    bucket: &'a str,
    namespace: &'a str,
    table: &'a str,
) -> TableCatalogStoreResult<Option<TableMetadataCleanupBacklog>> {
    let namespace = parse_namespace_for_store(namespace)?;
    let table = parse_table_for_store(table)?;
    let Some((entry, _)) = store.read_table_with_etag(bucket, &namespace, &table).await? else {
        return Ok(None);
    };
    let path = store
        .paths
        .table_maintenance_metadata_cleanup_backlog_path(bucket, &namespace, &table, &entry.table_id);
    Ok(read_backlog(store, bucket, &path).await?.map(|(backlog, _)| backlog))
}

/// Drains one page. The peek determines which objects may be authorized before locking.
/// A concurrent change to the backlog invalidates the peek and leaves work for the next batch.
pub(crate) async fn drain_backlog<'a, B: TableCatalogObjectBackend>(
    store: &'a ObjectTableCatalogStore<B>,
    bucket: &'a str,
    namespace: &'a str,
    table: &'a str,
    budget: PostCommitMetadataCleanupBudget,
    authorizer: &'a (dyn PostCommitMetadataCleanupAuthorizer + 'a),
) -> TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult> {
    drain_backlog_at(store, bucket, namespace, table, budget, authorizer, OffsetDateTime::now_utc()).await
}

/// Drains fresh candidates while retry slots are available, otherwise drains due retries using the supplied clock.
pub(crate) async fn drain_backlog_at<'a, B: TableCatalogObjectBackend>(
    store: &'a ObjectTableCatalogStore<B>,
    bucket: &'a str,
    namespace: &'a str,
    table: &'a str,
    budget: PostCommitMetadataCleanupBudget,
    authorizer: &'a (dyn PostCommitMetadataCleanupAuthorizer + 'a),
    now: OffsetDateTime,
) -> TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult> {
    let now_unix = now.unix_timestamp();
    let limit = budget.validate()?;
    let namespace = parse_namespace_for_store(namespace)?;
    let table = parse_table_for_store(table)?;
    let Some((entry, _)) = store.read_table_with_etag(bucket, &namespace, &table).await? else {
        return Ok(TableMetadataCleanupBacklogDrainResult::default());
    };
    let path = store
        .paths
        .table_maintenance_metadata_cleanup_backlog_path(bucket, &namespace, &table, &entry.table_id);
    let Some((peek, peek_etag)) = read_backlog(store, bucket, &path).await? else {
        return Ok(TableMetadataCleanupBacklogDrainResult::default());
    };
    enum DrainTarget {
        PendingCandidates,
        PendingPage,
        DeferredRetries,
    }
    let free_retry_slots = BACKLOG_MAX_EXPLICIT_CANDIDATES.saturating_sub(peek.deferred_retries.len());
    let fresh_limit = limit.get().min(free_retry_slots);
    let (target, objects, peek_page) = if free_retry_slots > 0 && !peek.pending_candidates.is_empty() {
        (
            DrainTarget::PendingCandidates,
            peek.pending_candidates.iter().take(fresh_limit).cloned().collect(),
            None,
        )
    } else if free_retry_slots > 0
        && let Some(page_id) = peek.pending_pages.first()
    {
        let peek_page = if entry.state == TableCatalogEntryState::Active && peek.matches_table(&entry) {
            let page_path = store.paths.table_maintenance_metadata_cleanup_backlog_page_path(
                bucket,
                &namespace,
                &table,
                &entry.table_id,
                page_id,
            );
            let page = read_backlog_page(store, &peek, &page_path).await;
            Some((page_path, page))
        } else {
            None
        };
        let objects = match &peek_page {
            Some((_, Ok(Some((page, _))))) => page.candidates.iter().take(fresh_limit).cloned().collect(),
            _ => Vec::new(),
        };
        (DrainTarget::PendingPage, objects, peek_page)
    } else {
        let due_keys: Vec<_> = peek
            .deferred_retries
            .iter()
            .filter(|entry| entry.next_retry_after_unix_seconds <= now_unix)
            .take(limit.get())
            .map(|entry| entry.key.clone())
            .collect();
        if due_keys.is_empty()
            && !peek.deferred_retries.is_empty()
            && entry.state == TableCatalogEntryState::Active
            && peek.matches_table(&entry)
        {
            return Ok(TableMetadataCleanupBacklogDrainResult {
                remaining: true,
                ..Default::default()
            });
        }
        (DrainTarget::DeferredRetries, due_keys, None)
    };
    let candidates = if authorizer.is_preauthorized() {
        CleanupCandidates {
            authorized: vec![true; objects.len()],
            objects,
        }
    } else {
        CleanupCandidates::authorize(bucket, objects, authorizer).await
    };
    let changed = TableMetadataCleanupBacklogDrainResult {
        remaining: true,
        ..Default::default()
    };

    let publication = store.metadata_maintenance_publication(bucket).await?;
    let _completion = TableCommitPublicationCompletion::new(&publication);
    let live = lock_cleanup_table(store, &publication, bucket, &namespace, &table).await?;
    let Some((mut backlog, etag)) = read_backlog(store, bucket, &path).await? else {
        return Ok(TableMetadataCleanupBacklogDrainResult::default());
    };
    if etag != peek_etag || backlog != peek {
        return Ok(changed);
    }
    let mut etag = backlog_etag(etag)?;
    let fence = table_maintenance_mutation_fence(Some(&publication), &entry)?
        .ok_or_else(|| TableCatalogStoreError::Internal("metadata cleanup requires storage fencing".into()))?;
    let batch = match live.as_ref() {
        Some(live) if live.state == TableCatalogEntryState::Active && backlog.matches_table(live) => {
            Some(locked_metadata_cleanup_batch(store, &publication, live).await?)
        }
        _ => None,
    };
    let Some(batch) = batch.filter(|batch| metadata_delete_after_commit_enabled(&batch.current_metadata)) else {
        for page_id in backlog.pending_pages.iter().take(limit.get()) {
            let page_path = store.paths.table_maintenance_metadata_cleanup_backlog_page_path(
                bucket,
                &namespace,
                &table,
                &entry.table_id,
                page_id,
            );
            if let Some(meta) = store.backend.object_metadata(store.catalog_bucket(), &page_path).await? {
                delete_backlog_record(store, &page_path, &backlog_etag(meta.etag)?, &fence).await?;
            }
        }
        backlog.pending_candidates.clear();
        backlog.deferred_retries.clear();
        backlog.pending_pages.drain(..limit.get().min(backlog.pending_pages.len()));
        if backlog.pending_pages.is_empty() {
            delete_backlog_record(store, &path, &etag, &fence).await?;
            return Ok(TableMetadataCleanupBacklogDrainResult::default());
        }
        put_backlog(store, &path, &backlog, TableCatalogPutPrecondition::IfMatch(etag), &fence).await?;
        return Ok(changed);
    };
    if backlog.authorization == TableMetadataCleanupAuthorization::RequiresMaintenanceOrCallerAuth
        && authorizer.is_preauthorized()
    {
        let effective = store
            .get_effective_table_maintenance_config_for_entry_unlocked(bucket, &namespace, &table, batch.entry)
            .await?;
        if !effective.config.delete_enabled || effective.config.worker_paused {
            return Ok(changed);
        }
    }

    let mut page_batch = None;
    if let Some((page_path, peek_page)) = peek_page {
        let current = store.backend.object_metadata(store.catalog_bucket(), &page_path).await?;
        match (peek_page?, current) {
            (Some((page, page_etag)), Some(meta)) if meta.etag.as_deref() == Some(page_etag.as_str()) => {
                page_batch = Some((page_path, page, page_etag));
            }
            (None, None) => {
                // A previous drain can delete the page before updating the backlog index.
                backlog.pending_pages.remove(0);
                let remaining = !backlog.pending_pages.is_empty() || !backlog.deferred_retries.is_empty();
                if remaining {
                    put_backlog(store, &path, &backlog, TableCatalogPutPrecondition::IfMatch(etag), &batch.fence).await?;
                } else {
                    delete_backlog_record(store, &path, &etag, &batch.fence).await?;
                }
                return Ok(TableMetadataCleanupBacklogDrainResult {
                    remaining,
                    ..Default::default()
                });
            }
            _ => return Ok(changed),
        }
    }
    store.ensure_exclusive_metadata_cleanup_scope(batch.entry, true).await?;
    let progress = batch.apply(&candidates, budget, false).await?;
    match target {
        DrainTarget::PendingPage => {
            let Some((page_path, mut page, page_etag)) = page_batch else {
                return Ok(changed);
            };
            page.candidates.drain(..progress.processed);
            let (added_retries, overflow) = enqueue_deferred_retries(&mut backlog.deferred_retries, progress.retryable, now_unix);
            debug_assert!(overflow.is_empty());
            page.candidates.extend(overflow);
            // Persist the retry handoff before removing the corresponding page candidates.
            if added_retries {
                put_backlog(store, &path, &backlog, TableCatalogPutPrecondition::IfMatch(etag.clone()), &batch.fence).await?;
                if page.candidates.is_empty() {
                    etag = backlog_etag(
                        store
                            .backend
                            .object_metadata(store.catalog_bucket(), &path)
                            .await?
                            .and_then(|m| m.etag),
                    )?;
                }
            }
            if !page.candidates.is_empty() {
                put_backlog_page(store, &page_path, &page, TableCatalogPutPrecondition::IfMatch(page_etag), &batch.fence).await?;
                return Ok(TableMetadataCleanupBacklogDrainResult {
                    inspected: progress.inspected,
                    deleted: progress.deleted,
                    read_bytes: progress.read_bytes,
                    remaining: true,
                });
            }
            delete_backlog_record(store, &page_path, &page_etag, &batch.fence).await?;
            backlog.pending_pages.remove(0);
        }
        DrainTarget::PendingCandidates => {
            backlog.pending_candidates.drain(..progress.processed);
            let (_, overflow) = enqueue_deferred_retries(&mut backlog.deferred_retries, progress.retryable, now_unix);
            debug_assert!(overflow.is_empty());
            backlog.pending_candidates.extend(overflow);
        }
        DrainTarget::DeferredRetries => {
            let processed: BTreeSet<_> = candidates.objects.iter().take(progress.processed).collect();
            let retryable_set: BTreeSet<_> = progress.retryable.into_iter().collect();
            let mut rescheduled = Vec::new();
            backlog.deferred_retries.retain_mut(|entry| {
                if !processed.contains(&entry.key) {
                    return true;
                }
                if retryable_set.contains(&entry.key) {
                    if entry.attempts >= BACKLOG_MAX_RETRY_ATTEMPTS {
                        warn_metadata_cleanup(bucket, Some(&entry.key), "retry_exhausted");
                    } else {
                        entry.attempts += 1;
                        entry.next_retry_after_unix_seconds = now_unix.saturating_add(retry_backoff_seconds(entry.attempts));
                        rescheduled.push(entry.clone());
                    }
                }
                false
            });
            backlog.deferred_retries.extend(rescheduled);
        }
    }
    let remaining =
        !backlog.pending_candidates.is_empty() || !backlog.pending_pages.is_empty() || !backlog.deferred_retries.is_empty();
    if remaining {
        put_backlog(store, &path, &backlog, TableCatalogPutPrecondition::IfMatch(etag), &batch.fence).await?;
    } else {
        delete_backlog_record(store, &path, &etag, &batch.fence).await?;
    }
    Ok(TableMetadataCleanupBacklogDrainResult {
        inspected: progress.inspected,
        deleted: progress.deleted,
        read_bytes: progress.read_bytes,
        remaining,
    })
}

async fn delete_backlog_record<B: TableCatalogObjectBackend>(
    store: &ObjectTableCatalogStore<B>,
    path: &str,
    etag: &str,
    fence: &TableCatalogObjectMutationFence,
) -> TableCatalogStoreResult<()> {
    match store
        .backend
        .delete_object_if_match_fenced(store.catalog_bucket(), path, etag, fence)
        .await
    {
        Ok(()) | Err(TableCatalogStoreError::NotFound(_)) => Ok(()),
        Err(err) => Err(err),
    }
}
