// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Fenced Iceberg table-commit publication and object observation backend.

use super::*;
#[cfg(test)]
use rustfs_s3_types::s3_error;

pub(crate) trait TableCommitRequestAuthorizer: Send {
    fn authorize_s3_actions<'a>(
        &'a mut self,
        bucket: &'a str,
        object: &'a str,
        actions: &'a [S3Action],
    ) -> BoxFuture<'a, S3Result<()>>;

    fn authorize_warehouse_location<'a>(&'a self, table_bucket: &'a str, location: &'a str) -> BoxFuture<'a, S3Result<()>>;

    fn authorize_view_warehouse_location<'a>(&'a self, table_bucket: &'a str, location: &'a str) -> BoxFuture<'a, S3Result<()>> {
        self.authorize_warehouse_location(table_bucket, location)
    }
}

pub(crate) trait TableCommitGraphPublication:
    IcebergGraphPublication + crate::table_catalog::PostCommitMetadataCleanupAuthorizer
{
    fn metadata_log_retention_fleet_confirmed(&self) -> bool {
        false
    }
}

#[derive(Clone)]
enum TableCommitObjectAuthorization {
    Request(Arc<tokio::sync::Mutex<Box<dyn TableCommitRequestAuthorizer>>>),
    Preauthorized,
    #[cfg(test)]
    Test {
        authorized_objects: Arc<tokio::sync::Mutex<Vec<(String, S3Action)>>>,
        denied_object: Option<String>,
    },
}

#[derive(Default, PartialEq, Eq)]
pub(crate) enum TableCommitPublicationPhase {
    #[default]
    Discovering,
    Preparing,
    Prepared,
    Complete,
}

// Legacy objects without a write-unique body identity retain SHA validation,
// with a total byte budget independent of the manifest graph's larger limit.
pub(crate) const TABLE_COMMIT_LEGACY_REVALIDATION_MAX_BYTES: usize = 2 * MAX_ADMIN_REQUEST_BODY_SIZE;

type TableCommitGuardLease = Arc<parking_lot::Mutex<crate::table_catalog::TableCatalogLockGuard>>;

#[derive(Default)]
pub(crate) struct TableCommitPublicationState {
    pub(crate) phase: TableCommitPublicationPhase,
    pub(crate) bucket_fence: Option<String>,
    pub(crate) table_fence: Option<(String, String, String)>,
    pub(crate) catalog_migration_read_permit: bool,
    pub(crate) observed_objects: BTreeMap<(String, String), Arc<IcebergGraphObjectObservation>>,
    pub(crate) legacy_revalidation_bytes: usize,
    pub(crate) guards: Vec<TableCommitGuardLease>,
    pub(crate) object_guards: BTreeMap<(String, String), TableCommitGuardLease>,
}

struct TableCommitReadLease {
    observation: Arc<IcebergGraphObjectObservation>,
    guards: Vec<TableCommitGuardLease>,
    object_guard: Option<TableCommitGuardLease>,
    table_fence: (String, String, String),
}

#[derive(Clone)]
pub(crate) struct TableCommitObjectBackend<B> {
    pub(crate) backend: B,
    authorization: TableCommitObjectAuthorization,
    authorization_error: Arc<tokio::sync::Mutex<Option<S3Error>>>,
    pub(crate) publication: Arc<parking_lot::Mutex<TableCommitPublicationState>>,
    pub(crate) publication_fence_fleet_confirmed: bool,
    pub(crate) metadata_log_retention_fleet_confirmed: bool,
    graph_observer: IcebergGraphObserverId,
    pub(crate) preparation: Arc<crate::table_catalog::TablePublicationPreparation>,
}

impl<B> TableCommitObjectBackend<B>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    fn new(
        backend: B,
        authorization: TableCommitObjectAuthorization,
        publication_fence_fleet_confirmed: bool,
        metadata_log_retention_fleet_confirmed: bool,
    ) -> Self {
        Self {
            backend,
            authorization,
            authorization_error: Arc::new(tokio::sync::Mutex::new(None)),
            publication: Arc::new(parking_lot::Mutex::new(TableCommitPublicationState::default())),
            publication_fence_fleet_confirmed,
            metadata_log_retention_fleet_confirmed,
            graph_observer: IcebergGraphObserverId::new(),
            preparation: Arc::new(crate::table_catalog::TablePublicationPreparation::default()),
        }
    }

    pub(crate) fn for_authorizer<A: TableCommitRequestAuthorizer + 'static>(backend: B, authorizer: A) -> Self {
        Self::new(
            backend,
            TableCommitObjectAuthorization::Request(Arc::new(tokio::sync::Mutex::new(Box::new(authorizer)))),
            rustfs_utils::get_env_bool(crate::table_catalog::ENV_TABLE_CATALOG_PUBLICATION_FENCE_FLEET_CONFIRMED, false),
            crate::table_catalog::table_catalog_metadata_log_retention_fleet_confirmed(),
        )
    }

    pub(crate) fn preauthorized(backend: B) -> Self {
        Self::new(
            backend,
            TableCommitObjectAuthorization::Preauthorized,
            rustfs_utils::get_env_bool(crate::table_catalog::ENV_TABLE_CATALOG_PUBLICATION_FENCE_FLEET_CONFIRMED, false),
            crate::table_catalog::table_catalog_metadata_log_retention_fleet_confirmed(),
        )
    }

    #[cfg(test)]
    pub(crate) fn trusted(backend: B) -> Self {
        Self::new(backend, TableCommitObjectAuthorization::Preauthorized, true, true)
    }

    #[cfg(test)]
    pub(crate) fn rolling_upgrade(backend: B) -> Self {
        Self::new(backend, TableCommitObjectAuthorization::Preauthorized, false, false)
    }

    #[cfg(test)]
    pub(crate) fn test(
        backend: B,
        authorized_objects: Arc<tokio::sync::Mutex<Vec<(String, S3Action)>>>,
        denied_object: Option<String>,
    ) -> Self {
        Self::new(
            backend,
            TableCommitObjectAuthorization::Test {
                authorized_objects,
                denied_object,
            },
            true,
            true,
        )
    }

    fn prepare_put_observation<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        data: &'a [u8],
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<IcebergGraphObjectObservation>> {
        Box::pin(async move { self.prepare_put_observation_with(bucket, object, data, true).await })
    }

    /// `begins_mutation` is false for a write that precedes the catalog
    /// transaction (see `put_object_before_publication`): it is still fenced
    /// and authorized, but it leaves the preparation deadline armed.
    fn prepare_put_observation_with<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        data: &'a [u8],
        begins_mutation: bool,
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<IcebergGraphObjectObservation>> {
        Box::pin(async move {
            let fence = {
                let publication = self.publication.lock();
                publication.bucket_fence.as_ref().map(|_| {
                    crate::table_catalog::TableCatalogObjectMutationFence::from_signals(
                        publication
                            .guards
                            .iter()
                            .chain(publication.object_guards.values())
                            .map(|guard| guard.lock().lock_lost_signal()),
                    )
                })
            };
            let authorize = self.authorize(bucket, object, S3Action::PutObjectAction);
            if fence.is_some() {
                self.preparation.read(self, authorize).await?;
            } else {
                authorize.await?;
            }
            self.ensure_observation_allowed(bucket, object)?;
            let observation = IcebergGraphObjectObservation::try_new(
                bucket.to_owned(),
                object.to_owned(),
                None,
                data.len(),
                IcebergGraphObjectIdentity::ContentSha256(CatalogContentSha256::digest(data)),
                Some(data.len()),
            )?;
            if let Some(fence) = fence {
                // An unfenced candidate write precedes the publication transaction. Only a PUT
                // under the bucket fence commits this preparation to finishing its durable tail.
                fence.ensure_held()?;
                if begins_mutation {
                    self.preparation.begin_mutation()?;
                } else {
                    self.preparation.check_deadline()?;
                }
            }
            Ok(observation)
        })
    }

    pub(crate) fn authorize<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        action: S3Action,
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<()>> {
        Box::pin(async move {
            let result = self.check_authorization(bucket, object, action).await;
            self.record_authorization_result(result).await
        })
    }

    async fn check_authorization(&self, bucket: &str, object: &str, action: S3Action) -> S3Result<()> {
        match &self.authorization {
            TableCommitObjectAuthorization::Request(req) => {
                let mut req = req.lock().await;
                req.authorize_s3_actions(bucket, object, &[action]).await
            }
            TableCommitObjectAuthorization::Preauthorized => Ok(()),
            #[cfg(test)]
            TableCommitObjectAuthorization::Test {
                authorized_objects,
                denied_object,
            } => {
                authorized_objects.lock().await.push((object.to_string(), action));
                if denied_object
                    .as_deref()
                    .is_some_and(|denied| denied == "*" || denied == object)
                {
                    Err(s3_error!(AccessDenied, "test object authorization denied"))
                } else {
                    Ok(())
                }
            }
        }
    }

    fn record_authorization_result(
        &self,
        result: S3Result<()>,
    ) -> BoxFuture<'_, crate::table_catalog::TableCatalogStoreResult<()>> {
        Box::pin(async move {
            if let Err(err) = result {
                let mut authorization_error = self.authorization_error.lock().await;
                if authorization_error.is_none() {
                    *authorization_error = Some(err);
                }
                return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                    "table commit object authorization failed".to_string(),
                ));
            }
            Ok(())
        })
    }

    fn ensure_observation_allowed(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let publication = self.publication.lock();
        match publication.phase {
            TableCommitPublicationPhase::Discovering | TableCommitPublicationPhase::Complete => Ok(()),
            TableCommitPublicationPhase::Preparing => Err(crate::table_catalog::TableCatalogStoreError::Internal(
                "table commit publication preparation is already in progress".to_string(),
            )),
            TableCommitPublicationPhase::Prepared => Err(crate::table_catalog::TableCatalogStoreError::Internal(format!(
                "table commit accessed an object after publication preparation: {bucket}/{object}"
            ))),
        }
    }

    fn record_observation(
        &self,
        bucket: &str,
        object: &str,
        observation: IcebergGraphObjectObservation,
        enforce_legacy_budget: bool,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let key = (bucket.to_owned(), object.to_owned());
        let mut publication = self.publication.lock();
        match publication.phase {
            TableCommitPublicationPhase::Complete => return Ok(()),
            TableCommitPublicationPhase::Discovering => {}
            _ => {
                return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                    "catalog object observation completed after publication preparation began".to_owned(),
                ));
            }
        }
        let previous = publication.observed_objects.get(&key);
        let merged = match previous {
            Some(previous) => previous.merge(&observation)?,
            None => observation,
        };
        let previous_bytes = previous.map_or(0, |item| {
            if item.body_revision().is_none() {
                item.content_size()
            } else {
                0
            }
        });
        let legacy_bytes = publication.legacy_revalidation_bytes - previous_bytes;
        let legacy_bytes = legacy_bytes.checked_add(if merged.body_revision().is_none() {
            merged.content_size()
        } else {
            0
        });
        let Some(legacy_bytes) =
            legacy_bytes.filter(|bytes| !enforce_legacy_budget || *bytes <= TABLE_COMMIT_LEGACY_REVALIDATION_MAX_BYTES)
        else {
            return Err(crate::table_catalog::TableCatalogStoreError::Unavailable(
                "legacy catalog objects exceed the publication validation budget; rewrite the referenced objects and retry"
                    .to_owned(),
            ));
        };
        publication.legacy_revalidation_bytes = legacy_bytes;
        publication.observed_objects.insert(key, Arc::new(merged));
        Ok(())
    }

    fn observed_content(
        bucket: &str,
        key: &str,
        object: Option<&crate::table_catalog::TableCatalogObject>,
        max_size: Option<usize>,
    ) -> crate::table_catalog::TableCatalogStoreResult<IcebergGraphObjectObservation> {
        let identity = match object {
            None => IcebergGraphObjectIdentity::Missing,
            Some(object) => IcebergGraphObjectIdentity::ContentSha256(CatalogContentSha256::digest(&object.data)),
        };
        IcebergGraphObjectObservation::try_new(
            bucket.to_owned(),
            key.to_owned(),
            object
                .and_then(|object| object.body_revision)
                .filter(|id| !id.is_nil())
                .map(CatalogBodyRevision::try_new)
                .transpose()?,
            object.map_or(0, |object| object.data.len()),
            identity,
            max_size,
        )
    }

    fn observed_metadata(
        bucket: &str,
        object: &str,
        metadata: Option<crate::table_catalog::TableCatalogObjectMetadata>,
    ) -> crate::table_catalog::TableCatalogStoreResult<IcebergGraphObjectObservation> {
        let identity = match metadata {
            None => IcebergGraphObjectIdentity::Missing,
            Some(metadata) if metadata.etag.is_some() || metadata.mod_time.is_some() => IcebergGraphObjectIdentity::Metadata {
                body_revision: metadata
                    .body_revision
                    .filter(|id| !id.is_nil())
                    .map(CatalogBodyRevision::try_new)
                    .transpose()?,
                etag: metadata.etag,
                mod_time: metadata.mod_time,
                size: metadata.size,
            },
            Some(_) => {
                return Err(crate::table_catalog::TableCatalogStoreError::Internal(format!(
                    "catalog object {bucket}/{object} does not expose a stable fingerprint"
                )));
            }
        };
        IcebergGraphObjectObservation::try_new(bucket.to_owned(), object.to_owned(), None, 0, identity, None)
    }

    fn begin_bucket_publication<'a>(
        &'a self,
        table_bucket: &'a str,
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<()>> {
        Box::pin(async move {
            self.preparation
                .read(self, self.begin_bucket_publication_inner(table_bucket))
                .await
        })
    }

    fn begin_bucket_publication_inner<'a>(
        &'a self,
        table_bucket: &'a str,
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<()>> {
        Box::pin(async move {
            {
                let mut publication = self.publication.lock();
                if publication.phase != TableCommitPublicationPhase::Discovering {
                    return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                        "table-bucket commit publication must begin before publication preparation".to_string(),
                    ));
                }
                if publication.bucket_fence.as_deref() == Some(table_bucket) {
                    return Ok(());
                }
                if publication.bucket_fence.is_some() {
                    return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                        "table commit publication cannot span table buckets".to_string(),
                    ));
                }
                publication.bucket_fence = Some(table_bucket.to_string());
            }
            let migration_guards = match self.backend.acquire_catalog_migration_read_guards(table_bucket).await {
                Ok(guards) => guards,
                Err(err) => {
                    self.publication.lock().bucket_fence = None;
                    return Err(err);
                }
            };
            let publication_lock = crate::table_catalog::default_table_bucket_publication_lock_path();
            let guard = match self.backend.acquire_write_lock(table_bucket, &publication_lock).await {
                Ok(guard) => guard,
                Err(err) => {
                    let mut publication = self.publication.lock();
                    publication.bucket_fence = None;
                    publication.catalog_migration_read_permit = false;
                    return Err(err);
                }
            };
            let mut publication = self.publication.lock();
            publication.catalog_migration_read_permit = !migration_guards.is_empty();
            publication.guards.extend(
                migration_guards
                    .into_iter()
                    .map(|guard| Arc::new(parking_lot::Mutex::new(guard))),
            );
            publication.guards.push(Arc::new(parking_lot::Mutex::new(guard)));
            Ok(())
        })
    }

    fn prepare_publication<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<()>> {
        Box::pin(async move {
            self.preparation
                .read(self, self.prepare_publication_inner(table_bucket, namespace, table))
                .await
        })
    }

    fn prepare_publication_inner<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<()>> {
        Box::pin(async move {
            let namespace = crate::table_catalog::Namespace::parse(namespace)
                .map_err(|err| crate::table_catalog::TableCatalogStoreError::Invalid(format!("invalid namespace: {err}")))?;
            let table = crate::table_catalog::IdentifierSegment::parse(table.to_string())
                .map_err(|err| crate::table_catalog::TableCatalogStoreError::Invalid(format!("invalid table: {err}")))?;
            let table_fence = (table_bucket.to_string(), namespace.public_name(), table.as_str().to_string());
            let publication_lock = crate::table_catalog::default_table_publication_lock_path(&namespace, &table);
            let expected = {
                let mut publication = self.publication.lock();
                if publication.legacy_revalidation_bytes > TABLE_COMMIT_LEGACY_REVALIDATION_MAX_BYTES {
                    return Err(crate::table_catalog::TableCatalogStoreError::Unavailable(
                        "legacy catalog objects exceed the publication validation budget; rewrite the referenced objects and retry"
                            .to_string(),
                    ));
                }
                match publication.phase {
                    TableCommitPublicationPhase::Prepared if publication.table_fence.as_ref() == Some(&table_fence) => {
                        return Ok(());
                    }
                    TableCommitPublicationPhase::Prepared => {
                        return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                            "table commit publication cannot span tables".to_string(),
                        ));
                    }
                    TableCommitPublicationPhase::Discovering => {
                        publication.phase = TableCommitPublicationPhase::Preparing;
                        publication.observed_objects.clone()
                    }
                    TableCommitPublicationPhase::Preparing => {
                        return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                            "table commit publication preparation is already in progress".to_string(),
                        ));
                    }
                    TableCommitPublicationPhase::Complete => {
                        return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                            "table commit publication has already completed".to_string(),
                        ));
                    }
                }
            };

            let prepared = async {
                // RUSTFS_COMPAT_TODO(table-publication-fence-v1): Retain exact live-file guards for old nodes. Remove after the minimum supported release uses table and bucket publication fences.
                let retain_legacy_object_guards = !self.publication_fence_fleet_confirmed;
                let mut guards = Vec::with_capacity(1);
                let mut object_guards = BTreeMap::new();
                guards.push(Arc::new(parking_lot::Mutex::new(
                    self.backend.acquire_write_lock(table_bucket, &publication_lock).await?,
                )));
                for ((bucket, object), expected_object) in &expected {
                    if retain_legacy_object_guards
                        || matches!(expected_object.identity(), IcebergGraphObjectIdentity::ContentSha256(_))
                    {
                        object_guards.insert(
                            (bucket.clone(), object.clone()),
                            Arc::new(parking_lot::Mutex::new(self.backend.acquire_read_lock(bucket, object).await?)),
                        );
                    }
                }
                for ((bucket, object), expected_object) in &expected {
                    if !matches!(expected_object.identity(), IcebergGraphObjectIdentity::ContentSha256(_)) {
                        continue;
                    }
                    if let Some(revision) = expected_object.body_revision() {
                        let actual = self.backend.object_metadata_unlocked(bucket, object).await?;
                        if actual.and_then(|metadata| metadata.body_revision) != Some(revision.as_uuid()) {
                            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                                "table commit object changed before catalog publication: {bucket}/{object}"
                            )));
                        }
                        continue;
                    }
                    let max_size = expected_object
                        .max_size()
                        .map_or(expected_object.content_size(), |limit| limit.min(expected_object.content_size()));
                    let actual_object = self.backend.read_object_unlocked_limited(bucket, object, max_size).await?;
                    let actual = Self::observed_content(bucket, object, actual_object.as_ref(), expected_object.max_size())?;
                    if actual.identity() != expected_object.identity() {
                        return Err(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                            "table commit object changed before catalog publication: {bucket}/{object}"
                        )));
                    }
                }
                stream::iter(expected.into_iter().filter_map(|((bucket, object), expected_object)| {
                    match expected_object.identity().clone() {
                        expected_identity @ (IcebergGraphObjectIdentity::Metadata { .. }
                        | IcebergGraphObjectIdentity::Missing) => Some((bucket, object, expected_identity)),
                        IcebergGraphObjectIdentity::ContentSha256(_) => None,
                    }
                }))
                .map(|(bucket, object, expected_identity)| async move {
                    let metadata = if retain_legacy_object_guards {
                        self.backend.object_metadata_unlocked(&bucket, &object).await?
                    } else {
                        self.backend.object_metadata(&bucket, &object).await?
                    };
                    let actual = Self::observed_metadata(&bucket, &object, metadata)?;
                    if actual.identity() != &expected_identity {
                        return Err(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                            "table commit object changed before catalog publication: {bucket}/{object}"
                        )));
                    }
                    Ok(())
                })
                .buffer_unordered(crate::table_catalog::TABLE_COMMIT_OBJECT_VALIDATION_CONCURRENCY)
                .try_for_each(|()| async { Ok::<(), crate::table_catalog::TableCatalogStoreError>(()) })
                .await?;
                Ok((guards, object_guards))
            }
            .await;

            let mut publication = self.publication.lock();
            match prepared {
                Ok((guards, object_guards)) if publication.phase == TableCommitPublicationPhase::Preparing => {
                    publication.guards.extend(guards);
                    publication.object_guards = object_guards;
                    publication.table_fence = Some(table_fence);
                    publication.phase = TableCommitPublicationPhase::Prepared;
                    Ok(())
                }
                Ok(_) => Err(crate::table_catalog::TableCatalogStoreError::Internal(
                    "table commit publication state changed during preparation".to_string(),
                )),
                Err(err) => {
                    if publication.phase == TableCommitPublicationPhase::Preparing {
                        publication.phase = TableCommitPublicationPhase::Discovering;
                    }
                    Err(err)
                }
            }
        })
    }

    fn check_prepared_state(
        publication: &TableCommitPublicationState,
    ) -> crate::table_catalog::TableCatalogStoreResult<&(String, String, String)> {
        let Some(table_fence) = publication.table_fence.as_ref().filter(|fence| {
            publication.phase == TableCommitPublicationPhase::Prepared
                && publication.bucket_fence.as_deref() == Some(fence.0.as_str())
        }) else {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                "catalog object reader requires the prepared bucket and table publication".to_owned(),
            ));
        };
        if publication
            .guards
            .iter()
            .chain(publication.object_guards.values())
            .any(|guard| guard.lock().is_lock_lost())
        {
            return Err(crate::table_catalog::TableCatalogStoreError::Unavailable(
                "catalog publication lock was lost".to_owned(),
            ));
        }
        Ok(table_fence)
    }

    fn prepared_read_lease(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<TableCommitReadLease> {
        let publication = self.publication.lock();
        let table_fence = Self::check_prepared_state(&publication)?;
        if table_fence.0 != bucket {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                "catalog reader bucket does not match publication".to_owned(),
            ));
        }
        let key = (bucket.to_owned(), object.to_owned());
        let observation = publication
            .observed_objects
            .get(&key)
            .ok_or_else(|| {
                crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                    "catalog reader object was not observed: {bucket}/{object}"
                ))
            })?
            .clone();
        Ok(TableCommitReadLease {
            observation,
            guards: publication.guards.clone(),
            object_guard: publication.object_guards.get(&key).cloned(),
            table_fence: table_fence.clone(),
        })
    }

    fn check_read_lease(&self, lease: &TableCommitReadLease) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let publication = self.publication.lock();
        let fence = Self::check_prepared_state(&publication)?;
        if fence != &lease.table_fence
            || lease
                .guards
                .iter()
                .chain(lease.object_guard.iter())
                .any(|guard| guard.lock().is_lock_lost())
        {
            return Err(crate::table_catalog::TableCatalogStoreError::Unavailable(
                "catalog reader publication guard changed".to_owned(),
            ));
        }
        let (bucket, object) = lease.observation.location();
        let frozen = publication
            .observed_objects
            .get(&(bucket.to_owned(), object.to_owned()))
            .ok_or_else(|| {
                crate::table_catalog::TableCatalogStoreError::Conflict(
                    "catalog reader observation is no longer available".to_owned(),
                )
            })?;
        frozen.validate_supports(&lease.observation)
    }

    fn validate_read_metadata(
        lease: &TableCommitReadLease,
        actual: Option<&crate::table_catalog::TableCatalogObjectMetadata>,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let expected = &lease.observation;
        let (bucket, object) = expected.location();
        let matches = match (expected.identity(), actual) {
            (IcebergGraphObjectIdentity::Missing, None) => true,
            (IcebergGraphObjectIdentity::Metadata { .. }, metadata) => {
                Self::observed_metadata(bucket, object, metadata.cloned())?.identity() == expected.identity()
            }
            (IcebergGraphObjectIdentity::ContentSha256(_), Some(metadata)) => {
                lease.object_guard.is_some()
                    && metadata.size
                        == u64::try_from(expected.content_size()).map_err(|_| {
                            crate::table_catalog::TableCatalogStoreError::Invalid(
                                "catalog object size cannot be represented".to_owned(),
                            )
                        })?
                    && expected
                        .body_revision()
                        .is_none_or(|revision| metadata.body_revision == Some(revision.as_uuid()))
            }
            _ => false,
        };
        if !matches {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                "catalog object changed after publication preparation: {bucket}/{object}"
            )));
        }
        Ok(())
    }

    fn complete_publication(&self) {
        let mut publication = self.publication.lock();
        publication.guards.clear();
        publication.object_guards.clear();
        publication.observed_objects.clear();
        publication.bucket_fence = None;
        publication.table_fence = None;
        publication.catalog_migration_read_permit = false;
        publication.phase = TableCommitPublicationPhase::Complete;
    }

    pub(crate) fn finish<'a, T: Send + 'a>(&'a self, result: S3Result<T>) -> BoxFuture<'a, S3Result<T>> {
        Box::pin(async move {
            match self.authorization_error.lock().await.take() {
                Some(err) => Err(err),
                None => result,
            }
        })
    }
}

impl<B: crate::table_catalog::TableCatalogObjectBackend> IcebergGraphPublication for TableCommitObjectBackend<B> {
    fn capture_graph_read_set(&self) -> crate::table_catalog::TableCatalogStoreResult<IcebergGraphReadSet> {
        let publication = self.publication.lock();
        if publication.phase != TableCommitPublicationPhase::Discovering {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                "graph observations can only be captured during discovery".to_owned(),
            ));
        }
        IcebergGraphReadSet::try_new(self.graph_observer.clone(), publication.observed_objects.values().cloned().collect())
    }

    fn validate_prepared_graph_read_set(&self, reads: &IcebergGraphReadSet) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let publication = self.publication.lock();
        Self::check_prepared_state(&publication)?;
        if !self.graph_observer.same_observer(reads.observer()) {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                "graph proof belongs to another publication observer".to_owned(),
            ));
        }
        for captured in reads.objects() {
            let (bucket, object) = captured.location();
            let frozen = publication
                .observed_objects
                .get(&(bucket.to_owned(), object.to_owned()))
                .ok_or_else(|| {
                    crate::table_catalog::TableCatalogStoreError::Conflict(
                        "graph proof observation is missing from publication".to_owned(),
                    )
                })?;
            frozen.validate_supports(captured)?;
        }
        Ok(())
    }
}

impl<B: crate::table_catalog::TableCatalogObjectBackend> TableCommitGraphPublication for TableCommitObjectBackend<B> {
    fn metadata_log_retention_fleet_confirmed(&self) -> bool {
        self.metadata_log_retention_fleet_confirmed
    }
}

#[async_trait::async_trait]
impl<B: crate::table_catalog::TableCatalogObjectBackend> crate::table_catalog::PostCommitMetadataCleanupAuthorizer
    for TableCommitObjectBackend<B>
{
    fn is_preauthorized(&self) -> bool {
        matches!(self.authorization, TableCommitObjectAuthorization::Preauthorized)
    }

    async fn authorize_candidate_read(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.check_authorization(bucket, object, S3Action::GetObjectAction)
            .await
            .map_err(|_| {
                crate::table_catalog::TableCatalogStoreError::Internal("metadata cleanup read authorization failed".into())
            })
    }

    async fn authorize_candidate_delete(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<()> {
        // The commit already succeeded. Keep the IAM outcome local to cleanup.
        self.check_authorization(bucket, object, S3Action::DeleteObjectAction)
            .await
            .map_err(|_| {
                crate::table_catalog::TableCatalogStoreError::Internal("metadata cleanup delete authorization failed".into())
            })
    }
}

#[async_trait::async_trait]
impl<B: crate::table_catalog::TableCatalogObjectBackend> crate::table_catalog::CatalogObjectReader
    for TableCommitObjectBackend<B>
{
    async fn read_object_limited(
        &self,
        bucket: &str,
        object: &str,
        max_size: usize,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        let lease = self.prepared_read_lease(bucket, object)?;
        let max_size = lease.observation.max_size().map_or(max_size, |limit| limit.min(max_size));
        let result = if lease.object_guard.is_some() {
            self.backend.read_object_unlocked_limited(bucket, object, max_size).await
        } else {
            self.backend.read_object_limited(bucket, object, max_size).await
        };
        self.check_read_lease(&lease)?;
        let result = result?;
        match lease.observation.identity() {
            IcebergGraphObjectIdentity::ContentSha256(_) | IcebergGraphObjectIdentity::Missing => {
                let observed = Self::observed_content(bucket, object, result.as_ref(), Some(max_size))?;
                if observed.identity() != lease.observation.identity()
                    || lease
                        .observation
                        .body_revision()
                        .is_some_and(|revision| observed.body_revision() != Some(revision))
                {
                    return Err(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                        "catalog object content changed after publication preparation: {bucket}/{object}"
                    )));
                }
            }
            IcebergGraphObjectIdentity::Metadata { .. } => {
                let metadata = result.as_ref().map(|item| crate::table_catalog::TableCatalogObjectMetadata {
                    body_revision: item.body_revision,
                    etag: item.etag.clone(),
                    mod_time: item.mod_time,
                    size: item.data.len() as u64,
                });
                Self::validate_read_metadata(&lease, metadata.as_ref())?;
            }
        }
        Ok(result)
    }

    async fn object_metadata(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObjectMetadata>> {
        let lease = self.prepared_read_lease(bucket, object)?;
        let result = if lease.object_guard.is_some() {
            self.backend.object_metadata_unlocked(bucket, object).await
        } else {
            self.backend.object_metadata(bucket, object).await
        };
        self.check_read_lease(&lease)?;
        let result = result?;
        Self::validate_read_metadata(&lease, result.as_ref())?;
        Ok(result)
    }

    async fn object_exists(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<bool> {
        Ok(crate::table_catalog::CatalogObjectReader::object_metadata(self, bucket, object)
            .await?
            .is_some())
    }
}

#[async_trait::async_trait]
impl<B> crate::table_catalog::TableCatalogObjectBackend for TableCommitObjectBackend<B>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    async fn read_table_bucket_incarnation(&self, bucket: &str) -> crate::table_catalog::TableCatalogStoreResult<Uuid> {
        self.backend.read_table_bucket_incarnation(bucket).await
    }

    async fn revalidate_bucket_handle(
        &self,
        expected: &crate::app::storage_api::managed::BucketHandle,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.backend.revalidate_bucket_handle(expected).await
    }

    async fn set_vector_bucket_retiring_state(
        &self,
        expected: &crate::app::storage_api::managed::BucketHandle,
        retiring: bool,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.backend.set_vector_bucket_retiring_state(expected, retiring).await
    }

    async fn acquire_bucket_lifecycle_read(
        &self,
        expected: &crate::app::storage_api::managed::BucketHandle,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::TableCatalogLockGuard> {
        self.backend.acquire_bucket_lifecycle_read(expected).await
    }

    async fn read_object(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        self.authorize(bucket, object, S3Action::GetObjectAction).await?;
        self.ensure_observation_allowed(bucket, object)?;
        let result = self.backend.read_object(bucket, object).await?;
        self.record_observation(bucket, object, Self::observed_content(bucket, object, result.as_ref(), None)?, true)?;
        Ok(result)
    }

    async fn read_object_limited(
        &self,
        bucket: &str,
        object: &str,
        max_size: usize,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        self.authorize(bucket, object, S3Action::GetObjectAction).await?;
        self.ensure_observation_allowed(bucket, object)?;
        let result = self.backend.read_object_limited(bucket, object, max_size).await?;
        self.record_observation(
            bucket,
            object,
            Self::observed_content(bucket, object, result.as_ref(), Some(max_size))?,
            true,
        )?;
        Ok(result)
    }

    async fn read_object_unlocked(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        self.read_object(bucket, object).await
    }

    async fn read_object_unlocked_limited(
        &self,
        bucket: &str,
        object: &str,
        max_size: usize,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        self.read_object_limited(bucket, object, max_size).await
    }

    async fn object_exists(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<bool> {
        self.authorize(bucket, object, S3Action::GetObjectAction).await?;
        self.ensure_observation_allowed(bucket, object)?;
        let metadata = self.backend.object_metadata(bucket, object).await?;
        let observation = Self::observed_metadata(bucket, object, metadata)?;
        let exists = observation.identity() != &IcebergGraphObjectIdentity::Missing;
        self.record_observation(bucket, object, observation, true)?;
        Ok(exists)
    }

    async fn put_object(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: crate::table_catalog::TableCatalogPutPrecondition,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let observation = self.prepare_put_observation(bucket, object, &data).await?;
        self.backend.put_object(bucket, object, data, precondition).await?;
        // The existing generated-metadata readback binds the written bytes to
        // their revision. Until then, keep the original SHA expectation and
        // enforce the fallback budget before publication preparation.
        self.record_observation(bucket, object, observation, false)
    }

    async fn put_object_before_publication(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: crate::table_catalog::TableCatalogPutPrecondition,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let observation = self.prepare_put_observation_with(bucket, object, &data, false).await?;
        self.backend.put_object(bucket, object, data, precondition).await?;
        self.record_observation(bucket, object, observation, false)
    }

    async fn put_object_unlocked(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: crate::table_catalog::TableCatalogPutPrecondition,
        write_guards: Vec<crate::app::storage_api::table_usecase::WriteCommitGuard>,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let observation = self.prepare_put_observation(bucket, object, &data).await?;
        self.backend
            .put_object_unlocked(bucket, object, data, precondition, write_guards)
            .await?;
        self.record_observation(bucket, object, observation, false)
    }

    async fn delete_object(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.authorize(bucket, object, S3Action::DeleteObjectAction).await?;
        self.ensure_observation_allowed(bucket, object)?;
        self.backend.delete_object(bucket, object).await
    }

    async fn delete_object_if_match(
        &self,
        bucket: &str,
        object: &str,
        expected_etag: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.authorize(bucket, object, S3Action::DeleteObjectAction).await?;
        self.ensure_observation_allowed(bucket, object)?;
        self.backend.delete_object_if_match(bucket, object, expected_etag).await
    }

    async fn delete_object_unlocked(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.delete_object(bucket, object).await
    }

    async fn list_objects(&self, _bucket: &str, _prefix: &str) -> crate::table_catalog::TableCatalogStoreResult<Vec<String>> {
        Err(crate::table_catalog::TableCatalogStoreError::Unsupported(
            "table commit validation does not list object prefixes".to_string(),
        ))
    }

    async fn acquire_read_lock(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::TableCatalogLockGuard> {
        self.backend.acquire_read_lock(bucket, object).await
    }

    async fn acquire_write_lock(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::TableCatalogLockGuard> {
        self.backend.acquire_write_lock(bucket, object).await
    }

    fn prepared_catalog_object_reader(
        &self,
    ) -> crate::table_catalog::TableCatalogStoreResult<&dyn crate::table_catalog::CatalogObjectReader> {
        Self::check_prepared_state(&self.publication.lock())?;
        Ok(self)
    }

    fn table_publication_preparation_budget(&self) -> Arc<crate::table_catalog::TablePublicationPreparation> {
        self.preparation.clone()
    }

    fn persist_table_commit_request_fingerprint(&self) -> bool {
        self.metadata_log_retention_fleet_confirmed
    }

    async fn begin_table_bucket_commit_publication(
        &self,
        table_bucket: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.begin_bucket_publication(table_bucket).await
    }

    async fn authorize_table_warehouse_location(
        &self,
        table_bucket: &str,
        location: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let result = match &self.authorization {
            TableCommitObjectAuthorization::Request(req) => {
                let req = req.lock().await;
                req.authorize_warehouse_location(table_bucket, location).await
            }
            TableCommitObjectAuthorization::Preauthorized => Ok(()),
            #[cfg(test)]
            TableCommitObjectAuthorization::Test { .. } => {
                return self.backend.authorize_table_warehouse_location(table_bucket, location).await;
            }
        };
        self.record_authorization_result(result).await
    }

    async fn authorize_view_warehouse_location(
        &self,
        table_bucket: &str,
        location: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let result = match &self.authorization {
            TableCommitObjectAuthorization::Request(req) => {
                let req = req.lock().await;
                req.authorize_view_warehouse_location(table_bucket, location).await
            }
            TableCommitObjectAuthorization::Preauthorized => Ok(()),
            #[cfg(test)]
            TableCommitObjectAuthorization::Test { .. } => {
                return self.backend.authorize_view_warehouse_location(table_bucket, location).await;
            }
        };
        self.record_authorization_result(result).await
    }

    fn table_bucket_commit_publication_is_held(&self, table_bucket: &str) -> bool {
        let publication = self.publication.lock();
        publication.bucket_fence.as_deref() == Some(table_bucket)
            && publication
                .guards
                .iter()
                .chain(publication.object_guards.values())
                .all(|guard| !guard.lock().is_lock_lost())
    }

    async fn prepare_table_commit_publication(
        &self,
        table_bucket: &str,
        namespace: &str,
        table: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.prepare_publication(table_bucket, namespace, table).await
    }

    fn table_commit_publication_is_held(&self, table_bucket: &str, namespace: &str, table: &str) -> bool {
        let publication = self.publication.lock();
        publication
            .table_fence
            .as_ref()
            .is_some_and(|held| held.0 == table_bucket && held.1 == namespace && held.2 == table)
            && publication
                .guards
                .iter()
                .chain(publication.object_guards.values())
                .all(|guard| !guard.lock().is_lock_lost())
    }

    fn catalog_migration_read_permit_status(&self) -> Option<bool> {
        let publication = self.publication.lock();
        publication.catalog_migration_read_permit.then(|| {
            publication
                .guards
                .iter()
                .chain(publication.object_guards.values())
                .all(|guard| !guard.lock().is_lock_lost())
        })
    }

    fn table_commit_object_mutation_fence(&self) -> Option<crate::table_catalog::TableCatalogObjectMutationFence> {
        let publication = self.publication.lock();
        Some(crate::table_catalog::TableCatalogObjectMutationFence::from_signals(
            publication
                .guards
                .iter()
                .chain(publication.object_guards.values())
                .map(|guard| guard.lock().lock_lost_signal()),
        ))
    }

    fn complete_table_commit_publication(&self) {
        self.complete_publication();
    }
}
