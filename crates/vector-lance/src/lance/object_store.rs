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

use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, OnceLock, RwLock},
};

use crate::storage_api::vector::{ManagedObjectAccess, ManagedObjectOperation};
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use chrono::{DateTime, Utc};
use futures::{
    FutureExt, StreamExt,
    future::BoxFuture,
    stream::{self, BoxStream},
};
use lance_io::object_store::{ObjectStore as LanceObjectStore, ObjectStoreParams, ObjectStoreProvider};
use object_store_lance::{
    Attributes, CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart, path::Path,
};
use tokio::sync::Semaphore;
use url::Url;

use crate::table_catalog::{CatalogMetadataRef, CatalogObjectKey, TableCatalogObject, TableCatalogObjectMetadata};

use super::{LanceManifestError, ManagedDatasetMultipart, ManagedManifestObjects, ManifestIoLimits};

const DATA_READ_CHUNK_BYTES: u64 = 1024 * 1024;
const MULTIPART_CHUNK_BYTES: usize = 5 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ManagedObjectIoSnapshot {
    pub read_ops: u64,
    pub read_bytes: u64,
    pub write_ops: u64,
    pub write_bytes: u64,
}

#[derive(Debug, Default)]
pub(super) struct ManagedObjectIoCounters {
    read_ops: std::sync::atomic::AtomicU64,
    read_bytes: std::sync::atomic::AtomicU64,
    write_ops: std::sync::atomic::AtomicU64,
    write_bytes: std::sync::atomic::AtomicU64,
}

impl ManagedObjectIoCounters {
    fn record_read(&self, bytes: u64, control: Option<&crate::table_catalog::VectorMaintenanceControl>) {
        self.read_ops.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if bytes > 0 {
            self.read_bytes.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        }
        if let Some(control) = control {
            control.record_io_read(bytes);
        }
    }

    fn record_write(&self, bytes: u64, control: Option<&crate::table_catalog::VectorMaintenanceControl>) {
        self.write_ops.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if bytes > 0 {
            self.write_bytes.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        }
        if let Some(control) = control {
            control.record_io_write(bytes);
        }
    }

    pub(super) fn snapshot(&self) -> ManagedObjectIoSnapshot {
        ManagedObjectIoSnapshot {
            read_ops: self.read_ops.load(std::sync::atomic::Ordering::Relaxed),
            read_bytes: self.read_bytes.load(std::sync::atomic::Ordering::Relaxed),
            write_ops: self.write_ops.load(std::sync::atomic::Ordering::Relaxed),
            write_bytes: self.write_bytes.load(std::sync::atomic::Ordering::Relaxed),
        }
    }
}

pub(super) struct ManagedObjectStore {
    objects: Arc<dyn ManagedManifestObjects>,
    access: ManagedObjectAccess,
    references: RwLock<HashMap<Path, CatalogMetadataRef>>,
    limits: ManifestIoLimits,
    data_references: Arc<RwLock<HashMap<Path, TableCatalogObjectMetadata>>>,
    read_permits: Arc<Semaphore>,
    control: OnceLock<crate::table_catalog::VectorMaintenanceControl>,
    io_counters: Arc<ManagedObjectIoCounters>,
    #[cfg(test)]
    delete_attempts: Arc<std::sync::atomic::AtomicUsize>,
}

impl fmt::Debug for ManagedObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManagedObjectStore")
            .field("access", &self.access)
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for ManagedObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RustFS managed Lance objects")
    }
}

impl ManagedObjectStore {
    pub(super) fn new(objects: Arc<dyn ManagedManifestObjects>, access: ManagedObjectAccess, limits: ManifestIoLimits) -> Self {
        Self {
            objects,
            access,
            references: RwLock::new(HashMap::new()),
            limits,
            data_references: Arc::new(RwLock::new(HashMap::new())),
            read_permits: Arc::new(Semaphore::new(limits.max_concurrent_reads.get())),
            control: OnceLock::new(),
            io_counters: Arc::default(),
            #[cfg(test)]
            delete_attempts: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    pub(super) fn io_snapshot(&self) -> ManagedObjectIoSnapshot {
        self.io_counters.snapshot()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn fault_instance_id(&self) -> Option<uuid::Uuid> {
        self.objects.fault_instance_id()
    }

    #[cfg(test)]
    pub(super) fn delete_attempts(&self) -> usize {
        self.delete_attempts.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(super) fn set_maintenance_control(
        &self,
        control: crate::table_catalog::VectorMaintenanceControl,
    ) -> Result<(), LanceManifestError> {
        control.check_admission()?;
        self.control.set(control).map_err(|_| LanceManifestError::ReferenceMismatch {
            reason: "maintenance adapter is already bound to an execution",
        })
    }

    pub(super) fn has_maintenance_control(&self) -> bool {
        self.control.get().is_some()
    }

    pub(super) fn maintenance_control(&self) -> Option<&crate::table_catalog::VectorMaintenanceControl> {
        self.control.get()
    }

    pub(super) fn check_admission(&self) -> Result<(), LanceManifestError> {
        if let Some(control) = self.control.get() {
            control.check_admission()?;
        }
        Ok(())
    }

    pub(super) fn budget_bytes(&self, bytes: Bytes) -> Result<Bytes, LanceManifestError> {
        let reservation = self
            .control
            .get()
            .map(|control| control.reserve_memory(bytes.len() as u64))
            .transpose()?;
        Ok(Bytes::from_owner(BudgetedBytes {
            bytes,
            _reservation: reservation,
        }))
    }

    pub(super) fn budget_memory(
        &self,
        bytes: u64,
    ) -> Result<Option<Arc<crate::table_catalog::VectorMaintenanceMemoryReservation>>, LanceManifestError> {
        self.control
            .get()
            .map(|control| control.reserve_memory(bytes))
            .transpose()
            .map_err(Into::into)
    }

    pub(super) fn budget_batch(
        &self,
        bytes: u64,
    ) -> Result<Option<Arc<crate::table_catalog::VectorMaintenanceBatchReservation>>, LanceManifestError> {
        self.control
            .get()
            .map(|control| control.reserve_batch(bytes))
            .transpose()
            .map_err(Into::into)
    }

    fn head_owned<'a>(
        &'a self,
        key: &'a CatalogObjectKey,
    ) -> BoxFuture<'a, Result<TableCatalogObjectMetadata, LanceManifestError>> {
        Box::pin(async move {
            let permit = match self.control.get() {
                Some(control) => Some(control.acquire_io().await?),
                None => None,
            };
            let objects = self.objects.clone();
            let access = self.access.clone();
            let key = key.clone();
            let metadata = tokio::spawn(async move {
                let _permit = permit;
                objects.head(&access, &key).await
            })
            .await
            .map_err(owned_join_error)??;
            self.io_counters.record_read(0, self.control.get());
            Ok(metadata)
        })
    }

    fn read_owned<'a>(
        &'a self,
        key: &'a CatalogObjectKey,
        range: Option<std::ops::Range<u64>>,
        revision: uuid::Uuid,
        size: u64,
    ) -> BoxFuture<'a, Result<BudgetedRead, LanceManifestError>> {
        Box::pin(async move {
            let reservation = self.control.get().map(|control| control.reserve_memory(size)).transpose()?;
            let permit = match self.control.get() {
                Some(control) => Some(control.acquire_io().await?),
                None => None,
            };
            let objects = self.objects.clone();
            let access = self.access.clone();
            let key = key.clone();
            let read = tokio::spawn(async move {
                let _permit = permit;
                let object = objects.get(&access, &key, range, Some(revision)).await?;
                Ok::<_, LanceManifestError>(BudgetedRead {
                    object,
                    _reservation: reservation,
                })
            })
            .await
            .map_err(owned_join_error)??;
            self.io_counters.record_read(read.data.len() as u64, self.control.get());
            Ok(read)
        })
    }

    fn create_owned<'a>(
        &'a self,
        key: &'a CatalogObjectKey,
        content: Bytes,
    ) -> BoxFuture<'a, Result<TableCatalogObjectMetadata, LanceManifestError>> {
        Box::pin(async move {
            let byte_len = content.len() as u64;
            let reservation = self
                .control
                .get()
                .map(|control| control.reserve_memory(byte_len))
                .transpose()?;
            let content = Bytes::from_owner(BudgetedBytes {
                bytes: content,
                _reservation: reservation,
            });
            let permit = match self.control.get() {
                Some(control) => Some(control.acquire_io().await?),
                None => None,
            };
            let objects = self.objects.clone();
            let access = self.access.clone();
            let key = key.clone();
            let metadata = tokio::spawn(async move {
                let _permit = permit;
                objects.create_only(&access, &key, content).await
            })
            .await
            .map_err(owned_join_error)??;
            self.io_counters.record_write(byte_len, self.control.get());
            Ok(metadata)
        })
    }

    pub(super) fn bind_data_reference<'a>(
        &'a self,
        reference: &'a super::files::ManifestObjectReference,
    ) -> BoxFuture<'a, Result<(), LanceManifestError>> {
        Box::pin(async move {
            self.access.check(reference.key.as_str(), ManagedObjectOperation::Head)?;
            let metadata = self.head_owned(&reference.key).await?;
            require_revision(metadata.body_revision)?;
            if reference
                .expected_size
                .is_some_and(|expected| expected.get() != metadata.size)
            {
                return Err(LanceManifestError::LengthMismatch {
                    expected: reference.expected_size.map_or(0, |size| size.get()),
                    actual: metadata.size,
                });
            }
            bind_data_identity(&self.data_references, Path::from(reference.key.as_str()), metadata)
        })
    }

    pub(super) fn bind_cached_data_reference(
        &self,
        key: &str,
        metadata: TableCatalogObjectMetadata,
    ) -> Result<(), LanceManifestError> {
        self.access.check(key, ManagedObjectOperation::Head)?;
        bind_data_identity(&self.data_references, Path::from(key), metadata)
    }

    pub(super) fn bound_data_metadata(&self, key: &CatalogObjectKey) -> Result<TableCatalogObjectMetadata, LanceManifestError> {
        self.data_reference(&Path::from(key.as_str()))?
            .ok_or(LanceManifestError::ReferenceMismatch {
                reason: "object reference is unbound",
            })
    }

    pub(super) fn bound_data_identity(
        &self,
        key: &CatalogObjectKey,
    ) -> Result<crate::table_catalog::CatalogManagedObjectIdentity, LanceManifestError> {
        let metadata = self.bound_data_metadata(key)?;
        let revision = require_revision(metadata.body_revision)?;
        Ok(crate::table_catalog::CatalogManagedObjectIdentity::try_new(
            key.clone(),
            crate::table_catalog::CatalogBodyRevision::try_new(revision)?,
        )?)
    }

    pub(super) fn read_data_bytes<'a>(
        &'a self,
        key: &'a CatalogObjectKey,
        limit: u64,
    ) -> BoxFuture<'a, Result<Bytes, LanceManifestError>> {
        Box::pin(async move {
            let path = Path::from(key.as_str());
            let reference = self.data_reference(&path)?.ok_or(LanceManifestError::ReferenceMismatch {
                reason: "auxiliary object has no validated manifest reference",
            })?;
            if reference.size > limit {
                return Err(LanceManifestError::ReadLimitExceeded {
                    length: reference.size,
                    limit,
                });
            }
            self.get_range(&path, 0..reference.size).await.map_err(Into::into)
        })
    }

    fn data_reference(&self, path: &Path) -> Result<Option<TableCatalogObjectMetadata>, LanceManifestError> {
        Ok(self
            .data_references
            .read()
            .map_err(|source| LanceManifestError::Storage {
                operation: "read Dataset object reference",
                source: source.to_string().into(),
            })?
            .get(path)
            .cloned())
    }

    fn data_key(&self, path: &Path) -> Result<CatalogObjectKey, LanceManifestError> {
        self.access.check(path.as_ref(), ManagedObjectOperation::CreateOnly)?;
        let relative = path
            .as_ref()
            .strip_prefix(self.access.allowed_prefix())
            .ok_or(LanceManifestError::ResourceMismatch {
                reason: "Dataset object is outside the bound prefix",
            })?;
        super::files::validate_writable_relative_path(relative)?;
        Ok(CatalogObjectKey::try_new(path.to_string())?)
    }

    fn get_data<'a>(
        &'a self,
        location: &'a Path,
        options: GetOptions,
        expected: TableCatalogObjectMetadata,
    ) -> BoxFuture<'a, object_store_lance::Result<GetResult>> {
        Box::pin(async move {
            let key = CatalogObjectKey::try_new(location.to_string()).map_err(|source| object_error(source.into()))?;
            let range = options
                .range
                .as_ref()
                .map_or(Ok(0..expected.size), |range| range.as_range(expected.size));
            let has_body = range.as_ref().is_ok_and(|range| !range.is_empty());
            let conditional = options.if_match.is_some()
                || options.if_none_match.is_some()
                || options.if_modified_since.is_some()
                || options.if_unmodified_since.is_some();
            // Empty and conditional responses can finish before a revision-bound range read checks the object.
            let actual = if options.head || !has_body || conditional || expected.etag.is_none() {
                self.access
                    .check(key.as_str(), ManagedObjectOperation::Head)
                    .map_err(|source| object_error(source.into()))?;
                let actual = self.head_owned(&key).await.map_err(object_error)?;
                if actual.body_revision != expected.body_revision || actual.size != expected.size || actual.etag != expected.etag
                {
                    return Err(object_error(LanceManifestError::ReferenceMismatch {
                        reason: "Dataset object differs from its bound identity",
                    }));
                }
                actual
            } else {
                expected
            };
            let revision = require_revision(actual.body_revision).map_err(object_error)?;
            let meta = object_meta(location, &actual).map_err(object_error)?;
            options.check_preconditions(&meta)?;
            if options
                .version
                .as_ref()
                .is_some_and(|version| Some(version) != meta.version.as_ref())
            {
                return Err(object_store_lance::Error::Precondition {
                    path: location.to_string(),
                    source: "Dataset body revision differs".into(),
                });
            }
            let range = range.map_err(|source| object_store_lance::Error::Generic {
                store: "RustFS managed Lance objects",
                source: Box::new(source),
            })?;
            let stream_end = if options.head { range.start } else { range.end };
            let objects = self.objects.clone();
            let access = self.access.clone();
            let permits = self.read_permits.clone();
            let expected_etag = actual.etag;
            let control = self.control.get().cloned();
            let io_counters = self.io_counters.clone();
            let io_owner = match &control {
                Some(control) => Some(Arc::new(control.acquire_io().await.map_err(|error| object_error(error.into()))?)),
                None => None,
            };
            let stream = stream::try_unfold(range.start, move |start| {
                let objects = objects.clone();
                let access = access.clone();
                let permits = permits.clone();
                let key = key.clone();
                let expected_etag = expected_etag.clone();
                let control = control.clone();
                let io_counters = io_counters.clone();
                let io_owner = io_owner.clone();
                async move {
                    if start >= stream_end {
                        return Ok(None);
                    }
                    let end = start.saturating_add(DATA_READ_CHUNK_BYTES).min(stream_end);
                    access
                        .check(key.as_str(), ManagedObjectOperation::Range)
                        .map_err(|source| object_error(source.into()))?;
                    let _permit = permits.acquire_owned().await.map_err(|source| {
                        object_error(LanceManifestError::Storage {
                            operation: "acquire Dataset read permit",
                            source: Box::new(source),
                        })
                    })?;
                    let reservation = control
                        .as_ref()
                        .map(|control| control.reserve_memory(end - start))
                        .transpose()
                        .map_err(|error| object_error(error.into()))?;
                    let object = tokio::spawn(async move {
                        let _io_owner = io_owner;
                        let object = objects.get(&access, &key, Some(start..end), Some(revision)).await?;
                        Ok::<_, LanceManifestError>(BudgetedRead {
                            object,
                            _reservation: reservation,
                        })
                    })
                    .await
                    .map_err(|error| object_error(owned_join_error(error)))?
                    .map_err(object_error)?;
                    if object.body_revision != Some(revision)
                        || object.etag != expected_etag
                        || object.data.len() as u64 != end - start
                    {
                        return Err(object_error(LanceManifestError::ReferenceMismatch {
                            reason: "Dataset range differs from the bound identity or requested length",
                        }));
                    }
                    io_counters.record_read(end - start, control.as_ref());
                    Ok(Some((object.into_bytes(), end)))
                }
            })
            .boxed();
            Ok(GetResult {
                payload: GetResultPayload::Stream(stream),
                meta,
                range,
                attributes: Attributes::default(),
                extensions: Default::default(),
            })
        })
    }

    pub(super) fn access(&self) -> &ManagedObjectAccess {
        &self.access
    }

    pub(super) fn bind_reference(&self, reference: &CatalogMetadataRef) -> Result<(), LanceManifestError> {
        self.access
            .check(reference.object_key().as_str(), ManagedObjectOperation::Get)?;
        if !reference
            .object_key()
            .as_str()
            .strip_prefix(self.access.allowed_prefix())
            .is_some_and(|relative| relative.starts_with("_versions/"))
        {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "manifest reference is outside the Dataset versions directory",
            });
        }
        require_revision(reference.body_revision().map(|revision| revision.as_uuid()))?;
        self.check_length(reference.content_length())?;
        let path = Path::from(reference.object_key().as_str());
        let mut references = self.references.write().map_err(|source| LanceManifestError::Storage {
            operation: "bind manifest reference",
            source: source.to_string().into(),
        })?;
        if references.get(&path).is_some_and(|existing| existing != reference) {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "an immutable path was rebound to different content",
            });
        }
        references.insert(path, reference.clone());
        Ok(())
    }

    fn check_length(&self, length: u64) -> Result<(), LanceManifestError> {
        let limit = self.limits.max_manifest_bytes.get();
        if length > limit {
            return Err(LanceManifestError::ReadLimitExceeded { length, limit });
        }
        Ok(())
    }

    pub(super) fn create_candidate<'a>(
        &'a self,
        key: &'a CatalogObjectKey,
        content: Bytes,
    ) -> BoxFuture<'a, Result<CatalogMetadataRef, LanceManifestError>> {
        Box::pin(async move {
            self.access.check(key.as_str(), ManagedObjectOperation::CreateOnly)?;
            self.check_length(content.len() as u64)?;
            let created = self.create_owned(key, content.clone()).await?;
            let revision = require_revision(created.body_revision)?;
            if created.size != content.len() as u64 {
                return Err(LanceManifestError::LengthMismatch {
                    expected: content.len() as u64,
                    actual: created.size,
                });
            }
            let _permit = self
                .read_permits
                .acquire()
                .await
                .map_err(|source| LanceManifestError::Storage {
                    operation: "acquire manifest read permit",
                    source: Box::new(source),
                })?;
            self.access.check(key.as_str(), ManagedObjectOperation::Get)?;
            let object = self.read_owned(key, None, revision, content.len() as u64).await?;
            if object.body_revision != Some(revision) || object.data.as_slice() != content.as_ref() {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "candidate readback differs from its create-only result",
                });
            }
            let reference = CatalogMetadataRef::from_read(key.clone(), &object)?;
            self.bind_reference(&reference)?;
            Ok(reference)
        })
    }

    pub(super) fn prepare_candidate<'a>(
        &'a self,
        key: &'a CatalogObjectKey,
        content: Bytes,
    ) -> BoxFuture<'a, Result<CatalogMetadataRef, LanceManifestError>> {
        Box::pin(async move {
            self.access.check(key.as_str(), ManagedObjectOperation::CreateOnly)?;
            self.check_length(content.len() as u64)?;
            if let Some(reference) = self.registered_reference(&Path::from(key.as_str()))? {
                let object = self.read_exact(&reference).await?;
                if object.data.as_slice() != content.as_ref() {
                    return Err(LanceManifestError::CandidateAlreadyExists {
                        key: key.as_str().to_string(),
                    });
                }
                return Ok(reference);
            }
            match self.create_candidate(key, content.clone()).await {
                Ok(reference) => Ok(reference),
                Err(LanceManifestError::CandidateAlreadyExists { .. }) => self.read_existing_candidate(key, &content).await,
                Err(error) => Err(error),
            }
        })
    }

    fn read_existing_candidate<'a>(
        &'a self,
        key: &'a CatalogObjectKey,
        content: &'a Bytes,
    ) -> BoxFuture<'a, Result<CatalogMetadataRef, LanceManifestError>> {
        Box::pin(async move {
            self.access.check(key.as_str(), ManagedObjectOperation::Head)?;
            self.access.check(key.as_str(), ManagedObjectOperation::Get)?;
            self.check_length(content.len() as u64)?;
            let _permit = self
                .read_permits
                .acquire()
                .await
                .map_err(|source| LanceManifestError::Storage {
                    operation: "acquire candidate reconciliation permit",
                    source: Box::new(source),
                })?;
            let metadata = self.head_owned(key).await?;
            if metadata.size != content.len() as u64 {
                return Err(LanceManifestError::LengthMismatch {
                    expected: content.len() as u64,
                    actual: metadata.size,
                });
            }
            let revision = require_revision(metadata.body_revision)?;
            let object = self.read_owned(key, None, revision, content.len() as u64).await?;
            if object.body_revision != Some(revision)
                || object.data.as_slice() != content.as_ref()
                || object.etag != metadata.etag
            {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "existing candidate differs from the exact attempted content",
                });
            }
            let reference = CatalogMetadataRef::from_read(key.clone(), &object)?;
            self.bind_reference(&reference)?;
            Ok(reference)
        })
    }

    pub(super) fn read_exact<'a>(
        &'a self,
        reference: &'a CatalogMetadataRef,
    ) -> BoxFuture<'a, Result<BudgetedRead, LanceManifestError>> {
        Box::pin(async move {
            self.bind_reference(reference)?;
            let _permit = self
                .read_permits
                .acquire()
                .await
                .map_err(|source| LanceManifestError::Storage {
                    operation: "acquire manifest read permit",
                    source: Box::new(source),
                })?;
            self.access
                .check(reference.object_key().as_str(), ManagedObjectOperation::Head)?;
            let metadata = self.head_owned(reference.object_key()).await?;
            check_metadata(reference, &metadata)?;
            self.check_length(metadata.size)?;
            let revision = require_revision(reference.body_revision().map(|value| value.as_uuid()))?;
            let object = self
                .read_owned(reference.object_key(), None, revision, reference.content_length())
                .await?;
            let actual = CatalogMetadataRef::from_read(reference.object_key().clone(), &object)?;
            if actual.content_length() != reference.content_length() {
                return Err(LanceManifestError::LengthMismatch {
                    expected: reference.content_length(),
                    actual: actual.content_length(),
                });
            }
            if actual.content_sha256() != reference.content_sha256() {
                return Err(LanceManifestError::DigestMismatch);
            }
            if actual.body_revision() != reference.body_revision() || actual.etag() != reference.etag() {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "body revision or ETag differs from the committed reference",
                });
            }
            Ok(object)
        })
    }

    fn reference(&self, location: &Path) -> Result<CatalogMetadataRef, LanceManifestError> {
        self.registered_reference(location)?
            .ok_or(LanceManifestError::ReferenceMismatch {
                reason: "object path has no Catalog manifest reference",
            })
    }

    fn registered_reference(&self, location: &Path) -> Result<Option<CatalogMetadataRef>, LanceManifestError> {
        let references = self.references.read().map_err(|source| LanceManifestError::Storage {
            operation: "read manifest binding",
            source: source.to_string().into(),
        })?;
        Ok(references.get(location).cloned())
    }
}

fn bind_data_identity(
    references: &RwLock<HashMap<Path, TableCatalogObjectMetadata>>,
    path: Path,
    metadata: TableCatalogObjectMetadata,
) -> Result<(), LanceManifestError> {
    require_revision(metadata.body_revision)?;
    let mut references = references.write().map_err(|source| LanceManifestError::Storage {
        operation: "bind Dataset object identity",
        source: source.to_string().into(),
    })?;
    if references.get(&path).is_some_and(|existing| {
        existing.body_revision != metadata.body_revision || existing.size != metadata.size || existing.etag != metadata.etag
    }) {
        return Err(LanceManifestError::ReferenceMismatch {
            reason: "immutable Dataset path was rebound to different content",
        });
    }
    references.insert(path, metadata);
    Ok(())
}

fn put_result(metadata: &TableCatalogObjectMetadata) -> PutResult {
    PutResult {
        e_tag: metadata.etag.clone(),
        version: metadata.body_revision.map(|revision| revision.to_string()),
        extensions: Default::default(),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("Dataset multipart failed and abort failed: {abort}")]
struct MultipartCleanupError {
    #[source]
    primary: object_store_lance::Error,
    abort: object_store_lance::Error,
}

fn abort_failed_upload<'a>(
    upload: &'a mut dyn MultipartUpload,
    primary: object_store_lance::Error,
) -> BoxFuture<'a, object_store_lance::Error> {
    Box::pin(async move {
        match upload.abort().await {
            Ok(()) => primary,
            Err(abort) => object_store_lance::Error::Generic {
                store: "RustFS managed Lance objects",
                source: Box::new(MultipartCleanupError { primary, abort }),
            },
        }
    })
}

struct DatasetMultipart {
    upload: Arc<dyn ManagedDatasetMultipart>,
    location: Path,
    references: Arc<RwLock<HashMap<Path, TableCatalogObjectMetadata>>>,
    parts: u16,
    length: u64,
    completed: Option<TableCatalogObjectMetadata>,
    aborted: bool,
    control: Option<crate::table_catalog::VectorMaintenanceControl>,
    io_counters: Arc<ManagedObjectIoCounters>,
}

impl fmt::Debug for DatasetMultipart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatasetMultipart")
            .field("parts", &self.parts)
            .field("length", &self.length)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl MultipartUpload for DatasetMultipart {
    fn put_part(&mut self, payload: PutPayload) -> UploadPart {
        if self.aborted || self.completed.is_some() || self.parts == 10_000 {
            return futures::future::ready(Err(unsupported("multipart session cannot accept another part"))).boxed();
        }
        let size = payload.content_length() as u64;
        let Some(length) = self.length.checked_add(size) else {
            return futures::future::ready(Err(unsupported("multipart length exceeds the supported range"))).boxed();
        };
        self.parts += 1;
        self.length = length;
        let number = self.parts;
        let upload = self.upload.clone();
        let control = self.control.clone();
        let io_counters = self.io_counters.clone();
        let reservation = match control.as_ref().map(|control| control.reserve_memory(size)).transpose() {
            Ok(reservation) => reservation,
            Err(error) => return futures::future::ready(Err(object_error(error.into()))).boxed(),
        };
        let content: Vec<Bytes> = payload
            .into_iter()
            .map(|bytes| {
                Bytes::from_owner(BudgetedBytes {
                    bytes,
                    _reservation: reservation.clone(),
                })
            })
            .collect();
        async move {
            let permit = match &control {
                Some(control) => Some(control.acquire_io().await.map_err(|error| object_error(error.into()))?),
                None => None,
            };
            tokio::spawn(async move {
                let _permit = permit;
                upload.put_part(number, content, size).await
            })
            .await
            .map_err(|error| object_error(owned_join_error(error)))?
            .map_err(object_error)?;
            io_counters.record_write(size, control.as_ref());
            Ok(())
        }
        .boxed()
    }

    async fn complete(&mut self) -> object_store_lance::Result<PutResult> {
        if self.aborted {
            return Err(unsupported("multipart session has been aborted"));
        }
        if let Some(metadata) = &self.completed {
            return Ok(put_result(metadata));
        }
        let permit = match &self.control {
            Some(control) => Some(control.acquire_io().await.map_err(|error| object_error(error.into()))?),
            None => None,
        };
        let upload = self.upload.clone();
        let parts = self.parts;
        let metadata = tokio::spawn(async move {
            let _permit = permit;
            upload.complete(parts).await
        })
        .await
        .map_err(|error| object_error(owned_join_error(error)))?
        .map_err(object_error)?;
        self.io_counters.record_write(0, self.control.as_ref());
        if metadata.size != self.length {
            return Err(object_error(LanceManifestError::LengthMismatch {
                expected: self.length,
                actual: metadata.size,
            }));
        }
        bind_data_identity(&self.references, self.location.clone(), metadata.clone()).map_err(object_error)?;
        self.completed = Some(metadata.clone());
        Ok(put_result(&metadata))
    }

    async fn abort(&mut self) -> object_store_lance::Result<()> {
        if self.completed.is_some() || self.aborted {
            return Ok(());
        }
        let upload = self.upload.clone();
        tokio::spawn(async move { upload.abort().await })
            .await
            .map_err(|error| object_error(owned_join_error(error)))?
            .map_err(object_error)?;
        self.aborted = true;
        Ok(())
    }
}

fn require_revision(revision: Option<uuid::Uuid>) -> Result<uuid::Uuid, LanceManifestError> {
    revision
        .filter(|value| !value.is_nil())
        .ok_or(LanceManifestError::ReferenceMismatch {
            reason: "Vector manifest requires a non-nil body revision",
        })
}

fn check_metadata(reference: &CatalogMetadataRef, metadata: &TableCatalogObjectMetadata) -> Result<(), LanceManifestError> {
    if metadata.size != reference.content_length() {
        return Err(LanceManifestError::LengthMismatch {
            expected: reference.content_length(),
            actual: metadata.size,
        });
    }
    if metadata.body_revision != reference.body_revision().map(|value| value.as_uuid())
        || metadata.etag.as_deref() != reference.etag()
    {
        return Err(LanceManifestError::ReferenceMismatch {
            reason: "HEAD differs from the committed body identity",
        });
    }
    Ok(())
}

fn object_error(error: LanceManifestError) -> object_store_lance::Error {
    match error {
        LanceManifestError::ObjectNotFound { ref key } => object_store_lance::Error::NotFound {
            path: key.clone(),
            source: Box::new(error),
        },
        LanceManifestError::CandidateAlreadyExists { ref key } => object_store_lance::Error::AlreadyExists {
            path: key.clone(),
            source: Box::new(error),
        },
        other => object_store_lance::Error::Generic {
            store: "RustFS managed Lance objects",
            source: Box::new(other),
        },
    }
}

fn unsupported(operation: &'static str) -> object_store_lance::Error {
    object_store_lance::Error::NotSupported {
        source: operation.into(),
    }
}

fn object_meta(location: &Path, metadata: &TableCatalogObjectMetadata) -> Result<ObjectMeta, LanceManifestError> {
    let last_modified = metadata
        .mod_time
        .map(|value| DateTime::from_timestamp(value.unix_timestamp(), value.nanosecond()))
        .unwrap_or(Some(DateTime::<Utc>::UNIX_EPOCH))
        .ok_or(LanceManifestError::ReferenceMismatch {
            reason: "object timestamp is outside the supported range",
        })?;
    Ok(ObjectMeta {
        location: location.clone(),
        last_modified,
        size: metadata.size,
        e_tag: metadata.etag.clone(),
        version: metadata.body_revision.map(|value| value.to_string()),
    })
}

#[async_trait]
impl ObjectStore for ManagedObjectStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, options: PutOptions) -> object_store_lance::Result<PutResult> {
        if matches!(options.mode, PutMode::Update(_)) || !options.tags.is_empty() || !options.attributes.is_empty() {
            return Err(unsupported("Dataset objects require untagged immutable writes"));
        }
        let key = self.data_key(location).map_err(object_error)?;
        if payload.content_length() > MULTIPART_CHUNK_BYTES {
            let mut upload = self.put_multipart_opts(location, PutMultipartOptions::default()).await?;
            let mut part = Vec::new();
            let mut size = 0;
            for mut bytes in payload {
                while !bytes.is_empty() {
                    let count = (MULTIPART_CHUNK_BYTES - size).min(bytes.len());
                    part.push(bytes.split_to(count));
                    size += count;
                    if size == MULTIPART_CHUNK_BYTES {
                        if let Err(error) = upload.put_part(std::mem::take(&mut part).into_iter().collect()).await {
                            return Err(abort_failed_upload(upload.as_mut(), error).await);
                        }
                        size = 0;
                    }
                }
            }
            if size > 0
                && let Err(error) = upload.put_part(part.into_iter().collect()).await
            {
                return Err(abort_failed_upload(upload.as_mut(), error).await);
            }
            return match upload.complete().await {
                Ok(completed) => Ok(completed),
                Err(error) => Err(abort_failed_upload(upload.as_mut(), error).await),
            };
        }
        let expected_length = payload.content_length() as u64;
        let _buffer_reservation = self
            .control
            .get()
            .map(|control| control.reserve_memory(expected_length))
            .transpose()
            .map_err(|error| object_error(error.into()))?;
        let mut bytes = BytesMut::with_capacity(payload.content_length());
        for part in payload {
            bytes.extend_from_slice(&part);
        }
        let metadata = self.create_owned(&key, bytes.freeze()).await.map_err(object_error)?;
        if metadata.size != expected_length {
            return Err(object_error(LanceManifestError::LengthMismatch {
                expected: expected_length,
                actual: metadata.size,
            }));
        }
        bind_data_identity(&self.data_references, location.clone(), metadata.clone()).map_err(object_error)?;
        Ok(put_result(&metadata))
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store_lance::Result<Box<dyn MultipartUpload>> {
        if !options.tags.is_empty() || !options.attributes.is_empty() {
            return Err(unsupported("Dataset multipart requires untagged immutable writes"));
        }
        let key = self.data_key(location).map_err(object_error)?;
        self.access
            .check(key.as_str(), ManagedObjectOperation::CreateMultipart)
            .map_err(|source| object_error(source.into()))?;
        let permit = match self.control.get() {
            Some(control) => Some(control.acquire_io().await.map_err(|error| object_error(error.into()))?),
            None => None,
        };
        let objects = self.objects.clone();
        let access = self.access.clone();
        let upload = tokio::spawn(async move {
            let _permit = permit;
            objects.create_multipart(&access, &key).await
        })
        .await
        .map_err(|error| object_error(owned_join_error(error)))?
        .map_err(object_error)?;
        self.io_counters.record_write(0, self.control.get());
        Ok(Box::new(DatasetMultipart {
            upload,
            location: location.clone(),
            references: self.data_references.clone(),
            parts: 0,
            length: 0,
            completed: None,
            aborted: false,
            control: self.control.get().cloned(),
            io_counters: self.io_counters.clone(),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store_lance::Result<GetResult> {
        let operation = if options.head {
            ManagedObjectOperation::Head
        } else if options.range.is_some() {
            ManagedObjectOperation::Range
        } else {
            ManagedObjectOperation::Get
        };
        self.access
            .check(location.as_ref(), operation)
            .map_err(|source| object_error(source.into()))?;
        if let Some(reference) = self.data_reference(location).map_err(object_error)? {
            let result = self.get_data(location, options, reference).await?;
            let length = result.range.end - result.range.start;
            let Some(control) = self
                .control
                .get()
                .filter(|_| operation != ManagedObjectOperation::Head && length > DATA_READ_CHUNK_BYTES)
            else {
                return Ok(result);
            };
            let reservation = control.reserve_memory(length).map_err(|error| object_error(error.into()))?;
            let GetResult {
                payload,
                meta,
                range,
                attributes,
                extensions,
            } = result;
            let GetResultPayload::Stream(mut chunks) = payload else {
                return Err(unsupported("managed Dataset read returned a local file"));
            };
            let capacity = usize::try_from(length).map_err(|_| unsupported("Dataset range exceeds address space"))?;
            let output = stream::once(async move {
                use futures::TryStreamExt;
                let mut bytes = BytesMut::with_capacity(capacity);
                while let Some(chunk) = chunks.try_next().await? {
                    bytes.extend_from_slice(&chunk);
                }
                Ok(Bytes::from_owner(BudgetedBytes {
                    bytes: bytes.freeze(),
                    _reservation: Some(reservation),
                }))
            })
            .boxed();
            return Ok(GetResult {
                payload: GetResultPayload::Stream(output),
                meta,
                range,
                attributes,
                extensions,
            });
        }
        let reference = self.reference(location).map_err(object_error)?;
        let object = self.read_exact(&reference).await.map_err(object_error)?;
        let metadata = TableCatalogObjectMetadata {
            body_revision: object.body_revision,
            etag: object.etag.clone(),
            mod_time: object.mod_time,
            size: object.data.len() as u64,
        };
        let meta = object_meta(location, &metadata).map_err(object_error)?;
        options.check_preconditions(&meta)?;
        if options.version.is_some() && options.version != meta.version {
            return Err(object_store_lance::Error::Precondition {
                path: location.to_string(),
                source: "requested body revision differs from the Catalog reference".into(),
            });
        }
        let range = options
            .range
            .as_ref()
            .map(|range| range.as_range(meta.size))
            .transpose()
            .map_err(|source| object_store_lance::Error::Generic {
                store: "RustFS managed Lance objects",
                source: Box::new(source),
            })?
            .unwrap_or(0..meta.size);
        let bytes = if options.head {
            Bytes::new()
        } else {
            object.into_bytes().slice(range.start as usize..range.end as usize)
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            meta,
            range,
            attributes: Attributes::default(),
            extensions: Default::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store_lance::Result<Path>>,
    ) -> BoxStream<'static, object_store_lance::Result<Path>> {
        #[cfg(test)]
        let attempts = self.delete_attempts.clone();
        locations
            .map(move |result| {
                #[cfg(test)]
                attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                result.and_then(|_| Err(unsupported("managed manifest deletion requires Catalog retention authorization")))
            })
            .boxed()
    }

    fn list(&self, _prefix: Option<&Path>) -> BoxStream<'static, object_store_lance::Result<ObjectMeta>> {
        stream::once(async { Err(unsupported("manifest discovery is owned by Catalog")) }).boxed()
    }

    async fn list_with_delimiter(&self, _prefix: Option<&Path>) -> object_store_lance::Result<ListResult> {
        Err(unsupported("manifest discovery is owned by Catalog"))
    }

    async fn copy_opts(&self, _from: &Path, _to: &Path, _options: CopyOptions) -> object_store_lance::Result<()> {
        Err(unsupported("managed manifest copying is not available"))
    }
}

#[derive(Debug)]
pub(super) struct ManagedStoreProvider {
    pub store: Arc<ManagedObjectStore>,
    pub encryption_descriptor_sha256: String,
}

#[async_trait]
impl ObjectStoreProvider for ManagedStoreProvider {
    async fn new_store(&self, url: Url, params: &ObjectStoreParams) -> lance_core::Result<LanceObjectStore> {
        let prefix = self.calculate_object_store_prefix(&url, None)?;
        let mut store = LanceObjectStore::new(
            self.store.clone(),
            url,
            params.resolved_block_size()?,
            None,
            false,
            false,
            self.store.limits.max_concurrent_reads.get(),
            0,
            None,
        );
        store.store_prefix = prefix;
        Ok(store)
    }

    fn calculate_object_store_prefix(&self, url: &Url, _options: Option<&HashMap<String, String>>) -> lance_core::Result<String> {
        let access = self.store.access();
        if url.scheme() != "rustfs-vector"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.port().is_some()
            || url.fragment().is_some()
            || url.host_str() != Some(access.bucket().storage_bucket_id().as_str())
        {
            return Err(lance_core::Error::invalid_input("URL differs from the bound Vector bucket"));
        }
        let extracted_path = Path::from_url_path(url.path())
            .map_err(|err| lance_core::Error::invalid_input(format!("invalid Vector dataset URL path: {err}")))?;
        let expected_path = Path::from(access.allowed_prefix().trim_end_matches('/'));
        if extracted_path != expected_path {
            return Err(lance_core::Error::invalid_input("URL path differs from the bound Vector dataset prefix"));
        }
        let expected_incarnation = access.bucket().incarnation().as_uuid().to_string();
        let mut incarnation = None;
        let mut encryption = None;
        for (key, value) in url.query_pairs() {
            match key.as_ref() {
                "incarnation" if incarnation.is_none() => incarnation = Some(value),
                "encryption" if encryption.is_none() => encryption = Some(value),
                _ => {
                    return Err(lance_core::Error::invalid_input(
                        "URL query carries unexpected or duplicate Vector namespace parameters",
                    ));
                }
            }
        }
        if incarnation.as_deref() != Some(expected_incarnation.as_str()) {
            return Err(lance_core::Error::invalid_input(
                "URL incarnation differs from the bound Vector bucket incarnation",
            ));
        }
        if encryption.as_deref() != Some(self.encryption_descriptor_sha256.as_str()) {
            return Err(lance_core::Error::invalid_input(
                "URL encryption binding differs from the bound Vector index encryption",
            ));
        }
        Ok(format!(
            "rustfs-vector${}${}${}${}",
            access.bucket().storage_bucket_id().as_str(),
            expected_incarnation,
            access.table_id().as_str(),
            self.encryption_descriptor_sha256
        ))
    }
}

pub(super) struct BudgetedRead {
    object: TableCatalogObject,
    _reservation: Option<Arc<crate::table_catalog::VectorMaintenanceMemoryReservation>>,
}
impl std::ops::Deref for BudgetedRead {
    type Target = TableCatalogObject;
    fn deref(&self) -> &Self::Target {
        &self.object
    }
}
impl AsRef<[u8]> for BudgetedRead {
    fn as_ref(&self) -> &[u8] {
        &self.object.data
    }
}
impl BudgetedRead {
    pub(super) fn into_bytes(self) -> Bytes {
        Bytes::from_owner(self)
    }
}
struct BudgetedBytes {
    bytes: Bytes,
    _reservation: Option<Arc<crate::table_catalog::VectorMaintenanceMemoryReservation>>,
}
impl AsRef<[u8]> for BudgetedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
fn owned_join_error(source: tokio::task::JoinError) -> LanceManifestError {
    LanceManifestError::Storage {
        operation: "join owned maintenance I/O",
        source: Box::new(source),
    }
}

fn data_metadata_reference(
    key: CatalogObjectKey,
    size: u64,
    revision: uuid::Uuid,
    etag: Option<String>,
) -> Result<CatalogMetadataRef, LanceManifestError> {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(b"rustfs.vector.data-metadata-identity.v1\0");
    digest.update(key.as_str().as_bytes());
    digest.update([0]);
    digest.update(size.to_be_bytes());
    digest.update(revision.as_bytes());
    if let Some(etag) = &etag {
        digest.update([1]);
        digest.update(etag.as_bytes());
    } else {
        digest.update([0]);
    }
    Ok(CatalogMetadataRef::try_from_identity(
        key,
        size,
        crate::table_catalog::CatalogContentSha256::from_bytes(digest.finalize().into()),
        crate::table_catalog::CatalogBodyRevision::try_new(revision)?,
        etag,
    )?)
}

impl ManagedObjectStore {
    /// Data-file evidence binds physical object metadata. Manifest references carry a digest of the bytes.
    pub(super) fn gc_data_reference(&self, key: &CatalogObjectKey) -> Result<CatalogMetadataRef, LanceManifestError> {
        let metadata = self.bound_data_metadata(key)?;
        let revision = require_revision(metadata.body_revision)?;
        data_metadata_reference(key.clone(), metadata.size, revision, metadata.etag)
    }

    /// The SDK fault receipt records the digest of the uploaded bytes before publication.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) async fn sdk_receipt_data_reference(
        &self,
        key: &CatalogObjectKey,
    ) -> Result<CatalogMetadataRef, LanceManifestError> {
        use futures::TryStreamExt;
        use sha2::{Digest, Sha256};

        self.access.check(key.as_str(), ManagedObjectOperation::Get)?;
        let metadata = self.bound_data_metadata(key)?;
        let mut chunks = self
            .get_data(&Path::from(key.as_str()), GetOptions::default(), metadata.clone())
            .await?
            .into_stream();
        let mut digest = Sha256::new();
        let mut length = 0_u64;
        while let Some(bytes) = chunks.try_next().await? {
            length = length
                .checked_add(bytes.len() as u64)
                .ok_or(LanceManifestError::ReferenceMismatch {
                    reason: "SDK receipt byte count overflowed",
                })?;
            digest.update(&bytes);
        }
        if length != metadata.size {
            return Err(LanceManifestError::LengthMismatch {
                expected: metadata.size,
                actual: length,
            });
        }
        Ok(CatalogMetadataRef::try_from_identity(
            key.clone(),
            length,
            crate::table_catalog::CatalogContentSha256::from_bytes(digest.finalize().into()),
            crate::table_catalog::CatalogBodyRevision::try_new(require_revision(metadata.body_revision)?)?,
            metadata.etag,
        )?)
    }

    pub(super) fn discover_exact_candidate<'a>(
        &'a self,
        key: &'a CatalogObjectKey,
    ) -> BoxFuture<'a, Result<Option<CatalogMetadataRef>, LanceManifestError>> {
        Box::pin(async move {
            let metadata = match self.head_owned(key).await {
                Ok(metadata) => metadata,
                Err(LanceManifestError::ObjectNotFound { .. }) => return Ok(None),
                Err(error) => return Err(error),
            };
            self.check_length(metadata.size)?;
            let object = self
                .read_owned(key, None, require_revision(metadata.body_revision)?, metadata.size)
                .await?;
            let reference = CatalogMetadataRef::from_read(key.clone(), &object)?;
            check_metadata(&reference, &metadata)?;
            self.bind_reference(&reference)?;
            Ok(Some(reference))
        })
    }
}
