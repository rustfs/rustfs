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

//! Local storage boundary for `rustfs-table-catalog`.

use std::sync::Arc;
use std::time::Duration;

use rustfs_ecstore::api::bucket::BucketIncarnationFenceGuard as EcstoreBucketIncarnationFenceGuard;
use rustfs_ecstore::api::bucket::metadata::{
    BUCKET_TABLE_CATALOG_META_PREFIX as ECSTORE_BUCKET_TABLE_CATALOG_META_PREFIX,
    BUCKET_TABLE_CATALOG_TABLE_BUCKETS_PREFIX as ECSTORE_BUCKET_TABLE_CATALOG_TABLE_BUCKETS_PREFIX,
    BUCKET_TABLE_CONFIG as ECSTORE_BUCKET_TABLE_CONFIG, BUCKET_TABLE_RESERVED_PREFIX as ECSTORE_BUCKET_TABLE_RESERVED_PREFIX,
    BUCKET_VECTOR_STORAGE_PREFIX as ECSTORE_BUCKET_VECTOR_STORAGE_PREFIX, BucketMetadata as EcstoreBucketMetadata,
    table_catalog_path_hash as ecstore_table_catalog_path_hash,
};
use rustfs_ecstore::api::bucket::metadata_sys::get as ecstore_get_bucket_metadata;
use rustfs_ecstore::api::bucket::utils::check_valid_bucket_name_strict as ecstore_check_valid_bucket_name_strict;
use rustfs_ecstore::api::disk::RUSTFS_META_BUCKET as ECSTORE_RUSTFS_META_BUCKET;
use rustfs_ecstore::api::error::{Error as EcstoreError, StorageError as EcstoreStorageError};
use rustfs_ecstore::api::object::{WriteCommitGuard as EcstoreWriteCommitGuard, WriteCompletion as EcstoreWriteCompletion};
use rustfs_ecstore::api::set_disk::get_lock_acquire_timeout as ecstore_get_lock_acquire_timeout;
use rustfs_ecstore::api::storage::ECStore as EcstoreStore;
use rustfs_storage_api as storage_contracts;

/// Server context port consumed by background table-rename recovery and
/// periodic table/vector maintenance runtimes without coupling this crate to
/// `rustfs::app::context::ServerContextSlot`.
pub trait CatalogServerContext: Send + Sync + 'static {
    fn installed_object_store(&self) -> Option<Arc<EcstoreStore>>;

    fn has_installed_app_context(&self) -> bool {
        self.installed_object_store().is_some()
    }
}

/// Stand-in server context with no installed application context, used by unit
/// tests that exercise scheduler draining without an installed server slot.
#[derive(Debug, Default, Clone, Copy)]
pub struct UninstalledCatalogServerContext;

impl UninstalledCatalogServerContext {
    pub fn new() -> Arc<Self> {
        Arc::new(Self)
    }
}

impl CatalogServerContext for UninstalledCatalogServerContext {
    fn installed_object_store(&self) -> Option<Arc<EcstoreStore>> {
        None
    }
}

pub type BucketIncarnationFenceGuard = EcstoreBucketIncarnationFenceGuard;
pub type BucketMetadata = EcstoreBucketMetadata;
pub type StorageError = EcstoreStorageError;

#[async_trait::async_trait]
pub trait ManagedBucketStorage: Send + Sync {
    async fn get_managed_bucket_metadata(&self, bucket: &str) -> Result<Arc<BucketMetadata>, StorageError>;

    /// Only a durable record for the exact, no longer live incarnation proves deletion.
    async fn managed_bucket_retired(&self, _bucket: &str, _incarnation: uuid::Uuid) -> Result<bool, StorageError> {
        Ok(false)
    }

    async fn acquire_managed_bucket_fence(
        &self,
        bucket: &str,
        expected: uuid::Uuid,
    ) -> Result<BucketIncarnationFenceGuard, StorageError>;

    fn validate_managed_bucket_fence(&self, guard: &BucketIncarnationFenceGuard, bucket: &str) -> Result<(), StorageError>;

    async fn set_vector_bucket_retiring_state(
        &self,
        identity: &self::table::managed::BucketHandle,
        retiring: bool,
    ) -> Result<(), StorageError> {
        let _ = (identity, retiring);
        Ok(())
    }
}

#[async_trait::async_trait]
impl ManagedBucketStorage for EcstoreStore {
    async fn get_managed_bucket_metadata(&self, bucket: &str) -> Result<Arc<BucketMetadata>, StorageError> {
        self.get_bucket_metadata_from_disk(bucket).await
    }

    async fn managed_bucket_retired(&self, bucket: &str, incarnation: uuid::Uuid) -> Result<bool, StorageError> {
        self.is_vector_bucket_retired_for_maintenance(bucket, incarnation).await
    }

    async fn acquire_managed_bucket_fence(
        &self,
        bucket: &str,
        expected: uuid::Uuid,
    ) -> Result<BucketIncarnationFenceGuard, StorageError> {
        self.acquire_bucket_incarnation_fence(bucket, expected).await
    }

    fn validate_managed_bucket_fence(&self, guard: &BucketIncarnationFenceGuard, bucket: &str) -> Result<(), StorageError> {
        self.validate_bucket_incarnation_fence(guard, bucket)
    }

    async fn set_vector_bucket_retiring_state(
        &self,
        identity: &self::table::managed::BucketHandle,
        retiring: bool,
    ) -> Result<(), StorageError> {
        EcstoreStore::set_vector_bucket_retiring_state(self, identity, retiring).await
    }
}

pub(crate) mod startup {
    pub(crate) mod services {
        #[cfg(any(test, feature = "test-support"))]
        pub(crate) type ECStore = super::super::EcstoreStore;
        #[cfg(test)]
        pub(crate) use super::super::UninstalledCatalogServerContext as ServerContextSlot;
    }
}

pub(crate) mod table {
    use super::*;

    pub(crate) mod managed {
        pub(crate) use super::super::BucketIncarnationFenceGuard;
        pub(crate) use super::super::storage_contracts::bucket::{
            AccountNamespaceId, BUCKET_LIFECYCLE_LOCK_OBJECT, BucketHandle, BucketIdentityError, BucketIncarnation, BucketKind,
            BucketPublicName, ManagedTableId, StorageBucketId,
        };
    }

    pub(crate) mod contract {
        pub(crate) mod http {
            pub(crate) use super::super::super::storage_contracts::HTTPPreconditions;
        }

        pub(crate) mod list {
            pub(crate) use super::super::super::storage_contracts::{
                AuthoritativeListOperations, ListObjectVersionsInfo, ListObjectsV2Info, ListOperations, ObjectInfoOrErr,
                WalkOptions,
            };
        }

        pub(crate) mod namespace {
            pub(crate) use super::super::super::storage_contracts::NamespaceLocking;
        }

        pub(crate) mod multipart {
            pub(crate) use super::super::super::storage_contracts::MultipartUploadInspection;
        }

        pub(crate) mod object {
            pub(crate) use super::super::super::storage_contracts::{ObjectIO, ObjectOperations};
        }

        pub(crate) mod range {
            pub(crate) use super::super::super::storage_contracts::HTTPRangeSpec;
        }
    }

    pub(crate) const BUCKET_TABLE_CATALOG_META_PREFIX: &str = ECSTORE_BUCKET_TABLE_CATALOG_META_PREFIX;
    pub(crate) const BUCKET_TABLE_CATALOG_TABLE_BUCKETS_PREFIX: &str = ECSTORE_BUCKET_TABLE_CATALOG_TABLE_BUCKETS_PREFIX;
    pub(crate) const BUCKET_TABLE_CONFIG: &str = ECSTORE_BUCKET_TABLE_CONFIG;
    pub(crate) const BUCKET_TABLE_RESERVED_PREFIX: &str = ECSTORE_BUCKET_TABLE_RESERVED_PREFIX;
    pub(crate) const BUCKET_VECTOR_STORAGE_PREFIX: &str = ECSTORE_BUCKET_VECTOR_STORAGE_PREFIX;
    pub(crate) const RUSTFS_META_BUCKET: &str = ECSTORE_RUSTFS_META_BUCKET;

    pub(crate) type Error = EcstoreError;
    pub(crate) type StorageError = EcstoreStorageError;
    pub(crate) type WriteCommitGuard = EcstoreWriteCommitGuard;
    pub(crate) type WriteCompletion = EcstoreWriteCompletion;

    pub(crate) type StorageDeletedObject = storage_contracts::DeletedObject;
    pub(crate) type StorageObjectToDelete = storage_contracts::ObjectToDelete;
    pub(crate) type StorageGetObjectReader = <EcstoreStore as storage_contracts::ObjectIO>::GetObjectReader;
    pub(crate) type StoragePutObjReader = <EcstoreStore as storage_contracts::ObjectIO>::PutObjectReader;
    pub(crate) type StorageObjectInfo = <EcstoreStore as storage_contracts::ObjectIO>::ObjectInfo;
    pub(crate) type StorageObjectOptions = <EcstoreStore as storage_contracts::ObjectIO>::ObjectOptions;

    pub(crate) fn check_valid_bucket_name_strict(bucket: &str) -> Result<(), StorageError> {
        ecstore_check_valid_bucket_name_strict(bucket)
    }

    pub(crate) async fn get_bucket_metadata(bucket: &str) -> Result<Arc<BucketMetadata>, StorageError> {
        ecstore_get_bucket_metadata(bucket).await
    }

    pub(crate) fn get_lock_acquire_timeout() -> Duration {
        ecstore_get_lock_acquire_timeout()
    }

    pub(crate) fn table_catalog_path_hash(value: &str) -> String {
        ecstore_table_catalog_path_hash(value)
    }

    pub(crate) fn spawn_traced_join<F>(fut: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        tokio::spawn(tracing::Instrument::instrument(fut, tracing::Span::current()))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) mod test_support {
        pub(crate) use super::super::storage_contracts::BucketOperations;
        #[cfg(test)]
        pub(crate) use super::super::storage_contracts::{BUCKET_LIFECYCLE_LOCK_OBJECT, MakeBucketOptions};
    }
}
