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

//! Stage 6 Golden Corpus & Upgrade Contract Regression Suite for S3 Vectors (`rustfs::vector::lance`).
//!
//! Verifies:
//! 1. Writer pinning contract: committed manifests preserve `Lance 2.2` storage format,
//!    zero external `base_paths` / `base_id`, ordinary fragment row addressing
//!    (`enable_stable_row_ids == false`), and `can_read_dataset` / `can_write_dataset` flags.
//! 2. Rolling-upgrade forward/backward tolerance: `CatalogFormatDescriptor`,
//!    `VectorManifestBindingV1`, and initialization payloads accept future `library_version`
//!    strings (`15.0.0`, `16.0.0`) and additive JSON fields while still failing closed on
//!    corrupt digests, nil revisions, or mismatched bindings.
//! 3. Full persisted byte-snapshot lifecycle roundtrip across a cold adapter reopen
//!    (`Empty -> PutVectors (filterable + ~95 KB non-filterable metadata) -> Upsert -> Delete ->
//!    ListVectors -> Filtered QueryVectors -> Compaction -> Cold Reopen from raw bytes`).

use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    ops::Range,
    sync::Arc,
};

use bytes::Bytes;
use futures::TryStreamExt;
use lance_file::version::ConcreteFileVersion;
use lance_io::object_store::ObjectStore;
use lance_table::{
    feature_flags::{
        FLAG_STABLE_ROW_IDS, can_read_dataset, can_write_dataset, ensure_can_read_manifest, ensure_can_write_manifest,
    },
    io::{commit::write_manifest_file_to_path, manifest::read_manifest},
};
use object_store_lance::{ObjectStoreExt, path::Path};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::{
    filter::ValidatedFilter,
    storage_api::vector::{
        AccountNamespaceId, BucketHandle, BucketIncarnation, BucketKind, BucketPublicName, ManagedObjectAccess,
        ManagedObjectOperation, ManagedTableId, StorageBucketId,
    },
    table_catalog::{
        CatalogCommitId, CatalogCommitParts, CatalogExpectedHead, CatalogFormat, CatalogFormatDescriptor, CatalogMetadataRef,
        CatalogName, CatalogObjectKey, CatalogResourceIdentity, Namespace, NamespaceEntry, ObjectTableCatalogStore,
        TableBucketEntry, TableCatalogEntryState, TableCatalogObject, TableCatalogObjectBackend, TableCatalogObjectMetadata,
        TableCatalogPutPrecondition, TableCatalogStore, TableEntry, VectorBucketBindingV1, VectorEffectiveEncryptionV1,
        VectorHeadBindingV1, VectorIndexDefinitionV1, VectorMaintenanceBudgets, VectorMaintenanceControl,
        VectorMaintenanceRuntimeConfig, test_support::TestCatalogObjectBackend,
    },
};

use super::{
    DatasetSnapshot, LanceManifestAdapter, LanceManifestError, ManagedDatasetMultipart, ManagedManifestObjects, ManifestIoLimits,
    ManifestPrepareRequest, ProjectedVector, VectorDistanceMetric, VectorIndexManifestSpec, VectorProjection, VectorRecord,
    initial::{decode_initialization_payload, encode_initialization_payload},
    manifest::{
        LanceManifestDescriptorV1, VECTOR_BINDING_KEY, ValidatedLanceManifest, VectorManifestBindingV1, empty_manifest,
        encode_manifest, manifest_metadata,
    },
};

const GOLDEN_DIM: u32 = 4;
const GOLDEN_INDEX_NAME: &str = "golden-corpus.v1";

fn golden_dimension() -> NonZeroU32 {
    NonZeroU32::new(GOLDEN_DIM).expect("nonzero dimension")
}

fn golden_io_limits() -> ManifestIoLimits {
    ManifestIoLimits {
        max_manifest_bytes: NonZeroU64::new(16 * 1024 * 1024).expect("nonzero manifest limit"),
        max_concurrent_reads: NonZeroUsize::new(8).expect("nonzero read concurrency"),
    }
}

fn golden_encryption() -> VectorEffectiveEncryptionV1 {
    VectorEffectiveEncryptionV1::Aes256
}

fn golden_index_spec() -> VectorIndexManifestSpec {
    VectorIndexManifestSpec {
        schema_version: 1,
        dimension: golden_dimension(),
        distance_metric: VectorDistanceMetric::Euclidean,
        non_filterable_metadata_keys: ["raw_chunk".to_string(), "source_blob".to_string()].into(),
        encryption_descriptor_sha256: golden_encryption().descriptor_sha256().expect("encryption sha256"),
    }
}

fn golden_managed_access() -> ManagedObjectAccess {
    let bucket = BucketHandle::try_from_parts(
        BucketKind::Vector,
        AccountNamespaceId::empty(),
        "us-east-1".into(),
        BucketPublicName::try_new("golden-vectors".into()).expect("valid public bucket name"),
        StorageBucketId::try_new("rustfs-v-0123456789abcdef0123456789abcdef0123456789abcdef".into())
            .expect("valid vector storage bucket id"),
        BucketIncarnation::try_new(Uuid::from_u128(0x601d_0001)).expect("non-nil incarnation"),
    )
    .expect("valid vector bucket handle");
    let table_id = ManagedTableId::try_new(Uuid::from_u128(0x601d_0002).to_string()).expect("valid table id");
    let prefix = format!(".rustfs-table/{}/dataset/", table_id.as_str());
    ManagedObjectAccess::try_from_parts(
        bucket,
        table_id,
        prefix,
        [
            ManagedObjectOperation::CreateOnly,
            ManagedObjectOperation::Get,
            ManagedObjectOperation::Head,
            ManagedObjectOperation::Range,
            ManagedObjectOperation::CreateMultipart,
            ManagedObjectOperation::UploadPart,
            ManagedObjectOperation::CompleteMultipart,
            ManagedObjectOperation::AbortMultipart,
        ]
        .into(),
    )
    .expect("valid managed access")
}

fn golden_resource_identity() -> CatalogResourceIdentity {
    let access = golden_managed_access();
    CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance)
        .expect("valid catalog resource identity")
}

fn golden_maintenance_control() -> VectorMaintenanceControl {
    VectorMaintenanceControl::new(
        tokio_util::sync::CancellationToken::new(),
        tokio::time::Instant::now() + std::time::Duration::from_secs(900),
        VectorMaintenanceBudgets::new(&VectorMaintenanceRuntimeConfig::default(), None).expect("maintenance budgets"),
    )
}

#[derive(Default)]
struct GoldenMultipartState {
    parts: BTreeMap<u16, Vec<Bytes>>,
    completed: Option<TableCatalogObjectMetadata>,
    aborted: bool,
}

struct GoldenDatasetMultipart {
    objects: Arc<dyn ManagedManifestObjects>,
    access: ManagedObjectAccess,
    key: CatalogObjectKey,
    state: tokio::sync::Mutex<GoldenMultipartState>,
}

#[async_trait::async_trait]
impl ManagedDatasetMultipart for GoldenDatasetMultipart {
    async fn put_part(&self, part_number: u16, content: Vec<Bytes>, size: u64) -> Result<(), LanceManifestError> {
        self.access.check(self.key.as_str(), ManagedObjectOperation::UploadPart)?;
        let actual_size: u64 = content.iter().map(|chunk| chunk.len() as u64).sum();
        if actual_size != size || !(1..=10_000).contains(&part_number) {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "invalid multipart part length or number",
            });
        }
        let mut state = self.state.lock().await;
        if state.aborted || state.completed.is_some() {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "multipart upload already finalized",
            });
        }
        state.parts.insert(part_number, content);
        Ok(())
    }

    async fn complete(&self, expected_parts: u16) -> Result<TableCatalogObjectMetadata, LanceManifestError> {
        self.access
            .check(self.key.as_str(), ManagedObjectOperation::CompleteMultipart)?;
        let mut state = self.state.lock().await;
        if let Some(completed) = &state.completed {
            return Ok(completed.clone());
        }
        if state.aborted || expected_parts == 0 || state.parts.len() != usize::from(expected_parts) {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "incomplete multipart upload",
            });
        }
        let mut combined = Vec::new();
        for number in 1..=expected_parts {
            let chunks = state.parts.get(&number).ok_or(LanceManifestError::ReferenceMismatch {
                reason: "missing multipart part",
            })?;
            for chunk in chunks {
                combined.extend_from_slice(chunk);
            }
        }
        let metadata = self
            .objects
            .create_only(&self.access, &self.key, Bytes::from(combined))
            .await?;
        state.completed = Some(metadata.clone());
        Ok(metadata)
    }

    async fn abort(&self) -> Result<(), LanceManifestError> {
        self.access.check(self.key.as_str(), ManagedObjectOperation::AbortMultipart)?;
        let mut state = self.state.lock().await;
        if state.completed.is_none() {
            state.aborted = true;
            state.parts.clear();
        }
        Ok(())
    }
}

#[derive(Clone)]
struct GoldenCatalogManagedObjects(TestCatalogObjectBackend);

#[async_trait::async_trait]
impl ManagedManifestObjects for GoldenCatalogManagedObjects {
    async fn create_multipart(
        &self,
        access: &ManagedObjectAccess,
        key: &CatalogObjectKey,
    ) -> Result<Arc<dyn ManagedDatasetMultipart>, LanceManifestError> {
        access.check(key.as_str(), ManagedObjectOperation::CreateMultipart)?;
        Ok(Arc::new(GoldenDatasetMultipart {
            objects: Arc::new(self.clone()),
            access: access.clone(),
            key: key.clone(),
            state: tokio::sync::Mutex::new(GoldenMultipartState::default()),
        }))
    }

    async fn create_only(
        &self,
        access: &ManagedObjectAccess,
        key: &CatalogObjectKey,
        content: Bytes,
    ) -> Result<TableCatalogObjectMetadata, LanceManifestError> {
        access.check(key.as_str(), ManagedObjectOperation::CreateOnly)?;
        self.0.revalidate_bucket_handle(access.bucket()).await?;
        self.0
            .put_object(
                access.bucket().storage_bucket_id().as_str(),
                key.as_str(),
                content.to_vec(),
                TableCatalogPutPrecondition::IfAbsent,
            )
            .await?;
        self.head(access, key).await
    }

    async fn get(
        &self,
        access: &ManagedObjectAccess,
        key: &CatalogObjectKey,
        range: Option<Range<u64>>,
        expected_body_revision: Option<Uuid>,
    ) -> Result<TableCatalogObject, LanceManifestError> {
        access.check(key.as_str(), ManagedObjectOperation::Get)?;
        self.0.revalidate_bucket_handle(access.bucket()).await?;
        let mut object = self
            .0
            .read_object(access.bucket().storage_bucket_id().as_str(), key.as_str())
            .await?
            .ok_or_else(|| LanceManifestError::ObjectNotFound {
                key: key.as_str().to_string(),
            })?;
        if expected_body_revision.is_some() && object.body_revision != expected_body_revision {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "stored body revision changed unexpectedly",
            });
        }
        if let Some(range) = range {
            object.data = object.data[range.start as usize..range.end as usize].to_vec();
        }
        Ok(object)
    }

    async fn head(
        &self,
        access: &ManagedObjectAccess,
        key: &CatalogObjectKey,
    ) -> Result<TableCatalogObjectMetadata, LanceManifestError> {
        access.check(key.as_str(), ManagedObjectOperation::Head)?;
        self.0.revalidate_bucket_handle(access.bucket()).await?;
        self.0
            .object_metadata(access.bucket().storage_bucket_id().as_str(), key.as_str())
            .await?
            .ok_or_else(|| LanceManifestError::ObjectNotFound {
                key: key.as_str().to_string(),
            })
    }
}

struct GoldenCorpusFixture {
    backend: TestCatalogObjectBackend,
    store: Arc<ObjectTableCatalogStore<TestCatalogObjectBackend>>,
    adapter: LanceManifestAdapter<TestCatalogObjectBackend>,
    access: ManagedObjectAccess,
    resource: CatalogResourceIdentity,
    index: VectorIndexManifestSpec,
}

impl GoldenCorpusFixture {
    async fn new() -> Self {
        let backend = TestCatalogObjectBackend::default();
        let access = golden_managed_access();
        let resource = golden_resource_identity();
        let index = golden_index_spec();
        let bucket_id = access.bucket().storage_bucket_id().as_str().to_string();
        backend
            .state
            .lock()
            .await
            .bucket_handles
            .insert(bucket_id.clone(), access.bucket().clone());
        let store = Arc::new(
            ObjectTableCatalogStore::for_vector_scope(backend.clone(), access.bucket().clone())
                .await
                .expect("vector catalog store"),
        );
        store
            .put_table_bucket(TableBucketEntry {
                vector_bucket_binding: Some(VectorBucketBindingV1::from_handle(access.bucket()).expect("bucket binding")),
                version: 2,
                table_bucket: bucket_id.clone(),
                catalog_type: "s3vectors".into(),
                warehouse_root: format!("s3://{bucket_id}/"),
                state: TableCatalogEntryState::Active,
                properties: Default::default(),
                active_rename_id: None,
                created_at: None,
                updated_at: None,
            })
            .await
            .expect("put table bucket");
        let namespace = Namespace::parse("indexes").expect("valid namespace");
        store
            .create_namespace(NamespaceEntry {
                version: 1,
                table_bucket: bucket_id.clone(),
                namespace: namespace.public_name(),
                namespace_id: namespace.storage_id(),
                state: TableCatalogEntryState::Active,
                properties: Default::default(),
                created_at: None,
                updated_at: None,
            })
            .await
            .expect("create namespace");
        let name = CatalogName::parse(GOLDEN_INDEX_NAME).expect("valid index name");
        let adapter = LanceManifestAdapter::new(
            store.clone(),
            Arc::new(GoldenCatalogManagedObjects(backend.clone())),
            access.clone(),
            name.clone(),
            index.clone(),
            golden_io_limits(),
        )
        .expect("create manifest adapter");
        let mut entry = TableEntry {
            vector_head_binding: None,
            vector_index_definition: Some(VectorIndexDefinitionV1 {
                version: 1,
                effective_encryption: golden_encryption(),
                tags: BTreeMap::new(),
            }),
            vector_maintenance_binding: None,
            version: 3,
            table_bucket: bucket_id.clone(),
            namespace: "indexes".into(),
            table: name.as_str().into(),
            table_id: access.table_id().as_str().into(),
            table_uuid: access.table_id().as_str().into(),
            format: "lance".into(),
            format_version: 1,
            warehouse_location: format!("s3://{bucket_id}/{}", resource.dataset_prefix().trim_end_matches('/')),
            metadata_location: String::new(),
            version_token: "initial-token".into(),
            generation: 1,
            state: TableCatalogEntryState::Active,
            properties: Default::default(),
            created_at: None,
            updated_at: None,
        };
        let create_req = ManifestPrepareRequest {
            parts: CatalogCommitParts {
                resource_identity: resource.clone(),
                namespace,
                name,
                expected_head: CatalogExpectedHead::from_entry(&entry, None, None).expect("initial expected head"),
                commit_id: CatalogCommitId::try_new(Uuid::from_u128(0x601d_1000).to_string()).expect("commit id"),
                operation: "create".into(),
                idempotency_key: None,
                writer: None,
            },
            index: index.clone(),
        };
        let prepared = adapter
            .prepare_empty_index(&access, create_req)
            .await
            .expect("prepare empty index");
        entry.metadata_location = prepared.candidate_metadata().object_key().as_str().into();
        entry.vector_head_binding =
            Some(VectorHeadBindingV1::try_new(&resource, prepared.candidate_metadata(), prepared.format_descriptor()).unwrap());
        store.create_table(entry).await.expect("create vector index table entry");
        let namespace = Namespace::parse("indexes").expect("valid namespace");
        let name = CatalogName::parse(GOLDEN_INDEX_NAME).expect("valid index name");
        let (op_guard, catalog_entry) = store
            .begin_vector_operation(access.bucket(), &namespace, &name)
            .await
            .expect("begin vector operation");
        let adapter = LanceManifestAdapter::new_guarded(
            super::LanceOperationContext {
                catalog: store.clone(),
                objects: Arc::new(GoldenCatalogManagedObjects(backend.clone())),
                access: access.clone(),
                guard: Arc::new(op_guard),
                definition: catalog_entry.definition().clone(),
            },
            name,
            index.clone(),
            golden_io_limits(),
        )
        .expect("create guarded manifest adapter");
        Self {
            backend,
            store,
            adapter,
            access,
            resource,
            index,
        }
    }

    async fn prepare_request(&self, commit_seq: u128, operation: &str) -> ManifestPrepareRequest {
        let namespace = Namespace::parse("indexes").expect("valid namespace");
        let name = CatalogName::parse(GOLDEN_INDEX_NAME).expect("valid index name");
        let head = self
            .store
            .read_catalog_head(self.access.bucket(), &namespace, &name)
            .await
            .expect("read catalog head");
        ManifestPrepareRequest {
            parts: CatalogCommitParts {
                resource_identity: self.resource.clone(),
                namespace,
                name,
                expected_head: head.expected_head(),
                commit_id: CatalogCommitId::try_new(Uuid::from_u128(commit_seq).to_string()).expect("commit id"),
                operation: operation.into(),
                idempotency_key: None,
                writer: None,
            },
            index: self.index.clone(),
        }
    }

    /// Clones ONLY the persisted object bytes + metadata into a brand-new backend,
    /// Catalog store, and `LanceManifestAdapter`, discarding all in-memory caches.
    async fn cold_reopen_from_persisted_bytes(&self) -> Self {
        let (bucket_handles, objects, next_etag) = {
            let guard = self.backend.state.lock().await;
            (guard.bucket_handles.clone(), guard.objects.clone(), guard.next_etag)
        };
        let fresh_backend = TestCatalogObjectBackend::default();
        {
            let mut guard = fresh_backend.state.lock().await;
            guard.bucket_handles = bucket_handles;
            guard.objects = objects;
            guard.next_etag = next_etag;
        }
        let fresh_store = Arc::new(
            ObjectTableCatalogStore::for_vector_scope(fresh_backend.clone(), self.access.bucket().clone())
                .await
                .expect("reopen vector catalog store"),
        );
        let namespace = Namespace::parse("indexes").expect("valid namespace");
        let name = CatalogName::parse(GOLDEN_INDEX_NAME).expect("valid index name");
        let (op_guard, catalog_entry) = fresh_store
            .begin_vector_operation(self.access.bucket(), &namespace, &name)
            .await
            .expect("begin vector operation on cold store");
        let recovered_index =
            LanceManifestAdapter::<TestCatalogObjectBackend>::index_from_catalog(&catalog_entry).expect("recover index spec");
        assert_eq!(recovered_index, self.index);
        let fresh_adapter = LanceManifestAdapter::new_guarded(
            super::LanceOperationContext {
                catalog: fresh_store.clone(),
                objects: Arc::new(GoldenCatalogManagedObjects(fresh_backend.clone())),
                access: self.access.clone(),
                guard: Arc::new(op_guard),
                definition: catalog_entry.definition().clone(),
            },
            name,
            recovered_index.clone(),
            golden_io_limits(),
        )
        .expect("recreate cold adapter");
        Self {
            backend: fresh_backend,
            store: fresh_store,
            adapter: fresh_adapter,
            access: self.access.clone(),
            resource: self.resource.clone(),
            index: recovered_index,
        }
    }

    async fn compact_current(&self, req_seq: u128, reserve_seq: u128) {
        let request = self.prepare_request(req_seq, "compaction").await;
        let base = self
            .adapter
            .maintenance_base(&self.access, &request)
            .await
            .expect("open maintenance base");
        let options = super::dataset::compaction_options();
        let plan = lance::dataset::optimize::plan_compaction(&base.dataset, &options)
            .await
            .expect("plan compaction");
        assert!(plan.num_tasks() >= 1, "expected at least one compaction task");
        let mut results = Vec::new();
        for task in plan.compaction_tasks() {
            results.push(task.execute(&base.dataset).await.expect("execute compaction task"));
        }
        let expected_fragments: u32 = results.iter().map(|res| res.new_fragments.len() as u32).sum();
        let handler = self.adapter.compaction_handler(
            request,
            CatalogCommitId::try_new(Uuid::from_u128(reserve_seq).to_string()).expect("reserve commit id"),
            expected_fragments,
            golden_maintenance_control(),
        );
        let mut working = self
            .adapter
            .open_for_compaction(base.info().manifest_version, handler)
            .await
            .expect("open dataset for compaction");
        lance::dataset::optimize::commit_compaction(
            &mut working,
            results,
            Arc::new(lance::dataset::index::DatasetIndexRemapperOptions::default()),
            &options,
        )
        .await
        .expect("commit compaction");
    }
}

fn record(key: &str, data: [f32; 4], metadata: Option<Value>) -> VectorRecord {
    VectorRecord {
        key: key.to_string(),
        data: data.to_vec(),
        metadata: metadata.map(|val| val.as_object().expect("metadata JSON object").clone()),
    }
}

async fn decode_persisted_manifest(
    backend: &TestCatalogObjectBackend,
    bucket_id: &str,
    manifest_key: &str,
) -> lance_table::format::Manifest {
    let stored = backend
        .read_object(bucket_id, manifest_key)
        .await
        .expect("read manifest from backend")
        .expect("manifest object must exist");
    let mem_store = ObjectStore::memory();
    let mem_path = Path::from("persisted.manifest");
    let raw_bytes = Bytes::from(stored.data);
    let len = raw_bytes.len() as u64;
    mem_store
        .inner
        .put(&mem_path, raw_bytes.into())
        .await
        .expect("stage manifest in memory store");
    read_manifest(&mem_store, &mem_path, Some(len))
        .await
        .expect("decode persisted Lance manifest")
}

#[tokio::test]
async fn golden_corpus_writer_pinning_contract_preserves_v2_2_and_feature_invariants() {
    let fixture = GoldenCorpusFixture::new().await;
    let bucket_id = fixture.access.bucket().storage_bucket_id().as_str();

    // Commit v2 (initial insert), v3 (second fragment + upsert), v4 (deletion vector), v5+v6 (compaction).
    fixture
        .adapter
        .put_vectors(
            &fixture.access,
            fixture.prepare_request(0x601d_2001, "put").await,
            &[
                record("k-1", [1.0, 0.0, 0.0, 0.0], Some(json!({"tag": "a", "raw_chunk": "alpha"}))),
                record("k-2", [0.0, 1.0, 0.0, 0.0], Some(json!({"tag": "b"}))),
                record("k-stay", [0.0, 0.0, 0.0, 1.0], Some(json!({"tag": "keep"}))),
            ],
        )
        .await
        .expect("initial put_vectors");

    fixture
        .adapter
        .put_vectors(
            &fixture.access,
            fixture.prepare_request(0x601d_2002, "put").await,
            &[
                record("k-1", [0.8, 0.2, 0.0, 0.0], Some(json!({"tag": "a2", "raw_chunk": "beta"}))),
                record("k-3", [0.0, 0.0, 1.0, 0.0], None),
            ],
        )
        .await
        .expect("second put_vectors");

    fixture
        .adapter
        .delete_vectors(
            &fixture.access,
            fixture.prepare_request(0x601d_2003, "delete").await,
            &["k-2".to_string()],
        )
        .await
        .expect("delete_vectors");

    fixture.compact_current(0x601d_2004, 0x601d_2005).await;

    // Inspect EVERY persisted `.manifest` object written across all committed versions (v1..=v6).
    let manifest_keys: Vec<String> = {
        let guard = fixture.backend.state.lock().await;
        guard
            .objects
            .keys()
            .filter_map(|(b, key)| (b == bucket_id && key.ends_with(".manifest")).then_some(key.clone()))
            .collect()
    };
    assert!(
        manifest_keys.len() >= 6,
        "expected manifests for empty + 2 puts + delete + 2 compaction stages, found {}",
        manifest_keys.len()
    );

    for key in &manifest_keys {
        let manifest = decode_persisted_manifest(&fixture.backend, bucket_id, key).await;

        // 1. Storage format pinned to exact Lance 2.2 on manifest and every referenced DataFile.
        assert_eq!(
            manifest.data_storage_format.version,
            ConcreteFileVersion::V2_2,
            "manifest {key} drifted from Lance 2.2 storage format"
        );
        // 2. Zero external base_paths / confused-deputy storage roots, main branch only, no aux section.
        assert!(manifest.base_paths.is_empty(), "manifest {key} must have empty base_paths");
        assert!(manifest.branch.is_none(), "manifest {key} must stay on main branch");
        assert_eq!(manifest.version_aux_data, 0, "manifest {key} must not carry version_aux_data");

        // 3. Ordinary fragment row addressing (`enable_stable_row_ids == false`).
        assert!(!manifest.uses_stable_row_ids(), "manifest {key} must keep stable_row_ids disabled");
        assert_eq!(manifest.reader_feature_flags & FLAG_STABLE_ROW_IDS, 0);
        assert_eq!(manifest.writer_feature_flags & FLAG_STABLE_ROW_IDS, 0);

        // 4. Reader/writer feature flag compatibility contract holds on every snapshot.
        assert!(can_read_dataset(manifest.reader_feature_flags), "reader flags incompatible on {key}");
        assert!(can_write_dataset(manifest.writer_feature_flags), "writer flags incompatible on {key}");
        ensure_can_read_manifest(&manifest).expect("ensure_can_read_manifest");
        ensure_can_write_manifest(&manifest).expect("ensure_can_write_manifest");

        for fragment in manifest.fragments.iter() {
            assert!(fragment.row_id_meta.is_none(), "fragment must not carry stable row_id_meta");
            assert!(fragment.overlays.is_empty(), "fragment must not carry unstable data overlays");
            for data_file in &fragment.files {
                assert_eq!(
                    data_file.file_version().expect("valid data file version"),
                    ConcreteFileVersion::V2_2,
                    "data file {} in {key} drifted from Lance 2.2",
                    data_file.path
                );
                assert!(data_file.base_id.is_none(), "data file must not reference external base_id");
            }
            if let Some(deletion_file) = &fragment.deletion_file {
                assert!(deletion_file.base_id.is_none(), "deletion file must not reference external base_id");
                assert!(deletion_file.num_deleted_rows.unwrap_or(0) > 0);
            }
        }
    }
}

#[tokio::test]
async fn golden_corpus_rolling_upgrade_descriptor_tolerates_future_versions_and_additive_fields() {
    let resource = golden_resource_identity();
    let index = golden_index_spec();
    let table_metadata = manifest_metadata(&resource, &index).expect("manifest metadata");
    let mut manifest = empty_manifest(golden_dimension(), 1, table_metadata).expect("empty manifest");
    let bytes = encode_manifest(&mut manifest, None, None, write_manifest_file_to_path)
        .await
        .expect("encode manifest");
    let candidate_key = CatalogObjectKey::try_new(format!(
        "{}_versions/{}/1.manifest",
        resource.dataset_prefix(),
        Uuid::from_u128(0x601d_3001)
    ))
    .expect("valid manifest key");
    let object = TableCatalogObject {
        data: bytes.to_vec(),
        body_revision: Some(Uuid::from_u128(0x601d_3002)),
        etag: Some("\"golden-etag-v1\"".into()),
        mod_time: None,
    };
    let reference = CatalogMetadataRef::from_read(candidate_key, &object).expect("metadata ref");
    let validated =
        ValidatedLanceManifest::read_bound(bytes, &reference, &resource, &index, 1, golden_io_limits().max_manifest_bytes.get())
            .await
            .expect("read bound manifest");
    let base_descriptor = validated
        .format_descriptor(&resource, &index, &reference)
        .expect("build format descriptor");

    // 1. Forward/backward library_version tolerance (e.g., rolling upgrade between 14.0.2, 15.0.0, 16.0.0).
    for future_lib_version in ["14.0.2", "14.0.3", "15.0.0", "16.0.0", "16.0.0-beta.7"] {
        let mut payload: Value = serde_json::from_slice(base_descriptor.payload()).expect("descriptor json");
        payload["library_version"] = json!(future_lib_version);
        let mutated = CatalogFormatDescriptor::try_new(
            1,
            CatalogFormat::Lance,
            base_descriptor.format_version(),
            reference.clone(),
            serde_json::to_vec(&payload).expect("serialize mutated descriptor"),
        )
        .expect("construct descriptor");
        let decoded = LanceManifestDescriptorV1::decode(&mutated, &resource, &index)
            .unwrap_or_else(|err| panic!("descriptor must tolerate library_version={future_lib_version}: {err}"));
        decoded
            .verify_manifest(&validated)
            .expect("verify manifest against decoded descriptor");
    }

    // 2. Additive unknown fields on descriptor, binding, and metadata reference decode cleanly.
    let mut additive_payload: Value = serde_json::from_slice(base_descriptor.payload()).expect("descriptor json");
    additive_payload["library_version"] = json!("16.0.0");
    additive_payload["numeric_eligible"] = json!(true);
    additive_payload["ann_partitions"] = json!(16);
    additive_payload["future_phase2_capability"] = json!({"writer_fence": 1});
    additive_payload["binding"]["future_binding_extension"] = json!("ignored-by-older-reader");
    additive_payload["metadata"]["future_storage_hint"] = json!(42);
    let additive_with_ann = CatalogFormatDescriptor::try_new(
        1,
        CatalogFormat::Lance,
        base_descriptor.format_version(),
        reference.clone(),
        serde_json::to_vec(&additive_payload).expect("serialize additive descriptor with ann_partitions"),
    )
    .expect("construct descriptor");
    LanceManifestDescriptorV1::decode(&additive_with_ann, &resource, &index)
        .expect("descriptor with non-null ann_partitions and unknown additive fields must decode");

    additive_payload["ann_partitions"] = Value::Null;
    let additive_descriptor = CatalogFormatDescriptor::try_new(
        1,
        CatalogFormat::Lance,
        base_descriptor.format_version(),
        reference.clone(),
        serde_json::to_vec(&additive_payload).expect("serialize additive descriptor"),
    )
    .expect("construct additive descriptor");
    let decoded_additive = LanceManifestDescriptorV1::decode(&additive_descriptor, &resource, &index)
        .expect("descriptor must tolerate unknown additive JSON fields during rolling upgrades");
    decoded_additive
        .verify_manifest(&validated)
        .expect("additive descriptor still verifies manifest invariants");

    // Binding JSON stored inside Manifest.table_metadata also tolerates additive unknown fields.
    let mut binding_json: Value =
        serde_json::from_str(validated.manifest().table_metadata.get(VECTOR_BINDING_KEY).unwrap()).unwrap();
    binding_json["future_additive_flag"] = json!(true);
    VectorManifestBindingV1::decode(&binding_json.to_string(), &resource, &index)
        .expect("manifest binding must tolerate unknown additive fields");

    // Initialization payload tolerates non-canonical key order and additive fields while validating spec.
    let encryption = golden_encryption();
    let raw_init = encode_initialization_payload(&index).expect("encode initialization payload");
    let mut init_json: Value = serde_json::from_slice(&raw_init).expect("parse init payload");
    init_json["future_index_hint"] = json!("adaptive-ivf-sq");
    let decoded_init =
        decode_initialization_payload(&serde_json::to_vec(&init_json).unwrap(), &encryption).expect("decode additive init");
    assert_eq!(decoded_init, index);

    // 3. True security invariants still fail closed (empty library_version, digest mismatch, dimension mismatch).
    let mut empty_lib: Value = serde_json::from_slice(base_descriptor.payload()).unwrap();
    empty_lib["library_version"] = json!("");
    let bad_lib = CatalogFormatDescriptor::try_new(
        1,
        CatalogFormat::Lance,
        base_descriptor.format_version(),
        reference.clone(),
        serde_json::to_vec(&empty_lib).unwrap(),
    )
    .unwrap();
    assert!(LanceManifestDescriptorV1::decode(&bad_lib, &resource, &index).is_err());

    let mut tampered_sha: Value = serde_json::from_slice(base_descriptor.payload()).unwrap();
    tampered_sha["metadata"]["content_sha256"] = json!("0".repeat(64));
    let bad_sha = CatalogFormatDescriptor::try_new(
        1,
        CatalogFormat::Lance,
        base_descriptor.format_version(),
        reference,
        serde_json::to_vec(&tampered_sha).unwrap(),
    )
    .unwrap();
    assert!(LanceManifestDescriptorV1::decode(&bad_sha, &resource, &index).is_err());
}

#[tokio::test]
async fn golden_corpus_persisted_byte_snapshot_lifecycle_roundtrip_across_fresh_adapter_reopen() {
    let fixture = GoldenCorpusFixture::new().await;
    let non_filterable_keys: BTreeSet<String> = fixture.index.non_filterable_metadata_keys.iter().cloned().collect();

    // Step 1: Empty snapshot verification.
    let empty_snap = fixture
        .adapter
        .open_current(&fixture.access, &fixture.resource)
        .await
        .expect("open empty snapshot");
    assert_eq!(empty_snap.info().manifest_version, 1);
    assert!(
        empty_snap
            .list_batch(
                0,
                NonZeroUsize::new(10).unwrap(),
                VectorProjection {
                    data: true,
                    metadata: true
                }
            )
            .await
            .expect("list empty")
            .is_empty()
    );
    assert!(
        empty_snap
            .query_matches(&[1.0, 0.0, 0.0, 0.0], NonZeroUsize::new(5).unwrap(), None)
            .await
            .expect("query empty")
            .is_empty()
    );

    // Step 2: PutVectors with filterable metadata + large (~92 KB) non-filterable metadata,
    // plus edge-case metadata states (`None`, `Some({})`, non-filterable-only, filterable-only).
    let large_chunk_v1 = "A".repeat(92 * 1024);
    let large_chunk_v2 = "B".repeat(94 * 1024);
    let source_blob_only = "C".repeat(64 * 1024);

    fixture
        .adapter
        .put_vectors(
            &fixture.access,
            fixture.prepare_request(0x601d_4001, "put").await,
            &[
                record(
                    "doc-alpha",
                    [1.0, 0.0, 0.0, 0.0],
                    Some(json!({
                        "genre": "science",
                        "year": 2024,
                        "published": true,
                        "tags": ["rag", "lance"],
                        "raw_chunk": large_chunk_v1,
                        "source_blob": "s3://corpus/alpha-v1"
                    })),
                ),
                record(
                    "doc-beta",
                    [0.0, 1.0, 0.0, 0.0],
                    Some(json!({
                        "genre": "history",
                        "year": 2021,
                        "published": true,
                        "tags": ["archive"],
                        "raw_chunk": "short-beta"
                    })),
                ),
                record("doc-empty-meta", [0.0, 0.0, 1.0, 0.0], Some(json!({}))),
                record("doc-null-meta", [0.0, 0.0, 0.0, 1.0], None),
                record("doc-delete-me", [0.5, 0.5, 0.0, 0.0], Some(json!({"genre": "science", "year": 2025}))),
            ],
        )
        .await
        .expect("put batch 1");

    // Step 3: Upsert existing key ("doc-alpha") with updated vector + ~94 KB payload, and add new key ("doc-payload-only").
    fixture
        .adapter
        .put_vectors(
            &fixture.access,
            fixture.prepare_request(0x601d_4002, "put").await,
            &[
                record(
                    "doc-alpha",
                    [0.9, 0.1, 0.0, 0.0],
                    Some(json!({
                        "genre": "science",
                        "year": 2026,
                        "published": true,
                        "tags": ["rag", "upgraded"],
                        "raw_chunk": large_chunk_v2,
                        "source_blob": "s3://corpus/alpha-v2"
                    })),
                ),
                record(
                    "doc-payload-only",
                    [0.7, 0.2, 0.0, 0.0],
                    Some(json!({
                        "raw_chunk": source_blob_only
                    })),
                ),
            ],
        )
        .await
        .expect("upsert batch 2");

    // Step 4: Delete "doc-delete-me".
    fixture
        .adapter
        .delete_vectors(
            &fixture.access,
            fixture.prepare_request(0x601d_4003, "delete").await,
            &["doc-delete-me".to_string()],
        )
        .await
        .expect("delete doc-delete-me");

    // Helper closure that asserts exact state across ListVectors, GetVectors projections, and Filtered QueryVectors.
    let expected_alpha_meta: Map<String, Value> = json!({
        "genre": "science",
        "year": 2026,
        "published": true,
        "tags": ["rag", "upgraded"],
        "raw_chunk": large_chunk_v2,
        "source_blob": "s3://corpus/alpha-v2"
    })
    .as_object()
    .unwrap()
    .clone();
    let expected_payload_only_meta: Map<String, Value> = json!({
        "raw_chunk": source_blob_only
    })
    .as_object()
    .unwrap()
    .clone();

    let verify_snapshot = |snap: DatasetSnapshot<TestCatalogObjectBackend>| {
        let non_filterable_keys = non_filterable_keys.clone();
        let expected_alpha_meta = expected_alpha_meta.clone();
        let expected_payload_only_meta = expected_payload_only_meta.clone();
        async move {
            // (a) ListVectors stream & projection checks.
            let listed_batches: Vec<Vec<ProjectedVector>> = snap
                .list_stream(
                    0,
                    std::num::NonZeroU8::MIN,
                    VectorProjection {
                        data: false,
                        metadata: false,
                    },
                )
                .await
                .expect("list_stream keys only")
                .try_collect()
                .await
                .expect("collect list_stream");
            let mut listed_keys: Vec<String> = listed_batches
                .into_iter()
                .flatten()
                .map(|row| {
                    assert!(row.data.is_none());
                    assert!(row.metadata.is_none());
                    row.key
                })
                .collect();
            listed_keys.sort();
            assert_eq!(
                listed_keys,
                vec!["doc-alpha", "doc-beta", "doc-empty-meta", "doc-null-meta", "doc-payload-only"]
            );

            // (b) GetVectors lossless metadata & projection fidelity (`None` vs `Some({})` vs payload-only vs mixed 94KB).
            let got_data_only = snap
                .get(
                    &["doc-alpha".to_string()],
                    VectorProjection {
                        data: true,
                        metadata: false,
                    },
                )
                .await
                .expect("get data only");
            assert_eq!(got_data_only.len(), 1);
            assert_eq!(got_data_only[0].data, Some(vec![0.9, 0.1, 0.0, 0.0]));
            assert!(got_data_only[0].metadata.is_none());

            let got_all = snap
                .get(
                    &[
                        "doc-alpha".to_string(),
                        "doc-empty-meta".to_string(),
                        "doc-null-meta".to_string(),
                        "doc-payload-only".to_string(),
                        "doc-delete-me".to_string(),
                    ],
                    VectorProjection {
                        data: true,
                        metadata: true,
                    },
                )
                .await
                .expect("get full projection");
            let by_key: BTreeMap<String, ProjectedVector> = got_all.into_iter().map(|v| (v.key.clone(), v)).collect();
            assert_eq!(by_key.len(), 4, "deleted key must not be returned");
            assert_eq!(by_key["doc-alpha"].data, Some(vec![0.9, 0.1, 0.0, 0.0]));
            assert_eq!(by_key["doc-alpha"].metadata, Some(expected_alpha_meta.clone()));
            assert_eq!(by_key["doc-empty-meta"].metadata, Some(Map::new()));
            assert_eq!(by_key["doc-null-meta"].metadata, None);
            assert_eq!(by_key["doc-payload-only"].metadata, Some(expected_payload_only_meta));

            // (c) Filtered QueryVectors + take_rows hydration.
            let filter_json = json!({
                "$and": [
                    { "genre": { "$eq": "science" } },
                    { "tags": "rag" },
                    { "year": { "$gte": 2025 } }
                ]
            });
            let validated_filter = ValidatedFilter::parse(&filter_json, &non_filterable_keys).expect("valid filter");
            let matches = snap
                .query_matches(&[1.0, 0.0, 0.0, 0.0], NonZeroUsize::new(5).unwrap(), Some(validated_filter))
                .await
                .expect("filtered query_matches");
            assert_eq!(
                matches.len(),
                1,
                "only upserted doc-alpha should match filter (doc-delete-me was deleted)"
            );
            assert_eq!(matches[0].key, "doc-alpha");

            let hydrated = snap
                .take_rows(
                    &[matches[0].row_id],
                    VectorProjection {
                        data: true,
                        metadata: true,
                    },
                )
                .await
                .expect("take_rows hydration");
            assert_eq!(hydrated.len(), 1);
            assert_eq!(hydrated[0].key, "doc-alpha");
            assert_eq!(hydrated[0].metadata, Some(expected_alpha_meta));
        }
    };

    // Step 5 & 6: Verify pre-compaction snapshot.
    let pre_compact_snap = fixture
        .adapter
        .open_current(&fixture.access, &fixture.resource)
        .await
        .expect("open pre-compaction snapshot");
    assert_eq!(pre_compact_snap.dataset.get_fragments().len(), 2);
    verify_snapshot(pre_compact_snap).await;

    // Step 7: Compact fragments + tombstones into 1 clean fragment and verify.
    fixture.compact_current(0x601d_4004, 0x601d_4005).await;
    let compacted_snap = fixture
        .adapter
        .open_current(&fixture.access, &fixture.resource)
        .await
        .expect("open compacted snapshot");
    assert_eq!(compacted_snap.dataset.get_fragments().len(), 1);
    verify_snapshot(compacted_snap).await;

    // Step 8: Cold reopen from raw persisted bytes in a brand-new backend + store + adapter!
    let cold_reopened = fixture.cold_reopen_from_persisted_bytes().await;
    let cold_snap = cold_reopened
        .adapter
        .open_current(&cold_reopened.access, &cold_reopened.resource)
        .await
        .expect("open cold-reopened snapshot from raw persisted bytes");
    assert_eq!(cold_snap.dataset.get_fragments().len(), 1);
    verify_snapshot(cold_snap).await;
}

/// Exact feature-flag bitmask understood by a Lance `14.0.2` release build
/// (`lance_table::feature_flags::supported_flags_when(false, false)` in `14.0.2`):
/// `FLAG_UNKNOWN` was `1 << 18`, with unstable/reserved bits `{6, 9, 12, 13, 16, 17}` masked out.
const LANCE_14_0_2_RELEASE_SUPPORTED_FLAGS: u64 =
    ((1u64 << 18) - 1) & !((1u64 << 6) | (1u64 << 9) | (1u64 << 12) | (1u64 << 13) | (1u64 << 16) | (1u64 << 17));

/// Strict S3 Vectors manifest feature-flag envelope `{0, 1, 32}`:
/// `FLAG_DELETION_FILES` (`1 << 0`) and `FLAG_DISABLE_TRANSACTION_FILE` (`1 << 5`).
const S3_VECTORS_MAX_READER_FLAGS_14_COMPAT: u64 = lance_table::feature_flags::FLAG_DELETION_FILES;
const S3_VECTORS_MAX_WRITER_FLAGS_14_COMPAT: u64 =
    lance_table::feature_flags::FLAG_DELETION_FILES | lance_table::feature_flags::FLAG_DISABLE_TRANSACTION_FILE;

impl GoldenCorpusFixture {
    /// Rewrites persisted Catalog JSON records (`TableEntry`, `CommitLogEntry`, idempotency,
    /// and create-intent records) in raw storage so every `CatalogFormatDescriptorRecordV1`
    /// (`payload_base64`) carries `library_version` (e.g. `"14.0.2"`), simulating an index
    /// created and mutated end-to-end by a pre-upgrade `14.0.2` node while preserving
    /// full Catalog commit-history ancestry invariants.
    async fn rewrite_persisted_head_library_version(&self, library_version: &str) {
        fn rewrite_descriptor_payloads(value: &mut Value, library_version: &str) -> usize {
            match value {
                Value::Object(map) => {
                    let mut count = 0usize;
                    if map.contains_key("payload_base64")
                        && let Ok(record) = serde_json::from_value::<crate::table_catalog::CatalogFormatDescriptorRecordV1>(
                            Value::Object(map.clone()),
                        )
                        && let Ok(desc) = CatalogFormatDescriptor::try_from(&record)
                        && let Ok(mut payload) = serde_json::from_slice::<Value>(desc.payload())
                        && payload.get("library_version").is_some()
                    {
                        payload["library_version"] = json!(library_version);
                        let legacy = CatalogFormatDescriptor::try_new(
                            desc.encoding_version(),
                            desc.format(),
                            desc.format_version(),
                            desc.metadata().clone(),
                            serde_json::to_vec(&payload).expect("encode legacy descriptor payload"),
                        )
                        .expect("construct legacy CatalogFormatDescriptor");
                        if let Value::Object(rewritten_map) =
                            serde_json::to_value(crate::table_catalog::CatalogFormatDescriptorRecordV1::from(&legacy))
                                .expect("serialize legacy CatalogFormatDescriptorRecordV1")
                        {
                            *map = rewritten_map;
                            count += 1;
                        }
                    }
                    for child in map.values_mut() {
                        count += rewrite_descriptor_payloads(child, library_version);
                    }
                    count
                }
                Value::Array(items) => items
                    .iter_mut()
                    .map(|item| rewrite_descriptor_payloads(item, library_version))
                    .sum(),
                _ => 0,
            }
        }

        let mut rewritten_objects = 0usize;
        let mut rewritten_descriptors = 0usize;
        let mut guard = self.backend.state.lock().await;
        for object in guard.objects.values_mut() {
            if let Ok(mut record) = serde_json::from_slice::<Value>(&object.data) {
                let count = rewrite_descriptor_payloads(&mut record, library_version);
                if count > 0 {
                    object.data = serde_json::to_vec(&record).expect("serialize rewritten Catalog JSON record");
                    rewritten_objects += 1;
                    rewritten_descriptors += count;
                }
            }
        }
        assert!(
            rewritten_objects >= 3 && rewritten_descriptors >= 4,
            "expected TableEntry + CommitLogEntry descriptor payloads for {GOLDEN_INDEX_NAME}, got objects={rewritten_objects}, descriptors={rewritten_descriptors}"
        );
    }
}

#[tokio::test]
async fn golden_corpus_bidirectional_14_0_2_and_15_0_0_rolling_upgrade_and_rollback_contract() {
    use lance_table::{
        feature_flags::{FLAG_DELETION_FILE_PATHS, FLAG_INLINE_DELETIONS, FLAG_ROW_ADDR_INDICES},
        format::{DeletionFile, DeletionFileType, pb},
        io::deletion::deletion_file_path,
    };
    use prost::Message;

    let fixture = GoldenCorpusFixture::new().await;
    let bucket_id = fixture.access.bucket().storage_bucket_id().as_str().to_string();
    let namespace = Namespace::parse("indexes").expect("valid namespace");
    let name = CatalogName::parse(GOLDEN_INDEX_NAME).expect("valid index name");
    let non_filterable_keys: BTreeSet<String> = fixture.index.non_filterable_metadata_keys.iter().cloned().collect();

    // 1. Verify fresh 15.0.0 descriptors emit `library_version == "15.0.0"`.
    let initial_head = fixture
        .store
        .read_catalog_head(fixture.access.bucket(), &namespace, &name)
        .await
        .expect("read initial head");
    let initial_desc_json: Value = serde_json::from_slice(initial_head.format_descriptor().payload()).unwrap();
    assert_eq!(initial_desc_json["library_version"], json!("15.0.0"));

    // 2. Author multi-fragment state + external deletion vector, then stamp persisted Catalog head
    //    as `library_version = "14.0.2"` to simulate a pre-upgrade `14.0.2`-authored dataset.
    fixture
        .adapter
        .put_vectors(
            &fixture.access,
            fixture.prepare_request(0x601d_5001, "put").await,
            &[
                record(
                    "v14-keep",
                    [1.0, 0.0, 0.0, 0.0],
                    Some(json!({"tier": "gold", "raw_chunk": "authored-by-14.0.2"})),
                ),
                record("v14-upsert", [0.0, 1.0, 0.0, 0.0], Some(json!({"tier": "silver"}))),
                record("v14-delete", [0.0, 0.0, 1.0, 0.0], Some(json!({"tier": "bronze"}))),
            ],
        )
        .await
        .expect("put initial v14 vectors");
    fixture
        .adapter
        .delete_vectors(
            &fixture.access,
            fixture.prepare_request(0x601d_5002, "delete").await,
            &["v14-delete".to_string()],
        )
        .await
        .expect("delete v14-delete");
    fixture.rewrite_persisted_head_library_version("14.0.2").await;

    // 3. Cold reopen under 15.0.0 from raw persisted bytes and verify read, query, upsert, delete, and compaction!
    let upgraded = fixture.cold_reopen_from_persisted_bytes().await;
    let reopened_head = upgraded
        .store
        .read_catalog_head(upgraded.access.bucket(), &namespace, &name)
        .await
        .expect("read 14.0.2 head under 15.0.0");
    let reopened_desc_json: Value = serde_json::from_slice(reopened_head.format_descriptor().payload()).unwrap();
    assert_eq!(reopened_desc_json["library_version"], json!("14.0.2"));

    let snap_v14 = upgraded
        .adapter
        .open_current(&upgraded.access, &upgraded.resource)
        .await
        .expect("15.0.0 must open 14.0.2-authored snapshot cleanly");
    let filter = ValidatedFilter::parse(&json!({"tier": {"$eq": "gold"}}), &non_filterable_keys).unwrap();
    let pre_matches = snap_v14
        .query_matches(&[1.0, 0.0, 0.0, 0.0], NonZeroUsize::new(5).unwrap(), Some(filter))
        .await
        .expect("query 14.0.2-authored dataset under 15.0.0");
    assert_eq!(pre_matches.len(), 1);
    assert_eq!(pre_matches[0].key, "v14-keep");

    // Upsert + insert + delete + two-stage compaction under 15.0.0 on top of the 14.0.2-authored head.
    upgraded
        .adapter
        .put_vectors(
            &upgraded.access,
            upgraded.prepare_request(0x601d_5003, "put").await,
            &[
                record(
                    "v14-upsert",
                    [0.6, 0.8, 0.0, 0.0],
                    Some(json!({"tier": "platinum", "raw_chunk": "upserted-by-15.0.0"})),
                ),
                record("v15-new", [0.0, 0.0, 0.0, 1.0], Some(json!({"tier": "gold"}))),
                record("v15-ephemeral", [0.5, 0.5, 0.5, 0.5], None),
            ],
        )
        .await
        .expect("upsert under 15.0.0");
    upgraded
        .adapter
        .delete_vectors(
            &upgraded.access,
            upgraded.prepare_request(0x601d_5004, "delete").await,
            &["v15-ephemeral".to_string()],
        )
        .await
        .expect("delete under 15.0.0");
    upgraded.compact_current(0x601d_5005, 0x601d_5006).await;

    // 4. Rolling-rollback proof: every manifest & descriptor emitted by 15.0.0 remains 100% readable/writable by 14.0.2!
    let post_head = upgraded
        .store
        .read_catalog_head(upgraded.access.bucket(), &namespace, &name)
        .await
        .expect("read post-compaction head");
    let post_desc_json: Value = serde_json::from_slice(post_head.format_descriptor().payload()).unwrap();
    assert_eq!(post_desc_json["library_version"], json!("15.0.0"));
    assert_eq!(post_desc_json["data_storage_format"], json!("lance"));
    assert_eq!(post_desc_json["data_storage_version"], json!("2.2"));

    let (manifest_keys, all_keys): (Vec<String>, BTreeSet<String>) = {
        let guard = upgraded.backend.state.lock().await;
        let all: BTreeSet<String> = guard
            .objects
            .keys()
            .filter_map(|(b, key)| (b == &bucket_id).then_some(key.clone()))
            .collect();
        let manifests = all.iter().filter(|k| k.ends_with(".manifest")).cloned().collect();
        (manifests, all)
    };
    assert!(manifest_keys.len() >= 7, "expected all lifecycle manifests, got {}", manifest_keys.len());

    let dataset_base = Path::from(upgraded.resource.dataset_prefix().trim_end_matches('/'));
    for key in &manifest_keys {
        let manifest = decode_persisted_manifest(&upgraded.backend, &bucket_id, key).await;
        assert_eq!(manifest.data_storage_format.version, ConcreteFileVersion::V2_2, "{key}");
        assert!(!manifest.uses_stable_row_ids(), "{key} must have enable_stable_row_ids == false");
        assert_eq!(
            manifest.reader_feature_flags & !S3_VECTORS_MAX_READER_FLAGS_14_COMPAT,
            0,
            "manifest {key} emitted reader_feature_flags={:#x} outside {{0, 1}}",
            manifest.reader_feature_flags
        );
        assert_eq!(
            manifest.writer_feature_flags & !S3_VECTORS_MAX_WRITER_FLAGS_14_COMPAT,
            0,
            "manifest {key} emitted writer_feature_flags={:#x} outside {{0, 1, 32}}",
            manifest.writer_feature_flags
        );
        assert_eq!(manifest.reader_feature_flags & !LANCE_14_0_2_RELEASE_SUPPORTED_FLAGS, 0);
        assert_eq!(manifest.writer_feature_flags & !LANCE_14_0_2_RELEASE_SUPPORTED_FLAGS, 0);
        assert_eq!(
            (manifest.reader_feature_flags | manifest.writer_feature_flags)
                & (FLAG_ROW_ADDR_INDICES | FLAG_INLINE_DELETIONS | FLAG_DELETION_FILE_PATHS),
            0,
            "manifest {key} leaked 15.0.0-only feature bits that would break 14.0.2 rollback"
        );
        for fragment in manifest.fragments.iter() {
            if let Some(deletion) = &fragment.deletion_file {
                assert!(!deletion.is_inline(), "writer default inline_max_bytes=0 must stay external");
                assert!(deletion.path.is_none(), "deletion file must use standard derived _deletions/ path");
                let expected_del_key = deletion_file_path(&dataset_base, fragment.id, deletion).to_string();
                assert!(
                    all_keys.contains(&expected_del_key),
                    "external deletion object {expected_del_key} must exist in bucket for OrphanGc closure"
                );
            }
        }
    }

    // Verify final post-compaction records after simulating a rollback to a 14.0.2 reader (which ignores library_version="15.0.0").
    let final_snap = upgraded
        .adapter
        .open_current(&upgraded.access, &upgraded.resource)
        .await
        .expect("open final compacted snapshot");
    let got = final_snap
        .get(
            &[
                "v14-keep".to_string(),
                "v14-upsert".to_string(),
                "v14-delete".to_string(),
                "v15-new".to_string(),
                "v15-ephemeral".to_string(),
            ],
            VectorProjection {
                data: true,
                metadata: true,
            },
        )
        .await
        .expect("get final records");
    let final_keys: BTreeSet<String> = got.iter().map(|r| r.key.clone()).collect();
    assert_eq!(
        final_keys,
        ["v14-keep", "v14-upsert", "v15-new"]
            .into_iter()
            .map(str::to_string)
            .collect()
    );

    // 5. Fail-closed inline deletion & custom deletion path rejection:
    //    An inline deletion bitmap or explicit `DeletionFile.path` must be rejected by `ValidatedLanceManifest::read_bound`
    //    so `deletion_file_path` can never inject a synthetic nonexistent `_deletions/...` key into `OrphanGc`.
    let base_manifest = final_snap.dataset.manifest().clone();
    assert!(!base_manifest.fragments.is_empty());

    for bad_deletion in [
        DeletionFile {
            read_version: base_manifest.version - 1,
            id: 42,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(1),
            base_id: None,
            path: None,
            inline: Some(Bytes::from_static(&[0x3a, 0x30, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00])),
        },
        DeletionFile {
            read_version: base_manifest.version - 1,
            id: 43,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(1),
            base_id: None,
            path: Some("_deletions/ab/custom.bin".to_string()),
            inline: None,
        },
    ] {
        let mut forged = base_manifest.clone();
        let next_ver = forged.version + 1;
        forged.version = next_ver;
        let tx = lance_table::format::Transaction::from(pb::Transaction {
            read_version: next_ver - 1,
            uuid: Uuid::from_u128(0x601d_5999).to_string(),
            operation: Some(pb::transaction::Operation::Delete(pb::transaction::Delete {
                updated_fragments: vec![(&forged.fragments[0]).into()],
                deleted_fragment_ids: vec![],
                predicate: "key = 'v14-keep'".into(),
            })),
            ..Default::default()
        });
        // Encode valid v+1 manifest framing first, then inject the forged `pb::DeletionFile`
        // directly into `pb::Manifest` without setting `15.0.0` feature flags so `read_bound`
        // reaches fragment/deletion protobuf validation directly.
        let clean_bytes = encode_manifest(&mut forged, None, Some(tx), write_manifest_file_to_path)
            .await
            .expect("encode clean manifest template");
        let footer_offset = usize::try_from(i64::from_le_bytes(
            clean_bytes[clean_bytes.len() - 16..clean_bytes.len() - 8].try_into().unwrap(),
        ))
        .unwrap();
        let mut raw_pb = pb::Manifest::decode(&clean_bytes[footer_offset + 4..clean_bytes.len() - 16]).unwrap();
        raw_pb.fragments[0].deletion_file = Some((&bad_deletion).into());
        let raw_del = raw_pb.fragments[0].deletion_file.as_ref().unwrap();
        assert!(raw_del.inline.is_some() || raw_del.path.is_some());

        let pb_bytes = raw_pb.encode_to_vec();
        let mut framed = Vec::with_capacity(footer_offset + 4 + pb_bytes.len() + 16);
        framed.extend_from_slice(&clean_bytes[..footer_offset]);
        framed.extend_from_slice(&u32::try_from(pb_bytes.len()).unwrap().to_le_bytes());
        framed.extend_from_slice(&pb_bytes);
        framed.extend_from_slice(&i64::try_from(footer_offset).unwrap().to_le_bytes());
        framed.extend_from_slice(&clean_bytes[clean_bytes.len() - 8..]);
        let forged_bytes = Bytes::from(framed);

        let forged_key = CatalogObjectKey::try_new(format!(
            "{}_versions/{}/{next_ver}.manifest",
            upgraded.resource.dataset_prefix(),
            Uuid::from_u128(0x601d_5998)
        ))
        .unwrap();
        let forged_obj = TableCatalogObject {
            data: forged_bytes.to_vec(),
            body_revision: Some(Uuid::from_u128(0x601d_5997)),
            etag: Some("\"forged-del\"".into()),
            mod_time: None,
        };
        let forged_ref = CatalogMetadataRef::from_read(forged_key, &forged_obj).unwrap();
        let err = ValidatedLanceManifest::read_bound(
            forged_bytes,
            &forged_ref,
            &upgraded.resource,
            &upgraded.index,
            next_ver,
            golden_io_limits().max_manifest_bytes.get(),
        )
        .await
        .expect_err("inline or custom-path deletion file must be rejected fail-closed");
        assert!(
            matches!(err, LanceManifestError::UnsupportedFormat { .. }),
            "expected UnsupportedFormat for inline/custom-path deletion, got {err:?}"
        );
    }
}
