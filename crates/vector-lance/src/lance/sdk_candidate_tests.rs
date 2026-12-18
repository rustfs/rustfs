// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Lance object-store and native compaction tests for the SDK candidate observation boundary.

use super::*;
use crate::fault_test::{self, FaultPoint};
use crate::lance::{LanceManifestAdapter, LanceOperationContext, ManagedManifestObjects};
use crate::table_catalog::Namespace;
use std::time::Duration;
use uuid::Uuid;

struct ObservedObjects {
    owner: Arc<dyn ManagedManifestObjects>,
    instance_id: Uuid,
}

#[async_trait::async_trait]
impl ManagedManifestObjects for ObservedObjects {
    fn fault_instance_id(&self) -> Option<Uuid> {
        Some(self.instance_id)
    }

    async fn create_only(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
        content: Bytes,
    ) -> Result<crate::table_catalog::TableCatalogObjectMetadata, LanceManifestError> {
        self.owner.create_only(access, key, content).await
    }

    async fn create_multipart(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
    ) -> Result<Arc<dyn crate::lance::ManagedDatasetMultipart>, LanceManifestError> {
        self.owner.create_multipart(access, key).await
    }

    async fn get(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
        range: Option<std::ops::Range<u64>>,
        expected_body_revision: Option<Uuid>,
    ) -> Result<crate::table_catalog::TableCatalogObject, LanceManifestError> {
        self.owner.get(access, key, range, expected_body_revision).await
    }

    async fn head(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
    ) -> Result<crate::table_catalog::TableCatalogObjectMetadata, LanceManifestError> {
        self.owner.head(access, key).await
    }
}

#[tokio::test]
async fn sdk_fault_receipt_hashes_chunked_data_at_the_bound_revision() {
    use crate::table_catalog::{CatalogContentSha256, CatalogObjectKey};
    use object_store_lance::{ObjectStore as _, PutOptions};

    let objects = Arc::new(TestManagedObjects::default());
    let store = super::super::object_store::ManagedObjectStore::new(objects.clone(), dataset_access(), io_limits());
    let path = native_data_path(1);
    let key = CatalogObjectKey::try_new(path.to_string()).unwrap();
    let chunk_size = 1024 * 1024;
    let mut data = vec![0x11; chunk_size];
    data.push(0x22);
    let data = Bytes::from(data);
    store
        .put_opts(&path, data.clone().into(), PutOptions::default())
        .await
        .unwrap();

    let gc = store.gc_data_reference(&key).unwrap();
    assert!(matches!(store.read_exact(&gc).await, Err(LanceManifestError::ReferenceMismatch { .. })));
    assert!(objects.ranges.lock().unwrap().is_empty());
    let receipt = store.sdk_receipt_data_reference(&key).await.unwrap();
    assert_eq!(receipt.body_revision(), gc.body_revision());
    assert_eq!(receipt.etag(), gc.etag());
    assert_eq!(receipt.content_length(), gc.content_length());
    assert_eq!(receipt.content_sha256(), CatalogContentSha256::digest(&data));
    assert_ne!(receipt.content_sha256(), gc.content_sha256());
    assert_eq!(
        *objects.ranges.lock().unwrap(),
        [Some(0..chunk_size as u64), Some(chunk_size as u64..data.len() as u64)]
    );

    objects.objects.lock().unwrap().get_mut(path.as_ref()).unwrap().body_revision = Some(Uuid::new_v4());
    assert!(store.sdk_receipt_data_reference(&key).await.is_err());
}

#[tokio::test]
async fn sdk_candidate_selector_does_not_capture_native_maintenance_compaction() {
    let instance_id = Uuid::new_v4();
    let index_name = crate::table_catalog::CatalogName::parse("service-index").unwrap();
    let bucket = managed_access().bucket().clone();
    let (fixture, base_adapter, access) = maintenance_adapter(crate::model::VectorDistanceMetric::Cosine, 3).await;
    let mut base_index = index_spec();
    base_index.encryption_descriptor_sha256 = crate::table_catalog::VectorEffectiveEncryptionV1::Unencrypted
        .descriptor_sha256()
        .unwrap();
    for (ordinal, key) in [(94_000_u128, "compaction-first"), (94_001_u128, "compaction-second")] {
        let req = maintenance_request(&fixture, &access, &base_index, ordinal).await;
        base_adapter
            .put_vectors(
                &access,
                req,
                &[dataset_record(
                    key,
                    [1.0, 0.0, 0.0],
                    Some(serde_json::json!({"source":"sdk-candidate"})),
                )],
            )
            .await
            .unwrap();
    }
    drop(base_adapter);
    let namespace = Namespace::parse("indexes").unwrap();
    let (guard, entry) = fixture
        .store
        .begin_vector_operation(&bucket, &namespace, &index_name)
        .await
        .unwrap();
    let resource = guard.resource_identity().clone();
    let fault = fault_test::arm(
        instance_id,
        resource.clone(),
        FaultPoint::SdkCandidatePrepared,
        NonZeroU32::new(1).unwrap(),
        Duration::from_secs(60),
    )
    .unwrap();
    let guard = Arc::new(guard);
    let access = service_dataset_access(&bucket, &resource);
    let objects: Arc<dyn ManagedManifestObjects> = Arc::new(ObservedObjects {
        owner: Arc::new(CatalogManagedObjects(fixture.backend.clone())),
        instance_id,
    });
    let index =
        LanceManifestAdapter::<crate::table_catalog::test_support::TestCatalogObjectBackend>::index_from_catalog(&entry).unwrap();
    let authorizer = Arc::new(TestPublicationAdmission {
        resource: resource.clone(),
        pause_at: usize::MAX,
        allowed: std::sync::atomic::AtomicBool::new(true),
        candidates: tokio::sync::Mutex::new(Vec::new()),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let control = maintenance_control();
    let adapter = LanceManifestAdapter::new_guarded(
        LanceOperationContext {
            catalog: fixture.store.clone(),
            objects,
            access: access.clone(),
            guard,
            definition: entry.definition().clone(),
        },
        index_name,
        index.clone(),
        io_limits(),
    )
    .unwrap()
    .with_maintenance_publication_authorizer(authorizer.clone())
    .unwrap()
    .with_maintenance_control(control.clone())
    .unwrap();
    let commit_request = maintenance_request(&fixture, &access, &index, 94_002).await;
    let base = adapter.write_base(&access, &commit_request).await.unwrap();
    assert_eq!(base.dataset.get_fragments().len(), 2);
    let options = crate::lance::dataset::compaction_options();
    let plan = lance::dataset::optimize::plan_compaction(&base.dataset, &options)
        .await
        .unwrap();
    assert_eq!(plan.num_tasks(), 1);
    let mut results = Vec::new();
    for task in plan.compaction_tasks() {
        results.push(task.execute(&base.dataset).await.unwrap());
    }
    let expected_fragments = results
        .iter()
        .map(|result| u32::try_from(result.new_fragments.len()).unwrap())
        .sum();
    let handler = adapter.compaction_handler(
        commit_request,
        crate::table_catalog::CatalogCommitId::try_new(Uuid::from_u128(94_003).to_string()).unwrap(),
        expected_fragments,
        control,
    );
    let mut working = adapter
        .open_for_compaction(base.info().manifest_version, handler)
        .await
        .unwrap();
    lance::dataset::optimize::commit_compaction(
        &mut working,
        results,
        Arc::new(lance::dataset::index::DatasetIndexRemapperOptions::default()),
        &options,
    )
    .await
    .unwrap();
    assert_eq!(working.version().version, base.info().manifest_version + 2);
    assert_eq!(working.get_fragments().len(), 1);
    assert_eq!(working.count_rows(None).await.unwrap(), 2);
    assert_eq!(authorizer.candidates.lock().await.len(), 2);
    assert_eq!(fault.snapshot().hits, 0);
    assert!(fault.snapshot().observation.is_none());
}
