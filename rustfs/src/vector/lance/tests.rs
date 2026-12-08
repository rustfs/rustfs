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

#[path = "sdk_candidate_tests.rs"]
mod sdk_candidate_tests;

#[path = "pagination_service_tests.rs"]
mod pagination_service_tests;

use std::{collections::HashMap, error::Error, num::NonZeroU32, sync::Arc};

use bytes::Bytes;
use lance::deps::arrow_schema::{DataType, Field, Schema as ArrowSchema};
use lance_core::datatypes::Schema;
use lance_file::version::ConcreteFileVersion;
use lance_io::object_store::ObjectStore;
use lance_table::{
    format::Manifest,
    io::{commit::write_manifest_file_to_path, manifest::read_manifest},
};
use object_store_lance::{ObjectStoreExt, path::Path};
use prost::Message;

use super::{LanceManifestError, manifest::*, schema};
use crate::vector::engine::VectorSnapshotOps;

fn dimension() -> NonZeroU32 {
    NonZeroU32::new(3).unwrap()
}

async fn fixture() -> (Manifest, Bytes) {
    let mut manifest = empty_manifest(dimension(), 1, HashMap::new()).unwrap();
    manifest.timestamp_nanos = 1_700_000_000_000_000_000;
    let bytes = encode_manifest(&mut manifest, None, None, write_manifest_file_to_path)
        .await
        .unwrap();
    (manifest, bytes)
}

async fn validate(bytes: Bytes) -> Result<ValidatedLanceManifest, LanceManifestError> {
    let identity = ManifestContentIdentity::from_bytes(&bytes);
    ValidatedLanceManifest::read_and_validate(bytes, &identity, dimension(), 1, &HashMap::new(), 1024 * 1024).await
}

#[tokio::test]
async fn binary_manifest_roundtrip() {
    let (manifest, bytes) = fixture().await;
    assert_eq!(&bytes[bytes.len() - 8..], &[0, 0, 2, 0, b'L', b'A', b'N', b'C']);
    assert!(serde_json::from_slice::<serde_json::Value>(&bytes).is_err());
    let store = ObjectStore::memory();
    let path = Path::from("fixture/1.manifest");
    store.inner.put(&path, bytes.clone().into()).await.unwrap();
    let decoded = read_manifest(&store, &path, Some(bytes.len() as u64)).await.unwrap();
    assert_eq!(decoded, manifest);
    assert_eq!(decoded.data_storage_format.version, ConcreteFileVersion::V2_2);
    let validated = validate(bytes.clone()).await.unwrap();
    assert_eq!(validated.manifest(), &manifest);
    assert_eq!(validated.exact_file(), &bytes);
    assert_eq!(validated.content_identity().content_length(), bytes.len() as u64);
    assert_eq!(&validated.manifest().schema, &schema::vector_schema(dimension()).unwrap());
}

#[tokio::test]
async fn wrong_schema_rejected() {
    let valid = ArrowSchema::from(&schema::vector_schema(dimension()).unwrap());
    let base_fields: Vec<Field> = valid.fields().iter().map(|field| (**field).clone()).collect();

    let mut nullable_key = base_fields.clone();
    nullable_key[0] = Field::new("key", DataType::Utf8, true);

    let mut wrong_dim = base_fields.clone();
    wrong_dim[1] = Field::new(
        "vector",
        DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, false)), 4),
        false,
    );

    let mut wrong_elem = base_fields.clone();
    wrong_elem[1] = Field::new(
        "vector",
        DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float64, false)), 3),
        false,
    );

    let mut wrong_meta = base_fields.clone();
    wrong_meta[2] = Field::new(wrong_meta[2].name(), DataType::Int64, true);

    let mut swapped = base_fields.clone();
    swapped.swap(0, 1);

    let wrong_fields = [nullable_key, wrong_dim, wrong_elem, wrong_meta, swapped];
    for fields in wrong_fields {
        let (mut manifest, _) = fixture().await;
        manifest.schema = Schema::try_from(&ArrowSchema::new(fields)).unwrap();
        let bytes = encode_manifest(&mut manifest, None, None, write_manifest_file_to_path)
            .await
            .unwrap();
        assert!(matches!(validate(bytes).await, Err(LanceManifestError::SchemaMismatch { .. })));
    }
}

#[tokio::test]
async fn corrupt_footer_and_length_rejected() {
    let (_, original) = fixture().await;
    for size in [0, 15, 19, original.len() - 1] {
        assert!(matches!(
            validate(original.slice(..size)).await,
            Err(LanceManifestError::CorruptManifest { .. })
        ));
    }
    for offset in [-1_i64, i64::MAX] {
        let mut bytes = original.to_vec();
        let start = bytes.len() - 16;
        bytes[start..start + 8].copy_from_slice(&offset.to_le_bytes());
        assert!(matches!(validate(bytes.into()).await, Err(LanceManifestError::CorruptManifest { .. })));
    }
    let mut wrong_magic = original.to_vec();
    *wrong_magic.last_mut().unwrap() = b'X';
    assert!(matches!(
        validate(wrong_magic.into()).await,
        Err(LanceManifestError::CorruptManifest { .. })
    ));
    let mut wrong_length = original.to_vec();
    wrong_length[..4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        validate(wrong_length.into()).await,
        Err(LanceManifestError::CorruptManifest { .. })
    ));
}

#[tokio::test]
async fn corrupt_protobuf_preserves_decode_source() {
    let (_, original) = fixture().await;
    let mut bytes = original.to_vec();
    bytes[4] = 0x0f;
    let error = validate(bytes.into()).await.unwrap_err();
    assert!(matches!(error, LanceManifestError::Protobuf { .. }));
    assert!(error.source().is_some());
}

#[tokio::test]
async fn unsupported_footer_and_data_version_rejected() {
    let (mut manifest, original) = fixture().await;
    let mut wrong_footer = original.to_vec();
    let index = wrong_footer.len() - 6;
    wrong_footer[index] = 3;
    assert!(matches!(
        validate(wrong_footer.into()).await,
        Err(LanceManifestError::UnsupportedFormat { .. })
    ));
    manifest.data_storage_format.version = ConcreteFileVersion::V2_1;
    let bytes = encode_manifest(&mut manifest, None, None, write_manifest_file_to_path)
        .await
        .unwrap();
    assert!(matches!(validate(bytes).await, Err(LanceManifestError::UnsupportedFormat { .. })));
}

#[tokio::test]
async fn version_and_metadata_mismatch_rejected() {
    let (mut manifest, _) = fixture().await;
    manifest.version = 2;
    let bytes = encode_manifest(&mut manifest, None, None, write_manifest_file_to_path)
        .await
        .unwrap();
    assert!(matches!(validate(bytes).await, Err(LanceManifestError::VersionMismatch { .. })));
    manifest.version = 1;
    manifest.table_metadata.insert("resource".into(), "different".into());
    let bytes = encode_manifest(&mut manifest, None, None, write_manifest_file_to_path)
        .await
        .unwrap();
    assert!(matches!(validate(bytes).await, Err(LanceManifestError::ResourceMismatch { .. })));
}

#[tokio::test]
async fn same_size_candidate_replacement_rejected() {
    let (mut manifest, original) = fixture().await;
    let identity = ManifestContentIdentity::from_bytes(&original);
    manifest.version = 2;
    let replacement = encode_manifest(&mut manifest, None, None, write_manifest_file_to_path)
        .await
        .unwrap();
    assert_eq!(original.len(), replacement.len());
    assert_ne!(original, replacement);
    let result =
        ValidatedLanceManifest::read_and_validate(replacement, &identity, dimension(), 2, &HashMap::new(), 1024 * 1024).await;
    assert!(matches!(result, Err(LanceManifestError::DigestMismatch)));
}

#[tokio::test]
async fn exact_length_and_read_budget_enforced() {
    let (_, bytes) = fixture().await;
    let identity = ManifestContentIdentity::from_bytes(&bytes);
    let result = ValidatedLanceManifest::read_and_validate(
        bytes.slice(..bytes.len() - 1),
        &identity,
        dimension(),
        1,
        &HashMap::new(),
        1024 * 1024,
    )
    .await;
    assert!(matches!(result, Err(LanceManifestError::LengthMismatch { .. })));
    let result = ValidatedLanceManifest::read_and_validate(bytes, &identity, dimension(), 1, &HashMap::new(), 1).await;
    assert!(matches!(result, Err(LanceManifestError::ReadLimitExceeded { .. })));
}

#[tokio::test]
async fn unsupported_features_and_external_paths_rejected() {
    let (mut manifest, _) = fixture().await;
    manifest.reader_feature_flags = 1 << 63;
    let bytes = encode_manifest(&mut manifest, None, None, write_manifest_file_to_path)
        .await
        .unwrap();
    let error = validate(bytes).await.unwrap_err();
    assert!(matches!(error, LanceManifestError::Engine { .. }));
    assert!(error.source().is_some());
    manifest.reader_feature_flags = 0;
    manifest.branch = Some("other".into());
    let bytes = encode_manifest(&mut manifest, None, None, write_manifest_file_to_path)
        .await
        .unwrap();
    assert!(matches!(validate(bytes).await, Err(LanceManifestError::UnsupportedFormat { .. })));
}

#[test]
fn vector_dimension_limits_enforced() {
    assert!(schema::vector_schema(NonZeroU32::new(4096).unwrap()).is_ok());
    assert!(matches!(
        schema::vector_schema(NonZeroU32::new(4097).unwrap()),
        Err(LanceManifestError::SchemaMismatch { .. })
    ));
}

fn replace_manifest_message(original: &[u8], mutate: impl FnOnce(&mut lance_table::format::pb::Manifest)) -> Bytes {
    let footer = &original[original.len() - 16..];
    let offset = usize::try_from(i64::from_le_bytes(footer[..8].try_into().unwrap())).unwrap();
    let mut message = lance_table::format::pb::Manifest::decode(&original[offset + 4..original.len() - 16]).unwrap();
    mutate(&mut message);
    let encoded = message.encode_to_vec();
    let mut bytes = original[..offset].to_vec();
    bytes.extend_from_slice(&u32::try_from(encoded.len()).unwrap().to_le_bytes());
    bytes.extend_from_slice(&encoded);
    bytes.extend_from_slice(footer);
    bytes.into()
}

#[tokio::test]
async fn malformed_native_fields_rejected_before_arrow_conversion() {
    let (_, original) = fixture().await;
    for logical_type in [
        "list",
        "fixed_size_list:struct:invalid",
        "fixed_size_list:float:0",
        "unknown_type",
    ] {
        let bytes = replace_manifest_message(&original, |message| message.fields[1].logical_type = logical_type.into());
        assert!(matches!(validate(bytes).await, Err(LanceManifestError::SchemaMismatch { .. })));
    }
}

#[tokio::test]
async fn negative_timestamp_rejected_before_manifest_conversion() {
    let (_, original) = fixture().await;
    let bytes = replace_manifest_message(&original, |message| message.timestamp.as_mut().unwrap().seconds = -1);
    assert!(matches!(validate(bytes).await, Err(LanceManifestError::CorruptManifest { .. })));
}

#[tokio::test]
async fn auxiliary_section_outside_manifest_rejected() {
    let (_, original) = fixture().await;
    let bytes = replace_manifest_message(&original, |message| message.index_section = Some(u64::MAX));
    assert!(matches!(validate(bytes).await, Err(LanceManifestError::CorruptManifest { .. })));
}

#[tokio::test]
async fn lance_primitive_list_retains_outer_nullability() {
    let (manifest, _) = fixture().await;
    let arrow = ArrowSchema::from(&manifest.schema);
    assert!(!arrow.field(0).is_nullable());
    assert!(!arrow.field(1).is_nullable());
    let DataType::FixedSizeList(item, size) = arrow.field(1).data_type() else {
        panic!("vector must be a fixed-size list");
    };
    assert_eq!(*size, 3);
    assert_eq!(item.data_type(), &DataType::Float32);
    assert!(item.is_nullable());
}

#[derive(Default, Clone)]
struct TestManagedObjects {
    objects: Arc<std::sync::Mutex<HashMap<String, crate::table_catalog::TableCatalogObject>>>,
    gets: Arc<std::sync::atomic::AtomicUsize>,
    heads: Arc<std::sync::atomic::AtomicUsize>,
    deny_create: Arc<std::sync::atomic::AtomicBool>,
    ranges: Arc<std::sync::Mutex<Vec<Option<std::ops::Range<u64>>>>>,
}

impl TestManagedObjects {
    fn metadata(object: &crate::table_catalog::TableCatalogObject) -> crate::table_catalog::TableCatalogObjectMetadata {
        crate::table_catalog::TableCatalogObjectMetadata {
            body_revision: object.body_revision,
            etag: object.etag.clone(),
            mod_time: object.mod_time,
            size: object.data.len() as u64,
        }
    }
}

#[async_trait::async_trait]
impl super::ManagedManifestObjects for TestManagedObjects {
    async fn create_multipart(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
    ) -> Result<Arc<dyn super::ManagedDatasetMultipart>, LanceManifestError> {
        access.check(key.as_str(), crate::storage_api::vector::ManagedObjectOperation::CreateMultipart)?;
        Ok(Arc::new(TestDatasetMultipart {
            objects: Arc::new(self.clone()),
            access: access.clone(),
            key: key.clone(),
            state: tokio::sync::Mutex::new(TestDatasetMultipartState::default()),
        }))
    }

    async fn create_only(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
        content: Bytes,
    ) -> Result<crate::table_catalog::TableCatalogObjectMetadata, LanceManifestError> {
        access.check(key.as_str(), crate::storage_api::vector::ManagedObjectOperation::CreateOnly)?;
        if self.deny_create.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(LanceManifestError::Storage {
                operation: "test create denial",
                source: Box::new(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
            });
        }
        let mut objects = self.objects.lock().unwrap();
        if objects.contains_key(key.as_str()) {
            return Err(LanceManifestError::CandidateAlreadyExists {
                key: key.as_str().into(),
            });
        }
        let object = crate::table_catalog::TableCatalogObject {
            data: content.to_vec(),
            body_revision: Some(uuid::Uuid::new_v4()),
            etag: Some("test-etag".into()),
            mod_time: None,
        };
        let metadata = Self::metadata(&object);
        objects.insert(key.as_str().into(), object);
        Ok(metadata)
    }

    async fn get(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
        range: Option<std::ops::Range<u64>>,
        expected_body_revision: Option<uuid::Uuid>,
    ) -> Result<crate::table_catalog::TableCatalogObject, LanceManifestError> {
        access.check(key.as_str(), crate::storage_api::vector::ManagedObjectOperation::Get)?;
        self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.ranges.lock().unwrap().push(range.clone());
        let objects = self.objects.lock().unwrap();
        let object = objects.get(key.as_str()).ok_or_else(|| LanceManifestError::ObjectNotFound {
            key: key.as_str().into(),
        })?;
        if expected_body_revision.is_some() && object.body_revision != expected_body_revision {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "test body revision changed",
            });
        }
        Ok(crate::table_catalog::TableCatalogObject {
            data: range.map_or_else(
                || object.data.clone(),
                |range| object.data[range.start as usize..range.end as usize].to_vec(),
            ),
            body_revision: object.body_revision,
            etag: object.etag.clone(),
            mod_time: object.mod_time,
        })
    }

    async fn head(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
    ) -> Result<crate::table_catalog::TableCatalogObjectMetadata, LanceManifestError> {
        access.check(key.as_str(), crate::storage_api::vector::ManagedObjectOperation::Head)?;
        self.heads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let objects = self.objects.lock().unwrap();
        let object = objects.get(key.as_str()).ok_or_else(|| LanceManifestError::ObjectNotFound {
            key: key.as_str().into(),
        })?;
        Ok(Self::metadata(object))
    }
}

fn managed_access() -> crate::storage_api::vector::ManagedObjectAccess {
    use crate::storage_api::vector::*;
    let bucket = BucketHandle::try_from_parts(
        BucketKind::Vector,
        AccountNamespaceId::empty(),
        "us-east-1".into(),
        BucketPublicName::try_new("vectors".into()).unwrap(),
        StorageBucketId::try_new("internal-vectors".into()).unwrap(),
        BucketIncarnation::try_new(uuid::Uuid::from_u128(1)).unwrap(),
    )
    .unwrap();
    ManagedObjectAccess::try_from_parts(
        bucket,
        ManagedTableId::try_new(uuid::Uuid::from_u128(2).to_string()).unwrap(),
        ".rustfs-table/00000000-0000-0000-0000-000000000002/dataset/".into(),
        [
            ManagedObjectOperation::CreateOnly,
            ManagedObjectOperation::Get,
            ManagedObjectOperation::Head,
            ManagedObjectOperation::Range,
        ]
        .into(),
    )
    .unwrap()
}

fn io_limits() -> super::ManifestIoLimits {
    super::ManifestIoLimits {
        max_manifest_bytes: std::num::NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        max_concurrent_reads: std::num::NonZeroUsize::new(8).unwrap(),
    }
}

fn candidate_key() -> crate::table_catalog::CatalogObjectKey {
    crate::table_catalog::CatalogObjectKey::try_new(format!(
        "{}_versions/{}/1.manifest",
        managed_access().allowed_prefix(),
        uuid::Uuid::from_u128(3)
    ))
    .unwrap()
}

#[tokio::test]
async fn managed_candidate_create_only_and_exact_read() {
    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects.clone(), managed_access(), io_limits());
    let (_, bytes) = fixture().await;
    let key = candidate_key();
    let reference = store.create_candidate(&key, bytes.clone()).await.unwrap();
    assert!(reference.body_revision().is_some());
    assert_eq!(reference.content_length(), bytes.len() as u64);
    let object = store.read_exact(&reference).await.unwrap();
    assert_eq!(object.data, bytes);
    let duplicate = store.create_candidate(&key, bytes).await;
    assert!(matches!(duplicate, Err(LanceManifestError::CandidateAlreadyExists { .. })));
}

#[tokio::test]
async fn managed_same_size_replacement_and_revision_change_rejected() {
    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects.clone(), managed_access(), io_limits());
    let (mut manifest, bytes) = fixture().await;
    let key = candidate_key();
    let reference = store.create_candidate(&key, bytes.clone()).await.unwrap();
    manifest.version = 2;
    let replacement = encode_manifest(&mut manifest, None, None, write_manifest_file_to_path)
        .await
        .unwrap();
    assert_eq!(bytes.len(), replacement.len());
    objects.objects.lock().unwrap().get_mut(key.as_str()).unwrap().data = replacement.to_vec();
    assert!(matches!(store.read_exact(&reference).await, Err(LanceManifestError::DigestMismatch)));
    {
        let mut stored = objects.objects.lock().unwrap();
        let object = stored.get_mut(key.as_str()).unwrap();
        object.data = bytes.to_vec();
        object.body_revision = Some(uuid::Uuid::from_u128(99));
    }
    assert!(matches!(
        store.read_exact(&reference).await,
        Err(LanceManifestError::ReferenceMismatch { .. })
    ));
}

#[tokio::test]
async fn managed_budget_and_scope_reject_before_get() {
    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects.clone(), managed_access(), io_limits());
    let (_, bytes) = fixture().await;
    let reference = store.create_candidate(&candidate_key(), bytes).await.unwrap();
    objects.gets.store(0, std::sync::atomic::Ordering::SeqCst);
    let limits = super::ManifestIoLimits {
        max_manifest_bytes: std::num::NonZeroU64::new(1).unwrap(),
        ..io_limits()
    };
    let limited = super::object_store::ManagedObjectStore::new(objects.clone(), managed_access(), limits);
    assert!(matches!(
        limited.read_exact(&reference).await,
        Err(LanceManifestError::ReadLimitExceeded { .. })
    ));
    let mut access = managed_access();
    access = crate::storage_api::vector::ManagedObjectAccess::try_from_parts(
        access.bucket().clone(),
        access.table_id().clone(),
        "another/prefix/".into(),
        [crate::storage_api::vector::ManagedObjectOperation::Get].into(),
    )
    .unwrap();
    let restricted = super::object_store::ManagedObjectStore::new(objects.clone(), access, io_limits());
    assert!(matches!(
        restricted.read_exact(&reference).await,
        Err(LanceManifestError::ManagedAccessDenied(_))
    ));
    assert_eq!(objects.gets.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn managed_object_store_ranges_use_exact_manifest_reference() {
    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects, managed_access(), io_limits());
    let (_, bytes) = fixture().await;
    let key = candidate_key();
    store.create_candidate(&key, bytes.clone()).await.unwrap();
    let path = Path::from(key.as_str());
    let range = store.get_range(&path, 4..16).await.unwrap();
    assert_eq!(range, bytes.slice(4..16));
    assert_eq!(store.head(&path).await.unwrap().size, bytes.len() as u64);
    let unknown = Path::from(format!("{}_versions/999.manifest", managed_access().allowed_prefix()));
    assert!(store.get(&unknown).await.is_err());
}

#[tokio::test]
async fn managed_manifest_requires_non_nil_body_revision() {
    use crate::table_catalog::{CatalogMetadataRef, TableCatalogObject};
    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects.clone(), managed_access(), io_limits());
    let (_, bytes) = fixture().await;
    let object = TableCatalogObject {
        data: bytes.to_vec(),
        body_revision: None,
        etag: None,
        mod_time: None,
    };
    let reference = CatalogMetadataRef::from_read(candidate_key(), &object).unwrap();
    assert!(matches!(
        store.read_exact(&reference).await,
        Err(LanceManifestError::ReferenceMismatch { .. })
    ));
    assert_eq!(objects.gets.load(std::sync::atomic::Ordering::SeqCst), 0);
    let nil = TableCatalogObject {
        body_revision: Some(uuid::Uuid::nil()),
        ..object
    };
    assert!(CatalogMetadataRef::from_read(candidate_key(), &nil).is_err());
}

fn index_spec() -> super::schema::VectorIndexManifestSpec {
    super::schema::VectorIndexManifestSpec {
        schema_version: 1,
        dimension: dimension(),
        distance_metric: super::schema::VectorDistanceMetric::Cosine,
        non_filterable_metadata_keys: ["private".to_string()].into(),
        encryption_descriptor_sha256: crate::table_catalog::CatalogContentSha256::digest(b"AES256"),
    }
}

fn resource_identity() -> crate::table_catalog::CatalogResourceIdentity {
    let access = managed_access();
    crate::table_catalog::CatalogResourceIdentity::try_new(
        access.bucket().clone(),
        access.table_id().clone(),
        crate::table_catalog::CatalogFormat::Lance,
    )
    .unwrap()
}

#[test]
fn manifest_binding_rejects_duplicate_unknown_and_mismatched_configuration() {
    let resource = resource_identity();
    let index = index_spec();
    let metadata = manifest_metadata(&resource, &index).unwrap();
    let binding = metadata.get(VECTOR_BINDING_KEY).unwrap();
    assert!(VectorManifestBindingV1::decode(binding, &resource, &index).is_ok());
    let duplicate = binding.replacen("{", "{\"dimension\":3,", 1);
    assert!(VectorManifestBindingV1::decode(&duplicate, &resource, &index).is_err());
    let additive = binding.replacen("{", "{\"unexpected\":true,", 1);
    assert!(VectorManifestBindingV1::decode(&additive, &resource, &index).is_ok());
    let mut missing: serde_json::Value = serde_json::from_str(binding).unwrap();
    missing.as_object_mut().unwrap().remove("encryption_descriptor_sha256");
    assert!(VectorManifestBindingV1::decode(&missing.to_string(), &resource, &index).is_err());
    for (key, value) in [
        ("dimension", serde_json::json!(4)),
        ("encoding_version", serde_json::json!(2)),
        ("bucket_incarnation", serde_json::json!(uuid::Uuid::nil())),
        ("distance_metric", serde_json::json!("dot")),
        ("encryption_descriptor_sha256", serde_json::json!("F".repeat(64))),
        ("non_filterable_metadata_keys", serde_json::json!(["private", "private"])),
    ] {
        let mut modified: serde_json::Value = serde_json::from_str(binding).unwrap();
        modified[key] = value;
        assert!(
            VectorManifestBindingV1::decode(&modified.to_string(), &resource, &index).is_err(),
            "{key}"
        );
    }
}

#[tokio::test]
async fn descriptor_rejects_missing_optional_fields_and_reference_substitution() {
    let resource = resource_identity();
    let index = index_spec();
    let metadata = manifest_metadata(&resource, &index).unwrap();
    let mut manifest = empty_manifest(dimension(), 1, metadata.clone()).unwrap();
    let bytes = encode_manifest(&mut manifest, None, None, write_manifest_file_to_path)
        .await
        .unwrap();
    let object = crate::table_catalog::TableCatalogObject {
        data: bytes.to_vec(),
        body_revision: Some(uuid::Uuid::from_u128(10)),
        etag: None,
        mod_time: None,
    };
    let reference = crate::table_catalog::CatalogMetadataRef::from_read(candidate_key(), &object).unwrap();
    let validated =
        ValidatedLanceManifest::read_bound(bytes, &reference, &resource, &index, 1, io_limits().max_manifest_bytes.get())
            .await
            .unwrap();
    let descriptor = validated.format_descriptor(&resource, &index, &reference).unwrap();
    assert!(LanceManifestDescriptorV1::decode(&descriptor, &resource, &index).is_ok());
    let other_key = crate::table_catalog::CatalogObjectKey::try_new(format!(
        "{}_versions/{}/1.manifest",
        resource.dataset_prefix(),
        uuid::Uuid::from_u128(11)
    ))
    .unwrap();
    let substituted = crate::table_catalog::CatalogMetadataRef::from_read(other_key, &object).unwrap();
    assert!(matches!(
        validated.format_descriptor(&resource, &index, &substituted),
        Err(LanceManifestError::ReferenceMismatch { .. })
    ));
    for missing in ["body_revision", "etag"] {
        let mut payload: serde_json::Value = serde_json::from_slice(descriptor.payload()).unwrap();
        payload["metadata"].as_object_mut().unwrap().remove(missing);
        let changed = crate::table_catalog::CatalogFormatDescriptor::try_new(
            1,
            crate::table_catalog::CatalogFormat::Lance,
            1,
            reference.clone(),
            serde_json::to_vec(&payload).unwrap(),
        )
        .unwrap();
        assert!(LanceManifestDescriptorV1::decode(&changed, &resource, &index).is_err());
    }
    for (field, value) in [
        ("library_version", serde_json::json!("14.0.2")),
        ("library_version", serde_json::json!("15.0.0")),
        ("library_version", serde_json::json!("16.0.0")),
        ("unknown_field", serde_json::json!(true)),
    ] {
        let mut payload: serde_json::Value = serde_json::from_slice(descriptor.payload()).unwrap();
        payload[field] = value;
        let changed = crate::table_catalog::CatalogFormatDescriptor::try_new(
            1,
            crate::table_catalog::CatalogFormat::Lance,
            1,
            reference.clone(),
            serde_json::to_vec(&payload).unwrap(),
        )
        .unwrap();
        assert!(LanceManifestDescriptorV1::decode(&changed, &resource, &index).is_ok(), "{field}");
    }
    for (field, value) in [
        ("descriptor_version", serde_json::json!(2)),
        ("library_version", serde_json::json!("")),
        ("footer_minor", serde_json::json!(3)),
        ("data_storage_version", serde_json::json!("2.1")),
        ("ann_partitions", serde_json::json!(0)),
    ] {
        let mut payload: serde_json::Value = serde_json::from_slice(descriptor.payload()).unwrap();
        payload[field] = value;
        let changed = crate::table_catalog::CatalogFormatDescriptor::try_new(
            1,
            crate::table_catalog::CatalogFormat::Lance,
            1,
            reference.clone(),
            serde_json::to_vec(&payload).unwrap(),
        )
        .unwrap();
        assert!(LanceManifestDescriptorV1::decode(&changed, &resource, &index).is_err(), "{field}");
    }
    let duplicate = String::from_utf8(descriptor.payload().to_vec())
        .unwrap()
        .replacen("{", "{\"descriptor_version\":1,", 1);
    let changed = crate::table_catalog::CatalogFormatDescriptor::try_new(
        1,
        crate::table_catalog::CatalogFormat::Lance,
        1,
        reference.clone(),
        duplicate.into_bytes(),
    )
    .unwrap();
    assert!(LanceManifestDescriptorV1::decode(&changed, &resource, &index).is_err());
    let mut payload: serde_json::Value = serde_json::from_slice(descriptor.payload()).unwrap();
    payload["metadata"]["content_sha256"] = serde_json::json!("0".repeat(64));
    let changed = crate::table_catalog::CatalogFormatDescriptor::try_new(
        1,
        crate::table_catalog::CatalogFormat::Lance,
        1,
        reference,
        serde_json::to_vec(&payload).unwrap(),
    )
    .unwrap();
    assert!(LanceManifestDescriptorV1::decode(&changed, &resource, &index).is_err());
}

#[derive(Clone)]
struct CatalogManagedObjects(crate::table_catalog::test_support::TestCatalogObjectBackend);

#[async_trait::async_trait]
impl super::ManagedManifestObjects for CatalogManagedObjects {
    async fn create_multipart(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
    ) -> Result<Arc<dyn super::ManagedDatasetMultipart>, LanceManifestError> {
        access.check(key.as_str(), crate::storage_api::vector::ManagedObjectOperation::CreateMultipart)?;
        Ok(Arc::new(TestDatasetMultipart {
            objects: Arc::new(self.clone()),
            access: access.clone(),
            key: key.clone(),
            state: tokio::sync::Mutex::new(TestDatasetMultipartState::default()),
        }))
    }

    async fn create_only(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
        content: Bytes,
    ) -> Result<crate::table_catalog::TableCatalogObjectMetadata, LanceManifestError> {
        use crate::table_catalog::TableCatalogObjectBackend;
        access.check(key.as_str(), crate::storage_api::vector::ManagedObjectOperation::CreateOnly)?;
        self.0.revalidate_bucket_handle(access.bucket()).await?;
        self.0
            .put_object(
                access.bucket().storage_bucket_id().as_str(),
                key.as_str(),
                content.to_vec(),
                crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
            )
            .await?;
        self.head(access, key).await
    }

    async fn get(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
        range: Option<std::ops::Range<u64>>,
        expected_body_revision: Option<uuid::Uuid>,
    ) -> Result<crate::table_catalog::TableCatalogObject, LanceManifestError> {
        use crate::table_catalog::TableCatalogObjectBackend;
        access.check(key.as_str(), crate::storage_api::vector::ManagedObjectOperation::Get)?;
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
                reason: "test backend returned a different body revision",
            });
        }
        if let Some(range) = range {
            object.data = object.data[range.start as usize..range.end as usize].to_vec();
        }
        Ok(object)
    }

    async fn head(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
    ) -> Result<crate::table_catalog::TableCatalogObjectMetadata, LanceManifestError> {
        use crate::table_catalog::TableCatalogObjectBackend;
        access.check(key.as_str(), crate::storage_api::vector::ManagedObjectOperation::Head)?;
        self.0.revalidate_bucket_handle(access.bucket()).await?;
        self.0
            .object_metadata(access.bucket().storage_bucket_id().as_str(), key.as_str())
            .await?
            .ok_or_else(|| LanceManifestError::ObjectNotFound {
                key: key.as_str().to_string(),
            })
    }
}

struct CatalogFixture {
    backend: crate::table_catalog::test_support::TestCatalogObjectBackend,
    store: Arc<crate::table_catalog::ObjectTableCatalogStore<crate::table_catalog::test_support::TestCatalogObjectBackend>>,
    adapter: super::LanceManifestAdapter<crate::table_catalog::test_support::TestCatalogObjectBackend>,
}

impl CatalogFixture {
    async fn request(&self, attempt: u128) -> super::ManifestPrepareRequest {
        use crate::table_catalog::*;
        let access = managed_access();
        let head = self
            .store
            .read_catalog_head(
                access.bucket(),
                &Namespace::parse("indexes").unwrap(),
                &CatalogName::parse("index.v1").unwrap(),
            )
            .await
            .unwrap();
        super::ManifestPrepareRequest {
            parts: CatalogCommitParts {
                resource_identity: resource_identity(),
                namespace: Namespace::parse("indexes").unwrap(),
                name: CatalogName::parse("index.v1").unwrap(),
                expected_head: head.expected_head(),
                commit_id: CatalogCommitId::try_new(uuid::Uuid::from_u128(attempt).to_string()).unwrap(),
                operation: "update".into(),
                idempotency_key: None,
                writer: None,
            },
            index: index_spec(),
        }
    }
}

async fn catalog_fixture() -> CatalogFixture {
    use crate::table_catalog::*;
    let backend = test_support::TestCatalogObjectBackend::default();
    let access = managed_access();
    let bucket_id = access.bucket().storage_bucket_id().as_str();
    backend
        .state
        .lock()
        .await
        .bucket_handles
        .insert(bucket_id.into(), access.bucket().clone());
    let store = Arc::new(
        ObjectTableCatalogStore::for_vector_scope(backend.clone(), access.bucket().clone())
            .await
            .unwrap(),
    );
    store
        .put_table_bucket(TableBucketEntry {
            vector_bucket_binding: Some(VectorBucketBindingV1::from_handle(access.bucket()).unwrap()),
            version: 2,
            table_bucket: bucket_id.into(),
            catalog_type: "s3vectors".into(),
            warehouse_root: format!("s3://{bucket_id}/"),
            state: TableCatalogEntryState::Active,
            properties: Default::default(),
            active_rename_id: None,
            created_at: None,
            updated_at: None,
        })
        .await
        .unwrap();
    let namespace = Namespace::parse("indexes").unwrap();
    store
        .create_namespace(NamespaceEntry {
            version: 1,
            table_bucket: bucket_id.into(),
            namespace: namespace.public_name(),
            namespace_id: namespace.storage_id(),
            state: TableCatalogEntryState::Active,
            properties: Default::default(),
            created_at: None,
            updated_at: None,
        })
        .await
        .unwrap();
    let name = CatalogName::parse("index.v1").unwrap();
    let adapter = super::LanceManifestAdapter::new(
        store.clone(),
        Arc::new(CatalogManagedObjects(backend.clone())),
        access.clone(),
        name.clone(),
        index_spec(),
        io_limits(),
    )
    .unwrap();
    let resource = resource_identity();
    let mut entry = TableEntry {
        vector_head_binding: None,
        vector_index_definition: None,
        vector_maintenance_binding: None,
        version: 2,
        table_bucket: bucket_id.into(),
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
    let request = super::ManifestPrepareRequest {
        parts: CatalogCommitParts {
            resource_identity: resource.clone(),
            namespace,
            name,
            expected_head: CatalogExpectedHead::from_entry(&entry, None, None).unwrap(),
            commit_id: CatalogCommitId::try_new(uuid::Uuid::from_u128(3).to_string()).unwrap(),
            operation: "create".into(),
            idempotency_key: None,
            writer: None,
        },
        index: index_spec(),
    };
    let prepared = adapter.prepare_empty_index(&access, request).await.unwrap();
    entry.metadata_location = prepared.candidate_metadata().object_key().as_str().into();
    entry.vector_head_binding =
        Some(VectorHeadBindingV1::try_new(&resource, prepared.candidate_metadata(), prepared.format_descriptor()).unwrap());
    store.create_table(entry).await.unwrap();
    CatalogFixture { backend, store, adapter }
}

#[tokio::test]
async fn catalog_prepared_lance_commit_publishes_real_manifest() {
    use crate::table_catalog::TableCatalogObjectBackend;
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let initial = fixture.adapter.load_current(&access, &resource_identity()).await.unwrap();
    assert_eq!(initial.manifest_version, 1);
    let committed = fixture
        .adapter
        .commit_empty_index(&access, fixture.request(4).await)
        .await
        .unwrap();
    assert_eq!(committed.manifest_version, 2);
    assert_eq!(committed.index, index_spec());
    let stored = fixture
        .backend
        .read_object(access.bucket().storage_bucket_id().as_str(), committed.reference.object_key().as_str())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.body_revision, committed.reference.body_revision().map(|value| value.as_uuid()));
    assert_eq!(stored.data.len() as u64, committed.reference.content_length());
    let validated = ValidatedLanceManifest::read_bound(
        stored.data.into(),
        &committed.reference,
        &resource_identity(),
        &index_spec(),
        2,
        io_limits().max_manifest_bytes.get(),
    )
    .await
    .unwrap();
    assert_eq!(validated.manifest().version, 2);
    assert_eq!(
        fixture
            .adapter
            .load_committed_version(&access, &resource_identity(), std::num::NonZeroU64::new(1).unwrap())
            .await
            .unwrap()
            .reference,
        initial.reference
    );
}

#[tokio::test]
async fn catalog_vector_history_ignores_uncommitted_manifest() {
    use crate::table_catalog::TableCatalogObjectBackend;
    use futures::TryStreamExt;
    use lance_table::io::commit::{CommitHandler, ManifestNamingScheme};
    let fixture = catalog_fixture().await;
    let access = managed_access();
    fixture
        .adapter
        .commit_empty_index(&access, fixture.request(4).await)
        .await
        .unwrap();
    let mut unpublished =
        empty_manifest(dimension(), 999, manifest_metadata(&resource_identity(), &index_spec()).unwrap()).unwrap();
    let bytes = encode_manifest(&mut unpublished, None, None, write_manifest_file_to_path)
        .await
        .unwrap();
    let ordinary_path = format!("{}_versions/999.manifest", access.allowed_prefix());
    let candidate_path = format!("{}_versions/{}/999.manifest", access.allowed_prefix(), uuid::Uuid::from_u128(999));
    for path in [&ordinary_path, &candidate_path] {
        fixture
            .backend
            .seed_object(access.bucket().storage_bucket_id().as_str(), path, bytes.to_vec())
            .await;
    }
    let listed = fixture
        .backend
        .list_objects(access.bucket().storage_bucket_id().as_str(), access.allowed_prefix())
        .await
        .unwrap();
    assert!(listed.contains(&ordinary_path) && listed.contains(&candidate_path));
    let handler = fixture.adapter.handler(None);
    let base = Path::from(access.allowed_prefix().trim_end_matches('/'));
    let store = ObjectStore::memory();
    assert_eq!(handler.resolve_latest_location(&base, &store).await.unwrap().version, 2);
    assert!(
        handler
            .resolve_version_location(&base, 999, store.inner.as_ref())
            .await
            .is_err()
    );
    assert!(
        !handler
            .version_exists(&base, 999, store.inner.as_ref(), ManifestNamingScheme::V1)
            .await
            .unwrap()
    );
    assert!(handler.resolve_identity(&base, &store, 999).await.unwrap().is_none());
    let versions: Vec<_> = handler
        .list_manifest_locations(&base, &store, true)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(versions.iter().map(|location| location.version).collect::<Vec<_>>(), vec![2, 1]);
    let since: Vec<_> = handler
        .list_manifest_locations_since(&base, &store, 1)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(since.iter().map(|location| location.version).collect::<Vec<_>>(), vec![2]);
    let detached: Vec<_> = handler
        .list_detached_manifest_locations(&base, &store)
        .try_collect()
        .await
        .unwrap();
    assert!(detached.is_empty());
}

#[tokio::test]
async fn catalog_prepared_manifest_rejects_stale_head_and_replacement() {
    use crate::table_catalog::{TableCatalogStore, TableCatalogStoreError};
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let first = fixture
        .adapter
        .prepare_empty_index(&access, fixture.request(4).await)
        .await
        .unwrap();
    let second = fixture
        .adapter
        .prepare_empty_index(&access, fixture.request(5).await)
        .await
        .unwrap();
    fixture.store.commit_prepared(first).await.unwrap();
    assert!(matches!(
        fixture.store.commit_prepared(second).await,
        Err(TableCatalogStoreError::Conflict(_))
    ));
    let current = fixture.adapter.load_current(&access, &resource_identity()).await.unwrap();
    assert_eq!(current.manifest_version, 2);
    let third = fixture
        .adapter
        .prepare_empty_index(&access, fixture.request(6).await)
        .await
        .unwrap();
    let key = third.candidate_metadata().object_key().as_str();
    let mut replacement =
        empty_manifest(dimension(), 4, manifest_metadata(&resource_identity(), &index_spec()).unwrap()).unwrap();
    let bytes = encode_manifest(&mut replacement, None, None, write_manifest_file_to_path)
        .await
        .unwrap();
    assert_eq!(bytes.len() as u64, third.candidate_metadata().content_length());
    fixture
        .backend
        .seed_object(access.bucket().storage_bucket_id().as_str(), key, bytes.to_vec())
        .await;
    assert!(fixture.store.commit_prepared(third).await.is_err());
    assert_eq!(
        fixture
            .adapter
            .load_current(&access, &resource_identity())
            .await
            .unwrap()
            .reference,
        current.reference
    );
}

fn timestamped_manifest_writer<'a>(
    store: &'a ObjectStore,
    manifest: &'a mut Manifest,
    indices: Option<Vec<lance_table::format::IndexMetadata>>,
    path: &'a Path,
    transaction: Option<lance_table::format::Transaction>,
) -> futures::future::BoxFuture<'a, lance_core::Result<lance_io::object_writer::WriteResult>> {
    manifest.timestamp_nanos = 42;
    write_manifest_file_to_path(store, manifest, indices, path, transaction)
}

#[tokio::test]
async fn commit_after_checks_stable_predecessor_and_uses_writer() {
    use lance_table::io::commit::{CommitHandler, ManifestNamingScheme, PredecessorIdentity, write_manifest_file_to_path};
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let base = Path::from(access.allowed_prefix().trim_end_matches('/'));
    let store = ObjectStore::memory();
    let handler = fixture.adapter.handler(Some(fixture.request(4).await));
    let predecessor = handler.resolve_latest_identity(&base, &store).await.unwrap().unwrap();
    let wrong = PredecessorIdentity {
        version: predecessor.version,
        identity: "different-resource".into(),
    };
    let mut manifest = empty_manifest(dimension(), 2, manifest_metadata(&resource_identity(), &index_spec()).unwrap()).unwrap();
    let result = handler
        .commit_after(
            &mut manifest,
            None,
            &base,
            &store,
            write_manifest_file_to_path,
            ManifestNamingScheme::V1,
            None,
            &wrong,
        )
        .await;
    assert!(matches!(
        result,
        Err(lance_table::io::commit::CommitError::OtherError(
            lance_core::Error::PrerequisiteFailed { .. }
        ))
    ));
    handler
        .commit_after(
            &mut manifest,
            None,
            &base,
            &store,
            timestamped_manifest_writer,
            ManifestNamingScheme::V1,
            None,
            &predecessor,
        )
        .await
        .unwrap();
    assert_eq!(manifest.timestamp_nanos, 42);
    assert_eq!(handler.resolve_identity(&base, &store, 1).await.unwrap(), Some(predecessor.clone()));
    assert!(
        handler
            .commit_after(
                &mut manifest,
                None,
                &base,
                &store,
                write_manifest_file_to_path,
                ManifestNamingScheme::V1,
                None,
                &predecessor
            )
            .await
            .is_err()
    );
    assert!(handler.forget_version(&base, 1, &predecessor.identity).await.is_err());
    assert!(handler.delete(&base).await.is_err());
}

#[tokio::test]
async fn same_attempt_reuses_exact_candidate_and_catalog_result() {
    use crate::table_catalog::TableCatalogStore;
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let first = fixture
        .adapter
        .prepare_empty_index(&access, fixture.request(4).await)
        .await
        .unwrap();
    let repeated = fixture
        .adapter
        .prepare_empty_index(&access, fixture.request(4).await)
        .await
        .unwrap();
    assert_eq!(first.candidate_metadata(), repeated.candidate_metadata());
    assert_eq!(first.request_digest(), repeated.request_digest());
    let committed = fixture.store.commit_prepared(first).await.unwrap();
    let retried = fixture.store.commit_prepared(repeated).await.unwrap();
    assert_eq!(committed.table, retried.table);
    assert_eq!(
        fixture
            .adapter
            .load_current(&access, &resource_identity())
            .await
            .unwrap()
            .manifest_version,
        2
    );
}

#[test]
fn manifest_path_requires_attempt_uuid_and_exact_version() {
    use crate::table_catalog::{CatalogMetadataRef, CatalogObjectKey, TableCatalogObject};
    let resource = resource_identity();
    for suffix in [
        "1.manifest",
        "not-a-uuid/1.manifest",
        "00000000-0000-0000-0000-000000000003/01.manifest",
        "00000000-0000-0000-0000-000000000003/2.manifest",
    ] {
        let key = CatalogObjectKey::try_new(format!("{}_versions/{suffix}", resource.dataset_prefix())).unwrap();
        let reference = CatalogMetadataRef::from_read(
            key,
            &TableCatalogObject {
                data: Vec::new(),
                body_revision: Some(uuid::Uuid::from_u128(5)),
                etag: None,
                mod_time: None,
            },
        )
        .unwrap();
        assert!(validate_manifest_path(&resource, &reference, 1, None).is_err());
    }
}

#[tokio::test]
async fn create_storage_denial_preserves_source_without_candidate_readback() {
    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects.clone(), managed_access(), io_limits());
    let (_, bytes) = fixture().await;
    store.create_candidate(&candidate_key(), bytes.clone()).await.unwrap();
    objects.deny_create.store(true, std::sync::atomic::Ordering::SeqCst);
    objects.gets.store(0, std::sync::atomic::Ordering::SeqCst);
    let retry = super::object_store::ManagedObjectStore::new(objects.clone(), managed_access(), io_limits());
    let error = retry.prepare_candidate(&candidate_key(), bytes).await.unwrap_err();
    assert!(matches!(error, LanceManifestError::Storage { .. }));
    let source = error.source().unwrap().downcast_ref::<std::io::Error>().unwrap();
    assert_eq!(source.kind(), std::io::ErrorKind::PermissionDenied);
    assert_eq!(objects.gets.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[test]
fn catalog_io_errors_preserve_classification_and_source_through_lance() {
    use crate::table_catalog::{CatalogIoErrorKind, TableCatalogStoreError};
    for classification in [
        CatalogIoErrorKind::Denied,
        CatalogIoErrorKind::Conflict,
        CatalogIoErrorKind::Unavailable,
        CatalogIoErrorKind::Internal,
    ] {
        let error = TableCatalogStoreError::Io {
            classification,
            context: "test managed read",
            source: Box::new(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
        };
        let result = super::commit::to_commit_error(LanceManifestError::Catalog(error));
        let lance_table::io::commit::CommitError::OtherError(engine_error) = result else {
            panic!("I/O failure must retain its typed source");
        };
        let mut source: &(dyn Error + 'static) = &engine_error;
        let mut retained_kind = None;
        let mut retained_io = None;
        loop {
            if let Some(TableCatalogStoreError::Io { classification, .. }) = source.downcast_ref::<TableCatalogStoreError>() {
                retained_kind = Some(*classification);
            }
            if let Some(io) = source.downcast_ref::<std::io::Error>() {
                retained_io = Some(io.kind());
            }
            let Some(next) = source.source() else {
                break;
            };
            source = next;
        }
        assert_eq!(retained_kind, Some(classification));
        assert_eq!(retained_io, Some(std::io::ErrorKind::PermissionDenied));
    }
}

#[derive(Default)]
struct TestDatasetMultipartState {
    parts: std::collections::BTreeMap<u16, Vec<Bytes>>,
    completed: Option<crate::table_catalog::TableCatalogObjectMetadata>,
    aborted: bool,
}

struct TestDatasetMultipart {
    objects: Arc<dyn super::ManagedManifestObjects>,
    access: crate::storage_api::vector::ManagedObjectAccess,
    key: crate::table_catalog::CatalogObjectKey,
    state: tokio::sync::Mutex<TestDatasetMultipartState>,
}

#[async_trait::async_trait]
impl super::ManagedDatasetMultipart for TestDatasetMultipart {
    async fn put_part(&self, part_number: u16, content: Vec<Bytes>, size: u64) -> Result<(), LanceManifestError> {
        self.access
            .check(self.key.as_str(), crate::storage_api::vector::ManagedObjectOperation::UploadPart)?;
        assert_eq!(content.iter().map(|part| part.len() as u64).sum::<u64>(), size);
        assert!((1..=10_000).contains(&part_number));
        let mut state = self.state.lock().await;
        assert!(!state.aborted && state.completed.is_none());
        assert!(state.parts.insert(part_number, content).is_none());
        Ok(())
    }

    async fn complete(
        &self,
        expected_parts: u16,
    ) -> Result<crate::table_catalog::TableCatalogObjectMetadata, LanceManifestError> {
        self.access
            .check(self.key.as_str(), crate::storage_api::vector::ManagedObjectOperation::CompleteMultipart)?;
        let mut state = self.state.lock().await;
        if let Some(completed) = &state.completed {
            return Ok(completed.clone());
        }
        if state.aborted || state.parts.len() != usize::from(expected_parts) || expected_parts == 0 {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "multipart fixture is incomplete",
            });
        }
        let mut data = Vec::new();
        for number in 1..=expected_parts {
            let parts = state.parts.get(&number).ok_or(LanceManifestError::ReferenceMismatch {
                reason: "multipart fixture has a missing part",
            })?;
            for part in parts {
                data.extend_from_slice(part);
            }
        }
        let metadata = self.objects.create_only(&self.access, &self.key, Bytes::from(data)).await?;
        state.completed = Some(metadata.clone());
        Ok(metadata)
    }

    async fn abort(&self) -> Result<(), LanceManifestError> {
        self.access
            .check(self.key.as_str(), crate::storage_api::vector::ManagedObjectOperation::AbortMultipart)?;
        let mut state = self.state.lock().await;
        if state.completed.is_none() {
            state.aborted = true;
            state.parts.clear();
        }
        Ok(())
    }
}

fn dataset_access() -> crate::storage_api::vector::ManagedObjectAccess {
    use crate::storage_api::vector::{ManagedObjectAccess, ManagedObjectOperation};
    let access = managed_access();
    ManagedObjectAccess::try_from_parts(
        access.bucket().clone(),
        access.table_id().clone(),
        access.allowed_prefix().to_string(),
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
    .unwrap()
}

fn native_data_path(suffix: u8) -> Path {
    Path::from(format!(
        "{}data/{}{:026x}.lance",
        dataset_access().allowed_prefix(),
        "0".repeat(24),
        suffix
    ))
}

#[tokio::test]
async fn managed_data_put_and_streamed_ranges_preserve_exact_identity() {
    use object_store_lance::{ObjectStore as _, PutOptions};
    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects.clone(), dataset_access(), io_limits());
    let path = native_data_path(1);
    let data = Bytes::from(
        (0..12 * 1024 * 1024)
            .map(|position| (position % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let created = store
        .put_opts(&path, data.clone().into(), PutOptions::default())
        .await
        .unwrap();
    assert!(created.version.is_some());
    let range = store.get_range(&path, 13..(data.len() as u64 - 17)).await.unwrap();
    assert_eq!(range, data.slice(13..data.len() - 17));
    {
        let ranges = objects.ranges.lock().unwrap();
        assert!(ranges.len() > 1);
        assert!(
            ranges
                .iter()
                .all(|range| range.as_ref().is_some_and(|range| range.end - range.start <= 1024 * 1024))
        );
    }
    assert!(
        store
            .put_opts(&path, Bytes::from_static(b"replacement").into(), PutOptions::default())
            .await
            .is_err()
    );
    assert_eq!(store.get(&path).await.unwrap().bytes().await.unwrap(), data);
}

#[tokio::test]
async fn cached_data_reads_verify_replaced_and_missing_objects() {
    use object_store_lance::{Error, GetOptions, GetRange, ObjectStore as _};
    use std::sync::atomic::Ordering;

    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects.clone(), dataset_access(), io_limits());
    for (path, bytes) in [
        (native_data_path(1), Bytes::new()),
        (native_data_path(2), Bytes::from_static(b"original")),
    ] {
        store.put(&path, bytes.clone().into()).await.unwrap();
        let mut options = vec![
            GetOptions::new().with_head(true),
            GetOptions::new().with_range(Some(GetRange::Suffix(0))),
            GetOptions::new().with_if_none_match(Some("*")),
        ];
        if bytes.is_empty() {
            options.push(GetOptions::default());
        } else {
            let heads = objects.heads.load(Ordering::SeqCst);
            assert_eq!(store.get_range(&path, 0..4).await.unwrap(), bytes.slice(..4));
            assert_eq!(objects.heads.load(Ordering::SeqCst), heads);
        }
        for option in &options {
            let result = store.get_opts(&path, option.clone()).await;
            if option.if_none_match.is_some() {
                assert!(matches!(result, Err(Error::NotModified { .. })));
            } else {
                assert!(result.unwrap().bytes().await.unwrap().is_empty());
            }
        }

        objects.objects.lock().unwrap().get_mut(path.as_ref()).unwrap().body_revision = Some(uuid::Uuid::new_v4());
        for option in &options {
            assert!(matches!(store.get_opts(&path, option.clone()).await, Err(Error::Generic { source, .. })
                if matches!(source.downcast_ref::<LanceManifestError>(), Some(LanceManifestError::ReferenceMismatch { .. }))));
        }
        if !bytes.is_empty() {
            assert!(store.get_range(&path, 0..4).await.is_err());
        }

        objects.objects.lock().unwrap().remove(path.as_ref()).unwrap();
        for option in options {
            assert!(matches!(store.get_opts(&path, option).await, Err(Error::NotFound { .. })));
        }
        if !bytes.is_empty() {
            assert!(matches!(store.get_range(&path, 0..4).await, Err(Error::NotFound { .. })));
        }
    }
}

#[tokio::test]
async fn managed_data_stream_rejects_revision_change_between_chunks() {
    use futures::StreamExt;
    use object_store_lance::{GetResultPayload, ObjectStore as _, PutOptions};
    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects.clone(), dataset_access(), io_limits());
    let path = native_data_path(2);
    store
        .put_opts(&path, Bytes::from(vec![7; 3 * 1024 * 1024]).into(), PutOptions::default())
        .await
        .unwrap();
    let response = store.get(&path).await.unwrap();
    let GetResultPayload::Stream(mut stream) = response.payload else {
        panic!("managed reads must stream");
    };
    assert_eq!(stream.next().await.unwrap().unwrap().len(), 1024 * 1024);
    objects.objects.lock().unwrap().get_mut(path.as_ref()).unwrap().body_revision = Some(uuid::Uuid::new_v4());
    assert!(stream.next().await.unwrap().is_err());
}

#[tokio::test]
async fn managed_multipart_complete_and_abort_preserve_completed_object() {
    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects, dataset_access(), io_limits());
    let path = native_data_path(3);
    let mut upload = store.put_multipart(&path).await.unwrap();
    let first = upload.put_part(Bytes::from(vec![1; 5 * 1024 * 1024]).into());
    let second = upload.put_part(Bytes::from_static(b"tail").into());
    second.await.unwrap();
    assert!(upload.complete().await.is_err());
    first.await.unwrap();
    let complete = upload.complete().await.unwrap();
    assert_eq!(upload.complete().await.unwrap().version, complete.version);
    upload.abort().await.unwrap();
    assert_eq!(store.head(&path).await.unwrap().size, 5 * 1024 * 1024 + 4);
    assert_eq!(
        store.get_range(&path, 5 * 1024 * 1024..5 * 1024 * 1024 + 4).await.unwrap(),
        Bytes::from_static(b"tail")
    );
}

#[tokio::test]
async fn managed_data_access_requires_registered_reference_and_native_write_path() {
    use object_store_lance::{ObjectStore as _, PutOptions};
    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects.clone(), dataset_access(), io_limits());
    assert!(store.get(&native_data_path(4)).await.is_err());
    for relative in [
        "data/../foreign.lance",
        "data/http://host/object",
        "_versions/999.manifest",
        "query-results/result",
        "_transactions/01-00000000-0000-0000-0000-000000000001.txn",
    ] {
        let path = Path::from(format!("{}{relative}", dataset_access().allowed_prefix()));
        assert!(
            store
                .put_opts(&path, Bytes::from_static(b"bad").into(), PutOptions::default())
                .await
                .is_err()
        );
    }
    assert!(objects.objects.lock().unwrap().is_empty());
}

use std::num::{NonZeroU64, NonZeroUsize};

fn dataset_record(key: &str, data: [f32; 3], metadata: Option<serde_json::Value>) -> super::dataset::VectorRecord {
    super::dataset::VectorRecord {
        key: key.to_string(),
        data: data.into(),
        metadata: metadata.map(|value| value.as_object().unwrap().clone()),
    }
}

fn all_vector_fields() -> super::dataset::VectorProjection {
    super::dataset::VectorProjection {
        data: true,
        metadata: true,
    }
}

#[tokio::test]
async fn dataset_put_replaces_exact_key_and_preserves_old_catalog_snapshot() {
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let old = fixture.adapter.open_current(&access, &resource_identity()).await.unwrap();
    let created = fixture
        .adapter
        .put_vectors(
            &access,
            fixture.request(101).await,
            &[
                dataset_record("first", [1.0, 2.0, 3.0], Some(serde_json::json!({"genre":"drama","year":2020}))),
                dataset_record("second", [3.0, 2.0, 1.0], None),
            ],
        )
        .await
        .unwrap();
    assert_eq!(created.info().manifest_version, 2);
    assert!(old.get(&["first".to_string()], all_vector_fields()).await.unwrap().is_empty());
    let updated = fixture
        .adapter
        .put_vectors(
            &access,
            fixture.request(102).await,
            &[dataset_record(
                "first",
                [9.0, 8.0, 7.0],
                Some(serde_json::json!({"genre":"comedy"})),
            )],
        )
        .await
        .unwrap();
    let current = updated.get(&["first".to_string()], all_vector_fields()).await.unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].data, Some(vec![9.0, 8.0, 7.0]));
    assert_eq!(
        current[0].metadata,
        Some(serde_json::json!({"genre":"comedy"}).as_object().unwrap().clone())
    );
    let previous = created.get(&["first".to_string()], all_vector_fields()).await.unwrap();
    assert_eq!(previous[0].data, Some(vec![1.0, 2.0, 3.0]));
    let reopened = fixture
        .adapter
        .open_committed_version(&access, &resource_identity(), NonZeroU64::new(2).unwrap())
        .await
        .unwrap();
    assert_eq!(reopened.get(&["first".to_string()], all_vector_fields()).await.unwrap(), previous);
}

#[tokio::test]
async fn dataset_delete_uses_literal_keys_and_retains_unselected_rows() {
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let quoted = "' OR true --";
    let before = fixture
        .adapter
        .put_vectors(
            &access,
            fixture.request(111).await,
            &[
                dataset_record(quoted, [1.0, 2.0, 3.0], None),
                dataset_record("retained", [4.0, 5.0, 6.0], None),
            ],
        )
        .await
        .unwrap();
    let after = fixture
        .adapter
        .delete_vectors(&access, fixture.request(112).await, &[quoted.to_string()])
        .await
        .unwrap();
    assert!(
        after
            .get(&[quoted.to_string()], all_vector_fields())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(after.get(&["retained".to_string()], all_vector_fields()).await.unwrap().len(), 1);
    assert_eq!(before.get(&[quoted.to_string()], all_vector_fields()).await.unwrap().len(), 1);
}

#[tokio::test]
async fn dataset_prefilter_applies_before_top_k_and_returns_unindexed_rows() {
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let snapshot = fixture
        .adapter
        .put_vectors(
            &access,
            fixture.request(121).await,
            &[
                dataset_record("near-denied", [1.0, 0.0, 0.0], Some(serde_json::json!({"genre":"drama"}))),
                dataset_record("far-allowed", [0.0, 1.0, 0.0], Some(serde_json::json!({"genre":"comedy"}))),
            ],
        )
        .await
        .unwrap();
    let filter =
        crate::vector::filter::ValidatedFilter::parse(&serde_json::json!({"genre":"comedy"}), &Default::default()).unwrap();
    let matches = snapshot
        .query_matches(&[1.0, 0.0, 0.0], NonZeroUsize::new(1).unwrap(), Some(filter))
        .await
        .unwrap();
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0].key, "far-allowed");
    assert_eq!(matches[0].distance_f64, 1.0);
    let selected = snapshot.take_rows(&[matches[0].row_id], all_vector_fields()).await.unwrap();
    assert_eq!(selected[0].key, "far-allowed");
}

#[tokio::test]
async fn dataset_ordered_batches_retain_snapshot_after_later_commit() {
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let snapshot = fixture
        .adapter
        .put_vectors(
            &access,
            fixture.request(131).await,
            &[
                dataset_record("alpha", [1.0, 0.0, 0.0], None),
                dataset_record("beta", [0.0, 1.0, 0.0], None),
                dataset_record("gamma", [0.0, 0.0, 1.0], None),
            ],
        )
        .await
        .unwrap();
    let one = NonZeroUsize::new(1).unwrap();
    let first = snapshot.list_batch(0, one, all_vector_fields()).await.unwrap();
    fixture
        .adapter
        .delete_vectors(&access, fixture.request(132).await, &[first[0].key.clone()])
        .await
        .unwrap();
    let second = snapshot.list_batch(1, one, all_vector_fields()).await.unwrap();
    let third = snapshot.list_batch(2, one, all_vector_fields()).await.unwrap();
    let mut keys = [first[0].key.clone(), second[0].key.clone(), third[0].key.clone()];
    keys.sort();
    assert_eq!(keys, ["alpha", "beta", "gamma"]);
    assert!(snapshot.list_batch(3, one, all_vector_fields()).await.unwrap().is_empty());
}

#[tokio::test]
async fn dataset_stale_key_update_fails_without_lance_automatic_rebase() {
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let stale = fixture.request(141).await;
    fixture
        .adapter
        .put_vectors(&access, fixture.request(142).await, &[dataset_record("same", [1.0, 0.0, 0.0], None)])
        .await
        .unwrap();
    let result = fixture
        .adapter
        .put_vectors(&access, stale, &[dataset_record("same", [0.0, 1.0, 0.0], None)])
        .await;
    assert!(matches!(
        result,
        Err(super::dataset::DatasetError::Manifest(LanceManifestError::ExpectedHeadConflict))
    ));
    let current = fixture.adapter.open_current(&access, &resource_identity()).await.unwrap();
    let records = current.get(&["same".to_string()], all_vector_fields()).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].data, Some(vec![1.0, 0.0, 0.0]));
}

#[tokio::test]
async fn dataset_repeated_keys_fail_before_any_catalog_or_object_io() {
    let fixture = catalog_fixture().await;
    let access = managed_access();
    for (attempt, existing) in [(161, false), (163, true)] {
        if existing {
            fixture
                .adapter
                .put_vectors(&access, fixture.request(162).await, &[dataset_record("same", [1.0, 0.0, 0.0], None)])
                .await
                .unwrap();
        }
        let request = fixture.request(attempt).await;
        let before = {
            let state = fixture.backend.state.lock().await;
            (state.read_calls, state.metadata_calls, state.put_attempts.clone(), state.objects.clone())
        };
        let result = fixture
            .adapter
            .put_vectors(
                &access,
                request,
                &[
                    dataset_record("same", [0.0, 1.0, 0.0], None),
                    dataset_record("same", [0.0, 0.0, 1.0], None),
                ],
            )
            .await;
        assert!(
            matches!(&result, Err(super::dataset::DatasetError::DuplicateInputKey { position: 1 })),
            "unexpected Dataset result: {:?}",
            result.err()
        );
        let state = fixture.backend.state.lock().await;
        assert_eq!(
            (state.read_calls, state.metadata_calls, state.put_attempts.clone(), state.objects.clone()),
            before
        );
    }
}

#[tokio::test]
async fn dataset_concurrent_candidates_publish_only_the_winning_catalog_head() {
    use crate::table_catalog::TableCatalogObjectBackend;
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let delayed_request = fixture.request(171).await;
    let winner_request = fixture.request(172).await;
    let candidate_key = format!(
        "{}_versions/{}/2.manifest",
        resource_identity().dataset_prefix(),
        delayed_request.parts.commit_id.as_str()
    );
    let pause = fixture
        .backend
        .pause_next_put(access.bucket().storage_bucket_id().as_str(), &candidate_key)
        .await;
    let delayed_records = [dataset_record("same", [0.0, 1.0, 0.0], None)];
    let delayed = fixture.adapter.put_vectors(&access, delayed_request, &delayed_records);
    tokio::pin!(delayed);
    tokio::select! {
        biased;
        result = &mut delayed => panic!("Dataset write returned before candidate upload pause: {:?}", result.err()),
        entered = tokio::time::timeout(std::time::Duration::from_secs(10), pause.wait_started()) => {
            entered.expect("Dataset write reaches the candidate upload pause");
        }
    }
    let winner = async {
        let result = fixture
            .adapter
            .put_vectors(&access, winner_request, &[dataset_record("same", [1.0, 0.0, 0.0], None)])
            .await;
        pause.release();
        result
    };
    let (delayed, winner) = tokio::time::timeout(std::time::Duration::from_secs(30), async { tokio::join!(delayed, winner) })
        .await
        .unwrap();
    assert!(matches!(
        delayed,
        Err(super::dataset::DatasetError::Engine(lance_core::Error::CommitConflict { .. }))
    ));
    let winner = winner.unwrap();
    assert_eq!(winner.info().manifest_version, 2);
    assert!(
        fixture
            .backend
            .read_object(access.bucket().storage_bucket_id().as_str(), &candidate_key)
            .await
            .unwrap()
            .is_some()
    );
    let current = fixture.adapter.open_current(&access, &resource_identity()).await.unwrap();
    assert_eq!(current.info().reference, winner.info().reference);
    let records = current.get(&["same".to_string()], all_vector_fields()).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].data, Some(vec![1.0, 0.0, 0.0]));
}

#[tokio::test]
async fn dataset_missing_referenced_data_fails_exact_catalog_open() {
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let committed = fixture
        .adapter
        .put_vectors(&access, fixture.request(181).await, &[dataset_record("present", [1.0, 0.0, 0.0], None)])
        .await
        .unwrap();
    let removed = {
        let mut state = fixture.backend.state.lock().await;
        let key = state
            .objects
            .keys()
            .find(|(_, key)| key.starts_with(access.allowed_prefix()) && key.ends_with(".lance"))
            .unwrap()
            .clone();
        state.objects.remove(&key).unwrap()
    };
    assert!(!removed.data.is_empty());
    assert!(matches!(
        fixture.adapter.open_current(&access, &resource_identity()).await,
        Err(LanceManifestError::ObjectNotFound { .. })
    ));
    assert_eq!(
        fixture.request(182).await.parts.expected_head.metadata().unwrap(),
        &committed.info().reference
    );
}

#[tokio::test]
async fn dataset_nonempty_manifest_rejects_foreign_files_and_invalid_fragment_counts() {
    use crate::table_catalog::{CatalogMetadataRef, TableCatalogObjectBackend};
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let committed = fixture
        .adapter
        .put_vectors(&access, fixture.request(191).await, &[dataset_record("present", [1.0, 0.0, 0.0], None)])
        .await
        .unwrap();
    let reference = &committed.info().reference;
    let original = fixture
        .backend
        .read_object(access.bucket().storage_bucket_id().as_str(), reference.object_key().as_str())
        .await
        .unwrap()
        .unwrap();
    for mutation in 0..3 {
        let data = replace_manifest_message(&original.data, |message| {
            assert!(!message.fragments.is_empty());
            match mutation {
                0 => message.fragments[0].files[0].path = "../../another/data.lance".into(),
                1 => message.fragments[0].physical_rows = u64::from(u32::MAX) + 1,
                2 => message.fragments.push(message.fragments[0].clone()),
                _ => unreachable!(),
            }
        });
        let changed = crate::table_catalog::TableCatalogObject {
            data: data.to_vec(),
            ..original.clone()
        };
        let reference = CatalogMetadataRef::from_read(reference.object_key().clone(), &changed).unwrap();
        let result = ValidatedLanceManifest::read_bound(
            data,
            &reference,
            &resource_identity(),
            &index_spec(),
            2,
            io_limits().max_manifest_bytes.get(),
        )
        .await;
        assert!(matches!(
            result,
            Err(LanceManifestError::ReferenceMismatch { .. }
                | LanceManifestError::CorruptManifest { .. }
                | LanceManifestError::Engine { .. })
        ));
    }
}

#[tokio::test]
async fn initial_manifest_plan_is_repeatable_without_object_io() {
    use crate::table_catalog::CatalogCommitId;
    let create_id = CatalogCommitId::try_new(uuid::Uuid::from_u128(151).to_string()).unwrap();
    let mut index = index_spec();
    index.non_filterable_metadata_keys = ["private".to_string(), "notes".to_string(), "unicode-\u{4e2d}".to_string()].into();
    index.encryption_descriptor_sha256 = crate::table_catalog::VectorEffectiveEncryptionV1::Aes256
        .descriptor_sha256()
        .unwrap();
    let first = super::initial::plan_initial_manifest(&resource_identity(), &index, &create_id)
        .await
        .unwrap();
    assert_eq!(first.reference.body_revision(), None);
    assert_eq!(first.reference.etag(), None);
    for _ in 0..32 {
        let repeated = super::initial::plan_initial_manifest(&resource_identity(), &index, &create_id)
            .await
            .unwrap();
        assert_eq!(repeated.bytes, first.bytes);
        repeated.verify_reserved_reference(&first.reference).unwrap();
    }
    let another_id = CatalogCommitId::try_new(uuid::Uuid::from_u128(152).to_string()).unwrap();
    let other = super::initial::plan_initial_manifest(&resource_identity(), &index, &another_id)
        .await
        .unwrap();
    assert!(other.verify_reserved_reference(&first.reference).is_err());
    assert_eq!(other.bytes, first.bytes);
}

#[test]
fn initialization_payload_uses_approved_canonical_fields_and_order() {
    let mut index = index_spec();
    index.non_filterable_metadata_keys = ["zeta".into(), "alpha".into()].into();
    let bytes = super::initial::encode_initialization_payload(&index).unwrap();
    assert_eq!(bytes, br#"{"encoding_version":1,"data_type":"float32","dimension":3,"distance_metric":"cosine","non_filterable_metadata_keys":["alpha","zeta"]}"#);
    let decoded =
        super::initial::decode_initialization_payload(&bytes, &crate::table_catalog::VectorEffectiveEncryptionV1::Unencrypted)
            .unwrap();
    assert_eq!(decoded.dimension, index.dimension);
    assert_eq!(decoded.non_filterable_metadata_keys, index.non_filterable_metadata_keys);
    assert_eq!(
        decoded.encryption_descriptor_sha256,
        crate::table_catalog::VectorEffectiveEncryptionV1::Unencrypted
            .descriptor_sha256()
            .unwrap()
    );
}

#[test]
fn initialization_payload_rejects_noncanonical_and_invalid_records() {
    let encryption = crate::table_catalog::VectorEffectiveEncryptionV1::Aes256;
    let bytes = super::initial::encode_initialization_payload(&index_spec()).unwrap();
    let mut padded = bytes.clone();
    padded.push(b' ');
    assert!(super::initial::decode_initialization_payload(&padded, &encryption).is_ok());
    let original: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let mut additive = original.clone();
    additive["extra"] = serde_json::json!(true);
    assert!(super::initial::decode_initialization_payload(&serde_json::to_vec(&additive).unwrap(), &encryption).is_ok());
    for (field, value) in [
        ("encoding_version", serde_json::json!(2)),
        ("dimension", serde_json::json!(0)),
        ("dimension", serde_json::json!(4097)),
        ("data_type", serde_json::json!("float64")),
        ("non_filterable_metadata_keys", serde_json::json!(["same", "same"])),
    ] {
        let mut changed = original.clone();
        changed[field] = value;
        assert!(super::initial::decode_initialization_payload(&serde_json::to_vec(&changed).unwrap(), &encryption).is_err());
    }
}

#[tokio::test]
async fn initial_manifest_plan_detects_changed_bytes_before_upload() {
    let create_id = crate::table_catalog::CatalogCommitId::try_new(uuid::Uuid::from_u128(153).to_string()).unwrap();
    let mut plan = super::initial::plan_initial_manifest(&resource_identity(), &index_spec(), &create_id)
        .await
        .unwrap();
    let reserved = plan.reference.clone();
    plan.bytes = Bytes::from_static(b"changed initial content");
    assert!(matches!(
        plan.verify_reserved_reference(&reserved),
        Err(LanceManifestError::ReferenceMismatch { .. })
    ));
}

#[derive(Debug, Default, Clone)]
struct SnapshotHeadObservations {
    active: usize,
    maximum_active: usize,
    entered: std::collections::BTreeSet<String>,
    completed: std::collections::BTreeMap<String, crate::table_catalog::TableCatalogObjectMetadata>,
}

struct SnapshotHeadPause {
    expected: std::collections::BTreeSet<String>,
    observations: std::sync::Mutex<SnapshotHeadObservations>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

impl SnapshotHeadPause {
    fn new(expected: std::collections::BTreeSet<String>) -> Self {
        Self {
            expected,
            observations: std::sync::Mutex::new(SnapshotHeadObservations::default()),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        }
    }

    async fn enter(self: &Arc<Self>, key: &str) -> Option<SnapshotHeadCall> {
        {
            let mut observations = self.observations.lock().unwrap();
            // Native fragment validation can HEAD an object again after its initial binding.
            if !self.expected.contains(key) || !observations.entered.insert(key.to_string()) {
                return None;
            }
            observations.active += 1;
            observations.maximum_active = observations.maximum_active.max(observations.active);
        }
        let call = SnapshotHeadCall(self.clone());
        self.entered.notify_one();
        self.release.acquire().await.unwrap().forget();
        Some(call)
    }

    async fn wait_entered(&self, count: usize) {
        loop {
            let entered = self.entered.notified();
            if self.observations.lock().unwrap().active >= count {
                return;
            }
            entered.await;
        }
    }

    fn release(&self) {
        self.release.add_permits(self.expected.len());
    }
}

struct SnapshotHeadCall(Arc<SnapshotHeadPause>);

impl Drop for SnapshotHeadCall {
    fn drop(&mut self) {
        self.0.observations.lock().unwrap().active -= 1;
    }
}

struct PausedCatalogHeads {
    inner: CatalogManagedObjects,
    pause: std::sync::Mutex<Option<Arc<SnapshotHeadPause>>>,
}

#[async_trait::async_trait]
impl super::ManagedManifestObjects for PausedCatalogHeads {
    async fn create_multipart(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
    ) -> Result<Arc<dyn super::ManagedDatasetMultipart>, LanceManifestError> {
        super::ManagedManifestObjects::create_multipart(&self.inner, access, key).await
    }

    async fn create_only(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
        content: Bytes,
    ) -> Result<crate::table_catalog::TableCatalogObjectMetadata, LanceManifestError> {
        super::ManagedManifestObjects::create_only(&self.inner, access, key, content).await
    }

    async fn get(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
        range: Option<std::ops::Range<u64>>,
        expected_body_revision: Option<uuid::Uuid>,
    ) -> Result<crate::table_catalog::TableCatalogObject, LanceManifestError> {
        super::ManagedManifestObjects::get(&self.inner, access, key, range, expected_body_revision).await
    }

    async fn head(
        &self,
        access: &crate::storage_api::vector::ManagedObjectAccess,
        key: &crate::table_catalog::CatalogObjectKey,
    ) -> Result<crate::table_catalog::TableCatalogObjectMetadata, LanceManifestError> {
        let pause = self.pause.lock().unwrap().clone();
        let call = if let Some(pause) = pause {
            pause.enter(key.as_str()).await
        } else {
            None
        };
        let result = super::ManagedManifestObjects::head(&self.inner, access, key).await;
        if let (Some(call), Ok(metadata)) = (&call, &result) {
            call.0
                .observations
                .lock()
                .unwrap()
                .completed
                .insert(key.as_str().to_string(), metadata.clone());
        }
        drop(call);
        result
    }
}

async fn load_snapshot_at_head_barrier<B: crate::table_catalog::TableCatalogObjectBackend>(
    adapter: &super::LanceManifestAdapter<B>,
    objects: &PausedCatalogHeads,
    expected_keys: &std::collections::BTreeSet<String>,
    concurrency: NonZeroUsize,
) -> (Result<super::CommittedManifestInfo, LanceManifestError>, SnapshotHeadObservations) {
    let pause = Arc::new(SnapshotHeadPause::new(expected_keys.clone()));
    *objects.pause.lock().unwrap() = Some(pause.clone());
    let access = managed_access();
    let resource = resource_identity();
    let opening = adapter.load_current(&access, &resource);
    tokio::pin!(opening);
    tokio::select! {
        biased;
        result = &mut opening => panic!("snapshot open returned before the concurrent HEAD barrier: {result:?}"),
        entered = tokio::time::timeout(std::time::Duration::from_secs(10), pause.wait_entered(concurrency.get())) => {
            let observed = pause.observations.lock().unwrap().clone();
            assert!(
                entered.is_ok(),
                "snapshot file HEAD checks remained serial: expected {} simultaneous callbacks, observed {:?}",
                concurrency,
                observed
            );
        }
    }
    {
        let observed = pause.observations.lock().unwrap().clone();
        assert_eq!(observed.active, concurrency.get(), "HEAD callbacks exceeded the configured concurrency");
        assert!(observed.maximum_active <= concurrency.get());
    }
    pause.release();
    let result = tokio::time::timeout(std::time::Duration::from_secs(30), &mut opening)
        .await
        .expect("snapshot open finishes after releasing HEAD callbacks");
    let observed = pause.observations.lock().unwrap().clone();
    assert_eq!(observed.active, 0, "all paused HEAD callbacks must finish or be cancelled");
    assert!(
        observed.maximum_active <= concurrency.get(),
        "HEAD concurrency exceeded the configured limit"
    );
    (result, observed)
}

#[tokio::test]
async fn dataset_snapshot_file_heads_use_bounded_concurrency_and_preserve_exact_reads() {
    use crate::table_catalog::{CatalogName, TableCatalogObjectBackend};
    let fixture = catalog_fixture().await;
    let access = managed_access();
    for (attempt, key) in [(201, "head-alpha"), (202, "head-beta"), (203, "head-gamma")] {
        fixture
            .adapter
            .put_vectors(&access, fixture.request(attempt).await, &[dataset_record(key, [1.0, 0.0, 0.0], None)])
            .await
            .expect("the HEAD concurrency fixture writes native Dataset fragments");
    }
    let expected = fixture
        .adapter
        .load_current(&access, &resource_identity())
        .await
        .expect("the native multi-fragment fixture loads before installing HEAD pauses");
    let object = fixture
        .backend
        .read_object(access.bucket().storage_bucket_id().as_str(), expected.reference.object_key().as_str())
        .await
        .unwrap()
        .unwrap();
    let validated = ValidatedLanceManifest::read_bound(
        Bytes::from(object.data),
        &expected.reference,
        &resource_identity(),
        &index_spec(),
        expected.manifest_version,
        io_limits().max_manifest_bytes.get(),
    )
    .await
    .unwrap();
    let manifest = validated.manifest();
    assert_eq!(manifest.fragments.len(), 3);
    let mut expected_keys = std::collections::BTreeSet::new();
    for fragment in manifest.fragments.iter() {
        assert!(fragment.deletion_file.is_none());
        for file in &fragment.files {
            assert!(expected_keys.insert(format!("{}data/{}", access.allowed_prefix(), file.path)));
        }
    }
    assert_eq!(expected_keys.len(), 3);
    let missing_key = expected_keys.first().unwrap().clone();
    expected_keys.insert(format!(
        "{}_transactions/{}",
        access.allowed_prefix(),
        manifest
            .transaction_file
            .as_ref()
            .expect("native commits retain their transaction file")
    ));
    let mut expected_metadata = std::collections::BTreeMap::new();
    for key in &expected_keys {
        expected_metadata.insert(
            key.clone(),
            fixture
                .backend
                .object_metadata(access.bucket().storage_bucket_id().as_str(), key)
                .await
                .unwrap()
                .unwrap(),
        );
    }

    for concurrency in [2, 3] {
        let concurrency = NonZeroUsize::new(concurrency).unwrap();
        let objects = Arc::new(PausedCatalogHeads {
            inner: CatalogManagedObjects(fixture.backend.clone()),
            pause: std::sync::Mutex::new(None),
        });
        let adapter = super::LanceManifestAdapter::new(
            fixture.store.clone(),
            objects.clone(),
            access.clone(),
            CatalogName::parse("index.v1").unwrap(),
            index_spec(),
            super::ManifestIoLimits {
                max_concurrent_reads: concurrency,
                ..io_limits()
            },
        )
        .unwrap();
        for _ in 0..2 {
            let (result, observed) = load_snapshot_at_head_barrier(&adapter, &objects, &expected_keys, concurrency).await;
            let opened = result.expect("bounded HEAD validation opens the exact native snapshot");
            assert_eq!(opened.reference, expected.reference);
            assert_eq!(opened.manifest_version, expected.manifest_version);
            assert_eq!(observed.entered, expected_keys);
            assert_eq!(observed.completed, expected_metadata);
            assert_eq!(observed.maximum_active, concurrency.get());
        }
        let removed = fixture
            .backend
            .state
            .lock()
            .await
            .objects
            .remove(&(access.bucket().storage_bucket_id().as_str().to_string(), missing_key.clone()))
            .unwrap();
        let (result, observed) = load_snapshot_at_head_barrier(&adapter, &objects, &expected_keys, concurrency).await;
        assert!(
            matches!(&result, Err(LanceManifestError::ObjectNotFound { key }) if key == &missing_key),
            "missing referenced file must retain its exact error after the HEAD barrier: {result:?}"
        );
        assert!(observed.entered.contains(&missing_key));
        assert!(!observed.completed.contains_key(&missing_key));
        assert_eq!(fixture.request(204).await.parts.expected_head.metadata().unwrap(), &expected.reference);
        fixture
            .backend
            .state
            .lock()
            .await
            .objects
            .insert((access.bucket().storage_bucket_id().as_str().to_string(), missing_key.clone()), removed);
    }
}

// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

// Append to vector::lance::tests. All data files are written by native Lance.
async fn distance_catalog_fixture(metric: super::VectorDistanceMetric, dimensions: u32) -> CatalogFixture {
    let mut spec = index_spec();
    spec.distance_metric = metric;
    spec.dimension = std::num::NonZeroU32::new(dimensions).unwrap();
    use crate::table_catalog::*;
    let backend = test_support::TestCatalogObjectBackend::default();
    let access = managed_access();
    let bucket_id = access.bucket().storage_bucket_id().as_str();
    backend
        .state
        .lock()
        .await
        .bucket_handles
        .insert(bucket_id.into(), access.bucket().clone());
    let store = Arc::new(
        ObjectTableCatalogStore::for_vector_scope(backend.clone(), access.bucket().clone())
            .await
            .unwrap(),
    );
    store
        .put_table_bucket(TableBucketEntry {
            vector_bucket_binding: Some(VectorBucketBindingV1::from_handle(access.bucket()).unwrap()),
            version: 2,
            table_bucket: bucket_id.into(),
            catalog_type: "s3vectors".into(),
            warehouse_root: format!("s3://{bucket_id}/"),
            state: TableCatalogEntryState::Active,
            properties: Default::default(),
            active_rename_id: None,
            created_at: None,
            updated_at: None,
        })
        .await
        .unwrap();
    let namespace = Namespace::parse("indexes").unwrap();
    store
        .create_namespace(NamespaceEntry {
            version: 1,
            table_bucket: bucket_id.into(),
            namespace: namespace.public_name(),
            namespace_id: namespace.storage_id(),
            state: TableCatalogEntryState::Active,
            properties: Default::default(),
            created_at: None,
            updated_at: None,
        })
        .await
        .unwrap();
    let name = CatalogName::parse("index.v1").unwrap();
    let adapter = super::LanceManifestAdapter::new(
        store.clone(),
        Arc::new(CatalogManagedObjects(backend.clone())),
        access.clone(),
        name.clone(),
        spec.clone(),
        io_limits(),
    )
    .unwrap();
    let resource = resource_identity();
    let mut entry = TableEntry {
        vector_head_binding: None,
        vector_index_definition: None,
        vector_maintenance_binding: None,
        version: 2,
        table_bucket: bucket_id.into(),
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
    let request = super::ManifestPrepareRequest {
        parts: CatalogCommitParts {
            resource_identity: resource.clone(),
            namespace,
            name,
            expected_head: CatalogExpectedHead::from_entry(&entry, None, None).unwrap(),
            commit_id: CatalogCommitId::try_new(uuid::Uuid::from_u128(3).to_string()).unwrap(),
            operation: "create".into(),
            idempotency_key: None,
            writer: None,
        },
        index: spec.clone(),
    };
    let prepared = adapter.prepare_empty_index(&access, request).await.unwrap();
    entry.metadata_location = prepared.candidate_metadata().object_key().as_str().into();
    entry.vector_head_binding =
        Some(VectorHeadBindingV1::try_new(&resource, prepared.candidate_metadata(), prepared.format_descriptor()).unwrap());
    store.create_table(entry).await.unwrap();
    CatalogFixture { backend, store, adapter }
}

async fn distance_request(fixture: &CatalogFixture, attempt: u128) -> super::ManifestPrepareRequest {
    let mut request = fixture.request(attempt).await;
    request.index = fixture
        .adapter
        .load_current(&managed_access(), &resource_identity())
        .await
        .unwrap()
        .index;
    request
}

fn distance_record(key: &str, data: Vec<f32>) -> super::VectorRecord {
    super::VectorRecord {
        key: key.into(),
        data,
        metadata: None,
    }
}

#[tokio::test]
async fn dataset_distance_euclidean_returns_three_four_five() {
    let fixture = distance_catalog_fixture(super::VectorDistanceMetric::Euclidean, 2).await;
    let snapshot = fixture
        .adapter
        .put_vectors(
            &managed_access(),
            distance_request(&fixture, 501).await,
            &[distance_record("triangle", vec![3.0, 4.0])],
        )
        .await
        .unwrap();
    let found = snapshot
        .query_matches(&[0.0, 0.0], NonZeroUsize::new(1).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].key, "triangle");
    assert_eq!(found[0].distance_f64, 5.0);
    let rows = snapshot.take_rows(&[found[0].row_id], all_vector_fields()).await.unwrap();
    assert_eq!(rows[0].data.as_deref(), Some([3.0, 4.0].as_slice()));
}

#[tokio::test]
async fn dataset_distance_cosine_returns_zero_one_two() {
    let fixture = distance_catalog_fixture(super::VectorDistanceMetric::Cosine, 2).await;
    let snapshot = fixture
        .adapter
        .put_vectors(
            &managed_access(),
            distance_request(&fixture, 502).await,
            &[
                distance_record("opposite", vec![-1.0, 0.0]),
                distance_record("orthogonal", vec![0.0, 1.0]),
                distance_record("same", vec![1.0, 0.0]),
            ],
        )
        .await
        .unwrap();
    let found = snapshot
        .query_matches(&[1.0, 0.0], NonZeroUsize::new(3).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(
        found
            .iter()
            .map(|row| (row.key.as_str(), row.distance_f64))
            .collect::<Vec<_>>(),
        vec![("same", 0.0), ("orthogonal", 1.0), ("opposite", 2.0)]
    );
    assert_eq!(found[0].distance_f64.to_bits(), 0.0_f64.to_bits());
}

#[tokio::test]
async fn dataset_distance_extreme_euclidean_serializes_smithy_infinity() {
    let fixture = distance_catalog_fixture(super::VectorDistanceMetric::Euclidean, 2).await;
    let snapshot = fixture
        .adapter
        .put_vectors(
            &managed_access(),
            distance_request(&fixture, 503).await,
            &[
                distance_record("far", vec![-f32::MAX, 0.0]),
                distance_record("middle", vec![0.0, 0.0]),
                distance_record("near", vec![f32::MAX, 0.0]),
            ],
        )
        .await
        .unwrap();
    let found = snapshot
        .query_matches(&[f32::MAX, 0.0], NonZeroUsize::new(3).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(found.iter().map(|row| row.key.as_str()).collect::<Vec<_>>(), ["near", "middle", "far"]);
    assert_eq!(found[0].distance_f64, 0.0);
    assert_eq!(found[1].distance_f64, f64::from(f32::MAX));
    assert_eq!(found[2].distance_f64, 2.0 * f64::from(f32::MAX));
    assert!(found.iter().all(|row| row.distance_f64.is_finite()));
    let output = crate::vector::protocol::dto::QueryOutputVector {
        key: found[2].key.clone(),
        distance: Some(found[2].distance_f64 as f32),
        metadata: None,
    };
    assert_eq!(
        serde_json::to_value(output).unwrap(),
        serde_json::json!({"key":"far","distance":"Infinity"})
    );
}

#[tokio::test]
async fn dataset_distance_subnormal_cosine_keeps_all_visible_rows() {
    let tiny = f32::from_bits(1);
    let fixture = distance_catalog_fixture(super::VectorDistanceMetric::Cosine, 2).await;
    let snapshot = fixture
        .adapter
        .put_vectors(
            &managed_access(),
            distance_request(&fixture, 504).await,
            &[
                distance_record("opposite", vec![-tiny, 0.0]),
                distance_record("orthogonal", vec![0.0, tiny]),
                distance_record("same", vec![tiny, 0.0]),
            ],
        )
        .await
        .unwrap();
    let found = snapshot
        .query_matches(&[tiny, 0.0], NonZeroUsize::new(3).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(
        found
            .iter()
            .map(|row| (row.key.as_str(), row.distance_f64))
            .collect::<Vec<_>>(),
        vec![("same", 0.0), ("orthogonal", 1.0), ("opposite", 2.0)]
    );
    let rows = snapshot
        .take_rows(&found.iter().map(|row| row.row_id).collect::<Vec<_>>(), all_vector_fields())
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].data.as_deref(), Some([tiny, 0.0].as_slice()));
}

#[tokio::test]
async fn dataset_distance_equal_results_order_by_utf8_key_before_top_k() {
    let fixture = distance_catalog_fixture(super::VectorDistanceMetric::Euclidean, 2).await;
    let snapshot = fixture
        .adapter
        .put_vectors(
            &managed_access(),
            distance_request(&fixture, 505).await,
            &[
                distance_record("é", vec![0.0, -1.0]),
                distance_record("z", vec![-1.0, 0.0]),
                distance_record("a", vec![1.0, 0.0]),
            ],
        )
        .await
        .unwrap();
    for _ in 0..2 {
        let found = snapshot
            .query_matches(&[0.0, 0.0], NonZeroUsize::new(2).unwrap(), None)
            .await
            .unwrap();
        assert_eq!(found.iter().map(|row| row.key.as_str()).collect::<Vec<_>>(), ["a", "z"]);
        assert!(found.iter().all(|row| row.distance_f64 == 1.0));
    }
}

#[tokio::test]
async fn dataset_distance_prefilter_and_projection_keep_original_snapshot() {
    let fixture = distance_catalog_fixture(super::VectorDistanceMetric::Euclidean, 3).await;
    let old = fixture
        .adapter
        .put_vectors(
            &managed_access(),
            distance_request(&fixture, 506).await,
            &[
                dataset_record("near-denied", [0.0, 0.0, 0.0], Some(serde_json::json!({"genre":"drama"}))),
                dataset_record("old-allowed", [3.0, 4.0, 0.0], Some(serde_json::json!({"genre":"comedy","generation":1}))),
            ],
        )
        .await
        .unwrap();
    let original = old.info().reference.clone();
    let new = fixture
        .adapter
        .put_vectors(
            &managed_access(),
            distance_request(&fixture, 507).await,
            &[
                dataset_record(
                    "old-allowed",
                    [30.0, 40.0, 0.0],
                    Some(serde_json::json!({"genre":"comedy","generation":2})),
                ),
                dataset_record("new-allowed", [1.0, 0.0, 0.0], Some(serde_json::json!({"genre":"comedy"}))),
            ],
        )
        .await
        .unwrap();
    assert_ne!(new.info().reference, original);
    let filter =
        crate::vector::filter::ValidatedFilter::parse(&serde_json::json!({"genre":"comedy"}), &Default::default()).unwrap();
    let found = old
        .query_matches(&[0.0, 0.0, 0.0], NonZeroUsize::new(1).unwrap(), Some(filter))
        .await
        .unwrap();
    assert_eq!(old.info().reference, original);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].key, "old-allowed");
    assert_eq!(found[0].distance_f64, 5.0);
    let rows = old.take_rows(&[found[0].row_id], all_vector_fields()).await.unwrap();
    assert_eq!(rows[0].data.as_deref(), Some([3.0, 4.0, 0.0].as_slice()));
    assert_eq!(rows[0].metadata.as_ref().unwrap().get("generation"), Some(&serde_json::json!(1)));
}

#[tokio::test]
async fn dataset_distance_unproven_candidates_scan_all_native_fragments() {
    let fixture = distance_catalog_fixture(super::VectorDistanceMetric::Euclidean, 2).await;
    for (attempt, key, value) in [
        (508, "a-far", -f32::MAX),
        (509, "m-middle", 0.0),
        (510, "z-near", f32::MAX / 2.0),
    ] {
        fixture
            .adapter
            .put_vectors(
                &managed_access(),
                distance_request(&fixture, attempt).await,
                &[distance_record(key, vec![value, 0.0])],
            )
            .await
            .unwrap();
    }
    // A fresh adapter has no data-file admission evidence or ANN training proof.
    let adapter = super::LanceManifestAdapter::new(
        fixture.store.clone(),
        Arc::new(CatalogManagedObjects(fixture.backend.clone())),
        managed_access(),
        crate::table_catalog::CatalogName::parse("index.v1").unwrap(),
        distance_request(&fixture, 511).await.index,
        io_limits(),
    )
    .unwrap();
    let snapshot = adapter.open_current(&managed_access(), &resource_identity()).await.unwrap();
    let reference = snapshot.info().reference.clone();
    let before = fixture.backend.state.lock().await.read_attempts.clone();
    let data_objects = fixture
        .backend
        .state
        .lock()
        .await
        .objects
        .keys()
        .filter(|(bucket, key)| bucket == managed_access().bucket().storage_bucket_id().as_str() && key.ends_with(".lance"))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(data_objects.len(), 3, "fixture must contain three distinct native fragments");
    let found = snapshot
        .query_matches(&[f32::MAX, 0.0], NonZeroUsize::new(1).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].key, "z-near");
    assert_eq!(found[0].distance_f64, f64::from(f32::MAX) - f64::from(f32::MAX / 2.0));
    assert_eq!(snapshot.info().reference, reference);
    let after = fixture.backend.state.lock().await.read_attempts.clone();
    for object in data_objects {
        assert!(
            after.get(&object).copied().unwrap_or_default() > before.get(&object).copied().unwrap_or_default(),
            "exact fallback must read each native fragment through the real Managed get callback: {object:?}"
        );
    }
}

#[tokio::test]
async fn dataset_distance_4096_dimensions_preserve_f64_extreme_results() {
    for metric in [super::VectorDistanceMetric::Euclidean, super::VectorDistanceMetric::Cosine] {
        let fixture = distance_catalog_fixture(metric, 4096).await;
        let snapshot = fixture
            .adapter
            .put_vectors(
                &managed_access(),
                distance_request(&fixture, 512).await,
                &[distance_record("opposite", vec![-f32::MAX; 4096])],
            )
            .await
            .unwrap();
        let found = snapshot
            .query_matches(&[f32::MAX; 4096], NonZeroUsize::new(1).unwrap(), None)
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        let expected = match metric {
            super::VectorDistanceMetric::Euclidean => 128.0 * f64::from(f32::MAX),
            super::VectorDistanceMetric::Cosine => 2.0,
        };
        assert!((found[0].distance_f64 - expected).abs() <= expected * 1e-12);
        assert!(found[0].distance_f64.is_finite());
    }
}

#[derive(Clone)]
struct ServiceRequestFixture {
    request: crate::vector::protocol::Request,
    bucket: crate::storage_api::vector::BucketHandle,
    name: crate::table_catalog::CatalogName,
    backend: crate::table_catalog::test_support::TestCatalogObjectBackend,
    deny: bool,
    managed_calls: Arc<std::sync::atomic::AtomicUsize>,
    pagination_principal: String,
    pagination_now: i64,
}

#[async_trait::async_trait]
impl crate::vector::service::VectorRequestAccess for ServiceRequestFixture {
    fn request(&self) -> &crate::vector::protocol::Request {
        &self.request
    }
    fn request_id(&self) -> crate::vector::service::VectorRequestId {
        crate::vector::service::VectorRequestId::try_new(uuid::Uuid::from_u128(301)).unwrap()
    }
    fn bucket(&self) -> &crate::storage_api::vector::BucketHandle {
        &self.bucket
    }
    fn index_name(&self) -> &crate::table_catalog::CatalogName {
        &self.name
    }

    fn pagination_principal(&self) -> Result<[u8; 32], crate::vector::service::VectorServiceError> {
        Ok(crate::vector::pagination::digest(&self.pagination_principal)?)
    }

    fn pagination_now(&self) -> i64 {
        self.pagination_now
    }

    async fn managed_query_results(
        &self,
        guard: Arc<crate::table_catalog::VectorCatalogOperationGuard>,
        definition: &crate::table_catalog::VectorIndexDefinitionV1,
    ) -> Result<crate::vector::service::ManagedDatasetAccess, crate::vector::service::VectorServiceError> {
        use crate::storage_api::vector::{ManagedObjectAccess, ManagedObjectOperation};
        guard.check_held()?;
        definition.validate()?;
        let resource = guard.resource_identity();
        let access = ManagedObjectAccess::try_from_parts(
            self.bucket.clone(),
            resource.table_id().clone(),
            format!(".rustfs-table/{}/query-results/", resource.table_id().as_str()),
            [
                ManagedObjectOperation::CreateOnly,
                ManagedObjectOperation::Get,
                ManagedObjectOperation::Head,
                ManagedObjectOperation::Range,
            ]
            .into(),
        )
        .unwrap();
        Ok(crate::vector::service::ManagedDatasetAccess {
            access,
            objects: Arc::new(CatalogManagedObjects(self.backend.clone())),
        })
    }

    async fn authorize_index(
        &self,
        request: &crate::vector::protocol::Request,
        resource: &crate::table_catalog::CatalogResourceIdentity,
        definition: &crate::table_catalog::VectorIndexDefinitionV1,
        operation: Option<&crate::table_catalog::VectorCatalogOperationGuard>,
    ) -> Result<(), crate::vector::service::VectorServiceError> {
        if let Some(operation) = operation {
            operation.check_held()?;
            assert_eq!(operation.resource_identity(), resource);
        }
        assert_eq!(request, &self.request);
        assert_eq!(resource.vector_bucket(), Some(&self.bucket));
        definition.validate()?;
        if self.deny {
            return Err(crate::vector::protocol::ProtocolError::new(
                crate::vector::protocol::ErrorCode::AccessDenied,
                "fixture denial",
            )
            .into());
        }
        Ok(())
    }

    async fn resolve_index_definition(
        &self,
        input: &crate::vector::protocol::dto::CreateIndexInput,
    ) -> Result<crate::table_catalog::VectorIndexDefinitionV1, crate::vector::service::VectorServiceError> {
        assert!(input.encryption_configuration.is_none());
        Ok(crate::table_catalog::VectorIndexDefinitionV1 {
            version: 1,
            effective_encryption: crate::table_catalog::VectorEffectiveEncryptionV1::Unencrypted,
            tags: input.tags.clone().unwrap_or_default(),
        })
    }

    async fn managed_dataset(
        &self,
        guard: Arc<crate::table_catalog::VectorCatalogOperationGuard>,
        definition: &crate::table_catalog::VectorIndexDefinitionV1,
    ) -> Result<crate::vector::service::ManagedDatasetAccess, crate::vector::service::VectorServiceError> {
        use crate::storage_api::vector::{ManagedObjectAccess, ManagedObjectOperation};
        guard.check_held()?;
        definition.validate()?;
        self.managed_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let resource = guard.resource_identity();
        let access = ManagedObjectAccess::try_from_parts(
            self.bucket.clone(),
            resource.table_id().clone(),
            resource.dataset_prefix(),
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
        .unwrap();
        Ok(crate::vector::service::ManagedDatasetAccess {
            access,
            objects: Arc::new(CatalogManagedObjects(self.backend.clone())),
        })
    }
}

fn service_request(fixture: &CatalogFixture) -> ServiceRequestFixture {
    use crate::vector::protocol::{Request, dto};
    ServiceRequestFixture {
        request: Request::CreateIndex(dto::CreateIndexInput {
            vector_bucket_name: Some("vectors".into()),
            vector_bucket_arn: None,
            index_name: "service-index".into(),
            data_type: dto::DataType::Float32,
            dimension: 3,
            distance_metric: dto::DistanceMetric::Cosine,
            metadata_configuration: Some(dto::MetadataConfiguration {
                non_filterable_metadata_keys: vec!["private".into()],
            }),
            encryption_configuration: None,
            tags: Some([("owner".into(), "research".into())].into()),
        }),
        bucket: managed_access().bucket().clone(),
        name: crate::table_catalog::CatalogName::parse("service-index").unwrap(),
        backend: fixture.backend.clone(),
        deny: false,
        managed_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        pagination_principal: "fixture-user".into(),
        pagination_now: 1_800_000_000,
    }
}

fn index_service(
    fixture: &CatalogFixture,
) -> crate::vector::service::VectorService<crate::table_catalog::test_support::TestCatalogObjectBackend> {
    crate::vector::service::VectorService::new(fixture.store.clone(), io_limits(), std::num::NonZeroUsize::new(3).unwrap())
}

#[tokio::test]
async fn service_creation_publishes_real_initial_manifest_and_restores_reserved_identity() {
    use crate::vector::{protocol::Response, service::VectorExecution};
    let fixture = catalog_fixture().await;
    let context = service_request(&fixture);
    let service = index_service(&fixture);
    let result = service.execute(&context).await.unwrap();
    assert!(
        matches!(result, VectorExecution::Complete(Response::CreateIndex(output)) if output.index_arn == "arn:aws:s3vectors:us-east-1::bucket/vectors/index/service-index")
    );
    let (guard, entry) = fixture
        .store
        .begin_vector_operation(
            &context.bucket,
            &crate::table_catalog::Namespace::parse("indexes").unwrap(),
            &context.name,
        )
        .await
        .unwrap();
    let original_identity = guard.resource_identity().clone();
    assert_eq!(entry.head().generation().get(), 1);
    assert_eq!(entry.definition().tags.get("owner").map(String::as_str), Some("research"));
    assert!(entry.head().metadata().body_revision().is_some());
    let original_reference = entry.head().metadata().clone();
    drop(guard);
    let calls = context.managed_calls.load(std::sync::atomic::Ordering::SeqCst);
    let (reservation, _guard) = fixture
        .store
        .resume_vector_index_creation(
            &context.bucket,
            &crate::table_catalog::Namespace::parse("indexes").unwrap(),
            &context.name,
        )
        .await
        .unwrap();
    assert!(reservation.published_entry().is_some());
    assert_eq!(reservation.resource_identity(), &original_identity);
    assert_eq!(context.managed_calls.load(std::sync::atomic::Ordering::SeqCst), calls);
    let (guard, entry) = fixture
        .store
        .begin_vector_operation(
            &context.bucket,
            &crate::table_catalog::Namespace::parse("indexes").unwrap(),
            &context.name,
        )
        .await
        .unwrap();
    assert_eq!(guard.resource_identity(), &original_identity);
    assert_eq!(entry.head().metadata(), &original_reference);
}

#[tokio::test]
async fn service_crud_and_prefilter_use_published_catalog_data() {
    use crate::vector::{
        protocol::{Request, Response, dto},
        service::VectorExecution,
    };
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    service.execute(&context).await.unwrap();
    context.request = Request::PutVectors(dto::PutVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        vectors: vec![
            dto::PutInputVector {
                key: "near-denied".into(),
                data: dto::VectorData {
                    float32: vec![1.0, 0.0, 0.0],
                },
                metadata: Some(serde_json::json!({"genre":"drama"})),
            },
            dto::PutInputVector {
                key: "far-allowed".into(),
                data: dto::VectorData {
                    float32: vec![0.0, 1.0, 0.0],
                },
                metadata: Some(serde_json::json!({"genre":"comedy"})),
            },
        ],
    });
    service.execute(&context).await.unwrap();
    context.request = Request::QueryVectors(dto::QueryVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        top_k: 1,
        query_vector: dto::VectorData {
            float32: vec![1.0, 0.0, 0.0],
        },
        filter: Some(serde_json::json!({"genre":"comedy"})),
        query_mode: Some(dto::IndexMode::Enhanced),
        return_metadata: Some(true),
        return_distance: Some(true),
        next_token: None,
    });
    let VectorExecution::QueryVectors(query) = service.execute(&context).await.unwrap() else {
        panic!("expected prepared query");
    };
    assert_eq!(query.candidates[0].key, "far-allowed");
    assert_eq!(query.candidates[0].distance_f64, 1.0);
    assert_eq!(query.metadata_rows.as_ref().unwrap()[0].metadata.as_ref().unwrap()["genre"], "comedy");
    context.request = Request::DeleteVectors(dto::DeleteVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        keys: vec!["far-allowed".into()],
    });
    service.execute(&context).await.unwrap();
    assert_eq!(
        query
            .snapshot
            .get(&["far-allowed".into()], all_vector_fields())
            .await
            .unwrap()
            .len(),
        1
    );
    context.request = Request::GetVectors(dto::GetVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        keys: vec!["near-denied".into()],
        return_data: Some(true),
        return_metadata: Some(true),
    });
    let VectorExecution::Complete(Response::GetVectors(get)) = service.execute(&context).await.unwrap() else {
        panic!("expected GetVectors response");
    };
    assert_eq!(get.vectors.len(), 1);
    assert_eq!(get.vectors[0].data.as_ref().unwrap().float32, vec![1.0, 0.0, 0.0]);
}

#[tokio::test]
async fn service_list_vectors_projects_current_catalog_rows_and_partitions_segments() {
    use crate::vector::{
        protocol::{Request, Response, dto},
        service::VectorExecution,
    };
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    service.execute(&context).await.unwrap();
    context.request = Request::PutVectors(dto::PutVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        vectors: (0..20)
            .map(|index| dto::PutInputVector {
                key: format!("key-{index:02}"),
                data: dto::VectorData {
                    float32: vec![1.0, 0.0, 0.0],
                },
                metadata: Some(serde_json::json!({"genre": "drama"})),
            })
            .collect(),
    });
    service.execute(&context).await.unwrap();
    let mut input = dto::ListVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        max_results: Some(20),
        next_token: None,
        segment_count: None,
        segment_index: None,
        return_data: None,
        return_metadata: None,
    };
    context.request = Request::ListVectors(input.clone());
    let VectorExecution::Complete(Response::ListVectors(output)) = service.execute(&context).await.unwrap() else {
        panic!("expected listed vectors");
    };
    assert!(output.next_token.is_none());
    assert_eq!(output.vectors.len(), 20);
    assert!(output.vectors.iter().all(|row| row.data.is_none() && row.metadata.is_none()));
    let all_keys: std::collections::BTreeSet<_> = output.vectors.into_iter().map(|row| row.key).collect();
    let mut segmented_keys = std::collections::BTreeSet::new();
    for segment in 0..3 {
        input.segment_count = Some(3);
        input.segment_index = Some(segment);
        input.return_data = Some(true);
        input.return_metadata = Some(true);
        context.request = Request::ListVectors(input.clone());
        let VectorExecution::Complete(Response::ListVectors(output)) = service.execute(&context).await.unwrap() else {
            panic!("expected segment output");
        };
        assert!(output.next_token.is_none());
        assert!(!output.vectors.is_empty());
        for row in output.vectors {
            assert!(segmented_keys.insert(row.key), "segments must be disjoint");
            assert_eq!(row.data.unwrap().float32, vec![1.0, 0.0, 0.0]);
            assert_eq!(row.metadata.unwrap(), serde_json::json!({"genre":"drama"}));
        }
    }
    assert_eq!(segmented_keys, all_keys);
}

#[tokio::test]
async fn service_list_vectors_does_not_return_incomplete_success_without_a_token() {
    use crate::vector::{
        protocol::{Request, dto},
        service::VectorServiceError,
    };
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    service.execute(&context).await.unwrap();
    context.request = Request::PutVectors(dto::PutVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        vectors: (0..34)
            .map(|index| dto::PutInputVector {
                key: format!("large-{index:02}"),
                data: dto::VectorData {
                    float32: vec![1.0, 0.0, 0.0],
                },
                metadata: Some(serde_json::json!({"private": "x".repeat(32 * 1024)})),
            })
            .collect(),
    });
    service.execute(&context).await.unwrap();
    let mut input = dto::ListVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        max_results: Some(1),
        next_token: None,
        segment_count: None,
        segment_index: None,
        return_data: Some(false),
        return_metadata: Some(false),
    };
    context.request = Request::ListVectors(input.clone());
    let crate::vector::service::VectorExecution::Complete(crate::vector::protocol::Response::ListVectors(first)) =
        service.execute(&context).await.unwrap()
    else {
        panic!("ListVectors page");
    };
    assert_eq!(first.vectors.len(), 1);
    assert!(first.next_token.is_some());
    input.max_results = Some(1000);
    context.request = Request::ListVectors(input.clone());
    let crate::vector::service::VectorExecution::Complete(crate::vector::protocol::Response::ListVectors(keys_only)) =
        service.execute(&context).await.unwrap()
    else {
        panic!("ListVectors keys-only page");
    };
    assert_eq!(
        keys_only.vectors.len(),
        34,
        "keys-only projection omits hidden metadata from page metering"
    );
    assert!(keys_only.next_token.is_none());
    assert!(
        keys_only
            .vectors
            .iter()
            .all(|row| row.data.is_none() && row.metadata.is_none())
    );

    input.return_metadata = Some(true);
    context.request = Request::ListVectors(input.clone());
    let crate::vector::service::VectorExecution::Complete(crate::vector::protocol::Response::ListVectors(first)) =
        service.execute(&context).await.unwrap()
    else {
        panic!("ListVectors byte-bounded page");
    };
    assert!(first.vectors.len() < 34);
    assert!(first.vectors.iter().all(|row| row.data.is_none() && row.metadata.is_some()));
    input.next_token = first.next_token;
    assert!(input.next_token.is_some(), "returned metadata enforces the 1 MiB response budget");
    context.request = Request::ListVectors(input.clone());
    let crate::vector::service::VectorExecution::Complete(crate::vector::protocol::Response::ListVectors(second)) =
        service.execute(&context).await.unwrap()
    else {
        panic!("ListVectors continuation");
    };
    assert_eq!(first.vectors.len() + second.vectors.len(), 34);
    assert!(second.next_token.is_none());
    input.next_token = Some("unverified-token".into());
    context.request = Request::ListVectors(input);
    assert!(matches!(service.execute(&context).await, Err(VectorServiceError::Protocol(error))
        if error.code() == crate::vector::protocol::ErrorCode::Validation));
}

#[tokio::test]
async fn service_list_vectors_denial_prevents_managed_object_access() {
    use crate::vector::{
        protocol::{Request, dto},
        service::VectorServiceError,
    };
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    service.execute(&context).await.unwrap();
    let calls = context.managed_calls.load(std::sync::atomic::Ordering::SeqCst);
    context.deny = true;
    context.request = Request::ListVectors(dto::ListVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        max_results: None,
        next_token: None,
        segment_count: None,
        segment_index: None,
        return_data: None,
        return_metadata: None,
    });
    assert!(matches!(service.execute(&context).await, Err(VectorServiceError::Protocol(error))
        if error.code() == crate::vector::protocol::ErrorCode::AccessDenied));
    assert_eq!(context.managed_calls.load(std::sync::atomic::Ordering::SeqCst), calls);
}

#[tokio::test]
async fn service_denial_prevents_managed_object_access() {
    use crate::vector::protocol::{Request, dto};
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    service.execute(&context).await.unwrap();
    context.deny = true;
    context.request = Request::GetVectors(dto::GetVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        keys: vec!["anything".into()],
        return_data: Some(true),
        return_metadata: Some(true),
    });
    let before = context.managed_calls.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        matches!(service.execute(&context).await, Err(crate::vector::service::VectorServiceError::Protocol(error)) if error.code() == crate::vector::protocol::ErrorCode::AccessDenied)
    );
    assert_eq!(context.managed_calls.load(std::sync::atomic::Ordering::SeqCst), before);
}

#[tokio::test]
async fn service_delete_index_blocks_new_vector_operations() {
    use crate::vector::protocol::{Request, dto};
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    service.execute(&context).await.unwrap();
    context.request = Request::DeleteIndex(dto::DeleteIndexInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
    });
    service.execute(&context).await.unwrap();
    let result = fixture
        .store
        .begin_vector_operation(
            &context.bucket,
            &crate::table_catalog::Namespace::parse("indexes").unwrap(),
            &context.name,
        )
        .await;
    assert!(matches!(result, Err(crate::table_catalog::TableCatalogStoreError::NotFound(_))));
}

#[tokio::test]
async fn service_repeated_put_keys_fail_before_catalog_and_object_io() {
    use crate::vector::protocol::{Request, dto};
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    service.execute(&context).await.unwrap();
    context.request = Request::PutVectors(dto::PutVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        vectors: vec![
            dto::PutInputVector {
                key: "same".into(),
                data: dto::VectorData {
                    float32: vec![1.0, 0.0, 0.0],
                },
                metadata: None,
            },
            dto::PutInputVector {
                key: "same".into(),
                data: dto::VectorData {
                    float32: vec![0.0, 1.0, 0.0],
                },
                metadata: None,
            },
        ],
    });
    let before = {
        let state = fixture.backend.state.lock().await;
        (state.read_calls, state.metadata_calls, state.put_attempts.clone(), state.objects.clone())
    };
    assert!(matches!(
        service.execute(&context).await,
        Err(crate::vector::service::VectorServiceError::Dataset(
            super::dataset::DatasetError::DuplicateInputKey { position: 1 }
        ))
    ));
    let state = fixture.backend.state.lock().await;
    assert_eq!(
        (state.read_calls, state.metadata_calls, state.put_attempts.clone(), state.objects.clone()),
        before
    );
}

#[tokio::test]
async fn service_index_tags_merge_remove_and_preserve_dataset_identity() {
    use crate::vector::{
        protocol::{Request, Response, dto},
        service::VectorExecution,
    };
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    service.execute(&context).await.unwrap();
    let namespace = crate::table_catalog::Namespace::parse("indexes").unwrap();
    let (guard, before) = fixture
        .store
        .begin_vector_operation(&context.bucket, &namespace, &context.name)
        .await
        .unwrap();
    let identity = guard.resource_identity().clone();
    drop(guard);
    let managed_calls = context.managed_calls.load(std::sync::atomic::Ordering::SeqCst);
    let storage_bucket = context.bucket.storage_bucket_id().as_str().to_owned();
    let managed_state = |state: &crate::table_catalog::test_support::TestCatalogObjectState| {
        (
            state
                .objects
                .iter()
                .filter(|((bucket, _), _)| bucket == &storage_bucket)
                .map(|(key, object)| (key.clone(), object.clone()))
                .collect::<std::collections::BTreeMap<_, _>>(),
            state
                .put_attempts
                .iter()
                .filter(|((bucket, _), _)| bucket == &storage_bucket)
                .map(|(_, count)| count)
                .sum::<usize>(),
            state
                .delete_attempts
                .iter()
                .filter(|((bucket, _), _)| bucket == &storage_bucket)
                .map(|(_, count)| count)
                .sum::<usize>(),
        )
    };
    let managed_before = {
        let state = fixture.backend.state.lock().await;
        managed_state(&state)
    };
    let resource_arn = "arn:aws:s3vectors:us-east-1::bucket/vectors/index/service-index".to_owned();
    context.request = Request::TagResource(dto::TagResourceInput {
        resource_arn: resource_arn.clone(),
        tags: [("owner".into(), "updated".into()), ("keep".into(), "yes".into())].into(),
    });
    assert!(matches!(
        service.execute(&context).await.unwrap(),
        VectorExecution::Complete(Response::TagResource(_))
    ));
    assert_eq!(context.managed_calls.load(std::sync::atomic::Ordering::SeqCst), managed_calls + 1);
    context.request = Request::UntagResource(dto::UntagResourceInput {
        resource_arn: resource_arn.clone(),
        tag_keys: vec!["owner".into(), "missing".into()],
    });
    assert!(matches!(
        service.execute(&context).await.unwrap(),
        VectorExecution::Complete(Response::UntagResource(_))
    ));
    context.request = Request::ListTagsForResource(dto::ListTagsForResourceInput { resource_arn });
    let VectorExecution::Complete(Response::ListTagsForResource(output)) = service.execute(&context).await.unwrap() else {
        panic!("expected tags response")
    };
    assert_eq!(output.tags, [("keep".into(), "yes".into())].into());
    let (guard, after) = fixture
        .store
        .begin_vector_operation(&context.bucket, &namespace, &context.name)
        .await
        .unwrap();
    assert_eq!(guard.resource_identity(), &identity);
    assert_eq!(after.head().metadata(), before.head().metadata());
    assert_eq!(after.head().generation().get(), before.head().generation().get() + 2);
    assert_eq!(after.definition().effective_encryption, before.definition().effective_encryption);
    assert_eq!(context.managed_calls.load(std::sync::atomic::Ordering::SeqCst), managed_calls + 2);
    let state = fixture.backend.state.lock().await;
    assert_eq!(managed_state(&state), managed_before);
}

#[tokio::test]
async fn service_index_tag_denial_preserves_authoritative_entry() {
    use crate::vector::{
        protocol::{Request, dto},
        service::VectorServiceError,
    };
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    service.execute(&context).await.unwrap();
    let namespace = crate::table_catalog::Namespace::parse("indexes").unwrap();
    let (guard, before) = fixture
        .store
        .begin_vector_operation(&context.bucket, &namespace, &context.name)
        .await
        .unwrap();
    drop(guard);
    context.deny = true;
    context.request = Request::TagResource(dto::TagResourceInput {
        resource_arn: "arn:aws:s3vectors:us-east-1::bucket/vectors/index/service-index".into(),
        tags: [("owner".into(), "denied".into())].into(),
    });
    assert!(
        matches!(service.execute(&context).await, Err(VectorServiceError::Protocol(error)) if error.code() == crate::vector::protocol::ErrorCode::AccessDenied)
    );
    let (_, after) = fixture
        .store
        .begin_vector_operation(&context.bucket, &namespace, &context.name)
        .await
        .unwrap();
    assert_eq!(after.head().resource_identity(), before.head().resource_identity());
    assert_eq!(after.head().namespace(), before.head().namespace());
    assert_eq!(after.head().name(), before.head().name());
    assert_eq!(after.head().version_token(), before.head().version_token());
    assert_eq!(after.head().generation(), before.head().generation());
    assert_eq!(after.head().metadata(), before.head().metadata());
    assert_eq!(after.head().format_descriptor(), before.head().format_descriptor());
    assert_eq!(after.definition(), before.definition());
}

#[tokio::test]
async fn service_enhanced_mode_checks_live_index_without_new_head() {
    use crate::vector::{
        protocol::{Request, Response, dto},
        service::{VectorExecution, VectorServiceError},
    };
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    service.execute(&context).await.unwrap();
    let namespace = crate::table_catalog::Namespace::parse("indexes").unwrap();
    let (guard, before) = fixture
        .store
        .begin_vector_operation(&context.bucket, &namespace, &context.name)
        .await
        .unwrap();
    drop(guard);
    context.request = Request::UpdateIndexMode(dto::UpdateIndexModeInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        index_mode: dto::IndexMode::Enhanced,
    });
    assert!(matches!(
        service.execute(&context).await.unwrap(),
        VectorExecution::Complete(Response::UpdateIndexMode(_))
    ));
    let (guard, after) = fixture
        .store
        .begin_vector_operation(&context.bucket, &namespace, &context.name)
        .await
        .unwrap();
    assert_eq!(after.head().resource_identity(), before.head().resource_identity());
    assert_eq!(after.head().namespace(), before.head().namespace());
    assert_eq!(after.head().name(), before.head().name());
    assert_eq!(after.head().version_token(), before.head().version_token());
    assert_eq!(after.head().generation(), before.head().generation());
    assert_eq!(after.head().metadata(), before.head().metadata());
    assert_eq!(after.head().format_descriptor(), before.head().format_descriptor());
    drop(guard);
    context.deny = true;
    assert!(
        matches!(service.execute(&context).await, Err(VectorServiceError::Protocol(error)) if error.code() == crate::vector::protocol::ErrorCode::AccessDenied)
    );
    context.deny = false;
    if let Request::UpdateIndexMode(input) = &mut context.request {
        input.index_mode = dto::IndexMode::Classic;
    }
    assert!(
        matches!(service.execute(&context).await, Err(VectorServiceError::Protocol(error)) if error.code() == crate::vector::protocol::ErrorCode::Validation)
    );
}

#[tokio::test]
async fn service_query_output_preserves_f64_order_and_encodes_float_boundaries() {
    use crate::vector::{
        protocol::{Request, Response, dto},
        service::VectorExecution,
    };
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    let Request::CreateIndex(input) = &mut context.request else {
        panic!("expected the Index creation fixture");
    };
    input.distance_metric = dto::DistanceMetric::Euclidean;
    service.execute(&context).await.expect("create the Euclidean Index");
    let below_max = f32::from_bits(f32::MAX.to_bits() - 1);
    let records = [
        ("a-overflow", [f32::MAX, f32::MAX, 0.0]),
        ("b-just-over", [f32::MAX, f32::MAX * 0.0001_f32, 0.0]),
        ("y-maximum", [f32::MAX, 0.0, 0.0]),
        ("z-below", [below_max, 0.0, 0.0]),
    ];
    context.request = Request::PutVectors(dto::PutVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        vectors: records
            .into_iter()
            .map(|(key, data)| dto::PutInputVector {
                key: key.into(),
                data: dto::VectorData { float32: data.into() },
                metadata: Some(serde_json::json!({"source": key})),
            })
            .collect(),
    });
    service.execute(&context).await.expect("publish the finite boundary vectors");
    let expected_keys = ["z-below", "y-maximum", "b-just-over", "a-overflow"];
    for (return_metadata, return_distance) in [(true, true), (false, true), (true, false), (false, false)] {
        context.request = Request::QueryVectors(dto::QueryVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            top_k: 4,
            query_vector: dto::VectorData { float32: vec![0.0; 3] },
            filter: None,
            query_mode: Some(dto::IndexMode::Enhanced),
            return_metadata: Some(return_metadata),
            return_distance: Some(return_distance),
            next_token: None,
        });
        let VectorExecution::QueryVectors(query) = service.execute(&context).await.expect("query the published boundary vectors")
        else {
            panic!("expected the prepared boundary query");
        };
        assert_eq!(
            query
                .candidates
                .iter()
                .map(|candidate| candidate.key.as_str())
                .collect::<Vec<_>>(),
            expected_keys
        );
        assert!(query.candidates[2].distance_f64 > f64::from(f32::MAX));
        assert_eq!(query.candidates[2].distance_f64 as f32, f32::MAX);
        assert!(query.candidates[3].distance_f64 > query.candidates[2].distance_f64);
        let output = query.into_output().expect("convert the fixed query result");
        assert_eq!(output.distance_metric, dto::DistanceMetric::Euclidean);
        assert!(output.next_token.is_none());
        assert_eq!(output.vectors.iter().map(|vector| vector.key.as_str()).collect::<Vec<_>>(), expected_keys);
        if return_distance {
            assert_eq!(output.vectors[0].distance, Some(below_max));
            assert_eq!(output.vectors[1].distance, Some(f32::MAX));
            assert_eq!(output.vectors[2].distance, Some(f32::INFINITY));
            assert_eq!(output.vectors[3].distance, Some(f32::INFINITY));
        } else {
            assert!(output.vectors.iter().all(|vector| vector.distance.is_none()));
        }
        let body = Response::QueryVectors(output)
            .body_bytes()
            .expect("serialize the protocol response");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("decode the actual response JSON");
        assert_eq!(json["distanceMetric"], "euclidean");
        assert!(json.get("nextToken").is_none());
        for (position, key) in expected_keys.iter().enumerate() {
            let vector = &json["vectors"][position];
            assert_eq!(vector["key"].as_str(), Some(*key));
            if return_metadata {
                assert_eq!(vector["metadata"], serde_json::json!({"source": key}));
            } else {
                assert!(vector.get("metadata").is_none());
            }
            if !return_distance {
                assert!(vector.get("distance").is_none());
            } else if position < 2 {
                assert!(vector["distance"].is_number());
            } else {
                assert_eq!(vector["distance"], "Infinity");
            }
        }
    }
}

#[tokio::test]
async fn service_query_output_retains_snapshot_metadata_and_cosine_metric() {
    use crate::vector::{
        protocol::{Request, Response, dto},
        service::VectorExecution,
    };
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    service.execute(&context).await.expect("create the cosine Index");
    context.request = Request::PutVectors(dto::PutVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        vectors: vec![
            dto::PutInputVector {
                key: "z-first".into(),
                data: dto::VectorData {
                    float32: vec![1.0, 0.0, 0.0],
                },
                metadata: Some(serde_json::json!({"edition": "original"})),
            },
            dto::PutInputVector {
                key: "a-second".into(),
                data: dto::VectorData {
                    float32: vec![0.0, 1.0, 0.0],
                },
                metadata: Some(serde_json::json!({"edition": "second"})),
            },
        ],
    });
    service.execute(&context).await.expect("publish the original metadata");
    context.request = Request::QueryVectors(dto::QueryVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        top_k: 2,
        query_vector: dto::VectorData {
            float32: vec![1.0, 0.0, 0.0],
        },
        filter: None,
        query_mode: Some(dto::IndexMode::Enhanced),
        return_metadata: Some(true),
        return_distance: Some(true),
        next_token: None,
    });
    let VectorExecution::QueryVectors(query) = service.execute(&context).await.expect("prepare the original snapshot result")
    else {
        panic!("expected the prepared cosine query");
    };
    context.request = Request::PutVectors(dto::PutVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        vectors: vec![dto::PutInputVector {
            key: "z-first".into(),
            data: dto::VectorData {
                float32: vec![1.0, 0.0, 0.0],
            },
            metadata: Some(serde_json::json!({"edition": "replacement"})),
        }],
    });
    service
        .execute(&context)
        .await
        .expect("publish replacement metadata in a new snapshot");
    let output = query.into_output().expect("convert the original fixed snapshot");
    assert_eq!(output.distance_metric, dto::DistanceMetric::Cosine);
    assert_eq!(output.vectors[0].key, "z-first");
    assert_eq!(output.vectors[0].distance, Some(0.0));
    assert_eq!(output.vectors[0].metadata, Some(serde_json::json!({"edition": "original"})));
    assert_eq!(output.vectors[1].key, "a-second");
    assert_eq!(output.vectors[1].distance, Some(1.0));
    assert_eq!(output.vectors[1].metadata, Some(serde_json::json!({"edition": "second"})));
    let body = Response::QueryVectors(output)
        .body_bytes()
        .expect("serialize the cosine response");
    let json: serde_json::Value = serde_json::from_slice(&body).expect("decode the actual cosine response");
    assert_eq!(json["distanceMetric"], "cosine");
    assert_eq!(json["vectors"][0]["metadata"]["edition"], "original");

    context.request = Request::GetVectors(dto::GetVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        keys: vec!["z-first".into()],
        return_data: Some(false),
        return_metadata: Some(true),
    });
    let VectorExecution::Complete(Response::GetVectors(get)) =
        service.execute(&context).await.expect("read the current snapshot metadata")
    else {
        panic!("expected the current GetVectors response");
    };
    assert_eq!(get.vectors.len(), 1);
    assert_eq!(get.vectors[0].key, "z-first");
    assert!(get.vectors[0].data.is_none());
    assert_eq!(get.vectors[0].metadata, Some(serde_json::json!({"edition": "replacement"})));
}

#[tokio::test]
async fn service_query_output_requires_pagination_only_above_one_hundred_matches() {
    use crate::vector::{
        protocol::{Request, Response, dto},
        service::VectorExecution,
    };
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let service = index_service(&fixture);
    let Request::CreateIndex(input) = &mut context.request else {
        panic!("expected the Index creation fixture");
    };
    input.distance_metric = dto::DistanceMetric::Euclidean;
    service.execute(&context).await.expect("create the pagination boundary Index");
    context.request = Request::PutVectors(dto::PutVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        vectors: (0..101_u16)
            .map(|ordinal| dto::PutInputVector {
                key: format!("item-{ordinal:03}"),
                data: dto::VectorData {
                    float32: vec![f32::from(ordinal), 0.0, 0.0],
                },
                metadata: Some(serde_json::json!({"ordinal": ordinal, "hundred": ordinal < 100, "short": ordinal < 3})),
            })
            .collect(),
    });
    service.execute(&context).await.expect("publish 101 actual Dataset rows");
    for (top_k, filter, expected_rows) in [
        (101, Some(serde_json::json!({"hundred": true})), 100_usize),
        (101, None, 101),
        (1000, Some(serde_json::json!({"short": true})), 3),
    ] {
        context.request = Request::QueryVectors(dto::QueryVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            top_k,
            query_vector: dto::VectorData { float32: vec![0.0; 3] },
            filter,
            query_mode: Some(dto::IndexMode::Enhanced),
            return_metadata: Some(true),
            return_distance: Some(true),
            next_token: None,
        });
        let VectorExecution::QueryVectors(query) = service.execute(&context).await.expect("query the fixed Dataset snapshot")
        else {
            panic!("expected the prepared pagination boundary query");
        };
        let page_rows = expected_rows.min(100);
        assert_eq!(query.candidates.len(), page_rows);
        assert_eq!(query.metadata_rows.as_ref().expect("requested metadata").len(), page_rows);
        for (ordinal, candidate) in query.candidates.iter().enumerate() {
            assert_eq!(candidate.key, format!("item-{ordinal:03}"));
            assert_eq!(
                candidate.distance_f64,
                f64::from(u16::try_from(ordinal).expect("bounded fixture ordinal"))
            );
        }
        let output = query.into_output().expect("bounded page output");
        assert_eq!(output.vectors.len(), page_rows);
        assert_eq!(output.next_token.is_some(), expected_rows > 100);
        assert_eq!(output.distance_metric, dto::DistanceMetric::Euclidean);
        for (ordinal, vector) in output.vectors.iter().enumerate() {
            assert_eq!(vector.key, format!("item-{ordinal:03}"));
            assert_eq!(vector.distance, Some(f32::from(u16::try_from(ordinal).expect("bounded fixture ordinal"))));
            assert_eq!(
                vector.metadata.as_ref().expect("same-snapshot metadata")["ordinal"],
                serde_json::json!(ordinal)
            );
        }
        let body = Response::QueryVectors(output)
            .body_bytes()
            .expect("serialize the complete single page");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("decode the actual single-page response");
        assert_eq!(json["vectors"].as_array().expect("response vectors").len(), page_rows);
        assert_eq!(json.get("nextToken").is_some(), expected_rows > 100);
    }
}

struct ServiceRetryRequestFixture {
    inner: ServiceRequestFixture,
    first_managed_entered: tokio::sync::Notify,
    first_managed_release: tokio::sync::Notify,
    managed_attempts: std::sync::atomic::AtomicUsize,
    authorized_resources: std::sync::Mutex<Vec<crate::table_catalog::CatalogResourceIdentity>>,
}

#[async_trait::async_trait]
impl crate::vector::service::VectorRequestAccess for ServiceRetryRequestFixture {
    fn request(&self) -> &crate::vector::protocol::Request {
        &self.inner.request
    }

    fn request_id(&self) -> crate::vector::service::VectorRequestId {
        crate::vector::service::VectorRequestAccess::request_id(&self.inner)
    }

    fn bucket(&self) -> &crate::storage_api::vector::BucketHandle {
        &self.inner.bucket
    }

    fn index_name(&self) -> &crate::table_catalog::CatalogName {
        &self.inner.name
    }

    fn pagination_principal(&self) -> Result<[u8; 32], crate::vector::service::VectorServiceError> {
        crate::vector::service::VectorRequestAccess::pagination_principal(&self.inner)
    }
    fn pagination_now(&self) -> i64 {
        crate::vector::service::VectorRequestAccess::pagination_now(&self.inner)
    }
    async fn managed_query_results(
        &self,
        guard: Arc<crate::table_catalog::VectorCatalogOperationGuard>,
        definition: &crate::table_catalog::VectorIndexDefinitionV1,
    ) -> Result<crate::vector::service::ManagedDatasetAccess, crate::vector::service::VectorServiceError> {
        crate::vector::service::VectorRequestAccess::managed_query_results(&self.inner, guard, definition).await
    }

    async fn authorize_index(
        &self,
        request: &crate::vector::protocol::Request,
        resource: &crate::table_catalog::CatalogResourceIdentity,
        definition: &crate::table_catalog::VectorIndexDefinitionV1,
        operation: Option<&crate::table_catalog::VectorCatalogOperationGuard>,
    ) -> Result<(), crate::vector::service::VectorServiceError> {
        crate::vector::service::VectorRequestAccess::authorize_index(&self.inner, request, resource, definition, operation)
            .await?;
        self.authorized_resources
            .lock()
            .expect("record retry authorization")
            .push(resource.clone());
        Ok(())
    }

    async fn resolve_index_definition(
        &self,
        input: &crate::vector::protocol::dto::CreateIndexInput,
    ) -> Result<crate::table_catalog::VectorIndexDefinitionV1, crate::vector::service::VectorServiceError> {
        crate::vector::service::VectorRequestAccess::resolve_index_definition(&self.inner, input).await
    }

    async fn managed_dataset(
        &self,
        guard: Arc<crate::table_catalog::VectorCatalogOperationGuard>,
        definition: &crate::table_catalog::VectorIndexDefinitionV1,
    ) -> Result<crate::vector::service::ManagedDatasetAccess, crate::vector::service::VectorServiceError> {
        if self.managed_attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            self.first_managed_entered.notify_one();
            self.first_managed_release.notified().await;
        }
        crate::vector::service::VectorRequestAccess::managed_dataset(&self.inner, guard, definition).await
    }
}

// Keep request construction outside the concurrent retry orchestration poll frame.
fn service_retry_request<'a>(
    service: &'a crate::vector::service::VectorService<crate::table_catalog::test_support::TestCatalogObjectBackend>,
    context: &'a dyn crate::vector::service::VectorRequestAccess,
) -> std::pin::Pin<
    Box<
        impl std::future::Future<
            Output = Result<
                crate::vector::service::VectorExecution<crate::table_catalog::test_support::TestCatalogObjectBackend>,
                crate::vector::service::VectorServiceError,
            >,
        > + 'a,
    >,
> {
    Box::pin(service.execute(context))
}

async fn check_service_retry_resource_identity(delete: bool, recreate: bool) {
    use crate::vector::{
        protocol::{Request, dto},
        service::{VectorExecution, VectorServiceError},
    };
    use std::{sync::atomic::Ordering, time::Duration};

    let fixture = catalog_fixture().await;
    let creation = service_request(&fixture);
    let mut control = creation.clone();
    let service = index_service(&fixture);
    service_retry_request(&service, &creation)
        .await
        .expect("create the original Index");
    let seed_request = |edition: &str, target: [f32; 3]| {
        Request::PutVectors(dto::PutVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            vectors: vec![
                dto::PutInputVector {
                    key: "target".into(),
                    data: dto::VectorData { float32: target.into() },
                    metadata: Some(serde_json::json!({"edition": edition})),
                },
                dto::PutInputVector {
                    key: "keep".into(),
                    data: dto::VectorData {
                        float32: vec![1.0, 0.0, 0.0],
                    },
                    metadata: Some(serde_json::json!({"edition": "keep"})),
                },
            ],
        })
    };
    control.request = seed_request("original", [1.0, 0.0, 0.0]);
    service_retry_request(&service, &control)
        .await
        .expect("publish the original target");
    let namespace = crate::table_catalog::Namespace::parse("indexes").expect("Index namespace");
    let (original_guard, original_entry) = fixture
        .store
        .begin_vector_operation(&control.bucket, &namespace, &control.name)
        .await
        .expect("read the original identity and head");
    let original_resource = original_guard.resource_identity().clone();
    drop(original_guard);
    let (catalog_bucket, table_path) = {
        let state = fixture.backend.state.lock().await;
        let entries = state
            .objects
            .iter()
            .filter_map(|(key, record)| {
                let entry = serde_json::from_slice::<crate::table_catalog::TableEntry>(&record.data).ok()?;
                (entry.table_id == original_resource.table_id().as_str() && entry.table == control.name.as_str())
                    .then(|| key.clone())
            })
            .collect::<Vec<_>>();
        assert_eq!(entries.len(), 1, "locate the authoritative entry for the original Index");
        entries[0].clone()
    };

    let mut delayed_context = control.clone();
    delayed_context.request = if delete {
        Request::DeleteVectors(dto::DeleteVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            keys: vec!["target".into()],
        })
    } else {
        Request::PutVectors(dto::PutVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            vectors: vec![dto::PutInputVector {
                key: "target".into(),
                data: dto::VectorData {
                    float32: vec![0.0, 1.0, 0.0],
                },
                metadata: Some(serde_json::json!({"edition": "delayed"})),
            }],
        })
    };
    let delayed_context = ServiceRetryRequestFixture {
        inner: delayed_context,
        first_managed_entered: tokio::sync::Notify::new(),
        first_managed_release: tokio::sync::Notify::new(),
        managed_attempts: std::sync::atomic::AtomicUsize::new(0),
        authorized_resources: std::sync::Mutex::new(Vec::new()),
    };
    let mut delayed = service_retry_request(&service, &delayed_context);
    tokio::select! {
        result = &mut delayed => panic!("write returned before the first Managed bind: {:?}", result.err()),
        entered = tokio::time::timeout(Duration::from_secs(10), delayed_context.first_managed_entered.notified()) => {
            entered.expect("write captures its original Catalog identity before pausing");
        },
    }
    control.request = Request::TagResource(dto::TagResourceInput {
        resource_arn: "arn:aws:s3vectors:us-east-1::bucket/vectors/index/service-index".into(),
        tags: [("conflict".into(), "winner".into())].into(),
    });
    service_retry_request(&service, &control)
        .await
        .expect("publish a competing head for the same identity");
    let (tagged_guard, tagged_entry) = fixture
        .store
        .begin_vector_operation(&control.bucket, &namespace, &control.name)
        .await
        .expect("read the competing head");
    assert_eq!(tagged_guard.resource_identity(), &original_resource);
    assert_ne!(tagged_entry.head().expected_head(), original_entry.head().expected_head());
    drop(tagged_guard);

    // Capture the competing head before allowing deletion and name reuse.
    let head_pause = fixture.backend.pause_next_read(&catalog_bucket, &table_path).await;
    delayed_context.first_managed_release.notify_one();
    tokio::select! {
        result = &mut delayed => panic!("write returned before the captured conflicting head: {:?}", result.err()),
        entered = tokio::time::timeout(Duration::from_secs(10), head_pause.wait_started()) => {
            entered.expect("write reads the definite head conflict before retrying");
        },
    }

    let replacement = if recreate {
        tokio::time::timeout(Duration::from_secs(30), async {
            control.request = Request::DeleteIndex(dto::DeleteIndexInput {
                vector_bucket_name: Some("vectors".into()),
                index_name: Some("service-index".into()),
                index_arn: None,
            });
            service_retry_request(&service, &control)
                .await
                .expect("logically delete the original Index");
            service_retry_request(&service, &creation)
                .await
                .expect("recreate the same Index name");
            control.request = seed_request("replacement", [0.0, 0.0, 1.0]);
            service_retry_request(&service, &control)
                .await
                .expect("publish the replacement Index target");
        })
        .await
        .expect("Index deletion and recreation complete while the original read is paused");
        let (guard, entry) = fixture
            .store
            .begin_vector_operation(&control.bucket, &namespace, &control.name)
            .await
            .expect("capture the replacement Index");
        assert_ne!(guard.resource_identity(), &original_resource);
        drop(guard);
        Some(entry)
    } else {
        None
    };
    let before_retry = {
        let state = fixture.backend.state.lock().await;
        (state.objects.clone(), state.put_attempts.clone())
    };
    head_pause.release();
    let result = tokio::time::timeout(Duration::from_secs(30), &mut delayed)
        .await
        .expect("the write finishes its conflict retry");
    drop(delayed);
    if let Some(replacement) = replacement {
        assert!(matches!(
            result,
            Err(VectorServiceError::Manifest(LanceManifestError::ResourceMismatch {
                reason: "Vector retry resource identity changed"
            }))
        ));
        assert_eq!(delayed_context.managed_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(
            *delayed_context
                .authorized_resources
                .lock()
                .expect("retry authorization observations"),
            vec![original_resource.clone()]
        );
        let state = fixture.backend.state.lock().await;
        assert_eq!((state.objects.clone(), state.put_attempts.clone()), before_retry);
        drop(state);
        let (guard, after) = fixture
            .store
            .begin_vector_operation(&control.bucket, &namespace, &control.name)
            .await
            .expect("read the unchanged replacement head");
        assert_eq!(after.head().resource_identity(), replacement.head().resource_identity());
        assert_eq!(after.head().namespace(), replacement.head().namespace());
        assert_eq!(after.head().name(), replacement.head().name());
        assert_eq!(after.head().expected_head(), replacement.head().expected_head());
        drop(guard);
    } else {
        result.expect("a definite conflict retries successfully within the original identity");
        assert_eq!(delayed_context.managed_attempts.load(Ordering::SeqCst), 2);
        assert_eq!(
            *delayed_context
                .authorized_resources
                .lock()
                .expect("retry authorization observations"),
            vec![original_resource.clone(), original_resource.clone()]
        );
    }

    control.request = Request::QueryVectors(dto::QueryVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        top_k: 10,
        query_vector: dto::VectorData {
            float32: vec![1.0, 0.0, 0.0],
        },
        filter: None,
        query_mode: Some(dto::IndexMode::Enhanced),
        return_metadata: Some(true),
        return_distance: Some(true),
        next_token: None,
    });
    let VectorExecution::QueryVectors(query) = service_retry_request(&service, &control)
        .await
        .expect("read the authoritative Dataset after retry")
    else {
        panic!("expected the actual Dataset query result");
    };
    assert!(query.candidates.iter().any(|candidate| candidate.key == "keep"));
    if delete && !recreate {
        assert_eq!(query.candidates.len(), 1);
        assert!(query.candidates.iter().all(|candidate| candidate.key != "target"));
    } else {
        assert_eq!(query.candidates.len(), 2);
        let target = query
            .snapshot
            .get(&["target".into()], all_vector_fields())
            .await
            .expect("read the actual target bytes");
        assert_eq!(target.len(), 1);
        assert_eq!(target[0].key, "target");
        assert_eq!(target[0].data, Some(if recreate { vec![0.0, 0.0, 1.0] } else { vec![0.0, 1.0, 0.0] }));
        assert_eq!(
            target[0].metadata.as_ref().expect("target metadata")["edition"],
            if recreate { "replacement" } else { "delayed" }
        );
    }
}

#[tokio::test]
async fn service_put_retry_rejects_recreated_index() {
    check_service_retry_resource_identity(false, true).await;
}

#[tokio::test]
async fn service_delete_retry_rejects_recreated_index() {
    check_service_retry_resource_identity(true, true).await;
}

#[tokio::test]
async fn service_put_retry_succeeds_for_same_identity() {
    check_service_retry_resource_identity(false, false).await;
}

#[tokio::test]
async fn service_delete_retry_succeeds_for_same_identity() {
    check_service_retry_resource_identity(true, false).await;
}

#[test]
fn metadata_byte_limits_validate_complete_records_before_batch_creation() {
    use super::dataset::{DatasetError, VectorRecord, record_batch};

    let index = index_spec();
    // Non-filterable total metadata limit: 102,400 serialized JSON bytes.
    for (unit, encoded_bytes) in [("x", 1), ("é", 2), ("\"\\\n", 6)] {
        for size in [102_399, 102_400, 102_401] {
            let key = "private";
            let payload_bytes = size - key.len() - 7;
            let value = unit.repeat(payload_bytes / encoded_bytes) + &"x".repeat(payload_bytes % encoded_bytes);
            let metadata = serde_json::json!({(key): value}).as_object().unwrap().clone();
            assert_eq!(serde_json::to_vec(&metadata).unwrap().len(), size);
            let records = [
                VectorRecord {
                    key: "first-valid".into(),
                    data: vec![1.0, 2.0, 3.0],
                    metadata: None,
                },
                VectorRecord {
                    key: "sized".into(),
                    data: vec![1.0, 2.0, 3.0],
                    metadata: Some(metadata),
                },
            ];
            let result = record_batch(&records, &index);
            if size <= 102_400 {
                assert_eq!(result.unwrap().num_rows(), 2);
            } else {
                let error = result.expect_err("one oversized record must reject the complete batch");
                assert!(matches!(error, DatasetError::InvalidVector(_)), "{error:?}");
            }
        }
    }
    // Individual filterable string limit: 2,048 UTF-8 bytes.
    for unit in ["x", "é", "\"\\\n"] {
        let unit_utf8 = unit.len();
        for utf8_len in [2_047, 2_048, 2_049] {
            let value = unit.repeat(utf8_len / unit_utf8) + &"x".repeat(utf8_len % unit_utf8);
            assert_eq!(value.len(), utf8_len);
            let metadata = serde_json::json!({"group": value}).as_object().unwrap().clone();
            let records = [
                VectorRecord {
                    key: "first-valid".into(),
                    data: vec![1.0, 2.0, 3.0],
                    metadata: None,
                },
                VectorRecord {
                    key: "sized-string".into(),
                    data: vec![1.0, 2.0, 3.0],
                    metadata: Some(metadata),
                },
            ];
            let result = record_batch(&records, &index);
            if utf8_len <= 2_048 {
                assert_eq!(result.unwrap().num_rows(), 2);
            } else {
                let error = result.expect_err("oversized filterable string must reject the complete batch");
                assert!(matches!(error, DatasetError::InvalidVector(_)), "{error:?}");
            }
        }
    }
    // Filterable metadata object limit across multiple keys: 40,960 serialized JSON bytes.
    for filterable_size in [40_959usize, 40_960, 40_961] {
        let mut metadata = serde_json::Map::new();
        for ordinal in 0..20 {
            metadata.insert(format!("f{ordinal:02}"), serde_json::Value::String("a".repeat(2_000)));
        }
        metadata.insert("f20".into(), serde_json::Value::String(String::new()));
        let empty_tail_bytes = serde_json::to_vec(&metadata).unwrap().len();
        let tail_len = filterable_size
            .checked_sub(empty_tail_bytes)
            .expect("filterable size >= empty f20 baseline");
        assert!(tail_len <= 2_048, "each filterable string stays within 2048 UTF-8 bytes");
        metadata.insert("f20".into(), serde_json::Value::String("x".repeat(tail_len)));
        assert_eq!(serde_json::to_vec(&metadata).unwrap().len(), filterable_size);
        let result = record_batch(
            &[VectorRecord {
                key: "sized-filterable".into(),
                data: vec![1.0, 2.0, 3.0],
                metadata: Some(metadata),
            }],
            &index,
        );
        if filterable_size <= 40_960 {
            assert_eq!(result.unwrap().num_rows(), 1);
        } else {
            let error = result.expect_err("oversized filterable metadata must reject the batch");
            assert!(matches!(error, DatasetError::InvalidVector(_)), "{error:?}");
        }
    }
}

#[test]
fn metadata_non_filterable_exclusion_only_removes_configured_root_fields() {
    use super::dataset::{DatasetError, VectorRecord, record_batch};

    let index = index_spec();
    let mut both_limits = serde_json::Map::new();
    for ordinal in 0..20 {
        both_limits.insert(format!("f{ordinal:02}"), serde_json::Value::String("a".repeat(2_000)));
    }
    both_limits.insert("f20".into(), serde_json::Value::String(String::new()));
    let empty_tail_bytes = serde_json::to_vec(&both_limits).unwrap().len();
    both_limits.insert(
        "f20".into(),
        serde_json::Value::String("g".repeat(40_960usize.checked_sub(empty_tail_bytes).unwrap())),
    );
    assert_eq!(serde_json::to_vec(&both_limits).unwrap().len(), 40_960);
    // Adding `"private":"..."` adds 13 bytes of JSON syntax plus the value payload.
    both_limits.insert("private".into(), serde_json::Value::String("p".repeat(102_400 - 40_960 - 13)));
    assert_eq!(serde_json::to_vec(&both_limits).unwrap().len(), 102_400);
    let mut record = VectorRecord {
        key: "both-limits".into(),
        data: vec![1.0, 2.0, 3.0],
        metadata: Some(both_limits),
    };
    assert_eq!(record_batch(&[record.clone()], &index).unwrap().num_rows(), 1);
    record.metadata.as_mut().unwrap().insert(
        "f20".into(),
        serde_json::Value::String("g".repeat(40_961usize.checked_sub(empty_tail_bytes).unwrap())),
    );
    record
        .metadata
        .as_mut()
        .unwrap()
        .insert("private".into(), serde_json::Value::String("p".into()));
    let error = record_batch(&[record.clone()], &index).expect_err("filterable limit applies independently of total size");
    assert!(matches!(error, DatasetError::InvalidVector(_)), "{error:?}");
    record.metadata = Some(
        serde_json::json!({"group":{"private":"x".repeat(2_048)}})
            .as_object()
            .unwrap()
            .clone(),
    );
    let error = record_batch(&[record], &index).expect_err("nested names do not inherit the root non-filterable exclusion");
    assert!(matches!(error, DatasetError::InvalidVector(_)), "{error:?}");
}

fn maintenance_control() -> crate::table_catalog::VectorMaintenanceControl {
    use crate::table_catalog::*;
    VectorMaintenanceControl::new(
        tokio_util::sync::CancellationToken::new(),
        tokio::time::Instant::now() + std::time::Duration::from_secs(900),
        VectorMaintenanceBudgets::new(&VectorMaintenanceRuntimeConfig::default(), None).unwrap(),
    )
}

async fn maintenance_adapter(
    metric: super::VectorDistanceMetric,
    dimensions: u32,
) -> (
    CatalogFixture,
    super::LanceManifestAdapter<crate::table_catalog::test_support::TestCatalogObjectBackend>,
    crate::storage_api::vector::ManagedObjectAccess,
) {
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let crate::vector::protocol::Request::CreateIndex(input) = &mut context.request else {
        unreachable!()
    };
    input.dimension = dimensions as i32;
    input.distance_metric = match metric {
        super::VectorDistanceMetric::Cosine => crate::vector::protocol::dto::DistanceMetric::Cosine,
        super::VectorDistanceMetric::Euclidean => crate::vector::protocol::dto::DistanceMetric::Euclidean,
    };
    index_service(&fixture).execute(&context).await.unwrap();
    let (adapter, access) = reopen_maintenance_adapter(&fixture).await;
    (fixture, adapter, access)
}

async fn reopen_maintenance_adapter(
    fixture: &CatalogFixture,
) -> (
    super::LanceManifestAdapter<crate::table_catalog::test_support::TestCatalogObjectBackend>,
    crate::storage_api::vector::ManagedObjectAccess,
) {
    use crate::vector::service::VectorRequestAccess;
    let context = service_request(fixture);
    let (guard, entry) = fixture
        .store
        .begin_vector_operation(
            &context.bucket,
            &crate::table_catalog::Namespace::parse("indexes").unwrap(),
            &context.name,
        )
        .await
        .unwrap();
    let guard = Arc::new(guard);
    let managed = context.managed_dataset(guard.clone(), entry.definition()).await.unwrap();
    let adapter = super::LanceManifestAdapter::new_guarded(
        super::LanceOperationContext {
            catalog: fixture.store.clone(),
            objects: managed.objects,
            access: managed.access.clone(),
            guard,
            definition: entry.definition().clone(),
        },
        context.name,
        super::LanceManifestAdapter::<crate::table_catalog::test_support::TestCatalogObjectBackend>::index_from_catalog(&entry)
            .unwrap(),
        io_limits(),
    )
    .unwrap();
    (adapter, managed.access)
}

async fn maintenance_request(
    fixture: &CatalogFixture,
    access: &crate::storage_api::vector::ManagedObjectAccess,
    index: &super::VectorIndexManifestSpec,
    id: u128,
) -> super::ManifestPrepareRequest {
    use crate::table_catalog::*;
    let namespace = Namespace::parse("indexes").unwrap();
    let name = CatalogName::parse("service-index").unwrap();
    let head = fixture
        .store
        .read_catalog_head(access.bucket(), &namespace, &name)
        .await
        .unwrap();
    super::ManifestPrepareRequest {
        parts: CatalogCommitParts {
            resource_identity: head.resource_identity().clone(),
            namespace,
            name,
            expected_head: head.expected_head(),
            commit_id: CatalogCommitId::try_new(uuid::Uuid::from_u128(id).to_string()).unwrap(),
            operation: "maintenance-test".into(),
            idempotency_key: None,
            writer: None,
        },
        index: index.clone(),
    }
}

fn ann_records(count: usize, dimensions: usize) -> Vec<super::VectorRecord> {
    (0..count)
        .map(|row| {
            let mut seed = row as u32 + 1;
            let data = (0..dimensions)
                .map(|_| {
                    seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                    (seed >> 8) as f32 / 16_777_216.0
                })
                .collect();
            super::VectorRecord {
                key: format!("row-{row:05}"),
                data,
                metadata: Some(
                    serde_json::json!({"group":row % 2,"ordinal":row,"labels":["sample"],"private":"opaque"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            }
        })
        .collect()
}

async fn build_ann_fixture(metric: super::VectorDistanceMetric) {
    use crate::table_catalog::*;
    let (fixture, adapter, access) = maintenance_adapter(metric, 128).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let initial = adapter.open_current(&access, &resource).await.unwrap();
    let index = initial.info().index.clone();
    let records = ann_records(8192, 128);
    for (ordinal, batch) in records.chunks(4096).enumerate() {
        let request = maintenance_request(&fixture, &access, &index, 50_001 + ordinal as u128).await;
        adapter.put_vectors(&access, request, batch).await.unwrap();
    }
    let request = maintenance_request(&fixture, &access, &index, 50_003).await;
    let base = adapter.maintenance_base(&access, &request).await.unwrap();
    let handler = Arc::new(adapter.handler(Some(request)));
    let result = super::dataset::build_ann(base.dataset.clone(), &index, handler.clone(), &maintenance_control())
        .await
        .unwrap()
        .expect("eligible native ANN build");
    let indexed = adapter.committed_snapshot(result, &handler).unwrap();
    assert_eq!(indexed.info().manifest_version, 4);
    let head = fixture
        .store
        .read_catalog_head(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head.format_descriptor().format_version(), 2);
    let payload: serde_json::Value = serde_json::from_slice(head.format_descriptor().payload()).unwrap();
    assert_eq!(payload["descriptor_version"], 2);
    let references = adapter
        .collect_references(head.metadata(), head.format_descriptor())
        .await
        .unwrap();
    let index_files = references
        .iter()
        .filter(|reference| reference.object_key().as_str().contains("/_indices/"))
        .collect::<Vec<_>>();
    assert_eq!(index_files.len(), 2);
    assert!(
        index_files
            .iter()
            .all(|reference| reference.content_length() > 0 && reference.body_revision().is_some())
    );
    let query = &records[123].data;
    let matches = indexed
        .query_matches(query, NonZeroUsize::new(5).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(
        indexed.ann_completions(),
        1,
        "production query completed native ANN and float64 reranking"
    );
    assert_eq!(matches[0].key, records[123].key);
    assert_eq!(matches[0].distance_f64, 0.0);
    assert_eq!(indexed.dataset.count_rows(None).await.unwrap(), 8192);
    let completions = indexed.ann_completions();
    for filter in [
        serde_json::json!({"ordinal":123}),
        serde_json::json!({"group":"1"}),
        serde_json::json!({"absent":{"$exists":true}}),
    ] {
        let filter = crate::vector::filter::ValidatedFilter::parse(&filter, &index.non_filterable_metadata_keys).unwrap();
        let found = indexed
            .query_matches(query, NonZeroUsize::new(5).unwrap(), Some(filter.clone()))
            .await
            .unwrap();
        let exact = super::dataset::query_matches(
            &indexed.dataset,
            query,
            &index,
            NonZeroUsize::new(5).unwrap(),
            Some(filter),
            None,
            &std::sync::atomic::AtomicUsize::new(0),
        )
        .await
        .unwrap();
        assert_eq!(found, exact);
    }
    assert_eq!(
        indexed.ann_completions(),
        completions,
        "low candidate filters complete the exact fallback"
    );
    assert!(
        crate::vector::filter::ValidatedFilter::parse(
            &serde_json::json!({"private":"opaque"}),
            &index.non_filterable_metadata_keys
        )
        .is_err()
    );

    let indexed = compact_indexed_fixture(&fixture, &adapter, &access, &index, 50_004).await;
    let matches = indexed
        .query_matches(query, NonZeroUsize::new(5).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(matches[0].key, records[123].key);
    assert_eq!(indexed.dataset.get_fragments().len(), 1);
    assert_eq!(indexed.dataset.count_rows(None).await.unwrap(), 8192);
    let mut latest = records[123].clone();
    latest.key = "new-unindexed-nearest".into();
    let request = maintenance_request(&fixture, &access, &index, 50_006).await;
    let appended = adapter.put_vectors(&access, request, &[latest]).await.unwrap();
    let request = maintenance_request(&fixture, &access, &index, 50_007).await;
    let deleted = adapter
        .delete_vectors(&access, request, &[records[123].key.clone()])
        .await
        .unwrap();
    let matches = deleted
        .query_matches(query, NonZeroUsize::new(5).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(matches[0].key, "new-unindexed-nearest");
    assert!(!matches.iter().any(|value| value.key == records[123].key));
    assert_eq!(appended.dataset.count_rows(None).await.unwrap(), 8193);
    assert_eq!(deleted.dataset.count_rows(None).await.unwrap(), 8192);
}

#[tokio::test]
async fn maintenance_ann_8192x128_euclidean() {
    build_ann_fixture(super::VectorDistanceMetric::Euclidean).await;
}

#[tokio::test]
async fn maintenance_ann_8192x128_cosine() {
    build_ann_fixture(super::VectorDistanceMetric::Cosine).await;
}

#[test]
fn maintenance_index_metadata_matches_persisted_precision_and_fields() {
    use lance_table::format::{IndexMetadata, pb};
    let mut native = IndexMetadata::try_from(pb::IndexMetadata {
        uuid: Some((&uuid::Uuid::from_u128(1)).into()),
        fields: vec![1],
        name: super::files::ANN_INDEX_NAME.into(),
        dataset_version: 3,
        index_version: Some(1),
        files: vec![pb::IndexFile {
            path: "index.idx".into(),
            size_bytes: 64,
            file_metadata_size_bytes: 0,
        }],
        ..Default::default()
    })
    .unwrap();
    native.created_at = chrono::DateTime::from_timestamp(1_700_000_000, 123_456_789);
    let persisted = IndexMetadata::try_from(pb::IndexMetadata::from(&native)).unwrap();
    assert_ne!(native.created_at, persisted.created_at);
    assert!(super::commit::persisted_indices_match(
        std::slice::from_ref(&native),
        std::slice::from_ref(&persisted)
    ));
    for changed in [
        IndexMetadata {
            dataset_version: 4,
            ..persisted.clone()
        },
        IndexMetadata {
            fields: vec![2],
            ..persisted.clone()
        },
        IndexMetadata {
            created_at: chrono::DateTime::from_timestamp(1_700_000_000, 124_000_000),
            ..persisted.clone()
        },
    ] {
        assert!(!super::commit::persisted_indices_match(std::slice::from_ref(&native), &[changed]));
    }
    let mut changed_file = persisted;
    changed_file.files.as_mut().unwrap()[0].size_bytes += 1;
    assert!(!super::commit::persisted_indices_match(&[native], &[changed_file]));
}

#[test]
fn maintenance_numeric_boundaries() {
    use super::{VectorDistanceMetric as Metric, dataset::numeric_vector_eligible};
    assert!(numeric_vector_eligible(&[1_048_576.0, -1_048_576.0], Metric::Euclidean));
    assert!(!numeric_vector_eligible(&[1_048_576.0_f32.next_up()], Metric::Euclidean));
    assert!(numeric_vector_eligible(&[2f32.powi(-20)], Metric::Cosine));
    assert!(!numeric_vector_eligible(&[2f32.powi(-21)], Metric::Cosine));
    assert!(!numeric_vector_eligible(&[f32::MAX], Metric::Euclidean));
}

#[tokio::test]
async fn maintenance_native_compaction_has_two_catalog_stages() {
    use crate::table_catalog::*;
    use futures::TryStreamExt;
    use lance_table::io::commit::{CommitHandler, ManifestNamingScheme};
    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 3).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let initial = adapter.open_current(&access, &resource).await.unwrap();
    let index = initial.info().index.clone();
    for (ordinal, key) in ["first", "second"].into_iter().enumerate() {
        let request = maintenance_request(&fixture, &access, &index, 60_001 + ordinal as u128).await;
        adapter
            .put_vectors(&access, request, &[dataset_record(key, [1.0, 2.0, 3.0], None)])
            .await
            .unwrap();
    }
    let request = maintenance_request(&fixture, &access, &index, 60_003).await;
    let base = adapter.maintenance_base(&access, &request).await.unwrap();
    assert_eq!(base.dataset.get_fragments().len(), 2);
    let options = super::dataset::compaction_options();
    let plan = lance::dataset::optimize::plan_compaction(&base.dataset, &options)
        .await
        .unwrap();
    assert_eq!(plan.num_tasks(), 1);
    let mut results = Vec::new();
    for task in plan.compaction_tasks() {
        let result = task.execute(&base.dataset).await.unwrap();
        assert_eq!(result.read_version, base.info().manifest_version);
        results.push(result);
    }
    let expected = results.iter().map(|result| result.new_fragments.len() as u32).sum();
    let handler = adapter.compaction_handler(
        request,
        CatalogCommitId::try_new(uuid::Uuid::from_u128(60_004).to_string()).unwrap(),
        expected,
        maintenance_control(),
    );
    let mut working = adapter
        .open_for_compaction(base.info().manifest_version, handler.clone())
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
    let final_snapshot = adapter.committed_snapshot(working, handler.rewrite.get().unwrap()).unwrap();
    let rows = final_snapshot
        .get(&["first".into(), "second".into()], all_vector_fields())
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    let reservation = adapter
        .open_committed_version(&access, &resource, NonZeroU64::new(base.info().manifest_version + 1).unwrap())
        .await
        .unwrap();
    assert_eq!(reservation.dataset.get_fragments().len(), 2);
    assert_eq!(reservation.dataset.count_rows(None).await.unwrap(), 2);
    let unrelated_key = format!("{}_versions/999.manifest", resource.dataset_prefix());
    fixture
        .backend
        .seed_object(resource.storage_bucket_id(), &unrelated_key, b"unpublished candidate".to_vec())
        .await;
    let store = final_snapshot.dataset.object_store(None).await.unwrap();
    let path = Path::from(resource.dataset_prefix().trim_end_matches('/'));
    let versions: Vec<_> = handler
        .list_manifest_locations(&path, &store, true)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(versions.iter().map(|location| location.version).collect::<Vec<_>>(), vec![5, 4, 3, 2, 1]);
    let stages: Vec<_> = handler
        .list_manifest_locations_since(&path, &store, base.info().manifest_version)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(stages.iter().map(|location| location.version).collect::<Vec<_>>(), vec![5, 4]);
    assert_eq!(stages[0].path.as_ref(), final_snapshot.info().reference.object_key().as_str());
    assert_eq!(stages[1].path.as_ref(), reservation.info().reference.object_key().as_str());
    assert!(
        !handler
            .version_exists(&path, 999, store.inner.as_ref(), ManifestNamingScheme::V1)
            .await
            .unwrap()
    );
    let detached: Vec<_> = handler
        .list_detached_manifest_locations(&path, &store)
        .try_collect()
        .await
        .unwrap();
    assert!(detached.is_empty());
}

#[tokio::test]
async fn maintenance_builds_and_refreshes_key_btree_for_ann_ineligible_vectors() {
    use crate::table_catalog::{CatalogFormat, CatalogResourceIdentity};
    use lance::index::DatasetIndexExt;

    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 3).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let initial = adapter.open_current(&access, &resource).await.unwrap();
    let index = initial.info().index.clone();
    let build = async |id| {
        let request = maintenance_request(&fixture, &access, &index, id).await;
        let base = adapter.maintenance_base(&access, &request).await.unwrap();
        let handler = Arc::new(adapter.handler(Some(request)));
        super::dataset::build_ann(base.dataset.clone(), &index, handler, &maintenance_control())
            .await
            .unwrap()
    };
    let mut previous_uuid = None;
    for (first, end) in [(0, 10_000), (10_000, 12_500)] {
        let mut records: Vec<_> = (first..end)
            .map(|i| dataset_record(&format!("key-{i}"), [i as f32, (i % 7) as f32, 3.0], None))
            .collect();
        records[0].data[0] = f32::MAX;
        let request = maintenance_request(&fixture, &access, &index, 71_000 + first).await;
        adapter.put_vectors(&access, request, &records).await.unwrap();
        let built = build(71_001 + first).await.expect("build scalar index independently");
        let indices = built.load_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        let scalar = &indices[0];
        assert_eq!(scalar.name, super::files::KEY_BTREE_INDEX_NAME);
        assert_ne!(Some(scalar.uuid), previous_uuid);
        previous_uuid = Some(scalar.uuid);
        assert!(
            built
                .get_fragments()
                .iter()
                .all(|fragment| scalar.fragment_bitmap.as_ref().unwrap().contains(fragment.id() as u32))
        );
        let reopened = adapter.open_current(&access, &resource).await.unwrap();
        let lookup = reopened
            .get(
                std::slice::from_ref(&records[0].key),
                super::VectorProjection {
                    data: true,
                    metadata: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(lookup.len(), 1);
        assert_eq!(lookup[0].data.as_ref(), Some(&records[0].data));
    }
    assert!(build(99_990).await.is_none());

    let request = maintenance_request(&fixture, &access, &index, 99_991).await;
    adapter
        .delete_vectors(&access, request, &["key-0".into(), "key-10000".into()])
        .await
        .unwrap();
    let with_ann = build(99_992).await.expect("build ANN after both ineligible rows are deleted");
    let indices = with_ann.load_indices().await.unwrap();
    let find_index = |indices: &[lance_table::format::IndexMetadata], name: &str| {
        indices.iter().find(|index| index.name == name).expect("published index").uuid
    };
    assert_eq!(Some(find_index(&indices, super::files::KEY_BTREE_INDEX_NAME)), previous_uuid);
    let ann_uuid = find_index(&indices, super::files::ANN_INDEX_NAME);

    let records: Vec<_> = (12_500..16_000)
        .map(|i| dataset_record(&format!("key-{i}"), [f32::MAX, 1.0, 2.0], None))
        .collect();
    let request = maintenance_request(&fixture, &access, &index, 99_993).await;
    adapter.put_vectors(&access, request, &records).await.unwrap();
    let refreshed = build(99_994)
        .await
        .expect("refresh BTree while the ANN index has ineligible uncovered rows");
    let indices = refreshed.load_indices().await.unwrap();
    assert_ne!(Some(find_index(&indices, super::files::KEY_BTREE_INDEX_NAME)), previous_uuid);
    assert_eq!(find_index(&indices, super::files::ANN_INDEX_NAME), ann_uuid);
}

#[tokio::test]
async fn maintenance_ann_ineligible_snapshots_preserve_catalog_head() {
    use crate::table_catalog::*;
    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 3).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let initial = adapter.open_current(&access, &resource).await.unwrap();
    let index = initial.info().index.clone();
    for (ordinal, records) in [
        ann_records(16, 3),
        (0..1024)
            .map(|row| dataset_record(&format!("unsafe-{row}"), [f32::MAX, 1.0, 2.0], None))
            .collect(),
    ]
    .into_iter()
    .enumerate()
    {
        let request = maintenance_request(&fixture, &access, &index, 70_001 + ordinal as u128 * 2).await;
        let written = adapter.put_vectors(&access, request, &records).await.unwrap();
        let request = maintenance_request(&fixture, &access, &index, 70_002 + ordinal as u128 * 2).await;
        let base = adapter.maintenance_base(&access, &request).await.unwrap();
        let handler = Arc::new(adapter.handler(Some(request)));
        assert!(
            super::dataset::build_ann(base.dataset.clone(), &index, handler, &maintenance_control())
                .await
                .unwrap()
                .is_none()
        );
        let current = adapter.open_current(&access, &resource).await.unwrap();
        assert_eq!(current.info().reference, written.info().reference);
    }
    let control = maintenance_control();
    control.stop_new_work.cancel();
    let request = maintenance_request(&fixture, &access, &index, 70_010).await;
    let base = adapter.maintenance_base(&access, &request).await.unwrap();
    let handler = Arc::new(adapter.handler(Some(request)));
    assert!(matches!(
        super::dataset::build_ann(base.dataset.clone(), &index, handler, &control).await,
        Err(super::DatasetError::Budget(VectorMaintenanceBudgetError::Stopped))
    ));
}

#[test]
fn maintenance_index_paths_reject_external_and_duplicate_layouts() {
    let id = uuid::Uuid::from_u128(1);
    for name in [
        "index.idx",
        "auxiliary.idx",
        "page_lookup.lance",
        "page_data.lance",
        "part_0_page_data.lance",
        "quantizer.idx",
    ] {
        super::files::validate_writable_relative_path(&format!("_indices/{id}/{name}")).unwrap();
    }
    super::files::validate_writable_relative_path("data/fragment_0-abc123.lance").unwrap();
    for name in [
        "../index.idx",
        "index.idx/extra",
        "http://host/index.idx",
        "bad%name.idx",
        "..",
        "",
    ] {
        assert!(super::files::validate_writable_relative_path(&format!("_indices/{id}/{name}")).is_err());
    }
    for bad_data in [
        "data/.lance",
        "data/../escape.lance",
        "data/sub/file.lance",
        "data/bad.name.lance",
    ] {
        assert!(super::files::validate_writable_relative_path(bad_data).is_err());
    }
    assert!(super::files::validate_writable_relative_path("_indices/00000000-0000-0000-0000-000000000000/index.idx").is_err());
}

#[tokio::test]
async fn maintenance_head_reads_large_object_metadata_with_small_memory_budget() {
    use crate::table_catalog::{VectorMaintenanceBudgets, VectorMaintenanceControl, VectorMaintenanceRuntimeConfig};
    use object_store_lance::{GetOptions, ObjectStore as _};
    use std::sync::atomic::Ordering;

    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects.clone(), dataset_access(), io_limits());
    let path = native_data_path(91);
    let body = Bytes::from(vec![1; 2 * 1024 * 1024]);
    let size = body.len() as u64;
    let put = store.put(&path, body.into()).await.unwrap();
    let config = VectorMaintenanceRuntimeConfig {
        memory_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
        ..Default::default()
    };
    store
        .set_maintenance_control(VectorMaintenanceControl::new(
            tokio_util::sync::CancellationToken::new(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(30),
            VectorMaintenanceBudgets::new(&config, None).unwrap(),
        ))
        .unwrap();

    let heads = objects.heads.load(Ordering::SeqCst);
    let gets = objects.gets.load(Ordering::SeqCst);
    let result = store.get_opts(&path, GetOptions::new().with_head(true)).await.unwrap();
    assert_eq!(result.meta.size, size);
    assert_eq!(result.meta.e_tag, put.e_tag);
    assert_eq!(result.meta.version, put.version);
    assert!(result.bytes().await.unwrap().is_empty());
    assert_eq!(objects.heads.load(Ordering::SeqCst), heads + 1);
    assert_eq!(objects.gets.load(Ordering::SeqCst), gets);
}

#[tokio::test]
async fn maintenance_budget_follows_cloned_read_buffers_and_open_streams() {
    use crate::table_catalog::*;
    let objects = Arc::new(TestManagedObjects::default());
    let store = super::object_store::ManagedObjectStore::new(objects, dataset_access(), io_limits());
    let path = native_data_path(90);
    store.put(&path, Bytes::from_static(b"controlled").into()).await.unwrap();
    let config = VectorMaintenanceRuntimeConfig {
        memory_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
        ..VectorMaintenanceRuntimeConfig::default()
    };
    let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
    let control = VectorMaintenanceControl::new(
        tokio_util::sync::CancellationToken::new(),
        tokio::time::Instant::now() + std::time::Duration::from_secs(30),
        budgets.clone(),
    );
    store.set_maintenance_control(control.clone()).unwrap();
    let retained = budgets.try_reserve_memory(1024 * 1024 - 65_536).unwrap();
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    let cloned = bytes.clone();
    drop(bytes);
    assert!(budgets.try_reserve_memory(65_536).is_err(), "last Bytes clone owns the reservation");
    drop(cloned);
    assert!(budgets.try_reserve_memory(65_536).is_ok());
    drop(retained);
    let first = store.get(&path).await.unwrap();
    let second = store.get(&path).await.unwrap();
    assert!(budgets.try_acquire_io().is_err(), "both open streams retain global I/O permits");
    control.stop_new_work.cancel();
    assert!(store.get(&path).await.is_err(), "cancellation stops fresh I/O admission");
    assert!(budgets.try_acquire_io().is_err());
    drop(first);
    assert!(budgets.try_acquire_io().is_ok());
    drop(second);
}

async fn compact_indexed_fixture(
    fixture: &CatalogFixture,
    adapter: &super::LanceManifestAdapter<crate::table_catalog::test_support::TestCatalogObjectBackend>,
    access: &crate::storage_api::vector::ManagedObjectAccess,
    index: &super::VectorIndexManifestSpec,
    id: u128,
) -> super::DatasetSnapshot<crate::table_catalog::test_support::TestCatalogObjectBackend> {
    use lance::index::DatasetIndexExt;
    let request = maintenance_request(fixture, access, index, id).await;
    let base = adapter.maintenance_base(access, &request).await.unwrap();
    let previous_indices = base.dataset.load_indices().await.unwrap();
    let options = super::dataset::compaction_options();
    let plan = lance::dataset::optimize::plan_compaction(&base.dataset, &options)
        .await
        .unwrap();
    assert!(plan.num_tasks() > 0);
    let mut results = Vec::new();
    for task in plan.compaction_tasks() {
        let result = task.execute(&base.dataset).await.unwrap();
        assert_eq!(result.read_version, base.info().manifest_version);
        results.push(result);
    }
    let expected = results.iter().map(|result| result.new_fragments.len() as u32).sum();
    let handler = adapter.compaction_handler(
        request,
        crate::table_catalog::CatalogCommitId::try_new(uuid::Uuid::from_u128(id + 1).to_string()).unwrap(),
        expected,
        maintenance_control(),
    );
    let mut working = adapter
        .open_for_compaction(base.info().manifest_version, handler.clone())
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
    let current_indices = working.load_indices().await.unwrap();
    assert_eq!(current_indices.len(), previous_indices.len());
    if let Some(previous) = previous_indices.first() {
        assert_ne!(current_indices[0].uuid, previous.uuid);
        assert_eq!(current_indices[0].name, previous.name);
    }
    adapter.committed_snapshot(working, handler.rewrite.get().unwrap()).unwrap()
}

async fn compaction_conflict_fixture(after_reserve: bool) {
    use crate::table_catalog::*;
    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 3).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let initial = adapter.open_current(&access, &resource).await.unwrap();
    let index = initial.info().index.clone();
    for (ordinal, key) in ["one", "two"].into_iter().enumerate() {
        let request = maintenance_request(&fixture, &access, &index, 80_001 + ordinal as u128).await;
        adapter
            .put_vectors(&access, request, &[dataset_record(key, [1.0, 2.0, 3.0], None)])
            .await
            .unwrap();
    }
    let request = maintenance_request(&fixture, &access, &index, 80_003).await;
    let base = adapter.maintenance_base(&access, &request).await.unwrap();
    let options = super::dataset::compaction_options();
    let plan = lance::dataset::optimize::plan_compaction(&base.dataset, &options)
        .await
        .unwrap();
    let mut results = Vec::new();
    for task in plan.compaction_tasks() {
        results.push(task.execute(&base.dataset).await.unwrap());
    }
    let outputs = results
        .iter()
        .flat_map(|result| {
            result.new_fragments.iter().flat_map(|fragment| {
                fragment
                    .files
                    .iter()
                    .map(|file| format!("{}data/{}", resource.dataset_prefix(), file.path))
            })
        })
        .collect::<Vec<_>>();
    assert!(!outputs.is_empty());
    let count = results.iter().map(|result| result.new_fragments.len() as u32).sum();
    let handler = adapter.compaction_handler(
        request,
        CatalogCommitId::try_new(uuid::Uuid::from_u128(80_004).to_string()).unwrap(),
        count,
        maintenance_control(),
    );
    let mut working = adapter
        .open_for_compaction(base.info().manifest_version, handler.clone())
        .await
        .unwrap();
    if after_reserve {
        let pause = handler.pause_after_reserve();
        let mut compaction = Box::pin(lance::dataset::optimize::commit_compaction(
            &mut working,
            results,
            Arc::new(lance::dataset::index::DatasetIndexRemapperOptions::default()),
            &options,
        ));
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::select! { result = &mut compaction => panic!("compaction returned before the reservation barrier: {result:?}"), _ = pause.entered.notified() => {} }
        }).await.expect("native reservation barrier timed out");
        let request = maintenance_request(&fixture, &access, &index, 80_005).await;
        adapter
            .put_vectors(&access, request, &[dataset_record("foreground", [4.0, 5.0, 6.0], None)])
            .await
            .unwrap();
        pause.release.notify_one();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(30), compaction)
                .await
                .expect("conflicted rewrite timed out")
                .is_err()
        );
        let reserved = adapter
            .open_committed_version(&access, &resource, NonZeroU64::new(base.info().manifest_version + 1).unwrap())
            .await
            .unwrap();
        assert_eq!(reserved.dataset.count_rows(None).await.unwrap(), 2);
    } else {
        let request = maintenance_request(&fixture, &access, &index, 80_005).await;
        adapter
            .put_vectors(&access, request, &[dataset_record("foreground", [4.0, 5.0, 6.0], None)])
            .await
            .unwrap();
        assert!(
            lance::dataset::optimize::commit_compaction(
                &mut working,
                results,
                Arc::new(lance::dataset::index::DatasetIndexRemapperOptions::default()),
                &options
            )
            .await
            .is_err()
        );
        assert!(adapter.native_delete_attempts() > 0, "native reservation failure requested cleanup");
    }
    let current = adapter.open_current(&access, &resource).await.unwrap();
    assert_eq!(current.dataset.count_rows(None).await.unwrap(), 3);
    let objects = fixture.backend.state.lock().await;
    for key in outputs {
        assert!(
            objects
                .objects
                .contains_key(&(access.bucket().storage_bucket_id().as_str().to_string(), key)),
            "native cleanup must retain exact produced files"
        );
    }
}

#[tokio::test]
async fn maintenance_compaction_conflict_before_reserve_retains_native_files() {
    compaction_conflict_fixture(false).await;
}

#[tokio::test]
async fn maintenance_compaction_conflict_between_stages_preserves_reservation() {
    compaction_conflict_fixture(true).await;
}

#[tokio::test]
async fn maintenance_restart_revalidates_exact_compaction_candidates() {
    use crate::table_catalog::*;
    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 3).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let index = adapter.open_current(&access, &resource).await.unwrap().info().index.clone();
    for (offset, key) in ["first", "second"].into_iter().enumerate() {
        let request = maintenance_request(&fixture, &access, &index, 91_001 + offset as u128).await;
        adapter
            .put_vectors(&access, request, &[dataset_record(key, [1.0, 2.0, 3.0], None)])
            .await
            .unwrap();
    }
    let absent = maintenance_request(&fixture, &access, &index, 91_003).await;
    assert!(
        adapter
            .prepare_existing_maintenance_candidate(absent)
            .await
            .unwrap()
            .is_none()
    );
    let reserved_request = maintenance_request(&fixture, &access, &index, 91_003).await;
    let request = maintenance_request(&fixture, &access, &index, 91_003).await;
    let base = adapter.maintenance_base(&access, &request).await.unwrap();
    let options = super::dataset::compaction_options();
    let plan = lance::dataset::optimize::plan_compaction(&base.dataset, &options)
        .await
        .unwrap();
    let mut results = Vec::new();
    for task in plan.compaction_tasks() {
        results.push(task.execute(&base.dataset).await.unwrap());
    }
    let count = results.iter().map(|result| result.new_fragments.len() as u32).sum();
    let handler = adapter.compaction_handler(
        request,
        CatalogCommitId::try_new(uuid::Uuid::from_u128(91_004).to_string()).unwrap(),
        count,
        maintenance_control(),
    );
    let pause = handler.pause_after_reserve();
    let mut working = adapter
        .open_for_compaction(base.info().manifest_version, handler.clone())
        .await
        .unwrap();
    let mut commit = Box::pin(lance::dataset::optimize::commit_compaction(
        &mut working,
        results,
        Arc::new(lance::dataset::index::DatasetIndexRemapperOptions::default()),
        &options,
    ));
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        tokio::select! { result = &mut commit => panic!("native commit bypassed reservation barrier: {result:?}"), _ = pause.entered.notified() => {} }
    }).await.expect("reservation barrier timed out");
    let mut rewrite_request = maintenance_request(&fixture, &access, &index, 91_004).await;
    rewrite_request.parts.operation = "rewrite".into();
    pause.release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(30), commit)
        .await
        .expect("native commit timed out")
        .unwrap();
    let before = fixture
        .store
        .read_catalog_head(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    let final_reference = adapter
        .open_current(&access, &resource)
        .await
        .unwrap()
        .info()
        .reference
        .clone();
    drop(working);
    drop(base);
    drop(handler);
    drop(adapter);

    let (restarted, access) = reopen_maintenance_adapter(&fixture).await;
    let reserved = restarted
        .prepare_existing_maintenance_candidate(reserved_request)
        .await
        .unwrap()
        .expect("exact reservation candidate");
    let rewrite = restarted
        .prepare_existing_maintenance_candidate(rewrite_request)
        .await
        .unwrap()
        .expect("exact rewrite candidate");
    assert_ne!(reserved.commit_id(), rewrite.commit_id());
    assert_eq!(rewrite.candidate_metadata(), &final_reference);
    assert_eq!(reserved.format_descriptor().format_version(), 2);
    assert_eq!(rewrite.format_descriptor().format_version(), 2);
    let after = fixture
        .store
        .read_catalog_head(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        before.expected_head(),
        after.expected_head(),
        "recovery parsing cannot reserve fragment IDs again"
    );
    assert_eq!(
        restarted
            .open_current(&access, &resource)
            .await
            .unwrap()
            .dataset
            .count_rows(None)
            .await
            .unwrap(),
        2
    );
}

#[tokio::test]
async fn maintenance_catalog_recovery_preserves_v1_and_rejects_changed_body() {
    use crate::table_catalog::*;
    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 3).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let index = adapter.open_current(&access, &resource).await.unwrap().info().index.clone();
    let recovery = maintenance_request(&fixture, &access, &index, 92_001).await;
    let request = maintenance_request(&fixture, &access, &index, 92_001).await;
    adapter
        .put_vectors(&access, request, &[dataset_record("original", [1.0, 2.0, 3.0], None)])
        .await
        .unwrap();
    let head = fixture
        .store
        .read_catalog_head(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head.format_descriptor().format_version(), 1);
    drop(adapter);
    let (restarted, access) = reopen_maintenance_adapter(&fixture).await;
    let prepared = restarted
        .prepare_exact_catalog_candidate(recovery, head.metadata(), head.format_descriptor())
        .await
        .unwrap();
    assert_eq!(prepared.candidate_metadata(), head.metadata());
    assert_eq!(prepared.format_descriptor(), head.format_descriptor());
    let unchanged = maintenance_request(&fixture, &access, &index, 92_002).await;
    let preserved = restarted
        .prepare_exact_catalog_candidate(unchanged, head.metadata(), head.format_descriptor())
        .await
        .unwrap();
    assert_eq!(
        preserved.candidate_metadata(),
        head.metadata(),
        "metadata mutation keeps the original Dataset candidate"
    );
    let after = fixture
        .store
        .read_catalog_head(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head.expected_head(), after.expected_head());
    let invalid = maintenance_request(&fixture, &access, &index, 92_003).await;
    {
        let mut objects = fixture.backend.state.lock().await;
        let original = objects
            .objects
            .get_mut(&(resource.storage_bucket_id().into(), head.metadata().object_key().as_str().into()))
            .unwrap();
        original.body_revision = Some(uuid::Uuid::from_u128(92_004));
        original.data[0] ^= 1;
    }
    assert!(
        restarted
            .prepare_exact_catalog_candidate(invalid, head.metadata(), head.format_descriptor())
            .await
            .is_err()
    );
    let unchanged = fixture
        .store
        .read_catalog_head(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        head.expected_head(),
        unchanged.expected_head(),
        "recovery validation never publishes a replacement body"
    );
}

struct TestPublicationAdmission {
    resource: crate::table_catalog::CatalogResourceIdentity,
    pause_at: usize,
    allowed: std::sync::atomic::AtomicBool,
    candidates: tokio::sync::Mutex<Vec<crate::table_catalog::CatalogMetadataRef>>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl super::MaintenancePublicationAuthorizer for TestPublicationAdmission {
    async fn authorize(
        &self,
        resource: &crate::table_catalog::CatalogResourceIdentity,
        candidate: &crate::table_catalog::CatalogMetadataRef,
    ) -> Result<(), LanceManifestError> {
        assert_eq!(resource, &self.resource);
        let count = {
            let mut candidates = self.candidates.lock().await;
            candidates.push(candidate.clone());
            candidates.len()
        };
        if count == self.pause_at {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if !self.allowed.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(LanceManifestError::Storage {
                operation: "test current publication authority",
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "publication permission revoked",
                )),
            });
        }
        Ok(())
    }
}

async fn maintenance_publication_admission_fixture(revoked_stage: Option<usize>) {
    use crate::table_catalog::*;
    let (fixture, foreground, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 3).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let index = foreground
        .open_current(&access, &resource)
        .await
        .unwrap()
        .info()
        .index
        .clone();
    for (offset, key) in ["first", "second"].into_iter().enumerate() {
        let request = maintenance_request(&fixture, &access, &index, 93_001 + offset as u128).await;
        foreground
            .put_vectors(&access, request, &[dataset_record(key, [1.0, 2.0, 3.0], None)])
            .await
            .unwrap();
    }
    let before = fixture
        .store
        .read_catalog_head(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    drop(foreground);
    let authorizer = Arc::new(TestPublicationAdmission {
        resource: resource.clone(),
        pause_at: revoked_stage.unwrap_or(usize::MAX),
        allowed: std::sync::atomic::AtomicBool::new(true),
        candidates: tokio::sync::Mutex::new(Vec::new()),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let (adapter, access) = reopen_maintenance_adapter(&fixture).await;
    let adapter = if revoked_stage.is_some() {
        adapter.with_maintenance_publication_authorizer(authorizer.clone()).unwrap()
    } else {
        adapter
    };
    let control = maintenance_control();
    let adapter = adapter.with_maintenance_control(control.clone()).unwrap();
    let request = maintenance_request(&fixture, &access, &index, 93_003).await;
    let first_candidate = adapter.maintenance_stage_candidate_key(&request).unwrap();
    let base = adapter.maintenance_base(&access, &request).await.unwrap();
    let options = super::dataset::compaction_options();
    let plan = lance::dataset::optimize::plan_compaction(&base.dataset, &options)
        .await
        .unwrap();
    let mut results = Vec::new();
    for task in plan.compaction_tasks() {
        results.push(task.execute(&base.dataset).await.unwrap());
    }
    let count = results.iter().map(|result| result.new_fragments.len() as u32).sum();
    let handler = adapter.compaction_handler(
        request,
        CatalogCommitId::try_new(uuid::Uuid::from_u128(93_004).to_string()).unwrap(),
        count,
        control,
    );
    let mut working = adapter
        .open_for_compaction(base.info().manifest_version, handler)
        .await
        .unwrap();
    let mut commit = Box::pin(lance::dataset::optimize::commit_compaction(
        &mut working,
        results,
        Arc::new(lance::dataset::index::DatasetIndexRemapperOptions::default()),
        &options,
    ));
    if let Some(stage) = revoked_stage {
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::select! { result = &mut commit => panic!("publication did not reach authorization: {result:?}"), _ = authorizer.entered.notified() => {} }
        }).await.expect("publication admission barrier timed out");
        let candidates = authorizer.candidates.lock().await;
        assert_eq!(candidates.len(), stage);
        let state = fixture.backend.state.lock().await;
        let candidate = candidates.last().unwrap();
        let stored = state
            .objects
            .get(&(resource.storage_bucket_id().into(), candidate.object_key().as_str().into()))
            .expect("candidate exists before authorization recheck");
        assert_eq!(CatalogContentSha256::digest(&stored.data), candidate.content_sha256());
        assert_eq!(stored.body_revision, candidate.body_revision().map(|value| value.as_uuid()));
        drop(state);
        drop(candidates);
        authorizer.allowed.store(false, std::sync::atomic::Ordering::SeqCst);
        authorizer.release.notify_one();
    }
    let error = tokio::time::timeout(std::time::Duration::from_secs(30), commit)
        .await
        .expect("denied publication timed out")
        .expect_err("maintenance publication must be denied");
    let mut source: &(dyn std::error::Error + 'static) = &error;
    let mut denied = false;
    let mut missing_authorizer = false;
    loop {
        denied |= source
            .downcast_ref::<std::io::Error>()
            .is_some_and(|error| error.kind() == std::io::ErrorKind::PermissionDenied);
        missing_authorizer |= matches!(
            source.downcast_ref::<LanceManifestError>(),
            Some(LanceManifestError::ResourceMismatch {
                reason: "maintenance publication requires current write authorization"
            })
        );
        let Some(next) = source.source() else {
            break;
        };
        source = next;
    }
    if revoked_stage.is_some() {
        assert!(denied, "the original authorization error must remain in the source chain: {error:?}");
    } else {
        assert!(
            missing_authorizer,
            "the missing maintenance authorizer must reject publication: {error:?}"
        );
    }
    let after = fixture
        .store
        .read_catalog_head(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    let candidates = authorizer.candidates.lock().await;
    if revoked_stage == Some(2) {
        assert_eq!(after.metadata(), &candidates[0], "only the authorized reservation may publish");
        assert_eq!(after.expected_head().generation().get(), before.expected_head().generation().get() + 1);
    } else {
        assert_eq!(
            after.expected_head(),
            before.expected_head(),
            "denied reservation must preserve the original head"
        );
    }
    let state = fixture.backend.state.lock().await;
    assert!(
        state
            .objects
            .contains_key(&(resource.storage_bucket_id().into(), first_candidate.as_str().into()))
    );
    for candidate in candidates.iter() {
        let stored = state
            .objects
            .get(&(resource.storage_bucket_id().into(), candidate.object_key().as_str().into()))
            .expect("denied candidate remains recoverable");
        assert_eq!(CatalogContentSha256::digest(&stored.data), candidate.content_sha256());
    }
}

#[tokio::test]
async fn maintenance_publication_rechecks_write_permission_after_candidate() {
    maintenance_publication_admission_fixture(Some(1)).await;
}

#[tokio::test]
async fn maintenance_compaction_rechecks_write_permission_before_rewrite() {
    maintenance_publication_admission_fixture(Some(2)).await;
}

#[tokio::test]
async fn maintenance_publication_requires_an_authorizer() {
    maintenance_publication_admission_fixture(None).await;
}

#[tokio::test]
async fn d02_engine_catch_up_returns_definite_conflict_for_the_original_computation_base() {
    use super::dataset;
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let stale_request = fixture.request(701).await;
    let stale_base = fixture
        .adapter
        .write_base(&access, &stale_request)
        .await
        .expect("open B's original base");
    assert!(
        stale_base
            .get(&["same".into()], all_vector_fields())
            .await
            .unwrap()
            .is_empty()
    );
    let winner = fixture
        .adapter
        .put_vectors(&access, fixture.request(702).await, &[dataset_record("same", [1.0, 0.0, 0.0], None)])
        .await
        .expect("A publishes from the same absent-key base");
    assert_eq!(winner.info().manifest_version, stale_base.info().manifest_version + 1);
    let handler = Arc::new(fixture.adapter.handler(Some(stale_request)));
    let batch = dataset::record_batch(&[dataset_record("same", [0.0, 1.0, 0.0], None)], &index_spec()).unwrap();
    // Use the original engine with B's already opened base after A has committed.
    let error = match dataset::put(stale_base.dataset.clone(), batch, handler).await {
        Ok(_) => panic!("B published without recomputing the same-key merge"),
        Err(error) => error,
    };
    assert!(
        matches!(error, dataset::DatasetError::Engine(lance_core::Error::CommitConflict { .. })),
        "expected the original typed conflict, received {error:?}"
    );
    assert!(error.is_definite_conflict());
    let current = fixture.adapter.open_current(&access, &resource_identity()).await.unwrap();
    assert_eq!(current.info().reference, winner.info().reference);
    let rows = current.get(&["same".into()], all_vector_fields()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].data, Some(vec![1.0, 0.0, 0.0]));
}

#[tokio::test]
async fn d02_service_recomputes_same_absent_key_after_engine_catch_up() {
    use crate::vector::{
        protocol::{Request, dto},
        service::VectorExecution,
    };
    use std::{sync::atomic::Ordering, time::Duration};
    let fixture = catalog_fixture().await;
    let creation = service_request(&fixture);
    let service = index_service(&fixture);
    service.execute(&creation).await.expect("create the shared empty Dataset");
    let namespace = crate::table_catalog::Namespace::parse("indexes").unwrap();
    let (guard, entry) = fixture
        .store
        .begin_vector_operation(&creation.bucket, &namespace, &creation.name)
        .await
        .unwrap();
    let initial = entry.head().expected_head();
    drop(guard);
    let put = |value: [f32; 3]| {
        Request::PutVectors(dto::PutVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            vectors: vec![dto::PutInputVector {
                key: "same".into(),
                data: dto::VectorData { float32: value.into() },
                metadata: None,
            }],
        })
    };
    let mut a = creation.clone();
    a.request = put([1.0, 0.0, 0.0]);
    let mut b = creation.clone();
    b.request = put([0.0, 1.0, 0.0]);
    b.managed_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pause = fixture
        .backend
        .pause_next_read(
            creation.bucket.storage_bucket_id().as_str(),
            initial.metadata().expect("initial manifest").object_key().as_str(),
        )
        .await;
    let mut delayed = Box::pin(service.execute(&b));
    tokio::select! {
        result = &mut delayed => panic!("B returned before its original manifest read: {:?}", result.err()),
        entered = tokio::time::timeout(Duration::from_secs(10), pause.wait_started()) => {
            entered.expect("B captures its original immutable manifest bytes");
        }
    }
    service.execute(&a).await.expect("A publishes the initially absent key");
    let (guard, winner) = fixture
        .store
        .begin_vector_operation(&creation.bucket, &namespace, &creation.name)
        .await
        .unwrap();
    assert!(winner.head().expected_head().generation().get() > initial.generation().get());
    drop(guard);
    pause.release();
    tokio::time::timeout(Duration::from_secs(30), &mut delayed)
        .await
        .expect("bounded B completion")
        .expect("B rereads the head and repeats the key merge");
    drop(delayed);
    assert_eq!(b.managed_calls.load(Ordering::SeqCst), 2, "B must open a new bound Dataset attempt");
    let (guard, completed) = fixture
        .store
        .begin_vector_operation(&creation.bucket, &namespace, &creation.name)
        .await
        .unwrap();
    assert!(completed.head().expected_head().generation().get() > winner.head().expected_head().generation().get());
    drop(guard);
    let mut read = creation.clone();
    read.request = Request::QueryVectors(dto::QueryVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        top_k: 10,
        query_vector: dto::VectorData {
            float32: vec![0.0, 1.0, 0.0],
        },
        filter: None,
        query_mode: Some(dto::IndexMode::Enhanced),
        return_metadata: Some(true),
        return_distance: Some(true),
        next_token: None,
    });
    let VectorExecution::QueryVectors(result) = service.execute(&read).await.unwrap() else {
        panic!("expected actual QueryVectors result")
    };
    assert_eq!(result.candidates.len(), 1, "same-key merge must leave exactly one row");
    assert_eq!(result.candidates[0].key, "same");
    let rows = result.snapshot.get(&["same".into()], all_vector_fields()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].data, Some(vec![0.0, 1.0, 0.0]));
}

#[tokio::test]
async fn d02_unchanged_head_keeps_manifest_version_mismatch() {
    use lance_table::io::commit::{CommitError, CommitHandler, ManifestNamingScheme};
    let fixture = catalog_fixture().await;
    let request = fixture.request(703).await;
    let handler = fixture.adapter.handler(Some(request));
    let mut manifest = empty_manifest(dimension(), 99, HashMap::new()).unwrap();
    let base = Path::from(resource_identity().dataset_prefix().trim_end_matches('/'));
    let error = handler
        .commit(
            &mut manifest,
            None,
            &base,
            &ObjectStore::memory(),
            write_manifest_file_to_path,
            ManifestNamingScheme::V2,
            None,
        )
        .await
        .expect_err("invalid engine version must remain an error");
    let CommitError::OtherError(error) = error else {
        panic!("unchanged head was classified as a conflict")
    };
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    let mut original = false;
    while let Some(error) = source {
        if matches!(
            error.downcast_ref::<LanceManifestError>(),
            Some(LanceManifestError::VersionMismatch { expected: 2, actual: 99 })
        ) {
            original = true;
        }
        source = error.source();
    }
    assert!(original, "original manifest version error was not retained: {error:?}");
}

#[tokio::test]
async fn d02_delete_rejects_changed_computation_base_before_publication() {
    let fixture = catalog_fixture().await;
    let access = managed_access();
    fixture
        .adapter
        .put_vectors(&access, fixture.request(711).await, &[dataset_record("same", [1.0, 0.0, 0.0], None)])
        .await
        .expect("seed the key in the original delete base");
    let request = fixture.request(712).await;
    let stale = fixture
        .adapter
        .write_base(&access, &request)
        .await
        .expect("open the original delete base");
    let winner = fixture
        .adapter
        .put_vectors(&access, fixture.request(713).await, &[dataset_record("same", [0.0, 1.0, 0.0], None)])
        .await
        .expect("publish the competing key update");
    let handler = Arc::new(fixture.adapter.handler(Some(request)));
    let error = super::dataset::delete(stale.dataset.clone(), &["same".into()], handler)
        .await
        .expect_err("the original delete must be recomputed from the changed base");
    assert!(
        matches!(error, super::DatasetError::Engine(lance_core::Error::CommitConflict { .. })),
        "the history reader must return the original typed conflict: {error:?}"
    );
    assert!(error.is_definite_conflict());
    let current = fixture
        .adapter
        .open_current(&access, &resource_identity())
        .await
        .expect("read the winning head");
    assert_eq!(current.info().reference, winner.info().reference);
    let rows = current
        .get(&["same".into()], all_vector_fields())
        .await
        .expect("read the retained winning row");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].data, Some(vec![0.0, 1.0, 0.0]));
}

#[tokio::test]
async fn d02_unknown_publication_retains_written_head_and_candidates() {
    use lance_table::io::commit::CommitHandler;
    use std::time::Duration;

    let fixture = catalog_fixture().await;
    let access = managed_access();
    let request = fixture.request(721).await;
    let original = fixture
        .adapter
        .open_current(&access, &resource_identity())
        .await
        .expect("read the original head");
    assert!(
        fixture.adapter.handler(None).is_version_not_found_definitive(),
        "clean Catalog head reads make missing target version definitive while read errors remain unknown"
    );
    let (catalog_key, original_entry) = {
        let state = fixture.backend.state.lock().await;
        let entries = state
            .objects
            .iter()
            .filter_map(|(key, record)| {
                let entry = serde_json::from_slice::<crate::table_catalog::TableEntry>(&record.data).ok()?;
                (entry.table_id == resource_identity().table_id().as_str() && entry.table == "index.v1")
                    .then(|| (key.clone(), entry))
            })
            .collect::<Vec<_>>();
        assert_eq!(entries.len(), 1, "identify the original authoritative Catalog entry");
        entries.into_iter().next().expect("the exact Catalog entry exists")
    };
    fixture.backend.fail_after_next_put(&catalog_key.0, &catalog_key.1).await;
    let pause = fixture.backend.pause_next_put(&catalog_key.0, &catalog_key.1).await;
    let records = [dataset_record("same", [0.0, 1.0, 0.0], None)];
    let mut operation = Box::pin(fixture.adapter.put_vectors(&access, request, &records));
    tokio::select! {
        result = &mut operation => panic!("publication returned before the original head write: {:?}", result.err()),
        entered = tokio::time::timeout(Duration::from_secs(10), pause.wait_started()) => {
            entered.expect("the original Catalog head write was invoked");
        }
    }
    let (head_attempt, candidates) = {
        let mut state = fixture.backend.state.lock().await;
        let next_read = state.read_attempts.get(&catalog_key).copied().unwrap_or_default() + 1;
        state
            .fail_read_attempts
            .entry(catalog_key.clone())
            .or_default()
            .extend(next_read..next_read + 32);
        let head_attempt = *state
            .put_attempts
            .get(&catalog_key)
            .expect("the actual head write attempt is retained");
        let candidates = state
            .objects
            .iter()
            .filter(|((bucket, key), _)| {
                bucket == access.bucket().storage_bucket_id().as_str() && key.starts_with(&resource_identity().dataset_prefix())
            })
            .map(|(key, record)| (key.clone(), record.clone()))
            .collect::<Vec<_>>();
        assert!(!candidates.is_empty(), "the original engine created physical candidates");
        (head_attempt, candidates)
    };
    pause.release();
    let error = match tokio::time::timeout(Duration::from_secs(30), &mut operation)
        .await
        .expect("bounded completion of the original uncertain publication")
    {
        Ok(_) => panic!("a written head with failed verification must remain unknown"),
        Err(error) => error,
    };
    drop(operation);
    assert!(
        matches!(&error, super::DatasetError::Engine(source) if source.is_commit_status_unknown()),
        "the original engine must preserve unknown publication: {error:?}"
    );
    assert!(
        !error.is_definite_conflict(),
        "a possible publication must not request a new Service attempt"
    );
    {
        let mut state = fixture.backend.state.lock().await;
        assert_eq!(
            state.put_attempts.get(&catalog_key),
            Some(&head_attempt),
            "the original write was not retried"
        );
        assert!(state.fail_after_put_attempts[&catalog_key].contains(&head_attempt));
        let written: crate::table_catalog::TableEntry =
            serde_json::from_slice(&state.objects[&catalog_key].data).expect("decode the physically written original head");
        assert!(written.generation > original_entry.generation);
        assert_ne!(written.metadata_location, original_entry.metadata_location);
        for (key, record) in candidates {
            assert_eq!(
                state.objects.get(&key),
                Some(&record),
                "unknown publication must retain candidate {key:?}"
            );
        }
        state.fail_read_attempts.remove(&catalog_key);
    }
    let committed = fixture
        .adapter
        .open_current(&access, &resource_identity())
        .await
        .expect("read the actual published head");
    assert_eq!(committed.info().manifest_version, original.info().manifest_version + 1);
    let rows = committed
        .get(&["same".into()], all_vector_fields())
        .await
        .expect("read the actual published vector");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].data, Some(vec![0.0, 1.0, 0.0]));
}

#[tokio::test]
async fn idempotent_delete_vectors_on_missing_keys_creates_no_manifest_or_commit_log() {
    use crate::table_catalog::TableCatalogObjectBackend;
    let fixture = catalog_fixture().await;
    let access = managed_access();
    let bucket = access.bucket().storage_bucket_id().as_str();

    // Empty index: deleting absent keys must not publish a new manifest or object.
    let initial = fixture
        .adapter
        .commit_empty_index(&access, fixture.request(95_001).await)
        .await
        .unwrap();
    let objects_before = fixture.backend.list_objects(bucket, "").await.unwrap();
    let deleted_empty = fixture
        .adapter
        .delete_vectors(&access, fixture.request(95_002).await, &["missing-a".into(), "missing-b".into()])
        .await
        .unwrap();
    assert_eq!(deleted_empty.info().manifest_version, initial.manifest_version);
    assert_eq!(deleted_empty.info().reference, initial.reference);
    assert_eq!(fixture.backend.list_objects(bucket, "").await.unwrap(), objects_before);

    // Populated index: deleting absent keys preserves head, while deleting a real key commits once.
    let written = fixture
        .adapter
        .put_vectors(
            &access,
            fixture.request(95_003).await,
            &[dataset_record("present", [1.0, 2.0, 3.0], None)],
        )
        .await
        .unwrap();
    let objects_after_put = fixture.backend.list_objects(bucket, "").await.unwrap();
    let unchanged = fixture
        .adapter
        .delete_vectors(&access, fixture.request(95_004).await, &["still-missing".into()])
        .await
        .unwrap();
    assert_eq!(unchanged.info().manifest_version, written.info().manifest_version);
    assert_eq!(unchanged.info().reference, written.info().reference);
    assert_eq!(fixture.backend.list_objects(bucket, "").await.unwrap(), objects_after_put);

    let removed = fixture
        .adapter
        .delete_vectors(&access, fixture.request(95_005).await, &["present".into()])
        .await
        .unwrap();
    assert_eq!(removed.info().manifest_version, written.info().manifest_version + 1);
    assert_eq!(removed.dataset.count_rows(None).await.unwrap(), 0);
}

#[tokio::test]
async fn shared_session_caches_and_committed_opens_avoid_ann_redownloads_and_full_rescans() {
    use crate::table_catalog::*;
    use std::num::NonZeroUsize;
    let shared_cache = Arc::new(super::LanceNumericProofCache::default());
    assert!(
        !shared_cache.has_initialized_session_caches(),
        "default LanceNumericProofCache must not pre-allocate session caches on idle S3/Tables nodes"
    );
    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 8).await;
    let adapter = adapter.with_numeric_proof_cache(shared_cache.clone()).unwrap();
    assert!(shared_cache.has_initialized_session_caches());
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let index = adapter.open_current(&access, &resource).await.unwrap().info().index.clone();
    let records = ann_records(1024, 8);
    let request = maintenance_request(&fixture, &access, &index, 96_001).await;
    adapter.put_vectors(&access, request, &records).await.unwrap();

    let request = maintenance_request(&fixture, &access, &index, 96_002).await;
    let base = adapter.maintenance_base(&access, &request).await.unwrap();
    let handler = Arc::new(adapter.handler(Some(request)));
    let built = super::dataset::build_ann(base.dataset.clone(), &index, handler.clone(), &maintenance_control())
        .await
        .unwrap()
        .expect("ANN built for 1024x8");
    let indexed = adapter.committed_snapshot(built, &handler).unwrap();

    let bucket = resource.storage_bucket_id().to_string();
    let index_keys: Vec<String> = {
        let state = fixture.backend.state.lock().await;
        state
            .objects
            .keys()
            .filter(|(b, key)| b == &bucket && key.contains("/_indices/"))
            .map(|(_, key)| key.clone())
            .collect()
    };
    assert!(!index_keys.is_empty());

    let sum_reads = |state: &crate::table_catalog::test_support::TestCatalogObjectState, keys: &[String]| -> usize {
        keys.iter()
            .map(|k| state.read_attempts.get(&(bucket.clone(), k.clone())).copied().unwrap_or(0))
            .sum()
    };

    // 1. Opening committed head and executing GetVectors must perform ZERO reads on `_indices/*`.
    let before_open = {
        let state = fixture.backend.state.lock().await;
        sum_reads(&state, &index_keys)
    };
    let (second_adapter, second_access) = reopen_maintenance_adapter(&fixture).await;
    let second_adapter = second_adapter.with_numeric_proof_cache(shared_cache.clone()).unwrap();
    let reopened = second_adapter.open_current(&second_access, &resource).await.unwrap();
    let fetched = reopened.get(&[records[0].key.clone()], all_vector_fields()).await.unwrap();
    assert_eq!(fetched.len(), 1);
    let after_open = {
        let state = fixture.backend.state.lock().await;
        sum_reads(&state, &index_keys)
    };
    assert_eq!(after_open, before_open, "committed open + GetVectors must not download ANN index files");

    // 2. First query populates shared Session cache + numeric proof cache; a fresh adapter sharing
    // `LanceNumericProofCache` serves the identical query with zero additional `_indices/*` reads!
    let query = &records[42].data;
    let matches_first = indexed
        .query_matches(query, NonZeroUsize::new(5).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(matches_first[0].key, records[42].key);
    assert_eq!(indexed.ann_completions(), 1);
    let after_first_query = {
        let state = fixture.backend.state.lock().await;
        sum_reads(&state, &index_keys)
    };

    let (third_adapter, third_access) = reopen_maintenance_adapter(&fixture).await;
    let third_adapter = third_adapter.with_numeric_proof_cache(shared_cache.clone()).unwrap();
    let third_snapshot = third_adapter.open_current(&third_access, &resource).await.unwrap();
    let matches_cached = third_snapshot
        .query_matches(query, NonZeroUsize::new(5).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(matches_cached, matches_first);
    assert_eq!(third_snapshot.ann_completions(), 1);
    let after_cached_query = {
        let state = fixture.backend.state.lock().await;
        sum_reads(&state, &index_keys)
    };
    assert_eq!(
        after_cached_query, after_first_query,
        "shared LanceNumericProofCache must cache ANN index pages across request adapters"
    );

    // 3. Appending a new vector must NOT download `_indices/*` during PutVectors, and subsequent
    // QueryVectors uses base_index_proofs + unindexed-delta check without re-walking old manifests!
    let covered_manifest = indexed.info().reference.object_key().as_str().to_string();
    let mut delta = records[42].clone();
    delta.key = "delta-nearest".into();
    let append_req = maintenance_request(&fixture, &third_access, &index, 96_003).await;
    let before_put_index_reads = {
        let state = fixture.backend.state.lock().await;
        sum_reads(&state, &index_keys)
    };
    let appended = third_adapter.put_vectors(&third_access, append_req, &[delta]).await.unwrap();
    let after_put_index_reads = {
        let state = fixture.backend.state.lock().await;
        sum_reads(&state, &index_keys)
    };
    assert_eq!(
        after_put_index_reads, before_put_index_reads,
        "PutVectors must not re-download unchanged ANN index"
    );

    let manifest_reads_before = {
        let state = fixture.backend.state.lock().await;
        state
            .read_attempts
            .get(&(bucket.clone(), covered_manifest.clone()))
            .copied()
            .unwrap_or(0)
    };
    let delta_matches = appended
        .query_matches(query, NonZeroUsize::new(5).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(delta_matches[0].key, "delta-nearest");
    let manifest_reads_after = {
        let state = fixture.backend.state.lock().await;
        state
            .read_attempts
            .get(&(bucket.clone(), covered_manifest))
            .copied()
            .unwrap_or(0)
    };
    assert_eq!(
        manifest_reads_after, manifest_reads_before,
        "post-append query must reuse base_index_proofs without re-reading historical CreateIndex manifests"
    );
}

#[tokio::test]
async fn maintenance_compaction_progresses_past_full_65536_row_first_fragment_and_ann_boundary() {
    use crate::table_catalog::*;
    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 1).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let index = adapter.open_current(&access, &resource).await.unwrap().info().index.clone();

    // Fragment 0: full 65,536 rows.
    let full_fragment: Vec<_> = (0..65_536)
        .map(|row| super::VectorRecord {
            key: format!("f0-{row:05}"),
            data: vec![row as f32 * 0.001],
            metadata: None,
        })
        .collect();
    let req0 = maintenance_request(&fixture, &access, &index, 97_001).await;
    adapter.put_vectors(&access, req0, &full_fragment).await.unwrap();

    // Single 65,536-row fragment with zero deletions has no work (not Budget::Unavailable).
    let req_check = maintenance_request(&fixture, &access, &index, 97_002).await;
    let single_base = adapter.maintenance_base(&access, &req_check).await.unwrap();
    assert_eq!(single_base.dataset.get_fragments().len(), 1);
    assert!(
        super::commit::plan_bounded_compaction_task(&single_base.dataset)
            .await
            .unwrap()
            .is_none()
    );

    // Append two small fragments (fragments 1 and 2, 16 rows each).
    for (ordinal, prefix) in ["f1", "f2"].into_iter().enumerate() {
        let small: Vec<_> = (0..16)
            .map(|row| super::VectorRecord {
                key: format!("{prefix}-{row:02}"),
                data: vec![1.0],
                metadata: None,
            })
            .collect();
        let req = maintenance_request(&fixture, &access, &index, 97_003 + ordinal as u128).await;
        adapter.put_vectors(&access, req, &small).await.unwrap();
    }

    let req_compact = maintenance_request(&fixture, &access, &index, 97_010).await;
    let base = adapter.maintenance_base(&access, &req_compact).await.unwrap();
    assert_eq!(base.dataset.get_fragments().len(), 3);
    let task = super::commit::plan_bounded_compaction_task(&base.dataset)
        .await
        .unwrap()
        .expect("fragments 1 and 2 must be planned despite full fragment 0");
    assert_eq!(task.task.fragments.len(), 2);
    let rewrite = task.execute(&base.dataset).await.unwrap();
    let expected_fragments = rewrite.new_fragments.len() as u32;
    let handler = adapter.compaction_handler(
        req_compact,
        CatalogCommitId::try_new(uuid::Uuid::from_u128(97_011).to_string()).unwrap(),
        expected_fragments,
        maintenance_control(),
    );
    let mut working = adapter
        .open_for_compaction(base.info().manifest_version, handler.clone())
        .await
        .unwrap();
    lance::dataset::optimize::commit_compaction(
        &mut working,
        vec![rewrite],
        Arc::new(lance::dataset::index::DatasetIndexRemapperOptions::default()),
        &super::dataset::compaction_options(),
    )
    .await
    .unwrap();
    let compacted = adapter.committed_snapshot(working, handler.rewrite.get().unwrap()).unwrap();
    assert_eq!(compacted.dataset.get_fragments().len(), 2);
    assert_eq!(compacted.dataset.count_rows(None).await.unwrap(), 65_536 + 32);

    // Oversized pair (two 40,000-row fragments > 65,536 max_source_rows) must report Budget(Unavailable).
    let (fixture2, adapter2, access2) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 1).await;
    let resource2 =
        CatalogResourceIdentity::try_new(access2.bucket().clone(), access2.table_id().clone(), CatalogFormat::Lance).unwrap();
    let index2 = adapter2
        .open_current(&access2, &resource2)
        .await
        .unwrap()
        .info()
        .index
        .clone();
    for (ordinal, prefix) in ["big0", "big1"].into_iter().enumerate() {
        let chunk: Vec<_> = (0..40_000)
            .map(|row| super::VectorRecord {
                key: format!("{prefix}-{row:05}"),
                data: vec![1.0],
                metadata: None,
            })
            .collect();
        let req = maintenance_request(&fixture2, &access2, &index2, 97_100 + ordinal as u128).await;
        adapter2.put_vectors(&access2, req, &chunk).await.unwrap();
    }
    let req_over = maintenance_request(&fixture2, &access2, &index2, 97_110).await;
    let over_base = adapter2.maintenance_base(&access2, &req_over).await.unwrap();
    assert!(matches!(
        super::commit::plan_bounded_compaction_task(&over_base.dataset).await,
        Err(VectorMaintenanceExecutionError::Budget(VectorMaintenanceBudgetError::Unavailable))
    ));
}

#[tokio::test]
async fn collect_references_deduplicates_shared_files_and_rejects_competing_revisions() {
    use crate::table_catalog::*;
    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 3).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let index = adapter.open_current(&access, &resource).await.unwrap().info().index.clone();
    for ordinal in 0..4 {
        let req = maintenance_request(&fixture, &access, &index, 98_001 + ordinal as u128).await;
        adapter
            .put_vectors(&access, req, &[dataset_record(&format!("k-{ordinal}"), [1.0, 2.0, 3.0], None)])
            .await
            .unwrap();
    }
    let head = fixture
        .store
        .read_catalog_head(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    let bucket = resource.storage_bucket_id().to_string();
    let data_keys: Vec<String> = {
        let state = fixture.backend.state.lock().await;
        state
            .objects
            .keys()
            .filter(|(b, key)| b == &bucket && key.contains("/data/"))
            .map(|(_, key)| key.clone())
            .collect()
    };
    assert_eq!(data_keys.len(), 4);
    let reads_before: HashMap<String, usize> = {
        let state = fixture.backend.state.lock().await;
        data_keys
            .iter()
            .map(|k| (k.clone(), state.read_attempts.get(&(bucket.clone(), k.clone())).copied().unwrap_or(0)))
            .collect()
    };
    let closure = adapter
        .collect_references(head.metadata(), head.format_descriptor())
        .await
        .unwrap();
    assert!(closure.contains(head.metadata()));
    let state = fixture.backend.state.lock().await;
    assert_eq!(
        head.metadata().content_sha256(),
        CatalogContentSha256::digest(&state.objects[&(bucket.clone(), head.metadata().object_key().as_str().to_owned())].data)
    );
    let data_refs: Vec<_> = closure
        .iter()
        .filter(|r| r.object_key().as_str().contains("/data/"))
        .collect();
    assert_eq!(data_refs.len(), data_keys.len());
    for reference in data_refs {
        let key = reference.object_key().as_str();
        let stored_key = (bucket.clone(), key.to_owned());
        let stored = &state.objects[&stored_key];
        assert_eq!(reference.body_revision().map(|r| r.as_uuid()), stored.body_revision);
        assert_eq!(reference.content_length(), stored.data.len() as u64);
        assert_eq!(reference.etag(), Some(stored.etag.as_str()));
        assert_ne!(reference.content_sha256(), CatalogContentSha256::digest(&stored.data));
        assert_eq!(
            state.read_attempts.get(&stored_key).copied().unwrap_or(0),
            reads_before[key],
            "shared data file {key} must not be streamed during metadata-bound reference collection"
        );
    }
}

#[tokio::test]
async fn descriptor_inlined_ann_proof_and_snapshot_cache_skip_repeated_heads_and_history_walks() {
    use crate::table_catalog::*;
    use std::num::NonZeroUsize;

    let shared_cache = Arc::new(super::LanceNumericProofCache::default());
    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 8).await;
    let adapter = adapter.with_numeric_proof_cache(shared_cache.clone()).unwrap();
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let bucket = resource.storage_bucket_id().to_string();
    let index = adapter.open_current(&access, &resource).await.unwrap().info().index.clone();

    let records = ann_records(1024, 8);
    let req = maintenance_request(&fixture, &access, &index, 99_001).await;
    adapter.put_vectors(&access, req, &records).await.unwrap();

    let req = maintenance_request(&fixture, &access, &index, 99_002).await;
    let base = adapter.maintenance_base(&access, &req).await.unwrap();
    let handler = Arc::new(adapter.handler(Some(req)));
    let built = super::dataset::build_ann(base.dataset.clone(), &index, handler.clone(), &maintenance_control())
        .await
        .unwrap()
        .expect("ANN built for 1024x8");
    let indexed = adapter.committed_snapshot(built, &handler).unwrap();

    let head = fixture
        .store
        .read_catalog_head(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    let payload: serde_json::Value = serde_json::from_slice(head.format_descriptor().payload()).unwrap();
    assert_eq!(payload["numeric_eligible"], serde_json::json!(true));
    assert!(payload["ann_partitions"].as_u64().unwrap() > 0);

    // Cold cache (brand-new LanceNumericProofCache) still short-circuits ANN proof from descriptor with 0 historical manifest reads.
    let v1_manifest = format!("{}_versions/", resource.dataset_prefix());
    let (cold_adapter, cold_access) = reopen_maintenance_adapter(&fixture).await;
    let cold_snapshot = cold_adapter.open_current(&cold_access, &resource).await.unwrap();
    let historical_reads_before: usize = {
        let state = fixture.backend.state.lock().await;
        state
            .read_attempts
            .iter()
            .filter(|((b, k), _)| {
                b == &bucket && k.starts_with(&v1_manifest) && k != indexed.info().reference.object_key().as_str()
            })
            .map(|(_, count)| *count)
            .sum()
    };
    let cold_matches = cold_snapshot
        .query_matches(&records[7].data, NonZeroUsize::new(3).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(cold_matches[0].key, records[7].key);
    assert_eq!(cold_snapshot.ann_completions(), 1);
    let historical_reads_after: usize = {
        let state = fixture.backend.state.lock().await;
        state
            .read_attempts
            .iter()
            .filter(|((b, k), _)| {
                b == &bucket && k.starts_with(&v1_manifest) && k != indexed.info().reference.object_key().as_str()
            })
            .map(|(_, count)| *count)
            .sum()
    };
    assert_eq!(
        historical_reads_after, historical_reads_before,
        "descriptor-inlined ANN proof must skip walking historical manifests even on a cold cache"
    );

    // Repeated open_catalog_entry on unchanged head skips repeating O(F) HEADs and manifest GETs.
    let (guard1, entry1) = fixture
        .store
        .begin_vector_operation(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    let op1 = super::LanceOperationContext {
        catalog: fixture.store.clone(),
        objects: Arc::new(CatalogManagedObjects(fixture.backend.clone())),
        access: access.clone(),
        guard: Arc::new(guard1),
        definition: entry1.definition().clone(),
    };
    let reader1 =
        super::LanceManifestAdapter::new_guarded(op1, CatalogName::parse("service-index").unwrap(), index.clone(), io_limits())
            .unwrap()
            .with_numeric_proof_cache(shared_cache.clone())
            .unwrap();
    let _snap1 = reader1.open_catalog_entry(&access, &entry1).await.unwrap();

    let (guard2, entry2) = fixture
        .store
        .begin_vector_operation(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    let (heads_before, manifest_reads_before) = {
        let state = fixture.backend.state.lock().await;
        let m_reads = state
            .read_attempts
            .get(&(bucket.clone(), entry2.head().metadata().object_key().as_str().to_owned()))
            .copied()
            .unwrap_or(0);
        (state.metadata_calls, m_reads)
    };
    let op2 = super::LanceOperationContext {
        catalog: fixture.store.clone(),
        objects: Arc::new(CatalogManagedObjects(fixture.backend.clone())),
        access: access.clone(),
        guard: Arc::new(guard2),
        definition: entry2.definition().clone(),
    };
    let reader2 =
        super::LanceManifestAdapter::new_guarded(op2, CatalogName::parse("service-index").unwrap(), index.clone(), io_limits())
            .unwrap()
            .with_numeric_proof_cache(shared_cache)
            .unwrap();
    let _snap2 = reader2.open_catalog_entry(&access, &entry2).await.unwrap();

    let (heads_after, manifest_reads_after) = {
        let state = fixture.backend.state.lock().await;
        let m_reads = state
            .read_attempts
            .get(&(bucket.clone(), entry2.head().metadata().object_key().as_str().to_owned()))
            .copied()
            .unwrap_or(0);
        (state.metadata_calls, m_reads)
    };
    assert_eq!(heads_after, heads_before, "cached open_catalog_entry must issue zero dataset HEADs");
    assert_eq!(
        manifest_reads_after, manifest_reads_before,
        "cached open_catalog_entry must issue zero manifest GETs"
    );

    // Appending an ineligible extreme vector flips numeric_eligible to false and forces exact fallback.
    let extreme = super::VectorRecord {
        key: "extreme".into(),
        data: vec![f32::MAX, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
        metadata: None,
    };
    let req = maintenance_request(&fixture, &access, &index, 99_003).await;
    let after_extreme = adapter.put_vectors(&access, req, &[extreme]).await.unwrap();
    let head_after = fixture
        .store
        .read_catalog_head(
            access.bucket(),
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("service-index").unwrap(),
        )
        .await
        .unwrap();
    let payload_after: serde_json::Value = serde_json::from_slice(head_after.format_descriptor().payload()).unwrap();
    assert_eq!(payload_after["numeric_eligible"], serde_json::json!(false));
    let before_completions = after_extreme.ann_completions();
    let exact_matches = after_extreme
        .query_matches(&records[7].data, NonZeroUsize::new(3).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(exact_matches[0].key, records[7].key);
    assert_eq!(after_extreme.ann_completions(), before_completions);
}

#[tokio::test]
async fn spilled_external_transaction_commits_cleanly_when_inline_transaction_is_none() {
    use lance_table::{
        format::pb,
        io::commit::{CommitHandler, ManifestNamingScheme},
    };

    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 3).await;
    let resource = crate::table_catalog::CatalogResourceIdentity::try_new(
        access.bucket().clone(),
        access.table_id().clone(),
        crate::table_catalog::CatalogFormat::Lance,
    )
    .unwrap();
    let current = adapter.open_current(&access, &resource).await.unwrap();
    let index = current.info().index.clone();
    let base_version = current.info().manifest_version;

    // Stage a ReserveFragments transaction only in `_transactions/*.txn` and pass `transaction: None`.
    let tx_uuid = uuid::Uuid::from_u128(777);
    let tx_name = format!("{base_version}-{tx_uuid}.txn");
    let tx_pb = pb::Transaction {
        read_version: base_version,
        uuid: tx_uuid.to_string(),
        operation: Some(pb::transaction::Operation::ReserveFragments(pb::transaction::ReserveFragments {
            num_fragments: 2,
        })),
        ..Default::default()
    };
    let tx_path = Path::from(format!("{}_transactions/{tx_name}", resource.dataset_prefix()));
    let store = current.dataset.object_store(None).await.unwrap();
    store
        .inner
        .put(&tx_path, Bytes::from(tx_pb.encode_to_vec()).into())
        .await
        .unwrap();

    let mut next_manifest = current.dataset.manifest().clone();
    next_manifest.version = base_version + 1;
    next_manifest.max_fragment_id = Some(next_manifest.max_fragment_id.unwrap_or(0) + 2);
    next_manifest.transaction_file = Some(tx_name);
    next_manifest.transaction_section = None;

    let req = maintenance_request(&fixture, &access, &index, 99_101).await;
    let compaction = adapter.compaction_handler(
        req,
        crate::table_catalog::CatalogCommitId::try_new(uuid::Uuid::from_u128(99_102).to_string()).unwrap(),
        2,
        maintenance_control(),
    );
    let base_path = Path::from(resource.dataset_prefix().trim_end_matches('/'));
    let location = compaction
        .commit(
            &mut next_manifest,
            None,
            &base_path,
            &ObjectStore::memory(),
            write_manifest_file_to_path,
            ManifestNamingScheme::V1,
            None,
        )
        .await
        .expect("CompactionCommitHandler must resolve spilled .txn when inline transaction is None");
    assert_eq!(location.version, base_version + 1);
    let reopened = adapter.open_current(&access, &resource).await.unwrap();
    assert_eq!(reopened.info().manifest_version, base_version + 1);
}

#[tokio::test]
async fn relaxed_validators_accept_btree_and_sq_indices_and_fragment_metadata_while_blocking_external_bases() {
    use lance_table::format::{IndexMetadata, pb};

    let (manifest, original_bytes) = fixture().await;
    let with_config = replace_manifest_message(&original_bytes, |msg| {
        msg.config.insert("lance.auto_cleanup.interval".into(), "0".into());
        msg.fragment_tree = Some(Default::default());
    });
    assert!(validate(with_config).await.is_ok());

    let with_aux = replace_manifest_message(&original_bytes, |msg| {
        msg.version_aux_data = 4;
    });
    assert!(matches!(validate(with_aux).await, Err(LanceManifestError::UnsupportedFormat { .. })));

    let mut frag = pb::DataFragment {
        id: 0,
        physical_rows: 10,
        files: vec![pb::DataFile {
            path: "0.lance".into(),
            fields: vec![0, 1, 2],
            file_major_version: 2,
            file_minor_version: 2,
            file_size_bytes: 128,
            ..Default::default()
        }],
        row_id_sequence: Some(pb::data_fragment::RowIdSequence::InlineRowIds(Bytes::from_static(&[1, 2, 3]))),
        created_at_version_sequence: Some(pb::data_fragment::CreatedAtVersionSequence::InlineCreatedAtVersions(vec![1])),
        last_updated_at_version_sequence: Some(pb::data_fragment::LastUpdatedAtVersionSequence::InlineLastUpdatedAtVersions(
            vec![1],
        )),
        ..Default::default()
    };
    frag.metadata.insert("custom".into(), "value".into());
    super::files::validate_fragment_protobuf(std::slice::from_ref(&frag)).unwrap();

    let spec = index_spec();
    let mut seed_meta = IndexMetadata::try_from(pb::IndexMetadata {
        uuid: Some((&uuid::Uuid::from_u128(100)).into()),
        fields: vec![0],
        name: "seed".into(),
        dataset_version: 1,
        index_version: Some(1),
        ..Default::default()
    })
    .unwrap();
    seed_meta.fragment_bitmap.get_or_insert_with(Default::default).insert(0);
    let serialized_bitmap = pb::IndexMetadata::from(&seed_meta).fragment_bitmap;

    let key_id = manifest.schema.field("key").unwrap().id;
    let vec_id = manifest.schema.field("vector").unwrap().id;

    let mut sq_details = lance_index::pb::VectorIndexDetails {
        metric_type: 1, // Cosine matches index_spec()
        target_partition_size: 8192,
        compression: Some(lance_index::pb::vector_index_details::Compression::Sq(
            lance_index::pb::vector_index_details::ScalarQuantization { num_bits: 8 },
        )),
        ..Default::default()
    };
    sq_details.runtime_hints.insert("lance.ivf.max_iters".into(), "50".into());
    sq_details.runtime_hints.insert("custom.future_hint".into(), "enabled".into());

    let mut ann_pb = pb::IndexMetadata {
        uuid: Some((&uuid::Uuid::from_u128(101)).into()),
        fields: vec![vec_id],
        name: super::files::ANN_INDEX_NAME.into(),
        dataset_version: 1,
        fragment_bitmap: serialized_bitmap.clone(),
        index_version: Some(3),
        files: vec![
            pb::IndexFile {
                path: "index.idx".into(),
                size_bytes: 512,
                file_metadata_size_bytes: 0,
            },
            pb::IndexFile {
                path: "auxiliary.idx".into(),
                size_bytes: 1024,
                file_metadata_size_bytes: 0,
            },
            pb::IndexFile {
                path: "quantizer_meta.idx".into(),
                size_bytes: 64,
                file_metadata_size_bytes: 0,
            },
        ],
        ..Default::default()
    };
    let ann_any = ann_pb.index_details.get_or_insert_with(Default::default);
    ann_any.type_url = "/lance.index.pb.VectorIndexDetails".into();
    ann_any.value = sq_details.encode_to_vec();

    let mut btree_pb = pb::IndexMetadata {
        uuid: Some((&uuid::Uuid::from_u128(102)).into()),
        fields: vec![key_id],
        name: super::files::KEY_BTREE_INDEX_NAME.into(),
        dataset_version: 1,
        fragment_bitmap: serialized_bitmap,
        index_version: Some(0),
        files: vec![
            pb::IndexFile {
                path: "page_lookup.lance".into(),
                size_bytes: 256,
                file_metadata_size_bytes: 0,
            },
            pb::IndexFile {
                path: "page_data.lance".into(),
                size_bytes: 4096,
                file_metadata_size_bytes: 0,
            },
        ],
        ..Default::default()
    };
    let btree_any = btree_pb.index_details.get_or_insert_with(Default::default);
    btree_any.type_url = "/lance.table.BTreeIndexDetails".into();
    btree_any.value = lance_index::pbold::BTreeIndexDetails::default().encode_to_vec();
    btree_pb.metadata.insert("lance.btree.page_size".into(), "4096".into());

    let decoded = super::files::decode_indices(vec![ann_pb, btree_pb]).unwrap();
    super::files::validate_indices(&decoded, &manifest, &spec).unwrap();

    // Missing file table (`files: None`) must still fail closed.
    let mut missing_files: IndexMetadata = decoded[0].clone();
    missing_files.files = None;
    assert!(super::files::validate_indices(&[missing_files], &manifest, &spec).is_err());
}

#[tokio::test]
async fn tg_p0_1_aborted_cas_candidate_never_poisons_shared_session_caches_or_spilled_txn_reads() {
    use crate::table_catalog::*;
    use lance::dataset::write::DeleteBuilder;
    use lance_table::{
        format::pb,
        io::commit::{CommitError, CommitHandler, ManifestNamingScheme},
    };
    use std::num::NonZeroUsize;

    let shared_cache = Arc::new(super::LanceNumericProofCache::default());
    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 4).await;
    let adapter = adapter.with_numeric_proof_cache(shared_cache.clone()).unwrap();
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let index = adapter.open_current(&access, &resource).await.unwrap().info().index.clone();

    // Seed V = 2 with three vectors ("k1", "k2", "k3") under the shared Session cache.
    let seed_records = vec![
        super::VectorRecord {
            key: "k1".into(),
            data: vec![1.0, 0.0, 0.0, 0.0],
            metadata: None,
        },
        super::VectorRecord {
            key: "k2".into(),
            data: vec![0.0, 1.0, 0.0, 0.0],
            metadata: None,
        },
        super::VectorRecord {
            key: "k3".into(),
            data: vec![0.0, 0.0, 1.0, 0.0],
            metadata: None,
        },
    ];
    let seed_req = maintenance_request(&fixture, &access, &index, 100_001).await;
    let seeded = adapter.put_vectors(&access, seed_req, &seed_records).await.unwrap();
    assert_eq!(seeded.info().manifest_version, 2);

    // Two concurrent writers race to publish V + 1 = 3 from the same V = 2 expected head,
    // both sharing `Arc<LanceNumericProofCache>`.
    let req_writer_a = maintenance_request(&fixture, &access, &index, 100_002).await;
    let req_writer_b = maintenance_request(&fixture, &access, &index, 100_003).await;
    assert_eq!(req_writer_a.parts.expected_head, req_writer_b.parts.expected_head);

    let (writer_a, access_a) = reopen_maintenance_adapter(&fixture).await;
    let writer_a = writer_a.with_numeric_proof_cache(shared_cache.clone()).unwrap();
    let (writer_b, access_b) = reopen_maintenance_adapter(&fixture).await;
    let writer_b = writer_b.with_numeric_proof_cache(shared_cache.clone()).unwrap();

    let base_a = writer_a.write_base(&access_a, &req_writer_a).await.unwrap();
    let base_b = writer_b.write_base(&access_b, &req_writer_b).await.unwrap();
    assert_eq!(base_a.info().manifest_version, 2);
    assert_eq!(base_b.info().manifest_version, 2);

    // Stage uncommitted deletion vectors for Writer A (deletes "k1") and Writer B (deletes "k2").
    let uncommitted_a = DeleteBuilder::new(base_a.dataset.clone(), "key = 'k1'")
        .conflict_retries(0)
        .execute_uncommitted()
        .await
        .unwrap();
    assert_eq!(uncommitted_a.num_deleted_rows, 1);
    let uncommitted_b = DeleteBuilder::new(base_b.dataset.clone(), "key = 'k2'")
        .conflict_retries(0)
        .execute_uncommitted()
        .await
        .unwrap();
    assert_eq!(uncommitted_b.num_deleted_rows, 1);

    let build_cfg = lance_table::format::ManifestBuildConfig::default().with_timestamp_nanos(0);
    let (mut manifest_a, indices_a) = uncommitted_a
        .transaction
        .build_manifest(Some(base_a.dataset.manifest()), Vec::new(), "", &build_cfg)
        .unwrap();
    manifest_a.version = 3;

    // Writer B spills its transaction externally to `_transactions/*.txn` (`transaction_section = None`),
    // so opening Writer B's manifest will NOT overwrite a poisoned inline `TransactionKey { version: 3 }`.
    let mut tx_b_pb = pb::Transaction::try_from(&uncommitted_b.transaction).unwrap();
    let winner_tx_uuid = uuid::Uuid::from_u128(100_999).to_string();
    tx_b_pb.uuid = winner_tx_uuid.clone();
    let tx_b_name = format!("2-{winner_tx_uuid}.txn");
    let tx_b_path = Path::from(format!("{}_transactions/{tx_b_name}", resource.dataset_prefix()));
    base_b
        .dataset
        .object_store(None)
        .await
        .unwrap()
        .inner
        .put(&tx_b_path, Bytes::from(tx_b_pb.encode_to_vec()).into())
        .await
        .unwrap();
    let (mut manifest_b, indices_b) = uncommitted_b
        .transaction
        .build_manifest(Some(base_b.dataset.manifest()), Vec::new(), &tx_b_name, &build_cfg)
        .unwrap();
    manifest_b.version = 3;
    manifest_b.transaction_section = None;

    // Also clear ETags on candidate A's prepared metadata in backend if needed? Even better: measure
    // exact shared cache entry counts before and after Writer A validates its V = 3 candidate!
    let cache_counts_before_candidate_a = shared_cache.session_cache_entry_counts().await;

    // 1. Writer A validates candidate V = 3 FIRST (`DeleteVectors(["k1"])`) before CAS.
    let prepared_a = writer_a
        .prepare_candidate_manifest_for_test(
            &req_writer_a,
            &mut manifest_a,
            (!indices_a.is_empty()).then_some(indices_a),
            Some(lance_table::format::Transaction::from(
                pb::Transaction::try_from(&uncommitted_a.transaction).unwrap(),
            )),
        )
        .await
        .expect("Writer A candidate pre-CAS validation must succeed");
    let cache_counts_after_candidate_a = shared_cache.session_cache_entry_counts().await;
    assert_eq!(
        cache_counts_after_candidate_a, cache_counts_before_candidate_a,
        "pre-CAS candidate validation must use an isolated zero-capacity Session and never populate shared caches"
    );

    // 2. Writer B wins Catalog CAS for V = 3 (`DeleteVectors(["k2"])` + spilled `.txn`).
    let base_path = Path::from(resource.dataset_prefix().trim_end_matches('/'));
    let handler_b = writer_b.handler(Some(req_writer_b));
    let committed_b = handler_b
        .commit(
            &mut manifest_b,
            (!indices_b.is_empty()).then_some(indices_b),
            &base_path,
            &ObjectStore::memory(),
            write_manifest_file_to_path,
            ManifestNamingScheme::V1,
            None,
        )
        .await
        .expect("Writer B must win V = 3 Catalog CAS with spilled external .txn");
    assert_eq!(committed_b.version, 3);

    // 3. Writer A loses Catalog CAS on both direct prepared commit and full handler commit.
    let cas_err = fixture.store.commit_prepared(prepared_a).await.unwrap_err();
    assert!(
        matches!(cas_err, TableCatalogStoreError::Conflict(_)),
        "losing Writer A prepared commit must fail CAS with Conflict, got {cas_err:?}"
    );
    let stale_req_a2 = super::ManifestPrepareRequest {
        parts: CatalogCommitParts {
            resource_identity: req_writer_a.parts.resource_identity.clone(),
            namespace: req_writer_a.parts.namespace.clone(),
            name: req_writer_a.parts.name.clone(),
            expected_head: req_writer_a.parts.expected_head.clone(),
            commit_id: CatalogCommitId::try_new(uuid::Uuid::from_u128(100_004).to_string()).unwrap(),
            operation: "delete-vectors".into(),
            idempotency_key: None,
            writer: None,
        },
        index: index.clone(),
    };
    let handler_a2 = writer_a.handler(Some(stale_req_a2));
    let conflict_a2 = handler_a2
        .commit(
            &mut manifest_a,
            None,
            &base_path,
            &ObjectStore::memory(),
            write_manifest_file_to_path,
            ManifestNamingScheme::V1,
            Some(lance_table::format::Transaction::from(
                pb::Transaction::try_from(&uncommitted_a.transaction).unwrap(),
            )),
        )
        .await
        .unwrap_err();
    assert!(matches!(conflict_a2, CommitError::CommitConflict));

    // 4. Subsequent reads via a fresh adapter sharing `Arc<LanceNumericProofCache>` must observe
    // Writer B's exact authoritative V = 3 state ("k1" & "k3" live, "k2" deleted, and B's spilled .txn).
    let (reader, reader_access) = reopen_maintenance_adapter(&fixture).await;
    let reader = reader.with_numeric_proof_cache(shared_cache).unwrap();
    let authoritative = reader.open_current(&reader_access, &resource).await.unwrap();
    assert_eq!(authoritative.info().manifest_version, 3);

    let got = authoritative
        .get(&["k1".into(), "k2".into(), "k3".into()], all_vector_fields())
        .await
        .unwrap();
    let mut live_keys: Vec<String> = got.into_iter().map(|v| v.key).collect();
    live_keys.sort();
    assert_eq!(live_keys, vec!["k1".to_string(), "k3".to_string()]);

    let listed = authoritative
        .list_batch(0, NonZeroUsize::new(10).unwrap(), all_vector_fields())
        .await
        .unwrap();
    let mut listed_keys: Vec<String> = listed.into_iter().map(|v| v.key).collect();
    listed_keys.sort();
    assert_eq!(listed_keys, vec!["k1".to_string(), "k3".to_string()]);

    let queried = authoritative
        .query_matches(&[1.0, 0.0, 0.0, 0.0], NonZeroUsize::new(10).unwrap(), None)
        .await
        .unwrap();
    let mut queried_keys: Vec<String> = queried.into_iter().map(|m| m.key).collect();
    queried_keys.sort();
    assert_eq!(queried_keys, vec!["k1".to_string(), "k3".to_string()]);

    let loaded_txn = authoritative
        .dataset
        .read_transaction()
        .await
        .unwrap()
        .expect("spilled external V = 3 transaction must load cleanly");
    assert_eq!(
        loaded_txn.uuid, winner_tx_uuid,
        "shared metadata_cache must return Winner B's spilled .txn rather than Loser A's candidate"
    );
}

#[tokio::test]
async fn tg_p0_2_session_uri_isolates_encryption_and_incarnation_namespaces_on_shared_cache() {
    use crate::storage_api::vector::*;
    use crate::table_catalog::*;
    use lance::dataset::builder::DatasetBuilder;
    use lance_io::object_store::{ObjectStoreParams, ObjectStoreProvider};
    use lance_table::io::commit::{CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter};
    use std::num::NonZeroUsize;
    use url::Url;

    #[derive(Debug)]
    struct FixedLocationHandler {
        location: ManifestLocation,
    }

    #[async_trait::async_trait]
    impl CommitHandler for FixedLocationHandler {
        async fn resolve_latest_location(
            &self,
            _base: &Path,
            _store: &lance_io::object_store::ObjectStore,
        ) -> lance_core::Result<ManifestLocation> {
            Ok(self.location.clone())
        }

        async fn resolve_version_location(
            &self,
            _base: &Path,
            version: u64,
            _store: &dyn object_store_lance::ObjectStore,
        ) -> lance_core::Result<ManifestLocation> {
            assert_eq!(version, self.location.version);
            Ok(self.location.clone())
        }

        async fn commit(
            &self,
            _manifest: &mut Manifest,
            _indices: Option<Vec<lance_table::format::IndexMetadata>>,
            _base: &Path,
            _store: &lance_io::object_store::ObjectStore,
            _writer: ManifestWriter,
            _scheme: ManifestNamingScheme,
            _transaction: Option<lance_table::format::Transaction>,
        ) -> Result<ManifestLocation, CommitError> {
            Err(CommitError::OtherError(lance_core::Error::not_supported("read-only test handler")))
        }
    }

    struct FailingManagedObjects;

    #[async_trait::async_trait]
    impl super::ManagedManifestObjects for FailingManagedObjects {
        async fn create_only(
            &self,
            _access: &ManagedObjectAccess,
            _key: &CatalogObjectKey,
            _content: Bytes,
        ) -> Result<TableCatalogObjectMetadata, LanceManifestError> {
            Err(LanceManifestError::Storage {
                operation: "forbidden create_only",
                source: "storage intentionally unreachable".into(),
            })
        }

        async fn create_multipart(
            &self,
            _access: &ManagedObjectAccess,
            _key: &CatalogObjectKey,
        ) -> Result<Arc<dyn super::ManagedDatasetMultipart>, LanceManifestError> {
            Err(LanceManifestError::Storage {
                operation: "forbidden create_multipart",
                source: "storage intentionally unreachable".into(),
            })
        }

        async fn get(
            &self,
            _access: &ManagedObjectAccess,
            _key: &CatalogObjectKey,
            _range: Option<std::ops::Range<u64>>,
            _expected_body_revision: Option<uuid::Uuid>,
        ) -> Result<TableCatalogObject, LanceManifestError> {
            Err(LanceManifestError::Storage {
                operation: "forbidden get",
                source: "storage intentionally unreachable".into(),
            })
        }

        async fn head(
            &self,
            _access: &ManagedObjectAccess,
            _key: &CatalogObjectKey,
        ) -> Result<TableCatalogObjectMetadata, LanceManifestError> {
            Err(LanceManifestError::Storage {
                operation: "forbidden head",
                source: "storage intentionally unreachable".into(),
            })
        }
    }

    let shared_cache = Arc::new(super::LanceNumericProofCache::default());
    let (fixture, adapter_a, access_a) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 8).await;
    let adapter_a = adapter_a.with_numeric_proof_cache(shared_cache.clone()).unwrap();
    let resource_a =
        CatalogResourceIdentity::try_new(access_a.bucket().clone(), access_a.table_id().clone(), CatalogFormat::Lance).unwrap();
    let index_a = adapter_a
        .open_current(&access_a, &resource_a)
        .await
        .unwrap()
        .info()
        .index
        .clone();

    // Populate ANN IVF index + metadata & index caches under `(bucket_id, incarnation_1, table_id, encryption_A)`.
    let records = ann_records(1024, 8);
    let put_req = maintenance_request(&fixture, &access_a, &index_a, 101_001).await;
    adapter_a.put_vectors(&access_a, put_req, &records).await.unwrap();
    let ann_req = maintenance_request(&fixture, &access_a, &index_a, 101_002).await;
    let base = adapter_a.maintenance_base(&access_a, &ann_req).await.unwrap();
    let handler = Arc::new(adapter_a.handler(Some(ann_req)));
    let built = super::dataset::build_ann(base.dataset.clone(), &index_a, handler.clone(), &maintenance_control())
        .await
        .unwrap()
        .expect("ANN built for 1024x8");
    let indexed = adapter_a.committed_snapshot(built, &handler).unwrap();
    let matches = indexed
        .query_matches(&records[11].data, NonZeroUsize::new(5).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(matches[0].key, records[11].key);
    assert_eq!(indexed.ann_completions(), 1);

    let (idx_entries, meta_entries) = shared_cache.session_cache_entry_counts().await;
    assert!(idx_entries > 0, "index cache must hold ANN entries");
    assert!(meta_entries > 0, "metadata cache must hold manifest/file entries");

    let uri_a = adapter_a.uri_for_test().to_string();
    assert!(uri_a.contains(&format!("incarnation={}", resource_a.incarnation())));
    assert!(uri_a.contains(&format!("encryption={}", index_a.encryption_descriptor_sha256.to_hex())));

    let exact_location = indexed.dataset.manifest_location().clone();

    // Control check: identical `(bucket_id, incarnation_1, table_id, encryption_A)` with unreachable storage
    // HITS the warm `ManifestKey` in `shared_cache` on `DatasetBuilder::load`!
    let control_objects = Arc::new(super::object_store::ManagedObjectStore::new(
        Arc::new(FailingManagedObjects),
        access_a.clone(),
        io_limits(),
    ));
    control_objects.bind_reference(&indexed.info().reference).unwrap();
    let control_session = Arc::new(shared_cache.build_session_for_test(&control_objects, &index_a));
    let control_loaded = DatasetBuilder::from_uri(&uri_a)
        .with_session(control_session)
        .with_commit_handler(Arc::new(FixedLocationHandler {
            location: exact_location.clone(),
        }))
        .with_version(exact_location.version)
        .load()
        .await
        .expect("identical URI + encryption + incarnation must hit warm ManifestKey without contacting storage");
    assert_eq!(control_loaded.version().version, exact_location.version);

    // 1. Distinct `encryption_descriptor_sha256` on the SAME `(storage_bucket_id, incarnation_1, table_id)`
    // MUST miss `encryption_A`'s cached entries and fail closed on unreachable storage!
    let mut index_b = index_a.clone();
    index_b.encryption_descriptor_sha256 = CatalogContentSha256::digest(b"distinct-kms-key-b");
    let adapter_enc_b = super::LanceManifestAdapter::new(
        fixture.store.clone(),
        Arc::new(FailingManagedObjects),
        access_a.clone(),
        CatalogName::parse("service-index").unwrap(),
        index_b.clone(),
        io_limits(),
    )
    .unwrap()
    .with_numeric_proof_cache(shared_cache.clone())
    .unwrap();
    adapter_enc_b
        .managed_store_for_test()
        .bind_reference(&indexed.info().reference)
        .unwrap();
    assert_ne!(adapter_enc_b.uri_for_test(), uri_a);
    let session_enc_b = Arc::new(shared_cache.build_session_for_test(adapter_enc_b.managed_store_for_test(), &index_b));
    let miss_enc_b = DatasetBuilder::from_uri(adapter_enc_b.uri_for_test())
        .with_session(session_enc_b)
        .with_commit_handler(Arc::new(FixedLocationHandler {
            location: exact_location.clone(),
        }))
        .with_version(exact_location.version)
        .load()
        .await;
    assert!(
        miss_enc_b.is_err(),
        "distinct encryption_descriptor_sha256 must strictly miss prior Session cache entries"
    );

    // 2. Distinct `BucketIncarnation` on the SAME `(storage_bucket_id, table_id, encryption_A)`
    // MUST miss `incarnation_1`'s cached entries and fail closed on unreachable storage!
    let bucket_inc_2 = BucketHandle::try_from_parts(
        BucketKind::Vector,
        access_a.bucket().account_namespace_id().clone(),
        access_a.bucket().region().to_string(),
        access_a.bucket().public_name().clone(),
        access_a.bucket().storage_bucket_id().clone(),
        BucketIncarnation::try_new(uuid::Uuid::from_u128(999_999)).unwrap(),
    )
    .unwrap();
    let access_inc_2 = ManagedObjectAccess::try_from_parts(
        bucket_inc_2,
        access_a.table_id().clone(),
        access_a.allowed_prefix().to_string(),
        [
            ManagedObjectOperation::CreateOnly,
            ManagedObjectOperation::Get,
            ManagedObjectOperation::Head,
            ManagedObjectOperation::Range,
        ]
        .into(),
    )
    .unwrap();
    let adapter_inc_2 = super::LanceManifestAdapter::new(
        fixture.store.clone(),
        Arc::new(FailingManagedObjects),
        access_inc_2,
        CatalogName::parse("service-index").unwrap(),
        index_a.clone(),
        io_limits(),
    )
    .unwrap()
    .with_numeric_proof_cache(shared_cache.clone())
    .unwrap();
    adapter_inc_2
        .managed_store_for_test()
        .bind_reference(&indexed.info().reference)
        .unwrap();
    assert_ne!(adapter_inc_2.uri_for_test(), uri_a);
    let session_inc_2 = Arc::new(shared_cache.build_session_for_test(adapter_inc_2.managed_store_for_test(), &index_a));
    let miss_inc_2 = DatasetBuilder::from_uri(adapter_inc_2.uri_for_test())
        .with_session(session_inc_2)
        .with_commit_handler(Arc::new(FixedLocationHandler {
            location: exact_location,
        }))
        .with_version(indexed.info().manifest_version)
        .load()
        .await;
    assert!(
        miss_inc_2.is_err(),
        "distinct BucketIncarnation must strictly miss prior Session cache entries"
    );

    // 3. ManagedStoreProvider strictly rejects mismatched encryption, incarnation, path, or bare legacy URLs.
    let provider = super::object_store::ManagedStoreProvider {
        store: adapter_a.managed_store_for_test().clone(),
        encryption_descriptor_sha256: index_a.encryption_descriptor_sha256.to_hex(),
    };
    assert!(
        provider
            .new_store(Url::parse(&uri_a).unwrap(), &ObjectStoreParams::default())
            .await
            .is_ok()
    );
    for rejected_uri in [
        adapter_enc_b.uri_for_test().to_string(),
        adapter_inc_2.uri_for_test().to_string(),
        format!(
            "rustfs-vector://{}/{}",
            resource_a.storage_bucket_id(),
            resource_a.dataset_prefix().trim_end_matches('/')
        ),
        format!("{uri_a}&extra=1"),
        format!(
            "rustfs-vector://{}/.rustfs-table/{}/dataset?incarnation={}&encryption={}",
            resource_a.storage_bucket_id(),
            uuid::Uuid::from_u128(424242),
            resource_a.incarnation(),
            index_a.encryption_descriptor_sha256.to_hex()
        ),
    ] {
        let err = provider
            .new_store(Url::parse(&rejected_uri).unwrap(), &ObjectStoreParams::default())
            .await
            .unwrap_err();
        assert!(
            matches!(err, lance_core::Error::InvalidInput { .. }),
            "ManagedStoreProvider must reject {rejected_uri}, got {err:?}"
        );
    }
}

#[tokio::test]
async fn tg_p0_2_encrypted_spill_store_zero_plaintext_roundtrip_quota_and_lance_ivf_spill() {
    use crate::table_catalog::*;
    use futures::TryStreamExt;
    use lance::index::DatasetIndexInternalExt;
    use lance_io::{spill::SpillStore, traits::Writer};
    use tokio::io::AsyncWriteExt;

    // 1. Lazy temp directory initialization.
    let store = super::spill::EncryptedSpillStore::with_cap(512 * 1024);
    assert!(
        store.temp_dir_path().is_none(),
        "EncryptedSpillStore must not create a temp directory until first spill"
    );

    // 2. Multi-frame (160 KiB = 2.5 frames) AEAD round-trip, zero plaintext on disk, and random-access range reads.
    let sentinel = b"SECRET-VEC-DATA!";
    let logical_len = 160 * 1024;
    let mut plaintext = Vec::with_capacity(logical_len);
    for chunk_idx in 0..(logical_len / 32) {
        plaintext.extend_from_slice(sentinel);
        plaintext.extend_from_slice(&(chunk_idx as u128).to_le_bytes());
    }
    assert_eq!(plaintext.len(), logical_len);

    let (mut writer, spill) = store.new_spill().await.unwrap();
    let temp_dir = store.temp_dir_path().expect("new_spill initializes temp dir");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(std::fs::metadata(&temp_dir).unwrap().permissions().mode() & 0o777, 0o700);
    }

    writer.write_all(&plaintext[..70_000]).await.unwrap();
    assert_eq!(writer.tell().await.unwrap(), 70_000);
    assert!(
        matches!(spill.reader().await, Err(lance_core::Error::InvalidInput { .. })),
        "reader() before writer shutdown must fail closed"
    );
    writer.write_all(&plaintext[70_000..]).await.unwrap();
    let write_res = Writer::shutdown(writer.as_mut()).await.unwrap();
    assert_eq!(write_res.size, logical_len);
    drop(writer);

    let spill_file = temp_dir.join("spill_000000.enc");
    assert!(spill_file.exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(std::fs::metadata(&spill_file).unwrap().permissions().mode() & 0o777, 0o600);
    }
    let raw_on_disk = std::fs::read(&spill_file).unwrap();
    assert_eq!(raw_on_disk.len(), logical_len + 3 * super::spill::GCM_TAG_BYTES);
    assert!(
        !raw_on_disk.windows(sentinel.len()).any(|window| window == sentinel),
        "raw spill file on disk must contain ZERO plaintext sentinel bytes"
    );

    let reader = spill.reader().await.unwrap();
    assert_eq!(reader.size().await.unwrap(), logical_len);
    assert_eq!(reader.get_all().await.unwrap().as_ref(), plaintext.as_slice());
    // Cross-frame range spanning frames 0, 1, and 2.
    assert_eq!(reader.get_range(65_500..131_100).await.unwrap().as_ref(), &plaintext[65_500..131_100]);
    assert_eq!(
        reader.get_range(logical_len - 17..logical_len).await.unwrap().as_ref(),
        &plaintext[logical_len - 17..logical_len]
    );
    assert!(reader.get_range(500..500).await.unwrap().is_empty());
    let streamed: Vec<Bytes> = reader.get_stream().await.unwrap().try_collect().await.unwrap();
    let streamed_flat: Vec<u8> = streamed.iter().flat_map(|b| b.as_ref().iter().copied()).collect();
    assert_eq!(streamed_flat, plaintext);

    // Dropping spill + reader unlinks file and releases 100% of reserved bytes.
    drop(reader);
    drop(spill);
    assert!(!spill_file.exists(), "spill file must be unlinked immediately on drop");
    assert_eq!(store.reserved_bytes(), 0);

    // 3. AEAD tamper detection: flipping a single bit on disk must fail authentication.
    let (mut tamper_writer, tamper_spill) = store.new_spill().await.unwrap();
    tamper_writer.write_all(sentinel).await.unwrap();
    Writer::shutdown(tamper_writer.as_mut()).await.unwrap();
    drop(tamper_writer);
    let tamper_path = temp_dir.join("spill_000001.enc");
    let mut tampered = std::fs::read(&tamper_path).unwrap();
    tampered[0] ^= 0x01;
    std::fs::write(&tamper_path, &tampered).unwrap();
    let tamper_reader = tamper_spill.reader().await.unwrap();
    assert!(
        tamper_reader.get_all().await.is_err(),
        "corrupted ciphertext on disk must fail AES-256-GCM tag verification"
    );
    drop(tamper_reader);
    drop(tamper_spill);
    assert!(!tamper_path.exists());

    // 4. Strict byte-cap enforcement returning `lance_core::Error::IO` + clean quota release on abort.
    let capped = super::spill::EncryptedSpillStore::with_cap(4_096);
    let (mut w1, s1) = capped.new_spill().await.unwrap();
    let (mut w2, s2) = capped.new_spill().await.unwrap();
    w1.write_all(&[0xAB; 2_048]).await.unwrap();
    Writer::shutdown(w1.as_mut()).await.unwrap();
    drop(w1);
    assert_eq!(capped.reserved_bytes(), 2_048 + super::spill::GCM_TAG_BYTES as u64);

    let io_err = w2.write_all(&[0xCD; 2_048]).await.unwrap_err();
    let lance_err: lance_core::Error = io_err.into();
    assert!(
        matches!(lance_err, lance_core::Error::IO { .. }),
        "exceeding encrypted spill byte cap must return lance_core::Error::IO, got {lance_err:?}"
    );
    drop(w2);
    drop(s2);
    drop(s1);
    assert_eq!(capped.reserved_bytes(), 0);
    assert_eq!(
        std::fs::read_dir(capped.temp_dir_path().unwrap()).unwrap().count(),
        0,
        "all spill files (including aborted writes) must be cleaned up on drop"
    );

    // 5. End-to-end Lance IVF partition spill via `Session::spill_store()` writes zero plaintext vector bytes.
    let shared_cache = Arc::new(super::LanceNumericProofCache::default());
    let (fixture, adapter, access) = maintenance_adapter(super::VectorDistanceMetric::Euclidean, 4).await;
    let adapter = adapter.with_numeric_proof_cache(shared_cache.clone()).unwrap();
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let index = adapter.open_current(&access, &resource).await.unwrap().info().index.clone();

    let vec_sentinel = *b"VEC?SEN?TIN?EL!?";
    let sentinel_floats = [
        f32::from_le_bytes(*b"VEC?"),
        f32::from_le_bytes(*b"SEN?"),
        f32::from_le_bytes(*b"TIN?"),
        f32::from_le_bytes(*b"EL!?"),
    ];
    assert!(sentinel_floats.iter().all(|v| v.is_finite() && v.abs() <= 1_048_576.0));
    let ivf_records: Vec<_> = (0..1_024)
        .map(|row| super::VectorRecord {
            key: format!("ivf-{row:04}"),
            data: sentinel_floats.to_vec(),
            metadata: None,
        })
        .collect();
    let put_req = maintenance_request(&fixture, &access, &index, 102_001).await;
    adapter.put_vectors(&access, put_req, &ivf_records).await.unwrap();
    let ann_req = maintenance_request(&fixture, &access, &index, 102_002).await;
    let base = adapter.maintenance_base(&access, &ann_req).await.unwrap();
    let handler = Arc::new(adapter.handler(Some(ann_req)));
    let built = super::dataset::build_ann(base.dataset.clone(), &index, handler.clone(), &maintenance_control())
        .await
        .unwrap()
        .expect("ANN IVF built for sentinel vectors");
    let indexed = adapter.committed_snapshot(built, &handler).unwrap();

    let indices = lance::index::DatasetIndexExt::load_indices(indexed.dataset.as_ref())
        .await
        .unwrap();
    let ann_meta = indices.iter().find(|idx| idx.name == super::files::ANN_INDEX_NAME).unwrap();
    let vector_index = indexed
        .dataset
        .open_vector_index("vector", &ann_meta.uuid, &lance_index::metrics::NoOpMetricsCollector)
        .await
        .unwrap();
    let total_parts = vector_index.total_partitions();
    let non_empty_part = (0..total_parts)
        .find(|&part| vector_index.partition_size(part) > 0)
        .expect("at least one IVF partition has rows");

    let spilled_part = vector_index
        .prepare_pairwise_partition(non_empty_part, 64, 0, indexed.dataset.session().spill_store())
        .await
        .unwrap();
    assert!(spilled_part.is_spilled());

    let session_spill_dir = shared_cache
        .spill_store_for_test()
        .temp_dir_path()
        .expect("IVF spill must use shared_cache's EncryptedSpillStore");
    let live_files: Vec<_> = std::fs::read_dir(&session_spill_dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert!(!live_files.is_empty(), "active spilled IVF partition must reside in EncryptedSpillStore");
    for path in &live_files {
        let disk_bytes = std::fs::read(path).unwrap();
        assert!(
            !disk_bytes.windows(vec_sentinel.len()).any(|w| w == vec_sentinel),
            "spilled IVF partition file {path:?} must contain ZERO plaintext vector bytes"
        );
    }
    let decoded_batch = spilled_part.read_vectors(0).await.unwrap();
    assert!(!decoded_batch.row_ids.is_empty());

    drop(spilled_part);
    assert_eq!(
        std::fs::read_dir(&session_spill_dir).unwrap().count(),
        0,
        "dropping spilled IVF partition must unlink all temp files"
    );
    assert_eq!(shared_cache.spill_store_for_test().reserved_bytes(), 0);
}
