// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use std::{collections::BTreeSet, num::NonZeroU64};

use lance_file::version::ConcreteFileVersion;
use lance_table::format::{IndexMetadata, Manifest, pb};
use object_store_lance::path::Path;
use prost::Message;
use uuid::Uuid;

use crate::table_catalog::{CatalogObjectKey, CatalogResourceIdentity};

use super::{LanceManifestError, VectorIndexManifestSpec};

pub(super) const ANN_INDEX_NAME: &str = "rustfs_vector_ann";
pub(super) const KEY_BTREE_INDEX_NAME: &str = "rustfs_vector_key_btree";
pub(super) const INVERTED_INDEX_FILE_NAME: &str = "inverted.rfts";

pub(super) fn classify_ann_index_kind(index: &IndexMetadata) -> crate::table_catalog::VectorIndexKind {
    use lance_index::pb::vector_index_details::Compression;

    if let Some(details) = index.index_details.as_ref()
        && let Ok(decoded) = lance_index::pb::VectorIndexDetails::decode(details.value.as_slice())
        && matches!(decoded.compression, Some(Compression::Sq(_)))
    {
        return crate::table_catalog::VectorIndexKind::IvfSq;
    }
    crate::table_catalog::VectorIndexKind::IvfFlat
}

#[derive(Debug, Clone)]
pub(super) struct ManifestObjectReference {
    pub key: CatalogObjectKey,
    pub expected_size: Option<NonZeroU64>,
}

fn is_safe_data_file_stem(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn is_safe_index_file_name(name: &str) -> bool {
    !name.is_empty()
        && !name.contains('/')
        && !name.contains("..")
        && !name.chars().any(|ch| ch.is_control() || matches!(ch, '\\' | '%'))
}

pub(super) fn validate_fragment_protobuf(fragments: &[pb::DataFragment]) -> Result<(), LanceManifestError> {
    let mut ids = BTreeSet::new();
    for fragment in fragments {
        if fragment.id > u64::from(u32::MAX)
            || !ids.insert(fragment.id)
            || fragment.physical_rows == 0
            || fragment.physical_rows > u64::from(u32::MAX)
            || fragment.files.is_empty()
        {
            return Err(LanceManifestError::CorruptManifest {
                reason: "fragment identity or physical row count is invalid",
            });
        }
        if !fragment.overlays.is_empty() || fragment.clustering_id.is_some() {
            return Err(LanceManifestError::UnsupportedFormat {
                reason: "Vector fragments require ordinary rows without overlays",
            });
        }
        if let Some(deletion) = &fragment.deletion_file {
            if deletion.num_deleted_rows > fragment.physical_rows {
                return Err(LanceManifestError::CorruptManifest {
                    reason: "deleted row count exceeds physical rows",
                });
            }
            if deletion.inline.is_some() || deletion.path.is_some() {
                return Err(LanceManifestError::UnsupportedFormat {
                    reason: "Vector fragments require external standard-path deletion files",
                });
            }
        }
    }
    Ok(())
}

pub(super) fn manifest_objects(
    manifest: &Manifest,
    resource: &CatalogResourceIdentity,
) -> Result<Vec<ManifestObjectReference>, LanceManifestError> {
    let base = Path::from(resource.dataset_prefix().trim_end_matches('/'));
    let schema_fields = manifest.schema.field_ids().into_iter().collect::<BTreeSet<_>>();
    let mut objects = Vec::new();
    let mut paths = BTreeSet::new();
    for fragment in manifest.fragments.iter() {
        let mut fields = BTreeSet::new();
        for file in &fragment.files {
            file.validate(&base)
                .map_err(|source| LanceManifestError::engine("validate fragment file", source))?;
            if file
                .file_version()
                .map_err(|source| LanceManifestError::engine("validate data file version", source))?
                != ConcreteFileVersion::V2_2
                || file.base_id.is_some()
            {
                return Err(LanceManifestError::UnsupportedFormat {
                    reason: "Vector data files require local Lance 2.2 storage",
                });
            }
            let name = file
                .path
                .strip_suffix(".lance")
                .ok_or(LanceManifestError::ReferenceMismatch {
                    reason: "data file name has an invalid suffix",
                })?;
            if !is_safe_data_file_stem(name) {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "data file name is not a safe single-segment identifier",
                });
            }
            if file
                .fields
                .iter()
                .any(|field| !schema_fields.contains(field) || !fields.insert(*field))
            {
                return Err(LanceManifestError::SchemaMismatch {
                    reason: "fragment data files contain unexpected or overlapping fields",
                });
            }
            let key = CatalogObjectKey::try_new(format!("{}data/{}", resource.dataset_prefix(), file.path))?;
            if !paths.insert(key.as_str().to_string()) {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "data file is reused by multiple fragments",
                });
            }
            let expected_size = file.file_size_bytes.get().ok_or(LanceManifestError::ReferenceMismatch {
                reason: "data file has no exact byte length",
            })?;
            objects.push(ManifestObjectReference {
                key,
                expected_size: Some(expected_size),
            });
        }
        if fields != schema_fields {
            return Err(LanceManifestError::SchemaMismatch {
                reason: "fragment data files do not cover the Vector schema",
            });
        }
        if let Some(deletion) = &fragment.deletion_file {
            if deletion.is_inline() || deletion.path.is_some() {
                return Err(LanceManifestError::UnsupportedFormat {
                    reason: "Vector fragments require external standard-path deletion files",
                });
            }
            if deletion.base_id.is_some() || deletion.read_version == 0 || deletion.read_version >= manifest.version {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "deletion file identifies an invalid read version or external base",
                });
            }
            let key = CatalogObjectKey::try_new(
                lance_table::io::deletion::deletion_file_path(&base, fragment.id, deletion).to_string(),
            )?;
            if !paths.insert(key.as_str().to_string()) {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "deletion file appears more than once",
                });
            }
            objects.push(ManifestObjectReference {
                key,
                expected_size: None,
            });
        }
    }
    if let Some(transaction) = &manifest.transaction_file {
        let name = transaction
            .strip_suffix(".txn")
            .ok_or(LanceManifestError::ReferenceMismatch {
                reason: "transaction file name has an invalid suffix",
            })?;
        let (read_version, id) = name.split_once('-').ok_or(LanceManifestError::ReferenceMismatch {
            reason: "transaction file name is incomplete",
        })?;
        let read_version = read_version
            .parse::<u64>()
            .map_err(|_| LanceManifestError::ReferenceMismatch {
                reason: "transaction read version is invalid",
            })?;
        canonical_uuid(id)?;
        if read_version >= manifest.version || format!("{read_version}-{id}.txn") != *transaction {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "transaction file does not identify a predecessor",
            });
        }
        objects.push(ManifestObjectReference {
            key: CatalogObjectKey::try_new(format!("{}_transactions/{transaction}", resource.dataset_prefix()))?,
            expected_size: None,
        });
    }
    Ok(objects)
}

fn canonical_uuid(value: &str) -> Result<Uuid, LanceManifestError> {
    let parsed = Uuid::parse_str(value).map_err(|_| LanceManifestError::ReferenceMismatch {
        reason: "data object name requires a canonical UUID",
    })?;
    if parsed.is_nil() || parsed.to_string() != value {
        return Err(LanceManifestError::ReferenceMismatch {
            reason: "data object name requires a canonical non-nil UUID",
        });
    }
    Ok(parsed)
}

pub(super) fn validate_writable_relative_path(relative: &str) -> Result<(), LanceManifestError> {
    let invalid = || LanceManifestError::ReferenceMismatch {
        reason: "Dataset write path is not a native immutable data object",
    };
    if let Some(name) = relative.strip_prefix("data/").and_then(|name| name.strip_suffix(".lance")) {
        return if is_safe_data_file_stem(name) {
            Ok(())
        } else {
            Err(invalid())
        };
    }
    if let Some(name) = relative
        .strip_prefix("_transactions/")
        .and_then(|name| name.strip_suffix(".txn"))
    {
        let (version, id) = name.split_once('-').ok_or_else(invalid)?;
        let parsed = version.parse::<u64>().map_err(|_| invalid())?;
        if parsed.to_string() != version {
            return Err(invalid());
        }
        canonical_uuid(id)?;
        return Ok(());
    }
    if let Some(name) = relative.strip_prefix("_indices/") {
        let (id, file) = name.split_once('/').ok_or_else(invalid)?;
        canonical_uuid(id)?;
        return if is_safe_index_file_name(file) {
            Ok(())
        } else {
            Err(invalid())
        };
    }
    if let Some(name) = relative.strip_prefix("_deletions/") {
        let name = name
            .strip_suffix(".arrow")
            .or_else(|| name.strip_suffix(".bin"))
            .ok_or_else(invalid)?;
        let parts = name.split('-').collect::<Vec<_>>();
        let [fragment, version, id] = parts.as_slice() else {
            return Err(invalid());
        };
        for part in [fragment, version, id] {
            let parsed = part.parse::<u64>().map_err(|_| invalid())?;
            if parsed.to_string() != *part {
                return Err(invalid());
            }
        }
        return Ok(());
    }
    Err(invalid())
}

pub(super) fn decode_indices(indices: Vec<pb::IndexMetadata>) -> Result<Vec<IndexMetadata>, LanceManifestError> {
    indices
        .into_iter()
        .map(|index| {
            if index.clustering_id.is_some()
                || index.created_at.is_some_and(|value| {
                    i64::try_from(value)
                        .ok()
                        .and_then(chrono::DateTime::from_timestamp_millis)
                        .is_none()
                })
            {
                return Err(LanceManifestError::UnsupportedFormat {
                    reason: "unsupported index clustering or timestamp",
                });
            }
            let bitmap_length = index.fragment_bitmap.len();
            let decoded =
                IndexMetadata::try_from(index).map_err(|source| LanceManifestError::engine("decode index metadata", source))?;
            if decoded
                .fragment_bitmap
                .as_ref()
                .is_some_and(|bitmap| bitmap.serialized_size() != bitmap_length)
            {
                return Err(LanceManifestError::CorruptManifest {
                    reason: "index fragment bitmap contains trailing or unsupported bytes",
                });
            }
            Ok(decoded)
        })
        .collect()
}

pub(super) fn validate_indices(
    indices: &[IndexMetadata],
    manifest: &Manifest,
    definition: &VectorIndexManifestSpec,
) -> Result<(), LanceManifestError> {
    if indices.len() > 2 {
        return Err(LanceManifestError::UnsupportedFormat {
            reason: "at most two logical indices (ANN and key BTree) are supported",
        });
    }
    let vector = manifest.schema.field("vector").ok_or(LanceManifestError::SchemaMismatch {
        reason: "vector field is absent",
    })?;
    let key_field = manifest.schema.field("key").ok_or(LanceManifestError::SchemaMismatch {
        reason: "key field is absent",
    })?;
    let mut seen_names = BTreeSet::new();
    for index in indices {
        if index.uuid.is_nil()
            || !seen_names.insert(index.name.as_str())
            || !index.covering_fields.is_empty()
            || index.base_id.is_some()
            || index.index_version < 0
            || index.dataset_version == 0
            || index.dataset_version > manifest.version
            || index.fragment_bitmap.is_none()
        {
            return Err(LanceManifestError::UnsupportedFormat {
                reason: "unsupported index identity, version or coverage",
            });
        }
        match index.name.as_str() {
            ANN_INDEX_NAME => {
                if index.fields != [vector.id] {
                    return Err(LanceManifestError::UnsupportedFormat {
                        reason: "ANN index must target the vector field",
                    });
                }
                let details = index.index_details.as_ref().ok_or(LanceManifestError::CorruptManifest {
                    reason: "ANN details are absent",
                })?;
                if !details.type_url.ends_with("VectorIndexDetails") {
                    return Err(LanceManifestError::UnsupportedFormat {
                        reason: "unsupported ANN details type",
                    });
                }
                let details = lance_index::pb::VectorIndexDetails::decode(details.value.as_slice())
                    .map_err(|source| LanceManifestError::Protobuf { source })?;
                let metric = match definition.distance_metric {
                    super::schema::VectorDistanceMetric::Euclidean => 0,
                    super::schema::VectorDistanceMetric::Cosine => 1,
                };
                use lance_index::pb::vector_index_details::Compression;
                if details.metric_type != metric
                    || details.hnsw_index_config.is_some()
                    || !matches!(
                        details.compression,
                        None | Some(Compression::Flat(_) | Compression::Sq(_) | Compression::Pq(_))
                    )
                {
                    return Err(LanceManifestError::UnsupportedFormat {
                        reason: "ANN requires the configured metric and Flat, SQ or PQ quantization",
                    });
                }
            }
            KEY_BTREE_INDEX_NAME => {
                if index.fields != [key_field.id] {
                    return Err(LanceManifestError::UnsupportedFormat {
                        reason: "key BTree index must target the key field",
                    });
                }
                let details = index.index_details.as_ref().ok_or(LanceManifestError::CorruptManifest {
                    reason: "key BTree details are absent",
                })?;
                if !details.type_url.ends_with("BTreeIndexDetails") {
                    return Err(LanceManifestError::UnsupportedFormat {
                        reason: "unsupported key BTree details type",
                    });
                }
                lance_index::pbold::BTreeIndexDetails::decode(details.value.as_slice())
                    .map_err(|source| LanceManifestError::Protobuf { source })?;
            }
            _ => {
                return Err(LanceManifestError::UnsupportedFormat {
                    reason: "unsupported Vector index name",
                });
            }
        }
        index_objects(index, None)?;
    }
    Ok(())
}

fn index_objects(
    index: &IndexMetadata,
    resource: Option<&CatalogResourceIdentity>,
) -> Result<Vec<ManifestObjectReference>, LanceManifestError> {
    let files = index.files.as_ref().ok_or(LanceManifestError::ReferenceMismatch {
        reason: "index file size table is absent",
    })?;
    if files.is_empty() {
        return Err(LanceManifestError::ReferenceMismatch {
            reason: "index requires at least one file",
        });
    }
    let mut names = BTreeSet::new();
    let mut references = Vec::new();
    for file in files {
        if !is_safe_index_file_name(&file.path) || !names.insert(file.path.as_str()) || file.size_bytes == 0 {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "index file name, size or uniqueness is invalid",
            });
        }
        if let Some(resource) = resource {
            references.push(ManifestObjectReference {
                key: CatalogObjectKey::try_new(format!("{}_indices/{}/{}", resource.dataset_prefix(), index.uuid, file.path))?,
                expected_size: NonZeroU64::new(file.size_bytes),
            });
        }
    }
    Ok(references)
}

pub(super) fn index_references(
    indices: &[IndexMetadata],
    resource: &CatalogResourceIdentity,
) -> Result<Vec<ManifestObjectReference>, LanceManifestError> {
    indices.iter().try_fold(Vec::new(), |mut references, index| {
        references.extend(index_objects(index, Some(resource))?);
        Ok(references)
    })
}

pub(super) fn inverted_references(
    inverted: Option<&super::inverted::InvertedIndexManifest>,
    manifest: &Manifest,
    resource: &CatalogResourceIdentity,
) -> Result<Vec<ManifestObjectReference>, LanceManifestError> {
    let Some(inverted) = inverted else {
        return Ok(Vec::new());
    };
    inverted.validate(Some(resource), None, &manifest.fragments)?;
    let mut paths = BTreeSet::new();
    let mut references = Vec::with_capacity(inverted.artifacts.len());
    for artifact in &inverted.artifacts {
        if !is_safe_index_file_name(INVERTED_INDEX_FILE_NAME) {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "inverted artifact file name is invalid",
            });
        }
        let expected_size = NonZeroU64::new(artifact.size_bytes).ok_or(LanceManifestError::ReferenceMismatch {
            reason: "inverted artifact file size must be positive",
        })?;
        let key = artifact.object_key(resource)?;
        if !paths.insert(key.as_str().to_owned()) {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "inverted artifact file path appears more than once",
            });
        }
        references.push(ManifestObjectReference {
            key,
            expected_size: Some(expected_size),
        });
    }
    Ok(references)
}

pub(super) fn is_maintenance_transaction(transaction: &pb::Transaction) -> bool {
    matches!(
        transaction.operation,
        Some(
            pb::transaction::Operation::CreateIndex(_)
                | pb::transaction::Operation::ReserveFragments(_)
                | pb::transaction::Operation::Rewrite(_)
        )
    )
}
