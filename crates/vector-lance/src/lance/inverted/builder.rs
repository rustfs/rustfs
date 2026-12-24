// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Per-field, per-fragment inverted index builder and fresh ground-truth reconstructor
//! sharing the exact `lance::text` analyzer and `lance::dataset` metadata pipeline.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use futures::TryStreamExt;
use lance::{
    Dataset,
    deps::arrow_array::{ArrayRef, RecordBatch, StringArray, UInt64Array},
};
use lance_tokenizer::TextAnalyzer;
use object_store_lance::{ObjectStore as _, PutOptions, PutPayload, path::Path};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    lance::{
        DatasetError, LanceManifestError, SearchConfiguration, VectorIndexManifestSpec,
        dataset::{decode_record_metadata, required_array},
        object_store::ManagedObjectStore,
        schema::{FILTER_METADATA_COLUMN, PAYLOAD_METADATA_COLUMN},
        text::{Frequencies, analyzer, extract_field_terms, field_length},
    },
    table_catalog::CatalogResourceIdentity,
};

use super::{
    coverage::{
        InvertedArtifactRef, InvertedIndexManifest, PendingFieldBuild, PendingFragmentInvertedBuild,
        plan_inverted_coverage_transition,
    },
    format::{
        FragmentDeletionState, FragmentInvertedHeader, FragmentInvertedIndex, InvertedPosting, InvertedTermEntry,
        MAX_INVERTED_ARTIFACT_BYTES, RowFieldLength,
    },
};

const INVERTED_SCAN_BATCH_ROWS: usize = 128;
const INVERTED_SCAN_BATCH_BYTES: u64 = 2 * 1024 * 1024;
const INVERTED_IO_BUFFER_BYTES: u64 = 8 * 1024 * 1024;

struct FieldAccumulator {
    field_name: String,
    language: Option<String>,
    config_version: u64,
    analyzer: TextAnalyzer,
    doc_lengths: Vec<RowFieldLength>,
    total_tokens: u64,
    postings_by_term: BTreeMap<String, Vec<InvertedPosting>>,
}

impl FieldAccumulator {
    fn try_new(target: &PendingFieldBuild) -> Result<Self, DatasetError> {
        Ok(Self {
            field_name: target.field_name.clone(),
            language: target.language.clone(),
            config_version: target.config_version,
            analyzer: analyzer(target.language.as_deref())?,
            doc_lengths: Vec::new(),
            total_tokens: 0,
            postings_by_term: BTreeMap::new(),
        })
    }

    fn into_fragment_index(
        self,
        bucket_incarnation: Uuid,
        table_id: &str,
        fragment_id: u64,
        physical_rows: u32,
        deletion: Option<FragmentDeletionState>,
        live_rows: u32,
    ) -> Result<FragmentInvertedIndex, LanceManifestError> {
        let mut terms = Vec::with_capacity(self.postings_by_term.len());
        for (term, postings) in self.postings_by_term {
            let doc_freq = u32::try_from(postings.len()).map_err(|_| LanceManifestError::CorruptManifest {
                reason: "inverted posting document frequency overflow",
            })?;
            terms.push(InvertedTermEntry {
                term,
                doc_freq,
                postings,
            });
        }
        let index = FragmentInvertedIndex {
            header: FragmentInvertedHeader {
                bucket_incarnation,
                table_id: table_id.to_owned(),
                field_name: self.field_name,
                language: self.language,
                field_config_version: self.config_version,
                fragment_id,
                physical_rows,
                deletion,
            },
            live_rows,
            total_tokens: self.total_tokens,
            doc_lengths: self.doc_lengths,
            terms,
        };
        index.validate()?;
        Ok(index)
    }
}

fn process_fragment_batch(
    batch: &RecordBatch,
    fragment_id: u64,
    physical_rows: u32,
    need_filter: bool,
    need_payload: bool,
    mut prev_row_offset: Option<u32>,
    mut accumulators: Vec<FieldAccumulator>,
) -> Result<(Vec<FieldAccumulator>, Option<u32>, u32), DatasetError> {
    let row_ids = required_array::<UInt64Array>(batch, "_rowid")?;
    let null_col: ArrayRef = Arc::new(StringArray::new_null(batch.num_rows()));
    let filter_col = if need_filter {
        batch
            .column_by_name(FILTER_METADATA_COLUMN)
            .ok_or(DatasetError::InvalidColumn {
                column: FILTER_METADATA_COLUMN,
            })?
    } else {
        &null_col
    };
    let payload_col = if need_payload {
        batch
            .column_by_name(PAYLOAD_METADATA_COLUMN)
            .ok_or(DatasetError::InvalidColumn {
                column: PAYLOAD_METADATA_COLUMN,
            })?
    } else {
        &null_col
    };

    let batch_rows = u32::try_from(batch.num_rows()).map_err(|_| DatasetError::InvalidOffset)?;
    for row in 0..batch.num_rows() {
        let raw_row_id = row_ids.value(row);
        let observed_fragment = raw_row_id >> 32;
        let row_offset = u32::try_from(raw_row_id & 0xFFFF_FFFF).map_err(|_| DatasetError::InvalidOffset)?;
        if observed_fragment != fragment_id
            || row_offset >= physical_rows
            || prev_row_offset.is_some_and(|prev| row_offset <= prev)
        {
            return Err(LanceManifestError::CorruptManifest {
                reason: "fragment scan produced an out-of-range or non-monotonic row identifier",
            }
            .into());
        }
        prev_row_offset = Some(row_offset);

        let metadata = decode_record_metadata(filter_col, payload_col, row)?;
        for acc in &mut accumulators {
            let mut counts = Frequencies::new();
            extract_field_terms(&mut acc.analyzer, metadata.as_ref().and_then(|map| map.get(&acc.field_name)), &mut counts);
            if counts.is_empty() {
                continue;
            }
            let len = field_length(&counts)?;
            acc.doc_lengths.push(RowFieldLength {
                row_offset,
                field_len: len,
            });
            acc.total_tokens = acc
                .total_tokens
                .checked_add(u64::from(len))
                .ok_or(LanceManifestError::CorruptManifest {
                    reason: "fragment inverted index token count overflowed",
                })?;
            for (term, tf) in counts {
                acc.postings_by_term
                    .entry(term)
                    .or_default()
                    .push(InvertedPosting { row_offset, tf });
            }
        }
    }
    Ok((accumulators, prev_row_offset, batch_rows))
}

/// Build in-memory [`FragmentInvertedIndex`] instances for one Lance fragment by streaming
/// its live rows through the shared analyzer pipeline.
pub(in crate::lance) async fn build_in_memory_fragment_indices(
    dataset: &Dataset,
    resource: &CatalogResourceIdentity,
    non_filterable_keys: &BTreeSet<String>,
    pending: &PendingFragmentInvertedBuild,
    objects: Option<&ManagedObjectStore>,
) -> Result<Vec<FragmentInvertedIndex>, DatasetError> {
    let bucket = resource.vector_bucket().ok_or(LanceManifestError::ResourceMismatch {
        reason: "inverted index requires a Vector bucket identity",
    })?;
    let bucket_incarnation = bucket.incarnation().as_uuid();
    let table_id = resource.table_id().as_str().to_owned();

    let mut accumulators = pending
        .fields
        .iter()
        .map(FieldAccumulator::try_new)
        .collect::<Result<Vec<_>, DatasetError>>()?;

    let mut live_rows = 0_u32;
    if pending.fragment.num_rows() != Some(0) {
        let need_filter = pending
            .fields
            .iter()
            .any(|field| !non_filterable_keys.contains(&field.field_name));
        let need_payload = pending
            .fields
            .iter()
            .any(|field| non_filterable_keys.contains(&field.field_name));
        let mut columns = Vec::with_capacity(2);
        if need_filter {
            columns.push(FILTER_METADATA_COLUMN);
        }
        if need_payload {
            columns.push(PAYLOAD_METADATA_COLUMN);
        }

        let mut scanner = dataset.scan();
        if columns.is_empty() {
            scanner.empty_project()?;
        } else {
            scanner.project(&columns)?;
        }
        scanner
            .with_fragments(vec![pending.fragment.clone()])
            .with_row_id()
            .scan_in_order(true)
            .use_scalar_index(false)
            .batch_size(INVERTED_SCAN_BATCH_ROWS)
            .batch_size_bytes(INVERTED_SCAN_BATCH_BYTES)
            .batch_readahead(1)
            .fragment_readahead(1)
            .io_buffer_size(INVERTED_IO_BUFFER_BYTES);

        let mut stream = scanner.try_into_stream().await?;
        let mut prev_row_offset: Option<u32> = None;
        let fragment_id = pending.fragment.id;
        let physical_rows = pending.physical_rows;

        while let Some(batch) = stream.try_next().await? {
            if let Some(objects) = objects {
                objects.check_admission()?;
            }
            let _batch_memory = objects
                .map(|store| store.budget_memory(batch.get_array_memory_size() as u64))
                .transpose()?;
            let moved_accumulators = accumulators;
            let (next_accumulators, next_offset, batch_rows) = tokio::task::spawn_blocking(move || {
                process_fragment_batch(
                    &batch,
                    fragment_id,
                    physical_rows,
                    need_filter,
                    need_payload,
                    prev_row_offset,
                    moved_accumulators,
                )
            })
            .await
            .map_err(|source| LanceManifestError::Storage {
                operation: "tokenize fragment full-text fields",
                source: Box::new(source),
            })??;
            accumulators = next_accumulators;
            prev_row_offset = next_offset;
            live_rows = live_rows.checked_add(batch_rows).ok_or(LanceManifestError::CorruptManifest {
                reason: "fragment live row count overflowed",
            })?;
        }
    }

    let fragment_id = pending.fragment.id;
    let physical_rows = pending.physical_rows;
    let deletion = pending.deletion;
    tokio::task::spawn_blocking(move || {
        accumulators
            .into_iter()
            .map(|acc| acc.into_fragment_index(bucket_incarnation, &table_id, fragment_id, physical_rows, deletion, live_rows))
            .collect::<Result<Vec<_>, LanceManifestError>>()
    })
    .await
    .map_err(|source| LanceManifestError::Storage {
        operation: "finalize fragment inverted index structures",
        source: Box::new(source),
    })?
    .map_err(DatasetError::from)
}

/// Build, persist to managed storage, and read-back-verify all pending fragment inverted artifacts.
pub(in crate::lance) async fn build_and_persist_fragment_artifacts(
    dataset: &Dataset,
    resource: &CatalogResourceIdentity,
    non_filterable_keys: &BTreeSet<String>,
    pending_fragments: &[PendingFragmentInvertedBuild],
    objects: &ManagedObjectStore,
) -> Result<Vec<InvertedArtifactRef>, LanceManifestError> {
    let mut created_refs = Vec::new();
    for pending in pending_fragments {
        objects.check_admission()?;
        let built = build_in_memory_fragment_indices(dataset, resource, non_filterable_keys, pending, Some(objects))
            .await
            .map_err(dataset_to_manifest_error)?;
        let encoded_items = tokio::task::spawn_blocking(move || {
            built
                .into_iter()
                .map(|artifact| {
                    let stats = artifact.stats();
                    let (bytes, sha256) = artifact.encode()?;
                    Ok::<_, LanceManifestError>((artifact.header, stats, bytes, sha256))
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .await
        .map_err(|source| LanceManifestError::Storage {
            operation: "encode fragment inverted index artifacts",
            source: Box::new(source),
        })??;

        for (header, stats, bytes, expected_sha256) in encoded_items {
            objects.check_admission()?;
            let artifact_id = Uuid::new_v4();
            let size_bytes = bytes.len() as u64;
            let content_sha256 = hex_simd::encode_to_string(expected_sha256, hex_simd::AsciiCase::Lower);
            let artifact_ref = InvertedArtifactRef {
                artifact_id,
                field_name: header.field_name,
                field_config_version: header.field_config_version,
                fragment_id: header.fragment_id,
                physical_rows: header.physical_rows,
                deletion: header.deletion,
                live_rows: stats.live_rows,
                num_docs: stats.num_docs,
                total_tokens: stats.total_tokens,
                term_count: stats.term_count,
                size_bytes,
                content_sha256,
            };
            let key = artifact_ref.object_key(resource)?;
            let path = Path::from(key.as_str());
            objects
                .put_opts(&path, PutPayload::from_bytes(bytes.clone()), PutOptions::default())
                .await?;

            // Immediate read-back SHA-256 checksum & length verification before manifest publication.
            let read_back = objects.read_data_bytes(&key, MAX_INVERTED_ARTIFACT_BYTES as u64).await?;
            if read_back.len() as u64 != size_bytes {
                return Err(LanceManifestError::LengthMismatch {
                    expected: size_bytes,
                    actual: read_back.len() as u64,
                });
            }
            let actual_sha256: [u8; 32] = Sha256::digest(&read_back).into();
            if actual_sha256 != expected_sha256 {
                return Err(LanceManifestError::DigestMismatch);
            }
            created_refs.push(artifact_ref);
        }
    }
    Ok(created_refs)
}

/// Rebuild fresh ground-truth [`FragmentInvertedIndex`] instances from scratch across `dataset`
/// for every covered `(field_name, fragment_id)` expected by `search` and `expected_manifest`.
pub async fn build_ground_truth_from_dataset(
    dataset: &Dataset,
    resource: &CatalogResourceIdentity,
    index: &VectorIndexManifestSpec,
    expected_manifest: Option<&InvertedIndexManifest>,
) -> Result<BTreeMap<(String, u64), FragmentInvertedIndex>, DatasetError> {
    let search: &SearchConfiguration = &index.search;
    if search.fields.is_empty() {
        return Ok(BTreeMap::new());
    }
    let transition = plan_inverted_coverage_transition(None, None, &[], search, &dataset.manifest().fragments)?.ok_or(
        LanceManifestError::CorruptManifest {
            reason: "non-empty search configuration produced no coverage plan",
        },
    )?;

    let mut ground_truth = BTreeMap::new();
    for mut pending in transition.pending_fragments {
        if let Some(manifest) = expected_manifest {
            for target in &mut pending.fields {
                if let Some(cfg) = manifest.fields.get(&target.field_name) {
                    target.config_version = cfg.config_version;
                }
            }
        }
        let built =
            build_in_memory_fragment_indices(dataset, resource, &index.non_filterable_metadata_keys, &pending, None).await?;
        for artifact in built {
            ground_truth.insert((artifact.header.field_name.clone(), artifact.header.fragment_id), artifact);
        }
    }
    Ok(ground_truth)
}

fn dataset_to_manifest_error(error: DatasetError) -> LanceManifestError {
    match error {
        DatasetError::Manifest(err) => err,
        DatasetError::Budget(err) => LanceManifestError::Budget(err),
        DatasetError::Engine(err) => LanceManifestError::Engine {
            operation: "scan fragment for inverted index",
            source: err,
        },
        other => LanceManifestError::Storage {
            operation: "build fragment inverted index",
            source: Box::new(other),
        },
    }
}
