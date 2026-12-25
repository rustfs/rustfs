// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Manifest coverage metadata, field configuration version tracking, and
//! incremental fragment coverage transition planning for full-text inverted indices.

use std::collections::{BTreeMap, BTreeSet};

use lance_table::format::{Fragment, Manifest};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    lance::{LanceManifestError, SearchConfiguration, files::INVERTED_INDEX_FILE_NAME},
    table_catalog::{CatalogFormat, CatalogObjectKey, CatalogResourceIdentity},
};

use super::format::{FragmentBm25Stats, FragmentDeletionState, FragmentInvertedHeader, FragmentInvertedIndex};

/// Table metadata key storing the bound per-field, per-fragment inverted index manifest.
pub(crate) const VECTOR_INVERTED_INDEX_KEY: &str = "rustfs.vector.inverted.v1";

/// Monotonic field configuration entry binding an active or building field to its analyzer and version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldInvertedConfiguration {
    pub config_version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
}

/// Persisted reference to one immutable per-`(field, config_version, fragment)` inverted index file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvertedArtifactRef {
    #[serde(deserialize_with = "crate::lance::manifest::deserialize_uuid")]
    pub artifact_id: Uuid,
    pub field_name: String,
    pub field_config_version: u64,
    pub fragment_id: u64,
    pub physical_rows: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletion: Option<FragmentDeletionState>,
    pub live_rows: u32,
    pub num_docs: u32,
    pub total_tokens: u64,
    pub term_count: u32,
    pub size_bytes: u64,
    #[serde(deserialize_with = "crate::lance::manifest::deserialize_sha256")]
    pub content_sha256: String,
}

impl InvertedArtifactRef {
    /// Return the canonical managed object key (`<dataset_prefix>_indices/<artifact_id>/inverted.rfts`).
    ///
    /// # Errors
    /// Returns [`LanceManifestError`] if the resulting key fails Catalog key validation.
    pub fn object_key(&self, resource: &CatalogResourceIdentity) -> Result<CatalogObjectKey, LanceManifestError> {
        if self.artifact_id.is_nil() {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "inverted artifact identifier must be non-nil",
            });
        }
        Ok(CatalogObjectKey::try_new(format!(
            "{}_indices/{}/{}",
            resource.dataset_prefix(),
            self.artifact_id,
            INVERTED_INDEX_FILE_NAME
        ))?)
    }

    /// Decode the 64-character lowercase hexadecimal `content_sha256` into 32 bytes.
    ///
    /// # Errors
    /// Returns [`LanceManifestError::CorruptManifest`] if `content_sha256` is not 64 lowercase hex characters.
    pub fn content_sha256_bytes(&self) -> Result<[u8; 32], LanceManifestError> {
        if self.content_sha256.len() != 64
            || !self
                .content_sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(LanceManifestError::CorruptManifest {
                reason: "inverted artifact SHA-256 must contain 64 lowercase hexadecimal characters",
            });
        }
        let mut out = [0_u8; 32];
        hex_simd::decode(self.content_sha256.as_bytes(), hex_simd::Out::from_slice(&mut out)).map_err(|_| {
            LanceManifestError::CorruptManifest {
                reason: "inverted artifact SHA-256 hexadecimal decoding failed",
            }
        })?;
        Ok(out)
    }

    /// Verify that a decoded [`FragmentInvertedIndex`] matches every bound attribute of this reference.
    ///
    /// # Errors
    /// Returns [`LanceManifestError`] if any identity, configuration version, fragment, deletion state,
    /// or BM25 statistic differs from this manifest reference.
    pub fn verify_decoded(
        &self,
        decoded: &FragmentInvertedIndex,
        resource: &CatalogResourceIdentity,
        expected_language: Option<&str>,
    ) -> Result<(), LanceManifestError> {
        self.verify_summary(&decoded.header, &decoded.stats(), resource, expected_language)
    }

    pub(super) fn verify_summary(
        &self,
        header: &FragmentInvertedHeader,
        stats: &FragmentBm25Stats,
        resource: &CatalogResourceIdentity,
        expected_language: Option<&str>,
    ) -> Result<(), LanceManifestError> {
        let bucket = resource.vector_bucket().ok_or(LanceManifestError::ResourceMismatch {
            reason: "inverted index requires a Vector bucket identity",
        })?;
        if header.bucket_incarnation != bucket.incarnation().as_uuid()
            || header.table_id != resource.table_id().as_str()
            || header.field_name != self.field_name
            || header.language.as_deref() != expected_language
            || header.field_config_version != self.field_config_version
            || header.fragment_id != self.fragment_id
            || header.physical_rows != self.physical_rows
            || header.deletion != self.deletion
            || stats.live_rows != self.live_rows
            || stats.num_docs != self.num_docs
            || stats.total_tokens != self.total_tokens
            || stats.term_count != self.term_count
        {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "decoded inverted artifact header or BM25 summary differs from its manifest reference",
            });
        }
        Ok(())
    }
}

/// Compact Catalog descriptor summary binding a Catalog conditional commit to its inverted index state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FieldCoverageSummaryV1 {
    pub config_version: u64,
    pub building: bool,
    pub covered_fragments: u32,
    pub total_fragments: u32,
}

/// Summary stored inside `LanceManifestDescriptorV1` for atomic Catalog conditional publication.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct InvertedDescriptorSummaryV1 {
    #[serde(deserialize_with = "crate::lance::manifest::deserialize_sha256")]
    pub manifest_sha256: String,
    pub next_config_version: u64,
    pub fields: BTreeMap<String, FieldCoverageSummaryV1>,
}

/// Complete persisted inverted index coverage manifest stored in `Manifest.table_metadata`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvertedIndexManifest {
    pub encoding_version: u16,
    #[serde(deserialize_with = "crate::lance::manifest::deserialize_uuid")]
    pub bucket_incarnation: Uuid,
    pub table_id: String,
    pub next_config_version: u64,
    pub fields: BTreeMap<String, FieldInvertedConfiguration>,
    pub artifacts: Vec<InvertedArtifactRef>,
}

impl InvertedIndexManifest {
    /// Construct the initial empty-fragment inverted index manifest for a newly created index.
    ///
    /// Returns `Ok(None)` when `search.fields` is empty so non-full-text manifests omit the metadata key.
    ///
    /// # Errors
    /// Returns [`LanceManifestError`] if `resource` is not a Lance Vector resource or `search` is invalid.
    pub fn initial(resource: &CatalogResourceIdentity, search: &SearchConfiguration) -> Result<Option<Self>, LanceManifestError> {
        search.validate()?;
        if search.fields.is_empty() {
            return Ok(None);
        }
        let bucket = resource.vector_bucket().ok_or(LanceManifestError::ResourceMismatch {
            reason: "Lance inverted index requires a Vector bucket identity",
        })?;
        if resource.format() != CatalogFormat::Lance {
            return Err(LanceManifestError::ResourceMismatch {
                reason: "resource format must be Lance",
            });
        }
        let mut next_config_version = 1_u64;
        let mut fields = BTreeMap::new();
        for (name, language) in &search.fields {
            fields.insert(
                name.clone(),
                FieldInvertedConfiguration {
                    config_version: next_config_version,
                    language: language.clone(),
                },
            );
            next_config_version = next_config_version
                .checked_add(1)
                .ok_or(LanceManifestError::CorruptManifest {
                    reason: "inverted field config version overflow",
                })?;
        }
        Ok(Some(Self {
            encoding_version: 1,
            bucket_incarnation: bucket.incarnation().as_uuid(),
            table_id: resource.table_id().as_str().to_owned(),
            next_config_version,
            fields,
            artifacts: Vec::new(),
        }))
    }

    /// Encode this inverted manifest to canonical JSON for `Manifest.table_metadata`.
    pub fn encode_json(&self) -> Result<String, LanceManifestError> {
        Ok(serde_json::to_string(self)?)
    }

    /// Compute the deterministic Catalog descriptor summary for `raw_json` and `manifest`.
    pub(crate) fn descriptor_summary(
        &self,
        raw_json: &str,
        search: &SearchConfiguration,
        fragments: &[Fragment],
    ) -> Result<InvertedDescriptorSummaryV1, LanceManifestError> {
        let total_fragments = u32::try_from(fragments.len()).map_err(|_| LanceManifestError::CorruptManifest {
            reason: "fragment count exceeds u32",
        })?;
        let mut fields = BTreeMap::new();
        for (field_name, cfg) in &self.fields {
            let covered = self
                .artifacts
                .iter()
                .filter(|art| art.field_name == *field_name && art.field_config_version == cfg.config_version)
                .count();
            let covered_fragments = u32::try_from(covered).map_err(|_| LanceManifestError::CorruptManifest {
                reason: "covered fragment count exceeds u32",
            })?;
            fields.insert(
                field_name.clone(),
                FieldCoverageSummaryV1 {
                    config_version: cfg.config_version,
                    building: search.is_building(field_name),
                    covered_fragments,
                    total_fragments,
                },
            );
        }
        let manifest_sha256 = hex_simd::encode_to_string(Sha256::digest(raw_json.as_bytes()), hex_simd::AsciiCase::Lower);
        Ok(InvertedDescriptorSummaryV1 {
            manifest_sha256,
            next_config_version: self.next_config_version,
            fields,
        })
    }

    /// Return the artifact covering `(field_name, fragment_id)` if present.
    pub fn artifact_for(&self, field_name: &str, fragment_id: u64) -> Option<&InvertedArtifactRef> {
        let idx = self
            .artifacts
            .binary_search_by(|art| {
                art.field_name
                    .as_str()
                    .cmp(field_name)
                    .then_with(|| art.fragment_id.cmp(&fragment_id))
            })
            .ok()?;
        self.artifacts.get(idx)
    }

    /// Return all artifact references for `field_name` in ascending `fragment_id` order.
    pub fn artifacts_for_field(&self, field_name: &str) -> Vec<&InvertedArtifactRef> {
        self.artifacts.iter().filter(|art| art.field_name == field_name).collect()
    }

    /// Return the sorted IDs of `fragments` that do not yet have a persisted inverted artifact for `field_name`.
    pub fn uncovered_fragment_ids(&self, field_name: &str, fragments: &[Fragment]) -> Vec<u64> {
        let mut ids: Vec<u64> = fragments
            .iter()
            .map(|fragment| fragment.id)
            .filter(|&fragment_id| self.artifact_for(field_name, fragment_id).is_none())
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Decode and validate the optional `VECTOR_INVERTED_INDEX_KEY` entry from `Manifest`.
    ///
    /// Legacy pre-PR06 manifests and initial empty `v1` manifests do not carry
    /// `VECTOR_INVERTED_INDEX_KEY` and decode cleanly to `Ok(None)`.
    ///
    /// # Errors
    /// Returns [`LanceManifestError`] if the JSON is malformed or if any present artifact
    /// mismatches `resource`, `bound_search`, or `manifest.fragments`.
    pub fn decode_from_manifest(
        manifest: &Manifest,
        resource: Option<&CatalogResourceIdentity>,
        bound_search: Option<&SearchConfiguration>,
    ) -> Result<Option<Self>, LanceManifestError> {
        let Some(raw) = manifest.table_metadata.get(VECTOR_INVERTED_INDEX_KEY) else {
            return Ok(None);
        };
        let decoded: Self = serde_json::from_str(raw)?;
        decoded.validate(resource, bound_search, &manifest.fragments)?;
        Ok(Some(decoded))
    }

    /// Validate all structural, resource-binding, configuration-version, and fragment-coverage invariants.
    pub fn validate(
        &self,
        resource: Option<&CatalogResourceIdentity>,
        bound_search: Option<&SearchConfiguration>,
        fragments: &[Fragment],
    ) -> Result<(), LanceManifestError> {
        if self.encoding_version != 1 {
            return Err(LanceManifestError::UnsupportedFormat {
                reason: "unsupported inverted index manifest encoding version",
            });
        }
        if self.bucket_incarnation.is_nil() || self.table_id.is_empty() || self.next_config_version == 0 {
            return Err(LanceManifestError::CorruptManifest {
                reason: "inverted index manifest identity or config version counter is invalid",
            });
        }
        if let Some(resource) = resource {
            let bucket = resource.vector_bucket().ok_or(LanceManifestError::ResourceMismatch {
                reason: "inverted index manifest requires a Vector bucket",
            })?;
            if self.bucket_incarnation != bucket.incarnation().as_uuid() || self.table_id != resource.table_id().as_str() {
                return Err(LanceManifestError::ResourceMismatch {
                    reason: "inverted index manifest binding differs from resource identity",
                });
            }
        }

        let mut seen_versions = BTreeSet::new();
        for (field_name, cfg) in &self.fields {
            if !(1..=63).contains(&field_name.chars().count())
                || cfg.config_version == 0
                || cfg.config_version >= self.next_config_version
                || !seen_versions.insert(cfg.config_version)
            {
                return Err(LanceManifestError::CorruptManifest {
                    reason: "inverted index field configuration version is invalid or duplicated",
                });
            }
            if let Some(lang) = cfg.language.as_deref()
                && !matches!(lang, "en" | "fr" | "es" | "pt" | "it" | "de" | "nl" | "zh" | "ja" | "ko")
            {
                return Err(LanceManifestError::SchemaMismatch {
                    reason: "inverted index field configuration language is unsupported",
                });
            }
        }

        if let Some(search) = bound_search
            && (self.fields.len() != search.fields.len()
                || search
                    .fields
                    .iter()
                    .any(|(name, lang)| self.fields.get(name).is_none_or(|cfg| &cfg.language != lang)))
        {
            return Err(LanceManifestError::ResourceMismatch {
                reason: "inverted index field set differs from bound search configuration",
            });
        }

        let mut fragment_states = BTreeMap::new();
        for fragment in fragments {
            let physical_rows = fragment
                .physical_rows
                .and_then(|rows| u32::try_from(rows).ok())
                .filter(|rows| *rows > 0)
                .ok_or(LanceManifestError::CorruptManifest {
                    reason: "fragment physical_rows is missing or invalid",
                })?;
            let deletion = FragmentDeletionState::from_lance(fragment.deletion_file.as_ref(), physical_rows)?;
            fragment_states.insert(fragment.id, (physical_rows, deletion));
        }

        let mut seen_artifact_ids = BTreeSet::new();
        let mut prev_key: Option<(&str, u64)> = None;
        for artifact in &self.artifacts {
            let key = (artifact.field_name.as_str(), artifact.fragment_id);
            if artifact.artifact_id.is_nil()
                || !seen_artifact_ids.insert(artifact.artifact_id)
                || prev_key.is_some_and(|prev| key <= prev)
                || artifact.size_bytes == 0
                || artifact.size_bytes > super::format::MAX_INVERTED_ARTIFACT_BYTES as u64
            {
                return Err(LanceManifestError::CorruptManifest {
                    reason: "inverted index artifact reference is unsorted, duplicated, or has invalid size",
                });
            }
            prev_key = Some(key);
            let _ = artifact.content_sha256_bytes()?;
            let Some(field_cfg) = self.fields.get(&artifact.field_name) else {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "inverted artifact references an unconfigured field",
                });
            };
            if field_cfg.config_version != artifact.field_config_version {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "inverted artifact config_version differs from active field config_version",
                });
            }
            let Some(&(expected_physical_rows, expected_deletion)) = fragment_states.get(&artifact.fragment_id) else {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "inverted artifact references a non-existent fragment",
                });
            };
            if artifact.physical_rows != expected_physical_rows || artifact.deletion != expected_deletion {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "inverted artifact physical rows or deletion vector differs from fragment state",
                });
            }
            let max_live = expected_physical_rows - expected_deletion.map_or(0, |d| d.num_deleted_rows);
            if artifact.live_rows > max_live
                || artifact.num_docs > artifact.live_rows
                || (artifact.num_docs == 0 && (artifact.total_tokens != 0 || artifact.term_count != 0))
            {
                return Err(LanceManifestError::CorruptManifest {
                    reason: "inverted artifact live row or BM25 summary counts are inconsistent",
                });
            }
        }

        Ok(())
    }
}

/// One field build target for a single dirty or newly written Lance fragment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PendingFieldBuild {
    pub field_name: String,
    pub language: Option<String>,
    pub config_version: u64,
}

/// One dirty or newly written Lance fragment and the configured fields that need artifacts built for it.
#[derive(Debug, Clone)]
pub(crate) struct PendingFragmentInvertedBuild {
    pub fragment: Fragment,
    pub physical_rows: u32,
    pub deletion: Option<FragmentDeletionState>,
    pub fields: Vec<PendingFieldBuild>,
}

/// Planned coverage transition from `base` to a candidate manifest before writing new artifacts.
#[derive(Debug, Clone)]
pub(crate) struct PlannedInvertedCoverageTransition {
    pub next_config_version: u64,
    pub fields: BTreeMap<String, FieldInvertedConfiguration>,
    pub reused_artifacts: Vec<InvertedArtifactRef>,
    pub pending_fragments: Vec<PendingFragmentInvertedBuild>,
}

/// Plan the exact inverted index coverage transition for a candidate manifest.
///
/// - Preserves `config_version` for unchanged fields.
/// - Assigns strictly increasing `config_version`s for newly added fields (including re-added fields).
/// - Drops removed fields and all retired/deleted/compacted fragment coverage.
/// - Reuses existing immutable `InvertedArtifactRef`s whenever `(field, config_version, fragment_id, physical_rows, deletion)`
///   is unchanged, rebuilds previously covered fragments whose deletion vectors changed, builds
///   newly created fragments (`!base_fragment_ids.contains(&fragment.id)`), and finalizes any surviving
///   0-live-row pre-build fragments when a field transitions from `BUILDING` to `ACTIVE`, while leaving
///   pre-existing uncovered legacy fragments untouched until compacted or backfilled.
pub(crate) fn plan_inverted_coverage_transition(
    base: Option<&InvertedIndexManifest>,
    base_search: Option<&SearchConfiguration>,
    base_fragments: &[Fragment],
    target_search: &SearchConfiguration,
    candidate_fragments: &[Fragment],
    allow_activation: bool,
) -> Result<Option<PlannedInvertedCoverageTransition>, LanceManifestError> {
    target_search.validate()?;
    // Once published, the manifest itself records the minimum compatible reader version.
    if base.is_none() && (!allow_activation || target_search.fields.is_empty()) {
        return Ok(None);
    }

    let mut next_config_version = base.map_or(1_u64, |prev| prev.next_config_version.max(1));
    let mut fields = BTreeMap::new();
    for (field_name, language) in &target_search.fields {
        if let Some(existing) = base
            .and_then(|prev| prev.fields.get(field_name))
            .filter(|prev_cfg| &prev_cfg.language == language)
        {
            fields.insert(field_name.clone(), existing.clone());
        } else {
            let assigned = next_config_version;
            next_config_version = next_config_version
                .checked_add(1)
                .ok_or(LanceManifestError::CorruptManifest {
                    reason: "inverted field config version overflow",
                })?;
            fields.insert(
                field_name.clone(),
                FieldInvertedConfiguration {
                    config_version: assigned,
                    language: language.clone(),
                },
            );
        }
    }

    let base_fragment_ids: BTreeSet<u64> = base_fragments.iter().map(|fragment| fragment.id).collect();
    let mut reused_artifacts = Vec::new();
    let mut pending_fragments = Vec::new();
    let max_building_fragment_id = target_search.build.as_ref().map(|build| build.max_fragment_id);
    let source_build = base_search.and_then(|search| search.build.as_deref());

    for fragment in candidate_fragments {
        let physical_rows = fragment
            .physical_rows
            .and_then(|rows| u32::try_from(rows).ok())
            .filter(|rows| *rows > 0)
            .ok_or(LanceManifestError::CorruptManifest {
                reason: "candidate fragment physical_rows is missing or invalid",
            })?;
        let deletion = FragmentDeletionState::from_lance(fragment.deletion_file.as_ref(), physical_rows)?;
        let mut needed_fields = Vec::new();

        for (field_name, cfg) in &fields {
            let building = target_search.is_building(field_name);
            if building && !max_building_fragment_id.is_some_and(|max_id| fragment.id > max_id) {
                continue;
            }
            // Rewrites and foreground puts made before rollout can leave uncovered
            // fragments above the checkpoint. Activation must leave those for scans.
            let finishing_source_fragment = !building
                && source_build.is_some_and(|build| fragment.id <= build.max_fragment_id && build.fields.contains(field_name));
            let prev_for_field_fragment = base
                .and_then(|prev| prev.artifact_for(field_name, fragment.id))
                .filter(|art| art.field_config_version == cfg.config_version);
            match prev_for_field_fragment {
                Some(existing) if existing.physical_rows == physical_rows && existing.deletion == deletion => {
                    reused_artifacts.push(existing.clone());
                }
                Some(_stale_covered) => {
                    needed_fields.push(PendingFieldBuild {
                        field_name: field_name.clone(),
                        language: cfg.language.clone(),
                        config_version: cfg.config_version,
                    });
                }
                None if !base_fragment_ids.contains(&fragment.id) || finishing_source_fragment => {
                    needed_fields.push(PendingFieldBuild {
                        field_name: field_name.clone(),
                        language: cfg.language.clone(),
                        config_version: cfg.config_version,
                    });
                }
                None => {}
            }
        }

        if !needed_fields.is_empty() {
            pending_fragments.push(PendingFragmentInvertedBuild {
                fragment: fragment.clone(),
                physical_rows,
                deletion,
                fields: needed_fields,
            });
        }
    }

    Ok(Some(PlannedInvertedCoverageTransition {
        next_config_version,
        fields,
        reused_artifacts,
        pending_fragments,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lance::schema::{TextBuild, VectorIndexMode};

    fn search_with(fields: &[(&str, Option<&str>)], building: Option<(&[&str], u64)>) -> SearchConfiguration {
        SearchConfiguration {
            mode: VectorIndexMode::Enhanced,
            fields: fields
                .iter()
                .map(|(k, lang)| ((*k).to_owned(), lang.map(str::to_owned)))
                .collect(),
            build: building.map(|(b_fields, max_frag)| {
                Box::new(TextBuild {
                    id: Uuid::from_u128(42),
                    fields: b_fields.iter().map(|k| (*k).to_owned()).collect(),
                    source_version: 1,
                    max_fragment_id: max_frag,
                    completed_batches: 0,
                })
            }),
        }
    }

    #[test]
    fn field_remove_and_readd_increments_config_version_monotonically() {
        let mut frag0 = Fragment::new(0);
        frag0.physical_rows = Some(10);
        let s1 = search_with(&[("body", Some("en")), ("title", None)], None);
        let p1 = plan_inverted_coverage_transition(None, None, &[], &s1, std::slice::from_ref(&frag0), true)
            .expect("plan 1")
            .expect("some plan 1");
        assert_eq!(p1.fields["body"].config_version, 1);
        assert_eq!(p1.fields["title"].config_version, 2);
        assert_eq!(p1.next_config_version, 3);
        assert_eq!(p1.pending_fragments.len(), 1);
        assert_eq!(p1.pending_fragments[0].fields.len(), 2);

        let base1 = InvertedIndexManifest {
            encoding_version: 1,
            bucket_incarnation: Uuid::from_u128(1),
            table_id: Uuid::from_u128(2).to_string(),
            next_config_version: p1.next_config_version,
            fields: p1.fields,
            artifacts: vec![
                InvertedArtifactRef {
                    artifact_id: Uuid::from_u128(101),
                    field_name: "body".into(),
                    field_config_version: 1,
                    fragment_id: 0,
                    physical_rows: 10,
                    deletion: None,
                    live_rows: 10,
                    num_docs: 5,
                    total_tokens: 12,
                    term_count: 4,
                    size_bytes: 128,
                    content_sha256: "a".repeat(64),
                },
                InvertedArtifactRef {
                    artifact_id: Uuid::from_u128(102),
                    field_name: "title".into(),
                    field_config_version: 2,
                    fragment_id: 0,
                    physical_rows: 10,
                    deletion: None,
                    live_rows: 10,
                    num_docs: 5,
                    total_tokens: 8,
                    term_count: 3,
                    size_bytes: 120,
                    content_sha256: "b".repeat(64),
                },
            ],
        };

        // Remove "body": "title" retains config_version 2 and reuses its artifact; "body" artifact retired.
        let s2 = search_with(&[("title", None)], None);
        let p2 = plan_inverted_coverage_transition(
            Some(&base1),
            Some(&s1),
            std::slice::from_ref(&frag0),
            &s2,
            std::slice::from_ref(&frag0),
            false,
        )
        .expect("plan 2")
        .expect("some plan 2");
        assert_eq!(p2.fields.len(), 1);
        assert_eq!(p2.fields["title"].config_version, 2);
        assert_eq!(p2.next_config_version, 3);
        assert_eq!(p2.reused_artifacts.len(), 1);
        assert_eq!(p2.reused_artifacts[0].field_name, "title");
        assert!(p2.pending_fragments.is_empty());

        let base2 = InvertedIndexManifest {
            next_config_version: p2.next_config_version,
            fields: p2.fields,
            artifacts: p2.reused_artifacts,
            ..base1
        };

        // Re-add "body" (now in BUILDING state for frag0 <= 0, plus new frag1 > 0):
        // "body" MUST receive config_version 3 (never reusing 1), and only frag1 > 0 is built while BUILDING.
        let frag1 = Fragment { id: 1, ..frag0.clone() };
        let s3 = search_with(&[("body", Some("fr")), ("title", None)], Some((&["body"], 0)));
        let p3 = plan_inverted_coverage_transition(
            Some(&base2),
            Some(&s2),
            std::slice::from_ref(&frag0),
            &s3,
            &[frag0.clone(), frag1.clone()],
            false,
        )
        .expect("plan 3")
        .expect("some plan 3");
        assert_eq!(p3.fields["title"].config_version, 2);
        assert_eq!(p3.fields["body"].config_version, 3);
        assert_eq!(p3.next_config_version, 4);
        assert_eq!(p3.reused_artifacts.len(), 1);
        assert_eq!(p3.pending_fragments.len(), 1);
        assert_eq!(p3.pending_fragments[0].fragment.id, 1);
        assert_eq!(p3.pending_fragments[0].fields.len(), 2);

        // Legacy populated base (`base == None`, `base_fragments == &[frag0]`) appending `frag1`:
        // `frag0` stays uncovered while newly written `frag1` is scheduled for `.rfts` construction.
        let p_legacy =
            plan_inverted_coverage_transition(None, Some(&s2), std::slice::from_ref(&frag0), &s2, &[frag0.clone(), frag1], true)
                .expect("legacy plan")
                .expect("some legacy plan");
        assert_eq!(p_legacy.fields["title"].config_version, 1);
        assert!(p_legacy.reused_artifacts.is_empty());
        assert_eq!(p_legacy.pending_fragments.len(), 1);
        assert_eq!(p_legacy.pending_fragments[0].fragment.id, 1);

        // Activation finalizes surviving fragments through the inclusive build checkpoint.
        let s_building = search_with(&[("body", Some("en"))], Some((&["body"], 0)));
        let s_active = search_with(&[("body", Some("en"))], None);
        let base_building = InvertedIndexManifest {
            encoding_version: 1,
            bucket_incarnation: Uuid::from_u128(1),
            table_id: Uuid::from_u128(2).to_string(),
            next_config_version: 2,
            fields: BTreeMap::from([(
                "body".into(),
                FieldInvertedConfiguration {
                    config_version: 1,
                    language: Some("en".into()),
                },
            )]),
            artifacts: Vec::new(),
        };
        let p_activate = plan_inverted_coverage_transition(
            Some(&base_building),
            Some(&s_building),
            std::slice::from_ref(&frag0),
            &s_active,
            std::slice::from_ref(&frag0),
            false,
        )
        .expect("activation plan")
        .expect("some activation plan");
        assert_eq!(p_activate.pending_fragments.len(), 1);
        assert_eq!(p_activate.pending_fragments[0].fragment.id, 0);
        assert_eq!(p_activate.pending_fragments[0].fields[0].field_name, "body");
        assert_eq!(p_activate.pending_fragments[0].fields[0].config_version, 1);
    }
}
