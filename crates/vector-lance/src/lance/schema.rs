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
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    sync::Arc,
};

use lance::deps::arrow_schema::{DataType, Field, Schema as ArrowSchema};
use lance_core::datatypes::Schema;

use super::LanceManifestError;

pub use crate::model::VectorDistanceMetric;

pub(super) const KEY_COLUMN: &str = "key";
pub(super) const VECTOR_COLUMN: &str = "vector";
pub(super) const FILTER_METADATA_COLUMN: &str = "filter_metadata";
pub(super) const PAYLOAD_METADATA_COLUMN: &str = "payload_metadata";

pub(super) const TEXT_TERMS_COLUMN: &str = "text_terms";
pub(super) const MAX_SEARCH_FIELDS: usize = 10;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum VectorIndexMode {
    Classic,
    #[default]
    Enhanced,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SearchConfiguration {
    pub mode: VectorIndexMode,
    pub fields: BTreeMap<String, Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<Box<TextBuild>>,
}

/// Checkpoint persisted in the same manifest as the rows processed by this build.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TextBuild {
    #[serde(deserialize_with = "super::manifest::deserialize_uuid")]
    pub id: uuid::Uuid,
    pub fields: BTreeSet<String>,
    pub source_version: u64,
    pub max_fragment_id: u64,
    pub completed_batches: u64,
}

impl SearchConfiguration {
    /// Whether this version is still indexing the named field.
    pub fn is_building(&self, key: &str) -> bool {
        self.build.as_ref().is_some_and(|build| build.fields.contains(key))
    }

    pub(super) fn validate(&self) -> Result<(), LanceManifestError> {
        if self.fields.len() > MAX_SEARCH_FIELDS
            || self.fields.iter().any(|(key, lang)| {
                !(1..=63).contains(&key.chars().count())
                    || lang
                        .as_deref()
                        .is_some_and(|l| !matches!(l, "en" | "fr" | "es" | "pt" | "it" | "de" | "nl" | "zh" | "ja" | "ko"))
            })
            || (!self.fields.is_empty() && self.mode != VectorIndexMode::Enhanced)
            || self.build.as_ref().is_some_and(|build| {
                build.id.is_nil()
                    || build.source_version == 0
                    || build.max_fragment_id > u64::from(u32::MAX)
                    || build.fields.is_empty()
                    || !build.fields.iter().all(|key| self.fields.contains_key(key))
            })
        {
            return Err(LanceManifestError::SchemaMismatch {
                reason: "invalid text search configuration",
            });
        }
        Ok(())
    }

    pub(super) fn validate_initial(&self) -> Result<(), LanceManifestError> {
        if self.build.is_some() {
            return Err(LanceManifestError::SchemaMismatch {
                reason: "initial index cannot contain build progress",
            });
        }
        Ok(())
    }

    pub(super) fn updated(
        &self,
        fields: BTreeMap<String, Option<String>>,
        id: uuid::Uuid,
        source: &lance_table::format::Manifest,
    ) -> Result<Self, LanceManifestError> {
        let additions: BTreeSet<_> = fields.keys().filter(|key| !self.fields.contains_key(*key)).cloned().collect();
        if self.mode != VectorIndexMode::Enhanced
            || self.build.is_some()
            || fields == self.fields
            || self.fields.iter().any(|(key, language)| match fields.get(key) {
                Some(next) => next != language,
                None => !additions.is_empty(),
            })
        {
            return Err(LanceManifestError::SchemaMismatch {
                reason: "invalid change to text search configuration",
            });
        }
        let build = if additions.is_empty() || source.fragments.is_empty() {
            None
        } else {
            Some(Box::new(TextBuild {
                id,
                fields: additions,
                source_version: source.version,
                max_fragment_id: source.max_fragment_id().ok_or(LanceManifestError::CorruptManifest {
                    reason: "missing text build source fragment range",
                })?,
                completed_batches: 0,
            }))
        };
        let next = Self {
            mode: self.mode,
            fields,
            build,
        };
        next.validate()?;
        Ok(next)
    }

    pub(super) fn after_batch(&self, activate: bool) -> Result<Self, LanceManifestError> {
        let mut next = self.clone();
        let build = next.build.as_mut().ok_or(LanceManifestError::ReferenceMismatch {
            reason: "text build has no matching checkpoint",
        })?;
        if activate {
            next.build = None;
        } else {
            build.completed_batches = build
                .completed_batches
                .checked_add(1)
                .ok_or(LanceManifestError::CorruptManifest {
                    reason: "text build batch count overflow",
                })?;
        }
        Ok(next)
    }

    pub(super) fn is_default(&self) -> bool {
        self == &Self::default()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorIndexManifestSpec {
    pub search: SearchConfiguration,
    pub schema_version: u16,
    pub dimension: NonZeroU32,
    pub distance_metric: VectorDistanceMetric,
    pub non_filterable_metadata_keys: BTreeSet<String>,
    pub encryption_descriptor_sha256: crate::table_catalog::CatalogContentSha256,
}

impl VectorIndexManifestSpec {
    pub(super) fn validate(&self) -> Result<(), LanceManifestError> {
        if self.schema_version != 1 {
            return Err(LanceManifestError::UnsupportedFormat {
                reason: "Index schema version must be 1",
            });
        }
        if !self.non_filterable_metadata_keys.is_empty() {
            let keys = self.non_filterable_metadata_keys.iter().cloned().collect::<Vec<_>>();
            crate::model::validate_non_filterable_keys(&keys).map_err(|source| LanceManifestError::Storage {
                operation: "validate non-filterable keys",
                source: Box::new(source),
            })?;
        }
        self.search.validate()?;
        vector_schema(self.dimension)?;
        Ok(())
    }
}

pub(super) fn arrow_vector_schema(dimension: NonZeroU32) -> Result<ArrowSchema, LanceManifestError> {
    if dimension.get() > 4096 {
        return Err(LanceManifestError::SchemaMismatch {
            reason: "vector dimension exceeds 4096",
        });
    }
    let dimension = i32::try_from(dimension.get()).map_err(|_| LanceManifestError::SchemaMismatch {
        reason: "vector dimension cannot be represented by Arrow",
    })?;
    let fields = vec![
        Field::new(KEY_COLUMN, DataType::Utf8, false),
        Field::new(
            VECTOR_COLUMN,
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, false)), dimension),
            false,
        ),
        Field::new(FILTER_METADATA_COLUMN, DataType::Utf8, true),
        Field::new(PAYLOAD_METADATA_COLUMN, DataType::LargeBinary, true),
        Field::new(TEXT_TERMS_COLUMN, DataType::Utf8, true),
    ];
    Ok(ArrowSchema::new(fields))
}

pub(super) fn vector_schema(dimension: NonZeroU32) -> Result<Schema, LanceManifestError> {
    let arrow_schema = arrow_vector_schema(dimension)?;
    Schema::try_from(&arrow_schema).map_err(|source| LanceManifestError::engine("create schema", source))
}

pub(super) fn validate_schema(
    schema: &Schema,
    dimension: NonZeroU32,
    bound_search: Option<&SearchConfiguration>,
) -> Result<(), LanceManifestError> {
    let mut expected = vector_schema(dimension)?;
    // Before text search, the same v1 binding described exactly the first four columns.
    if bound_search.is_some_and(|search| search.fields.is_empty() && search.build.is_none())
        && schema.field(TEXT_TERMS_COLUMN).is_none()
    {
        expected.fields.pop();
    }
    // Primitive fixed-size list item nullability is not preserved by Lance's logical type encoding.
    if schema != &expected {
        return Err(LanceManifestError::SchemaMismatch {
            reason: "fields, field IDs, nullability, vector type, dimension or metadata columns differ",
        });
    }
    schema
        .validate()
        .map_err(|source| LanceManifestError::engine("validate schema", source))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    proptest::proptest! {
        #[test]
        fn checkpoint_requires_valid_identity_field_and_fragment_range(
            id in 0u128..3,
            version in 0u64..3,
            fragment in (u64::from(u32::MAX)-1)..(u64::from(u32::MAX)+3),
            target in proptest::sample::select(vec!["body", "unknown", ""]),
            batches in proptest::prelude::any::<u64>(),
        ) {
            let json = serde_json::json!({
                "mode": "ENHANCED", "fields": {"body": "en"},
                "build": {"id": uuid::Uuid::from_u128(id), "source_version": version,
                    "max_fragment_id": fragment, "fields": [target], "completed_batches": batches}
            });
            let decoded = serde_json::from_value::<SearchConfiguration>(json);
            proptest::prop_assert_eq!(decoded.is_ok(), id != 0);
            if let Ok(config) = decoded {
                proptest::prop_assert_eq!(config.validate().is_ok(),
                    version != 0 && u32::try_from(fragment).is_ok() && target == "body");
                proptest::prop_assert!(config.validate_initial().is_err());
            }
        }
    }

    #[test]
    fn five_column_schema_uses_standard_arrow_types_without_jsonb_extension() {
        let dim = NonZeroU32::new(1536).unwrap();
        let arrow = arrow_vector_schema(dim).unwrap();
        assert_eq!(arrow.fields().len(), 5);
        assert_eq!(arrow.field(0).name(), KEY_COLUMN);
        assert_eq!(arrow.field(0).data_type(), &DataType::Utf8);
        assert!(!arrow.field(0).is_nullable());
        assert_eq!(arrow.field(1).name(), VECTOR_COLUMN);
        assert!(!arrow.field(1).is_nullable());
        assert_eq!(arrow.field(2).name(), FILTER_METADATA_COLUMN);
        assert_eq!(arrow.field(2).data_type(), &DataType::Utf8);
        assert!(arrow.field(2).is_nullable());
        assert!(arrow.field(2).metadata().is_empty());
        assert_eq!(arrow.field(3).name(), PAYLOAD_METADATA_COLUMN);
        assert_eq!(arrow.field(3).data_type(), &DataType::LargeBinary);
        assert!(arrow.field(3).is_nullable());
        assert!(arrow.field(3).metadata().is_empty());
        assert_eq!(arrow.field(4).name(), TEXT_TERMS_COLUMN);
        assert_eq!(arrow.field(4).data_type(), &DataType::Utf8);
        assert!(arrow.field(4).is_nullable());
        assert!(arrow.field(4).metadata().is_empty());

        let lance_schema = vector_schema(dim).unwrap();
        validate_schema(&lance_schema, dim, None).unwrap();
        assert!(validate_schema(&lance_schema, NonZeroU32::new(768).unwrap(), None).is_err());
        assert!(vector_schema(NonZeroU32::new(4097).unwrap()).is_err());
    }

    #[test]
    fn four_column_layout_requires_an_exact_binding_without_text_search() {
        let dim = NonZeroU32::new(3).unwrap();
        let mut legacy = vector_schema(dim).unwrap();
        assert_eq!(legacy.fields.pop().unwrap().name, TEXT_TERMS_COLUMN);
        let mut search = SearchConfiguration::default();
        validate_schema(&legacy, dim, Some(&search)).unwrap();
        assert!(validate_schema(&legacy, dim, None).is_err());
        assert!(validate_schema(&legacy, NonZeroU32::new(4).unwrap(), Some(&search)).is_err());
        search.fields.insert("body".into(), None);
        assert!(validate_schema(&legacy, dim, Some(&search)).is_err());
        search.fields.clear();
        legacy.fields.swap(2, 3);
        assert!(validate_schema(&legacy, dim, Some(&search)).is_err());
    }
}
