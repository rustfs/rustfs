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
}

impl SearchConfiguration {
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
        if self.search.fields.len() > 10
            || self.search.fields.iter().any(|(key, lang)| {
                !(1..=63).contains(&key.chars().count())
                    || lang
                        .as_deref()
                        .is_some_and(|l| !matches!(l, "en" | "fr" | "es" | "pt" | "it" | "de" | "nl" | "zh" | "ja" | "ko"))
            })
            || (!self.search.fields.is_empty() && self.search.mode != VectorIndexMode::Enhanced)
        {
            return Err(LanceManifestError::SchemaMismatch {
                reason: "invalid text search configuration",
            });
        }
        vector_schema(self.dimension, !self.search.fields.is_empty())?;
        Ok(())
    }
}

pub(super) fn arrow_vector_schema(dimension: NonZeroU32, searchable: bool) -> Result<ArrowSchema, LanceManifestError> {
    if dimension.get() > 4096 {
        return Err(LanceManifestError::SchemaMismatch {
            reason: "vector dimension exceeds 4096",
        });
    }
    let dimension = i32::try_from(dimension.get()).map_err(|_| LanceManifestError::SchemaMismatch {
        reason: "vector dimension cannot be represented by Arrow",
    })?;
    let mut fields = vec![
        Field::new(KEY_COLUMN, DataType::Utf8, false),
        Field::new(
            VECTOR_COLUMN,
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, false)), dimension),
            false,
        ),
        Field::new(FILTER_METADATA_COLUMN, DataType::Utf8, true),
        Field::new(PAYLOAD_METADATA_COLUMN, DataType::LargeBinary, true),
    ];
    if searchable {
        fields.push(Field::new(TEXT_TERMS_COLUMN, DataType::Utf8, true));
    }
    Ok(ArrowSchema::new(fields))
}

pub(super) fn vector_schema(dimension: NonZeroU32, searchable: bool) -> Result<Schema, LanceManifestError> {
    let arrow_schema = arrow_vector_schema(dimension, searchable)?;
    Schema::try_from(&arrow_schema).map_err(|source| LanceManifestError::engine("create schema", source))
}

pub(super) fn validate_schema(schema: &Schema, dimension: NonZeroU32, searchable: bool) -> Result<(), LanceManifestError> {
    let expected = vector_schema(dimension, searchable)?;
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

    #[test]
    fn four_column_schema_uses_standard_arrow_types_without_jsonb_extension() {
        let dim = NonZeroU32::new(1536).unwrap();
        let arrow = arrow_vector_schema(dim, false).unwrap();
        assert_eq!(arrow.fields().len(), 4);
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

        let lance_schema = vector_schema(dim, false).unwrap();
        validate_schema(&lance_schema, dim, false).unwrap();
        assert!(validate_schema(&lance_schema, NonZeroU32::new(768).unwrap(), false).is_err());
        assert!(vector_schema(NonZeroU32::new(4097).unwrap(), false).is_err());
    }
}
