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

//! S3 Vectors wire types. Query and text search shapes follow botocore model d28159a14c35553d13ce1009327e382eea981cf2.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

// Each modeled structure enters through deserialize_map. The derived field parser
// retains required fields, duplicate detection, and unknown-member compatibility.
macro_rules! json_object {
    (pub struct $name:ident {
        $($(#[$attribute:meta])* pub $field:ident: $ty:ty,)*
    }) => {
        #[derive(Debug, Clone, PartialEq, Serialize)]
        #[serde(rename_all = "camelCase")]
        pub struct $name {
            $($(#[$attribute])* pub $field: $ty,)*
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                #[derive(Deserialize)]
                #[serde(rename_all = "camelCase")]
                struct Fields {
                    $($(#[$attribute])* $field: $ty,)*
                }
                let Fields { $($field,)* } = deserialize_object(deserializer)?;
                Ok(Self { $($field,)* })
            }
        }
    };
}

macro_rules! string_enum {
    ($name:ident { $($wire:literal => $variant:ident),+ $(,)? }) => {
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let value = String::deserialize(deserializer)?;
                match value.as_str() {
                    $($wire => Ok(Self::$variant),)+
                    _ => Err(serde::de::Error::unknown_variant(&value, &[$($wire),+])),
                }
            }
        }
    };
}

string_enum!(DataType { "float32" => Float32 });
string_enum!(DistanceMetric { "euclidean" => Euclidean, "cosine" => Cosine });
string_enum!(IndexMode { "CLASSIC" => Classic, "ENHANCED" => Enhanced });
string_enum!(SseType { "AES256" => Aes256, "aws:kms" => AwsKms });

json_object! {
    pub struct CreateIndexInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_arn: Option<String>,
        pub index_name: String,
        pub data_type: DataType,
        pub dimension: i32,
        pub distance_metric: DistanceMetric,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub metadata_configuration: Option<MetadataConfiguration>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub encryption_configuration: Option<EncryptionConfiguration>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub tags: Option<BTreeMap<String, String>>,
    }
}

json_object! {
    pub struct CreateIndexOutput {
        pub index_arn: String,
    }
}

json_object! {
    pub struct CreateVectorBucketInput {
        pub vector_bucket_name: String,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub encryption_configuration: Option<EncryptionConfiguration>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub tags: Option<BTreeMap<String, String>>,
    }
}

json_object! {
    pub struct CreateVectorBucketOutput {
        pub vector_bucket_arn: String,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum DataType {
    #[serde(rename = "float32")]
    Float32,
}

json_object! {
    pub struct DeleteIndexInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_arn: Option<String>,
    }
}

json_object! {
    pub struct DeleteIndexOutput {}
}

json_object! {
    pub struct DeleteVectorBucketInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_arn: Option<String>,
    }
}

json_object! {
    pub struct DeleteVectorBucketOutput {}
}

json_object! {
    pub struct DeleteVectorBucketPolicyInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_arn: Option<String>,
    }
}

json_object! {
    pub struct DeleteVectorBucketPolicyOutput {}
}

json_object! {
    pub struct DeleteVectorsInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_arn: Option<String>,
        pub keys: Vec<String>,
    }
}

json_object! {
    pub struct DeleteVectorsOutput {}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum DistanceMetric {
    #[serde(rename = "euclidean")]
    Euclidean,
    #[serde(rename = "cosine")]
    Cosine,
}

json_object! {
    pub struct EncryptionConfiguration {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub sse_type: Option<SseType>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub kms_key_arn: Option<String>,
    }
}

json_object! {
    pub struct GetIndexInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_arn: Option<String>,
    }
}

json_object! {
    pub struct GetIndexOutput {
        pub index: Index,
    }
}

json_object! {
    pub struct GetOutputVector {
        pub key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub data: Option<VectorData>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_document")]
        pub metadata: Option<serde_json::Value>,
    }
}

json_object! {
    pub struct GetVectorBucketInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_arn: Option<String>,
    }
}

json_object! {
    pub struct GetVectorBucketOutput {
        pub vector_bucket: VectorBucket,
    }
}

json_object! {
    pub struct GetVectorBucketPolicyInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_arn: Option<String>,
    }
}

json_object! {
    pub struct GetVectorBucketPolicyOutput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub policy: Option<String>,
    }
}

json_object! {
    pub struct GetVectorsInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_arn: Option<String>,
        pub keys: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub return_data: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub return_metadata: Option<bool>,
    }
}

json_object! {
    pub struct GetVectorsOutput {
        pub vectors: Vec<GetOutputVector>,
    }
}

json_object! {
    pub struct Index {
        pub vector_bucket_name: String,
        pub index_name: String,
        pub index_arn: String,
        #[serde(serialize_with = "serialize_timestamp")]
        pub creation_time: f64,
        pub data_type: DataType,
        pub dimension: i32,
        pub distance_metric: DistanceMetric,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub metadata_configuration: Option<MetadataConfiguration>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub encryption_configuration: Option<EncryptionConfiguration>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_mode: Option<IndexMode>,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum IndexMode {
    #[serde(rename = "CLASSIC")]
    Classic,
    #[serde(rename = "ENHANCED")]
    Enhanced,
}

json_object! {
    pub struct IndexSummary {
        pub vector_bucket_name: String,
        pub index_name: String,
        pub index_arn: String,
        #[serde(serialize_with = "serialize_timestamp")]
        pub creation_time: f64,
    }
}

json_object! {
    pub struct ListIndexesInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_arn: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub max_results: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub next_token: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub prefix: Option<String>,
    }
}

json_object! {
    pub struct ListIndexesOutput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub next_token: Option<String>,
        pub indexes: Vec<IndexSummary>,
    }
}

json_object! {
    pub struct ListOutputVector {
        pub key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub data: Option<VectorData>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_document")]
        pub metadata: Option<serde_json::Value>,
    }
}

json_object! {
    pub struct ListTagsForResourceInput {
        pub resource_arn: String,
    }
}

json_object! {
    pub struct ListTagsForResourceOutput {
        pub tags: BTreeMap<String, String>,
    }
}

json_object! {
    pub struct ListVectorBucketsInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub max_results: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub next_token: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub prefix: Option<String>,
    }
}

json_object! {
    pub struct ListVectorBucketsOutput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub next_token: Option<String>,
        pub vector_buckets: Vec<VectorBucketSummary>,
    }
}

json_object! {
    pub struct ListVectorsInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_arn: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub max_results: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub next_token: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub segment_count: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub segment_index: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub return_data: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub return_metadata: Option<bool>,
    }
}

json_object! {
    pub struct ListVectorsOutput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub next_token: Option<String>,
        pub vectors: Vec<ListOutputVector>,
    }
}

json_object! {
    pub struct MetadataConfiguration {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub non_filterable_metadata_keys: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub text_search_configurations: Vec<TextSearchConfiguration>,
    }
}

json_object! {
    pub struct TextSearchConfiguration {
        pub metadata_key: String,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub language: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub status: Option<String>,
    }
}

json_object! {
    pub struct PutInputVector {
        pub key: String,
        pub data: VectorData,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_document")]
        pub metadata: Option<serde_json::Value>,
    }
}

json_object! {
    pub struct PutVectorBucketDefaultIndexModeInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_arn: Option<String>,
        pub default_index_mode: IndexMode,
    }
}

json_object! {
    pub struct PutVectorBucketDefaultIndexModeOutput {}
}

json_object! {
    pub struct PutVectorBucketPolicyInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_arn: Option<String>,
        pub policy: String,
    }
}

json_object! {
    pub struct PutVectorBucketPolicyOutput {}
}

json_object! {
    pub struct PutVectorsInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_arn: Option<String>,
        pub vectors: Vec<PutInputVector>,
    }
}

json_object! {
    pub struct PutVectorsOutput {}
}

json_object! {
    pub struct QueryText {
        pub metadata_key: String,
        pub text: String,
    }
}

json_object! {
    pub struct Bm25Score {
        pub metadata_key: String,
        pub score: f32,
    }
}

json_object! {
    pub struct QueryScores {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub bm25_scores: Vec<Bm25Score>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub fused: Option<f32>,
        #[serde(default, skip_serializing_if = "Option::is_none", serialize_with = "serialize_optional_float")]
        pub vector_distance: Option<f32>,
    }
}

json_object! {
    pub struct QueryOutputVector {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub scores: Option<QueryScores>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            serialize_with = "serialize_optional_float"
        )]
        pub distance: Option<f32>,
        pub key: String,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_document")]
        pub metadata: Option<serde_json::Value>,
    }
}

json_object! {
    pub struct QueryVectorsInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_arn: Option<String>,
        pub top_k: i32,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub query_vector: Option<VectorData>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub query_texts: Option<Vec<QueryText>>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub return_scores: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_document")]
        pub filter: Option<serde_json::Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub query_mode: Option<IndexMode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub return_metadata: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub return_distance: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub next_token: Option<String>,
    }
}

json_object! {
    pub struct QueryVectorsOutput {
        pub vectors: Vec<QueryOutputVector>,
        pub distance_metric: DistanceMetric,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub next_token: Option<String>,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum SseType {
    #[serde(rename = "AES256")]
    Aes256,
    #[serde(rename = "aws:kms")]
    AwsKms,
}

json_object! {
    pub struct TagResourceInput {
        pub resource_arn: String,
        pub tags: BTreeMap<String, String>,
    }
}

json_object! {
    pub struct TagResourceOutput {}
}

json_object! {
    pub struct UntagResourceInput {
        pub resource_arn: String,
        pub tag_keys: Vec<String>,
    }
}

json_object! {
    pub struct UntagResourceOutput {}
}

json_object! {
    pub struct UpdateIndexModeInput {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub index_arn: Option<String>,
        pub index_mode: IndexMode,
    }
}

json_object! {
    pub struct UpdateIndexModeOutput {}
}

json_object! {
    pub struct UpdateMetadataConfigurationInput {
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub vector_bucket_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub index_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub index_arn: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub add: Option<MetadataConfigurationAdd>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub delete: Option<MetadataConfigurationDelete>,
    }
}

json_object! {
    pub struct MetadataConfigurationAdd {
        #[serde(default)]
        pub text_search_configurations: Vec<TextSearchConfiguration>,
    }
}

json_object! {
    pub struct MetadataConfigurationDelete {
        #[serde(default)]
        pub text_search_configurations: Vec<TextSearchConfigurationKey>,
    }
}

json_object! {
    pub struct TextSearchConfigurationKey {
        pub metadata_key: String,
    }
}

json_object! {
    pub struct UpdateMetadataConfigurationOutput {
        pub index_arn: String,
    }
}

json_object! {
    pub struct ValidationExceptionField {
        pub path: String,
        pub message: String,
    }
}

json_object! {
    pub struct VectorBucket {
        pub vector_bucket_name: String,
        pub vector_bucket_arn: String,
        #[serde(serialize_with = "serialize_timestamp")]
        pub creation_time: f64,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
        pub encryption_configuration: Option<EncryptionConfiguration>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub default_index_mode: Option<IndexMode>,
    }
}

json_object! {
    pub struct VectorBucketSummary {
        pub vector_bucket_name: String,
        pub vector_bucket_arn: String,
        #[serde(serialize_with = "serialize_timestamp")]
        pub creation_time: f64,
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VectorData {
    #[serde(serialize_with = "serialize_vector")]
    pub float32: Vec<f32>,
}

fn deserialize_present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    // A modeled member can be optional while still rejecting an explicit JSON null.
    T::deserialize(deserializer).map(Some)
}

impl<'de> Deserialize<'de> for VectorData {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct VectorDataVisitor;
        impl<'de> serde::de::Visitor<'de> for VectorDataVisitor {
            type Value = VectorData;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a vector union with one non-null float32 member")
            }

            fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
            where
                M: serde::de::MapAccess<'de>,
            {
                let mut float32 = None;
                while let Some(key) = map.next_key::<String>()? {
                    if key == "__type" {
                        map.next_value::<serde::de::IgnoredAny>()?;
                    } else if key == "float32" {
                        let value = map.next_value::<Option<Vec<f32>>>()?;
                        if let Some(value) = value {
                            if float32.is_some() {
                                return Err(serde::de::Error::custom("VectorData must contain exactly one member"));
                            }
                            float32 = Some(value);
                        }
                    } else if map.next_value::<Option<serde::de::IgnoredAny>>()?.is_some() {
                        return Err(serde::de::Error::custom("VectorData contains an unknown member"));
                    }
                }
                float32
                    .map(|float32| VectorData { float32 })
                    .ok_or_else(|| serde::de::Error::custom("VectorData requires a non-null float32 member"))
            }
        }
        deserializer.deserialize_map(VectorDataVisitor)
    }
}

fn serialize_timestamp<S>(value: &f64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    if !value.is_finite() {
        return Err(serde::ser::Error::custom("timestamp must be finite"));
    }
    value.serialize(serializer)
}

fn serialize_optional_float<S>(value: &Option<f32>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    match value {
        Some(value) if value.is_nan() => serializer.serialize_str("NaN"),
        Some(value) if *value == f32::INFINITY => serializer.serialize_str("Infinity"),
        Some(value) if *value == f32::NEG_INFINITY => serializer.serialize_str("-Infinity"),
        _ => value.serialize(serializer),
    }
}

fn serialize_vector<S>(value: &[f32], serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    if value.iter().any(|value| !value.is_finite()) {
        return Err(serde::ser::Error::custom("vector values must be finite"));
    }
    value.serialize(serializer)
}

fn deserialize_document<'de, D>(deserializer: D) -> Result<Option<serde_json::Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    // Smithy documents preserve an explicit null as a supplied document value.
    serde_json::Value::deserialize(deserializer).map(Some)
}

pub(super) fn deserialize_object<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct ObjectVisitor<T>(std::marker::PhantomData<fn() -> T>);
    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for ObjectVisitor<T> {
        type Value = T;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a JSON object")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
            T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }
    deserializer.deserialize_map(ObjectVisitor(std::marker::PhantomData))
}
