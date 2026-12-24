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

use super::ProtocolError;
use super::dto::*;
use regex::Regex;
use std::collections::HashSet;
use std::sync::LazyLock;

/// Maximum number of searchable metadata keys on a single index.
pub const MAX_TEXT_SEARCH_CONFIGURATIONS: usize = 10;
pub const MAX_REQUEST_BODY_BYTES: usize = 20 * 1024 * 1024;

static TAG_CHARACTERS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[\p{L}\p{Z}\p{N}_.:/=+\-@]*\z").expect("the pinned tag character pattern is valid"));
static KMS_KEY_ARN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\Aarn:aws[-a-z0-9]*:kms:[-a-z0-9]*:[0-9]{12}:key/.+\z").expect("the pinned KMS ARN pattern is valid")
});

pub(super) trait Validate {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError>;
}

pub(super) fn validate_body_length(length: usize) -> Result<(), ProtocolError> {
    validate_length(length, 0, MAX_REQUEST_BODY_BYTES, "request")
}

fn child_path(parent: &str, member: &str) -> String {
    if parent.is_empty() {
        member.to_owned()
    } else {
        format!("{parent}.{member}")
    }
}

fn validate_length(length: usize, min: usize, max: usize, path: &str) -> Result<(), ProtocolError> {
    if (min..=max).contains(&length) {
        return Ok(());
    }
    Err(ProtocolError::validation(path, format!("Length must be between {min} and {max}")))
}

fn validate_range(value: i64, min: i64, max: i64, path: &str) -> Result<(), ProtocolError> {
    if (min..=max).contains(&value) {
        return Ok(());
    }
    Err(ProtocolError::validation(path, format!("Value must be between {min} and {max}")))
}

fn validate_mode(mode: IndexMode, path: &str) -> Result<(), ProtocolError> {
    if mode == IndexMode::Enhanced {
        return Ok(());
    }
    Err(ProtocolError::validation(path, "Only ENHANCED mode is supported"))
}

fn validate_unique(values: &[String], path: &str) -> Result<(), ProtocolError> {
    let mut seen = HashSet::with_capacity(values.len());
    if values.iter().all(|value| seen.insert(value)) {
        return Ok(());
    }
    Err(ProtocolError::validation(path, "Metadata keys must be unique"))
}

fn validate_name(value: &str, index: bool, path: &str) -> Result<(), ProtocolError> {
    validate_length(value.chars().count(), 3, 63, path)?;
    let alphanumeric = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    let bytes = value.as_bytes();
    if bytes.first().copied().is_some_and(alphanumeric)
        && bytes.last().copied().is_some_and(alphanumeric)
        && bytes
            .iter()
            .all(|byte| alphanumeric(*byte) || *byte == b'-' || (index && *byte == b'.'))
    {
        return Ok(());
    }
    Err(ProtocolError::validation(path, "Invalid resource name"))
}

fn validate_arn(value: &str, index: Option<bool>, region: &str, path: &str) -> Result<(), ProtocolError> {
    let Some(resource) = value
        .strip_prefix("arn:aws:s3vectors:")
        .and_then(|tail| tail.strip_prefix(region))
        .and_then(|tail| tail.strip_prefix("::bucket/"))
    else {
        return Err(ProtocolError::validation(path, "ARN must identify this region with an empty account"));
    };
    if region.is_empty()
        || !region
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(ProtocolError::validation(path, "Invalid deployment region"));
    }
    let parts: Vec<_> = resource.split('/').collect();
    match parts.as_slice() {
        [bucket] if index != Some(true) => validate_name(bucket, false, path),
        [bucket, "index", name] if index != Some(false) => {
            validate_name(bucket, false, path)?;
            validate_name(name, true, path)
        }
        _ => Err(ProtocolError::validation(path, "ARN has an invalid resource kind or path")),
    }
}

fn validate_string(shape: &str, value: &str, path: &str, region: &str) -> Result<(), ProtocolError> {
    let (min, max) = match shape {
        "VectorBucketName" => return validate_name(value, false, path),
        "IndexName" => return validate_name(value, true, path),
        "VectorBucketArn" => return validate_arn(value, Some(false), region, path),
        "IndexArn" => return validate_arn(value, Some(true), region, path),
        "ResourceARN" => {
            validate_length(value.chars().count(), 0, 1011, path)?;
            return validate_arn(value, None, region, path);
        }
        "VectorKey" => return validate_vector_key(value, path),
        "MetadataKey" | "ListIndexesPrefix" | "ListVectorBucketsPrefix" => (1, 63),
        "ListIndexesNextToken" | "ListVectorBucketsNextToken" => (1, 512),
        "ListVectorsNextToken" => (1, 2048),
        "QueryVectorsNextToken" => (1, 4096),
        "KmsKeyArn" => (1, 2048),
        "TagKey" => (1, 128),
        "TagValue" => (0, 256),
        _ => unreachable!("only pinned input string shapes call this validator"),
    };
    validate_length(value.chars().count(), min, max, path)?;
    if (matches!(shape, "TagKey" | "TagValue") && !TAG_CHARACTERS.is_match(value))
        || (shape == "KmsKeyArn" && !KMS_KEY_ARN.is_match(value))
    {
        return Err(ProtocolError::validation(path, "Value does not match the required pattern"));
    }
    Ok(())
}

fn validate_vector_key(value: &str, path: &str) -> Result<(), ProtocolError> {
    validate_length(value.chars().count(), 1, 1024, path)
}

fn validate_bucket_selector(name: Option<&str>, arn: Option<&str>) -> Result<(), ProtocolError> {
    if name.is_some() != arn.is_some() {
        return Ok(());
    }
    Err(ProtocolError::validation(
        "vectorBucketName",
        "Provide exactly one of vectorBucketName and vectorBucketArn",
    ))
}

fn validate_index_fields(
    bucket: Option<&str>,
    name: Option<&str>,
    arn: Option<&str>,
    path: &str,
    region: &str,
) -> Result<(), ProtocolError> {
    if let Some(value) = bucket {
        validate_string("VectorBucketName", value, &child_path(path, "vectorBucketName"), region)?;
    }
    if let Some(value) = name {
        validate_string("IndexName", value, &child_path(path, "indexName"), region)?;
    }
    if let Some(value) = arn {
        validate_string("IndexArn", value, &child_path(path, "indexArn"), region)?;
    }
    Ok(())
}

fn validate_index_selector(bucket: Option<&str>, name: Option<&str>, arn: Option<&str>) -> Result<(), ProtocolError> {
    if matches!((bucket, name, arn), (Some(_), Some(_), None) | (None, None, Some(_))) {
        return Ok(());
    }
    Err(ProtocolError::validation(
        "indexArn",
        "Provide either indexArn or both vectorBucketName and indexName",
    ))
}

fn validate_segments(count: Option<i32>, index: Option<i32>) -> Result<(), ProtocolError> {
    match (count, index) {
        (None, None) => Ok(()),
        (Some(count), Some(index)) if index < count => Ok(()),
        _ => Err(ProtocolError::validation(
            "segmentIndex",
            "segmentCount and segmentIndex must be supplied together, with segmentIndex less than segmentCount",
        )),
    }
}

fn validate_encryption(configuration: &EncryptionConfiguration) -> Result<(), ProtocolError> {
    match (configuration.sse_type.unwrap_or(SseType::Aes256), configuration.kms_key_arn.as_ref()) {
        (SseType::Aes256, None) | (SseType::AwsKms, Some(_)) => Ok(()),
        (SseType::Aes256, Some(_)) => Err(ProtocolError::validation(
            "encryptionConfiguration.kmsKeyArn",
            "kmsKeyArn requires sseType aws:kms",
        )),
        (SseType::AwsKms, None) => Err(ProtocolError::validation(
            "encryptionConfiguration.kmsKeyArn",
            "aws:kms requires kmsKeyArn",
        )),
    }
}
impl Validate for CreateIndexInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        if let Some(value) = &self.vector_bucket_name {
            let field_path = child_path(path, "vectorBucketName");
            validate_string("VectorBucketName", value, &field_path, region)?;
        }
        if let Some(value) = &self.vector_bucket_arn {
            let field_path = child_path(path, "vectorBucketArn");
            validate_string("VectorBucketArn", value, &field_path, region)?;
        }
        {
            let value = &self.index_name;
            let field_path = child_path(path, "indexName");
            validate_string("IndexName", value, &field_path, region)?;
        }
        {
            let value = &self.dimension;
            let field_path = child_path(path, "dimension");
            validate_range(i64::from(*value), 1, 4096, &field_path)?;
        }
        if let Some(value) = &self.metadata_configuration {
            let field_path = child_path(path, "metadataConfiguration");
            value.validate(&field_path, region)?;
        }
        if let Some(value) = &self.encryption_configuration {
            let field_path = child_path(path, "encryptionConfiguration");
            value.validate(&field_path, region)?;
        }
        if let Some(value) = &self.tags {
            let field_path = child_path(path, "tags");
            validate_length(value.len(), 0, 50, &field_path)?;
            for (key, value) in value {
                validate_string("TagKey", key, &field_path, region)?;
                validate_string("TagValue", value, &field_path, region)?;
            }
        }
        validate_bucket_selector(self.vector_bucket_name.as_deref(), self.vector_bucket_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for CreateVectorBucketInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        {
            let value = &self.vector_bucket_name;
            let field_path = child_path(path, "vectorBucketName");
            validate_string("VectorBucketName", value, &field_path, region)?;
        }
        if let Some(value) = &self.encryption_configuration {
            let field_path = child_path(path, "encryptionConfiguration");
            value.validate(&field_path, region)?;
        }
        if let Some(value) = &self.tags {
            let field_path = child_path(path, "tags");
            validate_length(value.len(), 0, 50, &field_path)?;
            for (key, value) in value {
                validate_string("TagKey", key, &field_path, region)?;
                validate_string("TagValue", value, &field_path, region)?;
            }
        }
        Ok(())
    }
}

impl Validate for DeleteIndexInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        validate_index_fields(
            self.vector_bucket_name.as_deref(),
            self.index_name.as_deref(),
            self.index_arn.as_deref(),
            path,
            region,
        )?;
        validate_index_selector(self.vector_bucket_name.as_deref(), self.index_name.as_deref(), self.index_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for DeleteVectorBucketInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        if let Some(value) = &self.vector_bucket_name {
            let field_path = child_path(path, "vectorBucketName");
            validate_string("VectorBucketName", value, &field_path, region)?;
        }
        if let Some(value) = &self.vector_bucket_arn {
            let field_path = child_path(path, "vectorBucketArn");
            validate_string("VectorBucketArn", value, &field_path, region)?;
        }
        validate_bucket_selector(self.vector_bucket_name.as_deref(), self.vector_bucket_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for DeleteVectorBucketPolicyInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        if let Some(value) = &self.vector_bucket_name {
            let field_path = child_path(path, "vectorBucketName");
            validate_string("VectorBucketName", value, &field_path, region)?;
        }
        if let Some(value) = &self.vector_bucket_arn {
            let field_path = child_path(path, "vectorBucketArn");
            validate_string("VectorBucketArn", value, &field_path, region)?;
        }
        validate_bucket_selector(self.vector_bucket_name.as_deref(), self.vector_bucket_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for DeleteVectorsInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        validate_index_fields(
            self.vector_bucket_name.as_deref(),
            self.index_name.as_deref(),
            self.index_arn.as_deref(),
            path,
            region,
        )?;
        {
            let value = &self.keys;
            let field_path = child_path(path, "keys");
            validate_length(value.len(), 1, 500, &field_path)?;
            for (index, item) in value.iter().enumerate() {
                let item_path = format!("{field_path}[{index}]");
                validate_string("VectorKey", item, &item_path, region)?;
            }
        }
        validate_index_selector(self.vector_bucket_name.as_deref(), self.index_name.as_deref(), self.index_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for EncryptionConfiguration {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        if let Some(value) = &self.kms_key_arn {
            let field_path = child_path(path, "kmsKeyArn");
            validate_string("KmsKeyArn", value, &field_path, region)?;
        }
        validate_encryption(self)?;
        Ok(())
    }
}

impl Validate for GetIndexInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        validate_index_fields(
            self.vector_bucket_name.as_deref(),
            self.index_name.as_deref(),
            self.index_arn.as_deref(),
            path,
            region,
        )?;
        validate_index_selector(self.vector_bucket_name.as_deref(), self.index_name.as_deref(), self.index_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for GetVectorBucketInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        if let Some(value) = &self.vector_bucket_name {
            let field_path = child_path(path, "vectorBucketName");
            validate_string("VectorBucketName", value, &field_path, region)?;
        }
        if let Some(value) = &self.vector_bucket_arn {
            let field_path = child_path(path, "vectorBucketArn");
            validate_string("VectorBucketArn", value, &field_path, region)?;
        }
        validate_bucket_selector(self.vector_bucket_name.as_deref(), self.vector_bucket_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for GetVectorBucketPolicyInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        if let Some(value) = &self.vector_bucket_name {
            let field_path = child_path(path, "vectorBucketName");
            validate_string("VectorBucketName", value, &field_path, region)?;
        }
        if let Some(value) = &self.vector_bucket_arn {
            let field_path = child_path(path, "vectorBucketArn");
            validate_string("VectorBucketArn", value, &field_path, region)?;
        }
        validate_bucket_selector(self.vector_bucket_name.as_deref(), self.vector_bucket_arn.as_deref())?;
        Ok(())
    }
}

impl GetVectorsInput {
    /// Build the key-only projection for an Admin import preview. This is not
    /// a wire decoder. Native GetVectors requests retain their 100-key limit.
    ///
    /// # Errors
    /// Rejects invalid resource names or keys, duplicate keys and batches outside 1..=500.
    pub fn for_key_check(bucket: &str, index: &str, keys: Vec<String>) -> Result<Self, ProtocolError> {
        validate_name(bucket, false, "vectorBucketName")?;
        validate_name(index, true, "indexName")?;
        validate_length(keys.len(), 1, 500, "keys")?;
        let mut seen = HashSet::with_capacity(keys.len());
        for key in &keys {
            validate_vector_key(key, "keys")?;
            if !seen.insert(key) {
                return Err(ProtocolError::validation("keys", "Vector keys must be unique"));
            }
        }
        Ok(Self {
            vector_bucket_name: Some(bucket.to_owned()),
            index_name: Some(index.to_owned()),
            index_arn: None,
            keys,
            return_data: Some(false),
            return_metadata: Some(false),
        })
    }
}

impl Validate for GetVectorsInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        validate_index_fields(
            self.vector_bucket_name.as_deref(),
            self.index_name.as_deref(),
            self.index_arn.as_deref(),
            path,
            region,
        )?;
        {
            let value = &self.keys;
            let field_path = child_path(path, "keys");
            validate_length(value.len(), 1, 100, &field_path)?;
            for (index, item) in value.iter().enumerate() {
                let item_path = format!("{field_path}[{index}]");
                validate_string("VectorKey", item, &item_path, region)?;
            }
        }
        validate_index_selector(self.vector_bucket_name.as_deref(), self.index_name.as_deref(), self.index_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for ListIndexesInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        if let Some(value) = &self.vector_bucket_name {
            let field_path = child_path(path, "vectorBucketName");
            validate_string("VectorBucketName", value, &field_path, region)?;
        }
        if let Some(value) = &self.vector_bucket_arn {
            let field_path = child_path(path, "vectorBucketArn");
            validate_string("VectorBucketArn", value, &field_path, region)?;
        }
        if let Some(value) = &self.max_results {
            let field_path = child_path(path, "maxResults");
            validate_range(i64::from(*value), 1, 500, &field_path)?;
        }
        if let Some(value) = &self.next_token {
            let field_path = child_path(path, "nextToken");
            validate_string("ListIndexesNextToken", value, &field_path, region)?;
        }
        if let Some(value) = &self.prefix {
            let field_path = child_path(path, "prefix");
            validate_string("ListIndexesPrefix", value, &field_path, region)?;
        }
        validate_bucket_selector(self.vector_bucket_name.as_deref(), self.vector_bucket_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for ListTagsForResourceInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        {
            let value = &self.resource_arn;
            let field_path = child_path(path, "resourceArn");
            validate_string("ResourceARN", value, &field_path, region)?;
        }
        Ok(())
    }
}

impl Validate for ListVectorBucketsInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        if let Some(value) = &self.max_results {
            let field_path = child_path(path, "maxResults");
            validate_range(i64::from(*value), 1, 500, &field_path)?;
        }
        if let Some(value) = &self.next_token {
            let field_path = child_path(path, "nextToken");
            validate_string("ListVectorBucketsNextToken", value, &field_path, region)?;
        }
        if let Some(value) = &self.prefix {
            let field_path = child_path(path, "prefix");
            validate_string("ListVectorBucketsPrefix", value, &field_path, region)?;
        }
        Ok(())
    }
}

impl Validate for ListVectorsInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        validate_index_fields(
            self.vector_bucket_name.as_deref(),
            self.index_name.as_deref(),
            self.index_arn.as_deref(),
            path,
            region,
        )?;
        if let Some(value) = &self.max_results {
            let field_path = child_path(path, "maxResults");
            validate_range(i64::from(*value), 1, 1000, &field_path)?;
        }
        if let Some(value) = &self.next_token {
            let field_path = child_path(path, "nextToken");
            validate_string("ListVectorsNextToken", value, &field_path, region)?;
        }
        if let Some(value) = &self.segment_count {
            let field_path = child_path(path, "segmentCount");
            validate_range(i64::from(*value), 1, 16, &field_path)?;
        }
        if let Some(value) = &self.segment_index {
            let field_path = child_path(path, "segmentIndex");
            validate_range(i64::from(*value), 0, 15, &field_path)?;
        }
        validate_index_selector(self.vector_bucket_name.as_deref(), self.index_name.as_deref(), self.index_arn.as_deref())?;
        validate_segments(self.segment_count, self.segment_index)?;
        Ok(())
    }
}

impl Validate for MetadataConfiguration {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        {
            let value = &self.non_filterable_metadata_keys;
            let field_path = child_path(path, "nonFilterableMetadataKeys");
            validate_length(value.len(), 0, 10, &field_path)?;
            for (index, item) in value.iter().enumerate() {
                let item_path = format!("{field_path}[{index}]");
                validate_string("MetadataKey", item, &item_path, region)?;
            }
            validate_unique(value, &field_path)?;
        }
        validate_text_configurations(&self.text_search_configurations, 0, path, region)
    }
}

fn validate_text_keys<'a>(
    keys: impl ExactSizeIterator<Item = &'a str>,
    min: usize,
    path: &str,
    region: &str,
) -> Result<(), ProtocolError> {
    validate_length(keys.len(), min, MAX_TEXT_SEARCH_CONFIGURATIONS, path)?;
    let mut seen = HashSet::with_capacity(keys.len());
    for (i, key) in keys.enumerate() {
        validate_string("MetadataKey", key, &format!("{path}[{i}].metadataKey"), region)?;
        if !seen.insert(key) {
            return Err(ProtocolError::validation(path, "Metadata keys must be unique"));
        }
    }
    Ok(())
}

fn validate_text_configurations(
    fields: &[TextSearchConfiguration],
    min: usize,
    path: &str,
    region: &str,
) -> Result<(), ProtocolError> {
    let path = child_path(path, "textSearchConfigurations");
    validate_text_keys(fields.iter().map(|field| field.metadata_key.as_str()), min, &path, region)?;
    for field in fields {
        if field.status.is_some() {
            return Err(ProtocolError::validation(&path, "Analyzer status is assigned by the service"));
        }
        if let Some(lang) = field.language.as_deref()
            && !matches!(lang, "en" | "fr" | "es" | "pt" | "it" | "de" | "nl" | "zh" | "ja" | "ko")
        {
            return Err(ProtocolError::validation(&path, "Unsupported analyzer language"));
        }
    }
    Ok(())
}

impl Validate for PutInputVector {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        {
            let value = &self.key;
            let field_path = child_path(path, "key");
            validate_string("VectorKey", value, &field_path, region)?;
        }
        {
            let value = &self.data;
            let field_path = child_path(path, "data");
            value.validate(&field_path, region)?;
        }
        Ok(())
    }
}

impl Validate for PutVectorBucketDefaultIndexModeInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        if let Some(value) = &self.vector_bucket_name {
            let field_path = child_path(path, "vectorBucketName");
            validate_string("VectorBucketName", value, &field_path, region)?;
        }
        if let Some(value) = &self.vector_bucket_arn {
            let field_path = child_path(path, "vectorBucketArn");
            validate_string("VectorBucketArn", value, &field_path, region)?;
        }
        {
            let value = &self.default_index_mode;
            let field_path = child_path(path, "defaultIndexMode");
            validate_mode(*value, &field_path)?;
        }
        validate_bucket_selector(self.vector_bucket_name.as_deref(), self.vector_bucket_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for PutVectorBucketPolicyInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        if let Some(value) = &self.vector_bucket_name {
            let field_path = child_path(path, "vectorBucketName");
            validate_string("VectorBucketName", value, &field_path, region)?;
        }
        if let Some(value) = &self.vector_bucket_arn {
            let field_path = child_path(path, "vectorBucketArn");
            validate_string("VectorBucketArn", value, &field_path, region)?;
        }
        {
            let field_path = child_path(path, "policy");
            validate_length(self.policy.len(), 1, 20 * 1024, &field_path)?;
        }
        validate_bucket_selector(self.vector_bucket_name.as_deref(), self.vector_bucket_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for PutVectorsInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        validate_index_fields(
            self.vector_bucket_name.as_deref(),
            self.index_name.as_deref(),
            self.index_arn.as_deref(),
            path,
            region,
        )?;
        {
            let value = &self.vectors;
            let field_path = child_path(path, "vectors");
            validate_length(value.len(), 1, 500, &field_path)?;
            for (index, item) in value.iter().enumerate() {
                let item_path = format!("{field_path}[{index}]");
                item.validate(&item_path, region)?;
            }
        }
        validate_index_selector(self.vector_bucket_name.as_deref(), self.index_name.as_deref(), self.index_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for QueryVectorsInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        self.validate_query(path, region, None)
    }
}

impl QueryVectorsInput {
    /// Validate the internal query before reading its source from the named index.
    /// The native request decoder still requires a vector, text, or both on the wire.
    ///
    /// # Errors
    /// Rejects invalid keys, query parameters, conflicting sources and native continuations.
    pub fn validate_key_query(&self, key: &str, region: &str) -> Result<(), ProtocolError> {
        if self.query_vector.is_some()
            || self.next_token.is_some()
            || self.index_arn.is_some()
            || self.query_texts.as_ref().is_some_and(|clauses| clauses.len() != 1)
        {
            return Err(ProtocolError::validation("query", "Invalid key query"));
        }
        self.validate_query("", region, Some(key))
    }

    fn validate_query(&self, path: &str, region: &str, source_key: Option<&str>) -> Result<(), ProtocolError> {
        validate_index_fields(
            self.vector_bucket_name.as_deref(),
            self.index_name.as_deref(),
            self.index_arn.as_deref(),
            path,
            region,
        )?;
        {
            let value = &self.top_k;
            let field_path = child_path(path, "topK");
            validate_range(i64::from(*value), 1, 10000, &field_path)?;
        }
        if let Some(key) = source_key {
            validate_vector_key(key, "key")?;
        } else if self.query_vector.is_none() && self.query_texts.is_none() {
            return Err(ProtocolError::validation("queryVector", "Supply queryVector, queryTexts, or both"));
        }
        if let Some(fields) = &self.query_texts {
            let path = child_path(path, "queryTexts");
            validate_length(fields.len(), 1, 10, &path)?;
            let mut seen = HashSet::new();
            for (i, field) in fields.iter().enumerate() {
                validate_string("MetadataKey", &field.metadata_key, &format!("{path}[{i}].metadataKey"), region)?;
                validate_length(field.text.chars().count(), 1, 1024, &format!("{path}[{i}].text"))?;
                if !seen.insert(&field.metadata_key) {
                    return Err(ProtocolError::validation(&path, "Metadata keys must be unique"));
                }
            }
        }
        if let Some(value) = &self.query_vector {
            let field_path = child_path(path, "queryVector");
            value.validate(&field_path, region)?;
        }
        if let Some(value) = &self.query_mode {
            let field_path = child_path(path, "queryMode");
            validate_mode(*value, &field_path)?;
        }
        if let Some(value) = &self.next_token {
            let field_path = child_path(path, "nextToken");
            validate_string("QueryVectorsNextToken", value, &field_path, region)?;
        }
        validate_index_selector(self.vector_bucket_name.as_deref(), self.index_name.as_deref(), self.index_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for TagResourceInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        {
            let value = &self.resource_arn;
            let field_path = child_path(path, "resourceArn");
            validate_string("ResourceARN", value, &field_path, region)?;
        }
        {
            let value = &self.tags;
            let field_path = child_path(path, "tags");
            validate_length(value.len(), 0, 50, &field_path)?;
            for (key, value) in value {
                validate_string("TagKey", key, &field_path, region)?;
                validate_string("TagValue", value, &field_path, region)?;
            }
        }
        Ok(())
    }
}

impl Validate for UntagResourceInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        {
            let value = &self.resource_arn;
            let field_path = child_path(path, "resourceArn");
            validate_string("ResourceARN", value, &field_path, region)?;
        }
        {
            let value = &self.tag_keys;
            let field_path = child_path(path, "tagKeys");
            for (index, item) in value.iter().enumerate() {
                let item_path = format!("{field_path}[{index}]");
                validate_string("TagKey", item, &item_path, region)?;
            }
        }
        Ok(())
    }
}

impl Validate for UpdateIndexModeInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        validate_index_fields(
            self.vector_bucket_name.as_deref(),
            self.index_name.as_deref(),
            self.index_arn.as_deref(),
            path,
            region,
        )?;
        {
            let value = &self.index_mode;
            let field_path = child_path(path, "indexMode");
            validate_mode(*value, &field_path)?;
        }
        validate_index_selector(self.vector_bucket_name.as_deref(), self.index_name.as_deref(), self.index_arn.as_deref())?;
        Ok(())
    }
}

impl Validate for UpdateMetadataConfigurationInput {
    fn validate(&self, path: &str, region: &str) -> Result<(), ProtocolError> {
        let bucket = self.vector_bucket_name.as_deref();
        let name = self.index_name.as_deref();
        let arn = self.index_arn.as_deref();
        validate_index_fields(bucket, name, arn, path, region)?;
        validate_index_selector(bucket, name, arn)?;
        // RustFS requires a nonempty change even though the model permits an empty add list.
        match (&self.add, &self.delete) {
            (Some(add), None) => {
                validate_text_configurations(&add.text_search_configurations, 1, &child_path(path, "add"), region)
            }
            (None, Some(delete)) => validate_text_keys(
                delete
                    .text_search_configurations
                    .iter()
                    .map(|field| field.metadata_key.as_str()),
                1,
                &child_path(path, "delete.textSearchConfigurations"),
                region,
            ),
            _ => Err(ProtocolError::validation("add", "Provide exactly one of add and delete")),
        }
    }
}

impl Validate for VectorData {
    fn validate(&self, path: &str, _region: &str) -> Result<(), ProtocolError> {
        {
            let value = &self.float32;
            let field_path = child_path(path, "float32");
            validate_length(value.len(), 1, 4096, &field_path)?;
            if let Some((index, _)) = value.iter().enumerate().find(|(_, item)| !item.is_finite()) {
                let item_path = format!("{field_path}[{index}]");
                return Err(ProtocolError::validation(&item_path, "Vector values must be finite float32 numbers"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod key_check_tests {
    use super::{GetVectorsInput, QueryText, QueryVectorsInput, VectorData};
    use crate::Route;
    use proptest::prelude::*;

    #[test]
    fn key_check_is_key_only_and_does_not_raise_the_native_limit() {
        let route = Route::recognize(&http::Method::POST, "/GetVectors").expect("GetVectors route");
        for count in [0, 1, 100, 101, 500, 501] {
            let keys = (0..count).map(|i| format!("key-{i}")).collect::<Vec<_>>();
            let input = GetVectorsInput::for_key_check("vectors", "a.b", keys.clone());
            assert_eq!(input.is_ok(), (1..=500).contains(&count));
            if let Ok(input) = input {
                assert_eq!(input.keys, keys);
                assert_eq!(input.return_metadata, Some(false));
                assert_eq!(input.return_data, Some(false));
                let body = serde_json::to_vec(&input).expect("encode key-only input");
                assert_eq!(route.parse(None, &body, "us-east-1").is_ok(), count <= 100);
            }
        }
    }

    #[test]
    fn key_check_rejects_duplicate_keys_and_noncanonical_resources() {
        let check = |bucket, index, keys| GetVectorsInput::for_key_check(bucket, index, keys);
        assert!(check("vectors", "a.b", vec!["a".into(), "b".into(), "a".into()]).is_err());
        for (bucket, index) in [
            ("bucket.name", "a.b"),
            ("vectors", "a/b"),
            ("vectors", "a%2Eb"),
            ("vec", "-bad"),
        ] {
            assert!(check(bucket, index, vec!["key".into()]).is_err());
        }
        for length in [0, 1, 1024, 1025] {
            assert_eq!(check("vectors", "a.b", vec!["🌊".repeat(length)]).is_ok(), (1..=1024).contains(&length));
        }
    }

    fn by_key(top_k: i32) -> QueryVectorsInput {
        serde_json::from_value(serde_json::json!({
            "vectorBucketName": "vectors", "indexName": "a.b", "topK": top_k
        }))
        .unwrap()
    }

    #[test]
    fn key_query_retains_native_request_and_text_limits() {
        let region = "us-east-1";
        let native = Route::recognize(&http::Method::POST, "/QueryVectors").unwrap();
        for k in [0, 1, 10_000, 10_001] {
            let input = by_key(k);
            assert_eq!(input.validate_key_query("雪 /+%", region).is_ok(), (1..=10_000).contains(&k));
            assert!(native.parse(None, &serde_json::to_vec(&input).unwrap(), region).is_err());
        }
        let mut input = by_key(4);
        input.query_vector = Some(VectorData { float32: vec![1.0, 2.0] });
        assert!(input.validate_key_query("key", region).is_err());
        assert!(native.parse(None, &serde_json::to_vec(&input).unwrap(), region).is_ok());
        input.query_vector = None;
        input.next_token = Some("native".into());
        assert!(input.validate_key_query("key", region).is_err());
        input.next_token = None;
        for len in [0, 1, 1024, 1025] {
            input.query_texts = Some(vec![QueryText {
                metadata_key: "description".into(),
                text: "雪".repeat(len),
            }]);
            assert_eq!(input.validate_key_query("key", region).is_ok(), (1..=1024).contains(&len));
        }
        input.query_texts = Some(
            ["title", "body"]
                .map(|field| QueryText {
                    metadata_key: field.to_owned(),
                    text: "rustfs".into(),
                })
                .to_vec(),
        );
        assert!(input.validate_key_query("key", region).is_err());
        assert!(native.parse(None, &serde_json::to_vec(&input).unwrap(), region).is_ok());
    }

    proptest! {
        #[test]
        fn key_query_validates_literal_key_and_top_k(key in ".{0,1026}", k in -1i32..10_003) {
            prop_assert_eq!(by_key(k).validate_key_query(&key, "us-east-1").is_ok(),
                (1..=1024).contains(&key.chars().count()) && (1..=10_000).contains(&k));
        }

        #[test]
        fn key_check_counts_characters_and_preserves_literal_keys(key in ".{0,1026}") {
            let input = GetVectorsInput::for_key_check("vectors", "a.b", vec![key.clone()]);
            prop_assert_eq!(input.is_ok(), (1..=1024).contains(&key.chars().count()));
            if let Ok(input) = input {
                prop_assert_eq!(input.keys, vec![key]);
            }
        }
    }
}
