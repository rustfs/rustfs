// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Deterministic cross-language dataset generators and pinned protocol/SDK manifest.
//!
//! The `SplitMix64` PRNG and dyadic `f32` mapping here match `scripts/test/s3vectors_dual_compat.py`
//! bit-for-bit so Rust SDK, SigV4 HTTP, Boto3, and AWS CLI runs exercise identical vectors and metadata.

use crate::vector::protocol::{Operation, dto};
use aws_sdk_s3vectors::types::{PutInputVector, VectorData};
use aws_smithy_types::Document;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest as _, Sha256};
use std::collections::HashMap;

pub(crate) const PINNED_BOTOCORE_COMMIT: &str = "d35cf0069c50e5234db964ba441221409cfa79f9";
pub(crate) const PINNED_SERVICE_API_VERSION: &str = "2025-07-15";
pub(crate) const PINNED_RUST_SDK_CRATE: &str = "aws-sdk-s3vectors";
pub(crate) const PINNED_RUST_SDK_VERSION: &str = "1.56.0";
pub(crate) const RECOMMENDED_BOTO3_VERSION: &str = "1.42.79";
pub(crate) const DATASET_GENERATOR_VERSION: &str = "rustfs-s3vectors-splitmix64-v1";
pub(crate) const DEFAULT_COMPAT_SEED: u64 = 0x3557_0009_2025_0715;

/// Operations present in `botocore` `d35cf006` (`2025-07-15`) that are explicitly deferred in Issue #3557.
pub(crate) const DEFERRED_LOGGING_OPERATIONS: [&str; 2] = ["PutVectorBucketLogging", "GetVectorBucketLogging"];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PinnedCompatManifest {
    pub(crate) generator_version: String,
    pub(crate) default_seed_hex: String,
    pub(crate) botocore_commit: String,
    pub(crate) service_api_version: String,
    pub(crate) rust_sdk_crate: String,
    pub(crate) rust_sdk_version: String,
    pub(crate) recommended_boto3_version: String,
    pub(crate) active_operations: Vec<String>,
    pub(crate) deferred_operations: Vec<String>,
}

impl PinnedCompatManifest {
    pub(crate) fn current() -> Self {
        Self {
            generator_version: DATASET_GENERATOR_VERSION.to_owned(),
            default_seed_hex: format!("0x{DEFAULT_COMPAT_SEED:016x}"),
            botocore_commit: PINNED_BOTOCORE_COMMIT.to_owned(),
            service_api_version: PINNED_SERVICE_API_VERSION.to_owned(),
            rust_sdk_crate: PINNED_RUST_SDK_CRATE.to_owned(),
            rust_sdk_version: PINNED_RUST_SDK_VERSION.to_owned(),
            recommended_boto3_version: RECOMMENDED_BOTO3_VERSION.to_owned(),
            active_operations: Operation::ALL.iter().map(|op| op.name().to_owned()).collect(),
            deferred_operations: DEFERRED_LOGGING_OPERATIONS.iter().map(|op| (*op).to_owned()).collect(),
        }
    }
}

/// Portable SplitMix64 generator producing identical sequences in Rust and Python.
#[derive(Clone, Debug)]
pub(crate) struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    pub(crate) const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub(crate) const fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Maps upper bits to an exact dyadic `f32` in `[-1.0, 1.0)` with 1/32 (`0.03125`) step
    /// so JSON decimal formatting (at most 5 fractional digits) is identical across Rust `f32` and Python `float`.
    pub(crate) fn next_dyadic_f32(&mut self) -> f32 {
        let raw = ((self.next_u64() >> 58) & 0x3F) as i32 - 32;
        (raw as f32) / 32.0
    }
}

pub(crate) fn record_stream_seed(base_seed: u64, record_index: usize) -> u64 {
    base_seed ^ ((record_index as u64).wrapping_mul(0xD6E8_FEB8_6659_FD93))
}

/// Generates a deterministic non-zero `f32` vector safe for both `euclidean` and `cosine` metrics.
pub(crate) fn deterministic_vector(base_seed: u64, record_index: usize, dimension: usize) -> Vec<f32> {
    assert!((1..=4096).contains(&dimension), "dimension must be within 1..=4096");
    let mut rng = SplitMix64::new(record_stream_seed(base_seed, record_index));
    let mut values: Vec<f32> = (0..dimension).map(|_| rng.next_dyadic_f32()).collect();
    if values.iter().all(|v| *v == 0.0) {
        values[0] = 0.5;
    }
    values
}

/// Generates deterministic printable ASCII of exact byte length with zero JSON escaping overhead.
pub(crate) fn deterministic_ascii_payload(base_seed: u64, record_index: usize, byte_len: usize) -> String {
    const ALPHABET: &[u8; 64] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_";
    let mut rng = SplitMix64::new(record_stream_seed(base_seed ^ 0xA5A5_5A5A_F0F0_0F0F, record_index));
    let mut bytes = Vec::with_capacity(byte_len);
    while bytes.len() < byte_len {
        let word = rng.next_u64();
        for shift in (0..64).step_by(6) {
            if bytes.len() == byte_len {
                break;
            }
            let idx = ((word >> shift) & 0x3F) as usize;
            bytes.push(ALPHABET[idx]);
        }
    }
    String::from_utf8(bytes).expect("ASCII alphabet is valid UTF-8")
}

/// Byte accounting for a generated vector record across raw storage and all 4 `ListVectors` projections.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RecordByteAccounting {
    pub(crate) key: String,
    pub(crate) key_utf8_bytes: usize,
    pub(crate) dimension: usize,
    pub(crate) raw_vector_f32_bytes: usize,
    pub(crate) filterable_metadata_json_bytes: usize,
    pub(crate) non_filterable_metadata_json_bytes: usize,
    pub(crate) total_metadata_json_bytes: usize,
    pub(crate) raw_logical_record_bytes: usize,
    pub(crate) list_json_bytes_key_only: usize,
    pub(crate) list_json_bytes_data_only: usize,
    pub(crate) list_json_bytes_metadata_only: usize,
    pub(crate) list_json_bytes_data_and_metadata: usize,
}

impl RecordByteAccounting {
    pub(crate) fn list_json_bytes(&self, return_data: bool, return_metadata: bool) -> usize {
        match (return_data, return_metadata) {
            (false, false) => self.list_json_bytes_key_only,
            (true, false) => self.list_json_bytes_data_only,
            (false, true) => self.list_json_bytes_metadata_only,
            (true, true) => self.list_json_bytes_data_and_metadata,
        }
    }

    pub(crate) fn projected_raw_column_bytes(&self, return_data: bool, return_metadata: bool) -> usize {
        let mut total = self.key_utf8_bytes;
        if return_data {
            total += self.raw_vector_f32_bytes;
        }
        if return_metadata {
            total += self.filterable_metadata_json_bytes + self.non_filterable_metadata_json_bytes;
        }
        total
    }
}

#[derive(Clone, Debug)]
pub(crate) struct GeneratedVectorRecord {
    pub(crate) key: String,
    pub(crate) data: Vec<f32>,
    pub(crate) metadata: Map<String, Value>,
    pub(crate) accounting: RecordByteAccounting,
}

impl GeneratedVectorRecord {
    pub(crate) fn to_wire_json(&self) -> Value {
        json!({
            "key": self.key,
            "data": { "float32": self.data },
            "metadata": Value::Object(self.metadata.clone()),
        })
    }

    pub(crate) fn to_sdk_input(&self) -> PutInputVector {
        PutInputVector::builder()
            .key(&self.key)
            .data(VectorData::Float32(self.data.clone()))
            .metadata(json_value_to_document(&Value::Object(self.metadata.clone())))
            .build()
            .expect("valid PutInputVector")
    }
}

pub(crate) fn json_value_to_document(value: &Value) -> Document {
    match value {
        Value::Null => Document::Null,
        Value::Bool(b) => Document::Bool(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if i >= 0 {
                    Document::Number(aws_smithy_types::Number::PosInt(i as u64))
                } else {
                    Document::Number(aws_smithy_types::Number::NegInt(i))
                }
            } else if let Some(u) = n.as_u64() {
                Document::Number(aws_smithy_types::Number::PosInt(u))
            } else {
                Document::Number(aws_smithy_types::Number::Float(n.as_f64().expect("finite JSON number")))
            }
        }
        Value::String(s) => Document::String(s.clone()),
        Value::Array(items) => Document::Array(items.iter().map(json_value_to_document).collect()),
        Value::Object(map) => Document::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), json_value_to_document(v)))
                .collect::<HashMap<_, _>>(),
        ),
    }
}

fn measure_list_output_bytes(key: &str, data: &[f32], metadata: &Map<String, Value>, ret_data: bool, ret_meta: bool) -> usize {
    let projected = dto::ListOutputVector {
        key: key.to_owned(),
        data: ret_data.then(|| dto::VectorData { float32: data.to_vec() }),
        metadata: ret_meta.then(|| Value::Object(metadata.clone())),
    };
    serde_json::to_vec(&projected).expect("serialize ListOutputVector").len()
}

/// Builds a deterministic record with a large non-filterable metadata payload of `non_filterable_blob_len` bytes.
pub(crate) fn generate_large_metadata_record(
    base_seed: u64,
    record_index: usize,
    dimension: usize,
    non_filterable_key: &str,
    non_filterable_blob_len: usize,
) -> GeneratedVectorRecord {
    let key = format!("vec-{record_index:04}");
    let data = deterministic_vector(base_seed, record_index, dimension);
    let tier = match record_index % 3 {
        0 => "alpha",
        1 => "beta",
        _ => "gamma",
    };
    let blob = deterministic_ascii_payload(base_seed, record_index, non_filterable_blob_len);

    let mut filterable_only = Map::new();
    filterable_only.insert("seq".to_owned(), json!(record_index));
    filterable_only.insert("tier".to_owned(), Value::String(tier.to_owned()));

    let mut non_filterable_only = Map::new();
    non_filterable_only.insert(non_filterable_key.to_owned(), Value::String(blob));

    let mut metadata = filterable_only.clone();
    for (k, v) in &non_filterable_only {
        metadata.insert(k.clone(), v.clone());
    }

    let filterable_metadata_json_bytes = serde_json::to_vec(&filterable_only).unwrap().len();
    let non_filterable_metadata_json_bytes = serde_json::to_vec(&non_filterable_only).unwrap().len();
    let total_metadata_json_bytes = serde_json::to_vec(&metadata).unwrap().len();
    assert!(
        total_metadata_json_bytes <= 102_400,
        "generated metadata {total_metadata_json_bytes} B exceeds S3 Vectors 102,400 B ceiling"
    );

    let key_utf8_bytes = key.len();
    let raw_vector_f32_bytes = dimension * std::mem::size_of::<f32>();
    let accounting = RecordByteAccounting {
        key: key.clone(),
        key_utf8_bytes,
        dimension,
        raw_vector_f32_bytes,
        filterable_metadata_json_bytes,
        non_filterable_metadata_json_bytes,
        total_metadata_json_bytes,
        raw_logical_record_bytes: key_utf8_bytes + raw_vector_f32_bytes + total_metadata_json_bytes,
        list_json_bytes_key_only: measure_list_output_bytes(&key, &data, &metadata, false, false),
        list_json_bytes_data_only: measure_list_output_bytes(&key, &data, &metadata, true, false),
        list_json_bytes_metadata_only: measure_list_output_bytes(&key, &data, &metadata, false, true),
        list_json_bytes_data_and_metadata: measure_list_output_bytes(&key, &data, &metadata, true, true),
    };

    GeneratedVectorRecord {
        key,
        data,
        metadata,
        accounting,
    }
}

/// Builds a deterministic record whose serialized `ListOutputVector` JSON size under
/// `(return_data_for_target, return_metadata = true)` equals `target_list_json_bytes` to the single byte.
pub(crate) fn generate_exact_serialized_size_record(
    base_seed: u64,
    record_index: usize,
    dimension: usize,
    non_filterable_key: &str,
    target_list_json_bytes: usize,
    return_data_for_target: bool,
) -> GeneratedVectorRecord {
    let empty = generate_large_metadata_record(base_seed, record_index, dimension, non_filterable_key, 0);
    let baseline = empty.accounting.list_json_bytes(return_data_for_target, true);
    let blob_len = target_list_json_bytes
        .checked_sub(baseline)
        .expect("target_list_json_bytes must be >= empty-blob baseline");
    let record = generate_large_metadata_record(base_seed, record_index, dimension, non_filterable_key, blob_len);
    assert_eq!(
        record.accounting.list_json_bytes(return_data_for_target, true),
        target_list_json_bytes,
        "exact serialized ListOutputVector byte length mismatch"
    );
    record
}

/// Computes a deterministic SHA-256 hex digest of a generated dataset's wire JSON array
/// so Rust and Python runners can prove identical test input generation.
pub(crate) fn dataset_wire_sha256(records: &[GeneratedVectorRecord]) -> String {
    let mut payload = Value::Array(records.iter().map(GeneratedVectorRecord::to_wire_json).collect());
    // Match Python's sort_keys=True even when the workspace enables serde_json/preserve_order.
    payload.sort_all_objects();
    let canonical = serde_json::to_vec(&payload).expect("canonical JSON");
    hex_simd::encode_to_string(Sha256::digest(&canonical), hex_simd::AsciiCase::Lower)
}

#[test]
fn deterministic_generator_matches_python_runner_bit_for_bit() {
    let v0 = deterministic_vector(DEFAULT_COMPAT_SEED, 0, 4);
    assert_eq!(v0, vec![0.59375, -0.4375, -0.59375, 0.40625]);
    let records: Vec<_> = (0..4)
        .map(|i| generate_large_metadata_record(DEFAULT_COMPAT_SEED, i, 8, "blob", 64))
        .collect();
    assert_eq!(records[0].to_sdk_input().key(), "vec-0000");
    assert_eq!(
        dataset_wire_sha256(&records),
        "fcf300a8e3c1ec008a1c5dfd1a05eb324cdfc6a93d1dac72b5ff9aa41b88180f"
    );
}
