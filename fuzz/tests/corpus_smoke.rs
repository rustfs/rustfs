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

//! Deterministic corpus smoke for differential and property-based fuzz targets.

use std::fs;
use std::path::Path;

use serde_json::json;

fn replay_checked_in_corpus(target: &str, exercise: fn(&[u8])) {
    let corpus = Path::new(env!("CARGO_MANIFEST_DIR")).join("corpus").join(target);
    let mut seeds: Vec<_> = fs::read_dir(corpus)
        .expect("open checked-in fuzz corpus")
        .map(|entry| entry.expect("read corpus entry").path())
        .filter(|path| path.is_file())
        .collect();
    seeds.sort_unstable();
    assert!(!seeds.is_empty(), "no seeds for {target}");

    for seed in seeds {
        let input = fs::read(&seed).expect("read checked-in seed");
        assert!(!input.is_empty(), "empty seed: {}", seed.display());
        exercise(&input);
    }
}

#[test]
fn smoke_fuzz_compression_stream() {
    replay_checked_in_corpus("fuzz_compression_stream", rustfs_fuzz::fuzz_compression_stream);
}

#[test]
fn smoke_fuzz_erasure_range_decode() {
    replay_checked_in_corpus("fuzz_erasure_range_decode", rustfs_fuzz::fuzz_erasure_range_decode);
}

#[test]
fn smoke_fuzz_filemeta_version_history() {
    replay_checked_in_corpus("fuzz_filemeta_version_history", rustfs_fuzz::fuzz_filemeta_version_history);
}

#[test]
fn smoke_fuzz_lifecycle_version_selection() {
    replay_checked_in_corpus("fuzz_lifecycle_version_selection", rustfs_fuzz::fuzz_lifecycle_version_selection);
}

#[test]
fn smoke_fuzz_multipart_checksum() {
    replay_checked_in_corpus("fuzz_multipart_checksum", rustfs_fuzz::fuzz_multipart_checksum);
}

#[test]
fn smoke_fuzz_multipart_read_ranges() {
    replay_checked_in_corpus("fuzz_multipart_read_ranges", rustfs_fuzz::fuzz_multipart_read_ranges);
}

/// Simple SplitMix64 deterministic PRNG for reproducible synthetic fuzz buffers.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn gen_bytes(&mut self, len: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            let w = self.next_u64().to_le_bytes();
            let take = (len - out.len()).min(w.len());
            out.extend_from_slice(&w[..take]);
        }
        out
    }
}

fn synthetic_corpus(seed: u64, count: usize) -> Vec<Vec<u8>> {
    let mut rng = SplitMix64(seed);
    let mut seeds = vec![Vec::new(), vec![0u8], vec![0xFF; 16], b"XL2 \x01\x00\x00\x00".to_vec()];
    for idx in 0..count {
        let len = 8 + ((rng.next_u64() as usize) % (256 + idx * 16));
        seeds.push(rng.gen_bytes(len));
    }
    seeds
}

#[test]
fn smoke_fuzz_filemeta_decode() {
    let mut corpus = synthetic_corpus(0xF11E_AE7A_0001, 64);
    corpus.push(b"XL2 \x01\x03\x00\x00\x00\xc0\x00\x00\x00\x00".to_vec());
    corpus.push(vec![
        0x01, 0x81, 0xa8, b'f', b'u', b'z', b'z', b'-', b'k', b'e', b'y', 0xc4, 0x03, 1, 2, 3,
    ]);
    for input in &corpus {
        rustfs_fuzz::fuzz_filemeta_decode(input);
    }
}

#[test]
fn smoke_fuzz_bitrot_framing() {
    let corpus = synthetic_corpus(0xB172_07F2_0002, 64);
    for input in &corpus {
        rustfs_fuzz::fuzz_bitrot_framing(input);
    }
}

#[test]
fn smoke_fuzz_iam_policy_eval() {
    let mut corpus = synthetic_corpus(0x1A40_9011_0003, 64);
    // Explicit Deny + Allow collision seed
    corpus.push(
        serde_json::to_vec(&json!({
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": ["s3:*"],
                    "Resource": ["arn:aws:s3:::*"]
                },
                {
                    "Effect": "Deny",
                    "Action": ["s3:GetObject"],
                    "Resource": ["arn:aws:s3:::prod-bkt/secret/*"],
                    "Condition": {
                        "IpAddress": { "aws:SourceIp": ["10.42.0.0/16"] }
                    }
                }
            ]
        }))
        .unwrap(),
    );
    corpus.push(br#"{"Version":"1999-01-01","Statement":[]}"#.to_vec());
    for input in &corpus {
        rustfs_fuzz::fuzz_iam_policy_eval(input);
    }
}

#[test]
fn smoke_fuzz_kms_envelope() {
    let mut corpus = synthetic_corpus(0x4B4D_5300_0004, 48);
    // Bound v1 envelope
    corpus.push(
        serde_json::to_vec(&json!({
            "key_id": "k1",
            "master_key_id": "mk1",
            "key_spec": "AES_256",
            "encrypted_key": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
            "nonce": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            "encryption_context": {"bucket": "prod", "object": "key.bin"},
            "created_at": "2026-06-01T00:00:00Z[UTC]",
            "context_binding": 1
        }))
        .unwrap(),
    );
    // Unknown future context_binding version (must fail closed in envelope_wrap_aad)
    corpus.push(
        serde_json::to_vec(&json!({
            "key_id": "k2",
            "master_key_id": "mk1",
            "key_spec": "AES_256",
            "encrypted_key": [1, 2, 3],
            "nonce": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            "encryption_context": {"bucket": "prod"},
            "created_at": "2026-06-01T00:00:00Z[UTC]",
            "context_binding": 99
        }))
        .unwrap(),
    );
    for input in &corpus {
        rustfs_fuzz::fuzz_kms_envelope(input);
    }
}

#[test]
fn smoke_fuzz_s3_sigv4_and_xml() {
    // Explicit verification of XML security rejection gates (XXE / Billion Laughs / deep nesting)
    let xxe = br#"<?xml version="1.0"?><!DOCTYPE lolz [<!ENTITY lol "lol">]><Delete><Object><Key>&lol;</Key></Object></Delete>"#;
    assert!(rustfs_fuzz::validate_xml_envelope_bounds(xxe).is_err());

    let deep_open: String = (0..20).map(|i| format!("<n{i}>")).collect();
    let deep_close: String = (0..20).rev().map(|i| format!("</n{i}>")).collect();
    let deep_xml = format!("{deep_open}x{deep_close}");
    assert!(rustfs_fuzz::validate_xml_envelope_bounds(deep_xml.as_bytes()).is_err());

    let mut corpus = synthetic_corpus(0x5164_8811_0005, 64);
    corpus.push(xxe.to_vec());
    corpus.push(deep_xml.into_bytes());
    corpus.push(br#"<Delete><Quiet>true</Quiet><Object><Key>a.txt</Key></Object></Delete>"#.to_vec());
    corpus.push(
        br#"<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>"e2"</ETag></Part><Part><PartNumber>1</PartNumber><ETag>"e1"</ETag></Part></CompleteMultipartUpload>"#
            .to_vec(),
    );
    corpus.push(
        br#"<LifecycleConfiguration><Rule><ID>r1</ID><Status>Enabled</Status><Filter><Prefix>logs/</Prefix></Filter><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>"#
            .to_vec(),
    );
    for input in &corpus {
        rustfs_fuzz::fuzz_s3_sigv4_and_xml(input);
    }
}

#[test]
fn smoke_fuzz_s3_select_sql() {
    rustfs_fuzz::verify_s3_select_dos_guards();

    let mut corpus = synthetic_corpus(0x5345_1EC7_0006, 36);
    for sql in [
        "SELECT * FROM S3Object LIMIT 3",
        "SELECT s.name, s.age FROM S3Object s WHERE CAST(s.age AS INT) > 25",
        "SELECT COUNT(*) FROM S3Object",
        "SELECT * FROM S3Object UNION ALL SELECT * FROM S3Object",
        "SELECT (((((1 + 2))))) FROM S3Object",
        "INVALID SQL SYNTAX (((",
    ] {
        corpus.push(sql.as_bytes().to_vec());
    }
    for input in &corpus {
        rustfs_fuzz::fuzz_s3_select_sql(input);
    }
}

#[test]
fn smoke_fuzz_delete_options_and_bulk_paths() {
    let mut corpus = synthetic_corpus(0xDE10_9A74_0007, 64);
    corpus.push(b"{}".to_vec());
    corpus.push(
        serde_json::to_vec(&json!({
            "recursive": true,
            "immediate": false,
            "undo_write": true,
            "undo_delete": true,
            "old_data_dir": "11111111-2222-3333-4444-555555555555",
            "delete_recovery_bucket_incarnation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            "recoverable_delete": true,
            "orphan_data_dir": false
        }))
        .unwrap(),
    );
    for path_seed in [
        "UPPER/CASE/Key.TXT",
        "utf8/日本語/données/émoji.bin",
        "dir/",
        "a/b/c/",
        "nested/object",
        "nested\\object",
        "a\\\\b\\c\\",
        "spaces in key/sub dir/",
        "../escape/./dot//double",
    ] {
        corpus.push(path_seed.as_bytes().to_vec());
    }
    for input in &corpus {
        rustfs_fuzz::fuzz_delete_options_and_bulk_paths(input);
    }
}

#[test]
fn smoke_fuzz_filemeta_version_and_null_marker() {
    let mut corpus = synthetic_corpus(0xF11E_0000_0008, 64);
    // All-zero and high-entropy seeds stress equal-mod_time ties and null-marker replacement.
    corpus.push(vec![0u8; 128]);
    corpus.push(vec![1u8; 128]);
    corpus.push((0u8..=255u8).collect());
    for input in &corpus {
        rustfs_fuzz::fuzz_filemeta_version_and_null_marker(input);
    }
}
