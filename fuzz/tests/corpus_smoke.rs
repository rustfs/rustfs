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

//! Deterministic corpus smoke runner exercising all 6 production differential /
//! property fuzz target entrypoints on stable `cargo test` without requiring
//! nightly `cargo-fuzz` / `-Zsanitizer=fuzzer`.

use std::fs;
use std::path::Path;

use rustfs_ecstore::fuzz_exports::{
    DocumentReading,
    cors_tagging::{parse_cors, parse_tagging},
    persistence::{
        parse_bucket_encryption, parse_lifecycle_legacy_dates, parse_object_lock, parse_public_access_block, parse_replication,
        parse_versioning,
    },
};
use rustfs_kms::fuzz_exports::DataKeyEnvelope;
use rustfs_policy::policy::{BucketPolicy, Policy, Validator};
use serde_json::json;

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

fn committed_corpus(target: &str) -> Vec<(String, Vec<u8>)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("corpus").join(target);
    let mut entries: Vec<_> = fs::read_dir(&dir)
        .unwrap_or_else(|err| panic!("failed to read corpus dir {}: {err}", dir.display()))
        .map(|entry| entry.expect("readable corpus directory entry").path())
        .filter(|path| path.is_file())
        .collect();
    entries.sort();
    assert!(
        entries.len() >= 4,
        "corpus directory {} must contain at least 4 seeds, found {}",
        dir.display(),
        entries.len()
    );
    entries
        .into_iter()
        .map(|path| {
            let name = path.file_name().expect("corpus seed filename").to_string_lossy().into_owned();
            let bytes = fs::read(&path).unwrap_or_else(|err| panic!("failed to read seed {}: {err}", path.display()));
            (name, bytes)
        })
        .collect()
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
    let committed = committed_corpus("fuzz_filemeta_decode");
    let valid_seed = committed
        .iter()
        .find(|(name, _)| name == "seed-valid-marshaled.bin")
        .expect("seed-valid-marshaled.bin must exist");
    let loaded = rustfs_filemeta::FileMeta::load(&valid_seed.1).expect("seed-valid-marshaled.bin must decode cleanly");
    assert_eq!(loaded.versions.len(), 2);
    for (_, input) in &committed {
        rustfs_fuzz::fuzz_filemeta_decode(input);
    }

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
    let committed = committed_corpus("fuzz_bitrot_framing");
    for (_, input) in &committed {
        rustfs_fuzz::fuzz_bitrot_framing(input);
    }

    let corpus = synthetic_corpus(0xB172_07F2_0002, 64);
    for input in &corpus {
        rustfs_fuzz::fuzz_bitrot_framing(input);
    }
}

#[test]
fn smoke_fuzz_iam_policy_eval() {
    let committed = committed_corpus("fuzz_iam_policy_eval");
    for (name, input) in &committed {
        match name.as_str() {
            "seed-allow-ip-condition.json" | "seed-not-action-deny.json" => {
                Policy::parse_config(input).unwrap_or_else(|err| panic!("{name} must parse as valid IAM policy: {err}"));
            }
            "seed-bucket-policy-principal.json" => {
                let bp: BucketPolicy =
                    serde_json::from_slice(input).unwrap_or_else(|err| panic!("{name} must parse as BucketPolicy: {err}"));
                bp.is_valid()
                    .unwrap_or_else(|err| panic!("{name} must pass BucketPolicy::is_valid: {err}"));
            }
            _ => {}
        }
        rustfs_fuzz::fuzz_iam_policy_eval(input);
    }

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
    let committed = committed_corpus("fuzz_kms_envelope");
    for (name, input) in &committed {
        if name.ends_with(".json") {
            let _: DataKeyEnvelope =
                serde_json::from_slice(input).unwrap_or_else(|err| panic!("{name} must parse as DataKeyEnvelope: {err}"));
        }
        rustfs_fuzz::fuzz_kms_envelope(input);
    }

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
    let xxe = br#"<?xml version="1.0"?><!DOCTYPE root [<!ENTITY expand "payload">]><Delete><Object><Key>&expand;</Key></Object></Delete>"#;
    assert!(rustfs_fuzz::validate_xml_envelope_bounds(xxe).is_err());

    let deep_open_20: String = (0..20).map(|i| format!("<n{i}>")).collect();
    let deep_close_20: String = (0..20).rev().map(|i| format!("</n{i}>")).collect();
    let deep_xml_20 = format!("{deep_open_20}x{deep_close_20}");
    assert!(rustfs_fuzz::validate_xml_envelope_bounds(deep_xml_20.as_bytes()).is_err());

    // Deep nesting beyond production `rustfs_gateway_xml::MAX_DEPTH` (32)
    let deep_open_40: String = (0..40).map(|_| "<node>").collect();
    let deep_close_40: String = (0..40).map(|_| "</node>").collect();
    let deep_xml_40 = format!("{deep_open_40}x{deep_close_40}");

    // Verify every production XML decoder directly rejects XXE/DOCTYPE and >32-level nesting
    for adversarial in [xxe.as_slice(), deep_xml_40.as_bytes(), b"", b"\xff\xfe\x80"] {
        assert!(parse_lifecycle_legacy_dates(adversarial).is_err());
        assert!(parse_cors(adversarial).is_err());
        assert!(parse_tagging(adversarial).is_err());
        assert!(parse_versioning(adversarial).is_err());
        assert!(parse_bucket_encryption(adversarial).is_err());
        assert!(parse_public_access_block(adversarial).is_err());
        assert!(parse_object_lock(adversarial).is_err());
        assert!(parse_replication(adversarial).is_err());
        for reading in [DocumentReading::RustFs, DocumentReading::Tree] {
            assert!(rustfs_fuzz::decode_delete_objects_xml(adversarial, reading).is_err());
            assert!(rustfs_fuzz::decode_complete_multipart_upload_xml(adversarial, reading).is_err());
        }
    }

    // Verify valid DeleteObjects and CompleteMultipartUpload decode through production gateway codecs
    let valid_delete = br#"<Delete><Quiet>true</Quiet><Object><Key>a.txt</Key></Object></Delete>"#;
    let valid_cmu = br#"<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>"e2"</ETag></Part><Part><PartNumber>1</PartNumber><ETag>"e1"</ETag></Part></CompleteMultipartUpload>"#;
    for reading in [DocumentReading::RustFs, DocumentReading::Tree] {
        let del = rustfs_fuzz::decode_delete_objects_xml(valid_delete, reading).expect("valid DeleteObjects XML");
        assert_eq!(del.delete.quiet, Some(true));
        assert_eq!(del.delete.objects.len(), 1);
        assert_eq!(del.delete.objects[0].key.as_str(), "a.txt");

        let cmu =
            rustfs_fuzz::decode_complete_multipart_upload_xml(valid_cmu, reading).expect("valid CompleteMultipartUpload XML");
        assert_eq!(cmu.multipart_upload.parts.len(), 2);
        assert_eq!(cmu.multipart_upload.parts[0].part_number, 2);
        assert_eq!(cmu.multipart_upload.parts[1].part_number, 1);
    }

    // Exercise every committed seed in `fuzz/corpus/fuzz_s3_sigv4_and_xml`
    let committed = committed_corpus("fuzz_s3_sigv4_and_xml");
    for (name, input) in &committed {
        match name.as_str() {
            "seed-complete-multipart-unordered.xml" => {
                for reading in [DocumentReading::RustFs, DocumentReading::Tree] {
                    let decoded = rustfs_fuzz::decode_complete_multipart_upload_xml(input, reading)
                        .unwrap_or_else(|err| panic!("{name} must decode under {reading:?}: {err}"));
                    let numbers: Vec<i32> = decoded.multipart_upload.parts.iter().map(|p| p.part_number).collect();
                    assert_eq!(numbers, vec![3, 1, 1, 2]);
                }
            }
            "seed-lifecycle-configuration.xml" => {
                let lc =
                    parse_lifecycle_legacy_dates(input).unwrap_or_else(|err| panic!("{name} must parse as lifecycle XML: {err}"));
                assert_eq!(lc.rules.len(), 1);
            }
            _ => {}
        }
        rustfs_fuzz::fuzz_s3_sigv4_and_xml(input);
    }

    // >1000 keys batch delete boundary (must reach all production decoders and never panic)
    let mut over_1000_keys = String::from("<Delete>");
    for idx in 0..1005 {
        over_1000_keys.push_str(&format!("<Object><Key>k{idx}</Key></Object>"));
    }
    over_1000_keys.push_str("</Delete>");
    assert!(
        over_1000_keys.len() <= 64 * 1024,
        "over_1000_keys seed must stay under fuzz_s3_sigv4_and_xml size cap"
    );
    for reading in [DocumentReading::RustFs, DocumentReading::Tree] {
        let decoded = rustfs_fuzz::decode_delete_objects_xml(over_1000_keys.as_bytes(), reading)
            .expect(">1000 keys XML must decode without panicking");
        assert_eq!(decoded.delete.objects.len(), 1005);
    }

    let mut corpus = synthetic_corpus(0x5164_8811_0005, 64);
    corpus.push(xxe.to_vec());
    corpus.push(deep_xml_20.into_bytes());
    corpus.push(deep_xml_40.into_bytes());
    corpus.push(valid_delete.to_vec());
    corpus.push(valid_cmu.to_vec());
    corpus.push(over_1000_keys.into_bytes());
    corpus.push(b"<Delete><Object><Key>truncated".to_vec());
    corpus.push(b"<CompleteMultipartUpload><Part><PartNumber>1".to_vec());
    corpus.push(b"<Delete><Object><Key>bad-\xff\xfe</Key></Object></Delete>".to_vec());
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

    let committed = committed_corpus("fuzz_s3_select_sql");
    for (_, input) in &committed {
        rustfs_fuzz::fuzz_s3_select_sql(input);
    }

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
