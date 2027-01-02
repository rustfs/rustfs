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

use std::collections::HashMap;
use std::fs;
use std::path::Path;

use rustfs_ecstore::fuzz_exports::{
    CodecError, DocumentReading, ErrorCode,
    cors_tagging::{CorsTaggingCodecError, parse_cors, parse_tagging},
    persistence::{
        PersistenceCodecError, parse_bucket_encryption, parse_lifecycle_legacy_dates, parse_object_lock,
        parse_public_access_block, parse_replication, parse_versioning,
    },
};
use rustfs_kms::fuzz_exports::DataKeyEnvelope;
use rustfs_policy::policy::{
    Args, BucketPolicy, BucketPolicyArgs, Policy, Validator,
    action::{Action, S3Action},
};
use serde_json::{Value, json};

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
fn smoke_fuzz_usage_observation() {
    replay_checked_in_corpus("fuzz_usage_observation", rustfs_fuzz::fuzz_usage_observation);
}

#[test]
fn smoke_fuzz_multipool_read_quorum() {
    replay_checked_in_corpus("fuzz_multipool_read_quorum", rustfs_fuzz::fuzz_multipool_read_quorum);
}

#[test]
fn smoke_fuzz_admin_inputs() {
    replay_checked_in_corpus("fuzz_admin_inputs", rustfs_fuzz::fuzz_admin_inputs);
}

#[test]
fn smoke_fuzz_compression_stream() {
    replay_checked_in_corpus("fuzz_compression_stream", rustfs_fuzz::fuzz_compression_stream);
}

#[test]
fn smoke_fuzz_delete_log_record() {
    replay_checked_in_corpus("fuzz_delete_log_record", rustfs_fuzz::fuzz_delete_log_record);
}

#[test]
fn smoke_fuzz_delete_metadata_quorum() {
    replay_checked_in_corpus("fuzz_delete_metadata_quorum", rustfs_fuzz::fuzz_delete_metadata_quorum);
}

#[test]
fn smoke_fuzz_extract_quota() {
    replay_checked_in_corpus("fuzz_extract_quota", rustfs_fuzz::fuzz_extract_quota);
}

#[test]
fn smoke_fuzz_bucket_config_clear() {
    replay_checked_in_corpus("local_metadata", rustfs_fuzz::fuzz_bucket_config_clear);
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
fn smoke_fuzz_fleet_capability_protocol() {
    let committed = committed_corpus("fuzz_fleet_capability_protocol");
    for (_, input) in &committed {
        rustfs_fuzz::fuzz_fleet_capability_protocol(input);
    }
    for input in synthetic_corpus(0x9973_F1EE_7CA9, 64) {
        rustfs_fuzz::fuzz_fleet_capability_protocol(&input);
    }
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

fn iam_conditions(source_ip: &str, username: &str) -> HashMap<String, Vec<String>> {
    let mut conds = HashMap::new();
    conds.insert("SourceIp".to_string(), vec![source_ip.to_string()]);
    conds.insert("aws:SourceIp".to_string(), vec![source_ip.to_string()]);
    conds.insert("username".to_string(), vec![username.to_string()]);
    conds.insert("aws:username".to_string(), vec![username.to_string()]);
    conds.insert("CurrentTime".to_string(), vec!["2026-06-01T00:00:00Z".to_string()]);
    conds
}

#[test]
fn smoke_fuzz_iam_policy_eval() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread runtime for IAM smoke");
    let committed = committed_corpus("fuzz_iam_policy_eval");
    let mut verified_seeds = 0usize;

    for (name, input) in &committed {
        match name.as_str() {
            "seed-allow-ip-condition.json" => {
                let policy =
                    Policy::parse_config(input).unwrap_or_else(|err| panic!("{name} must parse as valid IAM policy: {err}"));
                rt.block_on(async {
                    let groups = Some(vec!["ops".to_string()]);
                    let claims: HashMap<String, Value> = HashMap::from([("sub".to_string(), json!("alice"))]);

                    let allowed_conds = iam_conditions("10.42.0.9", "alice");
                    let allow_args = Args {
                        account: "alice",
                        groups: &groups,
                        action: Action::S3Action(S3Action::GetObjectAction),
                        bucket: "prod-bkt",
                        conditions: &allowed_conds,
                        is_owner: false,
                        object: "secret/key.txt",
                        claims: &claims,
                        deny_only: false,
                    };
                    assert!(
                        policy.is_allowed(&allow_args).await,
                        "{name} must allow alice from 10.42.0.9 on prod-bkt/secret/key.txt"
                    );

                    let wrong_ip_conds = iam_conditions("192.0.2.5", "alice");
                    let mut wrong_ip_args = allow_args.clone();
                    wrong_ip_args.conditions = &wrong_ip_conds;
                    assert!(!policy.is_allowed(&wrong_ip_args).await, "{name} must deny requests outside 10.42.0.0/16");

                    let wrong_user_conds = iam_conditions("10.42.0.9", "bob");
                    let mut wrong_user_args = allow_args.clone();
                    wrong_user_args.account = "bob";
                    wrong_user_args.conditions = &wrong_user_conds;
                    assert!(
                        !policy.is_allowed(&wrong_user_args).await,
                        "{name} must deny requests where aws:username != alice"
                    );

                    let mut wrong_action_args = allow_args.clone();
                    wrong_action_args.action = Action::S3Action(S3Action::PutObjectAction);
                    assert!(
                        !policy.is_allowed(&wrong_action_args).await,
                        "{name} must deny actions outside s3:GetObject and s3:ListBucket"
                    );
                });
                verified_seeds += 1;
            }
            "seed-not-action-deny.json" => {
                let policy =
                    Policy::parse_config(input).unwrap_or_else(|err| panic!("{name} must parse as valid IAM policy: {err}"));
                rt.block_on(async {
                    let groups = Some(vec!["ops".to_string()]);
                    let claims: HashMap<String, Value> = HashMap::from([("sub".to_string(), json!("alice"))]);
                    let conds = iam_conditions("10.42.0.9", "alice");

                    let get_own = Args {
                        account: "alice",
                        groups: &groups,
                        action: Action::S3Action(S3Action::GetObjectAction),
                        bucket: "prod-bkt",
                        conditions: &conds,
                        is_owner: false,
                        object: "alice/key.txt",
                        claims: &claims,
                        deny_only: false,
                    };
                    assert!(
                        policy.is_allowed(&get_own).await,
                        "{name} must allow s3:GetObject on prod-bkt/alice/key.txt (excluded from NotAction Deny)"
                    );

                    let mut put_own = get_own.clone();
                    put_own.action = Action::S3Action(S3Action::PutObjectAction);
                    assert!(
                        !policy.is_allowed(&put_own).await,
                        "{name} must deny non-excluded s3:PutObject via NotAction Deny"
                    );

                    let mut put_deny_only = put_own.clone();
                    put_deny_only.deny_only = true;
                    assert!(
                        !policy.is_allowed(&put_deny_only).await,
                        "{name} must trigger an explicit NotAction Deny for s3:PutObject"
                    );

                    let mut get_other_user = get_own.clone();
                    get_other_user.object = "bob/key.txt";
                    assert!(
                        !policy.is_allowed(&get_other_user).await,
                        "{name} must scope Allow to ${{aws:username}}/*"
                    );
                });
                verified_seeds += 1;
            }
            "seed-bucket-policy-principal.json" => {
                let bp: BucketPolicy =
                    serde_json::from_slice(input).unwrap_or_else(|err| panic!("{name} must parse as BucketPolicy: {err}"));
                bp.is_valid()
                    .unwrap_or_else(|err| panic!("{name} must pass BucketPolicy::is_valid: {err}"));
                rt.block_on(async {
                    let groups = Some(vec!["ops".to_string()]);
                    let in_subnet = iam_conditions("10.42.0.9", "alice");
                    let out_of_subnet = iam_conditions("192.0.2.5", "alice");

                    let public_outside = BucketPolicyArgs {
                        account: "alice",
                        groups: &groups,
                        action: Action::S3Action(S3Action::GetObjectAction),
                        bucket: "prod-bkt",
                        conditions: &out_of_subnet,
                        is_owner: false,
                        object: "public/key.txt",
                    };
                    assert!(
                        bp.is_allowed(&public_outside).await,
                        "{name} must allow public/* reads from outside 10.42.0.0/16"
                    );

                    let secret_inside = BucketPolicyArgs {
                        object: "secret/key.txt",
                        conditions: &in_subnet,
                        ..public_outside.clone()
                    };
                    assert!(
                        bp.is_allowed(&secret_inside).await,
                        "{name} must allow secret/* reads from inside 10.42.0.0/16"
                    );

                    let secret_outside = BucketPolicyArgs {
                        object: "secret/key.txt",
                        conditions: &out_of_subnet,
                        ..public_outside
                    };
                    assert!(
                        !bp.is_allowed(&secret_outside).await,
                        "{name} must deny secret/* reads from outside 10.42.0.0/16 via NotIpAddress Deny"
                    );
                });
                verified_seeds += 1;
            }
            "seed-malformed-invalid-version.json" => {
                assert!(Policy::parse_config(input).is_err(), "{name} must be rejected by Policy::parse_config");
                verified_seeds += 1;
            }
            "seed-cors-action-aliases.json" => {
                let policy =
                    Policy::parse_config(input).unwrap_or_else(|err| panic!("{name} must parse AWS/RustFS CORS aliases: {err}"));
                rt.block_on(async {
                    let groups = Some(vec!["ops".to_string()]);
                    let claims: HashMap<String, Value> = HashMap::from([("sub".to_string(), json!("alice"))]);
                    let conds = iam_conditions("10.42.0.9", "alice");

                    let get_cors = Args {
                        account: "alice",
                        groups: &groups,
                        action: Action::S3Action(S3Action::GetBucketCorsAction),
                        bucket: "prod-bkt",
                        conditions: &conds,
                        is_owner: false,
                        object: "",
                        claims: &claims,
                        deny_only: false,
                    };
                    assert!(
                        policy.is_allowed(&get_cors).await,
                        "{name} must allow GetBucketCorsAction granted via s3:GetBucketCORS"
                    );

                    let delete_cors = Args {
                        action: Action::S3Action(S3Action::DeleteBucketCorsAction),
                        ..get_cors.clone()
                    };
                    assert!(
                        policy.is_allowed(&delete_cors).await,
                        "{name} must allow DeleteBucketCorsAction granted via s3:DeleteBucketCORS"
                    );

                    let put_cors = Args {
                        action: Action::S3Action(S3Action::PutBucketCorsAction),
                        ..get_cors
                    };
                    assert!(
                        !policy.is_allowed(&put_cors).await,
                        "{name} must let s3:PutBucketCors Deny override s3:PutBucketCORS Allow"
                    );
                });
                verified_seeds += 1;
            }
            _ => {}
        }
        rustfs_fuzz::fuzz_iam_policy_eval(input);
    }
    assert_eq!(verified_seeds, 5, "expected all 5 committed IAM seeds to be verified");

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
    corpus.push(vec![0; 128]); // Structured local SSE-S3 wrapping case.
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

fn nested_unknown_subtree(levels: usize) -> String {
    let mut xml = String::with_capacity(levels * 7 + 1);
    for _ in 0..levels {
        xml.push_str("<x>");
    }
    xml.push('v');
    for _ in 0..levels {
        xml.push_str("</x>");
    }
    xml
}

fn with_doctype_xxe(root_tag: &str, valid_xml: &str) -> Vec<u8> {
    format!(r#"<?xml version="1.0"?><!DOCTYPE {root_tag} [<!ENTITY expand "payload">]>{valid_xml}"#).into_bytes()
}

fn with_invalid_utf8_comment(valid_xml: &str) -> Vec<u8> {
    let mut bytes = b"<!-- \xff\xfe -->".to_vec();
    bytes.extend_from_slice(valid_xml.as_bytes());
    bytes
}

fn assert_persistence_xml_guards<T>(
    label: &str,
    root_tag: &str,
    valid_xml: &str,
    parse: impl Fn(&[u8]) -> Result<T, PersistenceCodecError>,
) {
    assert!(
        parse(valid_xml.as_bytes()).is_ok(),
        "{label}: valid shallow control XML must decode cleanly"
    );

    let xxe = with_doctype_xxe(root_tag, valid_xml);
    let err = parse(&xxe)
        .err()
        .unwrap_or_else(|| panic!("{label}: DOCTYPE/XXE must be rejected"));
    assert!(
        matches!(err, PersistenceCodecError::Xml(_)) && err.to_string().contains("DOCTYPE"),
        "{label}: expected XML DOCTYPE refusal, got {err:?} ({err})"
    );

    let invalid_utf8 = with_invalid_utf8_comment(valid_xml);
    let err = parse(&invalid_utf8)
        .err()
        .unwrap_or_else(|| panic!("{label}: invalid UTF-8 must be rejected"));
    assert!(
        matches!(err, PersistenceCodecError::Xml(_)) && err.to_string().contains("not UTF-8"),
        "{label}: expected XML NotUtf8 refusal, got {err:?} ({err})"
    );

    let err = parse(b"")
        .err()
        .unwrap_or_else(|| panic!("{label}: empty body must be rejected"));
    assert!(
        matches!(err, PersistenceCodecError::Xml(_)) && err.to_string().contains("no root element"),
        "{label}: expected XML Empty refusal, got {err:?} ({err})"
    );
}

fn assert_cors_tagging_xml_guards<T>(
    label: &str,
    root_tag: &str,
    valid_xml: &str,
    parse: impl Fn(&[u8]) -> Result<T, CorsTaggingCodecError>,
) {
    assert!(
        parse(valid_xml.as_bytes()).is_ok(),
        "{label}: valid shallow control XML must decode cleanly"
    );

    let xxe = with_doctype_xxe(root_tag, valid_xml);
    let err = parse(&xxe)
        .err()
        .unwrap_or_else(|| panic!("{label}: DOCTYPE/XXE must be rejected"));
    assert!(
        matches!(err, CorsTaggingCodecError::Xml(_)) && err.to_string().contains("DOCTYPE"),
        "{label}: expected XML DOCTYPE refusal, got {err:?} ({err})"
    );

    let invalid_utf8 = with_invalid_utf8_comment(valid_xml);
    let err = parse(&invalid_utf8)
        .err()
        .unwrap_or_else(|| panic!("{label}: invalid UTF-8 must be rejected"));
    assert!(
        matches!(err, CorsTaggingCodecError::Xml(_)) && err.to_string().contains("not UTF-8"),
        "{label}: expected XML NotUtf8 refusal, got {err:?} ({err})"
    );

    let err = parse(b"")
        .err()
        .unwrap_or_else(|| panic!("{label}: empty body must be rejected"));
    assert!(
        matches!(err, CorsTaggingCodecError::Xml(_)) && err.to_string().contains("no root element"),
        "{label}: expected XML Empty refusal, got {err:?} ({err})"
    );
}

fn assert_gateway_codec_security_guards<T>(
    label: &str,
    root_tag: &str,
    inner_valid_body: &str,
    rustfs_empty_code: &ErrorCode,
    decode: impl Fn(&[u8], DocumentReading) -> Result<T, CodecError>,
) {
    let valid_xml = format!("<{root_tag}>{inner_valid_body}</{root_tag}>");
    let xxe = with_doctype_xxe(root_tag, &valid_xml);
    let invalid_utf8 = with_invalid_utf8_comment(&valid_xml);
    // Depth 1 (root) + 31 nested unknown `<x>` elements = 32 (exact `rustfs_gateway_xml::MAX_DEPTH` ceiling).
    let at_depth_limit = format!("<{root_tag}>{}{inner_valid_body}</{root_tag}>", nested_unknown_subtree(31));
    // Depth 1 (root) + 32 nested unknown `<x>` elements = 33 (one past `MAX_DEPTH`).
    let past_depth_limit = format!("<{root_tag}>{}{inner_valid_body}</{root_tag}>", nested_unknown_subtree(32));

    for reading in [DocumentReading::RustFs, DocumentReading::Tree] {
        assert!(
            decode(valid_xml.as_bytes(), reading).is_ok(),
            "{label} ({reading:?}): valid shallow control XML must decode cleanly"
        );

        let err = decode(&xxe, reading)
            .err()
            .unwrap_or_else(|| panic!("{label} ({reading:?}): DOCTYPE/XXE must be rejected"));
        assert_eq!(
            err.code(),
            &ErrorCode::MALFORMED_XML,
            "{label} ({reading:?}): DOCTYPE/XXE must fail with MalformedXML, got {err}"
        );

        let err = decode(&invalid_utf8, reading)
            .err()
            .unwrap_or_else(|| panic!("{label} ({reading:?}): invalid UTF-8 must be rejected"));
        assert_eq!(
            err.code(),
            &ErrorCode::MALFORMED_XML,
            "{label} ({reading:?}): invalid UTF-8 must fail with MalformedXML, got {err}"
        );

        let err = decode(b"", reading)
            .err()
            .unwrap_or_else(|| panic!("{label} ({reading:?}): empty body must be rejected"));
        let expected_empty_code = match reading {
            DocumentReading::RustFs => rustfs_empty_code,
            DocumentReading::Tree => &ErrorCode::MALFORMED_XML,
        };
        assert_eq!(
            err.code(),
            expected_empty_code,
            "{label} ({reading:?}): empty body must fail with {expected_empty_code}, got {err}"
        );

        assert!(
            decode(at_depth_limit.as_bytes(), reading).is_ok(),
            "{label} ({reading:?}): accepted shallow control at depth 32 must decode cleanly"
        );

        let err = decode(past_depth_limit.as_bytes(), reading)
            .err()
            .unwrap_or_else(|| panic!("{label} ({reading:?}): depth 33 (> MAX_DEPTH=32) must be rejected"));
        assert_eq!(
            err.code(),
            &ErrorCode::MALFORMED_XML,
            "{label} ({reading:?}): depth 33 must fail with MalformedXML, got {err}"
        );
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

    // Verify every production persisted-configuration XML decoder with an accepted per-decoder
    // control document and exact XML-layer security refusals (DOCTYPE/XXE, invalid UTF-8, empty).
    // Note: persisted-configuration codecs intentionally derive depth ceilings from `input.len()`
    // for stored-metadata rolling-upgrade compatibility; HTTP `MAX_DEPTH=32` is enforced by the
    // wire `OperationCodec` decoders verified immediately below.
    assert_persistence_xml_guards(
        "parse_lifecycle_legacy_dates",
        "LifecycleConfiguration",
        r#"<LifecycleConfiguration><Rule><ID>r1</ID><Status>Enabled</Status><Filter><Prefix>logs/</Prefix></Filter><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>"#,
        parse_lifecycle_legacy_dates,
    );
    assert_cors_tagging_xml_guards(
        "parse_cors",
        "CORSConfiguration",
        r#"<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>"#,
        parse_cors,
    );
    assert_cors_tagging_xml_guards(
        "parse_tagging",
        "Tagging",
        r#"<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>"#,
        parse_tagging,
    );
    assert_persistence_xml_guards(
        "parse_versioning",
        "VersioningConfiguration",
        r#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#,
        parse_versioning,
    );
    assert_persistence_xml_guards(
        "parse_bucket_encryption",
        "ServerSideEncryptionConfiguration",
        r#"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>"#,
        parse_bucket_encryption,
    );
    assert_persistence_xml_guards(
        "parse_public_access_block",
        "PublicAccessBlockConfiguration",
        r#"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls></PublicAccessBlockConfiguration>"#,
        parse_public_access_block,
    );
    assert_persistence_xml_guards(
        "parse_object_lock",
        "ObjectLockConfiguration",
        r#"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"#,
        parse_object_lock,
    );
    assert_persistence_xml_guards(
        "parse_replication",
        "ReplicationConfiguration",
        r#"<ReplicationConfiguration><Role>arn:aws:iam::123456789012:role/repl</Role><Rule><Status>Enabled</Status><Destination><Bucket>arn:aws:s3:::dest-bkt</Bucket></Destination></Rule></ReplicationConfiguration>"#,
        parse_replication,
    );

    // Verify both production HTTP wire `OperationCodec` decoders with accepted shallow controls
    // (including depth 32 == MAX_DEPTH) and security rejections (DOCTYPE/XXE, invalid UTF-8,
    // empty body, and depth 33 == MAX_DEPTH + 1) in both RustFs and Tree reading modes.
    assert_gateway_codec_security_guards(
        "decode_delete_objects_xml",
        "Delete",
        r#"<Quiet>true</Quiet><Object><Key>a.txt</Key></Object>"#,
        &ErrorCode::MISSING_REQUEST_BODY,
        rustfs_fuzz::decode_delete_objects_xml,
    );
    assert_gateway_codec_security_guards(
        "decode_complete_multipart_upload_xml",
        "CompleteMultipartUpload",
        r#"<Part><PartNumber>2</PartNumber><ETag>"e2"</ETag></Part><Part><PartNumber>1</PartNumber><ETag>"e1"</ETag></Part>"#,
        &ErrorCode::MALFORMED_XML,
        rustfs_fuzz::decode_complete_multipart_upload_xml,
    );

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

    // >1000 keys batch delete boundary: non-panic codec coverage only.
    // The S3 1000-object limit is enforced in the S3 request handler rather than at XML decode
    // time, so this documents current codec behavior rather than requiring the codec to allow >1000 keys.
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

#[cfg(feature = "s3-select")]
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

#[test]
fn smoke_ephyra_range_checksum_wildcard_regressions() {
    use rustfs_rio::{ChecksumType, read_checksums, read_part_checksums, try_read_checksums, try_read_part_checksums};
    use rustfs_storage_api::HTTPRangeSpec;
    use rustfs_utils::string::match_as_pattern_prefix;

    // BUG-1A / BUG-1B: 0-byte suffix, zero suffix, negative start, inverted range, i64::MIN overflow
    for (is_suffix_length, start, end, res_size) in [
        (true, -1, -1, 0),
        (true, 35, -1, 0),
        (true, 0, -1, 20),
        (true, i64::MIN, -1, 20),
        (false, i64::MIN, 158, 0),
        (false, i64::MIN + 1, -1, 1),
        (false, 84, 37, 85),
        (false, 1, 0, 151),
        (false, -183, 15, 0),
    ] {
        let spec = HTTPRangeSpec {
            is_suffix_length,
            start,
            end,
        };
        assert!(spec.get_length(res_size).is_err());
        assert!(spec.get_offset_length(res_size).is_err());
    }

    // BUG-2 / BUG-3: crafted varint parts_count must never panic or OOM
    let mut overflow_buf = vec![];
    // CRC32C (1) | MULTIPART (1<<16) | INCLUDES_MULTIPART (1<<18) = 0x50001 -> varint [0x81, 0x80, 0x14]
    overflow_buf.extend_from_slice(&[0x81, 0x80, 0x14, 0x11, 0x22, 0x33, 0x44]);
    // varint for u64::MAX (10 bytes)
    overflow_buf.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01]);
    assert!(read_checksums(&overflow_buf, 0).0.is_empty());
    assert!(read_part_checksums(&overflow_buf).is_empty());
    assert!(try_read_checksums(&overflow_buf, 1).is_err());
    assert!(try_read_part_checksums(&overflow_buf).is_err());

    // Synthetic malformed buffers into read_checksums / read_part_checksums must never panic
    for input in synthetic_corpus(0xC4EC_5000_0007, 128) {
        let _ = read_checksums(&input, 0);
        let _ = read_checksums(&input, 1);
        let _ = read_checksums(&input, i32::MIN);
        let _ = read_part_checksums(&input);
    }

    // BUG-4: single-char '?' wildcard must not skip subsequent byte
    assert!(!match_as_pattern_prefix("?a", "ab"));
    assert!(!match_as_pattern_prefix("a?c", "aXd"));
    assert!(match_as_pattern_prefix("a?*", "aXcd"));
    let _ = ChecksumType::CRC32C;
}

#[test]
fn smoke_fuzz_list_objects_v1_marker_issue_10053() {
    let mut corpus = synthetic_corpus(0x1005_3000_0001, 96);
    corpus.push(b"backup.hbk/Config/[rustfs_cache:v2,scan:1,payload:eyJ2ZXJzaW9uIjoxfQ]".to_vec());
    corpus.push(b"p/a[rustfs_cache:v2,scan:1,payload:literal][rustfs_cache:v2,return:]".to_vec());
    corpus.push(b"p/a[rustfs_cache:v1,return:]".to_vec());
    corpus.push(vec![0u8; 64]);
    corpus.push(vec![0xFFu8; 64]);
    for input in &corpus {
        rustfs_fuzz::fuzz_list_objects_v1_marker(input);
    }
}

#[test]
fn smoke_fuzz_delete_legacy_ambiguous_issue_9669() {
    let committed = committed_corpus("fuzz_delete_legacy_ambiguous");
    for (_, input) in &committed {
        rustfs_fuzz::fuzz_delete_legacy_ambiguous(input);
    }
    for input in synthetic_corpus(0x9669_DEAD_BEEF, 96) {
        rustfs_fuzz::fuzz_delete_legacy_ambiguous(&input);
    }
}

#[test]
fn smoke_fuzz_s3_express_targets() {
    let adversarial_seeds: &[&[u8]] = &[
        b"\x01/v20180820/accesspoint/ap%2Fname--use1-az1--xa-s3/policy",
        b"\x02/v20180820/tags/",
        b"\x03<CreateAccessPointRequest><Scope><Bucket>nested--use1-az1--x-s3</Bucket></Scope><Bucket>real--use1-az1--x-s3</Bucket></CreateAccessPointRequest>",
        b"\x04<CreateAccessPointRequest><Bucket>a--use1-az1--x-s3</Bucket><Bucket>b--use1-az1--x-s3</Bucket></CreateAccessPointRequest>",
        b"\x05<Tagging><TagSet><Tag><Key></Key><Value>v</Value></Tag></TagSet></Tagging>",
        b"\xff\xfe\x7f\x00/v20180820/accesspoint/object.txt?maxResults=1000",
    ];
    for (target, func) in [
        ("express_binding", rustfs_fuzz::fuzz_express_binding as fn(&[u8])),
        ("express_session", rustfs_fuzz::fuzz_express_session as fn(&[u8])),
        ("express_append_meta", rustfs_fuzz::fuzz_express_append_meta as fn(&[u8])),
        ("express_rename_journal", rustfs_fuzz::fuzz_express_rename_journal as fn(&[u8])),
        ("express_listing", rustfs_fuzz::fuzz_express_listing as fn(&[u8])),
    ] {
        replay_checked_in_corpus(target, func);
        for seed in adversarial_seeds {
            func(seed);
        }
        for input in synthetic_corpus(0xE12E_5500_0001, 512) {
            func(&input);
        }
    }
}

#[test]
fn smoke_fuzz_multipart_list_parts_quorum_issue_10678() {
    let committed = committed_corpus("fuzz_multipart_list_parts_quorum");
    for (_, input) in &committed {
        rustfs_fuzz::fuzz_multipart_list_parts_quorum(input);
    }
    for input in synthetic_corpus(0x1067_8EC2_EC04, 128) {
        rustfs_fuzz::fuzz_multipart_list_parts_quorum(&input);
    }
}

macro_rules! register_domain_fuzz_smoke {
    ($test_name:ident, $target_str:literal, $func:path, $seed:literal, $count:literal) => {
        #[test]
        fn $test_name() {
            let committed = committed_corpus($target_str);
            for (_, input) in &committed {
                $func(input);
            }
            for input in synthetic_corpus($seed, $count) {
                $func(&input);
            }
        }
    };
}

register_domain_fuzz_smoke!(
    smoke_fuzz_multiprotocol_wire,
    "fuzz_multiprotocol_wire",
    rustfs_fuzz::fuzz_multiprotocol_wire,
    0xA101_5F70_0001,
    32
);
register_domain_fuzz_smoke!(
    smoke_fuzz_s3tables_and_iceberg_rest,
    "fuzz_s3tables_and_iceberg_rest",
    rustfs_fuzz::fuzz_s3tables_and_iceberg_rest,
    0xA102_1CEB_0002,
    32
);
register_domain_fuzz_smoke!(
    smoke_fuzz_s3vectors_protocol,
    "fuzz_s3vectors_protocol",
    rustfs_fuzz::fuzz_s3vectors_protocol,
    0xA103_7EC7_0003,
    32
);
register_domain_fuzz_smoke!(
    smoke_fuzz_internode_protos,
    "fuzz_internode_protos",
    rustfs_fuzz::fuzz_internode_protos,
    0xA104_F1A7_0004,
    32
);
register_domain_fuzz_smoke!(
    smoke_fuzz_rio_v2_compress_and_dare,
    "fuzz_rio_v2_compress_and_dare",
    rustfs_fuzz::fuzz_rio_v2_compress_and_dare,
    0xA105_DA2E_0005,
    24
);
register_domain_fuzz_smoke!(
    smoke_fuzz_kv_and_object_cache,
    "fuzz_kv_and_object_cache",
    rustfs_fuzz::fuzz_kv_and_object_cache,
    0xA106_CACE_0006,
    16
);
register_domain_fuzz_smoke!(
    smoke_fuzz_trusted_proxies_forwarding,
    "fuzz_trusted_proxies_forwarding",
    rustfs_fuzz::fuzz_trusted_proxies_forwarding,
    0xA107_9208_0007,
    32
);
register_domain_fuzz_smoke!(
    smoke_fuzz_crypto_jwt_encdec_license,
    "fuzz_crypto_jwt_encdec_license",
    rustfs_fuzz::fuzz_crypto_jwt_encdec_license,
    0xA108_C297_0008,
    16
);
register_domain_fuzz_smoke!(
    smoke_fuzz_sse_and_tls_material,
    "fuzz_sse_and_tls_material",
    rustfs_fuzz::fuzz_sse_and_tls_material,
    0xA109_55E7_0009,
    32
);
register_domain_fuzz_smoke!(
    smoke_fuzz_iam_federation_and_keystone,
    "fuzz_iam_federation_and_keystone",
    rustfs_fuzz::fuzz_iam_federation_and_keystone,
    0xA10A_1A4F_000A,
    24
);
register_domain_fuzz_smoke!(
    smoke_fuzz_aws_chunked_and_checksums,
    "fuzz_aws_chunked_and_checksums",
    rustfs_fuzz::fuzz_aws_chunked_and_checksums,
    0xA10B_C4EC_000B,
    32
);
register_domain_fuzz_smoke!(
    smoke_fuzz_s3_headers_tagging_and_governance,
    "fuzz_s3_headers_tagging_and_governance",
    rustfs_fuzz::fuzz_s3_headers_tagging_and_governance,
    0xA10C_5360_000C,
    32
);
register_domain_fuzz_smoke!(
    smoke_fuzz_migration_and_site_replication,
    "fuzz_migration_and_site_replication",
    rustfs_fuzz::fuzz_migration_and_site_replication,
    0xA10D_0D45_000D,
    24
);
register_domain_fuzz_smoke!(
    smoke_fuzz_distributed_lock_and_config,
    "fuzz_distributed_lock_and_config",
    rustfs_fuzz::fuzz_distributed_lock_and_config,
    0xA10E_10C4_000E,
    24
);
register_domain_fuzz_smoke!(
    smoke_fuzz_diagnostics_cgroup_and_vendored,
    "fuzz_diagnostics_cgroup_and_vendored",
    rustfs_fuzz::fuzz_diagnostics_cgroup_and_vendored,
    0xA10F_D1A6_000F,
    20
);

#[test]
fn smoke_fuzz_usage_cache_pages_issue_10746() {
    let mut seeds = synthetic_corpus(0x1074_6BA0_CAFE, 128);
    let mut valid_prefix = b"\x83\xa7pagesV1".to_vec();
    valid_prefix.extend_from_slice(&[0x82, 0xa4, b'b', b'o', b'd', b'y', 0xa6, b'I', b'n', b'l', b'i', b'n', b'e']);
    seeds.push(valid_prefix);
    seeds.push(vec![0xAB; 32 * 4]);
    seeds.push(vec![0xCD; 32 * 129]);
    for input in &seeds {
        rustfs_fuzz::fuzz_usage_cache_pages(input);
    }
}

#[test]
fn smoke_fuzz_mrf_startup_replay_recovery_issue_10949() {
    let mut seeds = synthetic_corpus(0x1094_9B00_7F1A, 128);
    seeds.push(vec![0u8; 64]);
    seeds.push(vec![1u8; 64]);
    seeds.push(vec![2u8; 64]);
    seeds.push((0u8..=255u8).collect());
    for input in &seeds {
        rustfs_fuzz::fuzz_mrf_startup_replay_recovery(input);
    }
}

#[test]
fn smoke_fuzz_startup_latch_recovery_siblings() {
    let mut seeds = synthetic_corpus(0x1094_951B_11A6, 192);
    seeds.push(vec![0u8; 128]);
    seeds.push(vec![1u8; 128]);
    seeds.push(vec![0xFFu8; 128]);
    seeds.push((0u8..=255u8).collect());
    for input in &seeds {
        rustfs_fuzz::fuzz_startup_latch_recovery(input);
    }
}

#[test]
fn smoke_fuzz_post_policy_lifetime_issue_10856() {
    rustfs_fuzz::verify_post_policy_lifetime_boundaries();
    for input in synthetic_corpus(0x1085_6000_0001, 128) {
        rustfs_fuzz::fuzz_post_policy_lifetime(&input);
    }
    rustfs_fuzz::fuzz_post_policy_lifetime(&[]);
    rustfs_fuzz::fuzz_post_policy_lifetime(&[0u8; 16]);
    rustfs_fuzz::fuzz_post_policy_lifetime(&[0xFFu8; 16]);
}

#[test]
fn smoke_fuzz_pool_endpoint_scheme_identity() {
    for (_, input) in committed_corpus("fuzz_pool_endpoint_scheme_identity") {
        rustfs_fuzz::fuzz_pool_endpoint_scheme_identity(&input);
    }
    for input in synthetic_corpus(0x7155_C0DE_CAFE, 192) {
        rustfs_fuzz::fuzz_pool_endpoint_scheme_identity(&input);
    }
}
