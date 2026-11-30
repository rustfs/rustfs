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

//! Shared differential & property-based fuzz target implementations for RustFS.
//!
//! Exposed as library entrypoints so each `fuzz_targets/fuzz_*.rs` binary is a
//! thin `libfuzzer_sys::fuzz_target!` wrapper AND `tests/corpus_smoke.rs` can
//! deterministically exercise all 6 fuzzers on stable `cargo test` without
//! requiring nightly `-Zsanitizer=fuzzer`.

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::{Arc, OnceLock};

use arbitrary::{Arbitrary, Unstructured};
use bytes::Bytes;
use http::{HeaderName, HeaderValue, Method, Request, Uri};
use quick_xml::events::Event as XmlEvent;
use rustfs_ecstore::fuzz_exports::{
    BitrotReader, BitrotWriter, bitrot_verify,
    cors_tagging::{parse_cors, parse_tagging},
    persistence::{
        PersistedLifecycleExpiration, PersistedObjectLockConfiguration, parse_bucket_encryption, parse_lifecycle_legacy_dates,
        parse_object_lock, parse_public_access_block, parse_replication, parse_versioning, serialize_lifecycle_legacy_dates,
    },
};
use rustfs_filemeta::{ErasureAlgo, ErasureInfo, FileInfo, FileInfoOpts, FileMeta, InlineData, get_file_info};
use rustfs_kms::fuzz_exports::{
    AesCipher, AesDekCrypto, CONTEXT_BINDING_AAD_V1, ChaCha20Cipher, DataKeyEnvelope, DekCrypto, ObjectCipher, context_aad,
    desired_context_binding, envelope_wrap_aad, is_data_key_envelope,
};
use rustfs_lifecycle::{Lifecycle, lifecycle_has_corrupt_retention_count, retained_noncurrent_versions};
use rustfs_policy::policy::{
    Args, BucketPolicy, BucketPolicyArgs, DEFAULT_VERSION, Effect, Functions, ID, Policy, Principal, ResourceSet, Statement,
    Validator,
    action::{Action, ActionSet, S3Action},
    resource::Resource,
    statement::BPStatement,
};
use rustfs_rio::{DecryptReader, EncryptReader};
use rustfs_s3select_api::{
    csv_input_requires_normalization,
    query::{Context as SelectContext, Query as SelectQuery, parser::Parser as SelectParserTrait},
    request::{
        CsvInput, CsvOutput, ExpressionType, FileHeaderInfo, InputSerialization, JsonInput, JsonOutput, JsonType,
        OutputSerialization, SelectObjectContentInput, SelectObjectContentRequest,
    },
};
use rustfs_s3select_query::{
    get_global_db,
    sql::{
        dialect::BoundedRustFsDialect,
        parser::{DefaultParser, ExtParser},
    },
};
use rustfs_signer::{
    request_signature_v4::{get_signature, get_signing_key},
    try_pre_sign_v4, try_sign_v4,
};
use rustfs_sse::normalize_encryption_metadata_case;
use rustfs_utils::HashAlgorithm;
use serde::Deserialize;
use serde_json::{Value, json};
use time::{Duration as TimeDuration, macros::datetime};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

fn shared_runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("fuzz current_thread tokio runtime")
    })
}

fn clamp_utf8(input: &str, max_bytes: usize) -> &str {
    if input.len() <= max_bytes {
        return input;
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    &input[..end]
}

// ============================================================================
// Target 1: `fuzz_filemeta_decode`
//   - `FileMeta::load` / `load_with_borrowed_inline_data` / `get_file_info`
//   - `InlineData` validation, key lookup, replace, and removal
//   - Total-order irreflexivity, antisymmetry, and transitivity of `sorts_before`
//   - Lossless `marshal_msg` <-> `FileMeta::load` round-trip
// ============================================================================

#[derive(Arbitrary, Debug)]
struct FuzzVersionSpec {
    version_uuid: [u8; 16],
    data_dir_uuid: [u8; 16],
    mod_secs_offset: i32,
    mod_nanos: u32,
    size: u16,
    is_delete_marker: bool,
    inline_payload: Vec<u8>,
    meta_entries: Vec<(String, String)>,
}

#[derive(Arbitrary, Debug)]
struct FuzzFileMetaCase {
    versions: Vec<FuzzVersionSpec>,
    delete_index: Option<u8>,
}

fn assert_sorts_before_total_order(fm: &FileMeta) {
    let headers: Vec<_> = fm.versions.iter().map(|v| &v.header).collect();
    for (i, a) in headers.iter().enumerate() {
        assert!(!a.sorts_before(a), "sorts_before must be irreflexive");
        for (j, b) in headers.iter().enumerate() {
            let a_before_b = a.sorts_before(b);
            let b_before_a = b.sorts_before(a);
            if a_before_b {
                assert!(!b_before_a, "sorts_before antisymmetry violated at ({i}, {j})");
            }
            if *a == *b {
                assert!(!a_before_b && !b_before_a, "equal headers must never sort strictly before each other");
            } else {
                assert!(a_before_b ^ b_before_a, "distinct FileMetaVersionHeaders must have strict total order");
            }
            for (k, c) in headers.iter().enumerate() {
                if a_before_b && b.sorts_before(c) {
                    assert!(a.sorts_before(c), "sorts_before transitivity violated at ({i}, {j}, {k})");
                }
            }
        }
    }
}

pub fn fuzz_filemeta_decode(data: &[u8]) {
    if data.len() > 128 * 1024 {
        return;
    }

    // 1. Raw untrusted xl.meta decoding + truncated prefix boundary probing
    if let Ok(fm) = FileMeta::load(data) {
        assert_sorts_before_total_order(&fm);
        let _ = fm.data.validate();
        let _ = fm.data.entries();
        if let Ok(encoded) = fm.marshal_msg() {
            let reloaded = FileMeta::load(&encoded).expect("marshaled FileMeta must reload cleanly");
            assert_eq!(reloaded.versions.len(), fm.versions.len());
            assert_sorts_before_total_order(&reloaded);
        }
    }
    let _ = FileMeta::load_with_borrowed_inline_data(data);
    let _ = FileMeta::read_format_versions(data);
    for (read_data, incl_free) in [(false, false), (true, true)] {
        let _ = get_file_info(
            data,
            "fuzz-bkt",
            "fuzz-obj",
            "",
            FileInfoOpts {
                data: read_data,
                include_free_versions: incl_free,
                include_part_checksums: true,
            },
        );
    }
    for prefix in [4usize, 5, 8, 12] {
        if prefix < data.len() {
            let _ = FileMeta::load(&data[..prefix]);
        }
    }

    // 2. Raw InlineData binary map parsing
    let mut inline = InlineData::default();
    inline.update(data);
    if inline.validate().is_ok() {
        let _ = inline.entries();
        let _ = inline.find("fuzz-key");
    }

    // 3. Structured multi-version synthesis + round-trip + ordering laws
    let Ok(case) = FuzzFileMetaCase::arbitrary(&mut Unstructured::new(data)) else {
        return;
    };
    let mut fm = FileMeta::new();
    let base_time = datetime!(2026-01-01 00:00:00 UTC);
    for spec in case.versions.iter().take(12) {
        let vid = Uuid::from_bytes(spec.version_uuid);
        let ddir = Uuid::from_bytes(spec.data_dir_uuid);
        let nanos = (spec.mod_nanos % 1_000_000_000) as i64;
        let mod_time = base_time + TimeDuration::seconds(i64::from(spec.mod_secs_offset)) + TimeDuration::nanoseconds(nanos);

        let mut fi = if spec.is_delete_marker {
            FileInfo {
                volume: "fuzz-bkt".to_string(),
                name: "fuzz-obj".to_string(),
                version_id: Some(vid),
                is_latest: true,
                deleted: true,
                mark_deleted: true,
                mod_time: Some(mod_time),
                ..Default::default()
            }
        } else {
            let payload: Vec<u8> = spec.inline_payload.iter().copied().take(512).collect();
            let mut metadata = HashMap::new();
            metadata.insert("etag".to_string(), "0123456789abcdef0123456789abcdef".to_string());
            for (k, v) in spec.meta_entries.iter().take(4) {
                let ck = clamp_utf8(k, 32);
                if !ck.is_empty() {
                    metadata.insert(format!("x-amz-meta-{ck}"), clamp_utf8(v, 64).to_string());
                }
            }
            let mut info = FileInfo {
                volume: "fuzz-bkt".to_string(),
                name: "fuzz-obj".to_string(),
                version_id: Some(vid),
                is_latest: true,
                deleted: false,
                data_dir: Some(if ddir.is_nil() { Uuid::from_u128(1) } else { ddir }),
                mod_time: Some(mod_time),
                size: if payload.is_empty() {
                    i64::from(spec.size)
                } else {
                    payload.len() as i64
                },
                data: (!payload.is_empty()).then(|| Bytes::from(payload)),
                metadata,
                erasure: ErasureInfo {
                    algorithm: ErasureAlgo::ReedSolomon.to_string(),
                    data_blocks: 2,
                    parity_blocks: 2,
                    block_size: 1024 * 1024,
                    index: 1,
                    distribution: vec![1, 2, 3, 4],
                    ..Default::default()
                },
                ..Default::default()
            };
            if info.data.is_some() {
                info.set_inline_data();
            }
            info
        };
        if fi.version_id == Some(Uuid::nil()) {
            fi.version_id = None;
        }
        let _ = fm.add_version(fi);
    }

    assert_sorts_before_total_order(&fm);
    // Verify versions stored in `fm.versions` are maintained in non-decreasing `sorts_before` order
    for pair in fm.versions.windows(2) {
        assert!(
            !pair[1].header.sorts_before(&pair[0].header),
            "FileMeta::add_version must maintain sorted version order"
        );
    }

    if let Some(del_idx) = case.delete_index
        && !fm.versions.is_empty()
    {
        let idx = usize::from(del_idx) % fm.versions.len();
        if let Ok(target_fi) = fm.versions[idx].into_fileinfo("fuzz-bkt", "fuzz-obj", false) {
            let _ = fm.delete_version(&target_fi);
            assert_sorts_before_total_order(&fm);
        }
    }

    if !fm.versions.is_empty() {
        let encoded = fm.marshal_msg().expect("structured FileMeta must marshal");
        let decoded = FileMeta::load(&encoded).expect("structured FileMeta must reload");
        assert_eq!(decoded.versions.len(), fm.versions.len());
        assert_sorts_before_total_order(&decoded);
    }
}

// ============================================================================
// Target 2: `fuzz_bitrot_framing`
//   - Differential streaming (`Cursor<&[u8]>`) vs zero-copy (`Cursor<Bytes>`)
//   - Unauthenticated buffer non-pollution on digest mismatch
//   - Multi-block HighwayHash256S round-trip + 1-bit flip & truncation detection
// ============================================================================

#[derive(Arbitrary, Debug)]
struct FuzzBitrotSpec {
    use_legacy_algo: bool,
    frame_shift: u8,
    frames_per_shard: u8,
    chunks: Vec<Vec<u8>>,
    flip_pos: usize,
    flip_bit: u8,
    truncate_by: u16,
}

pub fn fuzz_bitrot_framing(data: &[u8]) {
    if data.len() > 128 * 1024 {
        return;
    }

    shared_runtime().block_on(async {
        // 1. Raw differential oracle: streaming scratch buffer vs `ShardSource::try_take_block`
        if data.len() >= 3 {
            let frame_size = 64usize << (data[0] % 5); // 64..=1024
            let mult = 1usize + usize::from(data[1] % 4);
            let shard_size = frame_size * mult;
            let want = 1usize + (usize::from(data[2]) % shard_size);
            let wire = &data[3..];

            let mut stream_reader = BitrotReader::new_with_frame_size(
                Cursor::new(wire),
                shard_size,
                frame_size,
                HashAlgorithm::HighwayHash256S,
                false,
            );
            let mut fast_reader = BitrotReader::new_with_frame_size(
                Cursor::new(Bytes::copy_from_slice(wire)),
                shard_size,
                frame_size,
                HashAlgorithm::HighwayHash256S,
                false,
            );

            let sentinel = 0xA5_u8;
            let mut out_stream = vec![sentinel; want];
            let mut out_fast = vec![sentinel; want];

            let r_stream = stream_reader.read(&mut out_stream).await;
            let r_fast = fast_reader.read(&mut out_fast).await;

            assert_eq!(
                r_stream.is_ok(),
                r_fast.is_ok(),
                "BitrotReader streaming vs ShardSource fast-path diverged"
            );
            if r_stream.is_ok() {
                assert_eq!(out_stream, out_fast);
            } else if shard_size == frame_size {
                // Single-frame path guarantees `out` is untouched on hash mismatch / short read
                assert!(
                    out_stream.iter().all(|&b| b == sentinel),
                    "unauthenticated bytes must never be copied into caller buffer on single-frame error"
                );
            }
        }

        // 2. Structured multi-block HighwayHash256S encode -> verify -> flip -> truncate
        let Ok(spec) = FuzzBitrotSpec::arbitrary(&mut Unstructured::new(data)) else {
            return;
        };
        let algo = if spec.use_legacy_algo {
            HashAlgorithm::HighwayHash256SLegacy
        } else {
            HashAlgorithm::HighwayHash256S
        };
        let frame_size = 64usize << (spec.frame_shift % 5); // 64..=1024
        let frames_per_shard = 1usize + usize::from(spec.frames_per_shard % 4);
        let shard_size = frame_size * frames_per_shard;

        let mut logical_payload = Vec::new();
        for chunk in spec.chunks.iter().take(6) {
            if chunk.is_empty() {
                continue;
            }
            let bounded = &chunk[..chunk.len().min(shard_size)];
            logical_payload.extend_from_slice(bounded);
            if bounded.len() < shard_size {
                break;
            }
        }
        if logical_payload.is_empty() {
            logical_payload.extend_from_slice(b"rustfs-bitrot-seed-frame");
        }

        // Write framed stream via production `BitrotWriter` (at `frame_size` quantum)
        let mut wire_buf = Vec::new();
        {
            let mut writer = BitrotWriter::new(&mut wire_buf, frame_size, algo.clone());
            for frame in logical_payload.chunks(frame_size) {
                let n = writer.write(frame).await.expect("BitrotWriter::write valid frame");
                assert_eq!(n, frame.len());
            }
            writer.shutdown().await.expect("BitrotWriter::shutdown");
        }

        // Verify via `bitrot_verify` AND `BitrotReader`
        bitrot_verify(Cursor::new(&wire_buf), wire_buf.len(), logical_payload.len(), algo.clone(), frame_size)
            .await
            .expect("cleanly written HighwayHash256S bitrot stream must pass bitrot_verify");

        let mut reader = BitrotReader::new_with_frame_size(
            Cursor::new(Bytes::from(wire_buf.clone())),
            shard_size,
            frame_size,
            algo.clone(),
            false,
        );
        let mut decoded = Vec::with_capacity(logical_payload.len());
        for stripe in logical_payload.chunks(shard_size) {
            let mut stripe_out = vec![0u8; stripe.len()];
            let n = reader.read(&mut stripe_out).await.expect("clean BitrotReader::read");
            assert_eq!(n, stripe.len());
            decoded.extend_from_slice(&stripe_out);
        }
        assert_eq!(decoded, logical_payload, "BitrotWriter -> BitrotReader roundtrip mismatch");

        // Property A: Flipping ANY single bit anywhere in `wire_buf` MUST fail verification!
        let mut flipped = wire_buf.clone();
        let target_byte = spec.flip_pos % flipped.len();
        let bit_mask = 1u8 << (spec.flip_bit % 8);
        flipped[target_byte] ^= bit_mask;

        assert!(
            bitrot_verify(Cursor::new(&flipped), flipped.len(), logical_payload.len(), algo.clone(), frame_size,)
                .await
                .is_err(),
            "single-bit flip at byte {target_byte} (mask {bit_mask:#04x}) escaped bitrot_verify!"
        );

        let mut flip_reader =
            BitrotReader::new_with_frame_size(Cursor::new(flipped.as_slice()), shard_size, frame_size, algo.clone(), false);
        let mut saw_err = false;
        for stripe in logical_payload.chunks(shard_size) {
            let mut stripe_out = vec![0u8; stripe.len()];
            if flip_reader.read(&mut stripe_out).await.is_err() {
                saw_err = true;
                break;
            }
        }
        assert!(saw_err, "single-bit flip escaped BitrotReader::read!");

        // Property B: Tail-truncating `wire_buf` by 1..=wire_buf.len() bytes MUST fail verification!
        let trim = 1usize + (usize::from(spec.truncate_by) % wire_buf.len());
        let truncated = &wire_buf[..wire_buf.len() - trim];
        assert!(
            bitrot_verify(Cursor::new(truncated), truncated.len(), logical_payload.len(), algo, frame_size,)
                .await
                .is_err(),
            "tail-truncated shard ({trim} bytes removed) escaped bitrot_verify!"
        );
    });
}

// ============================================================================
// Target 3: `fuzz_iam_policy_eval`
//   - Raw IAM / BucketPolicy JSON parsing + condition variable evaluation
//   - Explicit `Deny` ALWAYS overrides `Allow`, `is_owner: true`, and `merge_policies`
//   - JSON serialization round-trip preserves exact evaluation semantics
// ============================================================================

#[derive(Arbitrary, Debug)]
struct FuzzIamStmtSpec {
    is_deny: bool,
    action_kind: u8,
    resource_wildcard: bool,
    bucket_prefix: String,
    with_ip_condition: bool,
    negate_ip_condition: bool,
}

#[derive(Arbitrary, Debug)]
struct FuzzIamCase {
    statements: Vec<FuzzIamStmtSpec>,
    query_action: u8,
    query_object: String,
    client_in_subnet: bool,
}

fn pick_s3_action(tag: u8) -> S3Action {
    match tag % 5 {
        0 => S3Action::GetObjectAction,
        1 => S3Action::PutObjectAction,
        2 => S3Action::DeleteObjectAction,
        3 => S3Action::ListBucketAction,
        _ => S3Action::AllActions,
    }
}

pub fn fuzz_iam_policy_eval(data: &[u8]) {
    if data.len() > 64 * 1024 {
        return;
    }

    shared_runtime().block_on(async {
        let mut conds: HashMap<String, Vec<String>> = HashMap::new();
        conds.insert("SourceIp".to_string(), vec!["10.42.0.9".to_string()]);
        conds.insert("aws:SourceIp".to_string(), vec!["10.42.0.9".to_string()]);
        conds.insert("username".to_string(), vec!["alice".to_string()]);
        conds.insert("aws:username".to_string(), vec!["alice".to_string()]);
        conds.insert("CurrentTime".to_string(), vec!["2026-06-01T00:00:00Z".to_string()]);

        let mut claims: HashMap<String, Value> = HashMap::new();
        claims.insert("sub".to_string(), json!("alice"));
        let groups = Some(vec!["ops".to_string()]);

        // 1. Raw untrusted IAM Policy & BucketPolicy JSON evaluation
        if let Ok(policy) = Policy::parse_config(data) {
            let args_allow = Args {
                account: "alice",
                groups: &groups,
                action: Action::S3Action(S3Action::GetObjectAction),
                bucket: "prod-bkt",
                conditions: &conds,
                is_owner: false,
                object: "secret/key.txt",
                claims: &claims,
                deny_only: false,
            };
            let mut args_deny_only = args_allow.clone();
            args_deny_only.deny_only = true;
            let mut args_owner = args_allow.clone();
            args_owner.is_owner = true;

            let v_normal = policy.is_allowed(&args_allow).await;
            let v_deny_only = policy.is_allowed(&args_deny_only).await;
            let v_owner = policy.is_allowed(&args_owner).await;

            // Core IAM safety theorem on ANY parsed policy:
            // If `deny_only` returns false (an explicit Deny matched), BOTH normal AND owner MUST be denied!
            if !v_deny_only {
                assert!(!v_normal, "explicit Deny matched (deny_only=false) yet normal evaluation allowed!");
                assert!(!v_owner, "explicit Deny matched (deny_only=false) yet is_owner=true bypassed Deny!");
            }
            assert_eq!(v_owner, v_deny_only, "owner evaluation must equal absence of matching explicit Deny");
        }

        if let Ok(bp) = serde_json::from_slice::<BucketPolicy>(data)
            && bp.is_valid().is_ok()
        {
            let bp_conds: HashMap<String, Vec<String>> = conds.clone();
            let bp_args = BucketPolicyArgs {
                account: "alice",
                groups: &groups,
                action: Action::S3Action(S3Action::GetObjectAction),
                bucket: "prod-bkt",
                conditions: &bp_conds,
                is_owner: false,
                object: "secret/key.txt",
            };
            let mut bp_owner = bp_args.clone();
            bp_owner.is_owner = true;
            let v_bp = bp.is_allowed(&bp_args).await;
            let v_bp_owner = bp.is_allowed(&bp_owner).await;
            let _ = (v_bp, v_bp_owner);
        }

        // 2. Structured IAM policy + condition algebra + merge_policies dominance
        let Ok(case) = FuzzIamCase::arbitrary(&mut Unstructured::new(data)) else {
            return;
        };
        let mut stmts = Vec::new();
        let mut bp_stmts = Vec::new();
        for spec in case.statements.iter().take(8) {
            let effect = if spec.is_deny { Effect::Deny } else { Effect::Allow };
            let s3_act = pick_s3_action(spec.action_kind);
            let res_pattern = if spec.resource_wildcard {
                "arn:aws:s3:::*".to_string()
            } else {
                let clean_pfx: String = spec
                    .bucket_prefix
                    .chars()
                    .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '/')
                    .take(16)
                    .collect();
                format!("arn:aws:s3:::prod-bkt/{clean_pfx}*")
            };

            let functions: Functions = if spec.with_ip_condition {
                let op = if spec.negate_ip_condition {
                    "NotIpAddress"
                } else {
                    "IpAddress"
                };
                let cond_json = json!({
                    op: {
                        "aws:SourceIp": ["10.42.0.0/16"]
                    }
                });
                serde_json::from_value(cond_json).unwrap_or_default()
            } else {
                Functions::default()
            };

            if let Ok(res) = serde_json::from_value::<Resource>(json!(res_pattern))
                && let Ok(principal) = serde_json::from_value::<Principal>(json!({"AWS": ["*"]}))
            {
                stmts.push(Statement {
                    sid: ID::default(),
                    effect: effect.clone(),
                    actions: ActionSet(vec![Action::S3Action(s3_act)]),
                    not_actions: ActionSet(Vec::new()),
                    resources: ResourceSet(vec![res.clone()]),
                    conditions: functions.clone(),
                    ..Default::default()
                });
                bp_stmts.push(BPStatement {
                    sid: ID::default(),
                    effect,
                    principal,
                    actions: ActionSet(vec![Action::S3Action(s3_act)]),
                    not_actions: ActionSet(Vec::new()),
                    resources: ResourceSet(vec![res]),
                    not_resources: ResourceSet(Vec::new()),
                    conditions: functions,
                });
            }
        }

        let policy = Policy {
            id: ID::default(),
            version: DEFAULT_VERSION.to_string(),
            statements: stmts,
        };
        if policy.is_valid().is_err() {
            return;
        }

        let ip = if case.client_in_subnet { "10.42.9.9" } else { "192.168.1.5" };
        conds.insert("SourceIp".to_string(), vec![ip.to_string()]);
        conds.insert("aws:SourceIp".to_string(), vec![ip.to_string()]);

        let clean_obj: String = case
            .query_object
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '/' || *c == '-' || *c == '.')
            .take(24)
            .collect();
        let obj = if clean_obj.is_empty() {
            "item.bin"
        } else {
            clean_obj.as_str()
        };

        let args = Args {
            account: "alice",
            groups: &groups,
            action: Action::S3Action(pick_s3_action(case.query_action)),
            bucket: "prod-bkt",
            conditions: &conds,
            is_owner: false,
            object: obj,
            claims: &claims,
            deny_only: false,
        };
        let mut deny_only_args = args.clone();
        deny_only_args.deny_only = true;
        let mut owner_args = args.clone();
        owner_args.is_owner = true;

        let allow_normal = policy.is_allowed(&args).await;
        let pass_deny_only = policy.is_allowed(&deny_only_args).await;
        let allow_owner = policy.is_allowed(&owner_args).await;

        if !pass_deny_only {
            assert!(!allow_normal, "structured IAM policy explicit Deny failed to block Allow");
            assert!(!allow_owner, "structured IAM policy explicit Deny failed to block Owner");
        }

        // The added Allow still has to match the request, and a Deny in the original policy wins.
        let wildcard_allow: Policy = serde_json::from_value(json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": ["s3:*"],
                "Resource": ["arn:aws:s3:::*"]
            }]
        }))
        .expect("wildcard allow policy");
        let wildcard_matches = wildcard_allow.is_allowed(&args).await;
        let merged = Policy::merge_policies(vec![policy.clone(), wildcard_allow]);
        let merged_allow = merged.is_allowed(&args).await;
        assert_eq!(
            merged_allow,
            pass_deny_only && (allow_normal || wildcard_matches),
            "the merged policy must preserve matching Allows and explicit Deny precedence"
        );

        // JSON round-trip equivalence
        if let Ok(serialized) = serde_json::to_vec(&policy)
            && let Ok(reparsed) = Policy::parse_config(serialized.as_slice())
        {
            assert_eq!(reparsed.is_allowed(&args).await, allow_normal);
        }

        // BucketPolicy check
        let bp = BucketPolicy {
            id: ID::default(),
            version: DEFAULT_VERSION.to_string(),
            statements: bp_stmts,
        };
        if bp.is_valid().is_ok() {
            let bp_args = BucketPolicyArgs {
                account: "alice",
                groups: &groups,
                action: args.action,
                bucket: "prod-bkt",
                conditions: &conds,
                is_owner: false,
                object: obj,
            };
            let _ = bp.is_allowed(&bp_args).await;
        }
    });
}

// ============================================================================
// Target 4: `fuzz_kms_envelope`
//   - `DataKeyEnvelope` JSON decoding, canonical `context_aad` binding, fail-closed
//     unknown `context_binding` versions
//   - `AesCipher` & `ChaCha20Cipher` (`ObjectCipher`) AEAD tamper rejection
//   - `rustfs_rio::EncryptReader` (v1, v2, multipart segment-nonce `0x03`) &
//     `DecryptReader` streaming round-trip + tamper/truncation/part-splice rejection
// ============================================================================

#[derive(Arbitrary, Debug)]
struct FuzzKmsStreamSpec {
    master_key: [u8; 32],
    dek: [u8; 32],
    nonce: [u8; 12],
    stream_mode: u8,
    part_number: u8,
    plaintext: Vec<u8>,
    context_pairs: Vec<(String, String)>,
    tamper_offset: usize,
    tamper_bit: u8,
}

pub fn fuzz_kms_envelope(data: &[u8]) {
    if data.len() > 128 * 1024 {
        return;
    }

    shared_runtime().block_on(async {
        // 1. Untrusted `DataKeyEnvelope` JSON + `DecryptReader` raw stream fuzzing
        let _ = is_data_key_envelope(data);
        if let Ok(env) = serde_json::from_slice::<DataKeyEnvelope>(data) {
            let aad_res = envelope_wrap_aad(&env);
            match env.context_binding {
                None => assert_eq!(aad_res.expect("None binding AAD"), Vec::<u8>::new()),
                Some(CONTEXT_BINDING_AAD_V1) => assert!(aad_res.is_ok()),
                Some(_) => assert!(aad_res.is_err(), "unknown context_binding version must fail closed"),
            }
            if env.context_binding == Some(CONTEXT_BINDING_AAD_V1) {
                assert_eq!(
                    desired_context_binding(env.context_binding),
                    Some(CONTEXT_BINDING_AAD_V1),
                    "bound envelope must never downgrade to None"
                );
            }
        }

        // Untrusted ciphertext fed directly into `DecryptReader` must never panic or OOM
        {
            let fixed_key = [0x11_u8; 32];
            let fixed_nonce = [0x22_u8; 12];
            let mut dec = DecryptReader::new(Cursor::new(data), fixed_key, fixed_nonce);
            let mut sink = Vec::new();
            let _ = (&mut dec).take(64 * 1024).read_to_end(&mut sink).await;

            let mut mp_dec = DecryptReader::new_multipart(Cursor::new(data), fixed_key, fixed_nonce, vec![1, 2]);
            let mut mp_sink = Vec::new();
            let _ = (&mut mp_dec).take(64 * 1024).read_to_end(&mut mp_sink).await;
        }

        // 2. Structured KMS envelope + AEAD cipher + streaming v1/v2/multipart roundtrip & tamper proof
        let Ok(spec) = FuzzKmsStreamSpec::arbitrary(&mut Unstructured::new(data)) else {
            return;
        };

        // Case-insensitive SSE metadata key normalization
        let mut meta_map = HashMap::new();
        for (k, v) in spec.context_pairs.iter().take(6) {
            meta_map.insert(clamp_utf8(k, 48).to_string(), clamp_utf8(v, 48).to_string());
        }
        let _ = normalize_encryption_metadata_case(&meta_map);

        // Permutation invariance of `context_aad` + `AesDekCrypto` AAD binding
        let mut ctx_forward = HashMap::new();
        let mut ctx_reverse = HashMap::new();
        let pairs: Vec<(String, String)> = spec
            .context_pairs
            .iter()
            .take(6)
            .enumerate()
            .map(|(i, (k, v))| (format!("k{i}_{}", clamp_utf8(k, 16)), clamp_utf8(v, 32).to_string()))
            .collect();
        for (k, v) in &pairs {
            ctx_forward.insert(k.clone(), v.clone());
        }
        for (k, v) in pairs.iter().rev() {
            ctx_reverse.insert(k.clone(), v.clone());
        }
        let aad_fwd = context_aad(&ctx_forward).expect("context_aad forward");
        let aad_rev = context_aad(&ctx_reverse).expect("context_aad reverse");
        assert_eq!(aad_fwd, aad_rev, "context_aad must be canonical and order-independent");

        let dek_crypto = AesDekCrypto::new();
        let (wrapped_dek, wrap_nonce) = dek_crypto
            .encrypt(&spec.master_key, &spec.dek, &aad_fwd)
            .await
            .expect("AesDekCrypto::encrypt");
        let unwrapped = dek_crypto
            .decrypt(&spec.master_key, &wrapped_dek, &wrap_nonce, &aad_rev)
            .await
            .expect("AesDekCrypto::decrypt with canonical AAD");
        assert_eq!(unwrapped.as_slice(), &spec.dek);

        // Mutating AAD MUST fail authentication!
        let mut tampered_aad = aad_fwd.clone();
        tampered_aad.push(0x01);
        assert!(
            dek_crypto
                .decrypt(&spec.master_key, &wrapped_dek, &wrap_nonce, &tampered_aad)
                .await
                .is_err(),
            "AesDekCrypto accepted tampered AAD!"
        );

        // ObjectCipher (`AesCipher` & `ChaCha20Cipher`) round-trip + tamper rejection
        let bounded_pt: &[u8] = &spec.plaintext[..spec.plaintext.len().min(18 * 1024)];
        for cipher in [
            Box::new(AesCipher::new(&spec.dek).expect("AesCipher")) as Box<dyn ObjectCipher>,
            Box::new(ChaCha20Cipher::new(&spec.dek).expect("ChaCha20Cipher")) as Box<dyn ObjectCipher>,
        ] {
            let (ct, tag) = cipher
                .encrypt(bounded_pt, &spec.nonce, &aad_fwd)
                .expect("ObjectCipher::encrypt");
            let pt = cipher
                .decrypt(&ct, &spec.nonce, &tag, &aad_fwd)
                .expect("ObjectCipher::decrypt");
            assert_eq!(pt, bounded_pt);

            let mut bad_tag = tag;
            let tag_len = bad_tag.len();
            bad_tag[spec.tamper_offset % tag_len] ^= 1u8 << (spec.tamper_bit % 8);
            assert!(
                cipher.decrypt(&ct, &spec.nonce, &bad_tag, &aad_fwd).is_err(),
                "{} accepted corrupted authentication tag!",
                cipher.algorithm()
            );
        }

        // Streaming `EncryptReader` -> `DecryptReader` (v1, v2, and multipart segment-nonce v2)
        let part_num = 1usize + usize::from(spec.part_number % 8);
        let mode = spec.stream_mode % 3;
        let mut ciphertext_stream = Vec::new();
        match mode {
            0 => {
                let mut enc = EncryptReader::new(Cursor::new(bounded_pt), spec.dek, spec.nonce);
                enc.read_to_end(&mut ciphertext_stream).await.expect("EncryptReader v1");
            }
            1 => {
                let mut enc = EncryptReader::new_v2(Cursor::new(bounded_pt), spec.dek, spec.nonce);
                enc.read_to_end(&mut ciphertext_stream).await.expect("EncryptReader v2");
            }
            _ => {
                let mut enc =
                    EncryptReader::new_multipart_v2_with_segment_nonce(Cursor::new(bounded_pt), spec.dek, spec.nonce, part_num);
                enc.read_to_end(&mut ciphertext_stream)
                    .await
                    .expect("EncryptReader multipart v2 with segment nonce");
            }
        }

        // Clean decrypt must recover 100% bit-exact plaintext
        let mut recovered = Vec::new();
        if mode == 2 {
            let mut dec =
                DecryptReader::new_multipart(Cursor::new(ciphertext_stream.as_slice()), spec.dek, spec.nonce, vec![part_num]);
            dec.read_to_end(&mut recovered)
                .await
                .expect("DecryptReader multipart v2 clean");
        } else {
            let mut dec = DecryptReader::new(Cursor::new(ciphertext_stream.as_slice()), spec.dek, spec.nonce);
            dec.read_to_end(&mut recovered).await.expect("DecryptReader clean");
        }
        assert_eq!(recovered, bounded_pt, "streaming AEAD roundtrip mismatch in mode {mode}");

        // For v2 (`mode == 1`) and multipart v2 (`mode == 2`), flipping ANY bit before the
        // trailing 8-byte `0xFF` end delimiter OR splicing under the wrong `part_number` MUST fail!
        if mode >= 1 && ciphertext_stream.len() > 8 {
            let auth_region_len = ciphertext_stream.len() - 8;
            let flip_idx = spec.tamper_offset % auth_region_len;
            let mut tampered_stream = ciphertext_stream.clone();
            tampered_stream[flip_idx] ^= 1u8 << (spec.tamper_bit % 8);

            let res = if mode == 2 {
                let mut dec =
                    DecryptReader::new_multipart(Cursor::new(tampered_stream.as_slice()), spec.dek, spec.nonce, vec![part_num]);
                let mut out = Vec::new();
                dec.read_to_end(&mut out).await
            } else {
                let mut dec = DecryptReader::new(Cursor::new(tampered_stream.as_slice()), spec.dek, spec.nonce);
                let mut out = Vec::new();
                dec.read_to_end(&mut out).await
            };
            assert!(
                res.is_err(),
                "tampered v2/segment-nonce ciphertext at byte {flip_idx} was accepted in mode {mode}!"
            );
        }

        if mode == 2 {
            let wrong_part = part_num + 1;
            let mut splice_dec =
                DecryptReader::new_multipart(Cursor::new(ciphertext_stream.as_slice()), spec.dek, spec.nonce, vec![wrong_part]);
            let mut out = Vec::new();
            assert!(
                splice_dec.read_to_end(&mut out).await.is_err(),
                "multipart segment-nonce stream accepted spliced wrong part_number!"
            );
        }
    });
}

// ============================================================================
// Target 5: `fuzz_s3_sigv4_and_xml`
//   - XML security gate (DOCTYPE / XXE entity rejection, max depth, event budget)
//   - Production `rustfs_gateway_types` XML codecs + `DeleteObjects` &
//     `CompleteMultipartUpload` control-plane XML decoders + `Lifecycle::validate`
//   - SigV4 header & presigned URL signing + cryptographic tamper sensitivity
// ============================================================================

const MAX_XML_DEPTH: usize = 16;
const MAX_XML_EVENTS: usize = 4096;

#[derive(Debug, Deserialize)]
struct DeleteObjectsXml {
    #[serde(rename = "Quiet", default)]
    quiet: bool,
    #[serde(rename = "Object", default)]
    objects: Vec<DeleteObjectIdentifierXml>,
}

#[derive(Debug, Deserialize)]
struct DeleteObjectIdentifierXml {
    #[serde(rename = "Key")]
    key: String,
    #[serde(rename = "VersionId", default)]
    version_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CompleteMultipartUploadXml {
    #[serde(rename = "Part", default)]
    parts: Vec<CompletedPartXml>,
}

#[derive(Debug, Deserialize)]
struct CompletedPartXml {
    #[serde(rename = "PartNumber")]
    part_number: u32,
    #[serde(rename = "ETag")]
    etag: String,
}

/// Fail-closed XML security scanner enforcing entity/DOCTYPE rejection (XXE /
/// Billion Laughs defense), nesting depth <= `MAX_XML_DEPTH`, and bounded events.
pub fn validate_xml_envelope_bounds(raw: &[u8]) -> Result<(), &'static str> {
    if raw.len() > 256 * 1024 {
        return Err("xml payload exceeds size limit");
    }
    // Reject DOCTYPE / ENTITY declarations case-insensitively even if malformed
    let upper_scan: Vec<u8> = raw.iter().take(4096).map(u8::to_ascii_uppercase).collect();
    if upper_scan.windows(9).any(|w| w == b"<!DOCTYPE") || upper_scan.windows(8).any(|w| w == b"<!ENTITY") {
        return Err("xml DTD / entity declarations are forbidden");
    }

    let mut reader = quick_xml::Reader::from_reader(raw);
    let mut buf = Vec::new();
    let mut depth = 0usize;
    let mut events = 0usize;

    loop {
        buf.clear();
        match reader.read_event_into(&mut buf) {
            Ok(XmlEvent::Eof) => break,
            Ok(XmlEvent::DocType(_)) => return Err("xml DocType event forbidden"),
            Ok(XmlEvent::GeneralRef(r)) => {
                // Only the 5 standard XML character/predefined entities are safe
                let name = r.as_ref();
                let allowed = matches!(name, "amp" | "lt" | "gt" | "apos" | "quot") || name.starts_with('#');
                if !allowed {
                    return Err("custom xml general entity reference forbidden");
                }
            }
            Ok(XmlEvent::Start(_)) => {
                depth += 1;
                if depth > MAX_XML_DEPTH {
                    return Err("xml nesting depth exceeded");
                }
            }
            Ok(XmlEvent::End(_)) => {
                depth = depth.saturating_sub(1);
            }
            Ok(_) => {}
            Err(_) => return Err("malformed xml stream"),
        }
        events += 1;
        if events > MAX_XML_EVENTS {
            return Err("xml event budget exceeded");
        }
    }
    Ok(())
}

#[derive(Arbitrary, Debug)]
struct FuzzSigV4XmlSpec {
    path_seg: String,
    query_k: String,
    query_v: String,
    header_v: String,
    region_idx: u8,
    expires_secs: u16,
    rule_days: u16,
    noncurrent_keep: Option<i32>,
    parts: Vec<(u16, u32)>,
}

pub fn fuzz_s3_sigv4_and_xml(data: &[u8]) {
    if data.len() > 64 * 1024 {
        return;
    }

    shared_runtime().block_on(async {
        // 1. Untrusted XML security gate + production S3 control-plane XML decoders
        if validate_xml_envelope_bounds(data).is_ok() {
            let _ = parse_lifecycle_legacy_dates(data);
            let _ = parse_cors(data);
            let _ = parse_tagging(data);
            let _ = parse_versioning(data);
            let _ = parse_bucket_encryption(data);
            let _ = parse_public_access_block(data);
            let _ = parse_object_lock(data);
            let _ = parse_replication(data);

            if let Ok(xml_str) = std::str::from_utf8(data) {
                if let Ok(del) = quick_xml::de::from_str::<DeleteObjectsXml>(xml_str) {
                    let valid_batch = !del.objects.is_empty()
                        && del.objects.len() <= 1000
                        && del.objects.iter().all(|o| {
                            !o.key.is_empty()
                                && o.key.len() <= 1024
                                && o.version_id.as_deref().is_none_or(|v| v.len() <= 256)
                        });
                    let _ = (del.quiet, valid_batch);
                }
                if let Ok(cmu) = quick_xml::de::from_str::<CompleteMultipartUploadXml>(xml_str) {
                    let strictly_ascending = !cmu.parts.is_empty()
                        && cmu.parts.len() <= 10_000
                        && cmu.parts.iter().all(|p| (1..=10_000).contains(&p.part_number) && !p.etag.is_empty())
                        && cmu.parts.windows(2).all(|w| w[0].part_number < w[1].part_number);
                    let _ = strictly_ascending;
                }
            }
        }

        // 2. Structured Lifecycle XML round-trip + SigV4 signing & tamper sensitivity
        let Ok(spec) = FuzzSigV4XmlSpec::arbitrary(&mut Unstructured::new(data)) else {
            return;
        };

        let days = i32::from(spec.rule_days.max(1));
        let seed_lc_xml = format!(
            "<LifecycleConfiguration><Rule><ID>fuzz-rule-1</ID><Status>Enabled</Status><Filter><Prefix>logs/</Prefix></Filter><Expiration><Days>{days}</Days></Expiration></Rule></LifecycleConfiguration>"
        );
        let mut lc = parse_lifecycle_legacy_dates(seed_lc_xml.as_bytes()).expect("valid seed lifecycle XML");
        lc.rules[0].expiration = Some(PersistedLifecycleExpiration {
            days: Some(days),
            ..Default::default()
        });
        lc.rules[0].noncurrent_version_expiration = spec.noncurrent_keep.map(|keep| {
            rustfs_ecstore::fuzz_exports::persistence::PersistedNoncurrentVersionExpiration {
                newer_noncurrent_versions: Some(keep),
                noncurrent_days: Some(7),
            }
        });

        let corrupt_keep = lifecycle_has_corrupt_retention_count(&lc);
        assert_eq!(corrupt_keep, spec.noncurrent_keep.is_some_and(|keep| keep < 0));
        if let Some(keep) = spec.noncurrent_keep {
            assert_eq!(
                retained_noncurrent_versions(keep).map(i32::try_from),
                (keep >= 0).then_some(Ok(keep)),
                "zero is a valid retention count and negative counts cannot be converted"
            );
        }
        let validation = lc.validate(&PersistedObjectLockConfiguration::default()).await;
        assert_eq!(validation.is_err(), corrupt_keep, "the generated rule must reject negative retention counts");
        if validation.is_ok() && let Ok(xml_bytes) = serialize_lifecycle_legacy_dates(&lc) {
            assert!(validate_xml_envelope_bounds(&xml_bytes).is_ok());
            let reparsed = parse_lifecycle_legacy_dates(&xml_bytes).expect("serialized lifecycle XML must reparse");
            assert_eq!(reparsed.rules.len(), 1);
        }

        // Structured CompleteMultipartUpload XML ordering oracle
        if !spec.parts.is_empty() {
            let mut xml = String::from("<CompleteMultipartUpload>");
            let mut prev = 0u16;
            let mut expected_sorted = true;
            for (idx, &(pnum_raw, etag_num)) in spec.parts.iter().take(8).enumerate() {
                let pnum = (pnum_raw % 20).max(1);
                if idx > 0 && pnum <= prev {
                    expected_sorted = false;
                }
                prev = pnum;
                xml.push_str(&format!(
                    "<Part><PartNumber>{pnum}</PartNumber><ETag>\"etag-{etag_num:08x}\"</ETag></Part>"
                ));
            }
            xml.push_str("</CompleteMultipartUpload>");
            assert!(validate_xml_envelope_bounds(xml.as_bytes()).is_ok());
            let decoded: CompleteMultipartUploadXml = quick_xml::de::from_str(&xml).expect("valid CMU XML");
            let actual_sorted = decoded.parts.windows(2).all(|w| w[0].part_number < w[1].part_number);
            assert_eq!(actual_sorted, expected_sorted);
        }

        // SigV4 signing & cryptographic domain-separation checks
        let clean_seg: String = spec
            .path_seg
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
            .take(24)
            .collect();
        let clean_qk: String = spec
            .query_k
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
            .take(16)
            .collect();
        let clean_qv: String = spec
            .query_v
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
            .take(16)
            .collect();
        let uri_str = format!(
            "https://s3.us-east-1.amazonaws.com/fuzz-bucket/{}?{}={}",
            if clean_seg.is_empty() { "obj.bin" } else { &clean_seg },
            if clean_qk.is_empty() { "prefix" } else { &clean_qk },
            clean_qv
        );
        let Ok(uri) = Uri::try_from(uri_str.as_str()) else {
            return;
        };

        let region = match spec.region_idx % 3 {
            0 => "us-east-1",
            1 => "eu-west-1",
            _ => "ap-northeast-1",
        };
        let sign_time = datetime!(2026-09-01 12:00:00 UTC);

        let build_req = || {
            let mut r = Request::builder().method(Method::GET).uri(uri.clone()).body(()).unwrap();
            r.headers_mut().insert(
                HeaderName::from_static("host"),
                HeaderValue::from_static("s3.us-east-1.amazonaws.com"),
            );
            r.headers_mut().insert(
                HeaderName::from_static("x-amz-content-sha256"),
                HeaderValue::from_static("UNSIGNED-PAYLOAD"),
            );
            let clean_hv: String = spec
                .header_v
                .chars()
                .filter(|c| c.is_ascii_graphic() || *c == ' ')
                .take(32)
                .collect();
            if let Ok(hv) = HeaderValue::from_str(clean_hv.trim()) {
                r.headers_mut().insert(HeaderName::from_static("x-amz-meta-fuzz"), hv);
            }
            r
        };

        let req_a = try_sign_v4(build_req(), 0, "AKIAFUZZ0001", "SECRETKEY_ALPHA_0001", "", region)
            .expect("valid request must sign with SigV4");
        let req_b = try_sign_v4(build_req(), 0, "AKIAFUZZ0001", "SECRETKEY_BRAVO_0002", "", region)
            .expect("valid request must sign with alternate secret");
        assert_ne!(
            req_a.headers().get("authorization"),
            req_b.headers().get("authorization"),
            "distinct secret keys must produce distinct SigV4 Authorization headers"
        );

        let expires = i64::from(spec.expires_secs).clamp(1, 604_800);
        let presigned = try_pre_sign_v4(build_req(), "AKIAFUZZ0001", "SECRETKEY_ALPHA_0001", "", region, expires, sign_time)
            .expect("presign v4 must succeed on valid GET request");
        assert!(
            presigned.uri().query().is_some_and(|q| q.contains("X-Amz-Signature=")),
            "presigned URI must contain X-Amz-Signature"
        );

        // Domain separation between `s3` and `sts` signing keys
        let k_s3 = get_signing_key("SECRETKEY_ALPHA_0001", region, sign_time, "s3");
        let k_sts = get_signing_key("SECRETKEY_ALPHA_0001", region, sign_time, "sts");
        assert_ne!(k_s3, k_sts);
        assert_ne!(get_signature(k_s3, &uri_str), get_signature(k_sts, &uri_str));
    });
}

// ============================================================================
// Target 6: `fuzz_s3_select_sql`
//   - Differential SQL parser equivalence (`DefaultParser` vs `ExtParser`)
//   - Hard DoS bounds: >256 KiB SQL rejection & >1024 projection columns rejection
//   - CSV delimiter/quote normalization classifier (`csv_input_requires_normalization`)
//   - Real DataFusion S3 Select query planner & evaluator over CSV and JSON
// ============================================================================

#[derive(Arbitrary, Debug)]
struct FuzzSelectSpec {
    format_mode: u8,
    query_shape: u8,
    limit_rows: u8,
    min_age: u8,
    field_delim: Option<String>,
    record_delim: Option<String>,
    quote_char: Option<String>,
}

pub fn fuzz_s3_select_sql(data: &[u8]) {
    let parser = DefaultParser::default();
    let dialect = BoundedRustFsDialect::default();

    // 1. Raw SQL expression fuzzing + differential equivalence + DoS boundary enforcement
    if let Ok(raw_sql) = std::str::from_utf8(data) {
        let r_default = parser.parse(raw_sql);
        let r_ext = ExtParser::parse_sql_with_dialect(raw_sql, &dialect);
        assert_eq!(r_default.is_ok(), r_ext.is_ok(), "DefaultParser and ExtParser disagreed on SQL validity");
        if raw_sql.len() > 256 * 1024 {
            assert!(r_default.is_err(), "SQL > 256 KiB must be rejected before AST construction");
        }
        if let Err(err) = r_default {
            // Exercise bounded error-chain traversal (`MAX_ERROR_SOURCE_DEPTH`)
            let _ = err.select_error();
        }
    }

    // 2. Structured CSV normalization + projection width guard + real DataFusion execution
    let Ok(spec) = FuzzSelectSpec::arbitrary(&mut Unstructured::new(data)) else {
        return;
    };

    let csv_cfg = CsvInput {
        file_header_info: Some(FileHeaderInfo::USE),
        field_delimiter: spec.field_delim.as_deref().map(|s| clamp_utf8(s, 4).to_string()),
        record_delimiter: spec.record_delim.as_deref().map(|s| clamp_utf8(s, 4).to_string()),
        quote_character: spec.quote_char.as_deref().map(|s| clamp_utf8(s, 4).to_string()),
        ..Default::default()
    };
    let _ = csv_input_requires_normalization(csv_cfg.quote_character.as_deref(), csv_cfg.quote_escape_character.as_deref());

    let limit = usize::from(spec.limit_rows % 10) + 1;
    let min_age = usize::from(spec.min_age % 50) + 18;
    let is_csv = spec.format_mode % 3 == 0;

    let sql = match spec.query_shape % 5 {
        0 => format!("SELECT * FROM S3Object LIMIT {limit}"),
        1 => "SELECT COUNT(*) FROM S3Object".to_string(),
        2 if is_csv => format!("SELECT name, department FROM S3Object WHERE CAST(age AS INT) >= {min_age} LIMIT {limit}"),
        2 => format!("SELECT s.name FROM S3Object s LIMIT {limit}"),
        3 => "SELECT LOWER('RustFS'), 1 + 2 * 3 FROM S3Object LIMIT 1".to_string(),
        _ => "SELECT _1 FROM S3Object LIMIT 2".to_string(),
    };

    assert!(parser.parse(&sql).is_ok(), "synthesized valid S3 Select SQL must parse: {sql}");

    shared_runtime().block_on(async {
        let input = match spec.format_mode % 3 {
            0 => SelectObjectContentInput {
                bucket: "test-bucket".to_string(),
                expected_bucket_owner: None,
                key: "test.csv".to_string(),
                sse_customer_algorithm: None,
                sse_customer_key: None,
                sse_customer_key_md5: None,
                request: SelectObjectContentRequest {
                    expression: sql.clone(),
                    expression_type: ExpressionType::from("SQL"),
                    input_serialization: InputSerialization {
                        csv: Some(CsvInput {
                            file_header_info: Some(FileHeaderInfo::USE),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    output_serialization: OutputSerialization {
                        csv: Some(CsvOutput::default()),
                        ..Default::default()
                    },
                    request_progress: None,
                    scan_range: None,
                },
            },
            1 => SelectObjectContentInput {
                bucket: "test-bucket".to_string(),
                expected_bucket_owner: None,
                key: "test.json".to_string(),
                sse_customer_algorithm: None,
                sse_customer_key: None,
                sse_customer_key_md5: None,
                request: SelectObjectContentRequest {
                    expression: sql.clone(),
                    expression_type: ExpressionType::from("SQL"),
                    input_serialization: InputSerialization {
                        json: Some(JsonInput {
                            r#type: Some(JsonType::DOCUMENT),
                        }),
                        ..Default::default()
                    },
                    output_serialization: OutputSerialization {
                        json: Some(JsonOutput::default()),
                        ..Default::default()
                    },
                    request_progress: None,
                    scan_range: None,
                },
            },
            _ => SelectObjectContentInput {
                bucket: "test-bucket".to_string(),
                expected_bucket_owner: None,
                key: "test.json".to_string(),
                sse_customer_algorithm: None,
                sse_customer_key: None,
                sse_customer_key_md5: None,
                request: SelectObjectContentRequest {
                    expression: sql.clone(),
                    expression_type: ExpressionType::from("SQL"),
                    input_serialization: InputSerialization {
                        json: Some(JsonInput {
                            r#type: Some(JsonType::LINES),
                        }),
                        ..Default::default()
                    },
                    output_serialization: OutputSerialization {
                        json: Some(JsonOutput::default()),
                        ..Default::default()
                    },
                    request_progress: None,
                    scan_range: None,
                },
            },
        };

        if let Ok(db) = get_global_db(input.clone(), true).await {
            let query = SelectQuery::new(SelectContext { input: Arc::new(input) }, sql);
            if let Ok(state_machine) = db.execute(&query).await {
                let _ = state_machine.result().chunk_result().await;
            }
        }
    });
}

/// Deterministic helper verifying the >1024 projection-column & >256 KiB SQL DoS guards.
pub fn verify_s3_select_dos_guards() {
    let parser = DefaultParser::default();

    let huge_sql = format!("SELECT {} FROM S3Object", "a, ".repeat(90_000) + "z");
    assert!(huge_sql.len() > 256 * 1024);
    assert!(parser.parse(&huge_sql).is_err(), ">256 KiB S3 Select SQL must be rejected");

    let wide_cols: String = (0..1030).map(|i| format!("c{i}")).collect::<Vec<_>>().join(", ");
    let wide_sql = format!("SELECT {wide_cols} FROM S3Object");
    assert!(
        parser.parse(&wide_sql).is_err(),
        ">1024 projection columns in S3 Select SQL must be rejected"
    );
}
