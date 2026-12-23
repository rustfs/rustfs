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

use super::{clamp_utf8, shared_runtime};

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::io::Cursor;
use std::sync::OnceLock;

use arbitrary::{Arbitrary, Unstructured};
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Uri};
use quick_xml::events::Event as XmlEvent;
use rustfs_ecstore::api::bucket as ecstore_bucket;
use rustfs_ecstore::fuzz_exports::{
    BitrotReader, BitrotWriter, CodecError, DeleteOptions, DocumentReading, Limits, MetaView, OperationCodec, RequestBody,
    TargetKind, WireRequest, bitrot_verify,
    cors_tagging::{parse_cors, parse_tagging},
    decode_delete_options_msgpack, dto, encode_delete_options_msgpack,
    persistence::{
        PersistedLifecycleExpiration, PersistedObjectLockConfiguration, parse_bucket_encryption, parse_lifecycle_legacy_dates,
        parse_object_lock, parse_public_access_block, parse_replication, parse_versioning, serialize_lifecycle_legacy_dates,
    },
};
use rustfs_filemeta::{ErasureAlgo, ErasureInfo, FileInfo, FileInfoOpts, FileMeta, InlineData, MetaDeleteMarker, get_file_info};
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
use rustfs_rio::{Checksum, ChecksumMismatch, ChecksumType, DecryptReader, EncryptReader, HashReader};
use rustfs_signer::{
    request_signature_v4::{get_signature, get_signing_key},
    try_pre_sign_v4, try_sign_v4,
};
use rustfs_sse::{LocalSseDekProvider, normalize_encryption_metadata_case};
use rustfs_utils::HashAlgorithm;
use serde_json::{Value, json};
use time::{Duration as TimeDuration, macros::datetime};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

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

fn assert_corrupt_predecessor(data: &[u8]) {
    use rustfs_filemeta::Error;

    // A damaged version history must not decode as a missing key or a delete marker.
    let opts = FileInfoOpts {
        data: false,
        include_free_versions: false,
        include_part_checksums: false,
    };
    assert!(matches!(get_file_info(data, "fuzz-bkt", "fuzz-obj", "", opts), Err(Error::FileCorrupt)));
    assert!(matches!(FileMeta::load(data), Err(Error::FileCorrupt)));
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
        if let Ok(mut encoded) = fm.marshal_msg() {
            let reloaded = FileMeta::load(&encoded).expect("marshaled FileMeta must reload cleanly");
            assert_eq!(reloaded.versions.len(), fm.versions.len());
            assert_sorts_before_total_order(&reloaded);

            // The checksum ends immediately before any inline data. Flip a stored
            // checksum bit so the mismatch is guaranteed for every generated history.
            let last = encoded.len() - fm.data.as_slice().len() - 1;
            assert_corrupt_predecessor(&encoded[..0]);
            assert_corrupt_predecessor(&encoded[..last]);
            encoded[last] ^= 1;
            assert_corrupt_predecessor(&encoded);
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

/// Exercise the persisted metadata mutation behind configuration-only deletes.
pub fn fuzz_bucket_config_clear(data: &[u8]) {
    use ecstore_bucket::metadata::{BUCKET_LOGGING_CONFIG, BUCKET_NOTIFICATION_CONFIG, BucketMetadata};
    use time::{Duration, OffsetDateTime};

    let Some((&selector, payload)) = data.split_first() else {
        return;
    };
    let payload = &payload[..payload.len().min(4096)];
    let (notification, logging) = payload.split_at(payload.len() / 2);
    let written = OffsetDateTime::UNIX_EPOCH + Duration::seconds(2);
    let cleared = written + Duration::seconds(1);
    let bucket_name = "config-clear-fixture";
    let created = written - Duration::seconds(1);
    let incarnation = uuid::Uuid::from_u128(1);
    let mut metadata = BucketMetadata::default();
    metadata.name.push_str(bucket_name);
    metadata.created = created;
    metadata.bucket_incarnation_id = incarnation;

    let versioning = if selector & 2 == 0 {
        b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".as_slice()
    } else {
        b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".as_slice()
    };
    let acceleration = b"<AccelerateConfiguration><Status>Enabled</Status></AccelerateConfiguration>";
    let request_payment = b"<RequestPaymentConfiguration><Payer>Requester</Payer></RequestPaymentConfiguration>";
    metadata.versioning_config_xml = versioning.to_vec();
    metadata.versioning_config_updated_at = written;
    metadata.accelerate_config_xml = acceleration.to_vec();
    metadata.accelerate_config_updated_at = written;
    metadata.request_payment_config_xml = request_payment.to_vec();
    metadata.request_payment_config_updated_at = written;

    for (name, xml) in [(BUCKET_NOTIFICATION_CONFIG, notification), (BUCKET_LOGGING_CONFIG, logging)] {
        metadata.update_config_at(name, xml.to_vec(), written).unwrap();
    }

    let clear_notification = selector & 1 == 0;
    let config = if clear_notification {
        BUCKET_NOTIFICATION_CONFIG
    } else {
        BUCKET_LOGGING_CONFIG
    };
    metadata.update_config_at(config, Vec::new(), cleared).unwrap();
    let mut bytes = Vec::new();
    metadata.encode_to(&mut bytes).unwrap();
    let mut restored = BucketMetadata::default();
    restored.decode_from(&mut bytes.as_slice()).unwrap();

    assert_eq!(restored.name, bucket_name);
    assert_eq!(restored.created, created);
    assert_eq!(restored.bucket_incarnation_id, incarnation);
    assert_eq!(restored.versioning_config_xml, versioning);
    assert_eq!(restored.versioning_config_updated_at, written);
    assert_eq!(restored.accelerate_config_xml, acceleration);
    assert_eq!(restored.accelerate_config_updated_at, written);
    assert_eq!(restored.request_payment_config_xml, request_payment);
    assert_eq!(restored.request_payment_config_updated_at, written);
    if clear_notification {
        assert!(restored.notification_config_xml.is_empty());
        assert_eq!(restored.notification_config_updated_at, cleared);
        assert_eq!(restored.logging_config_xml, logging);
        assert_eq!(restored.logging_config_updated_at, written);
    } else {
        assert!(restored.logging_config_xml.is_empty());
        assert_eq!(restored.logging_config_updated_at, cleared);
        assert_eq!(restored.notification_config_xml, notification);
        assert_eq!(restored.notification_config_updated_at, written);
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
    match tag % 8 {
        0 => S3Action::GetObjectAction,
        1 => S3Action::PutObjectAction,
        2 => S3Action::DeleteObjectAction,
        3 => S3Action::ListBucketAction,
        4 => S3Action::GetBucketCorsAction,
        5 => S3Action::PutBucketCorsAction,
        6 => S3Action::DeleteBucketCorsAction,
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

        let mut out_of_subnet_conds = conds.clone();
        out_of_subnet_conds.insert("SourceIp".to_string(), vec!["192.0.2.5".to_string()]);
        out_of_subnet_conds.insert("aws:SourceIp".to_string(), vec!["192.0.2.5".to_string()]);

        // 1. Raw untrusted IAM Policy & BucketPolicy JSON evaluation across multiple
        // resources, actions (including non-GetObject for NotAction Deny boundaries),
        // and in-subnet vs out-of-subnet IP conditions.
        let raw_probes = [
            (S3Action::GetObjectAction, "secret/key.txt", &conds),
            (S3Action::GetObjectAction, "secret/key.txt", &out_of_subnet_conds),
            (S3Action::GetObjectAction, "alice/key.txt", &conds),
            (S3Action::PutObjectAction, "alice/key.txt", &conds),
            (S3Action::GetObjectAction, "public/key.txt", &out_of_subnet_conds),
            (S3Action::GetBucketCorsAction, "", &conds),
            (S3Action::PutBucketCorsAction, "", &conds),
            (S3Action::DeleteBucketCorsAction, "", &conds),
        ];

        if let Ok(policy) = Policy::parse_config(data) {
            for &(s3_action, object, probe_conds) in &raw_probes {
                let args_allow = Args {
                    account: "alice",
                    groups: &groups,
                    action: Action::S3Action(s3_action),
                    bucket: "prod-bkt",
                    conditions: probe_conds,
                    is_owner: false,
                    object,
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
        }

        if let Ok(bp) = serde_json::from_slice::<BucketPolicy>(data)
            && bp.is_valid().is_ok()
        {
            for &(s3_action, object, probe_conds) in &raw_probes {
                let bp_args = BucketPolicyArgs {
                    account: "alice",
                    groups: &groups,
                    action: Action::S3Action(s3_action),
                    bucket: "prod-bkt",
                    conditions: probe_conds,
                    is_owner: false,
                    object,
                };
                let mut bp_owner = bp_args.clone();
                bp_owner.is_owner = true;
                let v_bp = bp.is_allowed(&bp_args).await;
                let v_bp_owner = bp.is_allowed(&bp_owner).await;
                let _ = (v_bp, v_bp_owner);
            }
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

        // SSE-S3's local wrapping format must remain readable and distinct from a KMS envelope.
        let local_wrapped_dek = LocalSseDekProvider::encrypt_dek(spec.dek, spec.master_key).expect("wrap local SSE-S3 DEK");
        assert_eq!(
            LocalSseDekProvider::decrypt_dek(&local_wrapped_dek, spec.master_key).expect("unwrap local SSE-S3 DEK"),
            spec.dek,
        );
        assert!(!is_data_key_envelope(local_wrapped_dek.as_bytes()));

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
//   - Production `rustfs_gateway_types` XML codecs + production `rustfs_gateway_core`
//     `OperationCodec` decoders for `DeleteObjects` & `CompleteMultipartUpload`
//     (called directly on raw untrusted bytes without any pre-filter gate)
//   - Independent XML envelope scanner (`validate_xml_envelope_bounds`) + `Lifecycle::validate`
//   - SigV4 header & presigned URL signing + cryptographic tamper sensitivity
// ============================================================================

const MAX_XML_DEPTH: usize = 16;
const MAX_XML_EVENTS: usize = 4096;

fn delete_objects_wire_request() -> &'static WireRequest<()> {
    static WIRE: OnceLock<WireRequest<()>> = OnceLock::new();
    WIRE.get_or_init(|| {
        let req = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/fuzz-bucket?delete")
            .header(http::header::HOST, "localhost")
            .body(())
            .expect("static DeleteObjects HTTP request");
        WireRequest::accept(req, &Limits::default()).expect("static DeleteObjects wire request")
    })
}

fn complete_multipart_wire_request() -> &'static WireRequest<()> {
    static WIRE: OnceLock<WireRequest<()>> = OnceLock::new();
    WIRE.get_or_init(|| {
        let req = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/fuzz-bucket/fuzz-object?uploadId=fuzz-upload-id")
            .header(http::header::HOST, "localhost")
            .body(())
            .expect("static CompleteMultipartUpload HTTP request");
        WireRequest::accept(req, &Limits::default()).expect("static CompleteMultipartUpload wire request")
    })
}

/// Decodes raw XML request bytes through the production `rustfs_gateway_core` `DeleteObjects`
/// `OperationCodec` under the selected [`DocumentReading`] mode.
///
/// # Errors
///
/// Returns [`CodecError`] when the gateway XML reader or `DeleteObjects` codec rejects the body.
pub fn decode_delete_objects_xml(data: &[u8], reading: DocumentReading) -> Result<dto::DeleteObjectsInput, CodecError> {
    let view = MetaView::of(delete_objects_wire_request(), TargetKind::Bucket)
        .expect("static DeleteObjects MetaView")
        .with_integrity_optional()
        .with_document_reading(reading);
    dto::DeleteObjects::decode(&view, RequestBody::Buffered(Bytes::copy_from_slice(data)))
}

/// Decodes raw XML request bytes through the production `rustfs_gateway_core`
/// `CompleteMultipartUpload` `OperationCodec` under the selected [`DocumentReading`] mode.
///
/// # Errors
///
/// Returns [`CodecError`] when the gateway XML reader or `CompleteMultipartUpload` codec rejects the body.
pub fn decode_complete_multipart_upload_xml(
    data: &[u8],
    reading: DocumentReading,
) -> Result<dto::CompleteMultipartUploadInput, CodecError> {
    let view = MetaView::of(complete_multipart_wire_request(), TargetKind::Object)
        .expect("static CompleteMultipartUpload MetaView")
        .with_document_reading(reading);
    dto::CompleteMultipartUpload::decode(&view, RequestBody::Buffered(Bytes::copy_from_slice(data)))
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

// Exercise the production reader used by UploadPart after checksum header selection.
async fn check_upload_part_checksum(data: &[u8]) {
    let mut payload = vec![0];
    payload.extend_from_slice(&data[..data.len().min(4096)]);
    let mut damaged = payload.clone();
    damaged[0] = 1;
    let size = i64::try_from(payload.len()).expect("bounded body");
    let mut headers = HeaderMap::new();
    let reader_without_checksum =
        HashReader::from_stream(Cursor::new(payload.clone()), size, size, None, None, false).expect("valid sizes");
    assert_eq!(reader_without_checksum.content_crc_type(), None);

    for algorithm in [ChecksumType::SHA256, ChecksumType::CRC32] {
        let checksum = Checksum::new_from_data(algorithm, &payload).expect("supported algorithm");
        let name = algorithm.key().expect("known header");
        headers.insert(name, HeaderValue::from_str(&checksum.encoded).expect("ASCII digest"));
        for (body, valid) in [(&payload, true), (&damaged, false)] {
            let mut reader =
                HashReader::from_stream(Cursor::new(body.clone()), size, size, None, None, false).expect("valid sizes");
            reader.add_checksum(&headers, None, false).expect("valid checksum header");
            assert_eq!(reader.content_crc_type(), Some(algorithm));
            let mut received = Vec::new();
            let result = reader.read_to_end(&mut received).await;
            if valid {
                result.expect("matching digest must succeed");
                assert_eq!(received, payload);
                assert_eq!(reader.checksum().expect("checksum retained").encoded, checksum.encoded);
            } else {
                let error = result.expect_err("body change must fail the digest");
                assert!(error.get_ref().is_some_and(|cause| cause.is::<ChecksumMismatch>()));
            }
        }
        headers.remove(name);
    }
}

pub fn fuzz_s3_sigv4_and_xml(data: &[u8]) {
    if data.len() > 64 * 1024 {
        return;
    }

    shared_runtime().block_on(async {
        check_upload_part_checksum(data).await;
        // 1. Feed raw untrusted bytes directly to every production S3 XML decoder.
        // `validate_xml_envelope_bounds` runs independently without gating the decoders so
        // malformed, deeply nested, DOCTYPE/entity-injected, and invalid-UTF-8 inputs always reach them.
        let _ = validate_xml_envelope_bounds(data);
        let _ = parse_lifecycle_legacy_dates(data);
        let _ = parse_cors(data);
        let _ = parse_tagging(data);
        let _ = parse_versioning(data);
        let _ = parse_bucket_encryption(data);
        let _ = parse_public_access_block(data);
        let _ = parse_object_lock(data);
        let _ = parse_replication(data);

        for reading in [DocumentReading::RustFs, DocumentReading::Tree] {
            if let Ok(decoded) = decode_delete_objects_xml(data, reading) {
                let _ = (decoded.delete.quiet, decoded.delete.objects.len());
            }
            if let Ok(decoded) = decode_complete_multipart_upload_xml(data, reading) {
                let _ = decoded.multipart_upload.parts.len();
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

        // Structured CompleteMultipartUpload XML ordering oracle via production gateway codec
        if !spec.parts.is_empty() {
            let mut xml = String::from("<CompleteMultipartUpload>");
            let mut prev = 0i32;
            let mut expected_sorted = true;
            let mut expected_count = 0usize;
            for (idx, &(pnum_raw, etag_num)) in spec.parts.iter().take(8).enumerate() {
                let pnum = i32::from((pnum_raw % 20).max(1));
                if idx > 0 && pnum <= prev {
                    expected_sorted = false;
                }
                prev = pnum;
                expected_count += 1;
                xml.push_str(&format!(
                    "<Part><PartNumber>{pnum}</PartNumber><ETag>\"etag-{etag_num:08x}\"</ETag></Part>"
                ));
            }
            xml.push_str("</CompleteMultipartUpload>");
            assert!(validate_xml_envelope_bounds(xml.as_bytes()).is_ok());
            for reading in [DocumentReading::RustFs, DocumentReading::Tree] {
                let decoded = decode_complete_multipart_upload_xml(xml.as_bytes(), reading)
                    .expect("valid CompleteMultipartUpload XML must decode");
                assert_eq!(decoded.multipart_upload.parts.len(), expected_count);
                let actual_sorted = decoded
                    .multipart_upload
                    .parts
                    .windows(2)
                    .all(|w| w[0].part_number < w[1].part_number);
                assert_eq!(actual_sorted, expected_sorted);
            }
        }

        // SigV4 signing & cryptographic domain-separation checks
        let clean_seg: String = spec
            .path_seg
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
            .take(24)
            .collect();

        // Structured DeleteObjects XML oracle via production gateway codec
        {
            let quiet = spec.region_idx.is_multiple_of(2);
            let key = format!("obj-{clean_seg}");
            let xml = format!("<Delete><Quiet>{quiet}</Quiet><Object><Key>{key}</Key></Object></Delete>");
            assert!(validate_xml_envelope_bounds(xml.as_bytes()).is_ok());
            for reading in [DocumentReading::RustFs, DocumentReading::Tree] {
                let decoded = decode_delete_objects_xml(xml.as_bytes(), reading).expect("valid DeleteObjects XML must decode");
                assert_eq!(decoded.delete.quiet, Some(quiet));
                assert_eq!(decoded.delete.objects.len(), 1);
                assert_eq!(decoded.delete.objects[0].key.as_str(), key);
            }
        }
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
// Target 6: `fuzz_delete_options_and_bulk_paths`
//   - `DeleteOptions` JSON & named-map MessagePack round-trip fidelity
//   - `object_name_disk_identity` / `fold_object_name_path_separators`
//   - `encode_dir_object` / `decode_dir_object` / path-segment independence
// ============================================================================

#[derive(Arbitrary, Debug)]
struct FuzzDeleteOptionsSpec {
    recursive: bool,
    immediate: bool,
    undo_write: bool,
    undo_delete: bool,
    old_data_dir: Option<[u8; 16]>,
    has_expected_marker: bool,
    marker_version: Option<[u8; 16]>,
    marker_secs_offset: i32,
    marker_nanos: u32,
    marker_meta_sys: Vec<(String, Vec<u8>)>,
    incarnation: Option<[u8; 16]>,
    recoverable_delete: bool,
    requires_bounded_delete_recovery: bool,
    orphan_data_dir: bool,
    original_overwrite_mode: u8,
    expected_overwrite: Option<([u8; 32], [u8; 32])>,
    path_keys: Vec<String>,
    seg_a: String,
    seg_b: String,
}

fn assert_delete_options_wire_eq(expected: &DeleteOptions, actual: &DeleteOptions, codec: &str) {
    assert_eq!(actual.recursive, expected.recursive, "{codec}: recursive mismatch");
    assert_eq!(actual.immediate, expected.immediate, "{codec}: immediate mismatch");
    assert_eq!(actual.undo_write, expected.undo_write, "{codec}: undo_write mismatch");
    assert_eq!(actual.undo_delete, expected.undo_delete, "{codec}: undo_delete mismatch");
    assert_eq!(actual.old_data_dir, expected.old_data_dir, "{codec}: old_data_dir mismatch");
    assert_eq!(
        actual.expected_delete_marker, expected.expected_delete_marker,
        "{codec}: expected_delete_marker mismatch"
    );
    assert_eq!(
        actual.delete_recovery_bucket_incarnation, expected.delete_recovery_bucket_incarnation,
        "{codec}: delete_recovery_bucket_incarnation mismatch"
    );
    assert_eq!(
        actual.recoverable_delete, expected.recoverable_delete,
        "{codec}: recoverable_delete mismatch"
    );
    assert!(
        !actual.requires_bounded_delete_recovery,
        "{codec}: skipped field requires_bounded_delete_recovery must always decode as false"
    );
    assert_eq!(actual.orphan_data_dir, expected.orphan_data_dir, "{codec}: orphan_data_dir mismatch");
    assert_eq!(
        actual.original_overwrite, expected.original_overwrite,
        "{codec}: original_overwrite mismatch"
    );
    assert_eq!(
        actual.expected_overwrite, expected.expected_overwrite,
        "{codec}: expected_overwrite mismatch"
    );
}

fn check_bulk_path_invariants(raw_key: &str) {
    use rustfs_utils::path::{
        GLOBAL_DIR_SUFFIX, clean, decode_dir_object, encode_dir_object, encode_dir_object_ref, fold_object_name_path_separators,
        is_dir_object, object_name_disk_identity, path_join_buf,
    };

    let key = clamp_utf8(raw_key, 256);

    let encoded_ref = encode_dir_object_ref(key);
    let encoded_owned = encode_dir_object(key);
    assert_eq!(encoded_ref.as_ref(), encoded_owned.as_str());

    if !key.ends_with('/') {
        assert!(
            matches!(encoded_ref, Cow::Borrowed(_)),
            "non-directory key must borrow verbatim from encode_dir_object_ref: {key:?}"
        );
        assert_eq!(encoded_owned, key);
    } else if !key.ends_with("//") && !key.contains(GLOBAL_DIR_SUFFIX) {
        assert!(encoded_owned.ends_with(GLOBAL_DIR_SUFFIX));
        assert!(is_dir_object(&encoded_owned));
        assert_eq!(
            decode_dir_object(&encoded_owned),
            key,
            "directory object encode/decode round-trip must be lossless: {key:?}"
        );
    }

    // Unix mode (`backslash_is_separator = false`) must always preserve keys verbatim.
    let unix_id = fold_object_name_path_separators(key, false);
    assert!(
        matches!(unix_id, Cow::Borrowed(_)) && unix_id.as_ref() == key,
        "non-Windows disk identity must preserve backslashes, case, spaces, and UTF-8 verbatim"
    );

    // Windows mode (`backslash_is_separator = true`) must be idempotent and eliminate all `\`.
    let win_id = fold_object_name_path_separators(key, true);
    assert!(!win_id.contains('\\'), "Windows folded disk identity must not retain backslashes");
    let win_id_again = fold_object_name_path_separators(win_id.as_ref(), true);
    assert_eq!(win_id_again.as_ref(), win_id.as_ref(), "Windows folding must be idempotent");

    let platform_id = object_name_disk_identity(key);
    let expected_platform_id = fold_object_name_path_separators(key, cfg!(target_os = "windows"));
    assert_eq!(platform_id.as_ref(), expected_platform_id.as_ref());

    // Exercise path cleaning and joining without panics on adversarial `.`, `..`, `//`, `\`, UTF-8.
    let _ = clean(key);
    let _ = path_join_buf(&["fuzz-bucket", key]);
    let _ = path_join_buf(&["fuzz-bucket", encoded_owned.as_str()]);
}

pub fn fuzz_delete_options_and_bulk_paths(data: &[u8]) {
    if data.len() > 64 * 1024 {
        return;
    }

    // 1. Untrusted JSON and MessagePack `DeleteOptions` parsing + round-trip checks
    if let Ok(decoded) = serde_json::from_slice::<DeleteOptions>(data) {
        let re_json = serde_json::to_vec(&decoded).expect("decoded DeleteOptions must serialize to JSON");
        let back_json: DeleteOptions = serde_json::from_slice(&re_json).expect("JSON DeleteOptions must round-trip");
        assert_delete_options_wire_eq(&decoded, &back_json, "raw-json");

        let re_mp = encode_delete_options_msgpack(&decoded).expect("decoded DeleteOptions must serialize to MessagePack");
        let back_mp = decode_delete_options_msgpack(&re_mp).expect("MessagePack DeleteOptions must round-trip");
        assert_delete_options_wire_eq(&decoded, &back_mp, "raw-json->msgpack");
    }

    if let Ok(decoded) = decode_delete_options_msgpack(data) {
        let re_mp = encode_delete_options_msgpack(&decoded).expect("decoded MessagePack DeleteOptions must re-encode");
        let back_mp = decode_delete_options_msgpack(&re_mp).expect("re-encoded MessagePack DeleteOptions must decode");
        assert_delete_options_wire_eq(&decoded, &back_mp, "raw-msgpack");

        let re_json = serde_json::to_vec(&decoded).expect("decoded MessagePack DeleteOptions must serialize to JSON");
        let back_json: DeleteOptions = serde_json::from_slice(&re_json).expect("JSON round-trip from MessagePack");
        assert_delete_options_wire_eq(&decoded, &back_json, "raw-msgpack->json");
    }

    // Legacy JSON payload carrying only the original required bool fields must decode cleanly
    // to default DeleteOptions (all newer #[serde(default)] fields default to false / None).
    let legacy_default: DeleteOptions = serde_json::from_slice(br#"{"recursive":false,"immediate":false,"undo_write":false}"#)
        .expect("legacy minimal DeleteOptions JSON must decode");
    assert_delete_options_wire_eq(&DeleteOptions::default(), &legacy_default, "legacy-json-default");
    assert!(
        serde_json::from_slice::<DeleteOptions>(b"{}").is_err(),
        "empty JSON object missing required legacy flags must fail decode cleanly"
    );

    // 2. Raw UTF-8 path probing
    if let Ok(raw_text) = std::str::from_utf8(data) {
        check_bulk_path_invariants(raw_text);
    }

    // 3. Structured `DeleteOptions` round-trip + adversarial path-segment matrix
    let Ok(spec) = FuzzDeleteOptionsSpec::arbitrary(&mut Unstructured::new(data)) else {
        return;
    };

    let base_time = datetime!(2026-06-01 00:00:00 UTC);
    let expected_delete_marker = spec.has_expected_marker.then(|| {
        let mut meta_sys = HashMap::new();
        for (k, v) in spec.marker_meta_sys.iter().take(4) {
            let ck = clamp_utf8(k, 24);
            if !ck.is_empty() {
                meta_sys.insert(ck.to_string(), v.iter().copied().take(32).collect());
            }
        }
        let nanos = i64::from(spec.marker_nanos % 1_000_000_000);
        MetaDeleteMarker {
            version_id: spec.marker_version.map(Uuid::from_bytes),
            mod_time: Some(
                base_time + TimeDuration::seconds(i64::from(spec.marker_secs_offset)) + TimeDuration::nanoseconds(nanos),
            ),
            meta_sys,
        }
    });

    let original_overwrite = match spec.original_overwrite_mode % 3 {
        0 => None,
        1 => {
            serde_json::from_value::<DeleteOptions>(json!({
                "recursive": false,
                "immediate": false,
                "undo_write": false,
                "original_overwrite": "check_generation"
            }))
            .expect("check_generation original_overwrite variant must decode")
            .original_overwrite
        }
        _ => {
            serde_json::from_value::<DeleteOptions>(json!({
                "recursive": false,
                "immediate": false,
                "undo_write": false,
                "original_overwrite": "record_abort"
            }))
            .expect("record_abort original_overwrite variant must decode")
            .original_overwrite
        }
    };
    let expected_overwrite = spec.expected_overwrite.map(|(live, backup)| {
        serde_json::from_value::<DeleteOptions>(json!({
            "recursive": false,
            "immediate": false,
            "undo_write": false,
            "expected_overwrite": {
                "live": live.as_slice(),
                "backup": backup.as_slice()
            }
        }))
        .expect("expected_overwrite proof must decode")
        .expected_overwrite
        .expect("expected_overwrite field must be populated")
    });

    let opts = DeleteOptions {
        recursive: spec.recursive,
        immediate: spec.immediate,
        undo_write: spec.undo_write,
        undo_delete: spec.undo_delete,
        old_data_dir: spec.old_data_dir.map(Uuid::from_bytes),
        expected_delete_marker,
        delete_recovery_bucket_incarnation: spec.incarnation.map(Uuid::from_bytes),
        recoverable_delete: spec.recoverable_delete,
        requires_bounded_delete_recovery: spec.requires_bounded_delete_recovery,
        orphan_data_dir: spec.orphan_data_dir,
        original_overwrite,
        expected_overwrite,
        discard_restore_copyback: false,
    };

    let json_bytes = serde_json::to_vec(&opts).expect("structured DeleteOptions must serialize to JSON");
    let json_back: DeleteOptions = serde_json::from_slice(&json_bytes).expect("structured JSON must decode");
    assert_delete_options_wire_eq(&opts, &json_back, "structured-json");

    let mp_bytes = encode_delete_options_msgpack(&opts).expect("structured DeleteOptions must serialize to MessagePack");
    let mp_back = decode_delete_options_msgpack(&mp_bytes).expect("structured MessagePack must decode");
    assert_delete_options_wire_eq(&opts, &mp_back, "structured-msgpack");

    // Structured adversarial keys: A-Z, UTF-8, spaces, dir/, /, \, ., .., //
    for key in spec.path_keys.iter().take(12) {
        check_bulk_path_invariants(key);
    }

    let clean_a: String = spec
        .seg_a
        .chars()
        .filter(|c| !matches!(c, '/' | '\\' | '\0'))
        .take(24)
        .collect();
    let clean_b: String = spec
        .seg_b
        .chars()
        .filter(|c| !matches!(c, '/' | '\\' | '\0'))
        .take(24)
        .collect();
    if !clean_a.is_empty() && !clean_b.is_empty() {
        let slash = format!("{clean_a}/{clean_b}");
        let backslash = format!("{clean_a}\\{clean_b}");
        let double_bs = format!("{clean_a}\\\\{clean_b}");
        let wrapped_bs = format!("\\{clean_a}\\{clean_b}\\");
        let dir_key = format!("{clean_a}/{clean_b}/");
        for sample in [&slash, &backslash, &double_bs, &wrapped_bs, &dir_key] {
            check_bulk_path_invariants(sample);
        }

        // Non-Windows keeps `/` and `\` distinct; Windows folds all backslash aliases onto `a/b`.
        assert_ne!(
            rustfs_utils::path::fold_object_name_path_separators(&slash, false),
            rustfs_utils::path::fold_object_name_path_separators(&backslash, false)
        );
        let folded_slash = rustfs_utils::path::fold_object_name_path_separators(&slash, true);
        assert_eq!(rustfs_utils::path::fold_object_name_path_separators(&backslash, true), folded_slash);
        assert_eq!(rustfs_utils::path::fold_object_name_path_separators(&double_bs, true), folded_slash);
        assert_eq!(rustfs_utils::path::fold_object_name_path_separators(&wrapped_bs, true), folded_slash);
    }
}

// ============================================================================
// Target 7: `fuzz_filemeta_version_and_null_marker`
//   - `FileMeta` multi-version + `null` delete-marker ordering & `sorts_before`
//     irreflexivity, anti-symmetry, and transitivity
//   - Suspended null-marker replacement uniqueness
//   - `delete_objects` duplicate/mixed `(key, None)` + `(key, v1)` + `("dir/", None/null)`
//     marker-dedup and cache-invalidation `HashSet` invariants
// ============================================================================

#[derive(Arbitrary, Debug, Clone)]
enum FuzzVersionKind {
    UuidData([u8; 16]),
    NullData,
    UuidDeleteMarker([u8; 16]),
    NullDeleteMarker,
}

#[derive(Arbitrary, Debug)]
struct FuzzNullMarkerStep {
    kind: FuzzVersionKind,
    mod_secs_bucket: u8,
    mod_nanos_bucket: u8,
    data_dir: [u8; 16],
    replace_older_null: bool,
}

#[derive(Arbitrary, Debug, Clone)]
enum FuzzBulkRowKind {
    Versionless,
    ExplicitUuid([u8; 16]),
    ExplicitNull,
    DirSyntheticNone,
    DirExplicitNull,
}

#[derive(Arbitrary, Debug, Clone)]
struct FuzzBulkRow {
    key_slot: u8,
    kind: FuzzBulkRowKind,
}

#[derive(Arbitrary, Debug)]
struct FuzzFileMetaNullAndBulkCase {
    steps: Vec<FuzzNullMarkerStep>,
    bulk_rows: Vec<FuzzBulkRow>,
    custom_keys: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
struct BulkDeleteActionKey {
    encoded_name: String,
    version_id: Option<Uuid>,
    synthetic_version_id: bool,
}

fn canonicalize_bulk_batch(
    rows: &[(String, Option<Uuid>, bool)],
) -> (Vec<usize>, HashSet<BulkDeleteActionKey>, HashSet<String>, HashSet<String>) {
    let mut representatives = vec![0usize; rows.len()];
    let mut action_reps: HashMap<BulkDeleteActionKey, usize> = HashMap::with_capacity(rows.len());
    let mut unique_actions = HashSet::with_capacity(rows.len());
    let mut lock_identities = HashSet::with_capacity(rows.len());
    let mut cache_invalidations = HashSet::with_capacity(rows.len());

    for (idx, (key, version_id, synthetic_version_id)) in rows.iter().enumerate() {
        let encoded_name = rustfs_utils::path::encode_dir_object(key);
        let lock_id = rustfs_utils::path::object_name_disk_identity(&encoded_name).into_owned();
        lock_identities.insert(lock_id);
        cache_invalidations.insert(encoded_name.clone());

        let action = BulkDeleteActionKey {
            encoded_name,
            version_id: *version_id,
            synthetic_version_id: *synthetic_version_id,
        };
        let rep = *action_reps.entry(action.clone()).or_insert(idx);
        representatives[idx] = rep;
        unique_actions.insert(action);
    }

    (representatives, unique_actions, lock_identities, cache_invalidations)
}

pub fn fuzz_filemeta_version_and_null_marker(data: &[u8]) {
    if data.len() > 64 * 1024 {
        return;
    }

    let Ok(case) = FuzzFileMetaNullAndBulkCase::arbitrary(&mut Unstructured::new(data)) else {
        return;
    };

    // Part 1: `FileMeta` multi-version + `null` delete-marker ordering & replacement laws
    let mut fm = FileMeta::new();
    // Deliberately use a small timestamp grid so equal-mod_time ties occur frequently.
    let base_time = datetime!(2026-07-01 00:00:00 UTC);

    for step in case.steps.iter().take(16) {
        let mod_time = base_time
            + TimeDuration::seconds(i64::from(step.mod_secs_bucket % 5))
            + TimeDuration::nanoseconds(i64::from(step.mod_nanos_bucket % 4));
        let ddir = {
            let raw = Uuid::from_bytes(step.data_dir);
            if raw.is_nil() { Uuid::from_u128(1) } else { raw }
        };

        let fi = match step.kind {
            FuzzVersionKind::UuidData(bytes) => {
                let vid = Uuid::from_bytes(bytes);
                let mut metadata = HashMap::new();
                metadata.insert("etag".to_string(), "11112222333344445555666677778888".to_string());
                let mut info = FileInfo {
                    volume: "fuzz-ver".to_string(),
                    name: "null-order-obj".to_string(),
                    version_id: (!vid.is_nil()).then_some(vid),
                    is_latest: true,
                    deleted: false,
                    data_dir: Some(ddir),
                    mod_time: Some(mod_time),
                    size: 16,
                    data: Some(Bytes::from_static(b"0123456789abcdef")),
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
                info.set_inline_data();
                info
            }
            FuzzVersionKind::NullData => {
                let mut metadata = HashMap::new();
                metadata.insert("etag".to_string(), "aaaabbbbccccddddeeeeffff00001111".to_string());
                let mut info = FileInfo {
                    volume: "fuzz-ver".to_string(),
                    name: "null-order-obj".to_string(),
                    version_id: None,
                    is_latest: true,
                    deleted: false,
                    data_dir: Some(ddir),
                    mod_time: Some(mod_time),
                    size: 12,
                    data: Some(Bytes::from_static(b"null-payload")),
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
                info.set_inline_data();
                info
            }
            FuzzVersionKind::UuidDeleteMarker(bytes) => {
                let vid = Uuid::from_bytes(bytes);
                FileInfo {
                    volume: "fuzz-ver".to_string(),
                    name: "null-order-obj".to_string(),
                    version_id: (!vid.is_nil()).then_some(vid),
                    is_latest: true,
                    deleted: true,
                    mark_deleted: true,
                    mod_time: Some(mod_time),
                    ..Default::default()
                }
            }
            FuzzVersionKind::NullDeleteMarker => FileInfo {
                volume: "fuzz-ver".to_string(),
                name: "null-order-obj".to_string(),
                version_id: None,
                is_latest: true,
                deleted: true,
                mark_deleted: true,
                mod_time: Some(mod_time),
                ..Default::default()
            },
        };

        // Simulate Suspended-bucket older null version / null marker replacement before adding a new null entry.
        if step.replace_older_null && fi.version_id.is_none() {
            let null_removal = FileInfo {
                volume: "fuzz-ver".to_string(),
                name: "null-order-obj".to_string(),
                version_id: None,
                deleted: false,
                ..Default::default()
            };
            let _ = fm.delete_version(&null_removal);
        }

        let _ = fm.add_version(fi);

        // Enforce strict total-order laws on `sorts_before` after every step.
        assert_sorts_before_total_order(&fm);
        for pair in fm.versions.windows(2) {
            assert!(
                !pair[1].header.sorts_before(&pair[0].header),
                "FileMeta versions must remain sorted under sorts_before"
            );
        }

        if step.replace_older_null {
            let null_count = fm
                .versions
                .iter()
                .filter(|v| v.header.version_id.is_none_or(|id| id.is_nil()))
                .count();
            assert!(
                null_count <= 1,
                "Suspended older-null replacement must retain at most 1 null entry, got {null_count}"
            );
        }
    }

    if !fm.versions.is_empty() {
        let encoded = fm.marshal_msg().expect("multi-version null FileMeta must marshal");
        let reloaded = FileMeta::load(&encoded).expect("marshaled multi-version FileMeta must reload");
        assert_eq!(reloaded.versions.len(), fm.versions.len());
        assert_sorts_before_total_order(&reloaded);
        for (orig, round) in fm.versions.iter().zip(reloaded.versions.iter()) {
            assert_eq!(orig.header, round.header, "version header ordering must survive marshal_msg round-trip");
        }
        let _ = get_file_info(
            &encoded,
            "fuzz-ver",
            "null-order-obj",
            "",
            FileInfoOpts {
                data: true,
                include_free_versions: false,
                include_part_checksums: true,
            },
        );
        let _ = get_file_info(
            &encoded,
            "fuzz-ver",
            "null-order-obj",
            "null",
            FileInfoOpts {
                data: true,
                include_free_versions: false,
                include_part_checksums: true,
            },
        );
    }

    // Part 2: `delete_objects` duplicate/mixed `(key, None)` + `(key, v1)` + `("dir/", None/null)`
    // marker-dedup & cache-invalidation `HashSet` invariants.
    let mut key_pool: Vec<String> = vec![
        "HotKey/Repeated.txt".to_string(),
        "UPPER/CASE-KEY.BIN".to_string(),
        "utf8/日本語-key.dat".to_string(),
        "nested/object".to_string(),
        "nested\\object".to_string(),
        "dir/".to_string(),
    ];
    for extra in case.custom_keys.iter().take(4) {
        let clamped = clamp_utf8(extra, 64);
        if !clamped.is_empty() && !clamped.contains('\0') {
            key_pool.push(clamped.to_string());
        }
    }

    let mut rows: Vec<(String, Option<Uuid>, bool)> = Vec::with_capacity(case.bulk_rows.len().min(32));
    for row in case.bulk_rows.iter().take(32) {
        let base_key = &key_pool[usize::from(row.key_slot) % key_pool.len()];
        match row.kind {
            FuzzBulkRowKind::Versionless => {
                let synthetic = rustfs_utils::path::is_dir_object(base_key);
                let vid = synthetic.then(Uuid::nil);
                rows.push((base_key.clone(), vid, synthetic));
            }
            FuzzBulkRowKind::ExplicitUuid(bytes) => {
                let vid = Uuid::from_bytes(bytes);
                rows.push((base_key.clone(), Some(vid), false));
            }
            FuzzBulkRowKind::ExplicitNull => {
                rows.push((base_key.clone(), Some(Uuid::nil()), false));
            }
            FuzzBulkRowKind::DirSyntheticNone => {
                rows.push(("dir/".to_string(), Some(Uuid::nil()), true));
            }
            FuzzBulkRowKind::DirExplicitNull => {
                rows.push(("dir/".to_string(), Some(Uuid::nil()), false));
            }
        }
    }

    let (reps, unique_actions, lock_set, cache_set) = canonicalize_bulk_batch(&rows);
    assert!(lock_set.len() <= rows.len());
    assert!(cache_set.len() <= rows.len());
    assert!(unique_actions.len() <= rows.len());

    // Every batch row maps to a valid representative with the exact same action key,
    // and is covered by both lock and cache invalidation HashSets.
    for (idx, (key, vid, synthetic)) in rows.iter().enumerate() {
        let rep = reps[idx];
        assert!(rep <= idx);
        let (rep_key, rep_vid, rep_synthetic) = &rows[rep];
        assert_eq!(rustfs_utils::path::encode_dir_object(key), rustfs_utils::path::encode_dir_object(rep_key));
        assert_eq!(vid, rep_vid);
        assert_eq!(
            synthetic, rep_synthetic,
            "synthetic directory None and explicit null must never collapse into the same representative"
        );

        let encoded = rustfs_utils::path::encode_dir_object(key);
        let lock_id = rustfs_utils::path::object_name_disk_identity(&encoded).into_owned();
        assert!(lock_set.contains(&lock_id), "lock HashSet must cover every row");
        assert!(cache_set.contains(&encoded), "cache-invalidation HashSet must cover every row");
    }

    // Order invariance: reversing the batch must yield identical unique action, lock, and cache sets!
    let mut reversed_rows = rows.clone();
    reversed_rows.reverse();
    let (_, rev_actions, rev_locks, rev_cache) = canonicalize_bulk_batch(&reversed_rows);
    assert_eq!(unique_actions, rev_actions, "deduplicated action set must be order-independent");
    assert_eq!(lock_set, rev_locks, "lock HashSet must be order-independent");
    assert_eq!(cache_set, rev_cache, "cache-invalidation HashSet must be order-independent");

    // Explicit hot-key probe: 16x(k, None) + (k, Some(v1)) always collapses to exactly 2 distinct actions
    // (1 single marker creation + 1 explicit v1 removal) and 1 unique cache invalidation key.
    let v1 = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
    let mut hotkey_batch: Vec<(String, Option<Uuid>, bool)> =
        (0..16).map(|_| ("HotKey/Repeated.txt".to_string(), None, false)).collect();
    hotkey_batch.push(("HotKey/Repeated.txt".to_string(), Some(v1), false));
    let (hk_reps, hk_actions, hk_locks, hk_cache) = canonicalize_bulk_batch(&hotkey_batch);
    assert_eq!(hk_actions.len(), 2, "16x(k, None) + (k, v1) must produce exactly 2 persisted actions");
    assert!(
        hk_reps[..16].iter().all(|&r| r == 0),
        "all 16 versionless rows must share representative 0"
    );
    assert_eq!(hk_reps[16], 16, "explicit v1 row must keep its own representative");
    assert_eq!(hk_locks.len(), 1);
    assert_eq!(hk_cache.len(), 1);
}
