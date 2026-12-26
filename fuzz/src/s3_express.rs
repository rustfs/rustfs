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

//! Five S3 Express One Zone fuzz targets (`FUZZ-03` & `FUZZ-04`):
//! - `fuzz_express_binding`: legacy bucket identity, pool UUID/AZ mapping, instance binding, KMS immutability
//! - `fuzz_express_session`: sealed AES-256-GCM session tokens, TTL/clock rollback, cross-instance, rotation, revocation
//! - `fuzz_express_append_meta`: Append offset CAS, CRC32/CRC32C/CRC64NVME incremental combine, part limits
//! - `fuzz_express_rename_journal`: zero-copy RenameObject, 8 conditional headers, ClientToken idempotency, WAL replay
//! - `fuzz_express_listing`: ListObjectsV2 delimiter/prefix validation, MPU CommonPrefixes, HMAC cursor tampering

use rustfs_s3express::checksum::{ExpressChecksumAlgorithm, ExpressChecksumType, ObjectChecksumState};
use rustfs_s3express::consensus::{LocalOnlyReplicator, ZonalCommitLog, ZonalConsensusMode};
use rustfs_s3express::control::{
    claims_s3_control_request, claims_s3_control_request_with_context, parse_access_point_policy_xml,
    parse_access_point_scope_xml, parse_create_access_point_xml, parse_s3_control_route, parse_tag_resource_xml,
};
use rustfs_s3express::encryption::{DirectoryBucketEncryptionConfig, DirectorySseAlgorithm, validate_bucket_encryption_update};
use rustfs_s3express::naming::{
    parse_directory_bucket_az, parse_rename_source, validate_client_token, validate_directory_access_point_name,
    validate_directory_bucket_name, validate_directory_list_params,
};
use rustfs_s3express::session::{IssueSessionRequest, SealedTokenAad, SessionEncryptionSpec, SessionManager, SessionMode};
use rustfs_s3express::state::{ObjectConditions, PhysicalSegmentRef, ZonalCommand, ZonalStateMachine};
use rustfs_s3express::zones::{PoolIdentityRecord, ZoneTopologyRegistry};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;
use uuid::Uuid;

/// `FUZZ-03a`: Fuzzes directory bucket naming, access point aliases, `RUSTFS_ZONES` parsing,
/// pool UUID/AZ conflict detection, and lifetime-immutable KMS key binding.
pub fn fuzz_express_binding(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    let _ = validate_directory_bucket_name(&text);
    let _ = parse_directory_bucket_az(&text);
    let _ = validate_directory_access_point_name(&text, None);
    let _ = ZoneTopologyRegistry::parse_zones_env(&text, (data.first().copied().unwrap_or(1) % 8 + 1) as usize);

    // Fuzz pre-auth S3 Control route disambiguation and streaming XML parsers
    let _ = claims_s3_control_request(&text);
    let _ = claims_s3_control_request_with_context(
        &text,
        Some(&text),
        data.first().is_some_and(|b| b & 1 == 1),
        Some(&text),
        Some(&text),
    );
    for method in [http::Method::GET, http::Method::PUT, http::Method::POST, http::Method::DELETE] {
        let _ = parse_s3_control_route(&method, &text, Some(&text));
        let prefixed = format!("/v20180820/accesspoint/{text}");
        let _ = parse_s3_control_route(&method, &prefixed, Some(&text));
        let tags_path = format!("/v20180820/tags/{text}");
        let _ = parse_s3_control_route(&method, &tags_path, Some(&text));
    }
    let _ = parse_create_access_point_xml(data);
    let _ = parse_access_point_policy_xml(data);
    let _ = parse_access_point_scope_xml(data);
    let _ = parse_tag_resource_xml(data);

    // Mutate pool AZ conflict & KMS binding immutability
    let cluster_id = Uuid::from_u128(0x1122_3344_5566_7788_99aa_bbcc_ddee_ff01);
    let pool_id = Uuid::from_u128(0x1122_3344_5566_7788_99aa_bbcc_ddee_ff02);
    let mut reg = ZoneTopologyRegistry {
        cluster_id,
        ..Default::default()
    };
    let _ = reg.register_pool(PoolIdentityRecord {
        cluster_id,
        pool_uuid: pool_id,
        pool_index: 0,
        zone_id: Some("use1-az4".into()),
        member_digest: "digest-a".into(),
        topology_epoch: 1,
        format_version: 1,
        decommissioned: false,
        available_bytes: Some(1024),
    });
    // Conflicting AZ for same pool UUID MUST ALWAYS fail!
    let conflict = reg.register_pool(PoolIdentityRecord {
        cluster_id,
        pool_uuid: pool_id,
        pool_index: 0,
        zone_id: Some("use1-az5".into()),
        member_digest: "digest-a".into(),
        topology_epoch: 2,
        format_version: 1,
        decommissioned: false,
        available_bytes: Some(1024),
    });
    assert!(conflict.is_err(), "conflicting AZ on same pool UUID must be rejected");

    // KMS key binding immutability across arbitrary fuzzed candidate key strings
    let bound = "arn:aws:kms:us-east-1:111122223333:key/11111111-1111-1111-1111-111111111111";
    let candidate = text.chars().take(128).collect::<String>();
    let cfg = DirectoryBucketEncryptionConfig {
        algorithm: DirectorySseAlgorithm::AwsKms,
        kms_master_key_id: Some(candidate.clone()),
        bucket_key_enabled: true,
        version: 2,
    };
    let res = validate_bucket_encryption_update(Some(bound), &cfg);
    if candidate.trim() != bound {
        assert!(res.is_err(), "changing bound KMS key must always fail");
    }
}

/// `FUZZ-03b`: Fuzzes sealed AES-256-GCM session tokens: tampered bytes, wrong bucket instance,
/// wrong AZ, expired timestamp, clock rollback, and revoked principal MUST NEVER verify.
pub fn fuzz_express_session(data: &[u8]) {
    let cluster_id = Uuid::from_u128(0xAAAA_BBBB_CCCC_DDDD_0001);
    let inst1 = Uuid::from_u128(0xAAAA_BBBB_CCCC_DDDD_0002);
    let inst2 = Uuid::from_u128(0xAAAA_BBBB_CCCC_DDDD_0003);
    let master = SessionManager::derive_key(cluster_id, b"fuzz-seed-key", 1);
    let mgr = SessionManager::new(cluster_id, master);
    let now = 1_800_000_000i64;

    let aad1 = SealedTokenAad {
        cluster_id,
        account_id: "111122223333".into(),
        region: "us-east-1".into(),
        bucket_instance_id: inst1,
        zone_id: "use1-az4".into(),
        access_point_alias: None,
    };
    let aad2 = SealedTokenAad {
        bucket_instance_id: inst2,
        ..aad1.clone()
    };
    let aad_ap = SealedTokenAad {
        access_point_alias: Some("ap--use1-az4--xa-s3".into()),
        ..aad1.clone()
    };

    // Arbitrary untrusted token bytes must never panic or verify
    let untrusted = String::from_utf8_lossy(data);
    assert!(mgr.verify(&untrusted, None, &aad1, Some(now)).is_err());
    assert!(mgr.verify_for_gateway_auth(&untrusted, None, &aad1, Some(now)).is_err());

    let issued = mgr
        .issue(IssueSessionRequest {
            parent_principal: "fuzz-user".into(),
            parent_user: Some("fuzz-parent".into()),
            parent_is_root: false,
            parent_groups: None,
            parent_claims: None,
            parent_expiration_unix: Some(now + 60),
            account_id: "111122223333".into(),
            region: "us-east-1".into(),
            bucket_name: "b--use1-az4--x-s3".into(),
            bucket_instance_id: inst1,
            zone_id: "use1-az4".into(),
            access_point_alias: None,
            scope_version: 0,
            mode: if data.first().copied().unwrap_or(0) % 2 == 0 {
                SessionMode::ReadOnly
            } else {
                SessionMode::ReadWrite
            },
            encryption: SessionEncryptionSpec::default(),
            policy_epoch: 1,
            now_unix: now,
            ttl_secs: None,
        })
        .expect("issue session");

    // Cross-instance and cross-AP MUST fail on both live verify and gateway-auth verify
    assert!(
        mgr.verify(&issued.session_token, Some(&issued.access_key_id), &aad2, Some(now + 5))
            .is_err()
    );
    assert!(
        mgr.verify(&issued.session_token, Some(&issued.access_key_id), &aad_ap, Some(now + 5))
            .is_err()
    );
    assert!(
        mgr.verify_for_gateway_auth(&issued.session_token, Some(&issued.access_key_id), &aad2, Some(now + 5))
            .is_err()
    );

    // Mutating any byte in sealed token MUST fail
    if !data.is_empty() {
        let mut mutated = issued.session_token.as_bytes().to_vec();
        let idx = (data[0] as usize) % mutated.len();
        mutated[idx] = if mutated[idx] == b'A' { b'B' } else { b'A' };
        let mutated_str = String::from_utf8_lossy(&mutated);
        if mutated_str != issued.session_token {
            assert!(
                mgr.verify(&mutated_str, Some(&issued.access_key_id), &aad1, Some(now + 5))
                    .is_err()
            );
        }
    }

    // Key rotation: valid during grace window, rejected after grace window even via verify_for_gateway_auth
    let new_key = SessionManager::derive_key(cluster_id, b"fuzz-seed-key-2", 2);
    let _ = mgr.rotate_key(new_key, 70, now); // old key valid until now + 70
    assert!(
        mgr.verify(&issued.session_token, Some(&issued.access_key_id), &aad1, Some(now + 20))
            .is_ok()
    );

    // Expired-only token (expires at now + 60, key grace until now + 70) passes verify_for_gateway_auth at now + 65
    assert!(
        mgr.verify(&issued.session_token, Some(&issued.access_key_id), &aad1, Some(now + 65))
            .is_err()
    );
    assert!(
        mgr.verify_for_gateway_auth(&issued.session_token, Some(&issued.access_key_id), &aad1, Some(now + 65))
            .is_ok()
    );
    // Clock rollback to now + 20 MUST NOT re-validate expired token
    assert!(
        mgr.verify(&issued.session_token, Some(&issued.access_key_id), &aad1, Some(now + 20))
            .is_err()
    );
    // After key grace window (now + 75), verify_for_gateway_auth MUST reject with InvalidToken
    assert!(
        mgr.verify_for_gateway_auth(&issued.session_token, Some(&issued.access_key_id), &aad1, Some(now + 75))
            .is_err()
    );

    // Implausible NTP forward spike + step-back + watermark refresh must never brick issuance
    mgr.confirm_revocation_watermark(None, now + 3600).expect("spike watermark");
    mgr.confirm_revocation_watermark(None, now + 80).expect("corrected watermark");

    // Revoking parent user MUST invalidate newly issued session immediately
    let issued2 = mgr
        .issue(IssueSessionRequest {
            parent_principal: "fuzz-user".into(),
            parent_user: Some("fuzz-parent".into()),
            parent_is_root: false,
            parent_groups: None,
            parent_claims: None,
            parent_expiration_unix: None,
            account_id: "111122223333".into(),
            region: "us-east-1".into(),
            bucket_name: "b--use1-az4--x-s3".into(),
            bucket_instance_id: inst1,
            zone_id: "use1-az4".into(),
            access_point_alias: None,
            scope_version: 0,
            mode: SessionMode::ReadWrite,
            encryption: SessionEncryptionSpec::default(),
            policy_epoch: 1,
            now_unix: now + 80,
            ttl_secs: None,
        })
        .expect("issue session 2");
    assert!(
        mgr.verify(&issued2.session_token, Some(&issued2.access_key_id), &aad1, Some(now + 85))
            .is_ok()
    );
    mgr.revoke_principal("fuzz-parent");
    assert!(
        mgr.verify(&issued2.session_token, Some(&issued2.access_key_id), &aad1, Some(now + 86))
            .is_err()
    );
    assert!(
        mgr.verify_for_gateway_auth(&issued2.session_token, Some(&issued2.access_key_id), &aad1, Some(now + 86))
            .is_err()
    );
}

/// `FUZZ-04a`: Differential property fuzzer for AppendObject offsets and CRC32/CRC32C/CRC64NVME
/// incremental checksum combining vs independent full-object model.
pub fn fuzz_express_append_meta(data: &[u8]) {
    let mut sm = ZonalStateMachine::default();
    let pool = Uuid::from_u128(0x101);
    let inst = Uuid::from_u128(0x102);
    let bkt = "fuzz--use1-az4--x-s3".to_owned();
    let _ = sm.apply(
        1,
        ZonalCommand::CreateDirectoryBucket {
            bucket_name: bkt.clone(),
            bucket_instance_id: inst,
            account_id: "111".into(),
            region: "us-east-1".into(),
            zone_id: "use1-az4".into(),
            primary_pool_uuid: pool,
            allowed_pool_uuids: vec![pool],
            topology_epoch: 1,
            tags: BTreeMap::new(),
            now_unix: 100,
        },
    );

    let alg = match data.first().copied().unwrap_or(0) % 3 {
        0 => ExpressChecksumAlgorithm::Crc32,
        1 => ExpressChecksumAlgorithm::Crc32c,
        _ => ExpressChecksumAlgorithm::Crc64Nvme,
    };

    let mut model_bytes = Vec::new();
    for (seq, chunk) in (2u64..).zip(data.chunks(17).take(12)) {
        let off = model_bytes.len() as u64;
        let seg = PhysicalSegmentRef {
            segment_id: 0,
            attempt_id: Uuid::new_v4(),
            pool_uuid: pool,
            set_idx: 0,
            physical_key: format!("seg-{seq}"),
            layout_gen: 1,
            offset_in_object: off,
            plain_len: chunk.len() as u64,
            sha256_hex: Sha256::digest(chunk).iter().map(|b| format!("{b:02x}")).collect(),
            encryption: None,
            inline_bytes: Some(chunk.to_vec()),
        };
        let cs_raw = alg.compute_raw(chunk);
        let res = sm.apply(
            seq,
            ZonalCommand::PutObjectOrAppend {
                bucket_name: bkt.clone(),
                bucket_instance_id: inst,
                object_id: Uuid::from_u128(42),
                key: "k".into(),
                write_offset_bytes: Some(off),
                expected_conditions: ObjectConditions::default(),
                new_segment: seg,
                content_type: "application/octet-stream".into(),
                user_metadata: BTreeMap::new(),
                encryption_algorithm: DirectorySseAlgorithm::Aes256,
                kms_key_id: None,
                bucket_key_enabled: false,
                checksum_algorithm: Some(alg),
                checksum_type: Some(ExpressChecksumType::FullObject),
                segment_checksum_raw: Some(cs_raw),
                segment_precomputed_crcs: None,
                promoted_base_segment: None,
                now_unix: 100 + seq as i64,
            },
        );
        assert!(res.is_ok(), "valid append at exact offset must succeed");
        model_bytes.extend_from_slice(chunk);
    }

    if let Some(obj) = sm.buckets.get(&bkt).and_then(|b| b.objects.get("k")) {
        assert_eq!(obj.logical_size, model_bytes.len() as u64);
        if let Some(ref cs) = obj.checksum {
            assert_eq!(cs.raw_digest, alg.compute_raw(&model_bytes));
        }
    }

    // Exercise checksum parser with raw bytes
    let _ = ObjectChecksumState::new_single(alg, ExpressChecksumType::FullObject, data.to_vec());
}

/// `FUZZ-04b`: Fuzzes RenameObject source parsing, ClientToken validation, atomic double-key
/// transition + idempotent replay, and torn WAL recovery.
pub fn fuzz_express_rename_journal(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    let _ = parse_rename_source(&text, "bkt--use1-az4--x-s3");
    let _ = validate_client_token(&text);

    // Exercise live ZonalStateMachine RenameObject + ClientToken idempotency + conflict rejection
    let mut sm = ZonalStateMachine::default();
    let pool = Uuid::from_u128(0x301);
    let inst = Uuid::from_u128(0x302);
    let bkt = "ren--use1-az4--x-s3".to_owned();
    let _ = sm.apply(
        1,
        ZonalCommand::CreateDirectoryBucket {
            bucket_name: bkt.clone(),
            bucket_instance_id: inst,
            account_id: "111".into(),
            region: "us-east-1".into(),
            zone_id: "use1-az4".into(),
            primary_pool_uuid: pool,
            allowed_pool_uuids: vec![pool],
            topology_epoch: 1,
            tags: BTreeMap::new(),
            now_unix: 100,
        },
    );
    let src_key = format!("src/{}", data.first().copied().unwrap_or(0));
    let dst_key = format!("dst/{}", data.get(1).copied().unwrap_or(1));
    let payload = &data[..data.len().min(64)];
    let _ = sm.apply(
        2,
        ZonalCommand::PutObjectOrAppend {
            bucket_name: bkt.clone(),
            bucket_instance_id: inst,
            object_id: Uuid::from_u128(99),
            key: src_key.clone(),
            write_offset_bytes: None,
            expected_conditions: ObjectConditions::default(),
            new_segment: PhysicalSegmentRef {
                segment_id: 0,
                attempt_id: Uuid::from_u128(100),
                pool_uuid: pool,
                set_idx: 0,
                physical_key: "seg-0".into(),
                layout_gen: 1,
                offset_in_object: 0,
                plain_len: payload.len() as u64,
                sha256_hex: Sha256::digest(payload).iter().map(|b| format!("{b:02x}")).collect(),
                encryption: None,
                inline_bytes: None,
            },
            content_type: "application/octet-stream".into(),
            user_metadata: BTreeMap::new(),
            encryption_algorithm: DirectorySseAlgorithm::Aes256,
            kms_key_id: None,
            bucket_key_enabled: false,
            checksum_algorithm: None,
            checksum_type: None,
            segment_checksum_raw: None,
            segment_precomputed_crcs: None,
            promoted_base_segment: None,
            now_unix: 101,
        },
    );
    let tok = Some("tok-fuzz-0001".to_owned());
    let r1 = sm.apply(
        3,
        ZonalCommand::RenameObject {
            tx_id: Uuid::from_u128(501),
            bucket_name: bkt.clone(),
            bucket_instance_id: inst,
            principal: "fuzz-user".into(),
            source_key: src_key.clone(),
            dest_key: dst_key.clone(),
            source_conditions: ObjectConditions::default(),
            dest_conditions: ObjectConditions::default(),
            client_token: tok.clone(),
            now_unix: 102,
        },
    );
    assert!(r1.is_ok(), "valid rename must succeed");
    // Exact idempotent replay MUST succeed
    let r2 = sm.apply(
        4,
        ZonalCommand::RenameObject {
            tx_id: Uuid::from_u128(502),
            bucket_name: bkt.clone(),
            bucket_instance_id: inst,
            principal: "fuzz-user".into(),
            source_key: src_key.clone(),
            dest_key: dst_key.clone(),
            source_conditions: ObjectConditions::default(),
            dest_conditions: ObjectConditions::default(),
            client_token: tok.clone(),
            now_unix: 103,
        },
    );
    assert!(r2.is_ok(), "idempotent rename replay must succeed");
    // Reusing same ClientToken with different destination MUST fail
    let r3 = sm.apply(
        5,
        ZonalCommand::RenameObject {
            tx_id: Uuid::from_u128(503),
            bucket_name: bkt.clone(),
            bucket_instance_id: inst,
            principal: "fuzz-user".into(),
            source_key: src_key,
            dest_key: format!("{dst_key}-conflict"),
            source_conditions: ObjectConditions::default(),
            dest_conditions: ObjectConditions::default(),
            client_token: tok,
            now_unix: 104,
        },
    );
    assert!(r3.is_err(), "conflicting ClientToken reuse must fail");

    // Fuzz torn WAL bytes on in-memory temp recovery (must never panic)
    if let Ok(dir) = tempfile::tempdir() {
        let wal = dir.path().join("zonal_commit.wal");
        let _ = std::fs::write(&wal, data);
        let res = ZonalCommitLog::open(dir.path(), ZonalConsensusMode::SingleNodeFunctional, Arc::new(LocalOnlyReplicator));
        assert!(
            res.is_ok(),
            "WAL recovery must cleanly truncate torn/arbitrary tail bytes without panicking"
        );
    }
}

/// `FUZZ-04c`: Fuzzes directory bucket `ListObjectsV2` parameter validation and HMAC continuation
/// token verification (cross-bucket and tampered cursors must always be rejected).
pub fn fuzz_express_listing(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    let _ = validate_directory_list_params(Some(&text), Some(&text), None);
    let _ = validate_directory_list_params(Some("/"), Some(&text), Some(&text));

    let mut sm = ZonalStateMachine::default();
    let pool = Uuid::from_u128(0x201);
    let inst = Uuid::from_u128(0x202);
    let bkt = "list--use1-az4--x-s3".to_owned();
    let _ = sm.apply(
        1,
        ZonalCommand::CreateDirectoryBucket {
            bucket_name: bkt.clone(),
            bucket_instance_id: inst,
            account_id: "111".into(),
            region: "us-east-1".into(),
            zone_id: "use1-az4".into(),
            primary_pool_uuid: pool,
            allowed_pool_uuids: vec![pool],
            topology_epoch: 1,
            tags: BTreeMap::new(),
            now_unix: 100,
        },
    );

    // Populate keys across nested directories so pagination, CommonPrefixes, and HMAC cursors are exercised
    for (i, b) in data.iter().take(6).enumerate() {
        let key = format!("dir{}/item-{i}", b % 3);
        let _ = sm.apply(
            2 + i as u64,
            ZonalCommand::PutObjectOrAppend {
                bucket_name: bkt.clone(),
                bucket_instance_id: inst,
                object_id: Uuid::from_u128(200 + i as u128),
                key,
                write_offset_bytes: None,
                expected_conditions: ObjectConditions::default(),
                new_segment: PhysicalSegmentRef {
                    segment_id: 0,
                    attempt_id: Uuid::from_u128(300 + i as u128),
                    pool_uuid: pool,
                    set_idx: 0,
                    physical_key: format!("seg-{i}"),
                    layout_gen: 1,
                    offset_in_object: 0,
                    plain_len: 1,
                    sha256_hex: Sha256::digest([*b]).iter().map(|x| format!("{x:02x}")).collect(),
                    encryption: None,
                    inline_bytes: None,
                },
                content_type: "application/octet-stream".into(),
                user_metadata: BTreeMap::new(),
                encryption_algorithm: DirectorySseAlgorithm::Aes256,
                kms_key_id: None,
                bucket_key_enabled: false,
                checksum_algorithm: None,
                checksum_type: None,
                segment_checksum_raw: None,
                segment_precomputed_crcs: None,
                promoted_base_segment: None,
                now_unix: 100 + i as i64,
            },
        );
    }

    let mac_key = [42u8; 32];
    if let Ok(page1) = sm.list_objects_v2(&bkt, Some("/"), None, None, None, 1, None, &mac_key, 200)
        && let Some(ref token) = page1.next_continuation_token
    {
        assert!(
            sm.list_objects_v2(&bkt, Some("/"), None, None, Some(token), 1, None, &mac_key, 201)
                .is_ok()
        );
        // Tampered HMAC cursor must fail
        let mut tampered = token.as_bytes().to_vec();
        tampered[0] = if tampered[0] == b'A' { b'B' } else { b'A' };
        let tampered_str = String::from_utf8_lossy(&tampered);
        if tampered_str != *token {
            assert!(
                sm.list_objects_v2(&bkt, Some("/"), None, None, Some(&tampered_str), 1, None, &mac_key, 201)
                    .is_err()
            );
        }
    }
    if !text.is_empty() {
        // Untrusted continuation token MUST fail verification cleanly (never panic or leak)
        assert!(
            sm.list_objects_v2(&bkt, Some("/"), None, None, Some(&text), 10, None, &mac_key, 200)
                .is_err()
        );
    }
}
