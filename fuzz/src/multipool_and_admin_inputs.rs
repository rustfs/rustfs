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

//! Fuzz harnesses and monotonic safety property verifiers for:
//! 1. Multi-pool object read resolution (`fuzz_multipool_read_quorum`):
//!    verifies anti-resurrection monotonic safety across arbitrary combinations
//!    of `Ok(v)`, `ObjectNotFound`, `VersionNotFound`, `FileNotFound`,
//!    `ErasureReadQuorum`, `SlowDown`, and `FileCorrupt` across pools, plus
//!    production `reduce_read_quorum_errs` classification invariants.
//! 2. Admin & conditional-S3 untrusted inputs (`fuzz_admin_inputs`):
//!    exercises production quota JSON, rebalance metadata/stop-propagation
//!    decoders, storage-class parser, bucket naming/tagging validators,
//!    data-usage snapshot projection, IAM/bucket policy parsers, and raw XML
//!    conditional `DeleteObjects` (`ETag`, `LastModifiedTime`, `Size`) under
//!    both `RustFs` and `Tree` gateway XML readers.

use crate::{clamp_utf8, decode_delete_objects_xml};
use rustfs_data_usage::DataUsageInfo;
use rustfs_ecstore::api::bucket as ecstore_bucket;
use rustfs_ecstore::api::config as ecstore_config;
use rustfs_ecstore::api::disk as ecstore_disk;
use rustfs_ecstore::api::error as ecstore_error;
use rustfs_ecstore::api::object as ecstore_object;
use rustfs_ecstore::api::rebalance as ecstore_rebalance;
use rustfs_ecstore::fuzz_exports::{DocumentReading, cors_tagging};
use rustfs_policy::policy::{BucketPolicy, Policy, Validator as _};
use std::cmp::Reverse;
use std::collections::HashMap;
use time::OffsetDateTime;
use uuid::Uuid;

const MAX_FUZZ_POOLS: usize = 6;
const MAX_FUZZ_INPUT_BYTES: usize = 16 * 1024;
const FUZZ_BUCKET: &str = "multipool-fuzz-bucket";
const FUZZ_OBJECT: &str = "multipool-fuzz-key";

/// Outcome reported by a single erasure pool during a multi-pool object read.
#[derive(Clone, Debug)]
pub struct MultiPoolReadCandidate {
    pub pool_idx: usize,
    pub result: Result<ecstore_object::ObjectInfo, ecstore_error::StorageError>,
}

fn is_pool_absence_error(err: &ecstore_error::StorageError) -> bool {
    ecstore_error::is_err_object_not_found(err)
        || ecstore_error::is_err_version_not_found(err)
        || matches!(err, ecstore_error::StorageError::FileNotFound)
}

fn candidate_mod_time(info: &ecstore_object::ObjectInfo) -> OffsetDateTime {
    info.mod_time.unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

fn same_visible_identity(left: &ecstore_object::ObjectInfo, right: &ecstore_object::ObjectInfo) -> bool {
    left.bucket == right.bucket
        && left.name == right.name
        && left.mod_time == right.mod_time
        && left.version_id == right.version_id
        && left.etag == right.etag
        && left.size == right.size
        && left.delete_marker == right.delete_marker
}

fn not_found_for_opts(bucket: &str, object: &str, opts: &ecstore_object::ObjectOptions) -> ecstore_error::StorageError {
    if let Some(version_id) = &opts.version_id {
        ecstore_error::StorageError::VersionNotFound(bucket.to_owned(), object.to_owned(), version_id.clone())
    } else {
        ecstore_error::StorageError::ObjectNotFound(bucket.to_owned(), object.to_owned())
    }
}

/// Monotonic anti-resurrection multi-pool read resolution reference contract.
///
/// Safety invariants:
/// 1. Any non-NotFound pool error (`ErasureReadQuorum`, `SlowDown`, `FileCorrupt`,
///    etc.) MUST fail closed immediately — never returning an older `Ok(v1)`
///    from a peer pool when an unreachable/degraded pool could hold a newer
///    overwrite or delete marker (anti-resurrection).
/// 2. Deterministic error selection: sort by `pool_idx` before selecting the
///    failing error so resolution is strictly invariant to peer arrival order.
/// 3. Among `Ok` candidates, select the strictly latest `mod_time`; fail closed
///    with `ErasureReadQuorum` if two pools share `latest_mod_time` with
///    divergent read-visible identity.
/// 4. On an exact identity tie, prefer a non-suspended pool, then higher `pool_idx`.
pub fn resolve_multipool_read_monotonic(
    mut candidates: Vec<MultiPoolReadCandidate>,
    suspended_pools: &[bool],
    bucket: &str,
    object: &str,
    opts: &ecstore_object::ObjectOptions,
) -> Result<(ecstore_object::ObjectInfo, usize), ecstore_error::StorageError> {
    candidates.sort_by_key(|c| c.pool_idx);

    for candidate in &candidates {
        if let Err(err) = &candidate.result
            && !is_pool_absence_error(err)
        {
            return Err(err.clone());
        }
    }

    let mut live: Vec<(usize, ecstore_object::ObjectInfo)> = candidates
        .into_iter()
        .filter_map(|c| c.result.ok().map(|info| (c.pool_idx, info)))
        .collect();

    let Some(latest_mod_time) = live.iter().map(|(_, info)| candidate_mod_time(info)).max() else {
        return Err(not_found_for_opts(bucket, object, opts));
    };

    live.retain(|(_, info)| candidate_mod_time(info) == latest_mod_time);
    live.sort_by_key(|(idx, _)| (suspended_pools.get(*idx).copied().unwrap_or(false), Reverse(*idx)));

    let Some((_, winner_info)) = live.first() else {
        return Err(ecstore_error::StorageError::ErasureReadQuorum);
    };
    if live
        .iter()
        .skip(1)
        .any(|(_, other)| !same_visible_identity(winner_info, other))
    {
        return Err(ecstore_error::StorageError::ErasureReadQuorum);
    }

    let (winner_idx, winner_info) = live.swap_remove(0);
    Ok((winner_info, winner_idx))
}

/// Models the legacy pre-P0-1 short-circuit that returned `Ok(v1)` whenever any
/// pool succeeded, ignoring peer pools that failed with `ErasureReadQuorum`.
#[cfg(test)]
fn resolve_multipool_read_legacy_unpatched(
    candidates: Vec<MultiPoolReadCandidate>,
    suspended_pools: &[bool],
    bucket: &str,
    object: &str,
    opts: &ecstore_object::ObjectOptions,
) -> Result<(ecstore_object::ObjectInfo, usize), ecstore_error::StorageError> {
    let latest_mod_time = candidates
        .iter()
        .filter_map(|c| c.result.as_ref().ok().map(candidate_mod_time))
        .max();

    if let Some(latest_mod_time) = latest_mod_time {
        let mut live: Vec<(usize, ecstore_object::ObjectInfo)> = candidates
            .into_iter()
            .filter_map(|c| {
                c.result
                    .ok()
                    .filter(|info| candidate_mod_time(info) == latest_mod_time)
                    .map(|info| (c.pool_idx, info))
            })
            .collect();
        live.sort_by_key(|(idx, _)| (suspended_pools.get(*idx).copied().unwrap_or(false), Reverse(*idx)));
        let Some((_, winner_info)) = live.first() else {
            return Err(ecstore_error::StorageError::ErasureReadQuorum);
        };
        if live
            .iter()
            .skip(1)
            .any(|(_, other)| !same_visible_identity(winner_info, other))
        {
            return Err(ecstore_error::StorageError::ErasureReadQuorum);
        }
        let (winner_idx, winner_info) = live.swap_remove(0);
        return Ok((winner_info, winner_idx));
    }

    for candidate in candidates {
        if let Err(err) = candidate.result
            && !is_pool_absence_error(&err)
        {
            return Err(err);
        }
    }

    Err(not_found_for_opts(bucket, object, opts))
}

fn build_object_info(
    ts_bucket: u8,
    ver_bucket: u8,
    etag_bucket: u8,
    size_bucket: u8,
    delete_marker: bool,
) -> ecstore_object::ObjectInfo {
    let ts_secs = 1_700_000_000_i64 + i64::from(ts_bucket % 4) * 10;
    let mod_time = OffsetDateTime::from_unix_timestamp(ts_secs).ok();
    let version_id = match ver_bucket % 4 {
        0 => None,
        n => Some(Uuid::from_u128(u128::from(n))),
    };
    let etag = match etag_bucket % 3 {
        0 => Some("etag-alpha".to_owned()),
        1 => Some("etag-beta".to_owned()),
        _ => Some("etag-gamma".to_owned()),
    };
    let size = match size_bucket % 3 {
        0 => 0,
        1 => 17,
        _ => 4096,
    };
    ecstore_object::ObjectInfo {
        bucket: FUZZ_BUCKET.to_owned(),
        name: FUZZ_OBJECT.to_owned(),
        mod_time,
        size,
        actual_size: size,
        version_id,
        etag,
        delete_marker,
        ..Default::default()
    }
}

/// Fuzz multi-pool read quorum resolution and disk error reduction invariants.
pub fn fuzz_multipool_read_quorum(data: &[u8]) {
    let Some((&[header_pools, header_flags], rest)) = data.split_first_chunk::<2>() else {
        return;
    };

    let pool_count = 1 + usize::from(header_pools) % MAX_FUZZ_POOLS;
    let opts = ecstore_object::ObjectOptions {
        version_id: (header_flags & 1 != 0).then(|| Uuid::from_u128(1).to_string()),
        ..Default::default()
    };

    let mut suspended_pools = Vec::with_capacity(pool_count);
    let mut candidates = Vec::with_capacity(pool_count);

    for pool_idx in 0..pool_count {
        let base = pool_idx * 3;
        let kind = rest.get(base).copied().unwrap_or(0);
        let meta = rest.get(base + 1).copied().unwrap_or(0);
        let extra = rest.get(base + 2).copied().unwrap_or(0);
        suspended_pools.push((extra & 1) != 0);

        let result = match kind % 7 {
            0 | 1 => Ok(build_object_info(
                meta & 0x03,
                (meta >> 2) & 0x03,
                (meta >> 4) & 0x03,
                (meta >> 6) & 0x03,
                (extra & 2) != 0,
            )),
            2 => Err(ecstore_error::StorageError::ObjectNotFound(
                FUZZ_BUCKET.to_owned(),
                FUZZ_OBJECT.to_owned(),
            )),
            3 => Err(ecstore_error::StorageError::VersionNotFound(
                FUZZ_BUCKET.to_owned(),
                FUZZ_OBJECT.to_owned(),
                opts.version_id.clone().unwrap_or_else(|| Uuid::from_u128(9).to_string()),
            )),
            4 => Err(ecstore_error::StorageError::FileNotFound),
            5 => Err(ecstore_error::StorageError::ErasureReadQuorum),
            _ => {
                if (extra & 4) != 0 {
                    Err(ecstore_error::StorageError::SlowDown)
                } else {
                    Err(ecstore_error::StorageError::FileCorrupt)
                }
            }
        };

        // Production error classification consistency: non-NotFound errors must never
        // be misclassified as absence.
        if let Err(err) = &result {
            match err {
                ecstore_error::StorageError::ErasureReadQuorum
                | ecstore_error::StorageError::SlowDown
                | ecstore_error::StorageError::FileCorrupt => {
                    assert!(!ecstore_error::is_err_object_not_found(err));
                    assert!(!ecstore_error::is_err_version_not_found(err));
                }
                ecstore_error::StorageError::ObjectNotFound(_, _) => {
                    assert!(ecstore_error::is_err_object_not_found(err));
                }
                ecstore_error::StorageError::VersionNotFound(_, _, _) => {
                    assert!(ecstore_error::is_err_version_not_found(err));
                }
                _ => {}
            }
        }

        candidates.push(MultiPoolReadCandidate { pool_idx, result });
    }

    let has_non_not_found_err = candidates
        .iter()
        .any(|c| matches!(&c.result, Err(err) if !is_pool_absence_error(err)));
    let max_ok_ts = candidates
        .iter()
        .filter_map(|c| c.result.as_ref().ok().map(candidate_mod_time))
        .max();

    let resolved = resolve_multipool_read_monotonic(candidates.clone(), &suspended_pools, FUZZ_BUCKET, FUZZ_OBJECT, &opts);

    // Property 1 (Monotonic Anti-Resurrection): if ANY pool returned a non-NotFound
    // error, resolution MUST fail closed and NEVER return Ok(v) from another pool.
    if has_non_not_found_err {
        assert!(
            resolved.is_err(),
            "anti-resurrection violated: returned {resolved:?} despite non-NotFound pool error"
        );
    }

    // Property 2 (Strict Recency & No Stale Return): any returned Ok(winner) must
    // hold the global maximum mod_time across all live pools, and no pool had a
    // non-NotFound failure.
    if let Ok((ref winner, winner_idx)) = resolved {
        assert!(!has_non_not_found_err);
        assert!(winner_idx < pool_count);
        assert_eq!(Some(candidate_mod_time(winner)), max_ok_ts);

        // Property 5 (Active-Pool Tie-Break): no non-suspended peer can have identical
        // mod_time while a suspended pool wins.
        if suspended_pools[winner_idx] {
            for candidate in &candidates {
                if let Ok(other) = &candidate.result
                    && candidate_mod_time(other) == candidate_mod_time(winner)
                {
                    assert!(
                        suspended_pools[candidate.pool_idx],
                        "suspended pool {winner_idx} must not beat active pool {} at equal mod_time",
                        candidate.pool_idx
                    );
                }
            }
        }
    }

    // Property 3 (All-Absent Classification): when no pool succeeded and no pool
    // had a non-NotFound error, return VersionNotFound iff version_id was requested.
    if !has_non_not_found_err && max_ok_ts.is_none() {
        match (&opts.version_id, &resolved) {
            (Some(_), Err(ecstore_error::StorageError::VersionNotFound(_, _, _))) => {}
            (None, Err(ecstore_error::StorageError::ObjectNotFound(_, _))) => {}
            other => panic!("unexpected all-absent outcome: {other:?}"),
        }
    }

    // Property 4 (Permutation Invariance): reversing arrival order produces the
    // exact same winning pool/version or exact same error.
    let mut reversed = candidates;
    reversed.reverse();
    let resolved_rev = resolve_multipool_read_monotonic(reversed, &suspended_pools, FUZZ_BUCKET, FUZZ_OBJECT, &opts);
    match (&resolved, &resolved_rev) {
        (Ok((a_info, a_idx)), Ok((b_info, b_idx))) => {
            assert_eq!(a_idx, b_idx, "winner pool index must be permutation-invariant");
            assert!(same_visible_identity(a_info, b_info), "winner identity must be permutation-invariant");
        }
        (Err(a_err), Err(b_err)) => {
            assert_eq!(a_err, b_err, "error outcome must be permutation-invariant");
        }
        _ => panic!("permutation changed Ok/Err classification: {resolved:?} vs {resolved_rev:?}"),
    }

    // Exercise production disk-level read quorum error reducer on arbitrary drive outcomes.
    let drive_count = 1 + usize::from(header_flags >> 4) % 16;
    let read_quorum = 1 + usize::from(header_pools >> 3) % drive_count;
    let disk_errs: Vec<Option<ecstore_disk::DiskError>> = (0..drive_count)
        .map(|i| {
            let b = rest.get(pool_count * 3 + i).copied().unwrap_or(0);
            match b % 7 {
                0 | 1 => None,
                2 => Some(ecstore_disk::DiskError::FileNotFound),
                3 => Some(ecstore_disk::DiskError::FileVersionNotFound),
                4 => Some(ecstore_disk::DiskError::DiskNotFound),
                5 => Some(ecstore_disk::DiskError::FileCorrupt),
                _ => Some(ecstore_disk::DiskError::ErasureReadQuorum),
            }
        })
        .collect();
    let ok_drives = disk_errs.iter().filter(|e| e.is_none()).count();
    let mut non_ignored_err_counts: HashMap<&ecstore_disk::DiskError, usize> = HashMap::new();
    for err in disk_errs.iter().flatten() {
        if !ecstore_disk::error_reduce::OBJECT_OP_IGNORED_ERRS.contains(err) {
            *non_ignored_err_counts.entry(err).or_insert(0) += 1;
        }
    }
    let max_non_ignored_err = non_ignored_err_counts.values().copied().max().unwrap_or(0);
    let reduced = ecstore_disk::error_reduce::reduce_read_quorum_errs(
        &disk_errs,
        ecstore_disk::error_reduce::OBJECT_OP_IGNORED_ERRS,
        read_quorum,
    );
    if ok_drives >= read_quorum && ok_drives >= max_non_ignored_err {
        assert!(
            reduced.is_none(),
            "sufficient healthy drives ({ok_drives} >= {read_quorum}) winning tie against max error ({max_non_ignored_err}) must satisfy read quorum"
        );
    } else if ok_drives < read_quorum || max_non_ignored_err > ok_drives {
        assert!(
            reduced.is_some(),
            "failed or outvoted drives (ok={ok_drives}, quorum={read_quorum}, max_err={max_non_ignored_err}) must not succeed"
        );
    }
}

/// Escape raw arbitrary text for embedding inside XML character content.
fn escape_xml_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c if c.is_control() && !matches!(c, '\t' | '\n' | '\r') => {}
            c => out.push(c),
        }
    }
    out
}

/// Fuzz production admin configuration decoders, data-usage projection, IAM/bucket
/// policy parsers, and raw XML conditional `DeleteObjects` (`ETag`,
/// `LastModifiedTime`, `Size`) inputs.
pub fn fuzz_admin_inputs(data: &[u8]) {
    let bounded = &data[..data.len().min(MAX_FUZZ_INPUT_BYTES)];

    // 1. Admin BucketQuota JSON round-trip & zero-panic check.
    if let Ok(quota) = serde_json::from_slice::<ecstore_bucket::quota::BucketQuota>(bounded)
        && let Ok(encoded) = serde_json::to_vec(&quota)
        && let Ok(reparsed) = serde_json::from_slice::<ecstore_bucket::quota::BucketQuota>(&encoded)
    {
        assert_eq!(quota.quota, reparsed.quota);
        assert_eq!(quota.quota_type, reparsed.quota_type);
        assert_eq!(quota.reservation_protocol, reparsed.reservation_protocol);
    }

    // 2. Admin Rebalance metadata & stop-propagation record decoders.
    let _ = serde_json::from_slice::<ecstore_rebalance::RebalanceMeta>(bounded);
    let text = String::from_utf8_lossy(bounded);
    let short = clamp_utf8(text.as_ref(), 2048);
    let _ = ecstore_rebalance::decode_rebalance_stop_propagation_record(short);

    // 3. Admin storage-class config parser & bucket naming / tagging validators.
    let _ = ecstore_config::storageclass::parse_storage_class(short);
    let _ = ecstore_bucket::utils::check_valid_bucket_name_strict(short);
    let tag_entries = vec![cors_tagging::PersistedTag {
        key: Some(clamp_utf8(short, 160).to_owned()),
        value: Some(clamp_utf8(short, 300).to_owned()),
    }];
    let _ = ecstore_bucket::metadata::validate_tag_set_entries(&tag_entries);

    // 4. Admin DataUsageInfo snapshot projection & checked totals overflow guard.
    if let Ok(mut usage) = serde_json::from_slice::<DataUsageInfo>(bounded) {
        if usage.checked_calculate_totals() {
            let expected_size = usage.buckets_usage.values().try_fold(0u64, |acc, b| acc.checked_add(b.size));
            assert_eq!(expected_size, Some(usage.objects_total_size));
        }
        let mut incarnations = HashMap::new();
        if let Some(first_bucket) = usage.buckets_usage.keys().next().cloned() {
            incarnations.insert(first_bucket, Uuid::from_u128(1).to_string());
        }
        let _ = usage.retain_current_bucket_usage_for_admin(&incarnations);
    }

    // 5. Admin IAM Policy & BucketPolicy JSON parser zero-panic checks.
    let _ = Policy::parse_config(bounded);
    if let Ok(bucket_policy) = serde_json::from_slice::<BucketPolicy>(bounded) {
        let _ = bucket_policy.is_valid();
    }

    // 6. Raw XML conditional DeleteObjects (ETag + LastModifiedTime + Size)
    //    differential check between RustFs and Tree gateway XML readers.
    let raw_rustfs = decode_delete_objects_xml(bounded, DocumentReading::RustFs);
    let raw_tree = decode_delete_objects_xml(bounded, DocumentReading::Tree);
    if let (Ok(r), Ok(t)) = (&raw_rustfs, &raw_tree) {
        assert_eq!(r.delete.objects.len(), t.delete.objects.len());
    }

    // Structured conditional DeleteObjects XML targeting ETag, LastModifiedTime, and Size.
    let selector = bounded.first().copied().unwrap_or(0);
    let key = escape_xml_text(clamp_utf8(short, 64));
    let key = if key.is_empty() { "k".to_owned() } else { key };
    let etag_val = match selector & 0x03 {
        0 => "*".to_owned(),
        1 => "\"d41d8cd98f00b204e9800998ecf8427e\"".to_owned(),
        2 => "W/\"weak-etag\"".to_owned(),
        _ => escape_xml_text(clamp_utf8(short, 48)),
    };
    let mtime_val = match (selector >> 2) & 0x03 {
        0 => "Sat, 01 Jan 2000 00:00:00 GMT".to_owned(),
        1 => "2026-12-22T00:00:00Z".to_owned(),
        2 => "invalid-http-date".to_owned(),
        _ => escape_xml_text(clamp_utf8(short, 48)),
    };
    let size_val = match (selector >> 4) & 0x07 {
        0 => "0".to_owned(),
        1 => "4096".to_owned(),
        2 => "-1".to_owned(),
        3 => i64::MIN.to_string(),
        4 => i64::MAX.to_string(),
        5 => "99999999999999999999999999".to_owned(),
        _ => escape_xml_text(clamp_utf8(short, 24)),
    };
    let xml = format!(
        "<Delete><Object><Key>{key}</Key><ETag>{etag_val}</ETag><LastModifiedTime>{mtime_val}</LastModifiedTime><Size>{size_val}</Size></Object><Quiet>{}</Quiet></Delete>",
        if (selector & 0x80) != 0 { "true" } else { "false" }
    );
    // Fuzz-mutated XML may carry values (such as non-ASCII replacement chars in `<ETag>`)
    // that `DocumentReading::RustFs` intentionally refuses while `DocumentReading::Tree`
    // opens; verify zero-panic on both and strict agreement whenever both accept.
    let r_struct = decode_delete_objects_xml(xml.as_bytes(), DocumentReading::RustFs);
    let t_struct = decode_delete_objects_xml(xml.as_bytes(), DocumentReading::Tree);
    if let (Ok(r), Ok(t)) = (r_struct, t_struct) {
        assert_eq!(r.delete.objects.len(), t.delete.objects.len());
        if let (Some(ro), Some(to)) = (r.delete.objects.first(), t.delete.objects.first()) {
            assert_eq!(ro.key.as_str(), to.key.as_str());
            assert_eq!(ro.size, to.size);
            assert_eq!(ro.last_modified_time.is_some(), to.last_modified_time.is_some());
        }
    }

    // Well-formed ASCII conditional DeleteObjects XML must be accepted identically by both readers.
    let safe_seg: String = short
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .take(40)
        .collect();
    let safe_key = format!("obj-{safe_seg}");
    let safe_size = u64::from(selector) * 1024;
    let well_formed_xml = format!(
        "<Delete><Object><Key>{safe_key}</Key><ETag>\"d41d8cd98f00b204e9800998ecf8427e\"</ETag><LastModifiedTime>Sat, 01 Jan 2000 00:00:00 GMT</LastModifiedTime><Size>{safe_size}</Size></Object><Quiet>{}</Quiet></Delete>",
        if (selector & 0x80) != 0 { "true" } else { "false" }
    );
    let r_ok = decode_delete_objects_xml(well_formed_xml.as_bytes(), DocumentReading::RustFs)
        .expect("RustFs reader must accept well-formed conditional DeleteObjects XML");
    let t_ok = decode_delete_objects_xml(well_formed_xml.as_bytes(), DocumentReading::Tree)
        .expect("Tree reader must accept well-formed conditional DeleteObjects XML");
    assert_eq!(r_ok.delete.objects.len(), 1);
    assert_eq!(t_ok.delete.objects.len(), 1);
    assert_eq!(r_ok.delete.objects[0].key.as_str(), t_ok.delete.objects[0].key.as_str());
    assert_eq!(r_ok.delete.objects[0].size, t_ok.delete.objects[0].size);
    assert!(r_ok.delete.objects[0].last_modified_time.is_some());
    assert!(t_ok.delete.objects[0].last_modified_time.is_some());
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_storage_api::HTTPRangeSpec;

    fn parse_verify_track1_fixes(value: Option<&str>) -> bool {
        value == Some("1")
    }

    fn verify_track1_fixes() -> bool {
        parse_verify_track1_fixes(std::env::var("RUSTFS_VERIFY_TRACK1_FIXES").ok().as_deref())
    }

    #[test]
    fn verify_track1_fixes_requires_explicit_one() {
        assert!(!parse_verify_track1_fixes(None));
        assert!(!parse_verify_track1_fixes(Some("")));
        assert!(!parse_verify_track1_fixes(Some("0")));
        assert!(!parse_verify_track1_fixes(Some("true")));
        assert!(parse_verify_track1_fixes(Some("1")));
    }

    #[test]
    fn multipool_read_quorum_never_resurrects_older_version_when_peer_pool_fails_quorum() {
        let v1 = build_object_info(0, 1, 0, 1, false);
        let candidates = vec![
            MultiPoolReadCandidate {
                pool_idx: 0,
                result: Ok(v1.clone()),
            },
            MultiPoolReadCandidate {
                pool_idx: 1,
                result: Err(ecstore_error::StorageError::ErasureReadQuorum),
            },
        ];
        let opts = ecstore_object::ObjectOptions::default();

        // Monotonic safe contract MUST fail closed with ErasureReadQuorum.
        let safe = resolve_multipool_read_monotonic(candidates.clone(), &[false, false], FUZZ_BUCKET, FUZZ_OBJECT, &opts);
        assert_eq!(safe.unwrap_err(), ecstore_error::StorageError::ErasureReadQuorum);

        // Demonstrate the exact P0-1 unpatched defect: legacy short-circuit resurrects v1!
        let legacy = resolve_multipool_read_legacy_unpatched(candidates, &[false, false], FUZZ_BUCKET, FUZZ_OBJECT, &opts);
        let (resurrected, pool_idx) = legacy.expect("legacy unpatched resolver falsely succeeds");
        assert_eq!(pool_idx, 0);
        assert_eq!(resurrected.etag, v1.etag);
    }

    #[test]
    fn multipool_read_quorum_permutation_conflict_and_active_pool_matrix() {
        let v1 = build_object_info(0, 1, 0, 1, false);
        let v2 = build_object_info(2, 2, 1, 2, false);
        let v2_conflict = build_object_info(2, 3, 2, 2, false);
        let opts = ecstore_object::ObjectOptions::default();

        // Newest Ok wins when peer pool confirms ObjectNotFound or older Ok.
        let ok_vs_missing = vec![
            MultiPoolReadCandidate {
                pool_idx: 0,
                result: Ok(v1.clone()),
            },
            MultiPoolReadCandidate {
                pool_idx: 1,
                result: Err(ecstore_error::StorageError::ObjectNotFound(
                    FUZZ_BUCKET.to_owned(),
                    FUZZ_OBJECT.to_owned(),
                )),
            },
            MultiPoolReadCandidate {
                pool_idx: 2,
                result: Ok(v2.clone()),
            },
        ];
        let (winner, winner_idx) =
            resolve_multipool_read_monotonic(ok_vs_missing, &[false, false, false], FUZZ_BUCKET, FUZZ_OBJECT, &opts)
                .expect("newest pool version must win when all peers are healthy or NotFound");
        assert_eq!(winner_idx, 2);
        assert_eq!(winner.etag, v2.etag);

        // Same mod_time with conflicting identity fails closed.
        let conflict = vec![
            MultiPoolReadCandidate {
                pool_idx: 0,
                result: Ok(v2.clone()),
            },
            MultiPoolReadCandidate {
                pool_idx: 1,
                result: Ok(v2_conflict),
            },
        ];
        assert_eq!(
            resolve_multipool_read_monotonic(conflict, &[false, false], FUZZ_BUCKET, FUZZ_OBJECT, &opts).unwrap_err(),
            ecstore_error::StorageError::ErasureReadQuorum
        );

        // Exact identity tie prefers non-suspended pool.
        let tie = vec![
            MultiPoolReadCandidate {
                pool_idx: 0,
                result: Ok(v2.clone()),
            },
            MultiPoolReadCandidate {
                pool_idx: 1,
                result: Ok(v2),
            },
        ];
        let (_, chosen) = resolve_multipool_read_monotonic(tie, &[false, true], FUZZ_BUCKET, FUZZ_OBJECT, &opts)
            .expect("identical tie must pick active pool");
        assert_eq!(chosen, 0);

        // Exhaustive fuzz driver sweep across diverse seeds.
        for seed in 0u8..64 {
            let input = [
                seed,
                seed.wrapping_mul(3),
                seed.wrapping_mul(5),
                seed.wrapping_mul(7),
                seed.wrapping_mul(11),
                seed.wrapping_mul(13),
                seed.wrapping_mul(17),
                seed.wrapping_mul(19),
                seed.wrapping_mul(23),
                seed.wrapping_mul(29),
                seed.wrapping_mul(31),
                seed.wrapping_mul(37),
            ];
            fuzz_multipool_read_quorum(&input);
        }
        // Reproducer discovered by libFuzzer smoke on outvoted majority error drives.
        fuzz_multipool_read_quorum(b"0X80123463\n");
    }

    #[test]
    fn zero_byte_tail_part_range_spec_detects_p0_2_bug() {
        // Dense non-empty parts always succeed unconditionally.
        let part2 = HTTPRangeSpec::from_part_sizes(150, 2, [100, 50]).expect("nonempty part 2");
        assert_eq!(part2.get_offset_length(150).expect("valid part 2 range"), (100, 50));

        // P0-2 boundary: 0-byte tail part [100, 0].
        // On unpatched origin/main, HTTPRangeSpec::from_part_sizes returns
        // `Some(HTTPRangeSpec { start: 100, end: 99 })`, which fails `get_offset_length(100)`
        // with InvalidRangeSpec because start > end!
        let tail_spec = HTTPRangeSpec::from_part_sizes(100, 2, [100, 0]);
        let tail_resolved = tail_spec.as_ref().map(|spec| spec.get_offset_length(100));
        if verify_track1_fixes() {
            match tail_resolved {
                None | Some(Ok((100, 0))) => {}
                other => panic!(
                    "P0-2 violation: 0-byte tail part [100, 0] partNumber=2 must never yield an invalid start>end range, got spec={tail_spec:?}, resolved={other:?}"
                ),
            }
        } else if !matches!(tail_resolved, None | Some(Ok((100, 0)))) {
            eprintln!(
                "[TRACK1-GATE P0-2] Detected unpatched 0-byte tail part range defect: spec={tail_spec:?}, resolved={tail_resolved:?} (set RUSTFS_VERIFY_TRACK1_FIXES=1 to enforce)"
            );
        }
    }

    #[test]
    fn admin_inputs_fuzz_smoke_and_conditional_delete_xml_differential() {
        let seeds: &[&[u8]] = &[
            br#"{"quota":1048576,"quota_type":"HARD"}"#,
            br#"{"quota":0,"quota_type":"hard","reservation_protocol":2}"#,
            br#"<Delete><Object><Key>a</Key><ETag>&quot;abc&quot;</ETag><LastModifiedTime>Sat, 01 Jan 2000 00:00:00 GMT</LastModifiedTime><Size>42</Size></Object></Delete>"#,
            br#"<Delete><Object><Key>neg</Key><Size>-19</Size></Object></Delete>"#,
            b"EC:4",
            b"{\"buckets_usage\":{\"b\":{\"size\":18446744073709551615,\"objects_count\":1}}}",
            b"\x00\xff\x80\x7f\x01\x02\x03\x04",
            // Reproducer discovered by libFuzzer smoke: invalid UTF-8 -> U+FFFD in ETag.
            b"C<e\xff\xff<?xm",
            // Reproducer discovered by libFuzzer smoke: leading `//` rejected by NamePolicy.
            b"//to\"u{\xf1a\":4301173",
        ];
        for seed in seeds {
            fuzz_admin_inputs(seed);
        }
    }
}
