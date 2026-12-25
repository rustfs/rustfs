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

//! Fuzzing for S3 HTTP Range / preconditions, Tagging query & XML differential parity,
//! 12 BucketConfigXml round-trips, Lifecycle + HourlyLifecycle + Object Lock WORM governance,
//! `rustfs-s3-types` (`Region`, `EventName`, `S3Error`), `rustfs-utils` SWAR/header helpers,
//! and `rustfs-security-governance` matrices.

use std::collections::HashMap;

use arbitrary::Unstructured;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use rustfs_ecstore::api::bucket as ecstore_bucket;
use rustfs_ecstore::api::object as ecstore_object;
use rustfs_ecstore::fuzz_exports::cors_tagging::{PersistedCorsConfiguration, PersistedTagging};
use rustfs_ecstore::fuzz_exports::persistence::{
    PersistedBucketEncryptionConfiguration, PersistedLifecycleConfiguration, PersistedObjectLockConfiguration,
    PersistedPublicAccessBlockConfiguration, PersistedReplicationConfiguration, PersistedVersioningConfiguration,
};
use rustfs_lifecycle::HourlyLifecycleConfiguration;
use rustfs_lifecycle::core::Lifecycle;
use rustfs_lifecycle::object_lock::{is_object_locked, is_object_locked_by_metadata};
use rustfs_s3_types::{EventName, Region, S3Error, S3ErrorCode};
use rustfs_security_governance::{
    AdminActionRef, AdminRouteSpec, ArtifactIntegrityPolicy, ArtifactSourceKind, HttpMethod, PublicRouteKind, RedactionLevel,
    RedactionRule, RouteRiskLevel, validate_admin_route_specs, validate_artifact_integrity_policies, validate_redaction_rules,
};
use rustfs_storage_api::HTTPRangeSpec;
use rustfs_storage_api::object::{DeleteObjectCondition, VersionMarker};
use rustfs_utils::http::header_compat::{force_delete_header, get_header};
use rustfs_utils::http::metadata_compat::{
    eq_slice_ignore_ascii_case, get_str_ref, starts_with_ignore_ascii_case, try_get_consistent_str,
};
use rustfs_utils::obj::extract_user_defined_metadata;
use rustfs_utils::string::{find_ellipses_patterns, match_pattern, match_simple, parse_bool};
use time::{Duration, OffsetDateTime};

const MAX_BYTES: usize = 32 * 1024;

pub fn fuzz_s3_headers_tagging_and_governance(data: &[u8]) {
    let capped = if data.len() > MAX_BYTES { &data[..MAX_BYTES] } else { data };
    let lossy = String::from_utf8_lossy(capped);
    let text = crate::clamp_utf8(&lossy, 2048);

    // 1. `rustfs-s3-types`: Region, EventName bitmask invariants, S3ErrorCode & S3Error XML HTTP response.
    exercise_s3_types(capped, text);

    // 2. `rustfs-utils`: 64-bit SWAR ASCII case-folding differential check, ellipses bounds, metadata/header compat.
    exercise_utils_differential(capped, text);

    // 3. S3 Tagging query-string & XML round-trips + BucketConfigXml idempotence + HourlyLifecycle JSON.
    exercise_tagging_and_bucket_xml(capped, text);

    // 4. Structured HTTPRangeSpec overflow checks, Object Lock COMPLIANCE non-bypassability, and Security Governance.
    let mut u = Unstructured::new(capped);
    exercise_range_worm_and_governance(&mut u);
}

fn exercise_s3_types(raw: &[u8], text: &str) {
    if let Ok(region) = Region::new(text) {
        let s = region.as_str();
        assert!(!s.is_empty());
        assert!(s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'));
        let json = serde_json::to_vec(&region).expect("serialize Region");
        let round: Region = serde_json::from_slice(&json).expect("deserialize Region");
        assert_eq!(round, region);
    }

    if let Ok(ev) = EventName::parse(text) {
        let _ = (ev.is_kms(), ev.is_iam());
        assert_ne!(ev.mask(), 0);
        let expanded_mask = ev.expand().into_iter().fold(0u128, |acc, item| acc | item.mask());
        assert_eq!(ev.mask(), expanded_mask, "EventName::mask diverged from expand() union");
    }

    let _ = S3ErrorCode::from_bytes(raw);
    let mut s3_err = S3Error::with_message(S3ErrorCode::InvalidArgument, text.to_string());
    if raw.first().copied().unwrap_or(0) & 1 == 1 {
        s3_err.set_status_code(StatusCode::NO_CONTENT);
    }
    let _ = s3_err.to_http_response();
}

fn exercise_utils_differential(raw: &[u8], text: &str) {
    let mid = raw.len() / 2;
    let (lhs, rhs) = raw.split_at(mid);
    assert_eq!(
        eq_slice_ignore_ascii_case(lhs, rhs),
        lhs.eq_ignore_ascii_case(rhs),
        "64-bit SWAR eq_slice_ignore_ascii_case diverged from std::eq_ignore_ascii_case"
    );

    let mid_str = crate::clamp_utf8(text, text.len() / 2);
    assert_eq!(
        starts_with_ignore_ascii_case(text, mid_str),
        text.get(..mid_str.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(mid_str))
    );

    let _ = parse_bool(text);
    let _ = match_simple(mid_str, text);
    let _ = match_pattern(mid_str, text);
    if text.len() <= 128
        && let Ok(pat) = find_ellipses_patterns(text)
        && pat
            .as_ref()
            .iter()
            .try_fold(1usize, |size, range| size.checked_mul(range.len()))
            .is_some_and(|size| size <= 128)
    {
        let _ = pat.expand();
    }

    // Exercise `<= 8` linear vs `> 8` hash threshold in `metadata_compat`, and internal-key stripping.
    let mut meta = HashMap::new();
    meta.insert("X-Amz-Meta-Owner".to_string(), text.to_string());
    meta.insert("x-rustfs-internal-marker".to_string(), "v1".to_string());
    meta.insert("x-minio-internal-marker".to_string(), "v2".to_string());
    assert!(
        try_get_consistent_str(&meta, "marker").is_err(),
        "disagreeing rustfs vs minio internal metadata must fail closed"
    );
    let small_lookup = get_str_ref(&meta, "x-amz-meta-owner").map(ToOwned::to_owned);
    for idx in 0..10 {
        meta.insert(format!("extra-key-{idx}"), "pad".to_string());
    }
    let large_lookup = get_str_ref(&meta, "x-amz-meta-owner").map(ToOwned::to_owned);
    assert_eq!(small_lookup, large_lookup);

    let user_only = extract_user_defined_metadata(&meta);
    assert!(!user_only.keys().any(|k| k.to_ascii_lowercase().contains("internal")));

    // Exercise `<= 16` vs `> 16` header lookup threshold in `header_compat`.
    let mut hdrs = HeaderMap::new();
    if let Ok(hv) = HeaderValue::from_str(text) {
        hdrs.insert(HeaderName::from_static("x-rustfs-force-delete"), hv);
    }
    let _ = force_delete_header(&hdrs);
    let _ = get_header(&hdrs, "force-delete");
}

fn exercise_tagging_and_bucket_xml(raw: &[u8], text: &str) {
    let tags = ecstore_bucket::tagging::decode_tags(text);
    let map_ec = ecstore_bucket::tagging::decode_tags_to_map(text);
    let _ = rustfs_replication::tagging::decode_tags_to_map(text);
    assert!(map_ec.len() <= tags.len());
    for t in &tags {
        if let Some(ref k) = t.key {
            let _ = ecstore_bucket::metadata::is_swift_bucket_metadata_tag_key(k);
        }
    }
    if ecstore_bucket::metadata::validate_tag_set_entries(&tags).is_ok() {
        let reencoded_qs = ecstore_bucket::tagging::encode_tags(tags.clone());
        let redecoded_qs = ecstore_bucket::tagging::decode_tags(&reencoded_qs);
        assert_eq!(redecoded_qs, tags, "valid tag set failed x-amz-tagging query round-trip");
    }

    // BucketConfigXml deserialize -> serialize -> deserialize -> serialize -> deserialize idempotence
    // (first serialize normalizes legacy XML-1.0 raw control characters to U+FFFD, so second round-trip is exact).
    macro_rules! check_xml_roundtrip {
        ($ty:ty) => {
            if let Ok(cfg1) = ecstore_bucket::utils::deserialize::<$ty>(raw)
                && let Ok(xml1) = ecstore_bucket::utils::serialize(&cfg1)
            {
                let cfg2 = ecstore_bucket::utils::deserialize::<$ty>(&xml1).expect("serialized BucketConfigXml must re-parse");
                let xml2 = ecstore_bucket::utils::serialize(&cfg2).expect("canonical BucketConfigXml must re-serialize");
                let cfg3 = ecstore_bucket::utils::deserialize::<$ty>(&xml2).expect("re-serialized BucketConfigXml must re-parse");
                assert_eq!(cfg3, cfg2);
            }
        };
    }
    check_xml_roundtrip!(PersistedCorsConfiguration);
    check_xml_roundtrip!(PersistedTagging);
    check_xml_roundtrip!(PersistedObjectLockConfiguration);
    check_xml_roundtrip!(PersistedBucketEncryptionConfiguration);
    check_xml_roundtrip!(PersistedPublicAccessBlockConfiguration);
    check_xml_roundtrip!(PersistedVersioningConfiguration);
    check_xml_roundtrip!(PersistedReplicationConfiguration);

    if let Ok(lc) = ecstore_bucket::utils::deserialize::<PersistedLifecycleConfiguration>(raw) {
        let lock_off = PersistedObjectLockConfiguration::default();
        let _ = crate::shared_runtime().block_on(lc.validate(&lock_off));
        if let Ok(xml_out) = ecstore_bucket::utils::serialize(&lc) {
            let _ = ecstore_bucket::utils::deserialize::<PersistedLifecycleConfiguration>(&xml_out);
        }
    }

    if let Ok(hourly) = serde_json::from_slice::<HourlyLifecycleConfiguration>(raw) {
        let _ = hourly.validate();
    }

    let _ = DeleteObjectCondition::parse(text).map(|c| c.validate());
    let _ = VersionMarker::parse(text);
}

fn exercise_range_worm_and_governance(u: &mut Unstructured<'_>) {
    // 1. HTTPRangeSpec arbitrary i64 overflow/boundary safety.
    let spec = HTTPRangeSpec {
        is_suffix_length: u.arbitrary().unwrap_or(false),
        start: u.arbitrary().unwrap_or(i64::MIN),
        end: u.arbitrary().unwrap_or(i64::MAX),
    };
    let res_size: i64 = u.arbitrary().unwrap_or(1024);
    let _ = spec.get_length(res_size);
    if let Ok((offset, length)) = spec.get_offset_length(res_size) {
        assert!(res_size >= 0 && length >= 0);
        assert!((offset as u128) + (length as u128) <= (res_size as u128));
    }

    // 2. Object Lock WORM invariants:
    // - Malformed stored retention metadata must lock fail-closed (`is_object_locked == true` for non-delete-markers).
    // - Active COMPLIANCE retention must NEVER be shortened or downgraded even when `bypass_governance == true`!
    let mut malformed_meta = HashMap::new();
    malformed_meta.insert(
        "x-amz-object-lock-mode".to_string(),
        u.arbitrary::<String>()
            .map(|s| crate::clamp_utf8(&s, 32).to_string())
            .unwrap_or_else(|_| "CORRUPT_MODE".to_string()),
    );
    malformed_meta.insert("x-amz-object-lock-retain-until-date".to_string(), "not-a-timestamp".to_string());
    let _ = ecstore_bucket::object_lock::objectlock::get_object_retention_meta(&malformed_meta);
    let _ = ecstore_bucket::object_lock::objectlock::get_object_legalhold_meta(&malformed_meta);
    let _ = is_object_locked_by_metadata(&malformed_meta, false);
    assert!(
        is_object_locked(&malformed_meta, false, None, None),
        "malformed object-lock retention metadata must fail closed (locked)"
    );
    assert!(
        !is_object_locked(&malformed_meta, true, None, None),
        "delete markers must not report object-locked"
    );

    let now = OffsetDateTime::now_utc();
    let _ = ecstore_bucket::object_lock::objectlock_sys::add_years(now, u.int_in_range(1..=100).unwrap_or(1));
    let future_retain = now + Duration::hours(48);
    assert!(ecstore_bucket::object_lock::objectlock_sys::is_retention_active(
        ecstore_bucket::object_lock::types::RetentionMode::Compliance,
        Some(future_retain)
    ));

    let mut locked_obj = ecstore_object::ObjectInfo::default();
    let mut locked_ud = HashMap::new();
    locked_ud.insert("x-amz-object-lock-mode".to_string(), "COMPLIANCE".to_string());
    locked_ud.insert(
        "x-amz-object-lock-retain-until-date".to_string(),
        future_retain
            .format(&time::format_description::well_known::Rfc3339)
            .expect("rfc3339"),
    );
    locked_obj.user_defined = std::sync::Arc::new(locked_ud);
    let lock_state = ecstore_bucket::metadata_sys::ObjectLockConfigState::Configured {
        config: PersistedObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_string()),
            rule: None,
        },
        updated_at: now,
    };
    let shortened = now + Duration::hours(1);
    // Even with `bypass_governance = true`, shortening or switching COMPLIANCE -> GOVERNANCE MUST be blocked!
    let shorten_decision = ecstore_bucket::object_lock::objectlock_sys::check_retention_for_modification(
        &lock_state,
        &locked_obj,
        Some(ecstore_bucket::object_lock::types::RetentionMode::Compliance),
        Some(shortened),
        true,
    )
    .expect("evaluate WORM retention");
    assert!(
        shorten_decision.is_some(),
        "COMPLIANCE retention allowed shortening with bypass_governance=true"
    );
    let downgrade_decision = ecstore_bucket::object_lock::objectlock_sys::check_retention_for_modification(
        &lock_state,
        &locked_obj,
        Some(ecstore_bucket::object_lock::types::RetentionMode::Governance),
        Some(future_retain + Duration::hours(24)),
        true,
    )
    .expect("evaluate WORM mode downgrade");
    assert!(downgrade_decision.is_some(), "COMPLIANCE retention allowed downgrade to GOVERNANCE");

    // 3. `rustfs-security-governance` route, redaction, and supply-chain matrices (using static string tables, zero Box::leak).
    const METHODS: &[HttpMethod] = &[HttpMethod::Get, HttpMethod::Post, HttpMethod::Put, HttpMethod::Delete];
    const PATHS: &[&str] = &["", "/rustfs/admin/v3/info", "/rustfs/admin/v3/heal", "/health/ready"];
    const ACTIONS: &[&str] = &["", "   ", "admin:ServerInfo", "admin:Heal"];
    let m_idx = u.int_in_range(0..=METHODS.len() - 1).unwrap_or(0);
    let p_idx = u.int_in_range(0..=PATHS.len() - 1).unwrap_or(1);
    let a_idx = u.int_in_range(0..=ACTIONS.len() - 1).unwrap_or(2);
    let route_spec = if u.arbitrary::<bool>().unwrap_or(true) {
        AdminRouteSpec::admin(
            METHODS[m_idx],
            PATHS[p_idx],
            AdminActionRef::new(ACTIONS[a_idx]),
            RouteRiskLevel::Sensitive,
        )
    } else {
        AdminRouteSpec::public(METHODS[m_idx], PATHS[p_idx], PublicRouteKind::Health, RouteRiskLevel::Normal)
    };
    let route_res = validate_admin_route_specs(&[route_spec]);
    if PATHS[p_idx].is_empty() {
        assert!(route_res.is_err());
    }

    let red_field = if u.arbitrary::<bool>().unwrap_or(true) {
        "secret_key"
    } else {
        ""
    };
    let red_rule = RedactionRule::new(red_field, RedactionLevel::Secret, "credential material");
    let red_res = validate_redaction_rules(&[red_rule]);
    if red_field.is_empty() {
        assert!(red_res.is_err());
    }

    let source_kind = if u.arbitrary::<bool>().unwrap_or(true) {
        ArtifactSourceKind::GeneratedReleaseAsset
    } else {
        ArtifactSourceKind::ThirdPartyDownload
    };
    let digest_req: bool = u.arbitrary().unwrap_or(true);
    let sig_req: bool = u.arbitrary().unwrap_or(true);
    let prov_req: bool = u.arbitrary().unwrap_or(true);
    let supply_policy = ArtifactIntegrityPolicy::new("rustfs-linux-x86_64", source_kind, digest_req, sig_req, prov_req);
    let supply_res = validate_artifact_integrity_policies(&[supply_policy]);
    if !digest_req {
        assert!(supply_res.is_err());
    }
}
