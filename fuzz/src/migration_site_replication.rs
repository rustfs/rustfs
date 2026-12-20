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

//! Fuzzing for `rustfs-on-demand-migration` (differential two-stream `ListThroughMerger` pagination,
//! continuation token framing, config validation & secret redaction, `NegativeCache`)
//! and `rustfs-site-replication` (peer identity normalization, IAM deletion marks, repair pruning).

use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration as StdDuration;

use arbitrary::Unstructured;
use http::{HeaderMap, HeaderName, HeaderValue};
use rustfs_madmin::site_replication::PeerInfo;
use rustfs_on_demand_migration::config::OnDemandMigrationConfig;
use rustfs_on_demand_migration::list_through::{
    ListEntryKey, ListThroughCursor, ListThroughMerger, ListThroughToken, MergeSide, decode_continuation_token, source_list_plan,
};
use rustfs_on_demand_migration::negative_cache::NegativeCache;
use rustfs_on_demand_migration::source_client::is_multipart_etag;
use rustfs_signer::azure_shared_key_signature;
use rustfs_site_replication::canonical_json_vec;
use rustfs_site_replication::identity::{
    canonical_endpoint, deployment_id_for_endpoint, is_https_endpoint, normalize_peer_map_by_identity_with,
    same_identity_endpoint, site_identity_key,
};
use rustfs_site_replication::repair::{
    SiteReplicationRepairOperation, SiteReplicationRepairRequest, SiteReplicationRepairState,
    classify_site_replication_repair_error, prune_site_replication_repair_operations,
};
use rustfs_site_replication::state::{iam_deletion_mark, parse_site_replication_state, record_iam_deletion_marks_at};
use rustfs_site_replication::target::{SiteBucketTargetType, SiteTargetArn, SiteTargetCredentials};
use time::{Duration, OffsetDateTime};

const MAX_BYTES: usize = 32 * 1024;

pub fn fuzz_migration_and_site_replication(data: &[u8]) {
    let capped = if data.len() > MAX_BYTES { &data[..MAX_BYTES] } else { data };
    let lossy = String::from_utf8_lossy(capped);
    let text = crate::clamp_utf8(&lossy, 2048);

    // 1. On-Demand Migration token decoder, config JSON parser & redaction, and Azure SharedKey signer.
    exercise_migration_parsers(capped, text);

    // 2. Site-Replication state JSON parser, endpoint canonicalization idempotence, and repair pruning.
    exercise_site_replication_parsers(capped, text);

    // 3. Differential two-stream `ListThroughMerger` pagination oracle!
    let mut u = Unstructured::new(capped);
    exercise_list_through_differential(&mut u);
}

fn exercise_migration_parsers(raw: &[u8], text: &str) {
    match decode_continuation_token(text) {
        Ok(ListThroughCursor::Local(marker)) => {
            assert!(!text.starts_with("\0odm-list:"));
            assert_eq!(marker, text);
        }
        Ok(ListThroughCursor::Merged(tok)) => {
            let reencoded = tok.encode();
            let reparsed = decode_continuation_token(&reencoded).expect("re-encoded ListThroughToken must parse");
            assert_eq!(reparsed, ListThroughCursor::Merged(tok));
        }
        Err(_) => {
            // Framed `\0odm-list:...` malformed tokens must NEVER silently fall back to `Local`!
        }
    }

    let _ = is_multipart_etag(text);
    let mid = crate::clamp_utf8(text, text.len() / 2);
    let _ = source_list_plan(mid, Some(text), Some("/"));
    let _ = source_list_plan(text, Some(mid), None);

    if let Ok(cfg) = OnDemandMigrationConfig::from_json(raw) {
        let redacted = cfg.redacted();
        let json_bytes = redacted.to_json().expect("serialize redacted OnDemandMigrationConfig");
        let _ = OnDemandMigrationConfig::from_json(&json_bytes).expect("re-parse redacted OnDemandMigrationConfig");
    }

    let neg = NegativeCache::with_capacity(StdDuration::from_secs(30), 16);
    assert!(neg.is_enabled());
    neg.insert(text);
    assert!(neg.contains(text));
    neg.remove(text);
    assert!(!neg.contains(text));

    let mut az_headers = HeaderMap::new();
    az_headers.insert(
        HeaderName::from_static("x-ms-date"),
        HeaderValue::from_static("Sun, 01 Jun 2026 00:00:00 GMT"),
    );
    az_headers.insert(HeaderName::from_static("x-ms-version"), HeaderValue::from_static("2023-11-03"));
    if let Ok(hv) = HeaderValue::from_str(mid) {
        az_headers.insert(HeaderName::from_static("x-ms-client-request-id"), hv);
    }
    if let Ok(parsed_url) = format!("https://devstoreaccount1.blob.core.windows.net/{text}").parse() {
        let _ =
            azure_shared_key_signature(b"0123456789abcdef0123456789abcdef", "devstoreaccount1", "GET", &parsed_url, &az_headers);
    }
}

fn exercise_site_replication_parsers(raw: &[u8], text: &str) {
    // Endpoint normalization idempotence & identity equivalence.
    let canon1 = canonical_endpoint(text);
    let canon2 = canonical_endpoint(&canon1);
    assert_eq!(canon1, canon2, "canonical_endpoint must be idempotent");
    let _ = site_identity_key(text);
    let _ = is_https_endpoint(text);
    assert_eq!(
        same_identity_endpoint(text, &canon1),
        deployment_id_for_endpoint(text) == deployment_id_for_endpoint(&canon1)
    );

    let mut peers = BTreeMap::new();
    peers.insert(
        "p1".to_string(),
        PeerInfo {
            endpoint: "http://peer-alpha.example.com:9000".to_string(),
            deployment_id: "dep-1".to_string(),
            ..PeerInfo::default()
        },
    );
    peers.insert(
        "p2".to_string(),
        PeerInfo {
            endpoint: "https://peer-alpha.example.com:9000/".to_string(),
            deployment_id: "dep-1".to_string(),
            ..PeerInfo::default()
        },
    );
    let normalized = normalize_peer_map_by_identity_with(peers, |mut peer| {
        peer.endpoint = canonical_endpoint(&peer.endpoint);
        peer
    });
    let normalized_again = normalize_peer_map_by_identity_with(normalized.clone(), |mut peer| {
        peer.endpoint = canonical_endpoint(&peer.endpoint);
        peer
    });
    assert_eq!(normalized.keys().collect::<Vec<_>>(), normalized_again.keys().collect::<Vec<_>>());

    if let Ok(mut state) = parse_site_replication_state(raw) {
        const SA_SECRET_CANARY: &str = "CANARY_SITE_REPL_SA_SECRET_8821";
        state.service_account_secret_key = SA_SECRET_CANARY.to_string();
        let serialized = canonical_json_vec(&state).expect("canonical_json_vec SiteReplicationState");
        let serialized_str = String::from_utf8_lossy(&serialized);
        if !String::from_utf8_lossy(raw).contains(SA_SECRET_CANARY) {
            assert!(
                !serialized_str.contains(SA_SECRET_CANARY),
                "SiteReplicationState leaked service account secret key on serialization"
            );
        }

        let now = OffsetDateTime::from_unix_timestamp(1_750_000_000).expect("ts");
        let entity = vec!["user:alice".to_string()];
        let _ = record_iam_deletion_marks_at(&mut state, &entity, now, now);
        // Older timestamp must NEVER overwrite a newer deletion mark!
        let older = now - Duration::hours(2);
        assert!(!record_iam_deletion_marks_at(&mut state, &entity, older, now));
        assert!(iam_deletion_mark(&state, &entity).is_some_and(|marked| marked >= now));
    }

    let _ = SiteTargetArn::from_str(text);
    let _ = SiteBucketTargetType::from_str(text);
    let creds = SiteTargetCredentials {
        access_key: "AKIAEXAMPLE".to_string(),
        secret_key: "CANARY_SITE_TARGET_SECRET_4410".to_string(),
        session_token: Some("CANARY_SITE_TARGET_SECRET_4410".to_string()),
        expiration: None,
    };
    assert!(!format!("{creds:?}").contains("CANARY_SITE_TARGET_SECRET_4410"));

    let _ = serde_json::from_slice::<SiteReplicationRepairRequest>(raw);
    let _ = classify_site_replication_repair_error(text);

    // Pruning completed repair history must NEVER drop active `"running"` or `"failed"` operations!
    let mut repair_state = SiteReplicationRepairState::default();
    for i in 0..40 {
        let mut op = SiteReplicationRepairOperation::default();
        let id = format!("op-{i}");
        op.operation_id = id.clone();
        op.status = if i == 3 {
            "running".to_string()
        } else {
            "success".to_string()
        };
        repair_state.operations.insert(id, op);
    }
    prune_site_replication_repair_operations(&mut repair_state.operations);
    assert!(
        repair_state.operations.get("op-3").is_some_and(|op| op.status == "running"),
        "prune_site_replication_repair_operations dropped active running operation"
    );
}

fn exercise_list_through_differential(u: &mut Unstructured<'_>) {
    // Generate arbitrary sorted, duplicate-free local and source key sets and page sizes,
    // drive `ListThroughMerger` to completion via encoded/decoded continuation tokens,
    // and assert the concatenated pages equal the exact sorted union `(local ∪ source)` with local winning on collisions!
    let local_count: usize = u.int_in_range(0..=12).unwrap_or(4);
    let source_count: usize = u.int_in_range(0..=12).unwrap_or(5);
    let max_keys: usize = u.int_in_range(1..=6).unwrap_or(2);
    let local_backend_page: usize = u.int_in_range(1..=5).unwrap_or(2);
    let source_backend_page: usize = u.int_in_range(1..=5).unwrap_or(2);

    let mut local_map: BTreeMap<String, bool> = BTreeMap::new();
    for i in 0..local_count {
        let n: u8 = u.int_in_range(0..=24).unwrap_or(i as u8);
        let is_pfx: bool = u.arbitrary().unwrap_or(false);
        let name = if is_pfx { format!("k-{n:02}/") } else { format!("k-{n:02}") };
        local_map.insert(name, is_pfx);
    }

    let mut source_map: BTreeMap<String, bool> = BTreeMap::new();
    for i in 0..source_count {
        let n: u8 = u.int_in_range(0..=24).unwrap_or((i * 2) as u8);
        let is_pfx: bool = u.arbitrary().unwrap_or(false);
        let name = if is_pfx { format!("k-{n:02}/") } else { format!("k-{n:02}") };
        source_map.insert(name, is_pfx);
    }

    // Expected oracle: union ordered by `name`, where `Local` wins whenever both sides have the exact same `name`.
    let mut expected: Vec<(String, MergeSide)> = Vec::new();
    let mut all_names: BTreeMap<String, MergeSide> = BTreeMap::new();
    for k in source_map.keys() {
        all_names.insert(k.clone(), MergeSide::Source);
    }
    for k in local_map.keys() {
        all_names.insert(k.clone(), MergeSide::Local);
    }
    for (k, side) in all_names {
        expected.push((k, side));
    }

    let local_vec: Vec<ListEntryKey> = local_map
        .into_iter()
        .map(|(name, is_prefix)| ListEntryKey { name, is_prefix })
        .collect();
    let source_vec: Vec<ListEntryKey> = source_map
        .into_iter()
        .map(|(name, is_prefix)| ListEntryKey { name, is_prefix })
        .collect();

    let mut observed: Vec<(String, MergeSide)> = Vec::new();
    let mut token: Option<ListThroughToken> = None;

    for _round in 0..64 {
        let mut merger = ListThroughMerger::new(max_keys, token.as_ref());
        let mut local_pushed: Vec<ListEntryKey> = Vec::new();
        let mut source_pushed: Vec<ListEntryKey> = Vec::new();

        while let Some(req) = merger.next_fetch() {
            let (dataset, page_sz, pushed_buf) = match req.side {
                MergeSide::Local => (&local_vec, local_backend_page, &mut local_pushed),
                MergeSide::Source => (&source_vec, source_backend_page, &mut source_pushed),
            };
            let start_idx: usize = req
                .token
                .as_deref()
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(0)
                .min(dataset.len());
            let end_idx = (start_idx + page_sz).min(dataset.len());
            let is_trunc = end_idx < dataset.len();
            let next_tok = is_trunc.then(|| end_idx.to_string());

            let filtered: Vec<ListEntryKey> = dataset[start_idx..end_idx]
                .iter()
                .filter(|entry| merger.accepts(&entry.name))
                .cloned()
                .collect();
            pushed_buf.extend(filtered.iter().cloned());
            merger
                .push_page(req.side, filtered, is_trunc, next_tok)
                .expect("valid paginated backend push_page");
        }

        let outcome = merger.finish(true).expect("ListThroughMerger::finish");
        assert!(outcome.picks.len() <= max_keys);
        assert_eq!(outcome.is_truncated, outcome.next_token.is_some());

        for pick in outcome.picks {
            let name = match pick.side {
                MergeSide::Local => local_pushed[pick.index].name.clone(),
                MergeSide::Source => source_pushed[pick.index].name.clone(),
            };
            if let Some((prev, _)) = observed.last() {
                assert!(prev < &name, "ListThroughMerger emitted non-increasing key {name:?} after {prev:?}");
            }
            observed.push((name, pick.side));
        }

        if !outcome.is_truncated {
            break;
        }
        let mut next = outcome.next_token.expect("truncated outcome must carry next_token");
        next.framed = true;
        let wire = next.encode();
        match decode_continuation_token(&wire).expect("decode framed ListThroughToken") {
            ListThroughCursor::Merged(decoded) => token = Some(*decoded),
            ListThroughCursor::Local(_) => panic!("framed ListThroughToken decoded as Local"),
        }
    }

    assert_eq!(
        observed, expected,
        "ListThroughMerger paginated output diverged from sorted (Local ∪ Source) oracle"
    );
}
