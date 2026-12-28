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

//! Read-only preflight for an offline, unmodified v7 directory checkpoint.
//! Usage: cargo run -p rustfs-s3express --example check_upgrade -- --offline-v7 COPY.json
//! A successful exit permits further review only. No disk, quorum or key
//! ownership can be proven by a single JSON export.

use rustfs_s3express::encryption::DirectoryEncryptionIdentity;
use rustfs_s3express::state::{
    DirectoryBucketState, MANIFEST_PAGE_LAYOUT, MAX_OBJECT_PARTS, PhysicalSegmentRef, ZonalStateMachine,
};
use serde::de::{DeserializeSeed, Error, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::Path;
use std::process::ExitCode;

const MAX_COPY_BYTES: u64 = 64 * 1024 * 1024;
const V7_PARTS_PER_PAGE: u32 = 64;
const DRAIN: &str = "Pause directory writes on the original v7 fleet. Keep its supported maintenance running, drain outstanding operations and readers, then export a fresh offline copy. Never clear gc_queue or delete segments manually.";
const REVIEW: &str = "Keep writers stopped. Verify the authoritative checkpoint, every physical reference, pool membership, backups, key recovery and writer fencing before cutover.";
const INVALID: &str = "Supply an unmodified offline v7 JSON export. Missing or ambiguous format evidence blocks upgrade. Do not edit the checkpoint.";

// V8 intentionally defaults an absent legacy queue to empty. Check the
// required v7 wire field before invoking the backwards-compatible decoder.
// Count even entries whose payload cannot be decoded by the local binary.
#[derive(Deserialize)]
struct LegacyQueue {
    gc_queue: Vec<IgnoredAny>,
}

#[derive(Debug)]
enum Verdict {
    Review(Value),
    Drain(usize),
    InFlight(Value),
    Invalid,
    Input,
    Usage,
}

impl Verdict {
    fn report(&self) -> (u8, Value) {
        let (code, status, queue, counts, action) = match self {
            Self::Review(stats) => (0, "REVIEW_REQUIRED", Some(0), Some(stats), REVIEW),
            Self::Drain(count) => (2, "BLOCKED_LEGACY_QUEUE", Some(*count), None, DRAIN),
            Self::InFlight(stats) => (2, "BLOCKED_IN_FLIGHT", Some(0), Some(stats), DRAIN),
            Self::Invalid => (3, "BLOCKED_FORMAT", None, None, INVALID),
            Self::Input => (4, "BLOCKED_INPUT", None, None, "Use a readable regular offline .json copy up to 64 MiB."),
            Self::Usage => (64, "USAGE", None, None, "check_upgrade --offline-v7 COPY.json"),
        };
        (
            code,
            json!({
                "status":status, "write_authorized":false, "gc_queue_entries":queue,
                "counts":counts, "next_action":action,
            }),
        )
    }
}

fn v7_segment(segment: &PhysicalSegmentRef) -> bool {
    match segment.layout_gen {
        MANIFEST_PAGE_LAYOUT => segment.inline_bytes.is_none() && segment.encryption.is_none(),
        1 | 2 => segment.encryption.as_ref().is_none_or(|meta| {
            matches!(
                (meta.format_version, meta.wrapped_key.is_some()),
                (DirectoryEncryptionIdentity::FORMAT_V1, false) | (DirectoryEncryptionIdentity::FORMAT_WRAPPED, true)
            )
        }),
        _ => false,
    }
}

// Compare the input directly with the normalized shape. Deserializing the
// input to Value would collapse duplicate keys in bucket, object and upload
// maps, concealing ambiguous records. Consume each expected key exactly once.
struct Exact<'a>(&'a mut Value);

impl<'de> DeserializeSeed<'de> for Exact<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        if self.0.is_object() {
            d.deserialize_map(self)
        } else if self.0.is_array() {
            d.deserialize_seq(self)
        } else if Value::deserialize(d)? == *self.0 {
            Ok(())
        } else {
            Err(D::Error::custom("different scalar"))
        }
    }
}

impl<'de> Visitor<'de> for Exact<'_> {
    type Value = ();

    fn expecting(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.write_str("an unambiguous v7 checkpoint")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
        let expected = self.0.as_object_mut().ok_or_else(|| M::Error::custom("expected object"))?;
        while let Some(key) = map.next_key::<String>()? {
            let mut value = expected
                .remove(&key)
                .ok_or_else(|| M::Error::custom("unknown or repeated key"))?;
            map.next_value_seed(Exact(&mut value))?;
        }
        if !expected.is_empty() {
            return Err(M::Error::custom("missing fields"));
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let expected = self.0.as_array_mut().ok_or_else(|| A::Error::custom("expected array"))?;
        for item in expected {
            seq.next_element_seed(Exact(item))?
                .ok_or_else(|| A::Error::custom("short array"))?;
        }
        if seq.next_element::<IgnoredAny>()?.is_some() {
            return Err(A::Error::custom("extended array"));
        }
        Ok(())
    }
}

fn inspect(bytes: &[u8]) -> Verdict {
    let Ok(queue) = serde_json::from_slice::<LegacyQueue>(bytes) else {
        return Verdict::Invalid;
    };
    if !queue.gc_queue.is_empty() {
        return Verdict::Drain(queue.gc_queue.len());
    }
    let Ok(state) = serde_json::from_slice::<ZonalStateMachine>(bytes) else {
        return Verdict::Invalid;
    };
    // Require a lossless round trip through the known v7 wire shape. This
    // rejects unknown or missing fields, including mixed v7/v8 checkpoints,
    // even where a permissive runtime decoder would accept them.
    let Ok(Value::Object(mut known)) = serde_json::to_value(&state) else {
        return Verdict::Invalid;
    };
    known.remove("directory_operations");
    known.insert("gc_queue".into(), json!([]));
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    if Exact(&mut Value::Object(known)).deserialize(&mut decoder).is_err()
        || decoder.end().is_err()
        || state
            .pool_identities
            .iter()
            .any(|(id, p)| *id != p.pool_uuid || p.format_version != 1)
    {
        return Verdict::Invalid;
    }
    let mut objects = 0;
    let mut uploads = 0;
    let mut pages = 0usize;
    let mut transitioning = 0usize;
    for (name, bucket) in &state.buckets {
        if name != &bucket.name
            || !bucket.allowed_pool_uuids.contains(&bucket.primary_pool_uuid)
            || bucket.allowed_pool_uuids.iter().any(|id| {
                state
                    .pool_identities
                    .get(id)
                    .is_none_or(|p| p.decommissioned || p.zone_id.as_ref() != Some(&bucket.zone_id))
            })
        {
            return Verdict::Invalid;
        }
        transitioning += usize::from(bucket.state != DirectoryBucketState::Active);
        objects += bucket.objects.len();
        uploads += bucket.uploads.len();
        for object in bucket.objects.values() {
            if !(1..=MAX_OBJECT_PARTS).contains(&object.part_count)
                || !u32::try_from(object.segments.len()).is_ok_and(|n| n <= object.part_count)
            {
                return Verdict::Invalid;
            }
            let mut ordinal = 0u32;
            let mut offset = 0u64;
            for s in &object.segments {
                if !v7_segment(s) || s.offset_in_object != offset || !bucket.allowed_pool_uuids.contains(&s.pool_uuid) {
                    return Verdict::Invalid;
                }
                if s.layout_gen == MANIFEST_PAGE_LAYOUT {
                    if s.segment_id != ordinal {
                        return Verdict::Invalid;
                    }
                    ordinal += V7_PARTS_PER_PAGE;
                    pages += 1;
                } else {
                    ordinal += 1;
                }
                let Some(end) = offset.checked_add(s.plain_len) else {
                    return Verdict::Invalid;
                };
                offset = end;
            }
            if ordinal != object.part_count || offset != object.logical_size {
                return Verdict::Invalid;
            }
        }
        for upload in bucket.uploads.values() {
            if upload.parts.values().any(|part| {
                !v7_segment(&part.segment)
                    || part.segment.layout_gen == MANIFEST_PAGE_LAYOUT
                    || !bucket.allowed_pool_uuids.contains(&part.segment.pool_uuid)
            }) {
                return Verdict::Invalid;
            }
        }
    }
    let stats = json!({
        "buckets":state.buckets.len(), "objects":objects, "uploads":uploads,
        "pools":state.pool_identities.len(), "index_pages":pages,
        "read_leases":state.active_read_leases.len(), "transitioning_buckets":transitioning,
    });
    if transitioning > 0 || !state.active_read_leases.is_empty() {
        return Verdict::InFlight(stats);
    }
    Verdict::Review(stats)
}

fn inspect_copy(path: &Path) -> Verdict {
    if path.extension().is_none_or(|ext| ext != "json")
        || !fs::symlink_metadata(path).is_ok_and(|m| m.is_file() && m.len() <= MAX_COPY_BYTES)
        || !fs::canonicalize(path).is_ok_and(|p| p.iter().all(|part| part != ".rustfs.sys"))
    {
        return Verdict::Input;
    }
    let Ok(file) = File::open(path) else {
        return Verdict::Input;
    };
    let mut bytes = Vec::new();
    if file.take(MAX_COPY_BYTES + 1).read_to_end(&mut bytes).is_err()
        || !u64::try_from(bytes.len()).is_ok_and(|n| n <= MAX_COPY_BYTES)
    {
        return Verdict::Input;
    }
    inspect(&bytes)
}

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    let verdict = match (args.next(), args.next(), args.next()) {
        (Some(flag), Some(path), None) if flag == "--offline-v7" => inspect_copy(Path::new(&path)),
        _ => Verdict::Usage,
    };
    let (code, report) = verdict.report();
    if writeln!(std::io::stdout().lock(), "{report}").is_err() {
        return ExitCode::FAILURE;
    }
    ExitCode::from(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    const PRIVATE: &str = "do-not-output";
    const POOL: &str = "00000000-0000-0000-0000-000000000003";
    const ID: &str = "00000000-0000-0000-0000-000000000001";

    // Keep this fixture independent of the current writer, which omits
    // gc_queue and emits directory_operations even when both are empty.
    fn empty_v7() -> Value {
        json!({
            "applied_index": 9, "append_checksums_sanitized": true,
            "pool_identities": {}, "legacy_general_reserved_names": [PRIVATE],
            "buckets": {}, "deleted_instances": [], "access_points": [],
            "access_point_aliases": {}, "gc_queue": [], "active_read_leases": {},
            "rename_payload_bytes_copied": 0
        })
    }

    fn with_index() -> Value {
        let mut doc = empty_v7();
        doc["pool_identities"][POOL] = json!({
            "cluster_id": ID, "pool_uuid": POOL, "pool_index": 0,
            "zone_id": "az1", "member_digest": PRIVATE, "topology_epoch": 1,
            "format_version": 1, "decommissioned": false, "available_bytes": null
        });
        doc["buckets"][PRIVATE] = json!({
            "name": PRIVATE, "bucket_instance_id": ID, "arn": PRIVATE,
            "account_id": PRIVATE, "region": "region", "zone_id": "az1",
            "primary_pool_uuid": POOL, "allowed_pool_uuids": [POOL],
            "topology_epoch": 1, "binding_epoch": 1, "state": "Active",
            "created_at_unix": 1, "config_generation": 1, "policy_json": null,
            "encryption": {"algorithm":"Aes256", "kms_master_key_id": null, "bucket_key_enabled": false, "version": 0},
            "lifetime_bound_kms_key": null, "lifecycle": null, "inventories": {},
            "inventory_manifests": [], "metrics_configs": {}, "metrics_counters": {},
            "tags": {}, "objects": {}, "uploads": {}, "rename_idempotency": [], "cache_epoch": 1
        });
        doc["buckets"][PRIVATE]["objects"][PRIVATE] = json!({
            "object_id": ID, "content_gen": 64, "name_rev": 1, "logical_size": 384,
            "etag": PRIVATE, "created_at_unix": 1, "last_modified_unix": 2,
            "content_type": "", "user_metadata": {}, "storage_class": "EXPRESS_ONEZONE",
            "encryption_algorithm": "Aes256", "kms_key_id": null, "bucket_key_enabled": false,
            "checksum": null, "part_count": 64, "is_inline": false,
            "segments": [{
                "segment_id": 0, "attempt_id": ID, "pool_uuid": POOL, "set_idx": 0,
                "physical_key": PRIVATE, "layout_gen": "append-page-v1",
                "offset_in_object": 0, "plain_len": 384, "sha256_hex": "0".repeat(64),
                "encryption": null, "inline_bytes": null
            }]
        });
        doc
    }

    fn check(doc: &Value, expected: u8) -> Value {
        let bytes = serde_json::to_vec_pretty(doc).expect("fixture");
        let (code, report) = inspect(&bytes).report();
        assert_eq!(code, expected, "{report}");
        assert_eq!(report["write_authorized"], false);
        assert!(!report.to_string().contains(PRIVATE));
        assert!(!report.to_string().contains(ID));
        report
    }

    #[test]
    fn known_v7_reports_counts_without_authorizing_writes_or_disclosing_names() {
        let report = check(&with_index(), 0);
        assert_eq!(report["status"], "REVIEW_REQUIRED");
        assert_eq!(report["gc_queue_entries"], 0);
        for field in ["buckets", "objects", "pools", "index_pages"] {
            assert_eq!(report["counts"][field], 1);
        }
    }

    #[test]
    fn nonempty_legacy_queue_blocks_even_undecodable_or_generation_zero_items() {
        let mut doc = empty_v7();
        doc["gc_queue"] = json!([{"content_gen": 0, "physical_key": PRIVATE}, null, {"future": 1}]);
        let report = check(&doc, 2);
        assert_eq!(report["gc_queue_entries"], 3);
        let message = report["next_action"].as_str().expect("guidance");
        for expected in ["Pause directory writes", "original v7", "drain", "export", "Never clear"] {
            assert!(message.contains(expected));
        }
    }

    #[test]
    fn missing_null_duplicate_or_mixed_markers_are_not_empty_v7() {
        let mut missing = empty_v7();
        missing.as_object_mut().expect("object").remove("gc_queue");
        check(&missing, 3);
        for wrong in [json!(null), json!({}), json!("[]")] {
            missing["gc_queue"] = wrong;
            check(&missing, 3);
        }
        let duplicate = empty_v7().to_string().replacen('{', r#"{"gc_queue":[null],"#, 1);
        assert_eq!(inspect(duplicate.as_bytes()).report().0, 3);
        for field in ["directory_operations", "future", "format_version"] {
            let mut unknown = empty_v7();
            unknown[field] = json!({});
            check(&unknown, 3);
        }
        check(&serde_json::to_value(ZonalStateMachine::default()).expect("current format"), 3);
    }

    #[test]
    fn duplicate_nested_map_keys_are_not_silently_overwritten() {
        let mut doc = with_index();
        doc["buckets"][PRIVATE]["objects"][PRIVATE]["user_metadata"] = json!({"k": "current"});
        let bytes = doc
            .to_string()
            .replace(r#""k":"current""#, r#""\u006b":"stale","k":"current""#);
        assert!(bytes.contains("stale"));
        assert_eq!(serde_json::from_str::<Value>(&bytes).expect("last wins"), doc);
        assert_eq!(inspect(bytes.as_bytes()).report().0, 3);
    }

    #[test]
    fn unknown_nested_fields_layout_and_pool_versions_are_rejected() {
        for layout in [
            json!(3),
            json!(4),
            json!(99),
            json!("append-data-v1"),
            json!("append-page-v2"),
        ] {
            let mut doc = with_index();
            doc["buckets"][PRIVATE]["objects"][PRIVATE]["segments"][0]["layout_gen"] = layout;
            check(&doc, 3);
        }
        let mut doc = with_index();
        doc["buckets"][PRIVATE]["objects"][PRIVATE]["extra"] = json!(PRIVATE);
        check(&doc, 3);
        let mut doc = with_index();
        doc["pool_identities"][POOL]["format_version"] = json!(2);
        check(&doc, 3);
        let mut doc = with_index();
        doc["buckets"][PRIVATE]["objects"][PRIVATE]["logical_size"] = json!(385);
        check(&doc, 3);
    }

    #[test]
    fn active_reader_or_transitional_bucket_blocks_cutover() {
        let mut doc = with_index();
        doc["buckets"][PRIVATE]["state"] = json!("Deleting");
        let report = check(&doc, 2);
        assert_eq!(report["counts"]["transitioning_buckets"], 1);
        let mut doc = empty_v7();
        doc["active_read_leases"][ID] = json!({
            "lease_id": ID, "bucket_instance_id": ID, "object_id": ID,
            "content_gen": 1, "expires_at_unix": 1
        });
        assert_eq!(check(&doc, 2)["counts"]["read_leases"], 1);
    }

    #[test]
    fn only_an_offline_regular_file_is_read_and_the_input_is_unchanged() {
        let dir = tempfile::tempdir().expect("isolated directory");
        let copy = dir.path().join("copy.json");
        let bytes = empty_v7().to_string();
        fs::write(&copy, &bytes).expect("write test copy");
        assert_eq!(inspect_copy(&copy).report().0, 0);
        assert_eq!(fs::read_to_string(&copy).expect("unchanged offline copy"), bytes);
        let live = dir.path().join(".rustfs.sys");
        fs::create_dir(&live).expect("metadata directory");
        fs::write(live.join("state.json"), &bytes).expect("protected test file");
        assert_eq!(inspect_copy(&live.join("state.json")).report().0, 4);
        assert_eq!(inspect_copy(dir.path()).report().0, 4);
        #[cfg(unix)]
        {
            let link = dir.path().join("link.json");
            std::os::unix::fs::symlink(&copy, &link).expect("test symlink");
            assert_eq!(inspect_copy(&link).report().0, 4);
        }
    }

    #[test]
    fn truncated_or_trailing_input_always_blocks() {
        let complete = empty_v7().to_string();
        for end in 0..complete.len() {
            assert_ne!(inspect(&complete.as_bytes()[..end]).report().0, 0);
        }
        assert_eq!(inspect(format!("{complete} {complete}").as_bytes()).report().0, 3);
    }
}
