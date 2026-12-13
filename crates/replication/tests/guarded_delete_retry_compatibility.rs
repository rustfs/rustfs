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

use std::collections::BTreeMap;

use rustfs_replication::{DeleteRetryRecord, MrfOpKind, MrfReplicateEntry, ResyncStateError};
use serde::Serialize;
use uuid::Uuid;

// The original ECStore journal used an unframed, named MessagePack record.
#[derive(Serialize)]
struct LegacyDeleteRetryRecord<T> {
    incarnation: Uuid,
    entry: MrfReplicateEntry,
    targets: BTreeMap<String, T>,
}

#[derive(Serialize)]
struct LegacyDeleteRetryTarget {
    fingerprint: [u8; 32],
    adopts_source_version: bool,
}

fn legacy_record(creates_marker: bool) -> LegacyDeleteRetryRecord<LegacyDeleteRetryTarget> {
    let version = Uuid::from_u128(2);
    let targets = BTreeMap::from([
        (
            "arn:replication:secondary".to_owned(),
            LegacyDeleteRetryTarget {
                fingerprint: [0xa5; 32],
                adopts_source_version: false,
            },
        ),
        (
            "arn:replication:primary".to_owned(),
            LegacyDeleteRetryTarget {
                fingerprint: [0x23; 32],
                adopts_source_version: true,
            },
        ),
    ]);
    LegacyDeleteRetryRecord {
        incarnation: Uuid::from_u128(1),
        entry: MrfReplicateEntry {
            bucket: "source".to_owned(),
            object: "path/key".to_owned(),
            op: MrfOpKind::Delete,
            version_id: (!creates_marker).then_some(version),
            delete_marker_version_id: creates_marker.then_some(version),
            delete_marker: creates_marker,
            delete_marker_mtime: Some(123_456_789),
            target_arns: targets.keys().cloned().collect(),
            ..Default::default()
        },
        targets,
    }
}

#[test]
fn guarded_delete_retry_codec_preserves_legacy_named_messagepack() {
    for creates_marker in [false, true] {
        let legacy = legacy_record(creates_marker);
        let legacy_bytes = rmp_serde::to_vec_named(&legacy).expect("encode the original ECStore record");
        let current = DeleteRetryRecord::decode(&legacy_bytes).expect("decode an already persisted retry");
        assert_eq!(current.incarnation, legacy.incarnation);
        assert_eq!(current.entry, legacy.entry);
        assert_eq!(current.targets.len(), legacy.targets.len());
        for (arn, target) in &legacy.targets {
            let decoded = current.targets.get(arn).expect("preserve the original target ARN");
            assert_eq!(decoded.fingerprint, target.fingerprint);
            assert_eq!(decoded.adopts_source_version, target.adopts_source_version);
        }
        assert_eq!(current.encode().expect("re-encode the current record"), legacy_bytes);
    }
}

#[test]
fn guarded_delete_retry_codec_rejects_truncated_records_and_unknown_fields() {
    let legacy = legacy_record(false);
    let bytes = rmp_serde::to_vec_named(&legacy).expect("encode the original ECStore record");
    assert!(matches!(
        DeleteRetryRecord::decode(&bytes[..bytes.len() - 1]),
        Err(ResyncStateError::CorruptedFormat)
    ));

    // Replace the three-field map header and append an extra named field.
    assert_eq!(bytes[0], 0x83);
    let mut unknown_record_field = vec![0x84];
    unknown_record_field.extend_from_slice(&bytes[1..]);
    rmp::encode::write_str(&mut unknown_record_field, "unexpected").expect("encode unknown field name");
    rmp::encode::write_bool(&mut unknown_record_field, true).expect("encode unknown field value");
    assert!(matches!(
        DeleteRetryRecord::decode(&unknown_record_field),
        Err(ResyncStateError::CorruptedFormat)
    ));

    #[derive(Serialize)]
    struct TargetWithUnknownField {
        fingerprint: [u8; 32],
        adopts_source_version: bool,
        unexpected: bool,
    }
    let unknown_target_field = LegacyDeleteRetryRecord {
        incarnation: legacy.incarnation,
        entry: legacy.entry,
        targets: legacy
            .targets
            .into_iter()
            .map(|(arn, target)| {
                (
                    arn,
                    TargetWithUnknownField {
                        fingerprint: target.fingerprint,
                        adopts_source_version: target.adopts_source_version,
                        unexpected: true,
                    },
                )
            })
            .collect(),
    };
    let bytes = rmp_serde::to_vec_named(&unknown_target_field).expect("encode a target with an unknown field");
    assert!(matches!(DeleteRetryRecord::decode(&bytes), Err(ResyncStateError::CorruptedFormat)));
}
