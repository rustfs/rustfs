// Copyright 2024 RustFS Team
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

//! Stored values as the gateway's answer types hold them, for every use case that answers in them.
//!
//! Responsible for: the bucket name, object key, timestamp, owner and stored-configuration
//! conversions a use case needs to build a gateway output from what the store returned, under the
//! rule in [`crate::app`].
//! NOT responsible for: validating names a client sends (the edge that accepted the request did),
//! or deciding what a use case lists.
//! Upstream: the use cases in `crate::app`. Downstream: `rustfs_gateway_types`.

use super::storage_api::bucket_usecase::bucket::utils::{BucketConfigXml, serialize};
use super::storage_api::bucket_usecase::s3_api::bucket::{RUSTFS_OWNER_DISPLAY_NAME, RUSTFS_OWNER_ID};
use rustfs_gateway_types::dto::{Grant, Grantee, Owner, Permission, Type};
use rustfs_gateway_types::{BucketName, ETag, NamePolicy, NameValidator, ObjectKey, Stricter, Timestamp};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};
use std::fmt::Display;
use std::sync::{Arc, LazyLock};
use time::OffsetDateTime;

/// Adds no rule above the gateway's floor: every name the store holds was admitted by RustFS's own
/// create rule when it was made, and the store's listing drops anything else.
struct StoredNames;

impl NameValidator for StoredNames {
    fn check_bucket(&self, _name: &str) -> Stricter {
        Stricter::NoOpinion
    }

    fn check_key(&self, _key: &str) -> Stricter {
        Stricter::NoOpinion
    }
}

static STORED_NAMES: LazyLock<NamePolicy> = LazyLock::new(|| NamePolicy::default().with_validator(Arc::new(StoredNames)));

/// The bucket name the store returned, as an answer carries it.
///
/// # Errors
///
/// `InternalError` for a name the gateway floor refuses. The store's listing never returns one
/// (pinned by `dto_values::tests`), so this is a store defect, never a name to leave out.
pub(crate) fn stored_bucket_name(name: &str) -> S3Result<BucketName> {
    BucketName::materialize(name, &STORED_NAMES).map_err(|rejection| {
        S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("a stored bucket name the gateway cannot represent: {rejection}"),
        )
    })
}

/// The object key the store returned, as an answer carries it.
///
/// # Errors
///
/// `InternalError` for a key the gateway floor refuses (empty, over 1024 bytes, or holding a NUL).
/// The store's write rule refuses every such key (pinned by `dto_values::tests`), so this is a
/// store defect, never a key to leave out.
pub(crate) fn stored_object_key(key: &str) -> S3Result<ObjectKey> {
    stored_object_key_owned(key.to_owned())
}

/// Owned counterpart of [`stored_object_key`] that moves `key` without cloning.
pub(crate) fn stored_object_key_owned(key: String) -> S3Result<ObjectKey> {
    // The floor alone: a request name policy also refuses control characters, which a stored key
    // can hold.
    ObjectKey::new(key).map_err(|rejection| {
        S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("a stored object key the gateway cannot represent: {rejection}"),
        )
    })
}

/// `at` with its sub-second part.
pub(crate) fn timestamp(at: OffsetDateTime) -> Timestamp {
    let seconds = at.unix_timestamp();
    // `nanosecond()` is below one second by type, the only input `from_secs_nanos` refuses.
    Timestamp::from_secs_nanos(seconds, at.nanosecond()).expect("a sub-second remainder is always representable")
}

/// The one owner RustFS answers with.
pub(crate) fn owner() -> Owner {
    Owner {
        display_name: Some(RUSTFS_OWNER_DISPLAY_NAME.to_owned()),
        id: Some(RUSTFS_OWNER_ID.to_owned()),
    }
}

/// A default ACL grants full control to the owner named in the same response.
pub(crate) fn owner_full_control_grant(owner: &Owner) -> Grant {
    Grant {
        grantee: Some(Grantee {
            r#type: Some(Type::CANONICALUSER),
            id: owner.id.clone(),
            display_name: owner.display_name.clone(),
            ..Default::default()
        }),
        permission: Some(Permission::FULL_CONTROL),
    }
}

/// The entity tag the store holds, as an answer carries it: every answer that carries a stored tag
/// converts it here, and none drops, rewrites or refuses one.
///
/// It reads the stored spelling exactly as the legacy edge always has: `W/"…"` is
/// a weak tag and one surrounding quote pair is the store's spelling of a strong one; the tag
/// inside is kept byte for byte, so the legacy stack's answer does not change. A weak tag whose
/// inside the gateway's reader refuses or rewrites cannot stay weak (the gateway has no lossless
/// weak constructor) and is carried as a strong stored tag.
pub(crate) fn stored_etag(stored: &str) -> ETag {
    if let Some(rest) = stored.strip_prefix("W/\"") {
        let inside = rest.strip_suffix('"').unwrap_or(rest);
        return ETag::new_weak(inside.to_owned())
            .ok()
            .filter(|etag| etag.opaque_tag() == inside)
            .unwrap_or_else(|| ETag::from_stored(inside.to_owned()));
    }
    let inside = stored
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .unwrap_or(stored);
    ETag::from_stored(inside.to_owned())
}

/// Owned counterpart of [`stored_etag`] that moves unquoted stored tags without cloning;
/// `stored.len() >= 2` matches `stored_etag`'s `strip_prefix('"').and_then(|r| r.strip_suffix('"'))`
/// so a single-character `"` remains unstripped.
pub(crate) fn stored_etag_owned(stored: String) -> ETag {
    if stored.starts_with("W/\"") || (stored.starts_with('"') && stored.ends_with('"') && stored.len() >= 2) {
        return stored_etag(&stored);
    }
    ETag::from_stored(stored)
}

/// A stored bucket configuration as the gateway DTO holds it: the bytes RustFS persists, read by
/// `parse`, one of the gateway's DTO bridges. The answer carries every stored member and no other.
///
/// # Errors
///
/// `InternalError` when the stored document does not encode or the bridge refuses it: a store
/// defect, never a member to leave out.
pub(crate) fn stored_config<T: BucketConfigXml, D, E: Display>(stored: &T, parse: fn(&[u8]) -> Result<D, E>) -> S3Result<D> {
    let unreadable = |error: &dyn Display| {
        S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("a stored bucket configuration the gateway cannot represent: {error}"),
        )
    };
    let bytes = serialize(stored).map_err(|error| unreadable(&error))?;
    parse(&bytes).map_err(|error| unreadable(&error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::storage_api::ecstore_capacity::is_reserved_or_invalid_bucket;
    use rustfs_gateway_types::persistence::{
        PersistedLifecycleConfiguration, PersistedReplicationConfiguration, parse_lifecycle_dto, parse_replication_dto,
        serialize_lifecycle_dto, serialize_replication_dto,
    };

    #[test]
    fn full_control_grant_identifies_the_supplied_owner_without_a_display_name() {
        let owner = Owner {
            id: Some("other-owner".to_owned()),
            display_name: None,
        };
        let grantee = owner_full_control_grant(&owner).grantee.expect("a grantee");
        assert_eq!(grantee.id, owner.id);
        assert_eq!(grantee.display_name, None);
    }

    /// Names RustFS's create rule admits and the AWS bucket grammar refuses.
    const RUSTFS_ONLY_NAMES: [&str; 5] = ["a-s3alias", "sthree-x", "x--ol-s3", "x--x-s3", "xn--abc"];

    #[test]
    fn names_rustfs_creates_and_aws_refuses_are_represented_unchanged() {
        for name in RUSTFS_ONLY_NAMES.into_iter().chain(["sftp_host_keys", "UPPER"]) {
            assert!(BucketName::new(name).is_err(), "{name} must be outside the AWS grammar for this test");
            let materialized = stored_bucket_name(name).unwrap_or_else(|error| panic!("{name}: {error:?}"));
            assert_eq!(materialized.as_str(), name);
        }
        // Dotted quads the standard address parser refuses. RustFS's create rule refuses every
        // dotted quad, so none is stored, but the floor would not drop one either.
        for name in ["256.1.1.1", "01.2.3.4"] {
            assert_eq!(stored_bucket_name(name).map(|name| name.as_str().to_owned()).ok().as_deref(), Some(name));
        }
    }

    #[test]
    fn a_name_the_floor_refuses_is_a_server_fault_not_a_gap_in_the_listing() {
        for name in ["ab", "a b", "a%2fb", "a/b"] {
            let error = stored_bucket_name(name).expect_err(name);
            assert_eq!(error.code(), &S3ErrorCode::InternalError, "{name}");
        }
    }

    /// The store's listing is the only source of stored names a use case answers with, and it
    /// drops every name its own rule refuses. Every byte in every position the rule constrains,
    /// and both length bounds: whatever it keeps, the floor represents.
    #[test]
    fn every_name_the_store_lists_is_representable() {
        let mut names: Vec<String> = (0..=u8::MAX)
            .filter_map(|byte| String::from_utf8(vec![b'a', byte, b'b']).ok())
            .chain((0..=u8::MAX).filter_map(|byte| String::from_utf8(vec![byte, b'a', b'b']).ok()))
            .collect();
        names.extend(["ab", "abc", &"a".repeat(63), &"a".repeat(64)].map(str::to_owned));

        let listed: Vec<&String> = names
            .iter()
            .filter(|name| !is_reserved_or_invalid_bucket(name, false))
            .collect();

        assert!(listed.len() > 60, "the probe must exercise names the store keeps: {}", listed.len());
        for name in listed {
            assert!(stored_bucket_name(name).is_ok(), "the store lists {name:?} and the floor refuses it");
        }
    }

    const STORED_LIFECYCLE: &[u8] = b"<LifecycleConfiguration><Rule><DelMarkerExpiration><Days>7</Days></DelMarkerExpiration>\
<Expiration><Days>30</Days><ExpiredObjectAllVersions>true</ExpiredObjectAllVersions></Expiration><Filter><Prefix>logs/</Prefix>\
</Filter><ID>r1</ID><Status>Enabled</Status><Transition><Days>10</Days><StorageClass>WARM</StorageClass></Transition></Rule>\
</LifecycleConfiguration>";

    const STORED_REPLICATION: &[u8] = b"<ReplicationConfiguration><Role>arn:minio:replication::id:target</Role><Rule>\
<DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication><DeleteReplication><Status>Enabled</Status>\
</DeleteReplication><Destination><Bucket>arn:aws:s3:::dest</Bucket><StorageClass>STANDARD</StorageClass></Destination>\
<ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication><Filter><Prefix>a/</Prefix></Filter><ID>r1</ID>\
<Priority>1</Priority><SourceSelectionCriteria><ReplicaModifications><Status>Enabled</Status></ReplicaModifications>\
</SourceSelectionCriteria><Status>Enabled</Status></Rule></ReplicationConfiguration>";

    /// The answer holds what is stored: written back through the gateway's bridge, it is the
    /// stored document byte for byte, the MinIO members and `Transition` included.
    #[test]
    fn a_stored_configuration_is_answered_with_every_stored_member() {
        let lifecycle = PersistedLifecycleConfiguration::decode_config_xml(STORED_LIFECYCLE).expect("stored lifecycle");
        let answered = stored_config(&lifecycle, parse_lifecycle_dto).expect("lifecycle answer");
        assert_eq!(serialize_lifecycle_dto(&answered).expect("lifecycle bytes"), STORED_LIFECYCLE);
        assert_eq!(serialize(&lifecycle).expect("stored bytes"), STORED_LIFECYCLE);

        let replication = PersistedReplicationConfiguration::decode_config_xml(STORED_REPLICATION).expect("stored replication");
        let answered = stored_config(&replication, parse_replication_dto).expect("replication answer");
        assert_eq!(serialize_replication_dto(&answered).expect("replication bytes"), STORED_REPLICATION);
    }

    #[test]
    fn a_stored_configuration_the_bridge_refuses_is_a_server_fault() {
        let lifecycle = PersistedLifecycleConfiguration::decode_config_xml(STORED_LIFECYCLE).expect("stored lifecycle");

        let error = stored_config(&lifecycle, |_| Err::<(), _>("refused")).expect_err("the bridge refused it");

        assert_eq!(error.code(), &S3ErrorCode::InternalError);
    }

    #[test]
    fn object_requests_reject_nul_and_stored_bucket_names_follow_the_gateway_floor() {
        let key = crate::app::storage_api::object_usecase::validate_object_key("a\0b", "HeadObject")
            .expect_err("a NUL is not a valid object key");
        assert_eq!(key.code(), &S3ErrorCode::InvalidArgument);
        let bucket = stored_bucket_name("a/b").expect_err("a separator is below the bucket floor");
        assert_eq!(bucket.code(), &S3ErrorCode::InternalError);
        assert_eq!(stored_bucket_name("sthree-x").expect("admitted name").as_str(), "sthree-x");
    }

    /// Keys at both length bounds, with every character up to U+02FF in one position, a leading or
    /// doubled slash and a dot segment: whatever the store's write rule admits, the floor
    /// represents unchanged.
    #[test]
    fn every_key_the_store_can_hold_is_represented_unchanged() {
        use crate::storage::storage_api::ecstore_bucket::utils::{
            check_object_name_for_length_and_slash, is_valid_object_prefix,
        };
        // The key half of the store's write rule (`check_put_object_args`).
        let store_holds = |key: &str| {
            check_object_name_for_length_and_slash("bucket", key).is_ok() && !key.is_empty() && is_valid_object_prefix(key)
        };
        let mut keys: Vec<String> = (0..=0x2ff).filter_map(char::from_u32).map(|ch| format!("a{ch}b")).collect();
        keys.extend(
            [
                "a".to_owned(),
                "a".repeat(1024),
                "\u{1F600}/x".to_owned(),
                "dir/".to_owned(),
                "a/./b".to_owned(),
                "a\tb\r\n".to_owned(),
                "&<>\"'".to_owned(),
            ]
            .into_iter()
            .chain(["/lead", "a//b", "a/../b", "a\0b", ""].map(str::to_owned)),
        );

        let held: Vec<&String> = keys.iter().filter(|key| store_holds(key)).collect();

        assert!(held.len() > 700, "the probe must exercise keys the store keeps: {}", held.len());
        for key in held {
            let materialized = stored_object_key(key).unwrap_or_else(|error| panic!("{key:?}: {error:?}"));
            assert_eq!(materialized.as_str(), key.as_str());
        }
    }

    #[test]
    fn a_key_the_floor_refuses_is_a_server_fault_not_a_gap_in_the_listing() {
        for key in [String::new(), "a".repeat(1025), "a\0b".to_owned()] {
            let error = stored_object_key(&key).expect_err(&key);
            assert_eq!(error.code(), &S3ErrorCode::InternalError, "{key:?}");
        }
    }

    #[test]
    fn a_timestamp_keeps_its_sub_second_part() {
        let at = OffsetDateTime::from_unix_timestamp_nanos(1_700_000_000_123_000_000).expect("valid timestamp");

        let converted = timestamp(at);

        assert_eq!((converted.secs(), converted.subsec_nanos()), (1_700_000_000, 123_000_000));
    }

    /// Stored tag spellings retain their expected forms across conversions and renderers.
    #[test]
    fn a_stored_tag_is_answered_as_main_answers_it_on_both_edges() {
        use rustfs_gateway_types::EtagRender;

        // Stored spelling, opaque value, weakness, legacy header, gateway header, and XML text.
        let rows = [
            ("abc", "abc", false, r#""abc""#, r#""abc""#, r#""abc""#),
            (r#""abc""#, "abc", false, r#""abc""#, r#""abc""#, r#""abc""#),
            (r#"W/"abc""#, "abc", true, r#"W/"abc""#, r#"W/"abc""#, r#""abc""#),
            ("abc-3", "abc-3", false, r#""abc-3""#, r#""abc-3""#, r#""abc-3""#),
            (r#""""#, "", false, r#""""#, r#""""#, r#""""#),
            ("", "", false, r#""""#, r#""""#, r#""""#),
            ("W/abc", "W/abc", false, r#""W/abc""#, r#""W/abc""#, r#""W/abc""#),
            ("a&b", "a&b", false, r#""a&b""#, r#""a&b""#, r#""a&b""#),
            (r#""abc"#, "\"abc", false, r#"""abc""#, r#""\"abc""#, r#"""abc""#),
            (r#"""abc"""#, "\"abc\"", false, r#"""abc"""#, r#""\"abc\"""#, r#"""abc"""#),
            (r#"w/"abc""#, "w/\"abc\"", false, r#""w/"abc"""#, r#""w/\"abc\"""#, r#""w/"abc"""#),
        ];
        // Every row is checked before the test fails, so one run names every row that differs.
        let mut differing = Vec::new();
        for (stored, opaque, weak, main_header, gateway_header, xml) in rows {
            let etag = stored_etag(stored);
            assert_eq!(stored_etag_owned(stored.to_owned()), etag, "stored_etag_owned mismatch for {stored:?}");
            let header_fact = crate::app::object::ResponseEtag {
                opaque: etag.opaque_tag().to_owned(),
                weak: etag.is_weak(),
            };
            let answered = (
                etag.opaque_tag() == opaque && etag.is_weak() == weak,
                header_fact.to_http_header().is_ok_and(|header| header == main_header),
                etag.render(EtagRender::HeaderQuoted) == gateway_header,
                etag.render(EtagRender::XmlQuoted) == xml,
            );
            if answered != (true, true, true, true) {
                differing.push((stored, answered));
            }
        }
        assert!(differing.is_empty(), "(stored tag, object header, gateway header, XML): {differing:?}");
        for edge in [r#"""#, r#"W/"abc"#] {
            assert_eq!(stored_etag_owned(edge.to_owned()), stored_etag(edge));
        }
    }

    #[test]
    fn stored_control_characters_are_preserved() {
        for stored in ["abc\u{1}def", "abc\ndef"] {
            let etag = stored_etag(stored);
            assert_eq!(etag.opaque_tag(), stored, "{stored:?}");
            assert!(!etag.is_weak(), "{stored:?}");
        }
    }

    /// A weak spelling with an empty tag remains readable.
    #[test]
    fn a_weak_stored_tag_the_gateway_cannot_hold_weak_is_answered_strong() {
        let etag = stored_etag(r#"W/"""#);

        assert!(!etag.is_weak());
        assert_eq!(etag.opaque_tag(), "");
    }
}
