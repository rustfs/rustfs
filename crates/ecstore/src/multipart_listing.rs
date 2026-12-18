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

use crate::storage_api_contracts::multipart::MultipartInfo;
use time::OffsetDateTime;

enum MultipartListingEntry {
    Upload(MultipartInfo),
    CommonPrefix(String),
}

impl MultipartListingEntry {
    fn key(&self) -> &str {
        match self {
            Self::Upload(upload) => &upload.object,
            Self::CommonPrefix(prefix) => prefix,
        }
    }

    fn upload_id(&self) -> &str {
        match self {
            Self::Upload(upload) => &upload.upload_id,
            Self::CommonPrefix(_) => "",
        }
    }

    fn initiated(&self) -> Option<OffsetDateTime> {
        match self {
            Self::Upload(upload) => upload.initiated,
            Self::CommonPrefix(_) => None,
        }
    }
}

/// The creation time carried by a server-minted wire upload ID.
///
/// A wire ID is the base64url encoding of `<deployment>.<uuid>x<nanos>`; the
/// raw upload ID's nanosecond suffix is the creation time used for ordering.
/// A legacy or forged ID has no parseable time, and the caller falls back to
/// the upload-id ordering.
fn upload_id_initiated(upload_id: &str) -> Option<OffsetDateTime> {
    let decoded = base64_simd::URL_SAFE_NO_PAD.decode_to_vec(upload_id.as_bytes()).ok()?;
    let decoded = std::str::from_utf8(&decoded).ok()?;
    let (_, nanos) = decoded.rsplit_once('x')?;
    let nanos: i128 = nanos.parse().ok()?;
    OffsetDateTime::from_unix_timestamp_nanos(nanos).ok()
}

pub(crate) struct MultipartListingPage {
    pub(crate) uploads: Vec<MultipartInfo>,
    pub(crate) common_prefixes: Vec<String>,
    pub(crate) is_truncated: bool,
    pub(crate) next_key_marker: Option<String>,
    pub(crate) next_upload_id_marker: Option<String>,
}

pub(crate) fn paginate_multipart_listing(
    uploads: Vec<MultipartInfo>,
    common_prefixes: Vec<String>,
    key_marker: Option<&str>,
    upload_id_marker: Option<&str>,
    max_uploads: usize,
    source_truncated: bool,
) -> MultipartListingPage {
    // The marker's creation time may come from its own listing entry when its wire
    // ID predates the timestamp suffix: the store fills `initiated` from metadata.
    // Only when the marker is absent from the page (for example, it was aborted or
    // completed between pages) do we fall back to the legacy upload-id order, and
    // then use that order consistently for both sorting and filtering.
    let marker_initiated = upload_id_marker.and_then(|marker| {
        upload_id_initiated(marker).or_else(|| {
            key_marker.and_then(|key_marker| {
                uploads
                    .iter()
                    .find(|upload| upload.object == key_marker && upload.upload_id == marker)
                    .and_then(|upload| upload.initiated)
            })
        })
    });
    let creation_time_order = key_marker.is_none() || upload_id_marker.is_none() || marker_initiated.is_some();
    let mut entries = uploads
        .into_iter()
        .map(MultipartListingEntry::Upload)
        .chain(common_prefixes.into_iter().map(MultipartListingEntry::CommonPrefix))
        .filter(|entry| match key_marker {
            None => true,
            Some(key_marker) => match entry {
                MultipartListingEntry::CommonPrefix(prefix) => prefix.as_str() > key_marker,
                MultipartListingEntry::Upload(upload) => {
                    upload.object.as_str() > key_marker
                        || (upload.object == key_marker
                            && upload_id_marker.is_some_and(|marker| match marker_initiated {
                                Some(marker_initiated) => {
                                    (upload.initiated, upload.upload_id.as_str()) > (Some(marker_initiated), marker)
                                }
                                None => upload.upload_id.as_str() > marker,
                            }))
                }
            },
        })
        .collect::<Vec<_>>();
    entries.sort_by(|left, right| {
        left.key().cmp(right.key()).then_with(|| {
            if creation_time_order {
                left.initiated()
                    .cmp(&right.initiated())
                    .then_with(|| left.upload_id().cmp(right.upload_id()))
            } else {
                left.upload_id().cmp(right.upload_id())
            }
        })
    });
    entries.dedup_by(|left, right| {
        std::mem::discriminant(left) == std::mem::discriminant(right)
            && left.key() == right.key()
            && left.upload_id() == right.upload_id()
    });

    // A zero-size page is empty and complete by definition: AWS answers max-uploads=0 with
    // IsTruncated=false and no next markers even when uploads exist.
    let is_truncated = max_uploads > 0 && (source_truncated || entries.len() > max_uploads);
    entries.truncate(max_uploads);

    let (next_key_marker, next_upload_id_marker) = if is_truncated {
        entries.last().map_or((None, None), |entry| match entry {
            MultipartListingEntry::Upload(upload) => (Some(upload.object.clone()), Some(upload.upload_id.clone())),
            MultipartListingEntry::CommonPrefix(prefix) => (Some(prefix.clone()), None),
        })
    } else {
        (None, None)
    };

    let mut page = MultipartListingPage {
        uploads: Vec::new(),
        common_prefixes: Vec::new(),
        is_truncated,
        next_key_marker,
        next_upload_id_marker,
    };
    for entry in entries {
        match entry {
            MultipartListingEntry::Upload(upload) => page.uploads.push(upload),
            MultipartListingEntry::CommonPrefix(prefix) => page.common_prefixes.push(prefix),
        }
    }
    page
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire_upload_id(uuid: &str, nanos: i128) -> String {
        let raw = format!("{uuid}x{nanos}");
        base64_simd::URL_SAFE_NO_PAD.encode_to_string(format!("deployment.{raw}").as_bytes())
    }

    fn upload(object: &str, uuid: &str, nanos: i128) -> MultipartInfo {
        MultipartInfo {
            object: object.to_owned(),
            upload_id: wire_upload_id(uuid, nanos),
            initiated: OffsetDateTime::from_unix_timestamp_nanos(nanos).ok(),
            ..Default::default()
        }
    }

    fn exact_uploads(page: &MultipartListingPage) -> Vec<&str> {
        page.uploads.iter().map(|upload| upload.upload_id.as_str()).collect()
    }

    #[test]
    fn ordering_uses_creation_time_not_the_wire_upload_id() {
        // UUIDs are chosen so upload-id order is the reverse of creation time.
        let uploads = vec![
            upload("key", "z", 1_000_000_000),
            upload("key", "m", 2_000_000_000),
            upload("key", "a", 3_000_000_000),
        ];
        let expected = vec![
            wire_upload_id("z", 1_000_000_000),
            wire_upload_id("m", 2_000_000_000),
            wire_upload_id("a", 3_000_000_000),
        ];
        let mut by_upload_id = expected.clone();
        by_upload_id.sort();
        assert_ne!(by_upload_id, expected, "the fixture must distinguish creation order from upload-id order");

        let page = paginate_multipart_listing(uploads, Vec::new(), None, None, 10, false);
        assert_eq!(exact_uploads(&page), expected.iter().map(String::as_str).collect::<Vec<_>>());
    }

    #[test]
    fn marker_filters_by_creation_time_and_reports_the_next_upload() {
        // Creation order is m, a, z while upload-id order is z, a, m; the marker is a.
        let first = upload("key", "m", 1_000_000_000);
        let marker_upload = upload("key", "a", 2_000_000_000);
        let third = upload("key", "z", 3_000_000_000);
        let marker = marker_upload.upload_id.clone();
        let mut by_upload_id = vec![
            first.upload_id.clone(),
            marker_upload.upload_id.clone(),
            third.upload_id.clone(),
        ];
        by_upload_id.sort();
        assert_ne!(
            by_upload_id,
            vec![
                first.upload_id.clone(),
                marker_upload.upload_id.clone(),
                third.upload_id.clone()
            ],
            "the fixture must distinguish creation order from upload-id order"
        );

        let page = paginate_multipart_listing(
            vec![third.clone(), first, marker_upload],
            Vec::new(),
            Some("key"),
            Some(marker.as_str()),
            10,
            false,
        );
        assert_eq!(exact_uploads(&page), vec![third.upload_id.as_str()]);
        assert!(!page.is_truncated);
    }

    #[test]
    fn pagination_carries_the_last_created_upload_as_the_next_marker() {
        // Creation order is m, a, z while upload-id order is z, a, m.
        let first = upload("key", "m", 1_000_000_000);
        let second = upload("key", "a", 2_000_000_000);
        let third = upload("key", "z", 3_000_000_000);
        let first_id = first.upload_id.clone();

        let page = paginate_multipart_listing(vec![third, second, first], Vec::new(), None, None, 1, false);
        assert_eq!(exact_uploads(&page), vec![first_id.as_str()]);
        assert!(page.is_truncated);
        assert_eq!(page.next_key_marker.as_deref(), Some("key"));
        assert_eq!(page.next_upload_id_marker.as_deref(), Some(first_id.as_str()));

        let next = paginate_multipart_listing(
            vec![upload("key", "a", 2_000_000_000), upload("key", "z", 3_000_000_000)],
            Vec::new(),
            page.next_key_marker.as_deref(),
            page.next_upload_id_marker.as_deref(),
            10,
            false,
        );
        assert_eq!(next.uploads.len(), 2);
    }

    #[test]
    fn a_legacy_marker_without_a_creation_time_keeps_upload_id_ordering() {
        let uploads = vec![
            MultipartInfo {
                object: "key".to_owned(),
                upload_id: "a".to_owned(),
                ..Default::default()
            },
            MultipartInfo {
                object: "key".to_owned(),
                upload_id: "b".to_owned(),
                ..Default::default()
            },
            MultipartInfo {
                object: "key".to_owned(),
                upload_id: "c".to_owned(),
                ..Default::default()
            },
        ];
        let page = paginate_multipart_listing(uploads, Vec::new(), Some("key"), Some("b"), 10, false);
        assert_eq!(exact_uploads(&page), vec!["c"]);
    }

    #[test]
    fn a_timestampless_marker_takes_its_creation_time_from_its_listing_entry() {
        // The marker predates timestamped wire IDs, but the store still lists it with
        // its metadata time. Creation order is z, m, a while upload-id order is a, m, z.
        let first = MultipartInfo {
            object: "key".to_owned(),
            upload_id: "z".to_owned(),
            initiated: OffsetDateTime::from_unix_timestamp(1).ok(),
            ..Default::default()
        };
        let marker_upload = MultipartInfo {
            object: "key".to_owned(),
            upload_id: "m".to_owned(),
            initiated: OffsetDateTime::from_unix_timestamp(2).ok(),
            ..Default::default()
        };
        let third = MultipartInfo {
            object: "key".to_owned(),
            upload_id: "a".to_owned(),
            initiated: OffsetDateTime::from_unix_timestamp(3).ok(),
            ..Default::default()
        };

        let page = paginate_multipart_listing(vec![third, first, marker_upload], Vec::new(), Some("key"), Some("m"), 10, false);
        // Upload-id filtering would wrongly drop "a"; the marker's own creation time
        // keeps the upload made after it.
        assert_eq!(exact_uploads(&page), vec!["a"]);
    }

    #[test]
    fn a_timestampless_marker_absent_from_the_page_keeps_upload_id_ordering() {
        // The marker upload was aborted or completed between pages, so its creation
        // time is unknown: sorting and filtering must both use upload-id order.
        let first = MultipartInfo {
            object: "key".to_owned(),
            upload_id: "a".to_owned(),
            initiated: OffsetDateTime::from_unix_timestamp(3).ok(),
            ..Default::default()
        };
        let second = MultipartInfo {
            object: "key".to_owned(),
            upload_id: "z".to_owned(),
            initiated: OffsetDateTime::from_unix_timestamp(1).ok(),
            ..Default::default()
        };

        let page = paginate_multipart_listing(vec![first, second], Vec::new(), Some("key"), Some("m"), 10, false);
        assert_eq!(exact_uploads(&page), vec!["z"]);
    }
}
