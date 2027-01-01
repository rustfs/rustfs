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

//! Read the stored object attributes requested by either S3 edge.

use super::head::ResponseEtag;
use super::*;
use crate::app::{Answered, RequestEnvelope};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};

const ETAG: &str = "ETag";
const CHECKSUM: &str = "Checksum";
const OBJECT_PARTS: &str = "ObjectParts";
const STORAGE_CLASS: &str = "StorageClass";
const OBJECT_SIZE: &str = "ObjectSize";

/// Decoded inputs preserve the version spelling and the raw attribute choices until use.
/// Customer key material must never be rendered as Debug output.
pub(crate) struct GetObjectAttributesFields {
    pub(crate) bucket: String,
    pub(crate) key: String,
    pub(crate) version_id: Option<String>,
    pub(crate) object_attributes: Vec<String>,
    pub(crate) max_parts: Option<i32>,
    pub(crate) part_number_marker: Option<String>,
    pub(crate) sse_customer_key: Option<String>,
    pub(crate) sse_customer_key_md5: Option<String>,
}

/// Stored values are encoded by the response edge after the operation completes.
pub(crate) struct GetObjectAttributesOutputFacts {
    pub(crate) e_tag: Option<ResponseEtag>,
    pub(crate) last_modified: Option<OffsetDateTime>,
    pub(crate) version_id: Option<String>,
    pub(crate) storage_class: Option<String>,
    pub(crate) object_size: Option<i64>,
    pub(crate) checksum: Option<ResponseChecksums>,
    pub(crate) object_parts: Option<AttributesPartsFacts>,
}

pub(crate) struct AttributesPartsFacts {
    pub(crate) is_truncated: bool,
    pub(crate) max_parts: i32,
    pub(crate) next_part_number_marker: Option<i32>,
    pub(crate) part_number_marker: Option<i32>,
    pub(crate) parts: Vec<AttributesPartFacts>,
    pub(crate) total_parts_count: i32,
}

pub(crate) struct AttributesPartFacts {
    pub(crate) part_number: Option<i32>,
    pub(crate) size: i64,
    pub(crate) checksums: ResponseChecksums,
}

impl DefaultObjectUsecase {
    pub(crate) async fn execute_get_object_attributes(
        &self,
        envelope: RequestEnvelope,
        input: GetObjectAttributesFields,
    ) -> S3Result<Answered<GetObjectAttributesOutputFacts>> {
        RequestEnvelope::audit_only_operation(envelope, S3Operation::GetObjectAttributes, StatusCode::OK, |envelope| {
            self.get_object_attributes_inner(envelope, input)
        })
        .await
    }

    async fn get_object_attributes_inner(
        &self,
        envelope: RequestEnvelope,
        input: GetObjectAttributesFields,
    ) -> S3Result<Answered<GetObjectAttributesOutputFacts>> {
        let GetObjectAttributesFields {
            bucket,
            key,
            version_id,
            object_attributes,
            max_parts,
            part_number_marker,
            sse_customer_key,
            sse_customer_key_md5,
        } = input;

        validate_object_attributes(&object_attributes)?;

        let Some(store) = self.object_store() else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init"));
        };

        let headers = envelope.headers();
        let mut opts = get_opts(&bucket, &key, version_id, None, headers)
            .await
            .map_err(ApiError::from)?;
        let requested = |name| object_attributes_requested(&object_attributes, name);
        opts.include_part_checksums = requested(OBJECT_PARTS);

        let info = match store.get_object_info(&bucket, &key, &opts).await {
            Ok(info) => info,
            Err(err) => {
                if is_err_object_not_found(&err) || is_err_version_not_found(&err) {
                    if is_dir_object(&key) {
                        let has_children = match probe_prefix_has_children(store, &bucket, &key, false).await {
                            Ok(has_children) => has_children,
                            Err(e) => {
                                error!(
                                    "Failed to probe children for object attributes (bucket: {}, key: {}): {}",
                                    bucket, key, e
                                );
                                false
                            }
                        };
                        let msg = head_prefix_not_found_message(&bucket, &key, has_children);
                        return Err(S3Error::with_message(S3ErrorCode::NoSuchKey, msg));
                    }
                    return Err(S3Error::new(S3ErrorCode::NoSuchKey));
                }
                return Err(ApiError::from(err).into());
            }
        };

        if info.delete_marker {
            if opts.version_id.is_none() {
                return Err(S3Error::new(S3ErrorCode::NoSuchKey));
            }
            return Err(S3Error::new(S3ErrorCode::MethodNotAllowed));
        }

        validate_ssec_for_read(&info.user_defined, sse_customer_key.as_ref(), sse_customer_key_md5.as_ref())?;

        let storage_class = response_storage_class_for_object_attributes(&info, &info.user_defined, requested(STORAGE_CLASS));
        let e_tag = if requested(ETAG) {
            info.etag.as_deref().map(ResponseEtag::from_stored)
        } else {
            None
        };
        let object_size = if requested(OBJECT_SIZE) {
            Some(info.get_actual_size().map_err(ApiError::from)?)
        } else {
            None
        };
        let checksum = if requested(CHECKSUM) {
            let (checksums, is_multipart) = info.decrypt_checksums(0, headers).map_err(ApiError::from)?;
            let mut checksum = classify_response_checksums(checksums, is_multipart);
            if checksum.checksum_type.as_deref() == Some("COMPOSITE") {
                strip_composite_suffix(&mut checksum);
            }
            Some(checksum)
        } else {
            None
        };
        let object_parts = if requested(OBJECT_PARTS) && info.is_multipart() {
            let has_checksums = object_has_checksums(&info, headers);
            Some(read_parts(&info, headers, part_number_marker.as_deref(), max_parts, has_checksums)?)
        } else {
            None
        };

        let output = GetObjectAttributesOutputFacts {
            e_tag,
            last_modified: info.mod_time,
            version_id: s3_response_version_id(info.version_id),
            storage_class,
            object_size,
            checksum,
            object_parts,
        };

        Ok(Answered::new(output))
    }
}

fn object_has_checksums(info: &ObjectInfo, headers: &HeaderMap) -> bool {
    info.decrypt_checksums(0, headers)
        .is_ok_and(|(checksums, _)| !checksums.is_empty())
        || info
            .parts
            .iter()
            .any(|part| part.checksums.as_ref().is_some_and(|checksums| !checksums.is_empty()))
}

fn read_parts(
    info: &ObjectInfo,
    headers: &HeaderMap,
    part_number_marker: Option<&str>,
    max_parts: Option<i32>,
    include_parts: bool,
) -> S3Result<AttributesPartsFacts> {
    // Legacy headers have already decoded this as an i32. Native marker text is
    // only parsed when a stored multipart object actually needs a page.
    let part_number_marker = part_number_marker
        .map(str::parse::<i32>)
        .transpose()
        .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid part-number-marker"))?;
    let requested_marker = part_number_marker.unwrap_or(0);
    let params = parse_list_parts_params(part_number_marker, max_parts)?;
    if !include_parts {
        let max_parts = i32::try_from(params.max_parts)
            .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "max-parts value is out of range"))?;
        return parts_count_only(info, max_parts);
    }
    let mut parts = Vec::new();
    // A marker is an exclusive lower bound, even between nonconsecutive parts.
    let marker = params.part_number_marker.filter(|&value| value != 0);
    let start_at = marker.map_or(0, |value| info.parts.partition_point(|part| part.number <= value));

    let max_parts = i32::try_from(params.max_parts)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "max-parts value is out of range"))?;
    let end = (start_at + params.max_parts).min(info.parts.len());

    for part in &info.parts[start_at..end] {
        let (checksums, is_multipart) = info.decrypt_checksums(part.number, headers).map_err(ApiError::from)?;
        let checksums = classify_response_checksums(checksums, is_multipart);
        let size = if part.actual_size > 0 {
            part.actual_size
        } else {
            part.size
                .try_into()
                .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Part size value is out of range"))?
        };
        parts.push(AttributesPartFacts {
            part_number: i32::try_from(part.number).ok(),
            size,
            checksums,
        });
    }

    Ok(AttributesPartsFacts {
        is_truncated: end < info.parts.len(),
        max_parts,
        next_part_number_marker: Some(parts.last().and_then(|part| part.part_number).unwrap_or(0)),
        part_number_marker: Some(requested_marker),
        parts,
        total_parts_count: i32::try_from(info.parts.len())
            .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Part count is out of range"))?,
    })
}

fn parts_count_only(info: &ObjectInfo, max_parts: i32) -> S3Result<AttributesPartsFacts> {
    Ok(AttributesPartsFacts {
        is_truncated: false,
        max_parts,
        next_part_number_marker: None,
        part_number_marker: None,
        parts: Vec::new(),
        total_parts_count: i32::try_from(info.parts.len())
            .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Part count is out of range"))?,
    })
}

fn strip_composite_suffix(checksums: &mut super::shared::ResponseChecksums) {
    fn strip(value: &mut Option<String>) {
        if let Some(text) = value.as_deref()
            && let Some((digest, count)) = text.rsplit_once('-')
            && !count.is_empty()
            && count.bytes().all(|byte| byte.is_ascii_digit())
        {
            *value = Some(digest.to_owned());
        }
    }
    for value in [
        &mut checksums.crc32,
        &mut checksums.crc32c,
        &mut checksums.sha1,
        &mut checksums.sha256,
        &mut checksums.crc64nvme,
    ] {
        strip(value);
    }
}

fn validate_object_attributes(object_attributes: &[String]) -> S3Result<()> {
    const NAMES: [&str; 5] = [ETAG, CHECKSUM, OBJECT_PARTS, STORAGE_CLASS, OBJECT_SIZE];
    let mut any = false;
    for value in object_attributes {
        for part in value.split(',') {
            let name = part.trim_matches(|c: char| c.is_whitespace() || c == '"' || c == '\'');
            if !NAMES.iter().any(|&known| name.eq_ignore_ascii_case(known)) {
                return Err(S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid attribute name specified."));
            }
            any = true;
        }
    }
    if !any {
        return Err(S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid attribute name specified."));
    }
    Ok(())
}

fn object_attributes_requested(object_attributes: &[String], name: &str) -> bool {
    object_attributes.iter().any(|value| {
        value.split(',').any(|part| {
            part.trim_matches(|c: char| c.is_whitespace() || c == '"' || c == '\'')
                .eq_ignore_ascii_case(name)
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn execute_get_object_attributes_returns_internal_error_when_store_uninitialized() {
        let fields = GetObjectAttributesFields {
            bucket: "test-bucket".to_owned(),
            key: "test-key".to_owned(),
            version_id: None,
            object_attributes: vec![ETAG.to_owned()],
            max_parts: None,
            part_number_marker: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
        };
        let envelope = RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: http::Method::GET,
                uri: http::Uri::from_static("/"),
                headers: http::HeaderMap::new(),
                credentials: None,
                region: None,
                service: None,
            },
            http::Extensions::new(),
        );
        let error = DefaultObjectUsecase::without_context()
            .execute_get_object_attributes(envelope, fields)
            .await
            .err()
            .expect("uninitialized store");
        assert_eq!(error.code(), &S3ErrorCode::InternalError);
    }

    #[test]
    fn object_attributes_reject_unknown_names() {
        validate_object_attributes(&[" 'eTAG' , \"oBJECTsIZE\" ".to_owned()]).expect("known names stay accepted");
        for selection in [
            vec![],
            vec!["Unknown".to_owned()],
            vec!["ETag,Bogus".to_owned()],
            vec!["".to_owned()],
            vec!["   ".to_owned()],
            vec![",,,".to_owned()],
        ] {
            let error = validate_object_attributes(&selection).expect_err("unknown attribute must be rejected");
            assert_eq!(error.code(), &S3ErrorCode::InvalidArgument);
            assert_eq!(error.message(), Some("Invalid attribute name specified."));
        }
    }

    #[test]
    fn object_has_checksums_requires_non_empty_visible_checksums() {
        let headers = HeaderMap::new();
        let mut info = ObjectInfo::default();
        assert!(!object_has_checksums(&info, &headers), "no checksum record");

        info.checksum = Some(bytes::Bytes::new());
        assert!(!object_has_checksums(&info, &headers), "empty checksum bytes");

        let part = |checksums| rustfs_filemeta::ObjectPartInfo {
            etag: "etag".to_owned(),
            number: 1,
            size: 1,
            actual_size: 1,
            mod_time: None,
            index: None,
            checksums,
            error: None,
            integrity: None,
            encrypted_etag: false,
            content_digest: None,
        };
        info.parts = Arc::new(vec![part(Some(HashMap::new()))]);
        assert!(!object_has_checksums(&info, &headers), "empty part checksum map");

        info.parts = Arc::new(vec![part(Some(HashMap::from([("ChecksumCRC32".to_owned(), "digest".to_owned())])))]);
        assert!(object_has_checksums(&info, &headers), "present part checksum");

        let checksum = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, b"hidden")
            .expect("test checksum should be valid");
        let mut encrypted = ObjectInfo {
            checksum: Some(checksum.to_bytes(&[])),
            user_defined: Arc::new(HashMap::from([("x-rustfs-encryption-key".to_owned(), "sealed".to_owned())])),
            ..Default::default()
        };
        encrypted.parts = Arc::new(Vec::new());
        assert!(
            !object_has_checksums(&encrypted, &headers),
            "encrypted checksum without plaintext visibility must not count"
        );
    }

    #[test]
    fn composite_attribute_checksums_drop_the_part_count_suffix() {
        let mut checksum = crate::app::object::shared::ResponseChecksums {
            crc32: Some("4fn9rQ==-2".to_owned()),
            sha256: Some("c2hhMjU2".to_owned()),
            checksum_type: Some("COMPOSITE".to_owned()),
            ..Default::default()
        };
        strip_composite_suffix(&mut checksum);
        assert_eq!(checksum.crc32.as_deref(), Some("4fn9rQ=="));
        assert_eq!(checksum.sha256.as_deref(), Some("c2hhMjU2"));
    }

    #[test]
    fn object_attributes_requested_with_single_value() {
        let selection = vec![ETAG.to_owned()];
        assert!(object_attributes_requested(&selection, ETAG));
        assert!(!object_attributes_requested(&selection, OBJECT_SIZE));
    }

    #[test]
    fn object_attributes_requested_with_comma_separated_values() {
        let selection = vec!["ObjectParts,etag".to_owned(), "StorageClass".to_owned()];
        assert!(object_attributes_requested(&selection, OBJECT_PARTS));
        assert!(object_attributes_requested(&selection, ETAG));
        assert!(!object_attributes_requested(&selection, OBJECT_SIZE));
    }

    #[test]
    fn object_attributes_requested_with_quotes_and_spaces() {
        let selection = vec!["'ObjectSize', \"Checksum\" , \"Etag\"".to_owned()];
        assert!(object_attributes_requested(&selection, OBJECT_SIZE));
        assert!(object_attributes_requested(&selection, CHECKSUM));
        assert!(object_attributes_requested(&selection, ETAG));
    }

    #[test]
    fn object_attributes_requested_returns_false_for_missing_name() {
        let selection = vec!["Checksum".to_owned()];
        assert!(!object_attributes_requested(&selection, OBJECT_SIZE));
    }
}
