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

//! ListObjectVersions: one page of a bucket's versions and its answer as the gateway's output types
//! hold it.
//!
//! Responsible for: reading the page (plain or table-isolated) and building the answer from the
//! stored values, raw.
//! NOT responsible for: `encoding-type=url` and the `max-keys` ceiling (the edge that writes the
//! answer), the authorization and its table snapshot (`storage/access_owned/listing_multipart.rs`),
//! or the `?metadata=true` listing (`listing.rs`).
//! Upstream: both S3 edges. Downstream: the store, `table_list_isolation`.

use super::list_objects::{listed_checksums, listed_etag_owned, listed_last_modified, listed_storage_class_owned};
use super::*;
use crate::app::storage_api::bucket_usecase::contract::list::ListOperations as _;
use rustfs_gateway_types::OpaqueString;
use rustfs_s3_types::S3Result;

type ListObjectVersionsInfo = StorageListObjectVersionsInfo<ObjectInfo>;

impl DefaultBucketUsecase {
    /// One page of ListObjectVersions.
    ///
    /// # Errors
    ///
    /// `InvalidArgument` for a negative `max-keys`; `NoSuchBucket`; otherwise the store's error.
    pub fn execute_list_object_versions<'a>(
        &'a self,
        envelope: RequestEnvelope,
        input: gateway_dto::ListObjectVersionsInput,
    ) -> BoxFuture<'a, S3Result<gateway_dto::ListObjectVersionsOutput>> {
        Box::pin(async move {
            self.execute_ordered_list_object_versions(envelope, input)
                .await
                .map(|(page, _)| page)
        })
    }

    /// Returns the split DTO lists and the original positions of their delete markers.
    pub(crate) fn execute_ordered_list_object_versions<'a>(
        &'a self,
        envelope: RequestEnvelope,
        input: gateway_dto::ListObjectVersionsInput,
    ) -> BoxFuture<'a, S3Result<(gateway_dto::ListObjectVersionsOutput, Vec<usize>)>> {
        tracing::Instrument::instrument(
            async move {
                let bucket = input.bucket.as_str().to_owned();
                let params = parse_list_object_versions_params(
                    input.prefix,
                    input.delimiter,
                    input.key_marker,
                    input.version_id_marker.map(|marker| marker.as_str().to_owned()),
                    input.max_keys,
                )?;
                let store = get_validated_store(&bucket).await?;
                let info = match envelope.table_list_access() {
                    Some(access) => {
                        table_list_isolation::list_object_versions(
                            store.clone(),
                            access,
                            table_list_isolation::ListObjectVersionsRequest {
                                bucket: &bucket,
                                prefix: &params.prefix,
                                key_marker: params.key_marker.as_deref(),
                                version_id_marker: params.version_id_marker.as_deref(),
                                delimiter: params.delimiter.as_deref(),
                                max_keys: params.page_size,
                            },
                        )
                        .await?
                    }
                    None => store
                        .list_object_versions(
                            &bucket,
                            &params.prefix,
                            params.key_marker.clone(),
                            params.version_id_marker.clone(),
                            params.delimiter.clone(),
                            params.page_size,
                        )
                        .await
                        .map_err(ApiError::from)?,
                };
                list_object_versions_output(info, &bucket, params, input.encoding_type)
            },
            tracing::debug_span!("execute_list_object_versions"),
        )
        .boxed()
    }
}

/// A null version surfaces as `Some(Uuid::nil())` on the client-facing `ObjectInfo`; AWS writes it
/// as the literal `null`, and a nil UUID never reaches the wire (issue #6745).
fn listed_version_id(version_id: Option<uuid::Uuid>) -> OpaqueString {
    OpaqueString::from(
        version_id
            .filter(|id| !id.is_nil())
            .map_or_else(|| "null".to_owned(), |id| id.to_string()),
    )
}

/// The ListObjectVersions answer for one page the store returned.
///
/// # Errors
///
/// `InternalError` for a stored value the answer cannot carry.
fn list_object_versions_output(
    info: ListObjectVersionsInfo,
    bucket: &str,
    params: ListObjectVersionsParams,
    encoding_type: Option<gateway_dto::EncodingType>,
) -> S3Result<(gateway_dto::ListObjectVersionsOutput, Vec<usize>)> {
    let (version_count, delete_count) = info.objects.iter().fold((0usize, 0usize), |(v, d), object| {
        if object.name.is_empty() {
            (v, d)
        } else if object.delete_marker {
            (v, d + 1)
        } else {
            (v + 1, d)
        }
    });
    let mut versions = Vec::with_capacity(version_count);
    let mut delete_markers = Vec::with_capacity(delete_count);
    let mut positions = Vec::with_capacity(delete_count);
    for object in info.objects {
        if object.name.is_empty() {
            continue;
        }
        let size = if object.delete_marker {
            0
        } else {
            object.get_actual_size_or_physical()
        };
        let (checksum_algorithm, checksum_type) = listed_checksums(&object);
        let ObjectInfo {
            name,
            mod_time,
            etag,
            storage_class,
            user_defined,
            delete_marker,
            version_id,
            is_latest,
            ..
        } = object;
        let key = dto_values::stored_object_key_owned(name)?;
        let last_modified = listed_last_modified(mod_time);
        if delete_marker {
            positions.push(versions.len() + delete_markers.len());
            delete_markers.push(gateway_dto::DeleteMarkerEntry {
                key,
                version_id: listed_version_id(version_id),
                is_latest,
                last_modified,
                owner: Some(dto_values::owner()),
            });
        } else {
            versions.push(gateway_dto::ObjectVersion {
                key,
                last_modified,
                size,
                version_id: listed_version_id(version_id),
                is_latest,
                e_tag: listed_etag_owned(etag, &user_defined),
                checksum_algorithm,
                checksum_type,
                storage_class: listed_storage_class_owned(storage_class),
                owner: Some(dto_values::owner()),
                ..Default::default()
            });
        }
    }
    let page = gateway_dto::ListObjectVersionsOutput {
        is_truncated: info.is_truncated,
        max_keys: params.max_keys,
        delimiter: params.delimiter,
        encoding_type,
        key_marker: params.key_marker.unwrap_or_default(),
        version_id_marker: OpaqueString::from(params.version_id_marker.unwrap_or_default()),
        name: dto_values::stored_bucket_name(bucket)?,
        prefix: params.prefix,
        common_prefixes: info
            .prefixes
            .into_iter()
            .map(|prefix| gateway_dto::CommonPrefix { prefix })
            .collect(),
        versions,
        delete_markers,
        // Only a marker that is set: an empty one breaks S3 clients that page on it.
        next_key_marker: info.next_marker.filter(|marker| !marker.is_empty()),
        next_version_id_marker: info
            .next_version_idmarker
            .filter(|marker| !marker.is_empty())
            .map(OpaqueString::from),
        ..Default::default()
    };
    Ok((page, positions))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::bucket_usecase::test_support::owned_envelope;
    use rustfs_gateway_types::BucketName;
    use rustfs_s3_types::S3ErrorCode;

    fn entry(name: &str) -> ObjectInfo {
        ObjectInfo {
            name: name.to_owned(),
            mod_time: Some(time::OffsetDateTime::UNIX_EPOCH),
            storage_class: Some("STANDARD".to_owned()),
            ..Default::default()
        }
    }

    fn params(key_marker: Option<&str>, version_id_marker: Option<&str>, max_keys: i32) -> ListObjectVersionsParams {
        parse_list_object_versions_params(
            Some("prefix-a".to_owned()),
            Some("/".to_owned()),
            key_marker.map(str::to_owned),
            version_id_marker.map(str::to_owned),
            Some(max_keys),
        )
        .expect("valid parameters")
    }

    fn output(info: ListObjectVersionsInfo, params: ListObjectVersionsParams) -> gateway_dto::ListObjectVersionsOutput {
        list_object_versions_output(info, "bucket-a", params, None)
            .expect("a representable page")
            .0
    }

    #[test]
    fn versions_delete_markers_and_markers_are_answered_raw() {
        let info = ListObjectVersionsInfo {
            is_truncated: true,
            next_marker: Some(String::new()),
            next_version_idmarker: Some("next-version-id".to_owned()),
            objects: vec![
                ObjectInfo {
                    size: 10,
                    etag: Some("etag-a".to_owned()),
                    version_id: Some(uuid::Uuid::nil()),
                    is_latest: true,
                    ..entry("logs and more/obj-a")
                },
                entry(""),
                ObjectInfo {
                    delete_marker: true,
                    ..entry("obj-delete-marker")
                },
                ObjectInfo {
                    delete_marker: true,
                    version_id: Some(uuid::Uuid::nil()),
                    is_latest: true,
                    ..entry("obj-null-delete-marker")
                },
            ],
            prefixes: vec!["photos and more/".to_owned()],
        };

        let (output, positions) =
            list_object_versions_output(info, "bucket-a", params(Some("marker a"), Some("version-marker-a"), 123), None)
                .expect("a mixed page");
        assert_eq!(positions, [1, 2]);

        assert!(output.is_truncated);
        assert_eq!(output.max_keys, 123);
        assert_eq!(output.name.as_str(), "bucket-a");
        assert_eq!(output.prefix, "prefix-a");
        assert_eq!(output.delimiter.as_deref(), Some("/"));
        assert_eq!(output.key_marker, "marker a");
        assert_eq!(output.version_id_marker.as_str(), "version-marker-a");
        assert_eq!(output.next_key_marker, None, "an empty marker is left out");
        assert_eq!(output.next_version_id_marker.as_ref().map(OpaqueString::as_str), Some("next-version-id"));
        assert_eq!(output.versions.len(), 1);
        assert_eq!(output.versions[0].key.as_str(), "logs and more/obj-a");
        // A null version's synthesized nil UUID is the literal `null` (issue #6745).
        assert_eq!(output.versions[0].version_id.as_str(), "null");
        assert_eq!(output.versions[0].size, 10);
        let markers: Vec<_> = output
            .delete_markers
            .iter()
            .map(|marker| (marker.key.as_str(), marker.version_id.as_str(), marker.is_latest))
            .collect();
        assert_eq!(markers, [("obj-delete-marker", "null", false), ("obj-null-delete-marker", "null", true)]);
        assert_eq!(output.common_prefixes[0].prefix, "photos and more/");
    }

    #[test]
    fn versions_and_delete_markers_name_the_owner() {
        use rustfs_gateway::{Limits, MetaView, OperationCodec, ResponseBody, TargetKind, WireRequest};

        let info = ListObjectVersionsInfo {
            objects: vec![
                entry("obj-a"),
                ObjectInfo {
                    delete_marker: true,
                    is_latest: true,
                    ..entry("obj-a")
                },
            ],
            ..Default::default()
        };

        let output = output(info, params(None, None, 100));

        for owner in [
            output.versions[0].owner.as_ref().expect("a version names its owner"),
            output.delete_markers[0]
                .owner
                .as_ref()
                .expect("a delete marker names its owner"),
        ] {
            assert_eq!(owner.id, dto_values::owner().id);
            assert_eq!(owner.display_name, dto_values::owner().display_name);
        }

        let request = http::Request::get("http://localhost/bucket?versions")
            .header(http::header::HOST, "localhost")
            .body(bytes::Bytes::new())
            .expect("request");
        let wire = WireRequest::accept(request, &Limits::default()).expect("wire request");
        let view = MetaView::of(&wire, TargetKind::Bucket)
            .expect("view")
            .with_rustfs_response_layout();
        let encoded = gateway_dto::ListObjectVersions::encode(output, &view, 200).expect("ListObjectVersions must encode");
        let ResponseBody::Complete(bytes) = encoded.body else {
            panic!("ListObjectVersions must return an XML document");
        };
        let xml = String::from_utf8(bytes).expect("ListObjectVersions XML must be UTF-8");
        let owner_id = dto_values::owner().id.expect("owner id");
        assert_eq!(xml.matches("<Owner>").count(), 2, "unexpected XML: {xml}");
        assert!(xml.contains(&format!("<ID>{owner_id}</ID>")), "unexpected XML: {xml}");
    }

    #[test]
    fn a_version_lists_its_logical_size_not_its_stored_size() {
        let mut compressed = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut compressed,
            rustfs_utils::http::SUFFIX_COMPRESSION,
            "klauspost/compress/s2".to_owned(),
        );
        rustfs_utils::http::insert_str(&mut compressed, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "307200".to_owned());
        let encrypted = HashMap::from([
            ("x-amz-server-side-encryption".to_owned(), "AES256".to_owned()),
            ("x-rustfs-encryption-original-size".to_owned(), "4096".to_owned()),
        ]);
        let info = ListObjectVersionsInfo {
            objects: vec![
                ObjectInfo {
                    size: 106,
                    user_defined: Arc::new(compressed),
                    ..entry("compressed")
                },
                ObjectInfo {
                    size: 4128,
                    user_defined: Arc::new(encrypted),
                    ..entry("encrypted")
                },
                ObjectInfo {
                    size: 7,
                    ..entry("plain")
                },
            ],
            ..Default::default()
        };

        let output = output(info, params(None, None, 10));

        let sizes: Vec<_> = output
            .versions
            .iter()
            .map(|version| (version.key.as_str(), version.size))
            .collect();
        assert_eq!(sizes, [("compressed", 307200), ("encrypted", 4096), ("plain", 7)]);
    }

    #[test]
    fn next_key_marker_is_the_plain_last_key() {
        let info = ListObjectVersionsInfo {
            is_truncated: true,
            next_marker: Some("obj-b".to_owned()),
            next_version_idmarker: Some("null".to_owned()),
            objects: vec![entry("obj-a"), entry("obj-b")],
            prefixes: Vec::new(),
        };

        let output = output(info, params(None, None, 2));

        assert_eq!(output.next_key_marker.as_deref(), Some("obj-b"));
        assert_eq!(output.next_version_id_marker.as_ref().map(OpaqueString::as_str), Some("null"));
        assert_eq!((output.key_marker.as_str(), output.version_id_marker.as_str()), ("", ""));
    }

    #[test]
    fn an_encryption_fingerprint_and_a_legacy_storage_label_are_never_listed() {
        let fingerprinted = ObjectInfo {
            etag: Some("0123456789abcdef0123456789abcdef".to_owned()),
            user_defined: Arc::new(HashMap::from([("x-amz-server-side-encryption".to_owned(), "aws:kms".to_owned())])),
            ..entry("kms")
        };
        let file_info = rustfs_filemeta::FileInfo {
            name: "legacy-object".to_owned(),
            version_id: Some(uuid::Uuid::from_u128(1)),
            mod_time: Some(time::OffsetDateTime::UNIX_EPOCH),
            metadata: HashMap::from([(rustfs_utils::http::headers::AMZ_STORAGE_CLASS.to_owned(), "STANDARD_IA".to_owned())]),
            ..Default::default()
        };
        let labelled = ObjectInfo::from_file_info(&file_info, "bucket", "legacy-object", true);
        let info = ListObjectVersionsInfo {
            objects: vec![fingerprinted, labelled],
            ..Default::default()
        };

        let output = output(info, params(None, None, 1000));

        assert!(output.versions[0].e_tag.is_none());
        assert_eq!(output.versions[1].storage_class.as_str(), "STANDARD");
    }

    #[test]
    fn an_unheld_fact_of_a_version_or_delete_marker_stays_unheld() {
        use rustfs_gateway_types::WirePlaceholder as _;
        let info = ListObjectVersionsInfo {
            objects: vec![
                ObjectInfo {
                    mod_time: None,
                    storage_class: None,
                    ..entry("version")
                },
                ObjectInfo {
                    mod_time: None,
                    delete_marker: true,
                    ..entry("marker")
                },
            ],
            ..Default::default()
        };

        let output = output(info, params(None, None, 1000));

        assert!(output.versions[0].last_modified.is_wire_placeholder());
        assert!(output.versions[0].storage_class.is_wire_placeholder());
        assert!(output.delete_markers[0].last_modified.is_wire_placeholder());
    }

    #[tokio::test]
    async fn list_object_versions_refuses_a_negative_max_keys_before_the_store() {
        let input = gateway_dto::ListObjectVersionsInput {
            bucket: BucketName::new("test-bucket").expect("bucket"),
            max_keys: Some(-1),
            ..Default::default()
        };

        let err = DefaultBucketUsecase::without_context()
            .execute_list_object_versions(owned_envelope(http::Method::GET), input)
            .await
            .expect_err("a negative page size");
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
    }

    #[tokio::test]
    async fn list_object_versions_returns_internal_error_when_the_store_is_not_initialized() {
        let input = gateway_dto::ListObjectVersionsInput {
            bucket: BucketName::new("test-bucket").expect("bucket"),
            ..Default::default()
        };

        let err = DefaultBucketUsecase::without_context()
            .execute_list_object_versions(owned_envelope(http::Method::GET), input)
            .await
            .expect_err("no store");
        assert_eq!(err.code(), &S3ErrorCode::InternalError);
    }

    #[test]
    #[serial_test::serial]
    fn list_object_versions_rejects_invalid_version_id_marker_with_bad_request_and_handles_control_delimiter() {
        use crate::app::gating_test_env::{run_large_stack_test, shared_gating_ambient, shared_gating_ecstore};
        use crate::app::metadata_listing::{MetadataListQuery, VersionsQuery};
        use rustfs_gateway::{Limits, MetaView, OperationCodec, ResponseBody, TargetKind, WireRequest};

        run_large_stack_test("list-versions-invalid-marker", || async {
            let usecase = DefaultBucketUsecase::with_context(Some(shared_gating_ambient().await));
            let store = shared_gating_ecstore().await;
            let bucket = BucketName::new(format!("list-versions-marker-{}", uuid::Uuid::new_v4().simple())).unwrap();
            store
                .make_bucket(bucket.as_str(), &MakeBucketOptions::default())
                .await
                .unwrap();

            let err = usecase
                .execute_list_object_versions(
                    owned_envelope(http::Method::GET),
                    gateway_dto::ListObjectVersionsInput {
                        bucket: bucket.clone(),
                        key_marker: Some("k".to_owned()),
                        version_id_marker: Some(OpaqueString::from("v")),
                        delimiter: Some("\x0f".to_owned()),
                        max_keys: Some(8),
                        ..Default::default()
                    },
                )
                .await
                .expect_err("invalid version-id-marker must be rejected");
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
            assert_eq!(err.status_code(), Some(StatusCode::BAD_REQUEST));

            let metadata_err = usecase
                .list_object_versions_metadata(
                    &owned_envelope(http::Method::GET),
                    VersionsQuery {
                        listing: MetadataListQuery {
                            bucket: bucket.as_str().to_owned(),
                            delimiter: Some("\x0f".to_owned()),
                            max_keys: Some(8),
                            ..Default::default()
                        },
                        key_marker: Some("k".to_owned()),
                        version_id_marker: Some("v".to_owned()),
                    },
                )
                .await
                .expect_err("metadata listing must reject invalid version-id-marker");
            assert_eq!(metadata_err.code(), &S3ErrorCode::InvalidArgument);
            assert_eq!(metadata_err.status_code(), Some(StatusCode::BAD_REQUEST));

            let output = usecase
                .execute_list_object_versions(
                    owned_envelope(http::Method::GET),
                    gateway_dto::ListObjectVersionsInput {
                        bucket: bucket.clone(),
                        key_marker: Some("k".to_owned()),
                        version_id_marker: Some(OpaqueString::from("null")),
                        delimiter: Some("\x0f".to_owned()),
                        max_keys: Some(8),
                        ..Default::default()
                    },
                )
                .await
                .expect("valid version-id-marker with control delimiter must succeed");
            assert_eq!(output.delimiter.as_deref(), Some("\x0f"));

            let request = http::Request::get(format!("http://localhost/{}?versions&delimiter=%0F", bucket.as_str()))
                .header(http::header::HOST, "localhost")
                .body(bytes::Bytes::new())
                .unwrap();
            let wire = WireRequest::accept(request, &Limits::default()).unwrap();
            let view = MetaView::of(&wire, TargetKind::Bucket).unwrap().with_rustfs_response_layout();
            let encoded =
                gateway_dto::ListObjectVersions::encode(output, &view, 200).expect("control delimiter response must encode");
            assert_eq!(encoded.status, StatusCode::OK);
            let ResponseBody::Complete(bytes) = encoded.body else {
                panic!("ListObjectVersions must return an XML document");
            };
            let xml = String::from_utf8(bytes).expect("ListObjectVersions XML must be UTF-8");
            assert!(xml.contains("<Delimiter>%0F</Delimiter>"), "unexpected XML: {xml}");

            let metadata_output = usecase
                .list_object_versions_metadata(
                    &owned_envelope(http::Method::GET),
                    VersionsQuery {
                        listing: MetadataListQuery {
                            bucket: bucket.as_str().to_owned(),
                            delimiter: Some("\x0f".to_owned()),
                            max_keys: Some(8),
                            ..Default::default()
                        },
                        key_marker: Some("k".to_owned()),
                        version_id_marker: None,
                    },
                )
                .await
                .expect("metadata listing with control delimiter must succeed");
            metadata_output
                .to_xml()
                .expect("metadata listing XML with control delimiter must serialize");
        });
    }
}
