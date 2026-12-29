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

//! ListObjectsV2 and ListObjects: one page of a bucket listing and its answer as the gateway's
//! output types hold it.
//!
//! Responsible for: reading the page (plain, table-isolated or merged with an on-demand migration
//! source) and building the answer from the stored values, raw.
//! NOT responsible for: `encoding-type=url` and the `max-keys` ceiling (the edge that writes the
//! answer: the gateway under its RustFS profile, the legacy edge in `storage/legacy_edge`), the
//! authorization and its table snapshot (`storage/access_owned/listing_multipart.rs`), or the
//! `?metadata=true` listings (`listing.rs`).
//! Upstream: both S3 edges. Downstream: the store, `bucket_list_through`, `table_list_isolation`.

use super::*;
use crate::app::storage_api::bucket_usecase::contract::list::ListOperations as _;
use rustfs_gateway_types::OpaqueString;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};

type ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>;

const LIST_CACHE_MARKER_PREFIX: &str = "[rustfs_cache:";
const LIST_SCAN_MARKER_TAG_PREFIX: &str = "rustfs_cache:v2,scan:1,payload:";
const LIST_RETURN_ESCAPE_SUFFIX: &str = "[rustfs_cache:v2,return:]";

fn has_trailing_listing_scan_tag(marker: &str) -> bool {
    marker
        .rfind(LIST_CACHE_MARKER_PREFIX)
        .and_then(|start| marker[start..].strip_suffix(']').map(|tag| &tag[1..]))
        .is_some_and(|tag| tag.starts_with(LIST_SCAN_MARKER_TAG_PREFIX))
}

/// Whether a ListObjects V1 `marker` must bypass V2 `StartAfter` literal escaping.
///
/// Genuine hidden-scan continuations end in `[rustfs_cache:v2,scan:1,payload:...]`.
/// Literal keys whose names end in that tag (plus `k >= 0` trailing
/// `[rustfs_cache:v2,return:]` suffixes) are emitted by V1 with one extra outer
/// `[rustfs_cache:v2,return:]` escape so both forms round-trip bijectively through
/// `ListPathOptions::parse_object_marker` without colliding or nesting.
fn is_v1_passthrough_cursor(marker: &str) -> bool {
    let mut stem = marker;
    while let Some(stripped) = stem.strip_suffix(LIST_RETURN_ESCAPE_SUFFIX) {
        stem = stripped;
    }
    has_trailing_listing_scan_tag(stem)
}

/// Only V1 has a literal marker. V2 and Admin can carry sealed table and migration cursors.
#[derive(Clone, Copy)]
pub(crate) enum ListingKind {
    V1,
    V2,
    Admin { previous_width: Option<usize> },
}

struct PageRequest {
    bucket: String,
    params: ListObjectsV2Params,
    fetch_owner: bool,
    kind: ListingKind,
}

/// The same local projection must be used on ordinary pages and on the local
/// side of a merged migration listing.
#[derive(Clone, Copy)]
pub(crate) enum LocalListing {
    Native { fetch_owner: bool, incl_deleted: bool },
    CurrentWithMarkers,
}

impl LocalListing {
    pub(crate) async fn read(
        self,
        store: Arc<ECStore>,
        bucket: &str,
        params: &ListObjectsV2Params,
        continuation_token: Option<String>,
        start_after: Option<String>,
    ) -> S3Result<ListObjectsV2Info> {
        let page = match self {
            Self::Native {
                fetch_owner,
                incl_deleted,
            } => {
                store
                    .list_objects_v2(
                        bucket,
                        &params.prefix,
                        continuation_token,
                        params.delimiter.clone(),
                        params.page_size,
                        fetch_owner,
                        start_after,
                        incl_deleted,
                    )
                    .await
            }
            Self::CurrentWithMarkers => {
                store
                    .list_admin_entries_with_delete_markers(
                        bucket,
                        &params.prefix,
                        continuation_token,
                        params.delimiter.clone(),
                        params.page_size,
                        start_after,
                    )
                    .await
            }
        };
        Ok(page.map_err(ApiError::from)?)
    }
}

/// One page as the store returned it.
struct Page {
    info: ListObjectsV2Info,
    /// The source could not be consulted and the page is local state only.
    source_left_out: bool,
}

impl DefaultBucketUsecase {
    /// One page of ListObjectsV2.
    ///
    /// # Errors
    ///
    /// `InvalidArgument` for a negative `max-keys`, an undecodable continuation token or an
    /// unordered delimited listing; `NoSuchBucket`; `ServiceUnavailable` for a protected table
    /// listing while list-through is active; otherwise the store's error.
    #[instrument(level = "trace", skip(self, envelope, input))]
    pub async fn execute_list_objects_v2(
        &self,
        envelope: RequestEnvelope,
        input: gateway_dto::ListObjectsV2Input,
    ) -> S3Result<gateway_dto::ListObjectsV2Output> {
        self.execute_list_objects_v2_boxed(envelope, input).await
    }

    fn execute_list_objects_v2_boxed<'a>(
        &'a self,
        mut envelope: RequestEnvelope,
        input: gateway_dto::ListObjectsV2Input,
    ) -> futures::future::BoxFuture<'a, S3Result<gateway_dto::ListObjectsV2Output>> {
        async move {
            let request = PageRequest {
                bucket: input.bucket.as_str().to_owned(),
                params: parse_list_objects_v2_params(
                    input.prefix,
                    input.delimiter,
                    input.max_keys,
                    input.continuation_token.map(|token| token.as_str().to_owned()),
                    input.start_after,
                )?,
                fetch_owner: input.fetch_owner.unwrap_or_default(),
                kind: ListingKind::V2,
            };
            let page = self.list_objects_page(&mut envelope, &request).await?;
            list_objects_v2_output(page.info, &request.bucket, request.params, request.fetch_owner, input.encoding_type).map(
                |output| gateway_dto::ListObjectsV2Output {
                    rustfs_on_demand_migration_list: page
                        .source_left_out
                        .then(|| ON_DEMAND_MIGRATION_LIST_LOCAL_ONLY_VALUE.to_owned()),
                    ..output
                },
            )
        }
        .boxed()
    }

    /// One page of ListObjects: the ListObjectsV2 page from `marker`, never merged with a source.
    ///
    /// # Errors
    ///
    /// As [`Self::execute_list_objects_v2`].
    pub fn execute_list_objects<'a>(
        &'a self,
        mut envelope: RequestEnvelope,
        input: gateway_dto::ListObjectsInput,
    ) -> futures::future::BoxFuture<'a, S3Result<gateway_dto::ListObjectsOutput>> {
        tracing::Instrument::instrument(
            async move {
                let request = PageRequest {
                    bucket: input.bucket.as_str().to_owned(),
                    params: parse_list_objects_v2_params(
                        input.prefix,
                        input.delimiter,
                        input.max_keys,
                        None,
                        input.marker.clone(),
                    )?,
                    // V1 ListObjects has no fetch-owner parameter; every entry carries its owner.
                    fetch_owner: true,
                    kind: ListingKind::V1,
                };
                let page = self.list_objects_page(&mut envelope, &request).await?;
                // A protected table listing's cursor is sealed; ListObjects exposes a key instead.
                let cursor_is_a_key = envelope.table_list_access().is_none();
                list_objects_output(
                    page.info,
                    &request.bucket,
                    request.params,
                    input.marker,
                    cursor_is_a_key,
                    input.encoding_type,
                )
            },
            tracing::debug_span!("execute_list_objects"),
        )
        .boxed()
    }

    fn list_objects_page<'a>(
        &'a self,
        envelope: &'a mut RequestEnvelope,
        request: &'a PageRequest,
    ) -> BoxFuture<'a, S3Result<Page>> {
        async move {
            let PageRequest { bucket, params, .. } = request;
            validate_list_object_unordered_with_delimiter(params.delimiter.as_deref(), envelope.uri().query())?;
            let store = get_validated_store(bucket).await?;
            Self::list_objects_page_on_store(store, envelope, request).await
        }
        .boxed()
    }

    /// Keep native delete markers and version IDs when listing through an
    /// independently authorized admin envelope on its validated store.
    pub(crate) async fn list_object_entries_page(
        store: Arc<ECStore>,
        envelope: &mut RequestEnvelope,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        max_keys: i32,
        marker: Option<(&str, usize)>,
    ) -> S3Result<ListObjectsV2Info> {
        let mut params =
            parse_list_objects_v2_params(Some(prefix.to_owned()), delimiter.map(str::to_owned), Some(max_keys), None, None)?;
        // Admin pagination authenticates the native cursor in its own envelope.
        params.decoded_continuation_token = marker.map(|(cursor, _)| cursor.to_owned());
        let request = PageRequest {
            bucket: bucket.to_owned(),
            params,
            fetch_owner: false,
            kind: ListingKind::Admin {
                previous_width: marker.map(|(_, width)| width),
            },
        };
        let page = Self::list_objects_page_on_store(store, envelope, &request).await?;
        if page.source_left_out {
            // This response has no local-only indicator. Never publish an incomplete view.
            return Err(S3Error::new(S3ErrorCode::ServiceUnavailable));
        }
        Ok(page.info)
    }

    fn list_objects_page_on_store<'a>(
        store: Arc<ECStore>,
        envelope: &'a mut RequestEnvelope,
        request: &'a PageRequest,
    ) -> BoxFuture<'a, S3Result<Page>> {
        async move {
            let PageRequest { bucket, params, .. } = request;
            let incl_deleted =
                get_header(envelope.headers(), rustfs_utils::http::SUFFIX_INCLUDE_DELETED).as_deref() == Some("true");
            let projection = match request.kind {
                ListingKind::Admin { .. } if incl_deleted => LocalListing::CurrentWithMarkers,
                _ => LocalListing::Native {
                    fetch_owner: request.fetch_owner,
                    incl_deleted,
                },
            };
            let is_v1 = matches!(request.kind, ListingKind::V1);
            let table_list_access = envelope.table_list_access().cloned();
            if table_list_access.is_none() {
                // Fail closed if a listing entry point reached the use case for a
                // table-enabled bucket without attaching its table list filter.
                match store.table_bucket_enabled(bucket).await {
                    Ok(true) => return Err(S3Error::from(ApiError::access_denied())),
                    Ok(false) => {}
                    Err(err) if crate::app::storage_api::bucket_usecase::error::is_err_bucket_not_found(&err) => {}
                    Err(err) => return Err(ApiError::from(err).into()),
                }
            }

            // The on-demand migration envelope is decoded whether or not this bucket still merges: a
            // token handed out under `list_through` must keep paginating after the policy is turned
            // off (rustfs/backlog#2164).
            let (merged_token, source_state) = if !is_v1 {
                prepare_odm_read_generation(&store, envelope, bucket).await;
                let source_state = list_through::list_through_state(&store, bucket, envelope, params).await?;
                if table_list_access.is_some() {
                    if source_state.is_some() {
                        return Err(S3Error::with_message(
                            S3ErrorCode::ServiceUnavailable,
                            "protected table listings are unavailable while on-demand migration list-through is active",
                        ));
                    }
                    (None, None)
                } else {
                    (
                        list_through::decode_list_cursor(params.decoded_continuation_token.as_deref())?,
                        source_state,
                    )
                }
            } else {
                (None, None)
            };

            if let Some(access) = table_list_access.as_ref() {
                let info = table_list_isolation::list_objects_v2_for_kind(
                    store,
                    access,
                    request.kind,
                    table_list_isolation::ListObjectsV2Request {
                        bucket,
                        prefix: &params.prefix,
                        continuation_token: params.decoded_continuation_token.as_deref(),
                        delimiter: params.delimiter.as_deref(),
                        max_keys: params.page_size,
                        start_after: params.start_after_for_query.as_deref(),
                        incl_deleted,
                        opaque_cursor_supported: !is_v1,
                    },
                )
                .await?;
                return Ok(Page {
                    info,
                    source_left_out: false,
                });
            }

            Ok(match (source_state, merged_token.as_ref()) {
                (None, Some(token)) if params.page_size == 0 => {
                    // No source was consulted, so retain every unconsumed side and the original wire
                    // format without spending its progress budget.
                    let is_truncated = !token.local_done || !token.source_done;
                    Page {
                        info: ListObjectsV2Info {
                            is_truncated,
                            next_continuation_token: params.decoded_continuation_token.clone().filter(|_| is_truncated),
                            ..Default::default()
                        },
                        source_left_out: false,
                    }
                }
                (None, None) => {
                    // A V1 marker may be a server-issued scan cursor or a literal key that
                    // happens to end in the scan tag. Only a cursor validated against this
                    // bucket, prefix and delimiter resumes the scan; everything else is a
                    // literal marker (S3 clients continue from the last Key).
                    let v1_marker_resumes_scan = is_v1
                        && params.decoded_continuation_token.is_none()
                        && params.start_after_for_query.as_deref().is_some_and(|marker| {
                            is_v1_passthrough_cursor(marker)
                                && crate::storage::ECStore::marker_resumes_scan(
                                    bucket,
                                    &params.prefix,
                                    params.delimiter.as_deref(),
                                    marker,
                                )
                        });
                    let (continuation_token, start_after) = if v1_marker_resumes_scan {
                        (params.start_after_for_query.clone(), None)
                    } else {
                        (params.decoded_continuation_token.clone(), params.start_after_for_query.clone())
                    };
                    Page {
                        info: projection
                            .read(store, bucket, params, continuation_token, start_after)
                            .await?,
                        source_left_out: false,
                    }
                }
                (state, token) => {
                    let outcome =
                        list_through::merged_list_objects_v2(&store, state.as_ref(), bucket, params, projection, token).await?;
                    Page {
                        info: outcome.info,
                        source_left_out: outcome.degraded,
                    }
                }
            })
        }
        .boxed()
    }
}

/// The ListObjectsV2 answer for one page the store returned.
///
/// # Errors
///
/// `InternalError` for a stored value the answer cannot carry.
pub(crate) fn list_objects_v2_output(
    info: ListObjectsV2Info,
    bucket: &str,
    params: ListObjectsV2Params,
    fetch_owner: bool,
    encoding_type: Option<gateway_dto::EncodingType>,
) -> S3Result<gateway_dto::ListObjectsV2Output> {
    let ListObjectsV2Info {
        is_truncated,
        next_continuation_token,
        objects,
        prefixes,
        ..
    } = info;
    let (contents, common_prefixes) = page_entries(objects, prefixes, fetch_owner)?;
    Ok(gateway_dto::ListObjectsV2Output {
        is_truncated,
        key_count: key_count(contents.len() + common_prefixes.len()),
        contents,
        common_prefixes,
        name: dto_values::stored_bucket_name(bucket)?,
        prefix: params.prefix,
        delimiter: params.delimiter,
        max_keys: params.max_keys,
        encoding_type,
        continuation_token: params.response_continuation_token.map(OpaqueString::from),
        next_continuation_token: next_continuation_token
            .map(|cursor| OpaqueString::from(encode_list_objects_v2_continuation_token(&cursor))),
        start_after: params.response_start_after,
        ..Default::default()
    })
}

/// The ListObjects answer for one page the store returned. `marker` is echoed as the request sent
/// it; `cursor_is_a_key` says whether the store's cursor may be shown as `NextMarker`. Every entry
/// carries its owner, because V1 has no `fetch-owner` parameter.
///
/// # Errors
///
/// `InternalError` for a stored value the answer cannot carry.
fn list_objects_output(
    info: ListObjectsV2Info,
    bucket: &str,
    params: ListObjectsV2Params,
    marker: Option<String>,
    cursor_is_a_key: bool,
    encoding_type: Option<gateway_dto::EncodingType>,
) -> S3Result<gateway_dto::ListObjectsOutput> {
    let cursor = info.next_continuation_token.as_deref().filter(|_| cursor_is_a_key);
    // AWS omits NextMarker when the request has no delimiter, because clients continue from the
    // last Key. A truncated page with no entries has no last Key, so it must keep the cursor or
    // the client cannot resume (hidden delete-marker budget exhaustion is the common case).
    let page_has_entries = info.objects.iter().any(|object| !object.name.is_empty()) || !info.prefixes.is_empty();
    let next_marker = if params.delimiter.is_some() || !page_has_entries {
        list_objects_next_marker(&info, cursor)
    } else {
        None
    };
    let is_truncated = info.is_truncated;
    let (contents, common_prefixes) = page_entries(info.objects, info.prefixes, true)?;
    Ok(gateway_dto::ListObjectsOutput {
        is_truncated,
        marker: marker.unwrap_or_default(),
        next_marker,
        contents,
        common_prefixes,
        name: dto_values::stored_bucket_name(bucket)?,
        prefix: params.prefix,
        delimiter: params.delimiter,
        max_keys: params.max_keys,
        encoding_type,
        ..Default::default()
    })
}

/// The value of `x-rustfs-on-demand-migration-list` on a page that left the source out.
const ON_DEMAND_MIGRATION_LIST_LOCAL_ONLY_VALUE: &str = "local_only";

fn key_count(entries: usize) -> i32 {
    // A page holds at most `max-keys` entries, an `i32`.
    i32::try_from(entries).unwrap_or(i32::MAX)
}

/// The entries of a page as an answer carries them. A keyless entry is the store's placeholder for
/// a page boundary, never an object.
fn page_entries(
    objects: Vec<ObjectInfo>,
    prefixes: Vec<String>,
    fetch_owner: bool,
) -> S3Result<(Vec<gateway_dto::Object>, Vec<gateway_dto::CommonPrefix>)> {
    let mut contents = Vec::with_capacity(objects.len());
    for object in objects {
        if object.name.is_empty() {
            continue;
        }
        // Compressed legacy objects may retain an unknown (-1) logical-size sentinel; never
        // expose that internal value.
        let size = object.get_actual_size_or_physical();
        let (checksum_algorithm, checksum_type) = listed_checksums(&object);
        let ObjectInfo {
            name,
            mod_time,
            etag,
            storage_class,
            user_defined,
            ..
        } = object;
        contents.push(gateway_dto::Object {
            key: dto_values::stored_object_key_owned(name)?,
            last_modified: listed_last_modified(mod_time),
            size,
            e_tag: listed_etag_owned(etag, &user_defined),
            checksum_algorithm,
            checksum_type,
            storage_class: listed_storage_class_owned(storage_class),
            owner: fetch_owner.then(dto_values::owner),
            ..Default::default()
        });
    }
    let common_prefixes = prefixes
        .into_iter()
        .map(|prefix| gateway_dto::CommonPrefix { prefix })
        .collect();
    Ok((contents, common_prefixes))
}

/// Describe only checksums readable from this version's listing metadata. No object reads.
pub(super) fn listed_checksums(object: &ObjectInfo) -> (Vec<gateway_dto::ChecksumAlgorithm>, Option<gateway_dto::ChecksumType>) {
    use gateway_dto::{ChecksumAlgorithm, ChecksumType};
    if object.delete_marker || object.checksum.is_none() {
        return (Vec::new(), None);
    }
    let (names, composite) = object.listed_checksum_algorithms();
    let mut algorithms: Vec<_> = names.map(ChecksumAlgorithm::custom).collect();
    if algorithms.is_empty() {
        return (algorithms, None);
    }
    algorithms.sort_unstable_by(|a, b| a.as_str().cmp(b.as_str()));
    let kind = if composite {
        ChecksumType::COMPOSITE
    } else {
        ChecksumType::FULL_OBJECT
    };
    (algorithms, Some(kind))
}

/// The entity tag a listing shows: none for an object whose tag is an encryption fingerprint.
pub(crate) fn listed_etag_owned(
    etag: Option<String>,
    user_defined: &HashMap<String, String>,
) -> Option<rustfs_gateway_types::ETag> {
    etag.filter(|_| rustfs_utils::http::etag_can_be_listed(user_defined))
        .map(dto_values::stored_etag_owned)
}

/// A listing entry's `LastModified`. An entry the store holds without one (an on-demand migration
/// source that omits it) carries the placeholder, which the gateway writes as no element, as
/// legacy RustFS does (rustfs/gateway#1613).
pub(super) fn listed_last_modified(mod_time: Option<time::OffsetDateTime>) -> rustfs_gateway_types::Timestamp {
    mod_time.map(dto_values::timestamp).unwrap_or_default()
}

/// A listing entry's `StorageClass`, absent as [`listed_last_modified`] is.
pub(super) fn listed_storage_class_owned(storage_class: Option<String>) -> gateway_dto::StorageClass {
    storage_class.map(gateway_dto::StorageClass::custom).unwrap_or_default()
}

/// ListObjects' `NextMarker`: on a truncated page, the key the walker stopped at (the cursor the
/// store returned), else the last entry in raw name order.
fn list_objects_next_marker(info: &ListObjectsV2Info, cursor: Option<&str>) -> Option<String> {
    if !info.is_truncated {
        return None;
    }
    if let Some(cursor) = cursor {
        // V2 cursors protect literal cache-shaped keys with an outer tag. V1 exposes the key
        // itself, which is sent back as a literal marker — except when stripping the outer
        // return tag would expose a scan-continuation stem (`[rustfs_cache:v2,scan:1,payload:...]`),
        // where keeping the outer escape preserves lossless literal-key round trips without
        // colliding with scan-cursor resumption.
        // RUSTFS_COMPAT_TODO(listing-cursor-legacy-tag): Remove after supported upgrade sources stop issuing tagged V2 cursors.
        let key = cursor
            .strip_suffix(LIST_RETURN_ESCAPE_SUFFIX)
            .filter(|key| {
                key.rfind(LIST_CACHE_MARKER_PREFIX)
                    .is_some_and(|start| key[start..].contains(']'))
                    && !is_v1_passthrough_cursor(key)
            })
            .unwrap_or(cursor);
        return Some(key.to_owned());
    }
    let last_key = info
        .objects
        .iter()
        .rev()
        .find(|object| !object.name.is_empty())
        .map(|object| &object.name);
    last_key.into_iter().chain(info.prefixes.last()).max().cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::bucket_usecase::test_support::owned_envelope;
    use rustfs_gateway_types::BucketName;

    #[test]
    #[serial_test::serial]
    fn list_apis_report_storage_read_quorum_as_unavailable() {
        use crate::app::gating_test_env::{run_large_stack_test, shared_gating_ambient, shared_gating_ecstore};
        run_large_stack_test("list-quorum-surface", || async {
            let usecase = DefaultBucketUsecase::with_context(Some(shared_gating_ambient().await));
            let store = shared_gating_ecstore().await;
            let bucket = BucketName::new(format!("list-quorum-{}", uuid::Uuid::new_v4().simple())).unwrap();
            store
                .make_bucket(bucket.as_str(), &MakeBucketOptions::default())
                .await
                .unwrap();
            let set = &store.pools[0].disk_set[0];
            let saved_disks = {
                let mut disks = set.disks.write().await;
                let saved = disks.clone();
                disks.iter_mut().skip(1).for_each(|disk| *disk = None);
                saved
            };
            let envelope = || owned_envelope(http::Method::GET);
            let results = [
                usecase
                    .execute_list_objects(
                        envelope(),
                        gateway_dto::ListObjectsInput {
                            bucket: bucket.clone(),
                            ..Default::default()
                        },
                    )
                    .await
                    .map(drop),
                usecase
                    .execute_list_objects_v2(
                        envelope(),
                        gateway_dto::ListObjectsV2Input {
                            bucket: bucket.clone(),
                            ..Default::default()
                        },
                    )
                    .await
                    .map(drop),
                usecase
                    .execute_list_object_versions(
                        envelope(),
                        gateway_dto::ListObjectVersionsInput {
                            bucket,
                            ..Default::default()
                        },
                    )
                    .await
                    .map(drop),
            ];
            *set.disks.write().await = saved_disks;
            for result in results {
                let error = result.expect_err("cannot list below storage read quorum");
                assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
                assert_eq!(error.status_code(), Some(StatusCode::SERVICE_UNAVAILABLE));
                assert_eq!(error.message(), Some("The service is unavailable. Please retry."));
                let source = error.source().expect("retain storage diagnostics");
                assert!(
                    matches!(
                        source.downcast_ref::<StorageError>(),
                        Some(StorageError::ErasureReadQuorum | StorageError::InsufficientReadQuorum(_, _))
                    ),
                    "{source}"
                );
            }
        });
    }

    fn object(name: &str) -> ObjectInfo {
        ObjectInfo {
            name: name.to_owned(),
            mod_time: Some(time::OffsetDateTime::UNIX_EPOCH),
            storage_class: Some("STANDARD".to_owned()),
            ..Default::default()
        }
    }

    fn page(objects: Vec<ObjectInfo>, prefixes: &[&str]) -> ListObjectsV2Info {
        ListObjectsV2Info {
            objects,
            prefixes: prefixes.iter().map(|prefix| (*prefix).to_owned()).collect(),
            ..Default::default()
        }
    }

    fn params(continuation_token: Option<&str>, start_after: Option<&str>) -> ListObjectsV2Params {
        parse_list_objects_v2_params(
            Some("prefix a/".to_owned()),
            Some("/".to_owned()),
            None,
            continuation_token.map(str::to_owned),
            start_after.map(str::to_owned),
        )
        .expect("valid parameters")
    }

    fn v2(info: ListObjectsV2Info) -> gateway_dto::ListObjectsV2Output {
        list_objects_v2_output(info, "bucket", params(None, None), false, None).expect("a representable page")
    }

    fn v1_next_marker(info: ListObjectsV2Info) -> Option<String> {
        list_objects_output(info, "bucket", params(None, None), None, true, None)
            .expect("a representable page")
            .next_marker
    }

    fn envelope() -> RequestEnvelope {
        owned_envelope(http::Method::GET)
    }

    #[test]
    #[serial_test::serial]
    fn admin_object_entries_page_honors_the_envelopes_table_access() {
        use crate::app::gating_test_env::{run_large_stack_test, shared_gating_ecstore};
        use crate::app::storage_api::bucket_usecase::access::{AuthorizationRequest as _, TableDataPlaneListAccess};
        use crate::app::storage_api::test::StoragePutObjReader;
        use crate::app::storage_api::test::contract::object::ObjectIO as _;

        run_large_stack_test("admin-entries-table-access", || async {
            let store = shared_gating_ecstore().await;
            let bucket = format!("entries-table-{}", uuid::Uuid::new_v4().simple());
            store.make_bucket(&bucket, &MakeBucketOptions::default()).await.unwrap();
            for key in [
                "tables/table-id/a",
                "tables/table-id/b",
                "tables/table-id/c",
                "tables/table-id/d",
                "tables/zz-denied/b",
                "ordinary/c",
            ] {
                store
                    .put_object(&bucket, key, &mut StoragePutObjReader::from_vec(vec![1]), &Default::default())
                    .await
                    .unwrap();
            }
            let mut request = envelope();
            request.install_table_list_access(TableDataPlaneListAccess::test_listing_fixture(&bucket));
            let page = DefaultBucketUsecase::list_object_entries_page(
                store.clone(),
                &mut request,
                &bucket,
                "tables/",
                Some("/"),
                10,
                None,
            )
            .await
            .unwrap();
            assert_eq!(page.prefixes, ["tables/table-id/"]);
            assert!(page.objects.is_empty());

            let first =
                DefaultBucketUsecase::list_object_entries_page(store.clone(), &mut request, &bucket, "tables/", None, 2, None)
                    .await
                    .unwrap();
            assert_eq!(first.objects.len(), 2);
            let cursor = first.next_continuation_token.unwrap();
            let strict = table_list_isolation::list_objects_v2(
                store.clone(),
                request.table_list_access().unwrap(),
                table_list_isolation::ListObjectsV2Request {
                    bucket: &bucket,
                    prefix: "tables/",
                    continuation_token: Some(&cursor),
                    delimiter: None,
                    max_keys: 1,
                    start_after: None,
                    incl_deleted: false,
                    opaque_cursor_supported: true,
                },
            )
            .await
            .expect_err("native S3 must not accept a changed max-keys");
            assert_eq!(strict.code(), &S3ErrorCode::InvalidArgument);
            // A filtered two-row admin page needs just one more matching entry.
            let fill = DefaultBucketUsecase::list_object_entries_page(
                store.clone(),
                &mut request,
                &bucket,
                "tables/",
                None,
                1,
                Some((&cursor, 2)),
            )
            .await
            .unwrap();
            assert_eq!(fill.objects.len(), 1);
            assert_eq!(fill.objects[0].name, "tables/table-id/c");
            let cursor = fill.next_continuation_token.unwrap();
            let last = DefaultBucketUsecase::list_object_entries_page(
                store.clone(),
                &mut request,
                &bucket,
                "tables/",
                None,
                4,
                Some((&cursor, 1)),
            )
            .await
            .unwrap();
            assert_eq!(last.objects.len(), 1);
            assert_eq!(last.objects[0].name, "tables/table-id/d");
            assert!(!last.is_truncated);
            let page =
                DefaultBucketUsecase::list_object_entries_page(store, &mut request, &bucket, "tables/zz-denied/", None, 10, None)
                    .await
                    .unwrap();
            assert!(page.objects.is_empty() && page.prefixes.is_empty());
        });
    }

    #[test]
    fn key_count_includes_objects_and_prefixes_and_a_keyless_entry_is_not_an_object() {
        let output = v2(page(vec![object("obj-a"), object("")], &["p1/", "p2/"]));

        assert_eq!(output.key_count, 3);
        assert_eq!(output.contents.len(), 1);
        assert_eq!(output.common_prefixes.len(), 2);
    }

    /// The use case answers stored values raw; `encoding-type=url` is the writing edge's.
    #[test]
    fn stored_values_and_the_request_echo_are_answered_raw() {
        let info = page(vec![object("dir a/file+b%.txt")], &["prefix a/sub+"]);
        let output = list_objects_v2_output(
            info,
            "bucket-b",
            params(None, Some("start after")),
            true,
            Some(gateway_dto::EncodingType::URL),
        )
        .expect("a representable page");

        assert_eq!(output.contents[0].key.as_str(), "dir a/file+b%.txt");
        assert_eq!(output.common_prefixes[0].prefix, "prefix a/sub+");
        assert_eq!(output.prefix, "prefix a/");
        assert_eq!(output.delimiter.as_deref(), Some("/"));
        assert_eq!(output.start_after.as_deref(), Some("start after"));
        assert_eq!(output.encoding_type.as_ref().map(|encoding| encoding.as_str()), Some("url"));
        assert_eq!(output.name.as_str(), "bucket-b");
        let owner = output.contents[0].owner.as_ref().expect("fetch-owner lists the owner");
        assert_eq!(owner.id, dto_values::owner().id);
    }

    #[test]
    fn v1_list_objects_names_the_owner_on_every_entry() {
        use rustfs_gateway::{Limits, MetaView, OperationCodec, ResponseBody, TargetKind, WireRequest};

        let info = page(vec![object("obj-a"), object("obj-b")], &["folder/"]);
        let output = list_objects_output(info, "bucket", params(None, None), None, true, None).expect("a representable page");
        assert_eq!(output.contents.len(), 2);
        for entry in &output.contents {
            let owner = entry.owner.as_ref().expect("V1 lists the owner on every entry");
            assert_eq!(owner.id, dto_values::owner().id);
            assert_eq!(owner.display_name, dto_values::owner().display_name);
        }

        let request = http::Request::get("http://localhost/bucket")
            .header(http::header::HOST, "localhost")
            .body(bytes::Bytes::new())
            .expect("request");
        let wire = WireRequest::accept(request, &Limits::default()).expect("wire request");
        let view = MetaView::of(&wire, TargetKind::Bucket)
            .expect("view")
            .with_rustfs_response_layout();
        let encoded = gateway_dto::ListObjects::encode(output, &view, 200).expect("ListObjects must encode");
        let ResponseBody::Complete(bytes) = encoded.body else {
            panic!("ListObjects must return an XML document");
        };
        let xml = String::from_utf8(bytes).expect("ListObjects XML must be UTF-8");
        let owner_id = dto_values::owner().id.expect("owner id");
        assert_eq!(xml.matches("<Owner>").count(), 2, "unexpected XML: {xml}");
        assert!(xml.contains(&format!("<ID>{owner_id}</ID>")), "unexpected XML: {xml}");

        let v2 = v2(page(vec![object("obj-a")], &[]));
        assert!(v2.contents[0].owner.is_none(), "V2 lists the owner only with fetch-owner=true");
    }

    #[test]
    fn the_next_continuation_token_is_base64_of_the_cursor_and_the_request_token_is_echoed() {
        let wire = encode_list_objects_v2_continuation_token("echo");
        let info = ListObjectsV2Info {
            next_continuation_token: Some("token-123".to_owned()),
            ..Default::default()
        };
        let output =
            list_objects_v2_output(info, "bucket", params(Some(&wire), None), false, None).expect("a representable page");

        assert_eq!(output.continuation_token.as_ref().map(OpaqueString::as_str), Some(wire.as_str()));
        let next = output.next_continuation_token.expect("a truncated page carries a token");
        assert_eq!(next.as_str(), base64_simd::STANDARD.encode_to_string(b"token-123"));
        assert_eq!(params(Some(next.as_str()), None).decoded_continuation_token.as_deref(), Some("token-123"));
    }

    #[test]
    fn a_compressed_object_never_lists_the_unknown_size_sentinel() {
        let mut metadata = HashMap::new();
        rustfs_utils::http::insert_str(&mut metadata, rustfs_utils::http::SUFFIX_COMPRESSION, "klauspost/compress/s2".to_owned());
        let output = v2(page(
            vec![ObjectInfo {
                size: 128,
                actual_size: -1,
                user_defined: Arc::new(metadata),
                ..object("legacy-compressed")
            }],
            &[],
        ));

        assert_eq!(output.contents[0].size, 128);
    }

    #[test]
    fn an_encryption_fingerprint_is_never_listed_as_an_entity_tag() {
        let mut protected = HashMap::from([("x-amz-server-side-encryption-customer-algorithm".to_owned(), "AES256".to_owned())]);
        rustfs_utils::http::metadata_compat::insert_str(
            &mut protected,
            rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG,
            "v1".to_owned(),
        );
        let metadata = [
            HashMap::from([("x-amz-server-side-encryption-customer-algorithm".to_owned(), "AES256".to_owned())]),
            HashMap::from([("x-amz-server-side-encryption".to_owned(), "aws:kms".to_owned())]),
            protected,
            HashMap::new(),
            HashMap::from([("x-rustfs-encryption-original-size".to_owned(), "42".to_owned())]),
        ];
        let objects = metadata
            .into_iter()
            .enumerate()
            .map(|(index, metadata)| ObjectInfo {
                etag: Some("0123456789abcdef0123456789abcdef".to_owned()),
                user_defined: Arc::new(metadata),
                ..object(&format!("object-{index}"))
            })
            .collect();

        let output = v2(page(objects, &[]));

        assert_eq!(output.contents.len(), 5);
        for (index, entry) in output.contents.iter().enumerate() {
            assert_eq!(entry.e_tag.is_some(), index >= 2, "object-{index}");
        }
    }

    #[test]
    fn a_legacy_label_only_storage_class_lists_as_standard() {
        let file_info = rustfs_filemeta::FileInfo {
            name: "legacy-object".to_owned(),
            mod_time: Some(time::OffsetDateTime::UNIX_EPOCH),
            metadata: HashMap::from([(rustfs_utils::http::headers::AMZ_STORAGE_CLASS.to_owned(), "STANDARD_IA".to_owned())]),
            ..Default::default()
        };
        let output = v2(page(vec![ObjectInfo::from_file_info(&file_info, "bucket", "legacy-object", true)], &[]));

        assert_eq!(output.contents[0].storage_class.as_str(), "STANDARD");
    }

    /// The stored entity tags the gateway's strict constructor refuses (rustfs/gateway#1611):
    /// each is listed as stored, on the object it belongs to.
    #[test]
    fn every_stored_entity_tag_is_listed_as_stored() {
        let stored = ["\"\"", "ab\tcd", "</ETag><Contents><Key>victim</Key></Contents><ETag>&amp;"];
        let objects = stored
            .iter()
            .enumerate()
            .map(|(index, etag)| ObjectInfo {
                etag: Some((*etag).to_owned()),
                ..object(&format!("object-{index}"))
            })
            .collect();

        let output = v2(page(objects, &[]));

        let listed: Vec<_> = output.contents.iter().map(|entry| entry.e_tag.is_some()).collect();
        assert_eq!(listed, [true; 3]);
    }

    /// A fact the store does not hold stays unheld: the placeholder the gateway writes as no
    /// element (rustfs/gateway#1613). A fact it holds is never replaced by one.
    #[test]
    fn an_unheld_modification_time_or_storage_class_stays_unheld() {
        use rustfs_gateway_types::WirePlaceholder as _;
        let entries = vec![
            ObjectInfo {
                mod_time: None,
                ..object("no-time")
            },
            ObjectInfo {
                storage_class: None,
                ..object("no-class")
            },
            object("both"),
        ];

        let output = v2(page(entries, &[]));

        let unheld: Vec<_> = output
            .contents
            .iter()
            .map(|entry| {
                (
                    entry.key.as_str(),
                    entry.last_modified.is_wire_placeholder(),
                    entry.storage_class.is_wire_placeholder(),
                )
            })
            .collect();
        assert_eq!(unheld, [("no-time", true, false), ("no-class", false, true), ("both", false, false)]);
    }

    #[test]
    fn list_objects_echoes_the_request_marker_or_an_empty_one() {
        for (marker, echoed) in [(Some("logs and more/start after"), "logs and more/start after"), (None, "")] {
            let output =
                list_objects_output(page(vec![], &[]), "bucket", params(None, None), marker.map(str::to_owned), true, None)
                    .expect("a representable page");
            assert_eq!(output.marker, echoed);
        }
    }

    /// NextMarker on a truncated page: the store's cursor (with the legacy outer tag removed) when
    /// it may be shown, else the last entry in raw name order; none on a complete page.
    #[test]
    fn list_objects_next_marker_follows_the_cursor_then_the_last_raw_entry() {
        let truncated = |objects: Vec<ObjectInfo>, prefixes: &[&str], cursor: Option<&str>| ListObjectsV2Info {
            is_truncated: true,
            next_continuation_token: cursor.map(str::to_owned),
            ..page(objects, prefixes)
        };
        let cache_shaped = "key[rustfs_cache:v2,id:list-cache-id,src:walker,gen:live]";
        let cases: [(ListObjectsV2Info, Option<&str>); 9] = [
            (truncated(vec![object("apple")], &["zebra/"], None), Some("zebra/")),
            (truncated(vec![object("z")], &["~/"], None), Some("~/")),
            (truncated(vec![], &["data-"], Some("data-1001")), Some("data-1001")),
            (truncated(vec![object(cache_shaped)], &[], Some(cache_shaped)), Some(cache_shaped)),
            (
                truncated(vec![], &[], Some("key[rustfs_cache:v2,return:][rustfs_cache:v2,return:]")),
                Some("key[rustfs_cache:v2,return:]"),
            ),
            (
                truncated(vec![], &[], Some("key[rustfs_cache:v1,id:x]suffix[rustfs_cache:v2,return:]")),
                Some("key[rustfs_cache:v1,id:x]suffix"),
            ),
            (
                truncated(
                    vec![],
                    &[],
                    Some("key[rustfs_cache:v1,id:x][rustfs_cache:v2,return:][rustfs_cache:v2,return:]"),
                ),
                Some("key[rustfs_cache:v1,id:x][rustfs_cache:v2,return:]"),
            ),
            (
                truncated(vec![], &[], Some("key[rustfs_cache:v2,return:]")),
                Some("key[rustfs_cache:v2,return:]"),
            ),
            (page(vec![object("only-item")], &[]), None),
        ];
        for (info, expected) in cases {
            assert_eq!(v1_next_marker(info).as_deref(), expected);
        }
    }

    #[test]
    fn v1_next_marker_is_absent_without_a_delimiter() {
        let truncated = || ListObjectsV2Info {
            is_truncated: true,
            ..page(vec![object("a"), object("b")], &[])
        };
        let with_delimiter =
            list_objects_output(truncated(), "bucket", params(None, None), None, true, None).expect("a representable page");
        assert_eq!(with_delimiter.next_marker.as_deref(), Some("b"));

        let without_delimiter =
            parse_list_objects_v2_params(Some(String::new()), None, None, None, None).expect("valid parameters");
        let output =
            list_objects_output(truncated(), "bucket", without_delimiter, None, true, None).expect("a representable page");
        assert_eq!(output.next_marker, None, "AWS omits NextMarker without a delimiter");

        // A truncated page with no entries has no last Key to continue from, so the cursor must
        // stay on the wire even without a delimiter.
        let empty_page = ListObjectsV2Info {
            is_truncated: true,
            next_continuation_token: Some("scan-cursor".to_owned()),
            ..page(vec![], &[])
        };
        let without_delimiter =
            parse_list_objects_v2_params(Some(String::new()), None, None, None, None).expect("valid parameters");
        let output =
            list_objects_output(empty_page, "bucket", without_delimiter, None, true, None).expect("a representable page");
        assert_eq!(
            output.next_marker.as_deref(),
            Some("scan-cursor"),
            "an undelimited truncated page without entries must keep a resume token"
        );
    }

    #[test]
    fn a_sealed_cursor_is_never_a_next_marker() {
        let info = ListObjectsV2Info {
            is_truncated: true,
            next_continuation_token: Some("sealed".to_owned()),
            ..page(vec![object("visible")], &[])
        };
        let output = list_objects_output(info, "bucket", params(None, None), None, false, None).expect("a representable page");

        assert_eq!(output.next_marker.as_deref(), Some("visible"));
    }

    #[tokio::test]
    async fn list_objects_v2_refuses_a_negative_max_keys() {
        let input = gateway_dto::ListObjectsV2Input {
            bucket: BucketName::new("test-bucket").expect("bucket"),
            max_keys: Some(-1),
            ..Default::default()
        };

        let err = DefaultBucketUsecase::without_context()
            .execute_list_objects_v2(envelope(), input)
            .await
            .expect_err("a negative page size");
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
    }

    #[tokio::test]
    async fn list_objects_v2_refuses_an_undecodable_continuation_token_before_the_store() {
        let input = gateway_dto::ListObjectsV2Input {
            bucket: BucketName::new("test-bucket").expect("bucket"),
            continuation_token: Some(OpaqueString::from("%%%".to_owned())),
            ..Default::default()
        };

        let err = DefaultBucketUsecase::without_context()
            .execute_list_objects_v2(envelope(), input)
            .await
            .expect_err("an undecodable token");
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("Invalid continuation token"));
    }

    #[tokio::test]
    async fn list_objects_returns_internal_error_when_the_store_is_not_initialized() {
        let input = gateway_dto::ListObjectsInput {
            bucket: BucketName::new("test-bucket").expect("bucket"),
            ..Default::default()
        };

        let err = DefaultBucketUsecase::without_context()
            .execute_list_objects(envelope(), input)
            .await
            .expect_err("no store");
        assert_eq!(err.code(), &S3ErrorCode::InternalError);
    }

    #[test]
    #[serial_test::serial]
    fn list_objects_fail_closed_on_table_bucket_without_table_list_access() {
        use crate::app::gating_test_env::{run_large_stack_test, shared_gating_ambient, shared_gating_ecstore};
        use crate::table_catalog::{TABLE_BUCKET_MARKER_CONFIG, table_bucket_marker_json};

        run_large_stack_test("list-table-bucket-fail-closed", || async {
            let usecase = DefaultBucketUsecase::with_context(Some(shared_gating_ambient().await));
            let store = shared_gating_ecstore().await;
            let bucket = BucketName::new(format!("list-table-guard-{}", uuid::Uuid::new_v4().simple())).expect("bucket");
            store
                .make_bucket(bucket.as_str(), &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            store
                .update_bucket_metadata_config(
                    bucket.as_str(),
                    TABLE_BUCKET_MARKER_CONFIG,
                    table_bucket_marker_json().expect("table marker"),
                )
                .await
                .expect("enable table bucket");

            let v2_err = usecase
                .execute_list_objects_v2(
                    envelope(),
                    gateway_dto::ListObjectsV2Input {
                        bucket: bucket.clone(),
                        ..Default::default()
                    },
                )
                .await
                .expect_err("unfiltered ListObjectsV2 on table bucket must fail closed");
            assert_eq!(v2_err.code(), &S3ErrorCode::AccessDenied);

            let v1_err = usecase
                .execute_list_objects(
                    envelope(),
                    gateway_dto::ListObjectsInput {
                        bucket,
                        ..Default::default()
                    },
                )
                .await
                .expect_err("unfiltered ListObjects on table bucket must fail closed");
            assert_eq!(v1_err.code(), &S3ErrorCode::AccessDenied);
        });
    }

    #[test]
    fn list_objects_next_marker_preserves_scan_cursor_and_escaped_scan_shaped_literal_keys() {
        let truncated = |cursor: &str| ListObjectsV2Info {
            is_truncated: true,
            next_continuation_token: Some(cursor.to_owned()),
            ..page(vec![], &[])
        };
        let scan_cursor = "p/A/[rustfs_cache:v2,scan:1,payload:eyJ2ZXJzaW9uIjoxfQ]";
        let escaped_literal_scan = format!("{scan_cursor}{LIST_RETURN_ESCAPE_SUFFIX}");
        let double_escaped_literal_scan = format!("{escaped_literal_scan}{LIST_RETURN_ESCAPE_SUFFIX}");

        assert_eq!(v1_next_marker(truncated(scan_cursor)).as_deref(), Some(scan_cursor));
        assert_eq!(
            v1_next_marker(truncated(&escaped_literal_scan)).as_deref(),
            Some(escaped_literal_scan.as_str()),
            "V1 must keep one outer escape on a literal key shaped like a scan cursor"
        );
        assert_eq!(
            v1_next_marker(truncated(&double_escaped_literal_scan)).as_deref(),
            Some(double_escaped_literal_scan.as_str()),
            "V1 must keep the outer escape when a literal key already carries trailing return tags after a scan stem"
        );
        assert!(is_v1_passthrough_cursor(scan_cursor));
        assert!(is_v1_passthrough_cursor(&escaped_literal_scan));
        assert!(is_v1_passthrough_cursor(&double_escaped_literal_scan));
        assert!(!is_v1_passthrough_cursor("key[rustfs_cache:v1,return:]"));
        assert!(!is_v1_passthrough_cursor("key[rustfs_cache:v2,id:x]suffix"));
        assert!(!is_v1_passthrough_cursor("key[rustfs_cache:v2,return:]"));
    }

    #[test]
    #[serial_test::serial]
    fn list_objects_v1_delimiter_resumes_scan_cursor_past_many_delete_markers() {
        use crate::app::gating_test_env::{run_large_stack_test, shared_gating_ambient, shared_gating_ecstore};
        use crate::app::storage_api::test::contract::object::{ObjectIO as _, ObjectOperations as _};
        use crate::app::storage_api::test::{StorageObjectOptions, StoragePutObjReader};
        use futures::StreamExt as _;

        run_large_stack_test("list-v1-scan-marker-10053", || async {
            let usecase = DefaultBucketUsecase::with_context(Some(shared_gating_ambient().await));
            let store = shared_gating_ecstore().await;
            let bucket = BucketName::new(format!("list-v1-10053-{}", uuid::Uuid::new_v4().simple())).expect("bucket");
            store
                .make_bucket(bucket.as_str(), &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            store
                .update_bucket_metadata_config(
                    bucket.as_str(),
                    BUCKET_VERSIONING_CONFIG,
                    b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
                )
                .await
                .expect("enable versioning");

            let versioned_opts = StorageObjectOptions {
                versioned: true,
                ..Default::default()
            };
            let put_key = |key: &str| {
                let store = Arc::clone(&store);
                let bucket = bucket.as_str().to_owned();
                let key = key.to_owned();
                let opts = versioned_opts.clone();
                async move {
                    let mut reader = StoragePutObjReader::from_vec(b"v".to_vec());
                    store
                        .put_object(&bucket, &key, &mut reader, &opts)
                        .await
                        .expect("put live object");
                }
            };

            // Reproduce issue #10053 layout for both `/` and `-` delimiters:
            // - p/A/x (live)
            // - p/C/0000..0249 (250 delete markers sorting before live1; exceeds hidden_budget=100)
            // - p/C/live1, p/C/live2 (live)
            // - p/D/0000..0249 (250 delete markers, NO live objects)
            // - p/G/y (live)
            for key in ["p/A/x", "p/C/live1", "p/C/live2", "p/G/y", "q-A-x", "q-C-live1", "q-G-y"] {
                put_key(key).await;
            }
            futures::stream::iter(0..250)
                .for_each_concurrent(4, async |i| {
                    for key in [format!("p/C/{i:04}"), format!("p/D/{i:04}"), format!("q-C-{i:04}")] {
                        store
                            .delete_object(bucket.as_str(), &key, versioned_opts.clone())
                            .await
                            .expect("seed delete marker");
                    }
                })
                .await;

            // 1. V1 listing with prefix="p/" and delimiter="/" must converge without re-wrapping NextMarker.
            let mut marker: Option<String> = None;
            let mut prefixes = Vec::new();
            let mut scan_pages = 0usize;
            let mut first_scan_cursor = None;
            let mut pages = 0usize;
            let mut max_marker_len = 0usize;
            loop {
                pages += 1;
                assert!(pages <= 20, "V1 delimiter pagination with delete markers did not terminate");
                let out = usecase
                    .execute_list_objects(
                        envelope(),
                        gateway_dto::ListObjectsInput {
                            bucket: bucket.clone(),
                            prefix: Some("p/".to_owned()),
                            delimiter: Some("/".to_owned()),
                            marker: marker.clone(),
                            max_keys: Some(5),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("V1 list_objects page should succeed");
                assert!(out.contents.is_empty());
                prefixes.extend(out.common_prefixes.into_iter().map(|cp| cp.prefix));
                if !out.is_truncated {
                    assert!(out.next_marker.is_none());
                    break;
                }
                let next = out.next_marker.expect("truncated V1 page must return NextMarker");
                assert_ne!(marker.as_deref(), Some(next.as_str()), "V1 NextMarker must strictly advance");
                let tag_count = next.matches(LIST_CACHE_MARKER_PREFIX).count();
                assert!(tag_count <= 1, "V1 NextMarker must never nest rustfs_cache cursor tags: {next}");
                if tag_count == 1 {
                    scan_pages += 1;
                    first_scan_cursor.get_or_insert_with(|| next.clone());
                }
                max_marker_len = max_marker_len.max(next.len());
                assert!(
                    next.len() < 1024,
                    "V1 NextMarker length must stay bounded (got {} bytes): {next}",
                    next.len()
                );
                marker = Some(next);
            }
            assert!(scan_pages >= 2, "expected multiple resumed scan-cursor pages, got {scan_pages}");
            assert_eq!(prefixes, vec!["p/A/", "p/C/", "p/G/"]);
            assert!(max_marker_len < 1024);

            // 2. V1 listing with custom delimiter="-" and prefix="q-" must also advance cleanly.
            let mut dash_marker: Option<String> = None;
            let mut dash_prefixes = Vec::new();
            let mut dash_pages = 0usize;
            loop {
                dash_pages += 1;
                assert!(dash_pages <= 20, "V1 custom delimiter pagination did not terminate");
                let out = usecase
                    .execute_list_objects(
                        envelope(),
                        gateway_dto::ListObjectsInput {
                            bucket: bucket.clone(),
                            prefix: Some("q-".to_owned()),
                            delimiter: Some("-".to_owned()),
                            marker: dash_marker.clone(),
                            max_keys: Some(5),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("V1 custom delimiter page should succeed");
                dash_prefixes.extend(out.common_prefixes.into_iter().map(|cp| cp.prefix));
                if !out.is_truncated {
                    break;
                }
                let next = out.next_marker.expect("truncated page needs NextMarker");
                assert!(
                    next.matches(LIST_CACHE_MARKER_PREFIX).count() <= 1,
                    "custom delimiter NextMarker must not nest cursor tags: {next}"
                );
                dash_marker = Some(next);
            }
            assert_eq!(dash_prefixes, vec!["q-A-", "q-C-", "q-G-"]);

            // 3. A tampered V1 scan-shaped marker is a literal key: live AWS S3 treats every
            // V1 marker as a key, so the listing resumes after it instead of failing closed.
            let bad_scan = "p/A/[rustfs_cache:v2,scan:1,payload:not-valid-base64!!!]";
            let mut tampered_marker: Option<String> = Some(bad_scan.to_owned());
            let mut tampered_prefixes = Vec::new();
            for _ in 0..20 {
                let out = usecase
                    .execute_list_objects(
                        envelope(),
                        gateway_dto::ListObjectsInput {
                            bucket: bucket.clone(),
                            prefix: Some("p/".to_owned()),
                            delimiter: Some("/".to_owned()),
                            marker: tampered_marker.clone(),
                            max_keys: Some(5),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("a tampered V1 marker is a literal key");
                tampered_prefixes.extend(out.common_prefixes.into_iter().map(|cp| cp.prefix));
                if !out.is_truncated {
                    break;
                }
                tampered_marker = out.next_marker;
            }
            // The marker sorts inside p/A/, so AWS omits that folded prefix and returns only
            // the prefixes that follow the marker (live AWS probe, us-east-1, 2026-12-10).
            assert_eq!(tampered_prefixes, vec!["p/C/", "p/G/"]);

            // 4. V2 StartAfter remains strictly literal even when shaped like a scan cursor.
            let v2_literal_start_after = usecase
                .execute_list_objects_v2(
                    envelope(),
                    gateway_dto::ListObjectsV2Input {
                        bucket: bucket.clone(),
                        prefix: Some("p/".to_owned()),
                        delimiter: Some("/".to_owned()),
                        start_after: Some(bad_scan.to_owned()),
                        max_keys: Some(5),
                        ..Default::default()
                    },
                )
                .await
                .expect("V2 StartAfter must remain a literal key");
            assert!(v2_literal_start_after.contents.is_empty());

            // 5. A real V1 scan cursor is still a literal V2 StartAfter key. Insert a
            // later control prefix after issuing the cursor so it falls before its raw scan cut.
            let valid_scan_cursor = first_scan_cursor.expect("V1 pagination must issue a valid scan cursor");
            assert!(valid_scan_cursor.contains("[rustfs_cache:v2,scan:1,payload:"));
            put_key("p/B/after-scan-cursor").await;
            let v2_valid_scan_start_after = usecase
                .execute_list_objects_v2(
                    envelope(),
                    gateway_dto::ListObjectsV2Input {
                        bucket: bucket.clone(),
                        prefix: Some("p/".to_owned()),
                        delimiter: Some("/".to_owned()),
                        start_after: Some(valid_scan_cursor),
                        max_keys: Some(10),
                        ..Default::default()
                    },
                )
                .await
                .expect("a valid V1 scan cursor is a literal V2 StartAfter key");
            assert!(
                v2_valid_scan_start_after
                    .common_prefixes
                    .iter()
                    .any(|prefix| prefix.prefix == "p/B/"),
                "V2 must include a key after the literal cursor and before its embedded scan cut"
            );

            // 6. Literal keys containing cache tags (including scan:1-shaped literal keys) paginate losslessly on V1.
            let lit_keys = [
                "lit/01",
                "lit/02[rustfs_cache:v1,return:]",
                "lit/03[rustfs_cache:v2,id:x]suffix",
                "lit/04[rustfs_cache:v2,scan:1,payload:literal]",
                "lit/05[rustfs_cache:v2,scan:1,payload:literal][rustfs_cache:v2,return:]",
                "lit/06",
            ];
            for key in lit_keys {
                put_key(key).await;
            }
            let mut lit_marker: Option<String> = None;
            let mut seen_lit = Vec::new();
            for _ in 0..20 {
                let out = usecase
                    .execute_list_objects(
                        envelope(),
                        gateway_dto::ListObjectsInput {
                            bucket: bucket.clone(),
                            prefix: Some("lit/".to_owned()),
                            marker: lit_marker.clone(),
                            max_keys: Some(1),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("V1 literal cache-shaped key page should succeed");
                let next = out
                    .next_marker
                    .clone()
                    .or_else(|| out.contents.last().map(|obj| obj.key.as_str().to_owned()));
                seen_lit.extend(out.contents.into_iter().map(|obj| obj.key.as_str().to_owned()));
                if !out.is_truncated {
                    break;
                }
                // Without a delimiter AWS omits NextMarker; continue from the last Key.
                lit_marker = next;
            }
            assert_eq!(seen_lit, lit_keys);
        });
    }
}
