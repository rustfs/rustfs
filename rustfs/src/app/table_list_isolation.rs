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

use crate::app::bucket_usecase::list_objects::ListingKind;
use crate::app::storage_api::bucket_usecase::access::{
    TABLE_DATA_PLANE_LIST_CURSOR_PREFIX, TableDataPlaneListAccess, TableDataPlaneListCursorPosition,
};
use crate::app::storage_api::bucket_usecase::contract::list::{ListObjectVersionsInfo, ListObjectsV2Info, ListOperations as _};
use crate::app::storage_api::bucket_usecase::{ECStore, StorageObjectInfo as ObjectInfo};
use crate::app::storage_api::multipart_usecase::contract::multipart::{ListMultipartsInfo, MultipartInfo};
use crate::error::ApiError;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

const TABLE_LIST_LIMITS: TableListLimits = TableListLimits {
    raw_page_size: 1000,
    max_raw_pages: 16,
};
const S3_MAX_OBJECT_KEY_BYTES: usize = 1024;
const LIST_OBJECTS_V2_OPERATION: &str = "ListObjectsV2";
const LIST_OBJECTS_V2_INCLUDE_DELETED_OPERATION: &str = "ListObjectsV2:include-deleted";
const LIST_OBJECT_VERSIONS_OPERATION: &str = "ListObjectVersions";
const LIST_MULTIPART_UPLOADS_OPERATION: &str = "ListMultipartUploads";

#[derive(Clone, Copy)]
struct TableListLimits {
    raw_page_size: usize,
    max_raw_pages: usize,
}

impl TableListLimits {
    fn object_page_size(self) -> i32 {
        i32::try_from(self.raw_page_size).unwrap_or(i32::MAX)
    }
}

enum ObjectListEntry {
    Object,
    Prefix(String),
}

pub(crate) struct ListObjectsV2Request<'a> {
    pub(crate) bucket: &'a str,
    pub(crate) prefix: &'a str,
    pub(crate) continuation_token: Option<&'a str>,
    pub(crate) delimiter: Option<&'a str>,
    pub(crate) max_keys: i32,
    pub(crate) start_after: Option<&'a str>,
    pub(crate) incl_deleted: bool,
    pub(crate) opaque_cursor_supported: bool,
}

pub(crate) struct ListObjectVersionsRequest<'a> {
    pub(crate) bucket: &'a str,
    pub(crate) prefix: &'a str,
    pub(crate) key_marker: Option<&'a str>,
    pub(crate) version_id_marker: Option<&'a str>,
    pub(crate) delimiter: Option<&'a str>,
    pub(crate) max_keys: i32,
}

pub(crate) struct ListMultipartUploadsRequest<'a> {
    pub(crate) bucket: &'a str,
    pub(crate) prefix: &'a str,
    pub(crate) key_marker: Option<&'a str>,
    pub(crate) upload_id_marker: Option<&'a str>,
    pub(crate) delimiter: Option<&'a str>,
    pub(crate) max_uploads: usize,
    pub(crate) expected_incarnation_id: Uuid,
}

fn table_list_scan_limit_error() -> S3Error {
    S3Error::with_message(
        S3ErrorCode::SlowDown,
        "Table listing exceeded the protected scan limit; retry with a narrower prefix",
    )
}

fn invalid_table_list_cursor() -> S3Error {
    S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid table listing continuation token")
}

fn list_objects_v2_operation(incl_deleted: bool) -> &'static str {
    if incl_deleted {
        LIST_OBJECTS_V2_INCLUDE_DELETED_OPERATION
    } else {
        LIST_OBJECTS_V2_OPERATION
    }
}

/// Storage marker that sorts after every valid object key under `prefix`
/// without passing any key from another prefix.
///
/// Extending `prefix` with `char::MAX` beyond the maximum S3 key length
/// produces a marker greater than every valid key that starts with `prefix`
/// and impossible to be an object key itself. Resuming a raw listing at this
/// marker skips the remaining keys folded into an emitted common prefix, while
/// the first key outside that prefix still sorts after the marker.
fn common_prefix_skip_marker(prefix: &str) -> String {
    let mut marker = String::with_capacity(prefix.len().max(S3_MAX_OBJECT_KEY_BYTES + 1) + 4);
    marker.push_str(prefix);
    while marker.len() <= S3_MAX_OBJECT_KEY_BYTES {
        marker.push(char::MAX);
    }
    marker
}

fn advance_key_marker(marker: &mut Option<String>, target: &str) {
    if marker.as_deref().is_none_or(|current| current < target) {
        *marker = Some(target.to_owned());
    }
}

fn advance_position_marker(marker: &mut Option<String>, secondary_marker: &mut Option<String>, target: &str) {
    match marker
        .as_deref()
        .map_or(std::cmp::Ordering::Less, |current| current.cmp(target))
    {
        std::cmp::Ordering::Less => {
            *marker = Some(target.to_owned());
            *secondary_marker = None;
        }
        std::cmp::Ordering::Equal => *secondary_marker = None,
        std::cmp::Ordering::Greater => {}
    }
}

fn record_skip_marker(skip_marker: &mut Option<String>, prefix: &str) -> String {
    let marker = common_prefix_skip_marker(prefix);
    if skip_marker.as_deref().is_none_or(|current| current < marker.as_str()) {
        *skip_marker = Some(marker.clone());
    }
    marker
}

fn next_raw_position(
    scanned_marker: Option<String>,
    scanned_secondary_marker: Option<String>,
    skip_marker: Option<String>,
) -> (Option<String>, Option<String>) {
    if let Some(skip_marker) = skip_marker
        && scanned_marker.as_deref().is_none_or(|scanned| scanned < skip_marker.as_str())
    {
        return (Some(skip_marker), None);
    }
    (scanned_marker, scanned_secondary_marker)
}

fn object_list_entry(object: &ObjectInfo, prefix: &str, delimiter: Option<&str>) -> Option<ObjectListEntry> {
    if object.name.is_empty() {
        return None;
    }
    let Some(delimiter) = delimiter else {
        return Some(ObjectListEntry::Object);
    };
    let suffix = object.name.strip_prefix(prefix)?;
    match suffix.find(delimiter) {
        Some(index) => Some(ObjectListEntry::Prefix(format!("{prefix}{}", &suffix[..index + delimiter.len()]))),
        None => Some(ObjectListEntry::Object),
    }
}

fn multipart_list_entry(upload: MultipartInfo, prefix: &str, delimiter: Option<&str>) -> Option<MultipartListEntry> {
    if upload.object.is_empty() {
        return None;
    }
    let Some(delimiter) = delimiter else {
        return Some(MultipartListEntry::Upload(upload));
    };
    let suffix = upload.object.strip_prefix(prefix)?;
    match suffix.find(delimiter) {
        Some(index) => Some(MultipartListEntry::Prefix(format!("{prefix}{}", &suffix[..index + delimiter.len()]))),
        None => Some(MultipartListEntry::Upload(upload)),
    }
}

enum MultipartListEntry {
    Upload(MultipartInfo),
    Prefix(String),
}

fn table_list_cursor_from_markers(
    access: &TableDataPlaneListAccess,
    operation: &str,
    prefix: &str,
    delimiter: Option<&str>,
    max_keys: usize,
    marker: Option<&str>,
    version_marker: Option<&str>,
) -> S3Result<(Option<String>, Option<String>, Option<String>)> {
    let Some(marker) = marker else {
        return Ok((None, None, None));
    };
    if !marker.starts_with(TABLE_DATA_PLANE_LIST_CURSOR_PREFIX) || version_marker != Some(marker) {
        return Ok((Some(marker.to_string()), version_marker.map(str::to_string), None));
    }
    let cursor = access.decode_cursor(operation, prefix, delimiter, max_keys, marker)?;
    Ok((
        cursor.marker().map(str::to_string),
        cursor.version_marker().map(str::to_string),
        cursor.common_prefix().map(str::to_string),
    ))
}

pub(crate) async fn list_objects_v2(
    store: Arc<ECStore>,
    access: &TableDataPlaneListAccess,
    request: ListObjectsV2Request<'_>,
) -> S3Result<ListObjectsV2Info<ObjectInfo>> {
    list_objects_v2_for_kind(store, access, ListingKind::V2, request).await
}

pub(super) async fn list_objects_v2_for_kind(
    store: Arc<ECStore>,
    access: &TableDataPlaneListAccess,
    kind: ListingKind,
    request: ListObjectsV2Request<'_>,
) -> S3Result<ListObjectsV2Info<ObjectInfo>> {
    list_objects_v2_with_limits(store, access, request, TABLE_LIST_LIMITS, kind).await
}

async fn list_objects_v2_with_limits(
    store: Arc<ECStore>,
    access: &TableDataPlaneListAccess,
    request: ListObjectsV2Request<'_>,
    limits: TableListLimits,
    kind: ListingKind,
) -> S3Result<ListObjectsV2Info<ObjectInfo>> {
    let ListObjectsV2Request {
        bucket,
        prefix,
        continuation_token,
        delimiter,
        max_keys,
        start_after,
        incl_deleted,
        opaque_cursor_supported,
    } = request;
    if max_keys == 0 {
        return Ok(ListObjectsV2Info::default());
    }
    let max_keys = usize::try_from(max_keys).map_err(|_| invalid_table_list_cursor())?;
    let operation = list_objects_v2_operation(incl_deleted);
    let (mut marker, mut last_visible_common_prefix) = match continuation_token {
        Some(token) => {
            if !token.starts_with(TABLE_DATA_PLANE_LIST_CURSOR_PREFIX) {
                return Err(invalid_table_list_cursor());
            }
            // Only the authenticated admin cursor carries the previous page width.
            // Every native S3 token must match this request's max-keys unchanged.
            let width = match kind {
                ListingKind::Admin {
                    previous_width: Some(width),
                } => width,
                _ => max_keys,
            };
            let cursor = access.decode_cursor(operation, prefix, delimiter, width, token)?;
            (cursor.marker().map(str::to_string), cursor.common_prefix().map(str::to_string))
        }
        None => (None, None),
    };
    let common_prefix_floor = continuation_token.is_none().then_some(start_after).flatten();
    let mut raw_start_after = continuation_token
        .is_none()
        .then(|| start_after.map(str::to_string))
        .flatten();
    let mut objects = Vec::new();
    let mut prefixes = Vec::new();
    let mut emitted_prefixes = HashSet::new();
    if let Some(common_prefix) = &last_visible_common_prefix {
        emitted_prefixes.insert(common_prefix.clone());
    }

    for page_index in 0..limits.max_raw_pages {
        // Table cursors store literal object names, not ecstore continuation tokens.
        let start = marker.clone().or_else(|| raw_start_after.take());
        let raw = match kind {
            ListingKind::Admin { .. } if incl_deleted => {
                store
                    .clone()
                    .list_admin_entries_with_delete_markers(bucket, prefix, None, None, limits.object_page_size(), start)
                    .await
            }
            _ => {
                store
                    .clone()
                    .list_objects_v2(bucket, prefix, None, None, limits.object_page_size(), false, start, incl_deleted)
                    .await
            }
        }
        .map_err(ApiError::from)?;

        let mut marker_after_visible = marker.clone();
        let mut marker_after_scanned = marker.clone();
        let mut skip_marker = None;
        let mut found_more = false;
        for object in raw.objects {
            let object_name = object.name.clone();
            let next_marker = Some(object_name.clone());
            marker_after_scanned.clone_from(&next_marker);
            let Some(entry) = object_list_entry(&object, prefix, delimiter) else {
                continue;
            };
            if let ObjectListEntry::Prefix(entry_prefix) = &entry
                && (common_prefix_floor.is_some_and(|floor| entry_prefix.as_str() <= floor)
                    || emitted_prefixes.contains(entry_prefix))
            {
                let bound = record_skip_marker(&mut skip_marker, entry_prefix);
                advance_key_marker(&mut marker_after_visible, &bound);
                continue;
            }
            if !access.allows_object(&object_name) {
                continue;
            }
            match entry {
                ObjectListEntry::Object if objects.len() + prefixes.len() < max_keys => {
                    objects.push(object);
                    marker_after_visible.clone_from(&next_marker);
                    last_visible_common_prefix = None;
                }
                ObjectListEntry::Prefix(entry_prefix) if objects.len() + prefixes.len() < max_keys => {
                    let bound = record_skip_marker(&mut skip_marker, &entry_prefix);
                    emitted_prefixes.insert(entry_prefix.clone());
                    prefixes.push(entry_prefix);
                    advance_key_marker(&mut marker_after_visible, &bound);
                    last_visible_common_prefix = prefixes.last().cloned();
                }
                _ => {
                    found_more = true;
                    break;
                }
            }
        }

        if found_more {
            let next_continuation_token = access.encode_cursor(
                operation,
                prefix,
                delimiter,
                max_keys,
                TableDataPlaneListCursorPosition {
                    marker: marker_after_visible,
                    version_marker: None,
                    common_prefix: last_visible_common_prefix,
                },
            )?;
            return Ok(ListObjectsV2Info {
                is_truncated: true,
                next_continuation_token: Some(next_continuation_token),
                objects,
                prefixes,
                ..Default::default()
            });
        }
        if !raw.is_truncated {
            return Ok(ListObjectsV2Info {
                objects,
                prefixes,
                ..Default::default()
            });
        }
        let (next_marker, _) = next_raw_position(marker_after_scanned, None, skip_marker);
        if next_marker == marker {
            return Err(table_list_scan_limit_error());
        }
        marker = next_marker;
        if page_index + 1 == limits.max_raw_pages {
            if !opaque_cursor_supported {
                return Err(table_list_scan_limit_error());
            }
            let next_continuation_token = access.encode_cursor(
                operation,
                prefix,
                delimiter,
                max_keys,
                TableDataPlaneListCursorPosition {
                    marker,
                    version_marker: None,
                    common_prefix: last_visible_common_prefix,
                },
            )?;
            return Ok(ListObjectsV2Info {
                is_truncated: true,
                next_continuation_token: Some(next_continuation_token),
                objects,
                prefixes,
                ..Default::default()
            });
        }
    }

    Err(table_list_scan_limit_error())
}

pub(crate) async fn list_object_versions(
    store: Arc<ECStore>,
    access: &TableDataPlaneListAccess,
    request: ListObjectVersionsRequest<'_>,
) -> S3Result<ListObjectVersionsInfo<ObjectInfo>> {
    list_object_versions_with_limits(store, access, request, TABLE_LIST_LIMITS).await
}

async fn list_object_versions_with_limits(
    store: Arc<ECStore>,
    access: &TableDataPlaneListAccess,
    request: ListObjectVersionsRequest<'_>,
    limits: TableListLimits,
) -> S3Result<ListObjectVersionsInfo<ObjectInfo>> {
    let ListObjectVersionsRequest {
        bucket,
        prefix,
        key_marker,
        version_id_marker,
        delimiter,
        max_keys,
    } = request;
    if max_keys == 0 {
        return Ok(ListObjectVersionsInfo::default());
    }
    let max_keys = usize::try_from(max_keys).map_err(|_| invalid_table_list_cursor())?;
    let (mut marker, mut version_marker, mut last_visible_common_prefix) = table_list_cursor_from_markers(
        access,
        LIST_OBJECT_VERSIONS_OPERATION,
        prefix,
        delimiter,
        max_keys,
        key_marker,
        version_id_marker,
    )?;
    let common_prefix_floor = key_marker.filter(|marker| !marker.starts_with(TABLE_DATA_PLANE_LIST_CURSOR_PREFIX));
    let mut objects = Vec::new();
    let mut prefixes = Vec::new();
    let mut emitted_prefixes = HashSet::new();
    if let Some(common_prefix) = &last_visible_common_prefix {
        emitted_prefixes.insert(common_prefix.clone());
    }

    for page_index in 0..limits.max_raw_pages {
        let raw = store
            .clone()
            .list_object_versions(bucket, prefix, marker.clone(), version_marker.clone(), None, limits.object_page_size())
            .await
            .map_err(ApiError::from)?;

        let mut marker_after_visible = marker.clone();
        let mut version_after_visible = version_marker.clone();
        let mut marker_after_scanned = marker.clone();
        let mut version_after_scanned = version_marker.clone();
        let mut skip_marker = None;
        let mut found_more = false;
        for object in raw.objects {
            let object_name = object.name.clone();
            let next_marker = Some(object_name.clone());
            let next_version = Some(
                object
                    .version_id
                    .map(|id| id.to_string())
                    .unwrap_or_else(|| "null".to_string()),
            );
            marker_after_scanned.clone_from(&next_marker);
            version_after_scanned.clone_from(&next_version);
            let Some(entry) = object_list_entry(&object, prefix, delimiter) else {
                continue;
            };
            if let ObjectListEntry::Prefix(entry_prefix) = &entry
                && (common_prefix_floor.is_some_and(|floor| entry_prefix.as_str() <= floor)
                    || emitted_prefixes.contains(entry_prefix))
            {
                let bound = record_skip_marker(&mut skip_marker, entry_prefix);
                advance_position_marker(&mut marker_after_visible, &mut version_after_visible, &bound);
                continue;
            }
            if !access.allows_object(&object_name) {
                continue;
            }
            match entry {
                ObjectListEntry::Object if objects.len() + prefixes.len() < max_keys => {
                    objects.push(object);
                    marker_after_visible.clone_from(&next_marker);
                    version_after_visible.clone_from(&next_version);
                    last_visible_common_prefix = None;
                }
                ObjectListEntry::Prefix(entry_prefix) if objects.len() + prefixes.len() < max_keys => {
                    let bound = record_skip_marker(&mut skip_marker, &entry_prefix);
                    emitted_prefixes.insert(entry_prefix.clone());
                    prefixes.push(entry_prefix);
                    advance_position_marker(&mut marker_after_visible, &mut version_after_visible, &bound);
                    last_visible_common_prefix = prefixes.last().cloned();
                }
                _ => {
                    found_more = true;
                    break;
                }
            }
        }

        if found_more {
            let token = access.encode_cursor(
                LIST_OBJECT_VERSIONS_OPERATION,
                prefix,
                delimiter,
                max_keys,
                TableDataPlaneListCursorPosition {
                    marker: marker_after_visible,
                    version_marker: version_after_visible,
                    common_prefix: last_visible_common_prefix,
                },
            )?;
            return Ok(ListObjectVersionsInfo {
                is_truncated: true,
                next_marker: Some(token.clone()),
                next_version_idmarker: Some(token),
                objects,
                prefixes,
            });
        }
        if !raw.is_truncated {
            return Ok(ListObjectVersionsInfo {
                objects,
                prefixes,
                ..Default::default()
            });
        }
        let (next_marker, next_version_marker) = next_raw_position(marker_after_scanned, version_after_scanned, skip_marker);
        if next_marker == marker && next_version_marker == version_marker {
            return Err(table_list_scan_limit_error());
        }
        marker = next_marker;
        version_marker = next_version_marker;
        if page_index + 1 == limits.max_raw_pages {
            let token = access.encode_cursor(
                LIST_OBJECT_VERSIONS_OPERATION,
                prefix,
                delimiter,
                max_keys,
                TableDataPlaneListCursorPosition {
                    marker,
                    version_marker,
                    common_prefix: last_visible_common_prefix,
                },
            )?;
            return Ok(ListObjectVersionsInfo {
                is_truncated: true,
                next_marker: Some(token.clone()),
                next_version_idmarker: Some(token),
                objects,
                prefixes,
            });
        }
    }

    Err(table_list_scan_limit_error())
}

pub(crate) async fn list_multipart_uploads(
    store: Arc<ECStore>,
    access: &TableDataPlaneListAccess,
    request: ListMultipartUploadsRequest<'_>,
) -> S3Result<ListMultipartsInfo> {
    list_multipart_uploads_with_limits(store, access, request, TABLE_LIST_LIMITS).await
}

async fn list_multipart_uploads_with_limits(
    store: Arc<ECStore>,
    access: &TableDataPlaneListAccess,
    request: ListMultipartUploadsRequest<'_>,
    limits: TableListLimits,
) -> S3Result<ListMultipartsInfo> {
    let ListMultipartUploadsRequest {
        bucket,
        prefix,
        key_marker,
        upload_id_marker,
        delimiter,
        max_uploads,
        expected_incarnation_id,
    } = request;
    if max_uploads == 0 {
        return Ok(ListMultipartsInfo {
            key_marker: key_marker.map(str::to_string),
            upload_id_marker: upload_id_marker.map(str::to_string),
            max_uploads,
            prefix: prefix.to_string(),
            delimiter: delimiter.map(str::to_string),
            ..Default::default()
        });
    }
    let (mut marker, mut upload_marker, mut last_visible_common_prefix) = table_list_cursor_from_markers(
        access,
        &format!("{LIST_MULTIPART_UPLOADS_OPERATION}:{expected_incarnation_id}"),
        prefix,
        delimiter,
        max_uploads,
        key_marker,
        upload_id_marker,
    )?;
    let common_prefix_floor = key_marker.filter(|marker| !marker.starts_with(TABLE_DATA_PLANE_LIST_CURSOR_PREFIX));
    let mut uploads = Vec::new();
    let mut common_prefixes = Vec::new();
    let mut emitted_prefixes = HashSet::new();
    if let Some(common_prefix) = &last_visible_common_prefix {
        emitted_prefixes.insert(common_prefix.clone());
    }

    for page_index in 0..limits.max_raw_pages {
        let raw = store
            .list_multipart_uploads_for_bucket_incarnation(
                bucket,
                prefix,
                marker.clone(),
                upload_marker.clone(),
                None,
                limits.raw_page_size,
                expected_incarnation_id,
            )
            .await
            .map_err(ApiError::from)?;

        let mut marker_after_visible = marker.clone();
        let mut upload_after_visible = upload_marker.clone();
        let mut marker_after_scanned = marker.clone();
        let mut upload_after_scanned = upload_marker.clone();
        let mut skip_marker = None;
        let mut found_more = false;
        for upload in raw.uploads {
            let object_name = upload.object.clone();
            let next_marker = Some(object_name.clone());
            let next_upload = Some(upload.upload_id.clone());
            marker_after_scanned.clone_from(&next_marker);
            upload_after_scanned.clone_from(&next_upload);
            let Some(entry) = multipart_list_entry(upload, prefix, delimiter) else {
                continue;
            };
            if let MultipartListEntry::Prefix(entry_prefix) = &entry
                && (common_prefix_floor.is_some_and(|floor| entry_prefix.as_str() <= floor)
                    || emitted_prefixes.contains(entry_prefix))
            {
                let bound = record_skip_marker(&mut skip_marker, entry_prefix);
                advance_position_marker(&mut marker_after_visible, &mut upload_after_visible, &bound);
                continue;
            }
            if !access.allows_object(&object_name) {
                continue;
            }
            match entry {
                MultipartListEntry::Upload(upload) if uploads.len() + common_prefixes.len() < max_uploads => {
                    uploads.push(upload);
                    marker_after_visible.clone_from(&next_marker);
                    upload_after_visible.clone_from(&next_upload);
                    last_visible_common_prefix = None;
                }
                MultipartListEntry::Prefix(entry_prefix) if uploads.len() + common_prefixes.len() < max_uploads => {
                    let bound = record_skip_marker(&mut skip_marker, &entry_prefix);
                    emitted_prefixes.insert(entry_prefix.clone());
                    common_prefixes.push(entry_prefix);
                    advance_position_marker(&mut marker_after_visible, &mut upload_after_visible, &bound);
                    last_visible_common_prefix = common_prefixes.last().cloned();
                }
                _ => {
                    found_more = true;
                    break;
                }
            }
        }

        if found_more {
            let token = access.encode_cursor(
                &format!("{LIST_MULTIPART_UPLOADS_OPERATION}:{expected_incarnation_id}"),
                prefix,
                delimiter,
                max_uploads,
                TableDataPlaneListCursorPosition {
                    marker: marker_after_visible,
                    version_marker: upload_after_visible,
                    common_prefix: last_visible_common_prefix,
                },
            )?;
            return Ok(ListMultipartsInfo {
                key_marker: key_marker.map(str::to_string),
                upload_id_marker: upload_id_marker.map(str::to_string),
                next_key_marker: Some(token.clone()),
                next_upload_id_marker: Some(token),
                max_uploads,
                is_truncated: true,
                uploads,
                prefix: prefix.to_string(),
                delimiter: delimiter.map(str::to_string),
                common_prefixes,
            });
        }
        if !raw.is_truncated {
            return Ok(ListMultipartsInfo {
                key_marker: key_marker.map(str::to_string),
                upload_id_marker: upload_id_marker.map(str::to_string),
                max_uploads,
                uploads,
                prefix: prefix.to_string(),
                delimiter: delimiter.map(str::to_string),
                common_prefixes,
                ..Default::default()
            });
        }
        let (next_marker, next_upload_marker) = next_raw_position(marker_after_scanned, upload_after_scanned, skip_marker);
        if next_marker == marker && next_upload_marker == upload_marker {
            return Err(table_list_scan_limit_error());
        }
        marker = next_marker;
        upload_marker = next_upload_marker;
        if page_index + 1 == limits.max_raw_pages {
            let token = access.encode_cursor(
                &format!("{LIST_MULTIPART_UPLOADS_OPERATION}:{expected_incarnation_id}"),
                prefix,
                delimiter,
                max_uploads,
                TableDataPlaneListCursorPosition {
                    marker,
                    version_marker: upload_marker,
                    common_prefix: last_visible_common_prefix,
                },
            )?;
            return Ok(ListMultipartsInfo {
                key_marker: key_marker.map(str::to_string),
                upload_id_marker: upload_id_marker.map(str::to_string),
                next_key_marker: Some(token.clone()),
                next_upload_id_marker: Some(token),
                max_uploads,
                is_truncated: true,
                uploads,
                prefix: prefix.to_string(),
                delimiter: delimiter.map(str::to_string),
                common_prefixes,
            });
        }
    }

    Err(table_list_scan_limit_error())
}

#[cfg(test)]
mod tests {
    use super::{
        MultipartListEntry, ObjectListEntry, S3_MAX_OBJECT_KEY_BYTES, common_prefix_skip_marker, multipart_list_entry,
        object_list_entry,
    };
    use crate::app::storage_api::bucket_usecase::StorageObjectInfo as ObjectInfo;
    use crate::app::storage_api::multipart_usecase::contract::multipart::MultipartInfo;

    #[test]
    fn common_prefix_skip_marker_bounds_every_valid_key_under_the_prefix() {
        let prefix = "warehouse/iceberg/ns-a/";
        let marker = common_prefix_skip_marker(prefix);
        assert!(marker.len() > S3_MAX_OBJECT_KEY_BYTES);
        assert!(marker.starts_with(prefix));

        let mut maximal_key = prefix.to_owned();
        while maximal_key.len() + char::MAX.len_utf8() <= S3_MAX_OBJECT_KEY_BYTES {
            maximal_key.push(char::MAX);
        }
        let padded_key = format!("{prefix}data/part-00000.parquet");
        let sibling_key = "warehouse/iceberg/ns-a0/data/part-00000.parquet";
        for key in [padded_key.as_str(), maximal_key.as_str()] {
            assert!(key.len() <= S3_MAX_OBJECT_KEY_BYTES);
            assert!(key < marker.as_str(), "the marker must pass every key under the prefix: {key:?}");
        }
        assert!(sibling_key > marker.as_str(), "the marker must stay before the next sibling prefix");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn protected_table_list_resumes_after_a_literal_cache_shaped_key() {
        use super::{ListObjectsV2Request, list_objects_v2};
        use crate::app::storage_api::bucket_usecase::access::TableDataPlaneListAccess;
        use crate::app::storage_api::test::StoragePutObjReader;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::app::storage_api::test::contract::object::ObjectIO as _;

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let bucket = format!("table-marker-{}", uuid::Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        // A literal key shaped like a cache marker. Windows hosts reject ':' in
        // object keys, so no such key can exist there; the Windows spelling keeps
        // the same sort position so the protected listing still resumes across it.
        #[cfg(not(windows))]
        let cache_shaped_key = "tables/table-id/a[rustfs_cache:v2,return:]";
        #[cfg(windows)]
        let cache_shaped_key = "tables/table-id/a[rustfs_cache-v2,return-]";
        let keys = [
            "tables/table-id/a0",
            "tables/table-id/a1",
            cache_shaped_key,
            "tables/table-id/z",
        ];
        for key in keys.into_iter().chain(["tables/zz-denied/hidden"]) {
            store
                .put_object(&bucket, key, &mut StoragePutObjReader::from_vec(vec![1]), &Default::default())
                .await
                .expect("seed object");
        }
        let access = TableDataPlaneListAccess::test_listing_fixture(&bucket);
        let mut token = None;
        for (index, key) in keys.into_iter().enumerate() {
            let page = list_objects_v2(
                store.clone(),
                &access,
                ListObjectsV2Request {
                    bucket: &bucket,
                    prefix: "",
                    continuation_token: token.as_deref(),
                    delimiter: None,
                    max_keys: 1,
                    start_after: None,
                    incl_deleted: false,
                    opaque_cursor_supported: true,
                },
            )
            .await
            .expect("list next protected page");
            assert_eq!(page.objects.iter().map(|object| object.name.as_str()).collect::<Vec<_>>(), [key]);
            assert_eq!(page.is_truncated, index + 1 < keys.len());
            token = page.next_continuation_token;
        }
        assert!(token.is_none());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn protected_table_list_skips_the_rest_of_an_emitted_prefix_past_the_raw_page_cap() {
        use super::{ListObjectsV2Request, TableListLimits, list_objects_v2_with_limits};
        use crate::app::storage_api::bucket_usecase::access::{TABLE_DATA_PLANE_LIST_CURSOR_PREFIX, TableDataPlaneListAccess};
        use crate::app::storage_api::test::StoragePutObjReader;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::app::storage_api::test::contract::object::ObjectIO as _;

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let bucket = format!("table-prefix-skip-{}", uuid::Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        let keys = (0..6).map(|index| format!("warehouse/iceberg/ns-a/data/{index:05}")).chain([
            "warehouse/iceberg/ns-b/data/one".to_owned(),
            "warehouse/iceberg/ns-c/data/one".to_owned(),
        ]);
        for key in keys {
            store
                .put_object(&bucket, &key, &mut StoragePutObjReader::from_vec(vec![1]), &Default::default())
                .await
                .expect("seed object");
        }
        let access = TableDataPlaneListAccess::test_listing_fixture(&bucket);
        let expected_prefixes = [
            "warehouse/iceberg/ns-a/",
            "warehouse/iceberg/ns-b/",
            "warehouse/iceberg/ns-c/",
        ];
        let limits = TableListLimits {
            raw_page_size: 1,
            max_raw_pages: 4,
        };
        let page = list_objects_v2_with_limits(
            store.clone(),
            &access,
            ListObjectsV2Request {
                bucket: &bucket,
                prefix: "warehouse/iceberg/",
                continuation_token: None,
                delimiter: Some("/"),
                max_keys: 1000,
                start_after: None,
                incl_deleted: false,
                opaque_cursor_supported: true,
            },
            limits,
            super::ListingKind::V2,
        )
        .await
        .expect("list visible warehouse prefixes");
        assert_eq!(page.prefixes, expected_prefixes);
        assert!(page.objects.is_empty());
        assert!(!page.is_truncated);
        assert!(page.next_continuation_token.is_none());

        let mut token = None;
        let mut seen_prefixes = Vec::new();
        let mut pages = 0;
        loop {
            pages += 1;
            assert!(pages <= 3, "protected prefix pagination did not terminate");
            let page = list_objects_v2_with_limits(
                store.clone(),
                &access,
                ListObjectsV2Request {
                    bucket: &bucket,
                    prefix: "warehouse/iceberg/",
                    continuation_token: token.as_deref(),
                    delimiter: Some("/"),
                    max_keys: 2,
                    start_after: None,
                    incl_deleted: false,
                    opaque_cursor_supported: true,
                },
                limits,
                super::ListingKind::V2,
            )
            .await
            .expect("list next protected warehouse prefix page");
            assert!(page.objects.is_empty());
            seen_prefixes.extend(page.prefixes);
            match page.next_continuation_token {
                Some(next) => {
                    assert!(page.is_truncated);
                    assert!(next.starts_with(TABLE_DATA_PLANE_LIST_CURSOR_PREFIX));
                    assert!(!next.contains("warehouse/iceberg/"));
                    token = Some(next);
                }
                None => {
                    assert!(!page.is_truncated);
                    break;
                }
            }
        }
        assert_eq!(seen_prefixes, expected_prefixes);
        assert_eq!(pages, 2);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn protected_table_list_filters_delimited_prefixes_and_paginates_with_opaque_cursors() {
        use super::{ListObjectsV2Request, list_objects_v2};
        use crate::app::storage_api::bucket_usecase::access::{TABLE_DATA_PLANE_LIST_CURSOR_PREFIX, TableDataPlaneListAccess};
        use crate::app::storage_api::test::StoragePutObjReader;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::app::storage_api::test::contract::object::ObjectIO as _;

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let bucket = format!("table-delimited-{}", uuid::Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        #[cfg(not(windows))]
        let cache_shaped_prefix = "tables/table-id/c[rustfs_cache:v2,return:]/";
        #[cfg(windows)]
        let cache_shaped_prefix = "tables/table-id/c[rustfs_cache-v2,return-]/";
        let keys = [
            format!("{cache_shaped_prefix}one"),
            "tables/table-id/a/one".to_string(),
            "tables/table-id/a/two".to_string(),
            "tables/table-id/b/one".to_string(),
            "tables/table-id/d/one".to_string(),
            "tables/zz-denied/a/one".to_string(),
            ".rustfs-table/warehouses/default/namespaces/test/tables/denied/metadata/00001.metadata.json".to_string(),
            "ordinary/one".to_string(),
        ];
        for key in keys {
            store
                .put_object(&bucket, &key, &mut StoragePutObjReader::from_vec(vec![1]), &Default::default())
                .await
                .expect("seed object");
        }
        let access = TableDataPlaneListAccess::test_listing_fixture(&bucket);
        fn request<'a>(
            bucket: &'a str,
            prefix: &'a str,
            delimiter: Option<&'a str>,
            continuation_token: Option<&'a str>,
            max_keys: i32,
            start_after: Option<&'a str>,
        ) -> ListObjectsV2Request<'a> {
            ListObjectsV2Request {
                bucket,
                prefix,
                continuation_token,
                delimiter,
                max_keys,
                start_after,
                incl_deleted: false,
                opaque_cursor_supported: true,
            }
        }

        let root = list_objects_v2(store.clone(), &access, request(&bucket, "", Some("/"), None, 100, None))
            .await
            .expect("list root with delimiter");
        assert_eq!(root.prefixes, ["ordinary/", "tables/"]);
        assert!(root.objects.is_empty());
        assert!(!root.is_truncated);

        let visible = list_objects_v2(store.clone(), &access, request(&bucket, "tables/", Some("/"), None, 100, None))
            .await
            .expect("list visible table prefixes");
        assert_eq!(visible.prefixes, ["tables/table-id/"]);
        assert!(visible.objects.is_empty());
        assert!(!visible.is_truncated);

        let denied = list_objects_v2(store.clone(), &access, request(&bucket, "tables/zz-denied/", Some("/"), None, 100, None))
            .await
            .expect("list denied table prefixes");
        assert!(denied.objects.is_empty());
        assert!(denied.prefixes.is_empty());
        assert!(!denied.is_truncated);

        let after_floor = list_objects_v2(
            store.clone(),
            &access,
            request(&bucket, "tables/table-id/", Some("/"), None, 100, Some("tables/table-id/b/0")),
        )
        .await
        .expect("list after the common prefix floor");
        assert_eq!(after_floor.prefixes, [cache_shaped_prefix, "tables/table-id/d/"]);
        assert!(after_floor.objects.is_empty());
        assert!(!after_floor.is_truncated);

        let mut token = None;
        let mut seen_prefixes = Vec::new();
        let mut pages = 0;
        loop {
            pages += 1;
            assert!(pages <= 4, "protected table prefix pagination did not terminate");
            let page = list_objects_v2(
                store.clone(),
                &access,
                request(&bucket, "tables/table-id/", Some("/"), token.as_deref(), 1, None),
            )
            .await
            .expect("list next protected prefix page");
            assert!(page.objects.is_empty());
            seen_prefixes.extend(page.prefixes);
            match page.next_continuation_token {
                Some(next) => {
                    assert!(page.is_truncated);
                    assert!(next.starts_with(TABLE_DATA_PLANE_LIST_CURSOR_PREFIX));
                    assert!(!next.contains("tables/table-id/"));
                    token = Some(next);
                }
                None => {
                    assert!(!page.is_truncated);
                    break;
                }
            }
        }
        assert_eq!(
            seen_prefixes,
            [
                "tables/table-id/a/",
                "tables/table-id/b/",
                cache_shaped_prefix,
                "tables/table-id/d/"
            ]
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn protected_version_listing_filters_delimited_prefixes_and_paginates_with_opaque_cursors() {
        use super::{ListObjectVersionsRequest, TableListLimits, list_object_versions_with_limits};
        use crate::app::storage_api::bucket_usecase::access::{TABLE_DATA_PLANE_LIST_CURSOR_PREFIX, TableDataPlaneListAccess};
        use crate::app::storage_api::test::StoragePutObjReader;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::app::storage_api::test::contract::object::ObjectIO as _;

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let bucket = format!("table-versions-delimited-{}", uuid::Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        for key in [
            "tables/table-id/a/one",
            "tables/table-id/a/two",
            "tables/table-id/b/one",
            "tables/zz-denied/a/one",
        ] {
            store
                .put_object(&bucket, key, &mut StoragePutObjReader::from_vec(vec![1]), &Default::default())
                .await
                .expect("seed object");
        }
        let access = TableDataPlaneListAccess::test_listing_fixture(&bucket);
        let limits = TableListLimits {
            raw_page_size: 1,
            max_raw_pages: 2,
        };
        let visible = list_object_versions_with_limits(
            store.clone(),
            &access,
            ListObjectVersionsRequest {
                bucket: &bucket,
                prefix: "tables/",
                key_marker: None,
                version_id_marker: None,
                delimiter: Some("/"),
                max_keys: 100,
            },
            limits,
        )
        .await
        .expect("list visible version prefixes");
        assert_eq!(visible.prefixes, ["tables/table-id/"]);
        assert!(visible.objects.is_empty());
        assert!(!visible.is_truncated);

        let mut key_marker = None;
        let mut version_marker = None;
        let mut seen_prefixes = Vec::new();
        let mut pages = 0;
        loop {
            pages += 1;
            assert!(pages <= 4, "protected version prefix pagination did not terminate");
            let page = list_object_versions_with_limits(
                store.clone(),
                &access,
                ListObjectVersionsRequest {
                    bucket: &bucket,
                    prefix: "tables/table-id/",
                    key_marker: key_marker.as_deref(),
                    version_id_marker: version_marker.as_deref(),
                    delimiter: Some("/"),
                    max_keys: 1,
                },
                limits,
            )
            .await
            .expect("list next protected version prefix page");
            assert!(page.objects.is_empty());
            seen_prefixes.extend(page.prefixes);
            match page.next_marker {
                Some(next) => {
                    assert!(page.is_truncated);
                    assert_eq!(page.next_version_idmarker.as_deref(), Some(next.as_str()));
                    assert!(next.starts_with(TABLE_DATA_PLANE_LIST_CURSOR_PREFIX));
                    key_marker = Some(next.clone());
                    version_marker = Some(next);
                }
                None => {
                    assert!(!page.is_truncated);
                    break;
                }
            }
        }
        assert_eq!(seen_prefixes, ["tables/table-id/a/", "tables/table-id/b/"]);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn protected_multipart_listing_filters_delimited_prefixes_and_paginates_with_opaque_cursors() {
        use super::{ListMultipartUploadsRequest, TableListLimits, list_multipart_uploads_with_limits};
        use crate::app::storage_api::bucket_usecase::access::{TABLE_DATA_PLANE_LIST_CURSOR_PREFIX, TableDataPlaneListAccess};
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::app::storage_api::test::contract::multipart::MultipartOperations as _;

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let bucket = format!("table-uploads-delimited-{}", uuid::Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        for key in [
            "tables/table-id/a/one",
            "tables/table-id/a/two",
            "tables/table-id/b/one",
            "tables/zz-denied/a/one",
        ] {
            store
                .new_multipart_upload(&bucket, key, &Default::default())
                .await
                .expect("stage multipart upload");
        }
        let expected_incarnation_id = store
            .bucket_incarnation_id_from_disk(&bucket)
            .await
            .expect("resolve test bucket incarnation");
        let access = TableDataPlaneListAccess::test_listing_fixture(&bucket);
        let limits = TableListLimits {
            raw_page_size: 1,
            max_raw_pages: 2,
        };
        let visible = list_multipart_uploads_with_limits(
            store.clone(),
            &access,
            ListMultipartUploadsRequest {
                bucket: &bucket,
                prefix: "tables/",
                key_marker: None,
                upload_id_marker: None,
                delimiter: Some("/"),
                max_uploads: 100,
                expected_incarnation_id,
            },
            limits,
        )
        .await
        .expect("list visible multipart prefixes");
        assert_eq!(visible.common_prefixes, ["tables/table-id/"]);
        assert!(visible.uploads.is_empty());
        assert!(!visible.is_truncated);

        let mut key_marker = None;
        let mut upload_marker = None;
        let mut seen_prefixes = Vec::new();
        let mut pages = 0;
        loop {
            pages += 1;
            assert!(pages <= 4, "protected multipart prefix pagination did not terminate");
            let page = list_multipart_uploads_with_limits(
                store.clone(),
                &access,
                ListMultipartUploadsRequest {
                    bucket: &bucket,
                    prefix: "tables/table-id/",
                    key_marker: key_marker.as_deref(),
                    upload_id_marker: upload_marker.as_deref(),
                    delimiter: Some("/"),
                    max_uploads: 1,
                    expected_incarnation_id,
                },
                limits,
            )
            .await
            .expect("list next protected multipart prefix page");
            assert!(page.uploads.is_empty());
            seen_prefixes.extend(page.common_prefixes);
            match page.next_key_marker {
                Some(next) => {
                    assert!(page.is_truncated);
                    assert_eq!(page.next_upload_id_marker.as_deref(), Some(next.as_str()));
                    assert!(next.starts_with(TABLE_DATA_PLANE_LIST_CURSOR_PREFIX));
                    key_marker = Some(next.clone());
                    upload_marker = Some(next);
                }
                None => {
                    assert!(!page.is_truncated);
                    break;
                }
            }
        }
        assert_eq!(seen_prefixes, ["tables/table-id/a/", "tables/table-id/b/"]);
    }

    #[test]
    fn object_list_entry_keeps_an_object_without_a_delimiter() {
        let object = ObjectInfo {
            name: "tables/orders/data/file.parquet".to_string(),
            ..Default::default()
        };
        let entry = object_list_entry(&object, "tables/", None);

        assert!(matches!(entry, Some(ObjectListEntry::Object)));
    }

    #[test]
    fn object_list_entry_folds_only_visible_keys_into_common_prefixes() {
        let object = ObjectInfo {
            name: "tables/orders/data/file.parquet".to_string(),
            ..Default::default()
        };
        let entry = object_list_entry(&object, "tables/", Some("/"));

        assert!(matches!(entry, Some(ObjectListEntry::Prefix(prefix)) if prefix == "tables/orders/"));
    }

    #[test]
    fn multipart_list_entry_folds_only_visible_uploads_into_common_prefixes() {
        let entry = multipart_list_entry(
            MultipartInfo {
                object: "tables/orders/data/file.parquet".to_string(),
                ..Default::default()
            },
            "tables/",
            Some("/"),
        );

        assert!(matches!(entry, Some(MultipartListEntry::Prefix(prefix)) if prefix == "tables/orders/"));
    }
}
