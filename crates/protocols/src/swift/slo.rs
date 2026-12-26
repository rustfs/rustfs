// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Static Large Objects (SLO) support for Swift API
//!
//! SLO provides manifest-based multi-part file uploads with validation.
//! Large files (>5GB) are split into segments, and a manifest defines
//! how segments are assembled on download.

use super::handler::SwiftRequestBody;
use super::storage_api::large_object::HTTPRangeSpec;
use super::{SwiftError, SwiftResult, object};
use axum::http::{HeaderMap, Response, StatusCode};
use md5::{Digest as Md5Digest, Md5};
use rustfs_credentials::Credentials;
use rustfs_s3_types::Body;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::io::Cursor;

/// Maximum accepted size of an SLO manifest document (2 MiB).
pub const MAX_SLO_MANIFEST_SIZE: usize = 2 * 1024 * 1024;
/// Maximum number of segments allowed in an SLO manifest (OpenStack Swift default).
pub const MAX_SLO_SEGMENTS: usize = 1_000;

/// SLO manifest segment descriptor
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SLOSegment {
    /// Segment path: "/container/object"
    pub path: String,

    /// Segment size in bytes (must match actual)
    #[serde(rename = "size_bytes")]
    pub size_bytes: u64,

    /// MD5 ETag of segment (must match actual)
    pub etag: String,

    /// Optional: byte range within segment
    #[serde(skip_serializing_if = "Option::is_none")]
    pub range: Option<String>,
}

/// SLO manifest document
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SLOManifest {
    /// List of segments in assembly order
    #[serde(default)]
    pub segments: Vec<SLOSegment>,

    /// Manifest creation timestamp
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
}

impl SLOManifest {
    /// Apply the same segment limit to uploaded and stored manifests.
    pub fn from_json(data: &[u8]) -> Result<Self, SwiftError> {
        let manifest: Self =
            serde_json::from_slice(data).map_err(|e| SwiftError::BadRequest(format!("Invalid SLO manifest: {}", e)))?;
        if manifest.segments.len() > MAX_SLO_SEGMENTS {
            return Err(SwiftError::BadRequest(format!(
                "SLO manifest exceeds maximum of {MAX_SLO_SEGMENTS} segments"
            )));
        }
        manifest.checked_total_size()?;
        Ok(manifest)
    }

    /// Calculate total assembled size, failing closed if cumulative segment sizes overflow `u64`
    pub fn checked_total_size(&self) -> Result<u64, SwiftError> {
        self.segments.iter().try_fold(0u64, |acc, s| {
            acc.checked_add(s.size_bytes)
                .ok_or_else(|| SwiftError::BadRequest("SLO manifest total size overflows u64".to_string()))
        })
    }

    /// Calculate total assembled size (saturating fallback for pure callers)
    pub fn total_size(&self) -> u64 {
        self.checked_total_size().unwrap_or(u64::MAX)
    }

    /// Calculate SLO ETag: "{MD5(concat_etags)}-{count}"
    pub fn calculate_etag(&self) -> String {
        // Concatenate all ETags
        let mut etag_concat = String::new();
        for seg in &self.segments {
            // Remove quotes from etag if present
            let etag = seg.etag.trim_matches('"');
            etag_concat.push_str(etag);
        }

        let mut hasher = Md5::new();
        hasher.update(etag_concat.as_bytes());
        format!(
            "\"{}-{}\"",
            hex_simd::encode_to_string(hasher.finalize(), hex_simd::AsciiCase::Lower),
            self.segments.len()
        )
    }

    /// Validate manifest against actual segments
    pub async fn validate(&self, account: &str, credentials: &Credentials, headers: &HeaderMap) -> Result<(), SwiftError> {
        if self.segments.is_empty() {
            return Err(SwiftError::BadRequest("SLO manifest must contain at least one segment".to_string()));
        }
        self.checked_total_size()?;

        authorize_slo_segment_containers(account, self, credentials, headers, false).await?;

        for segment in &self.segments {
            // Parse path: "/container/object"
            let (container, object_name) = parse_segment_path(&segment.path)?;

            // HEAD segment to get actual ETag and size
            let info = object::head_object(account, &container, &object_name, credentials).await?;

            // Validate ETag match (remove quotes for comparison)
            let expected_etag = segment.etag.trim_matches('"');
            let actual_etag = info.etag.as_deref().unwrap_or("").trim_matches('"');

            if actual_etag != expected_etag {
                return Err(SwiftError::Conflict(format!(
                    "Segment {} ETag mismatch: expected {}, got {}",
                    segment.path, expected_etag, actual_etag
                )));
            }

            // Validate size match against logical plaintext size (default SSE inflates physical size)
            let actual_size = info.get_actual_size().unwrap_or(info.size);
            if actual_size != segment.size_bytes as i64 {
                return Err(SwiftError::Conflict(format!(
                    "Segment {} size mismatch: expected {}, got {}",
                    segment.path, segment.size_bytes, actual_size
                )));
            }
        }
        Ok(())
    }
}

/// Parse segment path "/container/object" into (container, object)
fn parse_segment_path(path: &str) -> Result<(String, String), SwiftError> {
    let path = path.trim_start_matches('/');
    let parts: Vec<&str> = path.splitn(2, '/').collect();

    if parts.len() != 2 {
        return Err(SwiftError::BadRequest(format!("Invalid segment path: {}", path)));
    }

    Ok((parts[0].to_string(), parts[1].to_string()))
}

/// Authorize each distinct segment container before any segment metadata is read or
/// streamed. The caller already authorized the manifest container; segment paths may
/// name other containers in the same account, whose ACLs must be enforced separately.
async fn authorize_slo_segment_containers(
    account: &str,
    manifest: &SLOManifest,
    credentials: &Credentials,
    headers: &HeaderMap,
    is_write: bool,
) -> Result<(), SwiftError> {
    let mut authorized = HashSet::new();
    for segment in &manifest.segments {
        let (container, _) = parse_segment_path(&segment.path)?;
        if authorized.insert(container.clone()) {
            super::handler::check_container_acl(account, &container, credentials, is_write, headers).await?;
        }
    }
    Ok(())
}

/// Check if object is an SLO by querying metadata
pub async fn is_slo_object(
    account: &str,
    container: &str,
    object: &str,
    credentials: &Option<Credentials>,
) -> Result<bool, SwiftError> {
    // Require credentials
    let creds = credentials
        .as_ref()
        .ok_or_else(|| SwiftError::Unauthorized("Credentials required".to_string()))?;

    let info = object::head_object(account, container, object, creds).await?;
    Ok(info.user_defined.get("x-swift-slo").map(|v| v == "true").unwrap_or(false))
}

/// Generate transaction ID for response headers
fn generate_trans_id() -> String {
    format!("tx{}", uuid::Uuid::new_v4().as_simple())
}

/// Calculate which segments and byte ranges to fetch for a given range request
fn calculate_segments_for_range(
    manifest: &SLOManifest,
    start: u64,
    end: u64,
) -> Result<Vec<(usize, u64, u64, SLOSegment)>, SwiftError> {
    manifest.checked_total_size()?;
    let mut result = Vec::new();
    let mut current_offset = 0u64;

    for (idx, segment) in manifest.segments.iter().enumerate() {
        // Empty segments contribute no bytes; skip them so the `size_bytes - 1`
        // arithmetic below cannot underflow.
        if segment.size_bytes == 0 {
            continue;
        }

        let segment_start = current_offset;
        let next_offset = current_offset
            .checked_add(segment.size_bytes)
            .ok_or_else(|| SwiftError::BadRequest("SLO segment offset overflows u64".to_string()))?;
        let segment_end = next_offset - 1;

        // Check if this segment overlaps with requested range
        if segment_end >= start && segment_start <= end {
            // Calculate byte range within this segment
            let byte_start = start.saturating_sub(segment_start);

            let byte_end = if end < segment_end {
                end - segment_start
            } else {
                segment.size_bytes - 1
            };

            result.push((idx, byte_start, byte_end, segment.clone()));
        }

        current_offset = next_offset;

        // Stop if we've passed the requested range
        if current_offset > end {
            break;
        }
    }

    Ok(result)
}

#[cfg(test)]
fn parse_range_header(range_str: &str, total_size: u64) -> Result<(u64, u64), SwiftError> {
    match object::parse_range_request(range_str, total_size) {
        object::RangeRequest::Satisfied { start, end, .. } => Ok((start, end)),
        _ => Err(SwiftError::BadRequest("Invalid Range header".to_string())),
    }
}

/// Handle PUT /v1/{account}/{container}/{object}?multipart-manifest=put
pub async fn handle_slo_put(
    account: &str,
    container: &str,
    object: &str,
    body: SwiftRequestBody,
    headers: &HeaderMap,
    credentials: &Option<Credentials>,
) -> Result<Response<Body>, SwiftError> {
    // Require credentials
    let creds = credentials
        .as_ref()
        .ok_or_else(|| SwiftError::Unauthorized("Credentials required for SLO operations".to_string()))?;

    // 1. Stream-read manifest JSON bounded at MAX_SLO_MANIFEST_SIZE (fails closed mid-stream)
    super::handler::check_declared_body_limit(headers, MAX_SLO_MANIFEST_SIZE, "SLO manifest")?;
    let manifest_bytes = super::handler::collect_limited_body(body, MAX_SLO_MANIFEST_SIZE, "SLO manifest").await?;

    // 2. Parse manifest
    let manifest = SLOManifest::from_json(&manifest_bytes)?;

    // 3. Validate segments exist and match ETags/sizes
    manifest.validate(account, creds, headers).await?;

    // 4. Atomically reserve container quota for both the manifest object and marker object
    let manifest_len = manifest_bytes.len() as u64;
    let _slo_quota_guard = super::quota::reserve_upload_quota(account, container, Some(manifest_len), 2, creds).await?;

    // 5. Store manifest as S3 object with metadata marker
    let mut metadata = HashMap::new();
    metadata.insert("x-swift-slo".to_string(), "true".to_string());
    metadata.insert("x-slo-etag".to_string(), manifest.calculate_etag().trim_matches('"').to_string());
    metadata.insert("x-slo-size".to_string(), manifest.total_size().to_string());

    // Extract custom headers (X-Object-Meta-*)
    for (key, value) in headers {
        if key.as_str().starts_with("x-object-meta-")
            && let Ok(v) = value.to_str()
        {
            metadata.insert(key.to_string(), v.to_string());
        }
    }

    // Store manifest JSON as object content with special key
    let manifest_key = format!("{}.slo-manifest", object);
    object::put_object_with_metadata_and_size(
        account,
        container,
        &manifest_key,
        credentials,
        Cursor::new(manifest_bytes.to_vec()),
        &metadata,
        Some(manifest_len),
        Some(super::quota::QuotaReservationGuard::noop()),
    )
    .await?;

    // 6. Create zero-byte marker object at original path
    object::put_object_with_metadata_and_size(
        account,
        container,
        object,
        credentials,
        Cursor::new(Vec::new()),
        &metadata,
        Some(0),
        Some(super::quota::QuotaReservationGuard::noop()),
    )
    .await?;

    // 7. Return response
    let trans_id = generate_trans_id();
    Response::builder()
        .status(StatusCode::CREATED)
        .header("etag", manifest.calculate_etag())
        .header("x-trans-id", &trans_id)
        .header("x-openstack-request-id", trans_id)
        .body(Body::empty())
        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
}

/// Read a stored SLO manifest without buffering more than [`MAX_SLO_MANIFEST_SIZE`].
///
/// The manifest lives at a caller-predictable `<object>.slo-manifest` key, so its content
/// is attacker-controlled: the read must be bounded rather than sized by the stored object.
async fn read_manifest_bytes<R>(reader: R) -> Result<Vec<u8>, SwiftError>
where
    R: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::AsyncReadExt;

    let mut manifest_bytes = Vec::new();
    reader
        .take(MAX_SLO_MANIFEST_SIZE as u64 + 1)
        .read_to_end(&mut manifest_bytes)
        .await
        .map_err(|e| SwiftError::InternalServerError(format!("Failed to read manifest: {}", e)))?;

    if manifest_bytes.len() > MAX_SLO_MANIFEST_SIZE {
        return Err(SwiftError::BadRequest("Manifest exceeds 2MB".to_string()));
    }

    Ok(manifest_bytes)
}

async fn load_slo_manifest(account: &str, container: &str, object: &str, creds: &Credentials) -> Result<SLOManifest, SwiftError> {
    let manifest_key = format!("{}.slo-manifest", object);
    let manifest_reader = object::get_object(account, container, &manifest_key, creds, None).await?;
    let manifest_bytes = read_manifest_bytes(manifest_reader.stream).await?;
    SLOManifest::from_json(&manifest_bytes)
}

fn validate_slo_container_scope(manifest: &SLOManifest, allowed_container: &str) -> Result<(), SwiftError> {
    for segment in &manifest.segments {
        let (segment_container, _) = parse_segment_path(&segment.path)?;
        if segment_container != allowed_container {
            return Err(SwiftError::Forbidden(
                "SLO segment is outside the container scoped by this TempURL".to_string(),
            ));
        }
    }
    Ok(())
}

/// Validate that a TempURL-scoped SLO only references segments in its signed container.
pub(crate) async fn validate_slo_scope_for_container(
    account: &str,
    container: &str,
    object: &str,
    credentials: &Option<Credentials>,
    allowed_container: &str,
) -> Result<(), SwiftError> {
    let creds = credentials
        .as_ref()
        .ok_or_else(|| SwiftError::Unauthorized("Credentials required for SLO operations".to_string()))?;
    let manifest = load_slo_manifest(account, container, object, creds).await?;
    validate_slo_container_scope(&manifest, allowed_container)
}

/// Handle GET /v1/{account}/{container}/{object} for SLO
pub async fn handle_slo_get(
    account: &str,
    container: &str,
    object: &str,
    headers: &HeaderMap,
    credentials: &Option<Credentials>,
) -> Result<Response<Body>, SwiftError> {
    handle_slo_get_internal(account, container, object, headers, credentials, None).await
}

/// Handle TempURL-authenticated SLO GET, restricting segment reads to the
/// container covered by the signed TempURL.
pub(crate) async fn handle_slo_get_scoped(
    account: &str,
    container: &str,
    object: &str,
    headers: &HeaderMap,
    credentials: &Option<Credentials>,
    allowed_container: &str,
) -> Result<Response<Body>, SwiftError> {
    handle_slo_get_internal(account, container, object, headers, credentials, Some(allowed_container)).await
}

async fn handle_slo_get_internal(
    account: &str,
    container: &str,
    object: &str,
    headers: &HeaderMap,
    credentials: &Option<Credentials>,
    allowed_container: Option<&str>,
) -> Result<Response<Body>, SwiftError> {
    // Require credentials
    let creds = credentials
        .as_ref()
        .ok_or_else(|| SwiftError::Unauthorized("Credentials required for SLO operations".to_string()))?;

    // 1. Load manifest
    let manifest = load_slo_manifest(account, container, object, creds).await?;
    if let Some(allowed_container) = allowed_container {
        validate_slo_container_scope(&manifest, allowed_container)?;
    }
    let total_size = manifest.checked_total_size()?;

    // Every segment container in the manifest is authorized separately from the
    // manifest container; segments may live in other containers of the account.
    authorize_slo_segment_containers(account, &manifest, creds, headers, false).await?;

    // 2. Parse Range header if present
    let range = if let Some(value) = headers.get("range") {
        match value.to_str().ok().map(|r| object::parse_range_request(r, total_size)) {
            Some(object::RangeRequest::Satisfied { start, end, .. }) => Some((start, end)),
            Some(object::RangeRequest::Unsatisfiable) => {
                return super::handler::range_not_satisfiable_response(total_size);
            }
            Some(object::RangeRequest::Ignored) | None => None,
        }
    } else {
        None
    };

    // 3. Create streaming body for segments
    let segment_stream = create_slo_stream(account, &manifest, credentials, range).await?;

    // 4. Build response
    let trans_id = generate_trans_id();
    let mut response = Response::builder()
        .header("x-static-large-object", "true")
        .header("etag", manifest.calculate_etag())
        .header("x-trans-id", &trans_id)
        .header("x-openstack-request-id", &trans_id);

    if let Some((start, end)) = range {
        let length = end
            .checked_sub(start)
            .and_then(|d| d.checked_add(1))
            .ok_or_else(|| SwiftError::BadRequest("Invalid SLO byte range length".to_string()))?;
        response = response
            .status(StatusCode::PARTIAL_CONTENT)
            .header("content-range", format!("bytes {}-{}/{}", start, end, total_size))
            .header("content-length", length.to_string());
    } else {
        response = response
            .status(StatusCode::OK)
            .header("content-length", total_size.to_string());
    }

    // The segment fetches hold storage futures that are Send but not Sync.
    let body = Body::from_stream(sync_wrapper::SyncStream::new(segment_stream));

    response
        .body(body)
        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
}

/// Create streaming body that chains segment readers without buffering
async fn create_slo_stream(
    account: &str,
    manifest: &SLOManifest,
    credentials: &Option<Credentials>,
    range: Option<(u64, u64)>,
) -> Result<std::pin::Pin<Box<dyn futures::Stream<Item = Result<bytes::Bytes, std::io::Error>> + Send>>, SwiftError> {
    use futures::stream::{self, StreamExt, TryStreamExt};

    // Require credentials
    let creds = credentials
        .as_ref()
        .ok_or_else(|| SwiftError::Unauthorized("Credentials required".to_string()))?
        .clone();

    // Determine which segments to fetch based on range
    let segments_to_fetch = if let Some((start, end)) = range {
        calculate_segments_for_range(manifest, start, end)?
    } else {
        // All segments, full range
        manifest
            .segments
            .iter()
            .enumerate()
            // Skip empty segments so `s.size_bytes - 1` cannot underflow; they carry no bytes.
            .filter(|(_, s)| s.size_bytes > 0)
            .map(|(i, s)| (i, 0, s.size_bytes - 1, s.clone()))
            .collect()
    };

    let account = account.to_string();
    let kms_facts = super::sse::current_request_facts();

    // Create stream that fetches and streams segments on-demand while retaining
    // the originating request's KMS policy facts after the outer handler returns.
    let stream = stream::iter(segments_to_fetch)
        .then(move |(_seg_idx, byte_start, byte_end, segment)| {
            let account = account.clone();
            let creds = creds.clone();
            let kms_facts = std::sync::Arc::clone(&kms_facts);

            async move {
                let (container, object_name) = parse_segment_path(&segment.path)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string()))?;

                // Fetch segment with range
                let range_spec = if byte_start > 0 || byte_end < segment.size_bytes - 1 {
                    Some(HTTPRangeSpec {
                        is_suffix_length: false,
                        start: byte_start as i64,
                        end: byte_end as i64,
                    })
                } else {
                    None
                };

                let reader = super::sse::scope_request_facts(
                    kms_facts,
                    object::get_object(&account, &container, &object_name, &creds, range_spec),
                )
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))?;

                // Convert AsyncRead to Stream using ReaderStream
                Ok::<_, std::io::Error>(tokio_util::io::ReaderStream::new(reader.stream))
            }
        })
        .try_flatten();

    Ok(Box::pin(stream))
}

/// Handle GET /v1/{account}/{container}/{object}?multipart-manifest=get (return manifest JSON)
pub async fn handle_slo_get_manifest(
    account: &str,
    container: &str,
    object: &str,
    credentials: &Option<Credentials>,
) -> Result<Response<Body>, SwiftError> {
    // Require credentials
    let creds = credentials
        .as_ref()
        .ok_or_else(|| SwiftError::Unauthorized("Credentials required for SLO operations".to_string()))?;

    // Load and return the manifest JSON directly
    let manifest_key = format!("{}.slo-manifest", object);
    let manifest_reader = object::get_object(account, container, &manifest_key, creds, None).await?;

    let manifest_bytes = read_manifest_bytes(manifest_reader.stream).await?;

    let trans_id = generate_trans_id();
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json; charset=utf-8")
        .header("content-length", manifest_bytes.len().to_string())
        .header("x-trans-id", &trans_id)
        .header("x-openstack-request-id", trans_id)
        .body(Body::from(manifest_bytes))
        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
}

/// Treat an already-absent SLO segment as deleted while preserving every other
/// storage or authorization failure.
fn ignore_missing_slo_segment(result: SwiftResult<()>) -> SwiftResult<()> {
    match result {
        Err(SwiftError::NotFound(_)) => Ok(()),
        other => other,
    }
}

/// Handle DELETE ?multipart-manifest=delete (remove manifest + all segments)
pub async fn handle_slo_delete(
    account: &str,
    container: &str,
    object: &str,
    headers: &HeaderMap,
    credentials: &Option<Credentials>,
) -> Result<Response<Body>, SwiftError> {
    // Require credentials for delete operations
    let creds = credentials
        .as_ref()
        .ok_or_else(|| SwiftError::Unauthorized("Credentials required for SLO delete".to_string()))?;

    // The request handler checked write access. Reading the marker and manifest
    // also requires read access to their container.
    super::handler::check_container_acl(account, container, creds, false, headers).await?;
    if !is_slo_object(account, container, object, credentials).await? {
        return Err(SwiftError::BadRequest("Object is not a static large object".to_string()));
    }

    // 1. Load manifest
    let manifest_key = format!("{}.slo-manifest", object);
    let manifest_reader = object::get_object(account, container, &manifest_key, creds, None).await?;

    let manifest_bytes = read_manifest_bytes(manifest_reader.stream).await?;

    let manifest = SLOManifest::from_json(&manifest_bytes)?;

    // Deleting segments in another container requires that container's write ACL.
    authorize_slo_segment_containers(account, &manifest, creds, headers, true).await?;

    // 2. Delete all segments. A missing segment is already idempotent, but any
    // other failure aborts before the manifest or marker is removed so the
    // segments remain reachable for cleanup.
    for segment in &manifest.segments {
        let (seg_container, seg_object) = parse_segment_path(&segment.path)?;
        ignore_missing_slo_segment(object::delete_object(account, &seg_container, &seg_object, creds).await)?;
    }

    // 3. Delete manifest object
    object::delete_object(account, container, &manifest_key, creds).await?;

    // 4. Delete marker object
    object::delete_object(account, container, object, creds).await?;

    let trans_id = generate_trans_id();
    Response::builder()
        .status(StatusCode::NO_CONTENT)
        .header("x-trans-id", &trans_id)
        .header("x-openstack-request-id", trans_id)
        .body(Body::empty())
        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_segment_path() {
        let (container, object) = parse_segment_path("/mycontainer/myobject").unwrap();
        assert_eq!(container, "mycontainer");
        assert_eq!(object, "myobject");

        let (container, object) = parse_segment_path("mycontainer/path/to/object").unwrap();
        assert_eq!(container, "mycontainer");
        assert_eq!(object, "path/to/object");

        assert!(parse_segment_path("invalid").is_err());
    }

    #[test]
    fn slo_segment_delete_ignores_only_not_found() {
        assert!(ignore_missing_slo_segment(Ok(())).is_ok());
        assert!(ignore_missing_slo_segment(Err(SwiftError::NotFound("missing segment".to_string()))).is_ok());

        let internal = ignore_missing_slo_segment(Err(SwiftError::InternalServerError("storage failed".to_string())))
            .expect_err("storage failures must abort SLO delete");
        assert!(matches!(internal, SwiftError::InternalServerError(_)));

        let forbidden = ignore_missing_slo_segment(Err(SwiftError::Forbidden("denied".to_string())))
            .expect_err("authorization failures must abort SLO delete");
        assert!(matches!(forbidden, SwiftError::Forbidden(_)));
    }

    #[test]
    fn test_slo_manifest_total_size() {
        let manifest = SLOManifest {
            segments: vec![
                SLOSegment {
                    path: "/container/seg1".to_string(),
                    size_bytes: 1000,
                    etag: "abc123".to_string(),
                    range: None,
                },
                SLOSegment {
                    path: "/container/seg2".to_string(),
                    size_bytes: 2000,
                    etag: "def456".to_string(),
                    range: None,
                },
            ],
            created_at: None,
        };

        assert_eq!(manifest.total_size(), 3000);
    }

    #[test]
    fn test_calculate_etag() {
        let manifest = SLOManifest {
            segments: vec![SLOSegment {
                path: "/container/seg1".to_string(),
                size_bytes: 1000,
                etag: "abc123".to_string(),
                range: None,
            }],
            created_at: None,
        };

        let etag = manifest.calculate_etag();
        assert!(etag.starts_with('"'));
        assert!(etag.ends_with("-1\""));
    }

    #[test]
    fn test_parse_range_header() {
        assert_eq!(parse_range_header("bytes=0-999", 10000).unwrap(), (0, 999));
        assert_eq!(parse_range_header("bytes=1000-1999", 10000).unwrap(), (1000, 1999));
        assert_eq!(parse_range_header("bytes=0-", 10000).unwrap(), (0, 9999));
        assert_eq!(parse_range_header("bytes=-500", 10000).unwrap(), (9500, 9999));
    }

    #[test]
    fn test_calculate_segments_for_range() {
        let manifest = SLOManifest {
            segments: vec![
                SLOSegment {
                    path: "/c/s1".to_string(),
                    size_bytes: 1000,
                    etag: "e1".to_string(),
                    range: None,
                },
                SLOSegment {
                    path: "/c/s2".to_string(),
                    size_bytes: 1000,
                    etag: "e2".to_string(),
                    range: None,
                },
                SLOSegment {
                    path: "/c/s3".to_string(),
                    size_bytes: 1000,
                    etag: "e3".to_string(),
                    range: None,
                },
            ],
            created_at: None,
        };

        // Request bytes 500-1500 (spans seg1 and seg2)
        let segments = calculate_segments_for_range(&manifest, 500, 1500).unwrap();
        assert_eq!(segments.len(), 2);
        assert_eq!(segments[0].1, 500); // Start at byte 500 of seg1
        assert_eq!(segments[0].2, 999); // End at byte 999 of seg1
        assert_eq!(segments[1].1, 0); // Start at byte 0 of seg2
        assert_eq!(segments[1].2, 500); // End at byte 500 of seg2
    }

    #[test]
    fn test_calculate_segments_for_range_single_segment() {
        let manifest = SLOManifest {
            segments: vec![
                SLOSegment {
                    path: "/c/s1".to_string(),
                    size_bytes: 1000,
                    etag: "e1".to_string(),
                    range: None,
                },
                SLOSegment {
                    path: "/c/s2".to_string(),
                    size_bytes: 1000,
                    etag: "e2".to_string(),
                    range: None,
                },
            ],
            created_at: None,
        };

        // Request bytes within first segment only
        let segments = calculate_segments_for_range(&manifest, 100, 500).unwrap();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].0, 0); // Segment index
        assert_eq!(segments[0].1, 100); // Start byte
        assert_eq!(segments[0].2, 500); // End byte
    }

    #[test]
    fn test_calculate_segments_for_range_full_segment() {
        let manifest = SLOManifest {
            segments: vec![SLOSegment {
                path: "/c/s1".to_string(),
                size_bytes: 1000,
                etag: "e1".to_string(),
                range: None,
            }],
            created_at: None,
        };

        // Request entire segment
        let segments = calculate_segments_for_range(&manifest, 0, 999).unwrap();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].1, 0);
        assert_eq!(segments[0].2, 999);
    }

    #[test]
    fn test_calculate_segments_for_range_last_segment() {
        let manifest = SLOManifest {
            segments: vec![
                SLOSegment {
                    path: "/c/s1".to_string(),
                    size_bytes: 1000,
                    etag: "e1".to_string(),
                    range: None,
                },
                SLOSegment {
                    path: "/c/s2".to_string(),
                    size_bytes: 1000,
                    etag: "e2".to_string(),
                    range: None,
                },
                SLOSegment {
                    path: "/c/s3".to_string(),
                    size_bytes: 500,
                    etag: "e3".to_string(),
                    range: None,
                },
            ],
            created_at: None,
        };

        // Request bytes from last segment only
        let segments = calculate_segments_for_range(&manifest, 2100, 2400).unwrap();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].0, 2); // Third segment
        assert_eq!(segments[0].1, 100); // Start at byte 100 of seg3
        assert_eq!(segments[0].2, 400); // End at byte 400 of seg3
    }

    #[test]
    fn test_calculate_segments_for_range_zero_byte_segment() {
        let manifest = SLOManifest {
            segments: vec![
                SLOSegment {
                    path: "/c/s1".to_string(),
                    size_bytes: 1000,
                    etag: "e1".to_string(),
                    range: None,
                },
                SLOSegment {
                    path: "/c/s2".to_string(),
                    size_bytes: 0, // empty segment
                    etag: "e2".to_string(),
                    range: None,
                },
                SLOSegment {
                    path: "/c/s3".to_string(),
                    size_bytes: 500,
                    etag: "e3".to_string(),
                    range: None,
                },
            ],
            created_at: None,
        };

        // Must not panic / underflow on the zero-byte segment.
        let segments = calculate_segments_for_range(&manifest, 500, 1200).unwrap();

        // The empty segment carries no bytes and is skipped.
        assert_eq!(segments.len(), 2);
        assert_eq!(segments[0].0, 0);
        assert_eq!(segments[0].1, 500);
        assert_eq!(segments[0].2, 999);
        assert_eq!(segments[1].0, 2);
        assert_eq!(segments[1].1, 0);
        assert_eq!(segments[1].2, 200);
    }

    #[test]
    fn test_parse_range_header_empty_aggregate() {
        // An all-empty manifest has total_size == 0; a range request against it must
        // return a clean error rather than underflowing `total_size - 1`.
        assert!(parse_range_header("bytes=0-99", 0).is_err());
        assert!(parse_range_header("bytes=-1", 0).is_err());
        assert!(parse_range_header("bytes=0-", 0).is_err());
    }

    #[test]
    fn test_calculate_segments_for_range_all_segments() {
        let manifest = SLOManifest {
            segments: vec![
                SLOSegment {
                    path: "/c/s1".to_string(),
                    size_bytes: 1000,
                    etag: "e1".to_string(),
                    range: None,
                },
                SLOSegment {
                    path: "/c/s2".to_string(),
                    size_bytes: 1000,
                    etag: "e2".to_string(),
                    range: None,
                },
            ],
            created_at: None,
        };

        // Request entire object
        let segments = calculate_segments_for_range(&manifest, 0, 1999).unwrap();
        assert_eq!(segments.len(), 2);
        assert_eq!(segments[0].1, 0);
        assert_eq!(segments[0].2, 999);
        assert_eq!(segments[1].1, 0);
        assert_eq!(segments[1].2, 999);
    }

    #[test]
    fn test_parse_range_header_invalid() {
        // Missing bytes= prefix
        assert!(parse_range_header("0-999", 10000).is_err());

        // Invalid format
        assert!(parse_range_header("bytes=abc-def", 10000).is_err());

        // Start > end (should fail after parsing)
        let result = parse_range_header("bytes=1000-500", 10000);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_range_header_edge_cases() {
        // Range extends beyond file size (should clamp to file size)
        assert_eq!(parse_range_header("bytes=0-99999", 10000).unwrap(), (0, 9999));

        // Suffix larger than file (should return entire file)
        assert_eq!(parse_range_header("bytes=-99999", 10000).unwrap(), (0, 9999));

        // Zero byte range
        assert_eq!(parse_range_header("bytes=0-0", 10000).unwrap(), (0, 0));
    }

    #[test]
    fn test_slo_manifest_from_json() {
        // Swift API format: array wrapped with segments key or direct array
        // Testing with serde default (empty segments array if missing)
        let json = r#"{
            "segments": [
                {
                    "path": "/container/segment1",
                    "size_bytes": 1048576,
                    "etag": "abc123"
                },
                {
                    "path": "/container/segment2",
                    "size_bytes": 524288,
                    "etag": "def456"
                }
            ]
        }"#;

        let manifest = SLOManifest::from_json(json.as_bytes()).unwrap();
        assert_eq!(manifest.segments.len(), 2);
        assert_eq!(manifest.segments[0].path, "/container/segment1");
        assert_eq!(manifest.segments[0].size_bytes, 1048576);
        assert_eq!(manifest.segments[1].etag, "def456");
    }

    #[test]
    fn test_slo_manifest_from_json_with_range() {
        let json = r#"{
            "segments": [
                {
                    "path": "/container/segment1",
                    "size_bytes": 1000,
                    "etag": "abc123",
                    "range": "0-499"
                }
            ]
        }"#;

        let manifest = SLOManifest::from_json(json.as_bytes()).unwrap();
        assert_eq!(manifest.segments.len(), 1);
        assert_eq!(manifest.segments[0].range, Some("0-499".to_string()));
    }

    /// GHSA-5vv7-r7jv-3rx3: GET and DELETE must also bound stored manifests.
    #[test]
    fn ghsa_5vv7_stored_manifest_segment_limit() {
        let segment = SLOSegment {
            path: "/example/part".to_string(),
            size_bytes: 1,
            etag: "a".to_string(),
            range: None,
        };
        let mut manifest = SLOManifest {
            segments: vec![segment.clone(); MAX_SLO_SEGMENTS],
            created_at: None,
        };
        let bytes = serde_json::to_vec(&manifest).expect("serialize manifest at limit");
        assert_eq!(SLOManifest::from_json(&bytes).expect("at limit").segments.len(), MAX_SLO_SEGMENTS);
        manifest.segments.push(segment);
        let bytes = serde_json::to_vec(&manifest).expect("serialize oversized manifest");
        assert!(bytes.len() <= MAX_SLO_MANIFEST_SIZE);
        assert!(matches!(SLOManifest::from_json(&bytes), Err(SwiftError::BadRequest(_))));
    }

    #[test]
    fn test_slo_manifest_from_json_invalid() {
        // Invalid: not an object or missing segments
        let json = r#"null"#;
        assert!(SLOManifest::from_json(json.as_bytes()).is_err());

        // Invalid: segments is not an array
        let json = r#"{"segments": "not-an-array"}"#;
        assert!(SLOManifest::from_json(json.as_bytes()).is_err());

        // Invalid: missing required fields in segment
        let json = r#"{"segments": [{"path": "missing_required_fields"}]}"#;
        assert!(SLOManifest::from_json(json.as_bytes()).is_err());
    }

    #[test]
    fn test_calculate_etag_multiple_segments() {
        let manifest = SLOManifest {
            segments: vec![
                SLOSegment {
                    path: "/c/s1".to_string(),
                    size_bytes: 1000,
                    etag: "\"abc123\"".to_string(),
                    range: None,
                },
                SLOSegment {
                    path: "/c/s2".to_string(),
                    size_bytes: 2000,
                    etag: "\"def456\"".to_string(),
                    range: None,
                },
                SLOSegment {
                    path: "/c/s3".to_string(),
                    size_bytes: 1500,
                    etag: "\"ghi789\"".to_string(),
                    range: None,
                },
            ],
            created_at: None,
        };

        let etag = manifest.calculate_etag();
        assert!(etag.starts_with('"'));
        assert!(etag.ends_with("-3\""));
        assert!(etag.contains('-'));

        // Verify format is MD5-count
        let parts: Vec<&str> = etag.trim_matches('"').split('-').collect();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[1], "3");
    }

    #[test]
    fn test_calculate_etag_strips_quotes() {
        let manifest1 = SLOManifest {
            segments: vec![SLOSegment {
                path: "/c/s1".to_string(),
                size_bytes: 1000,
                etag: "\"abc123\"".to_string(),
                range: None,
            }],
            created_at: None,
        };

        let manifest2 = SLOManifest {
            segments: vec![SLOSegment {
                path: "/c/s1".to_string(),
                size_bytes: 1000,
                etag: "abc123".to_string(),
                range: None,
            }],
            created_at: None,
        };

        // Both should produce the same ETag (quotes are stripped)
        assert_eq!(manifest1.calculate_etag(), manifest2.calculate_etag());
    }

    #[test]
    fn test_parse_segment_path_edge_cases() {
        // Leading slash
        let (container, object) = parse_segment_path("/container/object").unwrap();
        assert_eq!(container, "container");
        assert_eq!(object, "object");

        // No leading slash
        let (container, object) = parse_segment_path("container/object").unwrap();
        assert_eq!(container, "container");
        assert_eq!(object, "object");

        // Multiple slashes in object path
        let (container, object) = parse_segment_path("/container/path/to/object").unwrap();
        assert_eq!(container, "container");
        assert_eq!(object, "path/to/object");

        // Missing slash (invalid)
        assert!(parse_segment_path("no-slash").is_err());

        // Empty path
        assert!(parse_segment_path("").is_err());
    }

    #[tokio::test]
    async fn test_read_manifest_bytes_accepts_manifest_at_size_limit() {
        let source = std::io::Cursor::new(vec![b'x'; MAX_SLO_MANIFEST_SIZE]);
        let bytes = read_manifest_bytes(source).await.expect("manifest at the limit is accepted");
        assert_eq!(bytes.len(), MAX_SLO_MANIFEST_SIZE);
    }

    #[tokio::test]
    async fn test_read_manifest_bytes_rejects_oversized_manifest() {
        let source = std::io::Cursor::new(vec![b'x'; MAX_SLO_MANIFEST_SIZE + 1]);
        let result = read_manifest_bytes(source).await.map(|bytes| bytes.len());
        assert!(
            matches!(result, Err(SwiftError::BadRequest(_))),
            "manifest above the limit must be rejected, got {:?}",
            result
        );
    }

    /// A stored manifest is attacker-controlled, so the read must stop at the limit
    /// instead of buffering the whole object.
    #[tokio::test]
    async fn test_read_manifest_bytes_stops_reading_oversized_manifest() {
        use tokio::io::AsyncReadExt;

        let total = 32 * 1024 * 1024u64;
        let mut source = tokio::io::repeat(b'x').take(total);

        let result = read_manifest_bytes(&mut source).await.map(|bytes| bytes.len());
        assert!(
            matches!(result, Err(SwiftError::BadRequest(_))),
            "oversized manifest must be rejected, got {:?}",
            result
        );

        let consumed = total - source.limit();
        assert!(
            consumed <= MAX_SLO_MANIFEST_SIZE as u64 + 1,
            "read {} bytes, expected at most {}",
            consumed,
            MAX_SLO_MANIFEST_SIZE + 1
        );
    }

    #[tokio::test]
    async fn test_handle_slo_put_rejects_declared_oversized_manifest() {
        use http_body_util::{BodyExt, Full};

        let mut claims = HashMap::new();
        claims.insert("keystone_project_id".to_string(), serde_json::json!("proj1"));
        let creds = Some(Credentials {
            access_key: "keystone:test".to_string(),
            claims: Some(claims),
            ..Default::default()
        });

        let mut headers = HeaderMap::new();
        headers.insert("content-length", (MAX_SLO_MANIFEST_SIZE + 1).to_string().parse().expect("valid header"));
        let body = http_body_util::combinators::UnsyncBoxBody::new(
            Full::new(bytes::Bytes::new()).map_err(|never: std::convert::Infallible| match never {}),
        );

        let err = handle_slo_put("AUTH_proj1", "container", "slo-obj", body, &headers, &creds)
            .await
            .expect_err("oversized declared Content-Length must fail closed");
        assert!(matches!(err, SwiftError::RequestEntityTooLarge(_)));
    }

    #[tokio::test]
    async fn test_handle_slo_put_aborts_streaming_oversized_chunked_manifest() {
        use futures::{StreamExt, stream};
        use http_body_util::BodyExt;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let mut claims = HashMap::new();
        claims.insert("keystone_project_id".to_string(), serde_json::json!("proj1"));
        let creds = Some(Credentials {
            access_key: "keystone:test".to_string(),
            claims: Some(claims),
            ..Default::default()
        });

        let yielded = Arc::new(AtomicUsize::new(0));
        let yielded_clone = Arc::clone(&yielded);
        // 100 chunks x 64 KiB = 6.4 MiB > 2 MiB MAX_SLO_MANIFEST_SIZE, with NO Content-Length.
        let chunk_stream = stream::iter(0..100usize).map(move |_| {
            yielded_clone.fetch_add(1, Ordering::SeqCst);
            Ok::<_, std::io::Error>(bytes::Bytes::from(vec![b' '; 64 * 1024]))
        });
        let body: SwiftRequestBody = http_body_util::combinators::UnsyncBoxBody::new(
            Body::from_stream(chunk_stream).map_err(rustfs_s3_types::StdError::from),
        );

        let err = handle_slo_put("AUTH_proj1", "container", "slo-obj", body, &HeaderMap::new(), &creds)
            .await
            .expect_err("oversized chunked SLO manifest must fail closed mid-stream");
        assert!(
            matches!(err, SwiftError::RequestEntityTooLarge(_)),
            "expected RequestEntityTooLarge, got {err:?}"
        );
        assert!(
            yielded.load(Ordering::SeqCst) <= 35,
            "SLO PUT must stop reading at 2 MiB rather than draining all 100 chunks, yielded {}",
            yielded.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn test_handle_slo_put_rejects_too_many_segments() {
        use http_body_util::{BodyExt, Full};

        let mut claims = HashMap::new();
        claims.insert("keystone_project_id".to_string(), serde_json::json!("proj1"));
        let creds = Some(Credentials {
            access_key: "keystone:test".to_string(),
            claims: Some(claims),
            ..Default::default()
        });

        let segments: Vec<SLOSegment> = (0..=MAX_SLO_SEGMENTS)
            .map(|i| SLOSegment {
                path: format!("/c/s{i}"),
                size_bytes: 1,
                etag: "a".to_string(),
                range: None,
            })
            .collect();
        let manifest_json = serde_json::to_vec(&SLOManifest {
            segments,
            created_at: None,
        })
        .expect("serialize manifest");
        assert!(manifest_json.len() <= MAX_SLO_MANIFEST_SIZE);

        let body: SwiftRequestBody = http_body_util::combinators::UnsyncBoxBody::new(
            Full::new(bytes::Bytes::from(manifest_json)).map_err(|never: std::convert::Infallible| match never {}),
        );

        let err = handle_slo_put("AUTH_proj1", "container", "slo-obj", body, &HeaderMap::new(), &creds)
            .await
            .expect_err("manifest exceeding MAX_SLO_SEGMENTS must fail");
        assert!(matches!(err, SwiftError::BadRequest(_)));
    }

    #[test]
    fn test_slo_total_size_saturates_on_overflow() {
        let manifest = SLOManifest {
            segments: vec![
                SLOSegment {
                    path: "/c/s1".to_string(),
                    size_bytes: u64::MAX,
                    etag: "a".to_string(),
                    range: None,
                },
                SLOSegment {
                    path: "/c/s2".to_string(),
                    size_bytes: 1,
                    etag: "b".to_string(),
                    range: None,
                },
            ],
            created_at: None,
        };
        assert_eq!(manifest.total_size(), u64::MAX);
        assert!(manifest.checked_total_size().is_err());
        assert!(calculate_segments_for_range(&manifest, 0, 10).is_err());
        let json = serde_json::to_vec(&manifest).expect("serialize overflowing manifest");
        assert!(matches!(SLOManifest::from_json(&json), Err(SwiftError::BadRequest(_))));
    }
}
