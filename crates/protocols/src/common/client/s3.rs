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

use async_trait::async_trait;
use rustfs_credentials::Credentials;
use rustfs_gateway_types::UploadIdClaim;
use rustfs_gateway_types::dto::*;

use crate::common::gateway::{AuthorizationError, S3Action};
use crate::common::session::SessionContext;

/// Keeps the protocol upload ID used for request encoding together with the claim sent to storage.
#[derive(Clone)]
pub struct MultipartRequest<T> {
    input: T,
    upload_id: String,
}

impl<T> MultipartRequest<T> {
    fn new(mut input: T, id: impl Into<String>, claim: fn(&mut T) -> &mut UploadIdClaim) -> Self {
        let upload_id = id.into();
        *claim(&mut input) = UploadIdClaim::from_wire(upload_id.clone());
        Self { input, upload_id }
    }

    pub fn input(&self) -> &T {
        &self.input
    }

    pub fn into_parts(self) -> (T, String) {
        (self.input, self.upload_id)
    }
}

impl MultipartRequest<UploadPartInput> {
    pub fn upload_part(input: UploadPartInput, id: impl Into<String>) -> Self {
        Self::new(input, id, |input| &mut input.upload_id)
    }
}

impl MultipartRequest<CompleteMultipartUploadInput> {
    pub fn complete(input: CompleteMultipartUploadInput, id: impl Into<String>) -> Self {
        Self::new(input, id, |input| &mut input.upload_id)
    }
}

impl MultipartRequest<AbortMultipartUploadInput> {
    pub fn abort(input: AbortMultipartUploadInput, id: impl Into<String>) -> Self {
        Self::new(input, id, |input| &mut input.upload_id)
    }
}

impl MultipartRequest<UploadPartCopyInput> {
    pub fn upload_part_copy(input: UploadPartCopyInput, id: impl Into<String>) -> Self {
        Self::new(input, id, |input| &mut input.upload_id)
    }
}

/// Per-bucket capacity inputs for WebDAV quota reporting.
#[cfg(feature = "webdav")]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BucketCapacity {
    /// Configured hard quota in bytes; `None` when the bucket has no quota.
    pub quota_limit: Option<u64>,
    /// Cached logical usage in bytes; `None` when no scanner snapshot covers
    /// the bucket yet (fresh deploy, new bucket, or a degraded load window).
    pub usage: Option<u64>,
}

/// Session-scoped capacity inputs for WebDAV quota reporting.
///
/// dav-server queries quota once per PROPFIND with no path argument, so the
/// driver can only report a single filesystem-wide (used, total) pair; this
/// view carries the inputs needed to compute it under the session's
/// authorization scope.
#[cfg(feature = "webdav")]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionCapacityView {
    /// Buckets visible to the session with their quota limits and cached usage.
    pub buckets: Vec<BucketCapacity>,
    /// Cluster usable capacity as `(used_bytes, total_bytes)`, the same
    /// erasure-aware numbers the console dashboard shows. `None` when the
    /// object store is not initialized.
    pub cluster_usable: Option<(u64, u64)>,
}

#[async_trait]
pub trait StorageBackend: Send + Sync {
    /// Error type for this storage backend
    type Error: std::error::Error + Send + Sync + 'static;
    /// Authorize a protocol operation against the backend's policy domain.
    /// Backends with resource policies must override this identity-policy fallback.
    /// Use `authorize_list_objects` for ListObjectsV2 requests.
    async fn authorize_operation(
        &self,
        session: &SessionContext,
        action: &S3Action,
        bucket: &str,
        object: Option<&str>,
    ) -> Result<(), AuthorizationError> {
        crate::common::gateway::authorize_operation(session, action, bucket, object).await
    }

    /// Authorize listing with the exact parameters passed to `list_objects_v2`.
    /// Backends with resource or request-condition policies must override this fallback.
    async fn authorize_list_objects(
        &self,
        session: &SessionContext,
        input: &ListObjectsV2Input,
    ) -> Result<(), AuthorizationError> {
        self.authorize_operation(session, &S3Action::ListBucket, input.bucket.as_str(), input.prefix.as_deref())
            .await
    }

    /// Get object content and metadata
    async fn get_object(
        &self,
        bucket: &str,
        key: &str,
        credentials: &Credentials,
        start_pos: Option<u64>,
    ) -> Result<GetObjectOutput, Self::Error>;
    async fn get_object_range(
        &self,
        bucket: &str,
        key: &str,
        credentials: &Credentials,
        start_pos: u64,
        length: u64,
    ) -> Result<GetObjectOutput, Self::Error>;
    /// Put object content with metadata
    async fn put_object(&self, input: PutObjectInput, credentials: &Credentials) -> Result<PutObjectOutput, Self::Error>;
    /// Delete an object
    async fn delete_object(&self, bucket: &str, key: &str, credentials: &Credentials) -> Result<DeleteObjectOutput, Self::Error>;
    /// Get object metadata without content
    async fn head_object(&self, bucket: &str, key: &str, credentials: &Credentials) -> Result<HeadObjectOutput, Self::Error>;
    /// Check if bucket exists and get metadata
    async fn head_bucket(&self, bucket: &str, credentials: &Credentials) -> Result<HeadBucketOutput, Self::Error>;
    /// List objects in a bucket with pagination.
    ///
    /// Evaluated against `session` rather than bare credentials so backends
    /// that filter listings per principal (such as table-bucket list isolation)
    /// apply the filter with the same request context authorized by
    /// `authorize_list_objects`.
    async fn list_objects_v2(
        &self,
        session: &SessionContext,
        input: ListObjectsV2Input,
    ) -> Result<ListObjectsV2Output, Self::Error>;
    /// List all buckets (requires authentication).
    async fn list_buckets(&self, credentials: &Credentials) -> Result<ListBucketsOutput, Self::Error>;
    /// List buckets visible to the authenticated session.
    ///
    /// Backends that implement this must apply per-bucket authorization. The default denies the
    /// request so existing backends cannot expose unfiltered bucket names.
    #[cfg(any(feature = "webdav", feature = "sftp"))]
    async fn list_buckets_for_session(
        &self,
        _session_context: &SessionContext,
        _request_headers: &http::HeaderMap,
        _secure_transport: bool,
    ) -> rustfs_s3_types::S3Result<ListBucketsOutput> {
        Err(rustfs_s3_types::S3Error::with_message(
            rustfs_s3_types::S3ErrorCode::AccessDenied,
            "Session-aware bucket listing is not supported",
        ))
    }
    /// Gather the capacity view backing WebDAV quota properties.
    ///
    /// `Ok(None)` means the backend cannot report capacity, in which case the
    /// driver omits quota properties from PROPFIND responses. The default
    /// keeps backends that predate quota reporting capacity-transparent.
    #[cfg(feature = "webdav")]
    async fn session_capacity_view(
        &self,
        _session_context: &SessionContext,
        _request_headers: &http::HeaderMap,
        _secure_transport: bool,
    ) -> rustfs_s3_types::S3Result<Option<SessionCapacityView>> {
        Ok(None)
    }
    /// Create a new bucket.
    async fn create_bucket(&self, bucket: &str, credentials: &Credentials) -> Result<CreateBucketOutput, Self::Error>;
    /// Create a bucket only when it does not already exist, rejecting a competing or existing bucket.
    async fn create_bucket_if_absent(&self, bucket: &str, credentials: &Credentials) -> Result<CreateBucketOutput, Self::Error> {
        self.create_bucket(bucket, credentials).await
    }
    /// Delete a bucket (must be empty)
    async fn delete_bucket(&self, bucket: &str, credentials: &Credentials) -> Result<DeleteBucketOutput, Self::Error>;
    /// Server-side copy of an object from one bucket+key to another.
    /// The input carries the full S3 surface (content type, metadata map,
    /// metadata directive, storage class, SSE config, conditional-copy
    /// headers) so protocol drivers can map client-supplied metadata
    /// onto the destination object.
    async fn copy_object(&self, input: CopyObjectInput, credentials: &Credentials) -> Result<CopyObjectOutput, Self::Error>;

    /// Copy the current source and delete it only if its generation is unchanged.
    /// Cancellation or a failed delete can leave the destination in place.
    ///
    /// # Errors
    /// Returns an error on copy or conditional-delete failure. Backends without
    /// a generation check must refuse the operation before copying.
    #[cfg(feature = "ftps")]
    async fn rename_object(&self, _input: CopyObjectInput, _credentials: &Credentials) -> rustfs_s3_types::S3Result<()> {
        Err(rustfs_s3_types::s3_error!(NotImplemented))
    }
    /// Initiate a multipart upload. Returns an upload_id that identifies
    /// the in-progress upload for subsequent UploadPart, CompleteMultipartUpload,
    /// and AbortMultipartUpload calls. The input carries the full S3 surface
    /// (content type, cache control, metadata map, storage class, SSE config,
    /// object lock settings) so protocol drivers can map client-supplied
    /// metadata into the upload at creation time.
    async fn create_multipart_upload(
        &self,
        input: CreateMultipartUploadInput,
        credentials: &Credentials,
    ) -> Result<CreateMultipartUploadOutput, Self::Error>;
    /// Upload one part of a multipart upload. The part_number must be in
    /// the range 1 to the 10 000-part S3 limit. The returned ETag
    /// identifies the part in the subsequent CompleteMultipartUpload call.
    async fn upload_part(
        &self,
        input: MultipartRequest<UploadPartInput>,
        credentials: &Credentials,
    ) -> Result<UploadPartOutput, Self::Error>;
    /// Assemble the parts listed in the input into the final object.
    /// The parts list must be sorted by part_number with no duplicates.
    async fn complete_multipart_upload(
        &self,
        input: MultipartRequest<CompleteMultipartUploadInput>,
        credentials: &Credentials,
    ) -> Result<CompleteMultipartUploadOutput, Self::Error>;
    /// Abort an in-progress multipart upload. Releases any storage
    /// associated with the upload_id. Idempotent: calling abort on an
    /// already-aborted upload_id returns success. The input carries the
    /// cross-account and conditional-abort fields (expected_bucket_owner,
    /// if_match_initiated_time) that non-SFTP consumers may need.
    async fn abort_multipart_upload(
        &self,
        input: MultipartRequest<AbortMultipartUploadInput>,
        credentials: &Credentials,
    ) -> Result<AbortMultipartUploadOutput, Self::Error>;
    /// Copy a byte range from an existing object into a part of an
    /// in-progress multipart upload. Used by rename for objects larger
    /// than the 5 GiB single-shot CopyObject limit.
    async fn upload_part_copy(
        &self,
        input: MultipartRequest<UploadPartCopyInput>,
        credentials: &Credentials,
    ) -> Result<UploadPartCopyOutput, Self::Error>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_gateway_types::{BucketName, CopySourceValue, ObjectKey, RecordedUpload, resolve_upload};

    struct Fixture;

    impl RecordedUpload for Fixture {
        fn bucket(&self) -> &str {
            "bucket"
        }

        fn key(&self) -> &str {
            "key"
        }
    }

    #[test]
    fn multipart_request_binds_all_operation_claims_to_the_protocol_id() {
        let bucket = BucketName::new("bucket".to_owned()).unwrap();
        let key = ObjectKey::new("key".to_owned()).unwrap();
        for id in ["", "issued+/id=%2F"] {
            let old = || UploadIdClaim::from_wire("different");
            let upload = UploadPartInput::builder().upload_id(old()).part_number(3).build();
            let complete = CompleteMultipartUploadInput::builder().upload_id(old()).build();
            let abort = AbortMultipartUploadInput::builder().upload_id(old()).build();
            let source = CopySourceValue::Bucket {
                bucket: "source".into(),
                key: "x".into(),
                version_id: None,
            };
            let copy = UploadPartCopyInput::builder(source).upload_id(old()).build();
            let (upload, upload_id) = MultipartRequest::upload_part(upload, id).into_parts();
            assert_eq!(upload.part_number, 3);
            let (complete, complete_id) = MultipartRequest::complete(complete, id).into_parts();
            let (abort, abort_id) = MultipartRequest::abort(abort, id).into_parts();
            let (copy, copy_id) = MultipartRequest::upload_part_copy(copy, id).into_parts();

            for (claim, raw) in [
                (upload.upload_id, upload_id),
                (complete.upload_id, complete_id),
                (abort.upload_id, abort_id),
                (copy.upload_id, copy_id),
            ] {
                assert_eq!(raw, id);
                assert_eq!(claim.is_explicitly_empty(), id.is_empty());
                if !id.is_empty() {
                    let (resolved, _) =
                        resolve_upload(&claim, &bucket, &key, |candidate| (candidate == id).then_some(Fixture)).unwrap();
                    assert_eq!(resolved.id(), id);
                }
            }
        }
    }
}
