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

//! The access phase every S3 request passes before its own authorization.
//!
//! Responsible for: resolving the caller of a request into `ReqInfo` ([`resolve_req_info`]),
//! the markers the phase installs for later readers ([`AccessMarkers`], [`VerifiedSignature`]),
//! and the operation-aware admission checks ([`admit_operation`]).
//! Not responsible for: verifying a signature (each edge does), rejecting unsigned `x-amz-*`
//! headers (`crate::auth`), or any per-operation policy decision (`decision`).
//! Upstream: the legacy `S3Access::check` hook and the gateway edge's `access::admit`.
//! Downstream: `ReqInfo` readers and the use cases that read the installed markers.

mod request_validation;

#[cfg(test)]
use crate::auth::{AuthType, VerifiedPresignedRequest, VerifiedSigV4Request};
use crate::auth::{
    RUSTFS_MAX_CONTENT_LENGTH_QUERY, RUSTFS_MAX_TOTAL_OBJECT_SIZE_QUERY, check_key_valid_with_context,
    parse_presigned_multipart_max_total_object_size, parse_presigned_put_max_content_length,
};
use crate::license::license_check_for;
use crate::storage::req_info::ReqInfo;
use crate::storage::request_context::RequestContext;
use crate::storage::request_markers::{MultipartSseOperation, MultipartStagingOperation};
use crate::storage::storage_api::runtime_sources_consumer::{ServerContextSlot, runtime_sources};
use http::HeaderMap;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use std::sync::Arc;

/// What an edge's signature verification established about a request, as the access phase
/// records it for the readers of [`crate::auth::VerifiedSigV4Request`] and
/// [`crate::auth::VerifiedPresignedRequest`].
///
/// Each edge derives it from its own verdict; the legacy edge from the signature form s3s verified.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct VerifiedSignature {
    /// A SigV4 signature covered the request line, in the header or the query.
    pub(crate) sigv4: bool,
    /// The SigV4 signature was carried in the query.
    pub(crate) presigned: bool,
}

#[cfg(test)]
impl VerifiedSignature {
    /// The legacy edge's reading: s3s verified the signature form these headers name.
    pub(crate) fn from_auth_type(auth_type: AuthType) -> Self {
        Self {
            sigv4: matches!(
                auth_type,
                AuthType::Presigned | AuthType::PresignedV4a | AuthType::Signed | AuthType::SignedV4a
            ),
            presigned: matches!(auth_type, AuthType::Presigned | AuthType::PresignedV4a),
        }
    }
}

/// The payloads the access phase hands every later reader of a request: the signature markers
/// and, for an operation that stages an upload, [`MultipartStagingOperation`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct AccessMarkers {
    staging: Option<MultipartStagingOperation>,
    multipart_sse_operation: Option<MultipartSseOperation>,
    signature: VerifiedSignature,
}

impl AccessMarkers {
    /// The markers of the S3 operation named `operation`, signed as `signature` says.
    pub(crate) fn new(operation: &str, signature: VerifiedSignature) -> Self {
        Self {
            staging: MultipartStagingOperation::for_operation(operation),
            multipart_sse_operation: MultipartSseOperation::for_operation(operation),
            signature,
        }
    }

    pub(crate) fn staging(self) -> Option<MultipartStagingOperation> {
        self.staging
    }

    pub(crate) fn multipart_sse_operation(self) -> Option<MultipartSseOperation> {
        self.multipart_sse_operation
    }

    pub(crate) fn signature(self) -> VerifiedSignature {
        self.signature
    }

    #[cfg(test)]
    pub(crate) fn install(self, extensions: &mut http::Extensions) {
        if let Some(staging) = self.staging {
            extensions.insert(staging);
        }
        if let Some(operation) = self.multipart_sse_operation {
            extensions.insert(operation);
        }
        if self.signature.presigned {
            extensions.insert(VerifiedPresignedRequest);
        }
        if self.signature.sigv4 {
            extensions.insert(VerifiedSigV4Request);
        }
    }
}

/// Resolves the caller of one request as the access phase of either edge needs it: the credential
/// IAM holds for `access_key` (validated against `session_token`), whether it owns the deployment,
/// and the request-scoped facts later authorization steps read.
///
/// `access_key` is the key whose signature the edge verified; `None` is an anonymous request.
/// Resolved against `server_ctx` so each embedded server reads its own IAM domain.
///
/// # Errors
///
/// What [`check_key_valid_with_context`] refuses: an unknown, disabled or expired credential, a
/// session token that does not belong to it, or an IAM system that is not initialized.
pub(crate) async fn resolve_req_info(
    server_ctx: &Arc<ServerContextSlot>,
    access_key: Option<&str>,
    session_token: &str,
    request_context: Option<RequestContext>,
) -> S3Result<ReqInfo> {
    let app_context = server_ctx.app_context();
    let (cred, is_owner) = match access_key {
        Some(access_key) => {
            let (cred, is_owner) = check_key_valid_with_context(session_token, access_key, app_context.as_deref()).await?;
            (Some(cred), is_owner)
        }
        None => (None, false),
    };
    let region = match app_context.as_deref() {
        Some(context) => context.region_ref().get(),
        None => runtime_sources::current_region(),
    };
    Ok(ReqInfo {
        cred,
        is_owner,
        region,
        request_context,
        ..Default::default()
    })
}

// POST policies cover multipart fields, not the surrounding HTTP request.
// Check before authorization can hoist query metadata into the wire headers.
fn validate_post_object_metadata(headers: &HeaderMap, raw_query: Option<&str>) -> S3Result<()> {
    fn object_property(name: &str) -> bool {
        crate::auth::is_hoistable_signed_query_param(name)
            || name == "x-amz-storage-class"
            || name == "x-amz-snowball-auto-extract"
            || name == "x-amz-server-side-encryption"
            || [
                "x-amz-meta-",
                "x-minio-meta-",
                "x-rustfs-meta-",
                "x-amz-object-lock-",
                "x-amz-server-side-encryption-",
            ]
            .iter()
            .any(|prefix| name.starts_with(prefix))
    }
    // POST uses only form tags for policy and storage. Its checksum handler validates
    // wire digests, including conflicts with form fields, before anything is written.
    if headers.keys().any(|name| {
        let name = name.as_str();
        object_property(name)
            && name != "x-amz-tagging"
            && name != "x-amz-sdk-checksum-algorithm"
            && !name.starts_with("x-amz-checksum-")
    }) || raw_query.is_some_and(|query| {
        url::form_urlencoded::parse(query.as_bytes()).any(|(name, _)| object_property(&name.to_ascii_lowercase()))
    }) {
        return Err(s3_error!(AccessDenied, "POST object properties must be supplied as form fields"));
    }
    Ok(())
}

/// The operation-aware admission every S3 request passes after its caller is resolved and before
/// its own authorization. It checks ACL deletion, POST metadata, signed upload-size capabilities,
/// and the license.
///
/// # Errors
///
/// `MethodNotAllowed` for ACL deletion, `InvalidRequest` for a misplaced capability query,
/// `AccessDenied` for out-of-form POST metadata or a refused license, and `InternalError` when
/// the license cannot be checked.
pub(crate) fn admit_operation(
    server_ctx: Option<&ServerContextSlot>,
    method: &http::Method,
    headers: &HeaderMap,
    raw_query: Option<&str>,
    operation: &str,
    signature: VerifiedSignature,
) -> S3Result<()> {
    request_validation::validate_method_subresource(method, raw_query).map_err(|violation| match violation {
        request_validation::RequestViolation::DeleteAcl => S3Error::new(S3ErrorCode::MethodNotAllowed),
    })?;
    crate::auth::reject_unsigned_amz_headers_on_sigv4_request(headers, raw_query)?;
    if (signature.presigned || crate::auth::is_presigned_request_head(headers, raw_query) || operation == "PostObject")
        && super::decision::has_replication_only_put_headers(headers)
    {
        return Err(s3_error!(AccessDenied, "Access Denied"));
    }
    if operation == "PostObject" {
        validate_post_object_metadata(headers, raw_query)?;
    }
    // The size capability is intentionally scoped to the single-object
    // PutObject operation. Validate this at the operation-aware access
    // boundary so unsupported GET/HEAD/DELETE/bucket routes cannot silently
    // ignore a signed capability query.
    if parse_presigned_put_max_content_length(headers, raw_query, signature.presigned)?.is_some() && operation != "PutObject" {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            format!("{RUSTFS_MAX_CONTENT_LENGTH_QUERY} is only supported for presigned PutObject"),
        ));
    }
    if parse_presigned_multipart_max_total_object_size(headers, raw_query, signature.sigv4)?.is_some()
        && operation != "CreateMultipartUpload"
    {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            format!("{RUSTFS_MAX_TOTAL_OBJECT_SIZE_QUERY} is only supported for CreateMultipartUpload"),
        ));
    }
    let app = if cfg!(feature = "license") {
        server_ctx.and_then(ServerContextSlot::installed_app_context)
    } else {
        None
    };
    license_check_for(app.as_deref()).map_err(|er| match er.kind() {
        std::io::ErrorKind::PermissionDenied => s3_error!(AccessDenied, "{er}"),
        _ => {
            tracing::error!("license check failed due to unexpected error: {er}");
            s3_error!(InternalError, "License validation failed")
        }
    })
}

#[cfg(test)]
mod access_phase_tests {
    use super::{
        AccessMarkers, AuthType, MultipartSseOperation, MultipartStagingOperation, VerifiedPresignedRequest,
        VerifiedSigV4Request, VerifiedSignature,
    };

    #[test]
    fn admission_rejects_delete_acl_before_operation_authorization() {
        for operation in ["DeleteObject", "DeleteBucket", "DeleteObjectTagging", "AbortMultipartUpload"] {
            let error = super::admit_operation(
                None,
                &http::Method::DELETE,
                &http::HeaderMap::new(),
                Some("%61cl&versionId=version-1"),
                operation,
                VerifiedSignature::default(),
            )
            .expect_err("ACL DELETE must be refused by the shared admission phase");
            assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::MethodNotAllowed);
        }
    }

    #[test]
    fn post_object_metadata_checks_only_out_of_form_object_properties() {
        let mut headers = http::HeaderMap::new();
        headers.insert(http::header::CONTENT_TYPE, "multipart/form-data; boundary=test".parse().unwrap());
        super::validate_post_object_metadata(&headers, Some("client=browser")).unwrap();
        for query in [
            "X-Amz-Meta-Label=test",
            "X%2DAmz-Storage-Class=STANDARD",
            "x-minio-meta-label=test",
            "x-rustfs-meta-label=test",
            "X-Amz-Snowball-Auto-Extract=true",
            "x-amz-meta-snowball-auto-extract=true",
        ] {
            assert!(super::validate_post_object_metadata(&headers, Some(query)).is_err());
        }
        for name in [
            "x-amz-meta-label",
            "x-minio-meta-label",
            "x-rustfs-meta-label",
            "x-amz-storage-class",
            "x-amz-snowball-auto-extract",
            "x-amz-meta-snowball-auto-extract",
            "x-amz-object-lock-mode",
            "x-amz-object-lock-retain-until-date",
            "x-amz-object-lock-legal-hold",
            "x-amz-server-side-encryption",
            "x-amz-server-side-encryption-aws-kms-key-id",
            "x-amz-server-side-encryption-context",
            "x-amz-server-side-encryption-bucket-key-enabled",
            "x-amz-server-side-encryption-customer-algorithm",
            "x-amz-server-side-encryption-customer-key",
            "x-amz-server-side-encryption-customer-key-md5",
            "x-amz-acl",
            "x-amz-grant-read",
            "x-amz-website-redirect-location",
            "x-amz-copy-source",
            "x-amz-metadata-directive",
        ] {
            headers.insert(name, "test".parse().unwrap());
            let err =
                super::admit_operation(None, &http::Method::POST, &headers, None, "PostObject", VerifiedSignature::default())
                    .expect_err("out-of-form POST wire property must be rejected");
            assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied, "{name}");
            headers.remove(name);
        }
        for name in ["x-amz-tagging", "x-amz-checksum-sha256", "x-amz-sdk-checksum-algorithm"] {
            headers.insert(name, "test".parse().unwrap());
            super::validate_post_object_metadata(&headers, None).expect("POST form and digest handlers own these wire fields");
            headers.remove(name);
        }
        for query in [
            "X-Amz-Object-Lock-Mode=COMPLIANCE",
            "X%2DAmz%2DObject%2DLock%2DLegal%2DHold=ON",
            "x-amz-object-lock-retain-until-date=2099-01-01T00:00:00Z",
            "X-Amz-Server-Side-Encryption=AES256",
            "X%2DAmz%2DServer%2DSide%2DEncryption%2DCustomer%2DAlgorithm=AES256",
            "X-Amz-Tagging=env%3Dprod",
            "X-Amz-Acl=public-read",
            "X-Amz-Grant-Read=id%3Dattacker",
            "X-Amz-Website-Redirect-Location=https%3A%2F%2Fevil.example",
            "X-Amz-Checksum-Sha256=deadbeef",
            "X-Amz-Sdk-Checksum-Algorithm=SHA256",
            "X-Amz-Copy-Source=%2Fsrc%2Fkey",
            "X-Amz-Metadata-Directive=REPLACE",
        ] {
            let err = super::admit_operation(
                None,
                &http::Method::POST,
                &headers,
                Some(query),
                "PostObject",
                VerifiedSignature::default(),
            )
            .expect_err("out-of-form POST query property must be rejected");
            assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied, "{query}");
        }
    }

    #[test]
    fn only_a_sigv4_header_or_query_signature_is_marked_verified() {
        for (auth_type, expected) in [
            (AuthType::Signed, (true, false)),
            (AuthType::Presigned, (true, true)),
            (AuthType::SignedV4a, (true, false)),
            (AuthType::PresignedV4a, (true, true)),
            (AuthType::SignedV2, (false, false)),
            (AuthType::PresignedV2, (false, false)),
            (AuthType::StreamingSigned, (false, false)),
            (AuthType::StreamingSignedV4a, (false, false)),
            (AuthType::PostPolicy, (false, false)),
            (AuthType::Anonymous, (false, false)),
        ] {
            let signature = VerifiedSignature::from_auth_type(auth_type.clone());
            assert_eq!((signature.sigv4, signature.presigned), expected, "{auth_type:?}");
        }
    }

    #[test]
    fn each_marker_is_installed_exactly_when_its_fact_holds() {
        for (operation, sigv4, presigned) in [
            ("ListBuckets", false, false),
            ("ListBuckets", true, false),
            ("ListBuckets", true, true),
            ("CreateMultipartUpload", false, false),
            ("UploadPart", true, true),
            ("UploadPartCopy", true, false),
            ("CompleteMultipartUpload", true, false),
            ("PutObject", true, true),
            ("CopyObject", true, true),
            ("AbortMultipartUpload", true, false),
        ] {
            let mut extensions = http::Extensions::new();
            AccessMarkers::new(operation, VerifiedSignature { sigv4, presigned }).install(&mut extensions);

            let staging = matches!(operation, "CreateMultipartUpload" | "UploadPart" | "UploadPartCopy");
            assert_eq!(extensions.get::<MultipartStagingOperation>().is_some(), staging, "{operation}");
            let multipart_sse = match operation {
                "UploadPart" => Some(MultipartSseOperation::UploadPart),
                "UploadPartCopy" => Some(MultipartSseOperation::UploadPartCopy),
                "CompleteMultipartUpload" => Some(MultipartSseOperation::CompleteMultipartUpload),
                _ => None,
            };
            assert_eq!(extensions.get::<MultipartSseOperation>().copied(), multipart_sse, "{operation}");
            assert_eq!(extensions.get::<VerifiedSigV4Request>().is_some(), sigv4, "{operation}");
            assert_eq!(extensions.get::<VerifiedPresignedRequest>().is_some(), presigned, "{operation}");
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn admission_rejects_unsigned_extension_headers_and_presigned_replication_headers() {
        // AccessDenied must come from header checks, even on a license-enforcing build.
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let slot = crate::storage::authorization::tests::fixture::server_context(store);
        crate::license::cluster::publish_test_grant(&slot.installed_app_context().expect("serving instance"));
        let ctx = Some(slot.as_ref());

        let presigned_host_only = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20260827T000000Z&X-Amz-Expires=900&X-Amz-SignedHeaders=host&X-Amz-Credential=test/20260827/us-east-1/s3/aws4_request&X-Amz-Signature=signature";

        for header in [
            "x-rustfs-force-delete",
            "x-rustfs-source-version-id",
            "x-rustfs-meta-owner",
            "x-minio-meta-owner",
        ] {
            let mut headers = http::HeaderMap::new();
            headers.insert(header, "true".parse().unwrap());
            let err = super::admit_operation(
                ctx,
                &http::Method::PUT,
                &headers,
                Some(presigned_host_only),
                "PutObject",
                VerifiedSignature {
                    sigv4: true,
                    presigned: true,
                },
            )
            .expect_err("unsigned extension header must be denied at admission");
            assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied, "{header}");
        }

        // Even when listed in X-Amz-SignedHeaders, replication-only headers are rejected on presigned requests.
        for (operation, header_name, header_value) in [
            ("PutObject", "x-rustfs-source-version-id", "v1"),
            ("UploadPart", "x-rustfs-replication-part-actual-size", "1024"),
        ] {
            let signed_replication =
                presigned_host_only.replace("SignedHeaders=host", &format!("SignedHeaders=host%3B{header_name}"));
            let mut headers = http::HeaderMap::new();
            headers.insert(header_name, header_value.parse().unwrap());
            let err = super::admit_operation(
                ctx,
                &http::Method::PUT,
                &headers,
                Some(&signed_replication),
                operation,
                VerifiedSignature {
                    sigv4: true,
                    presigned: true,
                },
            )
            .expect_err("presigned request must never pass replication-only headers");
            assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied, "{operation} {header_name}");
        }

        // Defense in depth: presigned SigV4a replication headers on UploadPart/PutObject are
        // denied both when `signature.presigned` is set and even if a caller passes default markers.
        let presigned_v4a_host_only = "X-Amz-Algorithm=AWS4-ECDSA-P256-SHA256&X-Amz-Date=20260827T000000Z&X-Amz-Expires=900&X-Amz-Region-Set=*&X-Amz-SignedHeaders=host&X-Amz-Credential=test/20260827/s3/aws4_request&X-Amz-Signature=deadbeef";
        for signature in [
            VerifiedSignature {
                sigv4: true,
                presigned: true,
            },
            VerifiedSignature::default(),
        ] {
            let signed_v4a_replication = presigned_v4a_host_only
                .replace("SignedHeaders=host", "SignedHeaders=host%3Bx-rustfs-replication-part-actual-size");
            let mut headers = http::HeaderMap::new();
            headers.insert("x-rustfs-replication-part-actual-size", "1024".parse().unwrap());
            let err =
                super::admit_operation(ctx, &http::Method::PUT, &headers, Some(&signed_v4a_replication), "UploadPart", signature)
                    .expect_err("presigned SigV4a UploadPart must never pass replication-only headers");
            assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied, "{signature:?}");
        }

        // Browser POST policy requests do not sign HTTP headers, so replication-only headers are rejected too.
        let mut post_headers = http::HeaderMap::new();
        post_headers.insert("x-rustfs-source-version-id", "v1".parse().unwrap());
        let err =
            super::admit_operation(ctx, &http::Method::POST, &post_headers, None, "PostObject", VerifiedSignature::default())
                .expect_err("PostObject must never pass replication-only HTTP headers");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);

        // Positive control: signed non-replication extension metadata on a presigned request passes admission.
        let signed_meta = presigned_host_only.replace("SignedHeaders=host", "SignedHeaders=host%3Bx-rustfs-meta-owner");
        let mut headers = http::HeaderMap::new();
        headers.insert("x-rustfs-meta-owner", "alice".parse().unwrap());
        super::admit_operation(
            ctx,
            &http::Method::PUT,
            &headers,
            Some(&signed_meta),
            "PutObject",
            VerifiedSignature {
                sigv4: true,
                presigned: true,
            },
        )
        .expect("signed user metadata alias on presigned request must pass admission");
    }
}
