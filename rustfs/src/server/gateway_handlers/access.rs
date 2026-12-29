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

//! The access phase for S3 operations served by the gateway.
//!
//! Responsible for: [`admit`], which builds the envelope with the access markers, installs the
//! caller and runs the operation-aware admission checks.
//! Also the gateway-edge form of the one authorization shape several families share:
//! [`authorize_bucket_config_mutation`].
//! NOT responsible for: an operation's own authorization (`Served::authorize`), or verifying the
//! signature (the gateway did, and only a verified caller has a principal).
//! Upstream: `GatewayBackend::serve`. Downstream: the storage layer's access functions.

use crate::app::RequestEnvelope;
use crate::runtime_sources::ServerContextSlot;
use crate::server::gateway_stack::EarlyAuthHandoff;
use crate::storage_api::server::http::access::{
    VerifiedSignature, admit_operation, authorize_bucket_config_mutation as authorize_config_mutation,
    authorize_bucket_tag_deletion as authorize_tag_deletion, resolve_req_info,
};
use futures::future::BoxFuture;
use rustfs_gateway::sig::{SigFamily, SigLocation};
use rustfs_gateway::{RequestContextView, RequestPrincipal};
use rustfs_policy::policy::action::Action;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};
use std::sync::Arc;
use zeroize::Zeroizing;

/// Runs the shared access phase for one accepted request and returns its envelope.
///
/// # Errors
///
/// Credential errors from the key lookup, `MethodNotAllowed` for ACL deletion,
/// `InvalidRequest` for a misplaced capability query, `MissingContentMD5` for a SigV2
/// control-plane mutation without a digest, `AccessDenied` for a refused license, and
/// `InternalError` when IAM or the license cannot be read or the request cannot be read back.
pub(super) fn admit<'a>(
    server_ctx: &'a Arc<ServerContextSlot>,
    context: &RequestContextView,
) -> BoxFuture<'a, S3Result<RequestEnvelope>> {
    let signature = verified_signature(context);
    let is_sigv2 = context
        .principal()
        .map(RequestPrincipal::scheme)
        .is_some_and(|scheme| scheme.family() == SigFamily::V2);
    let operation = context.operation();
    let target_bucket = context.bucket().map(|b| b.as_str().to_owned());
    let target_key = context.key().map(|k| k.as_str().to_owned());
    let envelope = RequestEnvelope::from_gateway(context, server_ctx, signature);
    let early_handoff = context.transport_extensions().get::<EarlyAuthHandoff>().cloned();
    let keystone = context.header_token_principal().map(|_| {
        super::envelope::keystone_identity(context).map(|identity| (identity.credentials().clone(), identity.had_session_token()))
    });
    Box::pin(async move {
        let mut envelope = envelope?;
        let req_info = if let Some(identity) = keystone {
            let (credentials, had_session_token) = identity?;
            let mut info = resolve_req_info(server_ctx, None, "", envelope.request_context().cloned()).await?;
            info.is_owner = crate::auth::keystone_is_owner(&credentials);
            info.cred = Some(credentials);
            info.keystone_session_present = Some(had_session_token);
            info
        } else {
            let credentials = envelope.credentials();
            let access_key_ref = credentials.map(|cred| cred.access_key());
            let session_token_ref = credentials.and_then(|cred| cred.session_token()).unwrap_or_default();
            if let Some((express_info, _payload)) = Box::pin(super::s3_express::try_admit_express_session(
                server_ctx,
                &envelope,
                access_key_ref,
                target_bucket.as_deref(),
                operation,
                target_key.as_deref(),
            ))
            .await?
            {
                express_info
            } else if let Some(mut info) = early_handoff
                .as_ref()
                .and_then(|handoff| handoff.take_caller(Arc::as_ptr(server_ctx) as usize, access_key_ref, session_token_ref))
            {
                if info.request_context.is_none() {
                    info.request_context = envelope.request_context().cloned();
                }
                info
            } else {
                let access_key = access_key_ref.map(str::to_owned);
                let session_token = Zeroizing::new(session_token_ref.to_owned());
                resolve_req_info(server_ctx, access_key.as_deref(), &session_token, envelope.request_context().cloned()).await?
            }
        };
        envelope.install_req_info(req_info);
        reject_sigv2_x_id_query(is_sigv2, envelope.uri().query())?;
        admit_operation(
            Some(server_ctx),
            envelope.method(),
            envelope.headers(),
            envelope.uri().query(),
            operation,
            signature,
        )?;
        enforce_sigv2_body_digest_requirement(is_sigv2, envelope.method(), envelope.headers(), operation)?;
        Ok(envelope)
    })
}

/// SigV2 does not include `x-id` in its signed subresource list, so a caller holding a SigV2
/// presigned URL (or replaying a SigV2 header-signed request) could otherwise append `x-id` to
/// select another S3 operation on the same target (`GHSA-47wx-45hh-m53c`).
fn reject_sigv2_x_id_query(is_sigv2: bool, raw_query: Option<&str>) -> S3Result<()> {
    if is_sigv2 && raw_query.is_some_and(query_has_x_id_parameter) {
        return Err(rustfs_s3_types::s3_error!(
            AccessDenied,
            "SigV2 requests must not include the unsigned x-id query parameter"
        ));
    }
    Ok(())
}

fn query_has_x_id_parameter(query: &str) -> bool {
    query.split('&').filter(|seg| !seg.is_empty()).any(|seg| {
        let raw_name = seg.split_once('=').map_or(seg, |(name, _)| name);
        raw_name.eq_ignore_ascii_case("x-id")
    }) || url::form_urlencoded::parse(query.as_bytes()).any(|(name, _)| name.eq_ignore_ascii_case("x-id"))
}

/// Keep the handler check for operations whose Gateway checksum requirement is optional.
fn enforce_sigv2_body_digest_requirement(
    is_sigv2: bool,
    method: &http::Method,
    headers: &http::HeaderMap,
    operation: &str,
) -> S3Result<()> {
    if !is_sigv2 {
        return Ok(());
    }
    if operation == "DeleteObjects" || (method == http::Method::PUT && operation.starts_with("Put") && operation != "PutObject") {
        require_sigv2_content_md5(rustfs_gateway_http::HeaderView::new(headers), operation)?;
    }
    Ok(())
}

/// SigV2 requires Content-MD5 for DeleteObjects and non-empty configuration writes.
/// Gateway verifies the supplied digest. An alternative checksum does not replace it.
pub(in crate::server) fn require_sigv2_content_md5(
    headers: rustfs_gateway_http::HeaderView<'_>,
    operation: &str,
) -> S3Result<()> {
    let has_content_md5 = headers
        .get_bytes(&http::HeaderName::from_static("content-md5"))
        .is_some_and(|value| !value.iter().all(u8::is_ascii_whitespace));
    if has_content_md5 {
        return Ok(());
    }
    if operation != "DeleteObjects"
        && headers
            .get_bytes(&http::header::CONTENT_LENGTH)
            .is_some_and(|value| value.trim_ascii() == b"0")
    {
        return Ok(());
    }
    Err(missing_content_md5_error())
}

fn missing_content_md5_error() -> S3Error {
    let mut err = S3Error::with_message(
        S3ErrorCode::Custom("MissingContentMD5".into()),
        "A Content-MD5 header is required for this request.",
    );
    err.set_status_code(http::StatusCode::BAD_REQUEST);
    err
}

/// The bucket-configuration mutation shape on the gateway edge: the shared function the legacy
/// hook calls, with the server context the envelope carries.
///
/// # Errors
///
/// `InternalError` when the envelope carries no server context; otherwise what the shared
/// function answers.
pub(super) fn authorize_bucket_config_mutation<'a>(
    envelope: &'a mut RequestEnvelope,
    bucket: &'a str,
    action: Action,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let server_ctx = require_server_context(envelope)?;
        authorize_config_mutation(&server_ctx, envelope, bucket, action).await
    })
}

pub(super) fn authorize_bucket_tag_deletion<'a>(
    envelope: &'a mut RequestEnvelope,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let server_ctx = require_server_context(envelope)?;
        authorize_tag_deletion(&server_ctx, envelope, bucket).await
    })
}

fn require_server_context(envelope: &RequestEnvelope) -> S3Result<Arc<ServerContextSlot>> {
    envelope
        .server_context()
        .cloned()
        .ok_or_else(|| rustfs_s3_types::s3_error!(InternalError, "the request carries no server context"))
}

/// The gateway's verdict as the access markers read it: a SigV4 or SigV4a signature in the header
/// or the query. SigV2, a POST policy and an anonymous request mark nothing, as on the legacy edge.
pub(in crate::server) fn verified_signature(context: &RequestContextView) -> VerifiedSignature {
    match context.principal().map(RequestPrincipal::scheme) {
        Some(scheme) if matches!(scheme.family(), SigFamily::V4 | SigFamily::V4a) => VerifiedSignature {
            sigv4: matches!(scheme.location(), SigLocation::Header | SigLocation::Query),
            presigned: scheme.location() == SigLocation::Query,
        },
        _ => VerifiedSignature::default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::RequestHead;
    use http::{Extensions, HeaderMap, Method};
    use rustfs_policy::policy::action::S3Action;

    /// Without a server context there is no lock to take and no incarnation to snapshot, so the
    /// mutation is refused rather than decided.
    #[tokio::test]
    async fn a_bucket_config_mutation_without_a_server_context_is_refused() {
        let head = RequestHead {
            method: Method::PUT,
            uri: "/bucket?cors".parse().expect("valid URI"),
            headers: HeaderMap::new(),
            credentials: None,
            region: None,
            service: None,
        };
        let mut envelope = RequestEnvelope::from_parts(head, Extensions::new());

        let action = Action::S3Action(S3Action::PutBucketCorsAction);
        let refusal = authorize_bucket_config_mutation(&mut envelope, "bucket", action)
            .await
            .unwrap_err();

        assert_eq!(refusal.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
        assert_eq!(refusal.message(), Some("the request carries no server context"));
    }

    #[test]
    fn sigv2_body_digest_requirement_enforces_content_md5_on_delete_objects_and_config_puts() {
        let empty_headers = HeaderMap::new();
        let err = enforce_sigv2_body_digest_requirement(true, &Method::POST, &empty_headers, "DeleteObjects")
            .expect_err("SigV2 DeleteObjects without Content-MD5 must fail");
        assert_eq!(err.code().as_str(), "MissingContentMD5");
        assert_eq!(err.status_code(), Some(http::StatusCode::BAD_REQUEST));

        let mut blank_md5 = HeaderMap::new();
        blank_md5.insert("content-md5", http::HeaderValue::from_static("   "));
        let err = enforce_sigv2_body_digest_requirement(true, &Method::POST, &blank_md5, "DeleteObjects")
            .expect_err("blank Content-MD5 must not satisfy SigV2 DeleteObjects");
        assert_eq!(err.code().as_str(), "MissingContentMD5");

        let mut checksum_only = HeaderMap::new();
        checksum_only.insert("x-amz-checksum-sha256", http::HeaderValue::from_static("placeholder"));
        let err = enforce_sigv2_body_digest_requirement(true, &Method::POST, &checksum_only, "DeleteObjects")
            .expect_err("x-amz-checksum alone must not satisfy SigV2 DeleteObjects");
        assert_eq!(err.code().as_str(), "MissingContentMD5");

        let mut with_md5 = HeaderMap::new();
        with_md5.insert("content-md5", http::HeaderValue::from_static("1B2M2Y8AsgTpgAmY7PhCfg=="));
        assert!(enforce_sigv2_body_digest_requirement(true, &Method::POST, &with_md5, "DeleteObjects").is_ok());

        let err = enforce_sigv2_body_digest_requirement(true, &Method::PUT, &empty_headers, "PutBucketVersioning")
            .expect_err("non-empty SigV2 config PUT without Content-MD5 must fail");
        assert_eq!(err.code().as_str(), "MissingContentMD5");
        assert_eq!(err.status_code(), Some(http::StatusCode::BAD_REQUEST));

        let mut declared_empty = HeaderMap::new();
        declared_empty.insert(http::header::CONTENT_LENGTH, http::HeaderValue::from_static("0"));
        assert!(enforce_sigv2_body_digest_requirement(true, &Method::PUT, &declared_empty, "PutBucketAcl").is_ok());
        assert!(enforce_sigv2_body_digest_requirement(true, &Method::PUT, &with_md5, "PutBucketVersioning").is_ok());

        // SigV2 PutObject streaming uploads and SigV4 operations remain unaffected.
        assert!(enforce_sigv2_body_digest_requirement(true, &Method::PUT, &empty_headers, "PutObject").is_ok());
        assert!(enforce_sigv2_body_digest_requirement(false, &Method::POST, &empty_headers, "DeleteObjects").is_ok());
        assert!(enforce_sigv2_body_digest_requirement(false, &Method::PUT, &empty_headers, "PutBucketVersioning").is_ok());
    }

    #[test]
    fn ghsa_47wx_reject_sigv2_x_id_query_blocks_raw_and_encoded_x_id_only_on_sigv2() {
        for blocked in [
            "x-id=GetObject",
            "uploadId=u1&x-id=GetObject",
            "partNumber=1&uploadId=u1&X-ID=PutObject",
            "uploadId=u1&x-id=",
            "uploadId=u1&x-id",
            "uploadId=u1&%78-id=GetObject",
            "uploadId=u1&x-%69d=PutObject",
            "uploadId=u1&%58%2d%49%44=DeleteObject",
        ] {
            let err = reject_sigv2_x_id_query(true, Some(blocked)).expect_err("SigV2 query with x-id variant must fail closed");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "query={blocked}");
            assert!(
                reject_sigv2_x_id_query(false, Some(blocked)).is_ok(),
                "non-SigV2 query must remain allowed at SigV2 gate: {blocked}"
            );
        }

        for allowed in [
            None,
            Some(""),
            Some("uploadId=u1&partNumber=1"),
            Some("AWSAccessKeyId=ak&Expires=1800000000&Signature=abc"),
            Some("prefix=x-id&delimiter=%2F"),
            Some("x-id-extra=1"),
        ] {
            assert!(
                reject_sigv2_x_id_query(true, allowed).is_ok(),
                "SigV2 query without x-id parameter must pass: {allowed:?}"
            );
        }
    }
}
