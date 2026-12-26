// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Bind a recovery receipt to the deployment that issued it, without changing its legacy JSON.

use crate::admin::operation::{AdminRequest, AdminResponse};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope, current_app_context};
use crate::auth::{AuthType, get_request_auth_type_with_query, reject_unsigned_headers_matching};
use http::{HeaderMap, HeaderValue};
use rustfs_s3_types::{S3Result, s3_error};
use std::sync::Arc;
use uuid::Uuid;

const EXPECTED: &str = "x-rustfs-expected-deployment-id";
const DEPLOYMENT: &str = "x-rustfs-deployment-id";

// Local recovery workers use the process runtime. A second embedded server
// must not label those observations as its own deployment.
pub(super) fn require_active(req: &AdminRequest, app: &Arc<AppContext>) -> S3Result<()> {
    if !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, app))
        || !current_app_context().is_some_and(|current| Arc::ptr_eq(&current, app))
    {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok(())
}

pub(super) fn check(headers: &HeaderMap, query: Option<&str>, deployment: Uuid) -> S3Result<()> {
    let mut values = headers.get_all(EXPECTED).iter();
    let Some(value) = values.next() else {
        return Ok(());
    };
    if !matches!(
        get_request_auth_type_with_query(headers, query),
        AuthType::Signed | AuthType::SignedV4a | AuthType::Presigned | AuthType::PresignedV4a
    ) {
        return Err(s3_error!(AccessDenied, "deployment preconditions require SigV4"));
    }
    reject_unsigned_headers_matching(headers, query, |name| name == EXPECTED)?;
    let expected = Uuid::try_parse_ascii(value.as_bytes())
        .ok()
        .filter(|id| !id.is_nil() && id.to_string().as_bytes() == value.as_bytes() && values.next().is_none())
        .ok_or_else(|| s3_error!(InvalidArgument, "expected one canonical deployment UUID"))?;
    if expected != deployment {
        return Err(s3_error!(PreconditionFailed, "recovery receipt belongs to another deployment"));
    }
    Ok(())
}

pub(super) fn attach(response: AdminResponse, deployment: Uuid) -> AdminResponse {
    let (status, mut headers, body) = response.into_parts();
    if !deployment.is_nil()
        && let Ok(value) = HeaderValue::from_str(&deployment.to_string())
    {
        headers.insert(DEPLOYMENT, value);
    }
    AdminResponse::with_headers(status, body, headers)
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{StatusCode, header::AUTHORIZATION};
    use rustfs_s3_types::{Body, S3ErrorCode};

    fn signed_headers(names: &str) -> HeaderMap {
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential=access/20260101/us-east-1/s3/aws4_request, SignedHeaders={names}, Signature={}",
            "a".repeat(64)
        );
        HeaderMap::from_iter([(AUTHORIZATION, HeaderValue::from_str(&auth).unwrap())])
    }

    #[test]
    fn recovery_precondition_is_optional_signed_and_deployment_bound() {
        let id = Uuid::new_v4();
        let value = HeaderValue::from_str(&id.to_string()).unwrap();
        let mut headers = HeaderMap::new();
        check(&headers, None, id).unwrap();
        headers.insert(EXPECTED, value.clone());
        assert_eq!(check(&headers, None, id).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        headers.extend(signed_headers("host;x-amz-date"));
        assert_eq!(check(&headers, None, id).unwrap_err().code(), &S3ErrorCode::AccessDenied);
        headers.extend(signed_headers("host;x-amz-date;x-rustfs-expected-deployment-id"));
        check(&headers, None, id).unwrap();
        for other in [Uuid::new_v4(), Uuid::nil()] {
            assert_eq!(check(&headers, None, other).unwrap_err().code(), &S3ErrorCode::PreconditionFailed);
        }
        headers.append(EXPECTED, value);
        assert_eq!(check(&headers, None, id).unwrap_err().code(), &S3ErrorCode::InvalidArgument);
        for bad in [
            String::new(),
            Uuid::nil().to_string(),
            id.simple().to_string(),
            format!(" {id}"),
            format!("urn:uuid:{id}"),
        ] {
            headers.insert(EXPECTED, HeaderValue::from_str(&bad).unwrap());
            assert_eq!(check(&headers, None, id).unwrap_err().code(), &S3ErrorCode::InvalidArgument);
        }
    }

    #[test]
    fn recovery_deployment_header_keeps_the_original_response() {
        for id in [Uuid::new_v4(), Uuid::nil()] {
            let mut headers = HeaderMap::new();
            headers.insert(http::header::CONTENT_LENGTH, HeaderValue::from_static("2"));
            let response = AdminResponse::with_headers(StatusCode::CREATED, Body::from("{}"), headers);
            let (status, headers, _) = attach(response, id).into_parts();
            assert_eq!(status, StatusCode::CREATED);
            assert_eq!(headers[http::header::CONTENT_LENGTH], "2");
            assert_eq!(
                headers.get(DEPLOYMENT).map(|h| h.to_str().unwrap().to_owned()),
                (!id.is_nil()).then(|| id.to_string())
            );
        }
    }

    proptest::proptest! {
        #[test]
        fn recovery_identity_accepts_only_the_exact_uuid(bytes in proptest::collection::vec(proptest::num::u8::ANY, 0..80)) {
            if let Ok(value) = HeaderValue::from_bytes(&bytes) {
                let mut headers = signed_headers("host;x-amz-date;x-rustfs-expected-deployment-id");
                headers.insert(EXPECTED, value);
                let id = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
                proptest::prop_assert_eq!(check(&headers, None, id).is_ok(), bytes == id.to_string().as_bytes());
            }
        }
    }
}
