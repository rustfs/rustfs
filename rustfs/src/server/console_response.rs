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

use super::gateway_handlers::bucket_engine::BucketEngineOperation;
use http::{HeaderMap, HeaderValue, Method, Response, StatusCode, header};
use rustfs_gateway::{Body, HandlerError, Operation, ResponseView, dto};

/// The gateway supplies the operation that produced the response, after applying S3
/// response overrides. Only those operations that can stream raw object or engine data
/// need the browser policy.
pub(super) fn filter_s3(view: &ResponseView<'_>, response: &mut Response<Body>) -> Result<(), HandlerError> {
    let status = response.status();
    if view.method() != Method::HEAD
        && matches!(view.operation(), Some(dto::GetObject::NAME | BucketEngineOperation::NAME))
        && (status.is_success() || status == StatusCode::NOT_MODIFIED)
    {
        protect(status, response.headers_mut());
    }
    Ok(())
}

pub(super) fn protect_lambda(status: StatusCode, headers: &mut HeaderMap) {
    retain_object_lambda_headers(headers);
    protect(status, headers);
}

/// Keep objects previewable while isolating documents from the Console origin and
/// preventing browsers from treating objects as script or style subresources.
fn protect(status: StatusCode, headers: &mut HeaderMap) {
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("sandbox; default-src 'none'; base-uri 'none'; form-action 'none'"),
    );
    headers.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));

    if status == StatusCode::NOT_MODIFIED {
        // Revalidation must retain the cached GET representation's protected media type.
        headers.remove(header::CONTENT_TYPE);
        return;
    }
    if status == StatusCode::NO_CONTENT || status == StatusCode::RESET_CONTENT || status.is_informational() {
        return;
    }

    let mut content_types = headers.get_all(header::CONTENT_TYPE).iter();
    let known_type = content_types.next().is_some_and(is_console_media_type) && content_types.next().is_none();
    if !known_type {
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
        // HEAD exposes stored metadata to the Console. Keep caches from using a HEAD
        // response to restore the original type on this GET representation.
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
}

fn is_console_media_type(value: &HeaderValue) -> bool {
    let Some(mime) = value
        .to_str()
        .ok()
        .filter(|v| !v.contains(','))
        .and_then(|v| v.parse::<mime_guess::Mime>().ok())
    else {
        return false;
    };
    matches!(mime.type_().as_str(), "image" | "audio" | "video")
        || matches!(
            mime.essence_str(),
            "text/plain"
                | "text/html"
                | "text/xml"
                | "text/csv"
                | "text/markdown"
                | "text/event-stream"
                | "application/pdf"
                | "application/json"
                | "application/xml"
                | "application/octet-stream"
                | "application/vnd.apple.mpegurl"
        )
}

/// A webhook may describe its object representation but must not issue browser directives
/// (cookies, redirects, origin policy, etc.) on behalf of the Console origin.
fn retain_object_lambda_headers(headers: &mut HeaderMap) {
    let disallowed: Vec<_> = headers
        .keys()
        .filter(|name| !is_object_response_header(name.as_str()))
        .cloned()
        .collect();
    for name in disallowed {
        headers.remove(name);
    }
}

fn is_object_response_header(name: &str) -> bool {
    name.starts_with("x-amz-meta-")
        || name.starts_with("x-amz-checksum-")
        || matches!(
            name,
            "accept-ranges"
                | "cache-control"
                | "content-disposition"
                | "content-encoding"
                | "content-language"
                | "content-length"
                | "content-range"
                | "content-type"
                | "etag"
                | "expires"
                | "last-modified"
                | "x-amz-delete-marker"
                | "x-amz-expiration"
                | "x-amz-id-2"
                | "x-amz-missing-meta"
                | "x-amz-mp-parts-count"
                | "x-amz-object-lock-legal-hold"
                | "x-amz-object-lock-mode"
                | "x-amz-object-lock-retain-until-date"
                | "x-amz-replication-status"
                | "x-amz-request-charged"
                | "x-amz-request-id"
                | "x-amz-restore"
                | "x-amz-server-side-encryption"
                | "x-amz-server-side-encryption-aws-kms-key-id"
                | "x-amz-server-side-encryption-bucket-key-enabled"
                | "x-amz-server-side-encryption-customer-algorithm"
                | "x-amz-server-side-encryption-customer-key-md5"
                | "x-amz-storage-class"
                | "x-amz-tagging-count"
                | "x-amz-version-id"
                | "x-amz-website-redirect-location"
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn console_preserves_non_executable_response_types_and_parameters() {
        for value in [
            "text/event-stream",
            "text/html; charset=utf-8",
            "application/pdf",
            "image/png",
            "video/mp4",
            "application/xml",
        ] {
            let mut response = Response::builder().header(header::CONTENT_TYPE, value).body(()).unwrap();
            protect(response.status(), response.headers_mut());
            assert_eq!(response.headers()[header::CONTENT_TYPE], value);
            assert!(response.headers().contains_key(header::CONTENT_SECURITY_POLICY));
        }
    }

    #[test]
    fn console_neutralizes_executable_and_ambiguous_types() {
        for value in [
            "application/javascript",
            "text/javascript",
            "text/css",
            "application/xslt+xml",
            "image/png, text/javascript",
        ] {
            let mut response = Response::builder().header(header::CONTENT_TYPE, value).body(()).unwrap();
            protect(response.status(), response.headers_mut());
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/octet-stream");
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        }
    }

    #[test]
    fn console_neutralizes_repeated_content_types() {
        let mut headers = HeaderMap::new();
        headers.append(header::CONTENT_TYPE, HeaderValue::from_static("image/png"));
        headers.append(header::CONTENT_TYPE, HeaderValue::from_static("text/javascript"));

        protect(StatusCode::OK, &mut headers);

        assert_eq!(headers[header::CONTENT_TYPE], "application/octet-stream");
        assert_eq!(headers.get_all(header::CONTENT_TYPE).iter().count(), 1);
    }

    #[test]
    fn lambda_returns_object_metadata_without_controlling_console_origin() {
        let mut headers = HeaderMap::new();
        let object_headers = [
            ("content-type", "application/pdf"),
            ("content-range", "bytes 0-9/40"),
            ("etag", "\"first-version\""),
            ("x-amz-checksum-sha256", "digest"),
            ("x-amz-meta-description", "document"),
        ];
        for (name, value) in object_headers {
            headers.insert(name, HeaderValue::from_static(value));
        }
        for name in [
            "set-cookie",
            "clear-site-data",
            "content-security-policy",
            "service-worker-allowed",
            "access-control-allow-origin",
            "location",
            "refresh",
            "link",
            "x-amz-request-token",
            "future-browser-directive",
        ] {
            headers.append(name, HeaderValue::from_static("first"));
            headers.append(name, HeaderValue::from_static("second"));
        }
        protect_lambda(StatusCode::PARTIAL_CONTENT, &mut headers);
        assert_eq!(headers.len(), object_headers.len() + 2);
        assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
        assert_eq!(
            headers[header::CONTENT_SECURITY_POLICY],
            "sandbox; default-src 'none'; base-uri 'none'; form-action 'none'"
        );
        for (name, value) in object_headers {
            assert_eq!(headers[name], value);
        }
    }
}
