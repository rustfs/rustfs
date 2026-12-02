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
//! The one conversion of a RustFS error into the gateway's handler error.
//!
//! Responsible for: [`handler_error`], called by the gateway backend's one handler and nothing
//! else.
//! NOT responsible for: choosing an error (the use case's), or writing it (the gateway renders the
//! document, the status and the request identifiers).
//! Upstream: `rustfs_s3_types::S3Error`. Downstream: `rustfs_gateway::HandlerError`.
//!
//! The gateway's error carries a code with its status, a message, and response headers from the
//! closed set of [`ErrorHeader`], every member of which is read here. An error this function cannot
//! carry whole is answered `500 InternalError` rather than sent with a member missing: a `416`
//! without its `Content-Range`, or a throttle without its `Retry-After`, tells a client something
//! RustFS did not say.
//!
//! The codes the gateway answers only from a context — a missing key, version or bucket, a `304`,
//! a delete marker, a bucket the caller already owns, a redirect — and the `416` it answers only
//! with facts become its legacy RustFS refusal ([`LegacyRustfsRefusal`]), stating whatever facts
//! the error carries. The gateway states no redirect that way, so a redirect is a `500`; RustFS
//! raises none.

use http::header::{CACHE_CONTROL, CONTENT_LOCATION, CONTENT_RANGE, CONTENT_TYPE, ETAG, EXPIRES, LAST_MODIFIED, VARY};
use http::{HeaderMap, HeaderName, HeaderValue};
use rustfs_gateway::{
    ErrorHeader, HandlerError, HandlerErrorContext, HttpDate, LegacyRustfsFacts, LegacyRustfsRefusal, RedirectTarget,
    RegionLabel, RustfsErrorCause, StoredHeaderValue, VersionIdLabel,
};
use rustfs_gateway_types::{ETag, ErrorCode, Timestamp, TimestampFormat};
use rustfs_s3_types::S3Error;
use std::borrow::Cow;
use std::cell::Cell;
use std::future::Future;

tokio::task_local! {
    static CURRENT_503_SUBCAUSE: Cell<Option<&'static str>>;
}

/// Runs `future` with a task-local slot that captures the fine-grained subcause of any HTTP 503
/// rendered by [`handler_error`] so [`crate::server::gateway_stack::GatewayStack::call`] can
/// emit `x-rustfs-503-subcause` on the outer response without widening the gateway's closed
/// inner `x-rustfs-error-cause` set.
pub(in crate::server) async fn scope_503_subcause<F: Future>(future: F) -> (F::Output, Option<&'static str>) {
    CURRENT_503_SUBCAUSE
        .scope(Cell::new(None), async move {
            let out = future.await;
            let subcause = CURRENT_503_SUBCAUSE.try_with(Cell::get).ok().flatten();
            (out, subcause)
        })
        .await
}

fn s3_code_metric_label(code: &rustfs_s3_types::S3ErrorCode) -> &'static str {
    match code.as_str() {
        "ServiceUnavailable" => "ServiceUnavailable",
        "SlowDown" => "SlowDown",
        "SlowDownRead" => "SlowDownRead",
        "Busy" => "Busy",
        _ => "Other503",
    }
}

const LOG_COMPONENT_STORAGE: &str = "storage";
const LOG_SUBSYSTEM_OBJECT: &str = "object";
const EVENT_OBJECT_INTERNAL_ERROR: &str = "object_internal_error";

pub(super) fn object_error_logger(
    operation: &'static str,
    transport: rustfs_gateway::TransportExtensions,
) -> impl FnOnce(&S3Error) {
    move |error| {
        let request_id = transport
            .get::<crate::storage_api::server::http::request_context::RequestContext>()
            .map(|context| context.request_id.as_str());
        log_object_internal_error(operation, request_id, error);
    }
}

fn log_object_internal_error(operation: &'static str, request_id: Option<&str>, error: &S3Error) {
    if error.code() != &rustfs_s3_types::S3ErrorCode::InternalError {
        return;
    }
    // Generated S3 adapters serialize handler errors without retaining their
    // typed sources in logs. Keep only bounded classifications at this boundary.
    let diagnostic = crate::error::ApiErrorDiagnostic::from_error(error);
    tracing::error!(
        event = EVENT_OBJECT_INTERNAL_ERROR,
        component = LOG_COMPONENT_STORAGE,
        subsystem = LOG_SUBSYSTEM_OBJECT,
        result = "error",
        operation,
        request_id = request_id.unwrap_or("unavailable"),
        storage_error_code = ?diagnostic.storage_code,
        io_error_kind = ?diagnostic.io_kind,
        io_os_error = diagnostic.io_os_error,
        rpc_error_code = ?diagnostic.rpc_code,
        pool_metadata_reason = diagnostic.pool_metadata.map(|context| context.reason),
        pool_metadata_phase = diagnostic.pool_metadata.map(|context| context.phase),
        source_chain_truncated = diagnostic.truncated,
        "Object request returned an internal error"
    );
}

/// Answered when an error carries a response header this edge cannot write.
const UNWRITABLE_HEADER: &str = "the error carries a response header the gateway cannot write";
/// Answered when the gateway refuses a legacy refusal as stated.
const UNSTATABLE_REFUSAL: &str = "the error is not a refusal the gateway can state as legacy RustFS writes it";

/// The codes the gateway refuses to answer without a context (its `is_contextual` set, pinned by
/// a test against the gateway itself), and `InvalidRange`, which it answers only with facts.
const LEGACY_SHAPED: [&str; 11] = [
    "NoSuchKey",
    "NoSuchVersion",
    "NoSuchBucket",
    "PermanentRedirect",
    "TemporaryRedirect",
    "NotModified",
    "AuthorizationHeaderMalformed",
    "MethodNotAllowed",
    "BucketAlreadyOwnedByYou",
    "AccessForbidden",
    "InvalidRange",
];
const DELETE_MARKER: &str = "x-amz-delete-marker";
const VERSION_ID: &str = "x-amz-version-id";

/// Gateway's maximum accepted error message length (`rustfs_gateway_core::error_resolution::MAX_MESSAGE_BYTES`).
const MAX_GATEWAY_ERROR_MESSAGE_BYTES: usize = 1024;
const TRUNCATED_MESSAGE_SUFFIX: &str = "...";

/// Returns whether `ch` is representable in XML 1.0 text (matching `rustfs-gateway`'s validation).
fn is_xml_1_0_char(ch: char) -> bool {
    matches!(
        ch as u32,
        0x09 | 0x0A | 0x0D | 0x20..=0xD7FF | 0xE000..=0xFFFD | 0x10000..=0x10FFFF
    )
}

/// Ensures an S3 error message satisfies `rustfs-gateway`'s XML-1.0 and byte-length contract
/// so client `4xx` errors are never downgraded to `500 InternalError` during rendering.
fn sanitize_gateway_error_message(message: Cow<'static, str>) -> Cow<'static, str> {
    if message.len() <= MAX_GATEWAY_ERROR_MESSAGE_BYTES && message.chars().all(is_xml_1_0_char) {
        return message;
    }
    let sanitized: String = message.chars().map(|ch| if is_xml_1_0_char(ch) { ch } else { ' ' }).collect();
    if sanitized.len() <= MAX_GATEWAY_ERROR_MESSAGE_BYTES {
        return Cow::Owned(sanitized);
    }
    let max_prefix = MAX_GATEWAY_ERROR_MESSAGE_BYTES - TRUNCATED_MESSAGE_SUFFIX.len();
    let mut end = 0;
    for (idx, ch) in sanitized.char_indices() {
        let next = idx + ch.len_utf8();
        if next > max_prefix {
            break;
        }
        end = next;
    }
    let mut bounded = String::with_capacity(end + TRUNCATED_MESSAGE_SUFFIX.len());
    bounded.push_str(&sanitized[..end]);
    bounded.push_str(TRUNCATED_MESSAGE_SUFFIX);
    Cow::Owned(bounded)
}

/// Converts a use-case error into the error the gateway answers with: the same code, status and
/// message (the code's legacy default when the error carries none), and every response header it
/// carries. A custom code without a status is answered `500`, as the legacy writer answers it.
pub(crate) fn handler_error(error: S3Error) -> HandlerError {
    let parts = error.into_parts();
    // A custom code nobody gave a status is answered `500` with its own code and message, as the
    // legacy writer answers it (it falls back to 500 when neither the error nor its code has a
    // status); peers read the code from that body, e.g. the tier handlers' `TierNotFound`.
    let status = parts
        .status
        .or_else(|| parts.code.status_code())
        .unwrap_or(http::StatusCode::INTERNAL_SERVER_ERROR);
    if status == http::StatusCode::SERVICE_UNAVAILABLE {
        let subcause = crate::error::classify_s3_503_subcause(
            &parts.code,
            parts.message.as_deref(),
            parts.headers.as_ref(),
            parts.source.as_deref().map(|err| err as &(dyn std::error::Error + 'static)),
        );
        rustfs_io_metrics::s3_http_metrics::record_s3_http_503_response(s3_code_metric_label(&parts.code), subcause);
        let _ = CURRENT_503_SUBCAUSE.try_with(|slot| slot.set(Some(subcause)));
    }
    // A declared code compares equal to the custom code of the same spelling and status.
    let code = ErrorCode::custom(parts.code.as_str().to_owned(), status);
    let headers = parts.headers.unwrap_or_default();
    // A message-less error carries the text legacy RustFS writes for its code; a custom code has none.
    let message = parts
        .message
        .or_else(|| parts.code.default_message().map(Cow::Borrowed))
        .map(sanitize_gateway_error_message);
    if LEGACY_SHAPED.contains(&code.as_str()) {
        return legacy_refusal(code, message, &headers).unwrap_or_else(HandlerError::internal_error);
    }
    let mut mapped = HandlerError::new(code, message.unwrap_or(Cow::Borrowed("")));
    for (name, value) in &headers {
        // The error document's `Content-Type` is the gateway's to write.
        if name == CONTENT_TYPE {
            continue;
        }
        let Some(header) = error_header(name, value) else {
            return HandlerError::internal_error(UNWRITABLE_HEADER);
        };
        mapped = mapped.with_header(header);
    }
    mapped
}

/// The refusal in its legacy RustFS form, with the facts its code may state: a `304`'s tag,
/// instant, evaluated version and the stored headers it repeats; a `416`'s complete length; a
/// delete marker's version id and instant. The error's `Content-Type` is the gateway's to write;
/// any other header fails the whole error.
fn legacy_refusal(
    code: ErrorCode,
    message: Option<Cow<'static, str>>,
    headers: &HeaderMap,
) -> Result<HandlerError, &'static str> {
    let marker = headers.contains_key(DELETE_MARKER);
    let stated: &[HeaderName] = match code.as_str() {
        "NotModified" => &[
            ETAG,
            LAST_MODIFIED,
            CACHE_CONTROL,
            CONTENT_LOCATION,
            EXPIRES,
            VARY,
            HeaderName::from_static(VERSION_ID),
        ],
        "InvalidRange" => &[CONTENT_RANGE],
        "NoSuchKey" | "MethodNotAllowed" if marker => &[
            HeaderName::from_static(DELETE_MARKER),
            HeaderName::from_static(VERSION_ID),
            LAST_MODIFIED,
        ],
        _ => &[],
    };
    if headers.keys().any(|name| name != CONTENT_TYPE && !stated.contains(name)) {
        return Err(UNWRITABLE_HEADER);
    }
    let version_id = single(headers, VERSION_ID)?;
    let delete_marker = match marker {
        true if single(headers, DELETE_MARKER)? == Some("true") => Some(version_id.ok_or(UNWRITABLE_HEADER)?),
        true => return Err(UNWRITABLE_HEADER),
        false => None,
    };
    let stored = |name: HeaderName| single(headers, name.as_str()).map(|value| value.map(str::to_owned));
    let facts = LegacyRustfsFacts {
        etag: single(headers, ETAG.as_str())?
            .map(|value| {
                ETag::parse_http_header(value)
                    .ok()
                    .filter(|etag| !etag.is_any())
                    .ok_or(UNWRITABLE_HEADER)
            })
            .transpose()?,
        last_modified: single(headers, LAST_MODIFIED.as_str())?
            .map(|value| Timestamp::parse(value, TimestampFormat::HttpDate).map(|at| at.secs()))
            .transpose()
            .map_err(|_| UNWRITABLE_HEADER)?,
        delete_marker: delete_marker.map(str::to_owned),
        complete_length: single(headers, CONTENT_RANGE.as_str())?
            .map(|value| value.strip_prefix("bytes */").and_then(|length| length.parse().ok()))
            .map(|length| length.ok_or(UNWRITABLE_HEADER))
            .transpose()?,
        cache_control: stored(CACHE_CONTROL)?,
        content_location: stored(CONTENT_LOCATION)?,
        expires: stored(EXPIRES)?,
        vary: stored(VARY)?,
        version_id: version_id.filter(|_| !marker).map(str::to_owned),
    };
    let refusal = LegacyRustfsRefusal::new(code, message.map(Cow::into_owned), facts).map_err(|_| UNSTATABLE_REFUSAL)?;
    Ok(HandlerErrorContext::legacy_rustfs(refusal).into())
}

/// The one value of `name`, `None` when absent; a repeated or non-text value is unwritable.
fn single<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, &'static str> {
    let mut values = headers.get_all(name).iter();
    match (values.next(), values.next()) {
        (None, _) => Ok(None),
        (Some(value), None) => value.to_str().map(Some).map_err(|_| UNWRITABLE_HEADER),
        (Some(_), Some(_)) => Err(UNWRITABLE_HEADER),
    }
}

/// The gateway's fact for one error response header, or `None` for a header it cannot write.
fn error_header(name: &HeaderName, value: &HeaderValue) -> Option<ErrorHeader> {
    let value = value.to_str().ok()?;
    match name.as_str() {
        "content-range" => {
            let complete_length = value.strip_prefix("bytes */")?.parse().ok()?;
            Some(ErrorHeader::UnsatisfiedRange { complete_length })
        }
        "retry-after" => Some(ErrorHeader::RetryAfter {
            seconds: value.parse().ok()?,
        }),
        // The gateway spells the closed set of causes; an unknown one fails the whole error.
        "x-rustfs-error-cause" => [
            RustfsErrorCause::NamespaceLockTimeout,
            RustfsErrorCause::NamespaceLockUnavailable,
            RustfsErrorCause::StorageWriteQuorum,
        ]
        .into_iter()
        .find(|cause| cause.as_str() == value)
        .map(|cause| ErrorHeader::RustfsErrorCause { cause }),
        "x-amz-bucket-region" => Some(ErrorHeader::BucketRegion {
            region: RegionLabel::new(value).ok()?,
        }),
        "location" => Some(ErrorHeader::RedirectLocation {
            target: RedirectTarget::new(value).ok()?,
        }),
        "x-amz-delete-marker" => (value == "true").then_some(ErrorHeader::DeleteMarker),
        "x-amz-version-id" => Some(ErrorHeader::VersionId {
            version_id: VersionIdLabel::new(value).ok()?,
        }),
        "cache-control" => Some(ErrorHeader::CacheControl {
            value: StoredHeaderValue::new(value).ok()?,
        }),
        "content-location" => Some(ErrorHeader::ContentLocation {
            value: StoredHeaderValue::new(value).ok()?,
        }),
        "expires" => Some(ErrorHeader::Expires {
            value: StoredHeaderValue::new(value).ok()?,
        }),
        "vary" => Some(ErrorHeader::Vary {
            value: StoredHeaderValue::new(value).ok()?,
        }),
        "last-modified" => {
            let seconds = Timestamp::parse(value, TimestampFormat::HttpDate).ok()?.secs();
            Some(ErrorHeader::LastModified {
                at: HttpDate::from_unix_seconds(seconds).ok()?,
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{HeaderMap, StatusCode, header};
    use rustfs_gateway::{ErrorContext, ErrorResolution, InvalidErrorContext, ResponseKind, resolve};
    use rustfs_s3_types::S3ErrorCode;

    #[test]
    fn object_internal_error_logs_only_correlated_bounded_classifications() {
        #[derive(Clone, Default)]
        struct Writer(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Writer {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().expect("log buffer").extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Writer {
            type Writer = Self;
            fn make_writer(&'a self) -> Self::Writer {
                self.clone()
            }
        }
        let writer = Writer::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .without_time()
            .with_writer(writer.clone())
            .finish();
        let mut status = tonic::Status::internal("secret source message");
        status
            .metadata_mut()
            .insert("authorization", "secret-token".parse().expect("metadata"));
        let error: S3Error =
            crate::error::ApiError::from(crate::app::storage_api::bucket_usecase::error::StorageError::from(status)).into();
        let original_code = error.code().clone();
        let original_status = error.status_code();
        let original_message = error.message().map(str::to_owned);
        tracing::subscriber::with_default(subscriber, || {
            super::log_object_internal_error("GetObject", Some("server-owned-request"), &error);
            let mut opaque = S3Error::with_message(S3ErrorCode::InternalError, "secret outer message");
            opaque.set_source(Box::new(std::io::Error::other("secret inner message")));
            super::log_object_internal_error("DeleteObject", None, &opaque);
            let unavailable: S3Error =
                crate::error::ApiError::from(crate::app::storage_api::bucket_usecase::error::StorageError::from(
                    tonic::Status::unavailable("secret transport message"),
                ))
                .into();
            assert_eq!(unavailable.code(), &S3ErrorCode::ServiceUnavailable);
            assert_eq!(unavailable.status_code(), Some(http::StatusCode::SERVICE_UNAVAILABLE));
            super::log_object_internal_error("GetObject", None, &unavailable);
        });
        let output = String::from_utf8(writer.0.lock().expect("log buffer").clone()).expect("UTF8 log");
        assert!(!output.contains("secret"));
        assert!(!output.contains("authorization"));
        let rows = output
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("JSON log"))
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 2);
        for row in &rows {
            assert_eq!(row["fields"]["event"], "object_internal_error");
            assert_eq!(row["fields"]["source_chain_truncated"], false);
        }
        assert_eq!(rows[0]["fields"]["request_id"], "server-owned-request");
        assert_eq!(rows[0]["fields"]["rpc_error_code"], "Some(Internal)");
        assert_eq!(rows[1]["fields"]["request_id"], "unavailable");
        assert_eq!(rows[1]["fields"]["io_error_kind"], "Some(Other)");
        assert_eq!(error.code(), &original_code);
        assert_eq!(error.status_code(), original_status);
        assert_eq!(error.message(), original_message.as_deref());
    }

    fn with_headers(code: S3ErrorCode, headers: &[(HeaderName, &'static str)]) -> HandlerError {
        let mut map = HeaderMap::new();
        for (name, value) in headers {
            map.append(name.clone(), HeaderValue::from_static(value));
        }
        let mut error = S3Error::with_message(code, "refused");
        error.set_headers(map);
        handler_error(error)
    }

    #[test]
    fn a_declared_code_keeps_its_spelling_status_and_message() {
        let mapped = handler_error(S3Error::with_message(S3ErrorCode::AccessDenied, "Access Denied"));

        assert_eq!(mapped.code(), &ErrorCode::ACCESS_DENIED);
        assert_eq!(mapped.message(), "Access Denied");
        assert!(mapped.headers().is_empty());
    }

    #[test]
    fn an_internal_error_stays_a_server_fault() {
        let mapped = handler_error(S3Error::with_message(S3ErrorCode::InternalError, "Not init"));

        assert_eq!(mapped.code(), &ErrorCode::INTERNAL_ERROR);
        assert_eq!(mapped.message(), "Not init");
    }

    #[test]
    fn an_explicit_status_overrides_the_declared_one() {
        let mut error = S3Error::with_message(S3ErrorCode::AccessDenied, "locked");
        error.set_status_code(StatusCode::CONFLICT);

        let mapped = handler_error(error);

        assert_eq!(mapped.code().as_str(), "AccessDenied");
        assert_eq!(mapped.code().default_status(), StatusCode::CONFLICT);
        assert_ne!(mapped.code(), &ErrorCode::ACCESS_DENIED, "a different status is a different code");
    }

    #[test]
    fn a_custom_code_keeps_the_status_its_raiser_set() {
        let mut error = S3Error::with_message(S3ErrorCode::Custom("RustFsOnly".into()), "custom");
        error.set_status_code(StatusCode::SERVICE_UNAVAILABLE);

        let mapped = handler_error(error);

        assert_eq!(mapped.code().as_str(), "RustFsOnly");
        assert_eq!(mapped.code().default_status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(mapped.message(), "custom");
    }

    /// A custom code nobody gave a status answers `500` with its own code and message on legacy
    /// RustFS, so the control-plane peers that match on the code keep matching it.
    #[test]
    fn a_custom_code_without_a_status_answers_500_with_its_own_code() {
        let mapped = handler_error(S3Error::with_message(S3ErrorCode::Custom("TierNotFound".into()), "tier not found"));

        assert_eq!(mapped.code().as_str(), "TierNotFound");
        assert_eq!(mapped.code().default_status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(mapped.message(), "tier not found");
    }

    /// Legacy RustFS builds every s3s error from its bare code, which attaches the code's default
    /// message, so a message-less error carries that text on both stacks.
    #[test]
    fn a_missing_message_is_the_one_legacy_rustfs_writes_for_the_code() {
        for code in S3ErrorCode::NAMED {
            if LEGACY_SHAPED.contains(&code.as_str()) || code.status_code().is_none() {
                continue;
            }
            let mapped = handler_error(S3Error::new(code.clone()));

            assert_eq!(mapped.code().as_str(), code.as_str());
            assert_eq!(Some(mapped.message()), code.default_message(), "{code}");
        }
        let mapped = handler_error(S3Error::new(S3ErrorCode::NoSuchBucketPolicy));
        assert_eq!(mapped.message(), "The specified bucket does not have a bucket policy.");
    }

    #[test]
    fn an_explicit_status_does_not_drop_the_default_message() {
        let mut error = S3Error::new(S3ErrorCode::AccessDenied);
        error.set_status_code(StatusCode::CONFLICT);

        assert_eq!(handler_error(error).message(), "Access Denied");
    }

    #[test]
    fn an_explicit_message_is_not_replaced_by_the_default() {
        let mapped = handler_error(S3Error::with_message(S3ErrorCode::NoSuchBucketPolicy, "no policy here"));

        assert_eq!(mapped.message(), "no policy here");
    }

    /// Legacy RustFS writes an explicitly empty message as an empty `<Message>`, not the default.
    #[test]
    fn an_explicit_empty_message_stays_empty() {
        let mapped = handler_error(S3Error::with_message(S3ErrorCode::NoSuchLifecycleConfiguration, ""));

        assert_eq!(mapped.message(), "");
    }

    #[test]
    fn a_custom_code_without_a_message_gets_no_default() {
        let mut error = S3Error::new(S3ErrorCode::Custom("AccessDenied".into()));
        error.set_status_code(StatusCode::FORBIDDEN);

        let mapped = handler_error(error);

        assert_eq!(mapped.code().as_str(), "AccessDenied");
        assert_eq!(mapped.message(), "");
    }

    #[test]
    fn a_custom_code_without_a_status_or_message_answers_500_with_no_message() {
        let mapped = handler_error(S3Error::new(S3ErrorCode::Custom("RustFsOnly".into())));

        assert_eq!(mapped.code().as_str(), "RustFsOnly");
        assert_eq!(mapped.code().default_status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(mapped.message(), "");
    }

    /// The default status does not weaken the refusal of an error the edge cannot carry whole.
    #[test]
    fn a_statusless_custom_code_still_refuses_a_header_the_gateway_cannot_write() {
        let mut error = S3Error::with_message(S3ErrorCode::Custom("TierNotFound".into()), "refused");
        let mut map = HeaderMap::new();
        map.append(HeaderName::from_static("x-unknown-header"), HeaderValue::from_static("1"));
        error.set_headers(map);

        let mapped = handler_error(error);

        assert_eq!(mapped.code(), &ErrorCode::INTERNAL_ERROR);
        assert_eq!(mapped.message(), UNWRITABLE_HEADER);
    }

    #[test]
    fn every_header_of_the_closed_set_is_carried() {
        let mapped = with_headers(
            S3ErrorCode::SlowDown,
            &[
                (header::CONTENT_RANGE, "bytes */42"),
                (header::RETRY_AFTER, "7"),
                (HeaderName::from_static("x-amz-bucket-region"), "eu-west-1"),
                (header::LOCATION, "https://bucket.s3.eu-west-1.example.test/"),
                (HeaderName::from_static("x-amz-delete-marker"), "true"),
                (HeaderName::from_static("x-amz-version-id"), "null"),
                (header::LAST_MODIFIED, "Tue, 14 Nov 2023 22:13:20 GMT"),
                (header::CACHE_CONTROL, "max-age=60"),
                (header::CONTENT_LOCATION, "/bucket/key"),
                (header::EXPIRES, "Wed, 15 Nov 2023 22:13:20 GMT"),
                (header::VARY, "Origin"),
            ],
        );

        let carried: Vec<HeaderName> = mapped.headers().iter().map(ErrorHeader::name).collect();
        assert_eq!(
            carried,
            [
                header::CONTENT_RANGE,
                header::RETRY_AFTER,
                HeaderName::from_static("x-amz-bucket-region"),
                header::LOCATION,
                HeaderName::from_static("x-amz-delete-marker"),
                HeaderName::from_static("x-amz-version-id"),
                header::LAST_MODIFIED,
                header::CACHE_CONTROL,
                header::CONTENT_LOCATION,
                header::EXPIRES,
                header::VARY,
            ]
        );
        assert!(
            mapped
                .headers()
                .contains(&ErrorHeader::UnsatisfiedRange { complete_length: 42 })
        );
        assert!(mapped.headers().contains(&ErrorHeader::RetryAfter { seconds: 7 }));
        let rendered: Vec<String> = mapped.headers().iter().map(ErrorHeader::value).collect();
        assert_eq!(rendered[6], "Tue, 14 Nov 2023 22:13:20 GMT");
    }

    #[test]
    fn a_content_type_the_raiser_set_is_left_to_the_gateway() {
        let mapped = with_headers(
            S3ErrorCode::SlowDown,
            &[(header::CONTENT_TYPE, "application/xml"), (header::RETRY_AFTER, "1")],
        );

        assert_eq!(mapped.code().as_str(), "SlowDown");
        assert_eq!(mapped.headers(), [ErrorHeader::RetryAfter { seconds: 1 }]);
    }

    #[test]
    fn an_unavailable_error_states_its_cause_beside_the_retry_advice() {
        let cause = HeaderName::from_static("x-rustfs-error-cause");
        let mapped = with_headers(
            S3ErrorCode::ServiceUnavailable,
            &[(cause.clone(), "namespace_lock_timeout"), (header::RETRY_AFTER, "1")],
        );

        assert_eq!(mapped.code().as_str(), "ServiceUnavailable");
        assert!(mapped.headers().contains(&ErrorHeader::RustfsErrorCause {
            cause: RustfsErrorCause::NamespaceLockTimeout
        }));
        assert!(mapped.headers().contains(&ErrorHeader::RetryAfter { seconds: 1 }));
        for (value, expected) in [
            ("namespace_lock_unavailable", RustfsErrorCause::NamespaceLockUnavailable),
            ("storage_write_quorum", RustfsErrorCause::StorageWriteQuorum),
        ] {
            let mapped = with_headers(S3ErrorCode::ServiceUnavailable, &[(cause.clone(), value)]);
            assert_eq!(mapped.headers(), [ErrorHeader::RustfsErrorCause { cause: expected }], "{value}");
        }
    }

    #[test]
    fn a_cause_outside_the_closed_set_fails_the_whole_error() {
        for value in ["storage_read_quorum", "NAMESPACE_LOCK_TIMEOUT", ""] {
            let mapped = with_headers(
                S3ErrorCode::ServiceUnavailable,
                &[(HeaderName::from_static("x-rustfs-error-cause"), value)],
            );

            assert_eq!(mapped.code(), &ErrorCode::INTERNAL_ERROR, "{value:?}");
            assert_eq!(mapped.message(), UNWRITABLE_HEADER, "{value:?}");
        }
    }

    #[test]
    fn a_header_outside_the_closed_set_fails_the_whole_error() {
        let mapped = with_headers(S3ErrorCode::AccessDenied, &[(HeaderName::from_static("x-rustfs-unlisted"), "value")]);

        assert_eq!(mapped.code(), &ErrorCode::INTERNAL_ERROR);
        assert_eq!(mapped.message(), UNWRITABLE_HEADER);
        assert!(mapped.headers().is_empty());
    }

    #[test]
    fn an_unreadable_value_of_a_known_header_fails_the_whole_error() {
        for (name, value) in [
            (header::RETRY_AFTER, "soon"),
            (header::CONTENT_RANGE, "bytes 0-1/42"),
            (HeaderName::from_static("x-amz-delete-marker"), "false"),
            (HeaderName::from_static("x-amz-bucket-region"), ""),
            (header::LAST_MODIFIED, "yesterday"),
            (header::VARY, " Origin"),
        ] {
            let mapped = with_headers(S3ErrorCode::SlowDown, &[(name.clone(), value)]);

            assert_eq!(mapped.message(), UNWRITABLE_HEADER, "{name}: {value}");
        }
    }

    /// What the gateway answers for `error`, read through its own resolution.
    fn resolved(code: S3ErrorCode, headers: &[(&'static str, &'static str)]) -> ErrorResolution {
        let named: Vec<(HeaderName, &'static str)> = headers
            .iter()
            .map(|(name, value)| (HeaderName::from_static(name), *value))
            .collect();
        let context = ErrorContext::ordinary(with_headers(code, &named)).expect("an admitted refusal");
        resolve(context, ResponseKind::Other)
    }

    const AT: &str = "Tue, 14 Nov 2023 22:13:20 GMT";
    const VERSION: &str = "3f2c1a4e-0b7d-4c9e-8a61-5d2f7e9b1c03";

    #[test]
    fn a_not_modified_states_its_tag_and_instant_without_a_document() {
        let answer = resolved(S3ErrorCode::NotModified, &[("etag", "\"abc\""), ("last-modified", AT)]);

        assert_eq!(answer.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(answer.etag().map(|etag| etag.opaque_tag()), Some("abc"));
        let at = HttpDate::from_unix_seconds(1_700_000_000).expect("an HTTP date");
        assert_eq!(answer.headers(), [ErrorHeader::LastModified { at }]);
        assert_eq!(answer.message(), None);
    }

    #[test]
    fn a_not_modified_without_facts_states_none() {
        let answer = resolved(S3ErrorCode::NotModified, &[]);

        assert_eq!(answer.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(answer.etag(), None);
        assert!(answer.headers().is_empty());
    }

    #[test]
    fn a_not_modified_on_a_versioned_object_repeats_its_stored_headers_and_evaluated_version() {
        let answer = resolved(
            S3ErrorCode::NotModified,
            &[
                ("etag", "\"abc\""),
                ("last-modified", AT),
                ("cache-control", "max-age=60"),
                ("content-location", "/bucket/key"),
                ("expires", "Wed, 15 Nov 2023 22:13:20 GMT"),
                ("vary", "Origin"),
                ("x-amz-version-id", VERSION),
            ],
        );

        let rendered: Vec<(HeaderName, String)> = answer
            .headers()
            .iter()
            .map(|header| (header.name(), header.value()))
            .collect();
        for (name, value) in [
            ("cache-control", "max-age=60"),
            ("content-location", "/bucket/key"),
            ("expires", "Wed, 15 Nov 2023 22:13:20 GMT"),
            ("vary", "Origin"),
            ("x-amz-version-id", VERSION),
            ("last-modified", AT),
        ] {
            assert!(
                rendered.contains(&(HeaderName::from_static(name), value.to_owned())),
                "{name} in {rendered:?}"
            );
        }
        assert!(
            !rendered.iter().any(|(name, _)| name == "x-amz-delete-marker"),
            "an evaluated version is not a delete marker"
        );
        assert_eq!(answer.status(), StatusCode::NOT_MODIFIED);
    }

    #[test]
    fn an_unsatisfied_range_states_its_complete_length_only_when_raised_with_it() {
        let stated = resolved(S3ErrorCode::InvalidRange, &[("content-range", "bytes */42")]);
        let bare = resolved(S3ErrorCode::InvalidRange, &[]);

        assert_eq!(stated.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(stated.headers(), [ErrorHeader::UnsatisfiedRange { complete_length: 42 }]);
        assert_eq!(bare.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert!(bare.headers().is_empty(), "no Content-Range RustFS did not write");
    }

    #[test]
    fn a_delete_marker_states_its_flag_and_version_and_its_instant_when_raised_with_it() {
        let current = resolved(
            S3ErrorCode::NoSuchKey,
            &[
                ("x-amz-delete-marker", "true"),
                ("x-amz-version-id", VERSION),
                ("content-type", "application/xml"),
            ],
        );
        let named = resolved(
            S3ErrorCode::MethodNotAllowed,
            &[
                ("x-amz-delete-marker", "true"),
                ("x-amz-version-id", VERSION),
                ("last-modified", AT),
            ],
        );

        let version_id = VersionIdLabel::new(VERSION).expect("a version label");
        assert_eq!(current.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            current.headers(),
            [
                ErrorHeader::DeleteMarker,
                ErrorHeader::VersionId {
                    version_id: version_id.clone()
                }
            ]
        );
        assert_eq!(named.status(), StatusCode::METHOD_NOT_ALLOWED);
        let at = HttpDate::from_unix_seconds(1_700_000_000).expect("an HTTP date");
        assert_eq!(
            named.headers(),
            [
                ErrorHeader::DeleteMarker,
                ErrorHeader::VersionId { version_id },
                ErrorHeader::LastModified { at }
            ]
        );
    }

    /// What the gateway answers for `error`, without a header.
    fn answered(error: S3Error) -> Result<ErrorResolution, InvalidErrorContext> {
        ErrorContext::ordinary(handler_error(error)).map(|context| resolve(context, ResponseKind::Other))
    }

    /// `code`, spelled as RustFS raises it: a named code, or a custom one with its status.
    fn raised(name: &'static str, status: StatusCode) -> S3Error {
        let code = S3ErrorCode::NAMED
            .iter()
            .find(|code| code.as_str() == name)
            .cloned()
            .unwrap_or(S3ErrorCode::Custom(name.into()));
        let mut error = S3Error::with_message(code, "refused");
        error.set_status_code(status);
        error
    }

    #[test]
    fn every_code_the_gateway_answers_only_from_a_context_keeps_its_code_status_and_message() {
        for (name, status) in [
            ("NoSuchKey", StatusCode::NOT_FOUND),
            ("NoSuchVersion", StatusCode::NOT_FOUND),
            ("NoSuchBucket", StatusCode::NOT_FOUND),
            ("AuthorizationHeaderMalformed", StatusCode::BAD_REQUEST),
            ("MethodNotAllowed", StatusCode::METHOD_NOT_ALLOWED),
            ("BucketAlreadyOwnedByYou", StatusCode::CONFLICT),
            ("AccessForbidden", StatusCode::FORBIDDEN),
        ] {
            let answer = answered(raised(name, status)).expect(name);

            assert_eq!(answer.status(), status, "{name}");
            assert_eq!(answer.code().map(ErrorCode::as_str), Some(name), "{name}");
            assert_eq!(answer.message(), Some("refused"), "{name}");
            assert!(answer.headers().is_empty(), "{name}");
        }
    }

    #[test]
    fn a_legacy_shaped_code_without_a_message_states_the_legacy_default() {
        for code in [S3ErrorCode::NoSuchKey, S3ErrorCode::NoSuchBucket, S3ErrorCode::InvalidRange] {
            let answer = answered(S3Error::new(code.clone())).expect("admitted");

            assert_eq!(answer.code().map(ErrorCode::as_str), Some(code.as_str()));
            assert_eq!(answer.message(), code.default_message(), "{code}");
        }
        let answer = answered(S3Error::new(S3ErrorCode::NoSuchKey)).expect("admitted");
        assert_eq!(answer.message(), Some("The specified key does not exist."));
    }

    #[test]
    fn a_legacy_shaped_code_keeps_an_explicit_empty_message() {
        let answer = answered(S3Error::with_message(S3ErrorCode::NoSuchKey, "")).expect("admitted");

        assert_eq!(answer.message(), Some(""));
    }

    /// A custom code spelled like a legacy-shaped one has no default: legacy RustFS writes no
    /// `<Message>` element for it.
    #[test]
    fn a_custom_legacy_shaped_code_without_a_message_is_answered_without_one() {
        let mut error = S3Error::new(S3ErrorCode::Custom("NoSuchKey".into()));
        error.set_status_code(StatusCode::NOT_FOUND);

        let answer = answered(error).expect("admitted");

        assert_eq!(answer.code().map(ErrorCode::as_str), Some("NoSuchKey"));
        assert_eq!(answer.message(), None);
    }

    #[test]
    fn a_redirect_is_a_server_fault_because_the_legacy_refusal_cannot_state_one() {
        for (name, status) in [
            ("PermanentRedirect", StatusCode::MOVED_PERMANENTLY),
            ("TemporaryRedirect", StatusCode::TEMPORARY_REDIRECT),
        ] {
            let mapped = handler_error(raised(name, status));

            assert_eq!(mapped.code(), &ErrorCode::INTERNAL_ERROR, "{name}");
            assert_eq!(mapped.message(), UNSTATABLE_REFUSAL, "{name}");
        }
    }

    /// The list is the gateway's own: every code it refuses without a context is in it, and every
    /// code in it but `InvalidRange` is one the gateway refuses without a context.
    #[test]
    fn the_legacy_shaped_codes_are_exactly_the_codes_the_gateway_requires_a_context_for() {
        let requires_context = |name: &str, status: StatusCode| {
            let bare = HandlerError::new(ErrorCode::custom(name.to_owned(), status), "refused");
            matches!(ErrorContext::ordinary(bare), Err(InvalidErrorContext::ContextRequired))
        };
        for code in S3ErrorCode::NAMED {
            let Some(status) = code.status_code() else { continue };
            let name = code.as_str();
            assert_eq!(
                requires_context(name, status),
                LEGACY_SHAPED.contains(&name) && name != "InvalidRange",
                "{name}"
            );
        }
        for name in LEGACY_SHAPED.into_iter().filter(|name| *name != "InvalidRange") {
            let status = ErrorCode::known(name).expect(name).default_status();
            assert!(requires_context(name, status), "{name}");
        }
    }

    #[test]
    fn a_missing_key_is_hidden_from_a_caller_the_gateway_does_not_let_see_it() {
        let hidden = with_headers(S3ErrorCode::NoSuchKey, &[]).hide_missing_object();

        assert_eq!(hidden.code().as_str(), "AccessDenied");
    }

    #[test]
    fn a_fact_its_code_may_not_state_fails_the_whole_error() {
        for (code, name, value) in [
            (S3ErrorCode::NoSuchKey, "etag", "\"abc\""),
            (S3ErrorCode::NoSuchKey, "last-modified", AT),
            (S3ErrorCode::NotModified, "content-range", "bytes */42"),
            (S3ErrorCode::NoSuchKey, "cache-control", "no-cache"),
            (S3ErrorCode::InvalidRange, "x-amz-version-id", VERSION),
            (S3ErrorCode::InvalidRange, "etag", "\"abc\""),
            (S3ErrorCode::NoSuchBucket, "x-amz-delete-marker", "true"),
            (S3ErrorCode::NoSuchVersion, "x-amz-delete-marker", "true"),
        ] {
            let mapped = with_headers(code.clone(), &[(HeaderName::from_static(name), value)]);

            assert_eq!(mapped.code(), &ErrorCode::INTERNAL_ERROR, "{code:?} {name}");
            assert_eq!(mapped.message(), UNWRITABLE_HEADER, "{code:?} {name}");
        }
    }

    #[test]
    fn an_unreadable_or_incomplete_fact_fails_the_whole_error() {
        let cases: [(S3ErrorCode, &[(&'static str, &'static str)]); 7] = [
            (S3ErrorCode::NotModified, &[("etag", "*")]),
            (S3ErrorCode::NotModified, &[("last-modified", "yesterday")]),
            (S3ErrorCode::InvalidRange, &[("content-range", "bytes 0-1/42")]),
            (S3ErrorCode::InvalidRange, &[("content-range", "bytes */-1")]),
            (S3ErrorCode::NoSuchKey, &[("x-amz-delete-marker", "false"), ("x-amz-version-id", VERSION)]),
            (S3ErrorCode::NoSuchKey, &[("x-amz-delete-marker", "true")]),
            (S3ErrorCode::NotModified, &[("etag", "\"abc\""), ("etag", "\"def\"")]),
        ];
        for (code, headers) in cases {
            let named: Vec<(HeaderName, &'static str)> = headers
                .iter()
                .map(|(name, value)| (HeaderName::from_static(name), *value))
                .collect();
            let mapped = with_headers(code.clone(), &named);

            assert_eq!(mapped.code(), &ErrorCode::INTERNAL_ERROR, "{code:?} {headers:?}");
        }
    }

    #[test]
    fn overlong_and_non_xml_error_messages_stay_admissible_to_gateway() {
        let long_ascii = S3Error::with_message(S3ErrorCode::InvalidArgument, "a".repeat(1500));
        let answer = answered(long_ascii).expect("overlong ASCII message must stay admissible");
        assert_eq!(answer.status(), StatusCode::BAD_REQUEST);
        assert_eq!(answer.code().expect("error code").as_str(), "InvalidArgument");
        let msg = answer.message().expect("error message");
        assert!(msg.len() <= MAX_GATEWAY_ERROR_MESSAGE_BYTES);
        assert!(msg.ends_with(TRUNCATED_MESSAGE_SUFFIX));

        let long_utf8 = S3Error::with_message(S3ErrorCode::InvalidArgument, "界".repeat(400));
        let answer = answered(long_utf8).expect("overlong UTF-8 message must truncate on char boundary");
        assert_eq!(answer.status(), StatusCode::BAD_REQUEST);
        assert_eq!(answer.code().expect("error code").as_str(), "InvalidArgument");
        assert!(answer.message().expect("error message").len() <= MAX_GATEWAY_ERROR_MESSAGE_BYTES);

        let with_controls = S3Error::with_message(S3ErrorCode::InvalidArgument, "bad\0path\x0Bwith\x1Fcontrols");
        let answer = answered(with_controls).expect("control characters must be sanitized for XML 1.0");
        assert_eq!(answer.status(), StatusCode::BAD_REQUEST);
        assert_eq!(answer.code().expect("error code").as_str(), "InvalidArgument");
        assert!(answer.message().expect("error message").chars().all(is_xml_1_0_char));

        let long_legacy = S3Error::with_message(S3ErrorCode::NoSuchKey, "k".repeat(1400));
        let answer = answered(long_legacy).expect("overlong legacy-shaped message must stay admissible");
        assert_eq!(answer.status(), StatusCode::NOT_FOUND);
        assert_eq!(answer.code().expect("error code").as_str(), "NoSuchKey");
        assert!(answer.message().expect("error message").len() <= MAX_GATEWAY_ERROR_MESSAGE_BYTES);
    }
}
