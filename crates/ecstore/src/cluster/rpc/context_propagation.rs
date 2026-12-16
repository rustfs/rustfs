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

use http::{HeaderMap, HeaderValue, header::HeaderName};
use opentelemetry::{global, propagation::Injector, trace::TraceContextExt};
pub(crate) use rustfs_utils::http::headers::REQUEST_ID_HEADER;
use std::future::Future;
use std::sync::Arc;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

const REQUEST_ID_HEADER_NAME: HeaderName = HeaderName::from_static(REQUEST_ID_HEADER);
const TRACEPARENT_HEADER_NAME: HeaderName = HeaderName::from_static("traceparent");
const TRACESTATE_HEADER_NAME: HeaderName = HeaderName::from_static("tracestate");

tokio::task_local! {
    static PROPAGATED_REQUEST_ID: Option<Arc<str>>;
}

pub fn in_propagated_request_id<T>(request_id: Option<&Arc<str>>, operation: impl FnOnce() -> T) -> T {
    PROPAGATED_REQUEST_ID.sync_scope(request_id.cloned(), operation)
}

pub fn current_propagated_request_id() -> Option<Arc<str>> {
    PROPAGATED_REQUEST_ID.try_with(Clone::clone).ok().flatten()
}

pub fn with_captured_request_id<F>(future: F) -> impl Future<Output = F::Output>
where
    F: Future,
{
    let captured = current_propagated_request_id();
    async move {
        match captured {
            Some(request_id) => PROPAGATED_REQUEST_ID.scope(Some(request_id), future).await,
            None => future.await,
        }
    }
}

pub(crate) fn current_request_id_or_fallback(fallback: impl FnOnce() -> String) -> String {
    if let Ok(Some(id)) = PROPAGATED_REQUEST_ID.try_with(|opt| opt.as_deref().map(str::to_owned)) {
        return id;
    }
    fallback()
}

struct HttpHeaderInjector<'a> {
    headers: &'a mut HeaderMap,
}

impl Injector for HttpHeaderInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        let name = match key {
            "traceparent" => TRACEPARENT_HEADER_NAME,
            "tracestate" => TRACESTATE_HEADER_NAME,
            _ => match HeaderName::from_bytes(key.as_bytes()) {
                Ok(name) => name,
                Err(_) => return,
            },
        };
        let Ok(val) = HeaderValue::from_str(&value) else {
            return;
        };
        self.headers.insert(name, val);
    }
}

struct MetadataInjector<'a> {
    metadata: &'a mut tonic::metadata::MetadataMap,
}

impl Injector for MetadataInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        let meta_key = match key {
            "traceparent" => tonic::metadata::MetadataKey::from_static("traceparent"),
            "tracestate" => tonic::metadata::MetadataKey::from_static("tracestate"),
            _ => match tonic::metadata::MetadataKey::from_bytes(key.as_bytes()) {
                Ok(meta_key) => meta_key,
                Err(_) => return,
            },
        };
        let Ok(meta_value) = tonic::metadata::MetadataValue::try_from(value.as_str()) else {
            return;
        };
        self.metadata.insert(meta_key, meta_value);
    }
}

#[inline]
fn active_otel_context() -> opentelemetry::Context {
    let span = Span::current();
    if span.is_none() {
        opentelemetry::Context::new()
    } else {
        span.context()
    }
}

fn current_trace_id_bytes() -> Option<[u8; 16]> {
    let current_context = active_otel_context();
    let current_span = current_context.span();
    let span_context = current_span.span_context();
    span_context.is_valid().then(|| span_context.trace_id().to_bytes())
}

pub(crate) fn current_trace_id() -> Option<String> {
    let trace_bytes = current_trace_id_bytes()?;
    let mut hex_buf = [0u8; 32];
    let encoded = hex_simd::encode_as_str(&trace_bytes, hex_simd::Out::from_slice(&mut hex_buf), hex_simd::AsciiCase::Lower);
    Some(encoded.to_owned())
}

fn with_propagated_request_id<R>(mut f: impl FnMut(&str) -> R) -> R {
    if let Ok(Some(result)) = PROPAGATED_REQUEST_ID.try_with(|opt| opt.as_deref().map(&mut f)) {
        return result;
    }
    if let Some(trace_bytes) = current_trace_id_bytes() {
        let mut buf = [0u8; 38];
        buf[..6].copy_from_slice(b"trace-");
        let _ = hex_simd::encode(&trace_bytes, hex_simd::Out::from_slice(&mut buf[6..]), hex_simd::AsciiCase::Lower);
        if let Ok(trace_id) = std::str::from_utf8(&buf) {
            return f(trace_id);
        }
    }
    let mut buf = [0u8; 12];
    buf[..4].copy_from_slice(b"req-");
    let uuid_bytes = uuid::Uuid::new_v4();
    let _ = hex_simd::encode(
        &uuid_bytes.as_bytes()[..4],
        hex_simd::Out::from_slice(&mut buf[4..]),
        hex_simd::AsciiCase::Lower,
    );
    f(std::str::from_utf8(&buf).unwrap_or("req-00000000"))
}

pub(crate) fn propagated_request_id() -> String {
    with_propagated_request_id(str::to_owned)
}

pub(crate) fn inject_trace_context_into_http_headers(headers: &mut HeaderMap) {
    let current_context = active_otel_context();
    global::get_text_map_propagator(|propagator| {
        let mut injector = HttpHeaderInjector { headers };
        propagator.inject_context(&current_context, &mut injector);
    });
}

pub(crate) fn inject_request_id_into_http_headers(headers: &mut HeaderMap) {
    if headers.contains_key(&REQUEST_ID_HEADER_NAME) {
        return;
    }
    if let Ok(value) = with_propagated_request_id(HeaderValue::from_str) {
        headers.insert(REQUEST_ID_HEADER_NAME, value);
    }
}

pub(crate) fn inject_trace_context_into_metadata(metadata: &mut tonic::metadata::MetadataMap) {
    let current_context = active_otel_context();
    global::get_text_map_propagator(|propagator| {
        let mut injector = MetadataInjector { metadata };
        propagator.inject_context(&current_context, &mut injector);
    });
}

pub(crate) fn inject_request_id_into_metadata(metadata: &mut tonic::metadata::MetadataMap) {
    let request_id_key = tonic::metadata::MetadataKey::from_static(REQUEST_ID_HEADER);
    if metadata.contains_key(&request_id_key) {
        return;
    }
    let Ok(value) = with_propagated_request_id(|id| id.parse::<tonic::metadata::MetadataValue<_>>()) else {
        return;
    };
    metadata.insert(request_id_key, value);
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::{SpanContext, TraceContextExt, TraceFlags, TraceId, TraceState, TracerProvider as _};
    use opentelemetry_sdk::trace::SdkTracerProvider;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    use tracing_subscriber::{Registry, layer::SubscriberExt};

    fn with_trace_parent<F>(trace_id_hex: &str, f: F)
    where
        F: FnOnce(),
    {
        let provider = SdkTracerProvider::builder().build();
        let tracer = provider.tracer("context-propagation-tests");
        let subscriber = Registry::default().with(tracing_opentelemetry::layer().with_tracer(tracer));

        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("context-propagation-test-span");

            let trace_id = TraceId::from_hex(trace_id_hex).expect("trace id should be valid hex");
            let span_id = opentelemetry::trace::SpanId::from_hex("0102030405060708").expect("span id should be valid hex");
            let parent = SpanContext::new(trace_id, span_id, TraceFlags::SAMPLED, true, TraceState::default());
            span.set_parent(opentelemetry::Context::new().with_remote_span_context(parent))
                .expect("failed to set parent context");
            let _guard = span.enter();

            f();
        });
        let _ = provider.shutdown();
    }

    #[test]
    fn test_inject_request_id_into_http_headers_preserves_existing_value() {
        let mut headers = HeaderMap::new();
        headers.insert(REQUEST_ID_HEADER, HeaderValue::from_static("req-upstream-123"));

        with_trace_parent("0123456789abcdef0123456789abcdef", || {
            inject_request_id_into_http_headers(&mut headers);
        });

        assert_eq!(headers.get(REQUEST_ID_HEADER).and_then(|v| v.to_str().ok()), Some("req-upstream-123"));
    }

    #[tokio::test]
    async fn test_propagated_request_id_prefers_scoped_s3_request_id_across_spawns() {
        let s3_req_id: Arc<str> = Arc::from("s3-req-3390-abcd");
        let (hdr_id, spawned_id) = in_propagated_request_id(Some(&s3_req_id), || {
            let mut headers = HeaderMap::new();
            inject_request_id_into_http_headers(&mut headers);
            let hdr_id = headers
                .get(REQUEST_ID_HEADER)
                .and_then(|v| v.to_str().ok())
                .map(ToOwned::to_owned);
            let handle = tokio::spawn(with_captured_request_id(async { propagated_request_id() }));
            (hdr_id, handle)
        });
        assert_eq!(hdr_id.as_deref(), Some("s3-req-3390-abcd"));
        assert_eq!(spawned_id.await.expect("spawned task"), "s3-req-3390-abcd");
    }

    #[test]
    fn test_inject_request_id_into_http_headers_uses_trace_id_when_missing() {
        let trace_id = "abcdefabcdefabcdefabcdefabcdefab";
        let mut headers = HeaderMap::new();

        with_trace_parent(trace_id, || {
            inject_request_id_into_http_headers(&mut headers);
        });

        assert_eq!(
            headers.get(REQUEST_ID_HEADER).and_then(|v| v.to_str().ok()),
            Some(format!("trace-{trace_id}").as_str())
        );
    }

    #[test]
    fn test_inject_request_id_into_metadata_preserves_existing_value() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        metadata.insert(
            tonic::metadata::MetadataKey::from_static(REQUEST_ID_HEADER),
            tonic::metadata::MetadataValue::from_static("req-upstream-456"),
        );

        with_trace_parent("fedcba9876543210fedcba9876543210", || {
            inject_request_id_into_metadata(&mut metadata);
        });

        assert_eq!(metadata.get(REQUEST_ID_HEADER).and_then(|v| v.to_str().ok()), Some("req-upstream-456"));
    }

    #[test]
    fn test_inject_request_id_into_metadata_uses_trace_id_when_missing() {
        let trace_id = "1234567890abcdef1234567890abcdef";
        let mut metadata = tonic::metadata::MetadataMap::new();

        with_trace_parent(trace_id, || {
            inject_request_id_into_metadata(&mut metadata);
        });

        assert_eq!(
            metadata.get(REQUEST_ID_HEADER).and_then(|v| v.to_str().ok()),
            Some(format!("trace-{trace_id}").as_str())
        );
    }

    #[test]
    fn test_inject_request_id_into_http_headers_uses_req_fallback_when_trace_missing() {
        let mut headers = HeaderMap::new();
        inject_request_id_into_http_headers(&mut headers);

        let request_id = headers
            .get(REQUEST_ID_HEADER)
            .and_then(|v| v.to_str().ok())
            .expect("request id should be injected");
        assert!(request_id.starts_with("req-"), "expected req- fallback, got: {request_id}");
    }

    #[test]
    fn test_inject_request_id_into_metadata_uses_req_fallback_when_trace_missing() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        inject_request_id_into_metadata(&mut metadata);

        let request_id = metadata
            .get(REQUEST_ID_HEADER)
            .and_then(|v| v.to_str().ok())
            .expect("request id should be injected");
        assert!(request_id.starts_with("req-"), "expected req- fallback, got: {request_id}");
    }

    #[test]
    fn test_trace_context_injectors_handle_active_span_and_ignore_detached_thread_local_context() {
        use opentelemetry::global;
        use opentelemetry_sdk::propagation::TraceContextPropagator;

        global::set_text_map_propagator(TraceContextPropagator::new());
        let trace_id_hex = "0123456789abcdef0123456789abcdef";

        // Without an active tracing Span, even a thread-local OTel Context must not leak into outbound headers.
        let orphan_ctx = opentelemetry::Context::new().with_remote_span_context(SpanContext::new(
            TraceId::from_hex(trace_id_hex).expect("trace id"),
            opentelemetry::trace::SpanId::from_hex("0102030405060708").expect("span id"),
            TraceFlags::SAMPLED,
            true,
            TraceState::from_key_value([("vendor", "rustfs")]).expect("tracestate"),
        ));
        let _guard = orphan_ctx.attach();
        let mut empty_headers = HeaderMap::new();
        inject_trace_context_into_http_headers(&mut empty_headers);
        assert!(!empty_headers.contains_key(&TRACEPARENT_HEADER_NAME));
        drop(_guard);

        // With an active tracing Span, both HTTP and gRPC injectors emit traceparent.
        with_trace_parent(trace_id_hex, || {
            let mut headers = HeaderMap::new();
            inject_trace_context_into_http_headers(&mut headers);
            let tp = headers
                .get(&TRACEPARENT_HEADER_NAME)
                .and_then(|v| v.to_str().ok())
                .expect("http traceparent");
            assert!(tp.contains(trace_id_hex));

            let mut metadata = tonic::metadata::MetadataMap::new();
            inject_trace_context_into_metadata(&mut metadata);
            let meta_tp = metadata
                .get("traceparent")
                .and_then(|v| v.to_str().ok())
                .expect("grpc traceparent");
            assert!(meta_tp.contains(trace_id_hex));
        });
    }
}
