// Copyright 2026 RustFS Team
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

//! Native GetObject fields and response facts shared by its two protocol edges.
//! The use case owns reading and completion; these carriers preserve raw names,
//! stored ETags, and the existing in-memory body owner until an edge encodes them.

use super::head::ResponseEtag;
use bytes::Bytes;
use futures::Stream;
use rustfs_gateway_stream::{BoxPayloadStream, PayloadCaps, PayloadRead, PayloadStream, StreamError, TrailingHeaders};
use rustfs_gateway_types::{ByteRange, Timestamp, TimestampFormat, dto};
use std::pin::Pin;
use std::task::{Context, Poll};
use time::OffsetDateTime;

/// The legacy edge must not validate names before the use case's existing checks.
/// No Debug implementation: the customer key is bearer material.
pub(crate) struct GetObjectFields {
    pub(crate) bucket: String,
    pub(crate) key: String,
    pub(crate) version_id: Option<String>,
    pub(crate) part_number: Option<i32>,
    pub(crate) range: Option<ByteRange>,
    pub(crate) sse_customer_key: Option<String>,
    pub(crate) sse_customer_key_md5: Option<String>,
}

impl From<dto::GetObjectInput> for GetObjectFields {
    fn from(input: dto::GetObjectInput) -> Self {
        use rustfs_gateway_types::RangeParse;
        Self {
            bucket: input.bucket.as_str().to_owned(),
            key: input.key.as_str().to_owned(),
            version_id: input.version_id,
            part_number: input.part_number,
            range: input.range.and_then(|range| match RangeParse::parse(range.as_str()) {
                RangeParse::One(range) => Some(range),
                _ => None,
            }),
            sse_customer_key: input.sse_customer_key.map(|key| key.expose_secret().to_owned()),
            sse_customer_key_md5: input.sse_customer_key_md5,
        }
    }
}

impl GetObjectFields {
    /// The conditional-read wire format permits a wildcard, a quoted tag, or a bare S3 tag.
    pub(crate) fn valid_etag_condition(value: &[u8]) -> bool {
        match value {
            b"*" => true,
            [b'"', tag @ .., b'"'] | [b'W', b'/', b'"', tag @ .., b'"'] => tag.iter().all(|b| matches!(*b, b'\t' | b' '..=b'~')),
            bare => !bare.is_empty() && bare.iter().all(|b| b.is_ascii_alphanumeric() || *b == b'-'),
        }
    }

    pub(crate) fn valid_date_condition(value: &str) -> bool {
        time::PrimitiveDateTime::parse(value, super::RFC1123).is_ok()
    }

    /// Object Lambda and website reads accept the historical single-range wire grammar.
    pub(crate) fn parse_range(value: &str) -> Option<ByteRange> {
        use rustfs_gateway_types::RangeParse;
        let spec = value.strip_prefix("bytes=")?;
        if !spec.bytes().all(|b| b.is_ascii_digit() || b == b'-') {
            return None;
        }
        if spec == "-" {
            // An omitted suffix length historically selects a zero-length suffix.
            return Some(ByteRange::Suffix { length: 0 });
        }
        let RangeParse::One(range) = RangeParse::parse(value) else {
            return None;
        };
        match range {
            ByteRange::From { first } if first > i64::MAX as u64 => None,
            ByteRange::FromTo { last, .. } if last > i64::MAX as u64 => None,
            _ => Some(range),
        }
    }
}

/// Whether an `If-Range` validator still describes the representation a ranged read would serve.
///
/// Live S3 accepts a quoted entity tag — a `W/` prefix is ignored and the opaque value compared —
/// or an HTTP-date in the IMF-fixdate, RFC 850 or asctime form. Anything else, including `*`, an
/// unquoted tag, a malformed date and an empty value, drops the range so the whole object is
/// served: a range answered from a representation the client did not hold is a spliced download.
pub(crate) fn if_range_matches(value: &str, etag: Option<&str>, last_modified: Option<OffsetDateTime>) -> bool {
    let value = value.trim();
    if let Some(requested) = quoted_entity_tag(value) {
        return etag.is_some_and(|etag| opaque_etag(etag) == requested);
    }
    let Ok(bound) = Timestamp::parse(value, TimestampFormat::HttpDate) else {
        return false;
    };
    last_modified.is_some_and(|modified| modified.unix_timestamp() <= bound.secs())
}

/// The opaque value of a quoted entity tag, with an optional weak prefix ignored.
fn quoted_entity_tag(value: &str) -> Option<&str> {
    let tag = value.strip_prefix("W/\"").or_else(|| value.strip_prefix('"'))?;
    tag.strip_suffix('"')
}

/// The opaque value of an object's entity tag, with an optional weak prefix and the quotes removed.
fn opaque_etag(etag: &str) -> &str {
    let etag = etag.strip_prefix("W/").unwrap_or(etag);
    etag.strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .unwrap_or(etag)
}

/// Body and ETag retain their native representation until the final edge.
#[derive(Debug, Default)]
pub(crate) struct GetObjectOutputFacts {
    pub(crate) dto: dto::GetObjectOutput,
    pub(crate) etag: Option<ResponseEtag>,
    pub(crate) body: Option<GetObjectBody>,
}

impl GetObjectOutputFacts {
    pub(crate) fn range_status(&self) -> Option<http::StatusCode> {
        self.dto.content_range.as_ref().map(|_| http::StatusCode::PARTIAL_CONTENT)
    }
}

/// Preserve the once-body's owner instead of hiding it inside a stream adapter.
pub(crate) enum GetObjectBody {
    Bytes(Bytes),
    Stream(BoxPayloadStream),
}

impl std::fmt::Debug for GetObjectBody {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let length = match self {
            Self::Bytes(bytes) => Some(bytes.len() as u64),
            Self::Stream(stream) => stream.len_hint(),
        };
        formatter
            .debug_struct("GetObjectBody")
            .field("length", &length)
            .finish_non_exhaustive()
    }
}

impl GetObjectBody {
    pub(super) fn stream<S, E>(stream: S) -> Self
    where
        S: Stream<Item = Result<Bytes, E>> + Send + 'static,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        Self::Stream(Box::pin(GetPayload {
            stream: Box::pin(stream),
        }))
    }
}

struct GetPayload<S> {
    stream: Pin<Box<S>>,
}

impl<S, E> PayloadStream for GetPayload<S>
where
    S: Stream<Item = Result<Bytes, E>> + Send,
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    fn poll_read(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Result<PayloadRead, StreamError>> {
        poll_stream(self.get_mut().stream.as_mut(), context)
    }

    fn caps(&self) -> PayloadCaps {
        PayloadCaps::PUSH
    }

    fn len_hint(&self) -> Option<u64> {
        None
    }
}

pub(super) fn poll_stream<S, E>(stream: Pin<&mut S>, context: &mut Context<'_>) -> Poll<Result<PayloadRead, StreamError>>
where
    S: Stream<Item = Result<Bytes, E>>,
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    match std::task::ready!(stream.poll_next(context)) {
        Some(Ok(bytes)) => Poll::Ready(Ok(PayloadRead::Chunk(bytes))),
        Some(Err(error)) => Poll::Ready(Err(StreamError::upstream(error.into()))),
        None => Poll::Ready(Ok(PayloadRead::Eof {
            trailers: TrailingHeaders::empty(),
        })),
    }
}

#[cfg(test)]
mod tests {
    use super::if_range_matches;
    use time::OffsetDateTime;

    fn modified() -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("fixed timestamp")
    }

    #[test]
    fn if_range_compares_the_opaque_entity_tag() {
        let etag = Some("\"abc123\"");
        assert!(if_range_matches("\"abc123\"", etag, None));
        assert!(if_range_matches("W/\"abc123\"", etag, None), "a weak prefix is ignored");
        assert!(!if_range_matches("\"other\"", etag, None));
        assert!(!if_range_matches("\"abc123\"", None, None), "no entity tag to match");
    }

    #[test]
    fn if_range_accepts_all_three_http_date_forms() {
        let last_modified = Some(modified());
        assert!(if_range_matches("Tue, 14 Nov 2023 22:13:20 GMT", None, last_modified));
        assert!(if_range_matches("Tuesday, 14-Nov-23 22:13:20 GMT", None, last_modified));
        assert!(if_range_matches("Tue Nov 14 22:13:20 2023", None, last_modified));
        assert!(
            if_range_matches("Tue, 14 Nov 2023 23:13:20 GMT", None, last_modified),
            "a future date matches"
        );
        assert!(
            !if_range_matches("Tue, 14 Nov 2023 21:13:20 GMT", None, last_modified),
            "an older date drops the range"
        );
    }

    #[test]
    fn if_range_drops_the_range_for_unreadable_validators() {
        let etag = Some("\"abc123\"");
        let last_modified = Some(modified());
        for value in ["", " ", "*", "abc123", "\"abc123", "not-a-date", "W/abc123"] {
            assert!(!if_range_matches(value, etag, last_modified), "{value:?} must not match");
        }
        assert!(
            !if_range_matches("Tue, 14 Nov 2023 22:13:20 GMT", None, None),
            "no Last-Modified to match"
        );
    }
}
