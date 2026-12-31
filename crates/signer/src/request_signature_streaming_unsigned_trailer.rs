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

use http::{HeaderValue, request};
use time::{OffsetDateTime, macros::format_description};

pub fn streaming_unsigned_v4<B>(
    mut req: request::Request<B>,
    session_token: &str,
    _data_len: i64,
    req_time: OffsetDateTime,
) -> request::Request<B> {
    apply_unsigned_headers(req.headers_mut(), session_token, req_time);
    req
}

pub(super) fn apply_unsigned_headers(headers: &mut http::HeaderMap, session_token: &str, req_time: OffsetDateTime) {
    let chunked_value = HeaderValue::from_static("aws-chunked");
    headers.insert(http::header::TRANSFER_ENCODING, chunked_value);
    if !session_token.is_empty()
        && let Ok(token_value) = HeaderValue::from_str(session_token)
    {
        headers.insert("X-Amz-Security-Token", token_value);
    }

    let format = format_description!("[year][month][day]T[hour][minute][second]Z");
    if let Ok(date) = req_time.format(&format)
        && let Ok(date_value) = HeaderValue::from_str(&date)
    {
        headers.insert("X-Amz-Date", date_value);
    }
    //req.content_length = 100；
}

#[cfg(test)]
mod tests {
    use super::streaming_unsigned_v4;
    use http::request;
    use rustfs_s3_types::Body;
    use time::OffsetDateTime;
    use time::macros::datetime;

    #[test]
    fn streaming_unsigned_v4_uses_sigv4_amz_date_format() {
        let req = request::Request::builder()
            .method(http::Method::PUT)
            .uri("https://bucket.example.com/object")
            .body(Body::empty())
            .expect("request should build");

        let req = streaming_unsigned_v4(req, "", 0, datetime!(2013-05-24 01:02:03.456 UTC));

        assert_eq!(req.headers().get("X-Amz-Date"), Some(&http::HeaderValue::from_static("20130524T010203Z")));
    }

    #[test]
    fn streaming_unsigned_v4_skips_invalid_session_token_header() {
        let req = request::Request::builder()
            .method(http::Method::GET)
            .uri("https://bucket.example.com/object")
            .body(Body::empty())
            .expect("request should build");

        let req = streaming_unsigned_v4(req, "invalid\ntoken", 0, OffsetDateTime::UNIX_EPOCH);

        assert!(req.headers().get("X-Amz-Security-Token").is_none());
        assert_eq!(
            req.headers().get(http::header::TRANSFER_ENCODING),
            Some(&http::HeaderValue::from_static("aws-chunked"))
        );
        assert!(req.headers().get("X-Amz-Date").is_some());
    }
}
