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

use http::{HeaderMap, HeaderValue, request};
use time::{OffsetDateTime, macros::format_description};
use tracing::warn;

use super::request_signature_v4::{
    SERVICE_TYPE_S3, SignResult, SignV4Error, get_scope, get_signature, get_signing_key, parse_header,
};
use rustfs_utils::hash::EMPTY_STRING_SHA256_HASH;

const STREAMING_SIGN_ALGORITHM: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
const STREAMING_SIGN_TRAILER_ALGORITHM: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";
const _STREAMING_PAYLOAD_HDR: &str = "AWS4-HMAC-SHA256-PAYLOAD";
const _STREAMING_TRAILER_HDR: &str = "AWS4-HMAC-SHA256-TRAILER";
const _PAYLOAD_CHUNK_SIZE: i64 = 64 * 1024;
const _CHUNK_SIGCONST_LEN: i64 = 17;
const _SIGNATURESTR_LEN: i64 = 64;
const _CRLF_LEN: i64 = 2;
const _TRAILER_KV_SEPARATOR: &str = ":";
const _TRAILER_SIGNATURE: &str = "x-amz-trailer-signature";

// static ignored_streaming_headers: LazyLock<HashMap<String, bool>> = LazyLock::new(|| {
//     let mut m = <HashMap<String, bool>>::new();
//     m.insert("authorization".to_string(), true);
//     m.insert("user-agent".to_string(), true);
//     m.insert("content-type".to_string(), true);
//     m
// });

fn _try_build_chunk_string_to_sign(
    t: OffsetDateTime,
    region: &str,
    previous_sig: &str,
    chunk_check_sum: &str,
) -> Result<String, SignV4Error> {
    let mut string_to_sign_parts = <Vec<String>>::new();
    string_to_sign_parts.push(_STREAMING_PAYLOAD_HDR.to_string());
    let format = format_description!("[year][month][day]T[hour][minute][second]Z");
    string_to_sign_parts.push(
        t.format(&format)
            .map_err(|err| SignV4Error::TimeFormat { reason: err.to_string() })?,
    );
    string_to_sign_parts.push(get_scope(region, t, SERVICE_TYPE_S3));
    string_to_sign_parts.push(previous_sig.to_string());
    string_to_sign_parts.push(EMPTY_STRING_SHA256_HASH.to_string());
    string_to_sign_parts.push(chunk_check_sum.to_string());
    Ok(string_to_sign_parts.join("\n"))
}

fn _try_build_chunk_signature(
    chunk_check_sum: &str,
    req_time: OffsetDateTime,
    region: &str,
    previous_signature: &str,
    secret_access_key: &str,
) -> Result<String, SignV4Error> {
    let chunk_string_to_sign = _try_build_chunk_string_to_sign(req_time, region, previous_signature, chunk_check_sum)?;
    let signing_key = get_signing_key(secret_access_key, region, req_time, SERVICE_TYPE_S3);
    Ok(get_signature(signing_key, &chunk_string_to_sign))
}

#[allow(clippy::too_many_arguments)]
fn streaming_sign_v4_inner<B>(
    req: &mut request::Request<B>,
    _access_key_id: &str,
    _secret_access_key: &str,
    session_token: &str,
    _region: &str,
    data_len: i64,
    req_time: OffsetDateTime,
    trailer: HeaderMap,
) -> SignResult<()> {
    let headers = req.headers_mut();

    let algorithm = if trailer.is_empty() {
        STREAMING_SIGN_ALGORITHM
    } else {
        STREAMING_SIGN_TRAILER_ALGORITHM
    };
    headers.append("X-Amz-Content-Sha256", parse_header("X-Amz-Content-Sha256", algorithm)?);
    if !trailer.is_empty() {
        for (k, _) in &trailer {
            let parsed = parse_header("X-Amz-Trailer", &k.as_str().to_lowercase())?;
            headers.append("X-Amz-Trailer", parsed);
        }
        headers.insert(http::header::TRANSFER_ENCODING, HeaderValue::from_static("aws-chunked"));
    }

    if !session_token.is_empty() {
        let token_value = parse_header("X-Amz-Security-Token", session_token)?;
        headers.insert("X-Amz-Security-Token", token_value);
    }

    let format = format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond]Z");
    let date_str = req_time
        .format(&format)
        .map_err(|err| SignV4Error::TimeFormat { reason: err.to_string() })?;
    let date_value = parse_header("X-Amz-Date", &date_str)?;
    headers.insert("X-Amz-Date", date_value);

    //req.content_length = 100；
    let decoded_len = parse_header("x-amz-decoded-content-length", &format!("{data_len:010}"))?;
    headers.insert("x-amz-decoded-content-length", decoded_len);

    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn try_streaming_sign_v4<B>(
    mut req: request::Request<B>,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    region: &str,
    data_len: i64,
    req_time: OffsetDateTime,
    trailer: HeaderMap,
) -> Result<request::Request<B>, SignV4Error> {
    streaming_sign_v4_inner(
        &mut req,
        access_key_id,
        secret_access_key,
        session_token,
        region,
        data_len,
        req_time,
        trailer,
    )?;
    Ok(req)
}

#[allow(clippy::too_many_arguments)]
pub fn streaming_sign_v4<B>(
    mut req: request::Request<B>,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    region: &str,
    data_len: i64,
    req_time: OffsetDateTime,
    trailer: HeaderMap,
) -> request::Request<B> {
    if let Err(error) = streaming_sign_v4_inner(
        &mut req,
        access_key_id,
        secret_access_key,
        session_token,
        region,
        data_len,
        req_time,
        trailer,
    ) {
        warn!(error = %error, "failed to sign streaming v4 request");
    }
    req
}
