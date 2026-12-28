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

use http::HeaderMap;
use http::Uri;
use http::request;
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;
use time::{OffsetDateTime, macros::format_description};
use tracing::warn;

use super::constants::UNSIGNED_PAYLOAD;
use super::request_signature_streaming_unsigned_trailer::streaming_unsigned_v4;
use super::utils::{HostAddrError, sign_v4_trim_all, try_get_host_addr};
use rustfs_utils::crypto::{hex, hex_sha256, hmac_sha256};

const SIGNING_KEY_CACHE_CAPACITY: usize = 1024;
type SigningKeyCacheKey = ([u8; 32], String, [u8; 8], String);

// Keep the cache bounded and avoid retaining raw secret access keys.
static SIGNING_KEY_CACHE: LazyLock<std::sync::Mutex<HashMap<SigningKeyCacheKey, [u8; 32]>>> =
    LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

pub const SIGN_V4_ALGORITHM: &str = "AWS4-HMAC-SHA256";
pub const SERVICE_TYPE_S3: &str = "s3";
pub const SERVICE_TYPE_STS: &str = "sts";

#[derive(Debug, thiserror::Error)]
pub enum SignV4Error {
    #[error("invalid UTF-8 header value for `{name}`")]
    InvalidHeaderValue { name: String },
    #[error("failed to format signing timestamp: {reason}")]
    TimeFormat { reason: String },
    #[error("failed to build signing timestamp: {reason}")]
    TimeComponent { reason: String },
    #[error("failed to encode query parameters: {reason}")]
    QueryEncode { reason: String },
    #[error("failed to parse uri: {reason}")]
    InvalidUri { reason: String },
    #[error("failed to build uri from parts: {reason}")]
    InvalidUriParts { reason: String },
    #[error("failed to convert canonical headers to UTF-8: {reason}")]
    CanonicalUtf8 { reason: String },
    #[error("failed to parse header value for `{name}`: {reason}")]
    HeaderValueParse { name: String, reason: String },
}

pub type SignResult<T> = std::result::Result<T, SignV4Error>;

#[derive(Debug)]
struct SignFailure<B> {
    request: request::Request<B>,
    error: SignV4Error,
}

type SignOutcome<B> = std::result::Result<request::Request<B>, Box<SignFailure<B>>>;

static V4_IGNORED_HEADERS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    let mut s = HashSet::new();
    s.insert("accept-encoding");
    s.insert("authorization");
    s.insert("user-agent");
    s
});

fn fail<B>(request: request::Request<B>, error: SignV4Error) -> SignOutcome<B> {
    Err(Box::new(SignFailure { request, error }))
}

#[inline]
fn format_yyyymmdd_bytes(t: OffsetDateTime) -> [u8; 8] {
    let year = t.year().unsigned_abs();
    let month = u8::from(t.month());
    let day = t.day();
    [
        b'0' + ((year / 1000) % 10) as u8,
        b'0' + ((year / 100) % 10) as u8,
        b'0' + ((year / 10) % 10) as u8,
        b'0' + (year % 10) as u8,
        b'0' + (month / 10) % 10,
        b'0' + month % 10,
        b'0' + (day / 10) % 10,
        b'0' + day % 10,
    ]
}

#[cfg(test)]
fn format_yyyymmdd(t: OffsetDateTime) -> String {
    String::from_utf8(format_yyyymmdd_bytes(t).to_vec()).expect("ASCII date digits are valid UTF-8")
}

fn format_amz_datetime(t: OffsetDateTime) -> SignResult<String> {
    let format = format_description!("[year][month][day]T[hour][minute][second]Z");
    t.format(&format)
        .map_err(|err| SignV4Error::TimeFormat { reason: err.to_string() })
}

/// Returns the lowercase SHA-256 digest for the SigV4 `x-amz-content-sha256` header.
/// Pass the exact bytes that will be sent as the request body.
pub fn payload_sha256(body: &[u8]) -> String {
    hex_sha256(body, str::to_owned)
}

pub fn get_signing_key(secret: &str, loc: &str, t: OffsetDateTime, service_type: &str) -> [u8; 32] {
    let date_bytes = format_yyyymmdd_bytes(t);
    let cache_key = (
        hmac_sha256(b"rustfs-signing-key-cache", secret),
        loc.to_string(),
        date_bytes,
        service_type.to_string(),
    );

    // Check cache first
    if let Ok(cache) = SIGNING_KEY_CACHE.lock()
        && let Some(&key) = cache.get(&cache_key)
    {
        return key;
    }

    // Cache miss: compute signing key
    let mut s = String::with_capacity(4 + secret.len());
    s.push_str("AWS4");
    s.push_str(secret);
    let date = hmac_sha256(s.as_bytes(), date_bytes);
    let location = hmac_sha256(date, loc);
    let service = hmac_sha256(location, service_type);
    let signing_key = hmac_sha256(service, "aws4_request");

    if let Ok(mut cache) = SIGNING_KEY_CACHE.lock() {
        if cache.len() >= SIGNING_KEY_CACHE_CAPACITY
            && !cache.contains_key(&cache_key)
            && let Some(evicted_key) = cache.keys().next().cloned()
        {
            cache.remove(&evicted_key);
        }
        cache.insert(cache_key, signing_key);
    }

    signing_key
}

pub fn get_signature(signing_key: [u8; 32], string_to_sign: &str) -> String {
    hex(hmac_sha256(signing_key, string_to_sign))
}

pub fn get_scope(location: &str, t: OffsetDateTime, service_type: &str) -> String {
    let date_bytes = format_yyyymmdd_bytes(t);
    let date_str = std::str::from_utf8(&date_bytes).expect("ASCII date digits are valid UTF-8");
    let mut ans = String::with_capacity(8 + 1 + location.len() + 1 + service_type.len() + "/aws4_request".len());
    ans.push_str(date_str);
    ans.push('/');
    ans.push_str(location);
    ans.push('/');
    ans.push_str(service_type);
    ans.push_str("/aws4_request");
    ans
}

fn get_credential(access_key_id: &str, location: &str, t: OffsetDateTime, service_type: &str) -> String {
    let date_bytes = format_yyyymmdd_bytes(t);
    let date_str = std::str::from_utf8(&date_bytes).expect("ASCII date digits are valid UTF-8");
    let mut s =
        String::with_capacity(access_key_id.len() + 1 + 8 + 1 + location.len() + 1 + service_type.len() + "/aws4_request".len());
    s.push_str(access_key_id);
    s.push('/');
    s.push_str(date_str);
    s.push('/');
    s.push_str(location);
    s.push('/');
    s.push_str(service_type);
    s.push_str("/aws4_request");
    s
}

fn try_get_hashed_payload<B>(req: &request::Request<B>) -> SignResult<String> {
    let headers = req.headers();
    let mut hashed_payload = "";
    if let Some(payload) = headers.get("X-Amz-Content-Sha256") {
        hashed_payload = payload.to_str().map_err(|_| SignV4Error::InvalidHeaderValue {
            name: "x-amz-content-sha256".to_string(),
        })?;
    }
    if hashed_payload.is_empty() {
        hashed_payload = UNSIGNED_PAYLOAD;
    }
    Ok(hashed_payload.to_string())
}

/// The headers signed here carry credential material (`x-amz-security-token`, SSE-C keys),
/// so neither the names nor the values may be written to any log sink.
fn try_get_canonical_headers<B>(req: &request::Request<B>, ignored_headers: &HashSet<&'static str>) -> SignResult<String> {
    let req_headers = req.headers();
    let mut headers = Vec::<String>::with_capacity(req_headers.keys_len() + 1);
    let mut vals = HashMap::<String, Vec<String>>::with_capacity(req_headers.keys_len());
    for k in req_headers.keys() {
        if ignored_headers.contains(k.as_str()) {
            continue;
        }
        let key_lower = k.as_str().to_lowercase();
        let vv = req_headers
            .get_all(k)
            .iter()
            .map(|e| {
                let value =
                    std::str::from_utf8(e.as_bytes()).map_err(|_| SignV4Error::InvalidHeaderValue { name: key_lower.clone() })?;
                if value.chars().any(|ch| !ch.is_ascii() && ch.is_whitespace()) {
                    return Err(SignV4Error::InvalidHeaderValue { name: key_lower.clone() });
                }
                Ok(value.to_string())
            })
            .collect::<SignResult<Vec<String>>>()?;
        headers.push(key_lower.clone());
        vals.insert(key_lower, vv);
    }
    if !vals.contains_key("host") {
        headers.push("host".to_string());
    }
    headers.sort();

    let mut buf = String::with_capacity(headers.len() * 32);
    for k in headers {
        buf.push_str(&k);
        buf.push(':');
        let k: &str = &k;
        match k {
            "host" => {
                let host_addr = try_get_host_addr(req).map_err(|err| match err {
                    HostAddrError::InvalidHostHeader => SignV4Error::InvalidHeaderValue {
                        name: "host".to_string(),
                    },
                    HostAddrError::MissingUriHost => SignV4Error::InvalidUri {
                        reason: "request uri has no host".to_string(),
                    },
                })?;
                buf.push_str(&host_addr);
                buf.push('\n');
            }
            _ => {
                let Some(values) = vals.get(k) else {
                    continue;
                };
                for (idx, v) in values.iter().enumerate() {
                    if idx > 0 {
                        buf.push(',');
                    }
                    buf.push_str(&sign_v4_trim_all(v));
                }
                buf.push('\n');
            }
        }
    }
    Ok(buf)
}

fn header_exists(key: &str, headers: &[String]) -> bool {
    for k in headers {
        if k == key {
            return true;
        }
    }
    false
}

fn get_signed_headers<B>(req: &request::Request<B>, ignored_headers: &HashSet<&'static str>) -> String {
    let mut headers = Vec::<String>::new();
    let headers_ref = req.headers();
    for (k, _) in headers_ref {
        if ignored_headers.contains(k.as_str()) {
            continue;
        }
        headers.push(k.as_str().to_lowercase());
    }
    if !header_exists("host", &headers) {
        headers.push("host".to_string());
    }
    headers.sort();
    headers.join(";")
}

fn try_get_canonical_request<B>(
    req: &request::Request<B>,
    ignored_headers: &HashSet<&'static str>,
    hashed_payload: &str,
) -> SignResult<String> {
    let mut canonical_query_string = String::new();
    if let Some(q) = req.uri().query() {
        // Parse query string into key-value pairs (zero-copy slices)
        let mut query_params: Vec<(&str, &str)> = Vec::new();
        if !q.is_empty() {
            for param in q.split('&') {
                if let Some((key, value)) = param.split_once('=') {
                    query_params.push((key, value));
                } else {
                    query_params.push((param, ""));
                }
            }
        }

        // Sort by key name
        query_params.sort_by(|a, b| a.0.cmp(b.0));

        // Build canonical query string with push_str (no intermediate allocations)
        for (i, (k, v)) in query_params.iter().enumerate() {
            if i > 0 {
                canonical_query_string.push('&');
            }
            canonical_query_string.push_str(k);
            canonical_query_string.push('=');
            canonical_query_string.push_str(v);
        }
        canonical_query_string = canonical_query_string.replace("+", "%20");
    }

    // Build canonical request with a single allocation
    let mut canonical_request = String::with_capacity(256);
    canonical_request.push_str(req.method().as_str());
    canonical_request.push('\n');
    canonical_request.push_str(req.uri().path());
    canonical_request.push('\n');
    canonical_request.push_str(&canonical_query_string);
    canonical_request.push('\n');
    canonical_request.push_str(&try_get_canonical_headers(req, ignored_headers)?);
    canonical_request.push('\n');
    canonical_request.push_str(&get_signed_headers(req, ignored_headers));
    canonical_request.push('\n');
    canonical_request.push_str(hashed_payload);
    Ok(canonical_request)
}

fn try_get_string_to_sign_v4(
    t: OffsetDateTime,
    location: &str,
    canonical_request: &str,
    service_type: &str,
) -> SignResult<String> {
    let mut string_to_sign = SIGN_V4_ALGORITHM.to_string();
    string_to_sign.push('\n');
    string_to_sign.push_str(format_amz_datetime(t)?.as_str());
    string_to_sign.push('\n');
    string_to_sign.push_str(&get_scope(location, t, service_type));
    string_to_sign.push('\n');
    string_to_sign.push_str(&hex_sha256(canonical_request.as_bytes(), |s| s.to_string()));
    Ok(string_to_sign)
}

fn pre_sign_v4_inner<B>(
    req: request::Request<B>,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    location: &str,
    expires: i64,
    t: OffsetDateTime,
) -> SignOutcome<B> {
    if access_key_id.is_empty() || secret_access_key.is_empty() {
        return Ok(req);
    }

    let credential = get_credential(access_key_id, location, t, SERVICE_TYPE_S3);
    let signed_headers = get_signed_headers(&req, &V4_IGNORED_HEADERS);

    let mut query = <Vec<(String, String)>>::new();
    if let Some(q) = req.uri().query() {
        let result = serde_urlencoded::from_str::<Vec<(String, String)>>(q);
        query = result.unwrap_or_default();
    }
    query.push(("X-Amz-Algorithm".to_string(), SIGN_V4_ALGORITHM.to_string()));
    let amz_date = match format_amz_datetime(t) {
        Ok(value) => value,
        Err(err) => return fail(req, err),
    };
    query.push(("X-Amz-Date".to_string(), amz_date));
    query.push(("X-Amz-Expires".to_string(), format!("{expires:010}")));
    query.push(("X-Amz-SignedHeaders".to_string(), signed_headers));
    query.push(("X-Amz-Credential".to_string(), credential));
    if !session_token.is_empty() {
        query.push(("X-Amz-Security-Token".to_string(), session_token.to_string()));
    }

    let uri = req.uri().clone();
    let mut parts = req.uri().clone().into_parts();
    let query_str = match serde_urlencoded::to_string(&query) {
        Ok(value) => value,
        Err(err) => {
            return fail(req, SignV4Error::QueryEncode { reason: err.to_string() });
        }
    };
    parts.path_and_query = Some(match format!("{}?{}", uri.path(), query_str).parse() {
        Ok(value) => value,
        Err(err) => {
            return fail(req, SignV4Error::InvalidUri { reason: err.to_string() });
        }
    });
    let mut req = req;
    *req.uri_mut() = match Uri::from_parts(parts) {
        Ok(value) => value,
        Err(err) => {
            return fail(req, SignV4Error::InvalidUriParts { reason: err.to_string() });
        }
    };

    let hashed_payload = match try_get_hashed_payload(&req) {
        Ok(value) => value,
        Err(err) => return fail(req, err),
    };
    let canonical_request = match try_get_canonical_request(&req, &V4_IGNORED_HEADERS, &hashed_payload) {
        Ok(value) => value,
        Err(err) => return fail(req, err),
    };
    let string_to_sign = match try_get_string_to_sign_v4(t, location, &canonical_request, SERVICE_TYPE_S3) {
        Ok(value) => value,
        Err(err) => return fail(req, err),
    };
    //println!("canonical_request: \n{}\n", canonical_request);
    //println!("string_to_sign: \n{}\n", string_to_sign);
    let signing_key = get_signing_key(secret_access_key, location, t, SERVICE_TYPE_S3);
    let signature = get_signature(signing_key, &string_to_sign);

    let uri = req.uri().clone();
    let mut parts = req.uri().clone().into_parts();
    let query_str = match serde_urlencoded::to_string(&query) {
        Ok(value) => value,
        Err(err) => {
            return fail(req, SignV4Error::QueryEncode { reason: err.to_string() });
        }
    };
    parts.path_and_query = Some(match format!("{}?{}&X-Amz-Signature={}", uri.path(), query_str, signature).parse() {
        Ok(value) => value,
        Err(err) => {
            return fail(req, SignV4Error::InvalidUri { reason: err.to_string() });
        }
    });

    *req.uri_mut() = match Uri::from_parts(parts) {
        Ok(value) => value,
        Err(err) => {
            return fail(req, SignV4Error::InvalidUriParts { reason: err.to_string() });
        }
    };

    Ok(req)
}

pub fn try_pre_sign_v4<B>(
    req: request::Request<B>,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    location: &str,
    expires: i64,
    t: OffsetDateTime,
) -> SignResult<request::Request<B>> {
    pre_sign_v4_inner(req, access_key_id, secret_access_key, session_token, location, expires, t).map_err(|f| f.error)
}

pub fn pre_sign_v4<B>(
    req: request::Request<B>,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    location: &str,
    expires: i64,
    t: OffsetDateTime,
) -> request::Request<B> {
    match pre_sign_v4_inner(req, access_key_id, secret_access_key, session_token, location, expires, t) {
        Ok(request) => request,
        Err(failure) => {
            warn!(error = %failure.error, "failed to presign v4 request");
            failure.request
        }
    }
}

fn _post_pre_sign_signature_v4(policy_base64: &str, t: OffsetDateTime, secret_access_key: &str, location: &str) -> String {
    let signing_key = get_signing_key(secret_access_key, location, t, SERVICE_TYPE_S3);

    get_signature(signing_key, policy_base64)
}

fn _sign_v4_sts<B>(
    req: request::Request<B>,
    access_key_id: &str,
    secret_access_key: &str,
    location: &str,
) -> request::Request<B> {
    match sign_v4_inner(req, 0, access_key_id, secret_access_key, "", location, SERVICE_TYPE_STS, HeaderMap::new()) {
        Ok(request) => request,
        Err(failure) => {
            warn!(error = %failure.error, "failed to sign v4 sts request");
            failure.request
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn sign_v4_inner<B>(
    mut req: request::Request<B>,
    content_len: i64,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    location: &str,
    service_type: &str,
    trailer: HeaderMap,
) -> SignOutcome<B> {
    if access_key_id.is_empty() || secret_access_key.is_empty() {
        return Ok(req);
    }

    let t = OffsetDateTime::now_utc();
    let t2 = match time::Time::from_hms(0, 0, 0) {
        Ok(midnight) => t.replace_time(midnight),
        Err(err) => {
            return fail(req, SignV4Error::TimeComponent { reason: err.to_string() });
        }
    };

    let amz_date = match format_amz_datetime(t) {
        Ok(value) => value,
        Err(err) => return fail(req, err),
    };
    let amz_date_value = match amz_date.parse::<http::HeaderValue>() {
        Ok(value) => value,
        Err(err) => {
            return fail(
                req,
                SignV4Error::HeaderValueParse {
                    name: "X-Amz-Date".to_string(),
                    reason: err.to_string(),
                },
            );
        }
    };
    req.headers_mut().insert("X-Amz-Date", amz_date_value);

    if !session_token.is_empty() {
        let token_value = match session_token.parse::<http::HeaderValue>() {
            Ok(value) => value,
            Err(err) => {
                return fail(
                    req,
                    SignV4Error::HeaderValueParse {
                        name: "X-Amz-Security-Token".to_string(),
                        reason: err.to_string(),
                    },
                );
            }
        };
        req.headers_mut().insert("X-Amz-Security-Token", token_value);
    }

    if !trailer.is_empty() {
        let mut trailer_values = Vec::new();
        for (k, _) in &trailer {
            let parsed = match k.as_str().to_lowercase().parse::<http::HeaderValue>() {
                Ok(value) => value,
                Err(err) => {
                    return fail(
                        req,
                        SignV4Error::HeaderValueParse {
                            name: "X-Amz-Trailer".to_string(),
                            reason: err.to_string(),
                        },
                    );
                }
            };
            trailer_values.push(parsed);
        }
        let content_encoding = match "aws-chunked".parse::<http::HeaderValue>() {
            Ok(value) => value,
            Err(err) => {
                return fail(
                    req,
                    SignV4Error::HeaderValueParse {
                        name: "Content-Encoding".to_string(),
                        reason: err.to_string(),
                    },
                );
            }
        };
        let decoded_len = match format!("{content_len:010}").parse::<http::HeaderValue>() {
            Ok(value) => value,
            Err(err) => {
                return fail(
                    req,
                    SignV4Error::HeaderValueParse {
                        name: "x-amz-decoded-content-length".to_string(),
                        reason: err.to_string(),
                    },
                );
            }
        };
        let headers = req.headers_mut();
        for value in trailer_values {
            headers.append("X-Amz-Trailer", value);
        }

        headers.insert("Content-Encoding", content_encoding);
        headers.insert("x-amz-decoded-content-length", decoded_len);
    }

    if service_type == SERVICE_TYPE_STS {
        req.headers_mut().remove("X-Amz-Content-Sha256");
    }

    let hashed_payload = match try_get_hashed_payload(&req) {
        Ok(value) => value,
        Err(err) => return fail(req, err),
    };
    let canonical_request = match try_get_canonical_request(&req, &V4_IGNORED_HEADERS, &hashed_payload) {
        Ok(value) => value,
        Err(err) => return fail(req, err),
    };
    let string_to_sign = match try_get_string_to_sign_v4(t, location, &canonical_request, service_type) {
        Ok(value) => value,
        Err(err) => return fail(req, err),
    };
    let signing_key = get_signing_key(secret_access_key, location, t, service_type);
    let credential = get_credential(access_key_id, location, t2, service_type);
    let signed_headers = get_signed_headers(&req, &V4_IGNORED_HEADERS);
    let signature = get_signature(signing_key, &string_to_sign);
    //debug!("\n\ncanonical_request: \n{}\nstring_to_sign: \n{}\nsignature: \n{}\n\n", &canonical_request, &string_to_sign, &signature);

    let headers = req.headers_mut();

    let auth = format!("{SIGN_V4_ALGORITHM} Credential={credential}, SignedHeaders={signed_headers}, Signature={signature}");
    let auth_value = match auth.parse::<http::HeaderValue>() {
        Ok(value) => value,
        Err(err) => {
            return fail(
                req,
                SignV4Error::HeaderValueParse {
                    name: "Authorization".to_string(),
                    reason: err.to_string(),
                },
            );
        }
    };
    headers.insert("Authorization", auth_value);

    if !trailer.is_empty() {
        //req.Trailer = trailer;
        for (_, v) in &trailer {
            headers.append(http::header::TRAILER, v.clone());
        }
        return Ok(streaming_unsigned_v4(req, session_token, content_len, t));
    }
    Ok(req)
}

pub fn sign_v4<B>(
    req: request::Request<B>,
    content_len: i64,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    location: &str,
) -> request::Request<B> {
    match sign_v4_inner(
        req,
        content_len,
        access_key_id,
        secret_access_key,
        session_token,
        location,
        SERVICE_TYPE_S3,
        HeaderMap::new(),
    ) {
        Ok(request) => request,
        Err(failure) => {
            warn!(error = %failure.error, "failed to sign v4 request");
            failure.request
        }
    }
}

pub fn try_sign_v4<B>(
    req: request::Request<B>,
    content_len: i64,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    location: &str,
) -> SignResult<request::Request<B>> {
    sign_v4_inner(
        req,
        content_len,
        access_key_id,
        secret_access_key,
        session_token,
        location,
        SERVICE_TYPE_S3,
        HeaderMap::new(),
    )
    .map_err(|failure| failure.error)
}

pub fn try_sign_v4_headers(
    parts: request::Parts,
    content_len: i64,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    location: &str,
) -> SignResult<HeaderMap> {
    let request = request::Request::from_parts(parts, ());
    try_sign_v4(request, content_len, access_key_id, secret_access_key, session_token, location)
        .map(|request| request.into_parts().0.headers)
}

pub fn sign_v4_trailer<B>(
    req: request::Request<B>,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    location: &str,
    trailer: HeaderMap,
) -> request::Request<B> {
    match sign_v4_inner(
        req,
        0,
        access_key_id,
        secret_access_key,
        session_token,
        location,
        SERVICE_TYPE_S3,
        trailer,
    ) {
        Ok(request) => request,
        Err(failure) => {
            warn!(error = %failure.error, "failed to sign v4 trailer request");
            failure.request
        }
    }
}

pub fn try_sign_v4_trailer<B>(
    req: request::Request<B>,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    location: &str,
    trailer: HeaderMap,
) -> SignResult<request::Request<B>> {
    sign_v4_inner(
        req,
        0,
        access_key_id,
        secret_access_key,
        session_token,
        location,
        SERVICE_TYPE_S3,
        trailer,
    )
    .map_err(|failure| failure.error)
}

#[cfg(test)]
#[allow(unused_variables, unused_mut)]
mod tests {
    use http::HeaderValue;
    use http::request;
    use rustfs_s3_types::Body;
    use time::macros::datetime;

    use super::*;

    #[test]
    fn payload_sha256_commits_the_serialized_body() {
        assert_eq!(
            payload_sha256(br#"{"validateOnly":true}"#),
            "3fa757d42a8a571bedab136b17afac7a2ece2ba5541ea5b87f512969c1751cc6"
        );
    }

    #[test]
    fn example_list_objects() {
        // let access_key_id = "AKIAIOSFODNN7EXAMPLE";
        let secret_access_key = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
        let timestamp = "20130524T000000Z";
        let t = datetime!(2013-05-24 0:00 UTC);
        // let bucket = "examplebucket";
        let region = "us-east-1";
        let service = "s3";
        let path = "/";

        let mut req = request::Request::builder()
            .method(http::Method::GET)
            .uri("http://examplebucket.s3.amazonaws.com/?")
            .body(Body::empty())
            .unwrap();
        let mut headers = req.headers_mut();
        headers.insert("host", "examplebucket.s3.amazonaws.com".parse().unwrap());
        headers.insert(
            "x-amz-content-sha256",
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
                .parse()
                .unwrap(),
        );
        headers.insert("x-amz-date", timestamp.parse().unwrap());

        let query = vec![
            ("max-keys".to_string(), "2".to_string()),
            ("prefix".to_string(), "J".to_string()),
        ];
        let uri = req.uri().clone();
        let mut parts = req.uri().clone().into_parts();
        parts.path_and_query = Some(
            format!("{}?{}", uri.path(), serde_urlencoded::to_string(&query).unwrap())
                .parse()
                .unwrap(),
        );
        *req.uri_mut() = Uri::from_parts(parts).unwrap();

        let hashed_payload = try_get_hashed_payload(&req).expect("example request should have valid payload header");
        let canonical_request =
            try_get_canonical_request(&req, &V4_IGNORED_HEADERS, &hashed_payload).expect("example request should canonicalize");
        assert_eq!(
            canonical_request,
            concat!(
                "GET\n",
                "/\n",
                "max-keys=2&prefix=J\n",
                "host:examplebucket.s3.amazonaws.com\n",
                "x-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\n",
                "x-amz-date:",
                "20130524T000000Z",
                "\n",
                "\n",
                "host;x-amz-content-sha256;x-amz-date\n",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            )
        );

        let string_to_sign = try_get_string_to_sign_v4(t, region, &canonical_request, service)
            .expect("example request should build string-to-sign");
        assert_eq!(
            string_to_sign,
            concat!(
                "AWS4-HMAC-SHA256\n",
                "20130524T000000Z",
                "\n",
                "20130524/us-east-1/s3/aws4_request\n",
                "df57d21db20da04d7fa30298dd4488ba3a2b47ca3a489c74750e0f1e7df1b9b7",
            )
        );

        let signing_key = get_signing_key(secret_access_key, region, t, service);
        let signature = get_signature(signing_key, &string_to_sign);

        assert_eq!(signature, "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7");
    }

    #[test]
    fn example_signature() {
        // let access_key_id = "rustfsadmin";
        let secret_access_key = "rustfsadmin";
        let timestamp = "20250505T011054Z";
        let t = datetime!(2025-05-05 01:10:54 UTC);
        // let bucket = "mblock2";
        let region = "us-east-1";
        let service = "s3";
        let path = "/mblock2/";

        let mut req = request::Request::builder()
            .method(http::Method::GET)
            .uri("http://192.168.1.11:9020/mblock2/?")
            .body(Body::empty())
            .unwrap();

        let mut headers = req.headers_mut();
        headers.insert("host", "192.168.1.11:9020".parse().unwrap());
        headers.insert(
            "x-amz-content-sha256",
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
                .parse()
                .unwrap(),
        );
        headers.insert("x-amz-date", timestamp.parse().unwrap());

        let mut query: Vec<(String, String)> = Vec::new();
        let uri = req.uri().clone();
        let mut parts = req.uri().clone().into_parts();
        parts.path_and_query = Some(
            format!("{}?{}", uri.path(), serde_urlencoded::to_string(&query).unwrap())
                .parse()
                .unwrap(),
        );
        //println!("parts.path_and_query: {:?}", parts.path_and_query);
        *req.uri_mut() = Uri::from_parts(parts).unwrap();

        let hashed_payload = try_get_hashed_payload(&req).expect("example request should have valid payload header");
        let canonical_request =
            try_get_canonical_request(&req, &V4_IGNORED_HEADERS, &hashed_payload).expect("example request should canonicalize");
        println!("canonical_request: \n{canonical_request}\n");
        assert_eq!(
            canonical_request,
            concat!(
                "GET\n",
                "/mblock2/\n",
                "\n",
                "host:192.168.1.11:9020\n",
                "x-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\n",
                "x-amz-date:",
                "20250505T011054Z",
                "\n",
                "\n",
                "host;x-amz-content-sha256;x-amz-date\n",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            )
        );

        let string_to_sign = try_get_string_to_sign_v4(t, region, &canonical_request, service)
            .expect("example request should build string-to-sign");
        println!("string_to_sign: \n{string_to_sign}\n");
        assert_eq!(
            string_to_sign,
            concat!(
                "AWS4-HMAC-SHA256\n",
                "20250505T011054Z",
                "\n",
                "20250505/us-east-1/s3/aws4_request\n",
                "c2960d00cc7de7bed3e2e2d1330ec298ded8f78a231c1d32dedac72ebec7f9b0",
            )
        );

        let signing_key = get_signing_key(secret_access_key, region, t, service);
        let signature = get_signature(signing_key, &string_to_sign);
        println!("signature: \n{signature}\n");
        assert_eq!(signature, "73fad2dfea0727e10a7179bf49150360a56f2e6b519c53999fd6e011152187d0");
    }

    #[test]
    fn example_signature2() {
        // let access_key_id = "rustfsadmin";
        let secret_access_key = "rustfsadmin";
        let timestamp = "20250507T051030Z";
        let t = datetime!(2025-05-07 05:10:30 UTC);
        // let bucket = "mblock2";
        let region = "us-east-1";
        let service = "s3";
        let path = "/mblock2/";

        let mut req = request::Request::builder()
            .method(http::Method::GET)
            .uri("http://192.168.1.11:9020/mblock2/?list-type=2&encoding-type=url&prefix=mypre&delimiter=%2F&fetch-owner=true&max-keys=1")
            .body(Body::empty()).unwrap();

        let mut headers = req.headers_mut();
        headers.insert("host", "192.168.1.11:9020".parse().unwrap());
        headers.insert(
            "x-amz-content-sha256",
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
                .parse()
                .unwrap(),
        );
        headers.insert("x-amz-date", timestamp.parse().unwrap());

        println!("{:?}", req.uri().query());
        let hashed_payload = try_get_hashed_payload(&req).expect("example request should have valid payload header");
        let canonical_request =
            try_get_canonical_request(&req, &V4_IGNORED_HEADERS, &hashed_payload).expect("example request should canonicalize");
        println!("canonical_request: \n{canonical_request}\n");
        assert_eq!(
            canonical_request,
            concat!(
                "GET\n",
                "/mblock2/\n",
                "delimiter=%2F&encoding-type=url&fetch-owner=true&list-type=2&max-keys=1&prefix=mypre\n",
                "host:192.168.1.11:9020\n",
                "x-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\n",
                "x-amz-date:",
                "20250507T051030Z",
                "\n",
                "\n",
                "host;x-amz-content-sha256;x-amz-date\n",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            )
        );

        let string_to_sign = try_get_string_to_sign_v4(t, region, &canonical_request, service)
            .expect("example request should build string-to-sign");
        println!("string_to_sign: \n{string_to_sign}\n");
        assert_eq!(
            string_to_sign,
            concat!(
                "AWS4-HMAC-SHA256\n",
                "20250507T051030Z",
                "\n",
                "20250507/us-east-1/s3/aws4_request\n",
                "e6db9e09e9c873aff0b9ca170998b4753f6a6c36c90bc2dca80613affb47f999",
            )
        );

        let signing_key = get_signing_key(secret_access_key, region, t, service);
        let signature = get_signature(signing_key, &string_to_sign);
        println!("signature: \n{signature}\n");
        assert_eq!(signature, "dfbed913d1982428f6224ee506431fc133dbcad184194c0cbf01bc517435788a");
    }

    #[test]
    fn example_signature3() {
        // let access_key_id = "rustfsadmin";
        let secret_access_key = "rustfsadmin";
        let timestamp = "20250628T061107Z";
        let t = datetime!(2025-06-28 06:11:07 UTC);
        // let bucket = "mbver";
        let region = "";
        let service = "s3";
        let path = "/mbver/";

        let mut req = request::Request::builder()
            .method(http::Method::GET)
            .uri("http://192.168.1.11:9020/mbver/?list-type=2&encoding-type=url&prefix=mypre99&delimiter=%2F&fetch-owner=true&max-keys=1")
            .body(Body::empty()).unwrap();

        let mut headers = req.headers_mut();
        headers.insert("host", "127.0.0.1:9000".parse().unwrap());
        headers.insert(
            "x-amz-content-sha256",
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
                .parse()
                .unwrap(),
        );
        headers.insert("x-amz-date", timestamp.parse().unwrap());

        println!("{:?}", req.uri().query());
        let hashed_payload = try_get_hashed_payload(&req).expect("example request should have valid payload header");
        let canonical_request =
            try_get_canonical_request(&req, &V4_IGNORED_HEADERS, &hashed_payload).expect("example request should canonicalize");
        println!("canonical_request: \n{canonical_request}\n");
        assert_eq!(
            canonical_request,
            concat!(
                "GET\n",
                "/mbver/\n",
                "delimiter=%2F&encoding-type=url&fetch-owner=true&list-type=2&max-keys=1&prefix=mypre99\n",
                "host:127.0.0.1:9000\n",
                "x-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\n",
                "x-amz-date:",
                "20250628T061107Z",
                "\n",
                "\n",
                "host;x-amz-content-sha256;x-amz-date\n",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            )
        );

        let string_to_sign = try_get_string_to_sign_v4(t, region, &canonical_request, service)
            .expect("example request should build string-to-sign");
        println!("string_to_sign: \n{string_to_sign}\n");
        assert_eq!(
            string_to_sign,
            concat!(
                "AWS4-HMAC-SHA256\n",
                "20250628T061107Z",
                "\n",
                "20250628//s3/aws4_request\n",
                "9dcfa3d3139baf71a046e7fa17dacab8ee11676771e25e7cd09098bf39f09d5b", //payload hash
            )
        );

        let signing_key = get_signing_key(secret_access_key, region, t, service);
        let signature = get_signature(signing_key, &string_to_sign);
        println!("signature: \n{signature}\n");
        assert_eq!(signature, "c7c7c6e12e5709c0c2ffc4707600a86c3cd261dd1de7409126a17f5b08c58dfa");
    }

    #[test]
    fn example_presigned_url() {
        let access_key_id = "AKIAIOSFODNN7EXAMPLE";
        let secret_access_key = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
        let timestamp = "20130524T000000Z";
        let t = datetime!(2013-05-24 0:00 UTC);
        // let bucket = "mblock2";
        let region = "us-east-1";
        let service = "s3";
        let path = "/";
        let session_token = "";

        let mut req = request::Request::builder()
            .method(http::Method::GET)
            .uri("http://examplebucket.s3.amazonaws.com/test.txt")
            .body(Body::empty())
            .unwrap();

        let mut headers = req.headers_mut();
        headers.insert("host", "examplebucket.s3.amazonaws.com".parse().unwrap());

        req = pre_sign_v4(req, access_key_id, secret_access_key, "", region, 86400, t);

        let mut canonical_request = req.method().as_str().to_string();
        canonical_request.push('\n');
        canonical_request.push_str(req.uri().path());
        canonical_request.push('\n');
        canonical_request.push_str(req.uri().query().unwrap());
        canonical_request.push('\n');
        canonical_request.push_str(
            try_get_canonical_headers(&req, &V4_IGNORED_HEADERS)
                .expect("presigned request should canonicalize headers")
                .as_str(),
        );
        canonical_request.push('\n');
        canonical_request.push_str(&get_signed_headers(&req, &V4_IGNORED_HEADERS));
        canonical_request.push('\n');
        canonical_request.push_str(
            try_get_hashed_payload(&req)
                .expect("presigned request should include payload hash")
                .as_str(),
        );
        //println!("canonical_request: \n{}\n", canonical_request);
        assert_eq!(
            canonical_request,
            concat!(
                "GET\n",
                "/test.txt\n",
                "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20130524T000000Z&X-Amz-Expires=0000086400&X-Amz-SignedHeaders=host&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=98f1c9f47b39a4c40662680a9b029b046b7da5542c2e35d67edb8ff18d2ccf5c\n",
                "host:examplebucket.s3.amazonaws.com\n",
                "\n",
                "host\n",
                "UNSIGNED-PAYLOAD",
            )
        );
    }

    #[test]
    fn example_presigned_url2() {
        let access_key_id = "rustfsadmin";
        let secret_access_key = "rustfsadmin";
        let timestamp = "20130524T000000Z";
        let t = datetime!(2013-05-24 0:00 UTC);
        // let bucket = "mblock2";
        let region = "us-east-1";
        let service = "s3";
        let path = "/mblock2/";
        let session_token = "";

        let mut req = request::Request::builder()
            .method(http::Method::GET)
            .uri("http://192.168.1.11:9020/mblock2/test.txt?delimiter=%2F&fetch-owner=true&prefix=mypre&encoding-type=url&max-keys=1&list-type=2")
            .body(Body::empty()).unwrap();

        let mut headers = req.headers_mut();
        headers.insert("host", "192.168.1.11:9020".parse().unwrap());

        req = pre_sign_v4(req, access_key_id, secret_access_key, "", region, 86400, t);

        let mut canonical_request = req.method().as_str().to_string();
        canonical_request.push('\n');
        canonical_request.push_str(req.uri().path());
        canonical_request.push('\n');
        canonical_request.push_str(req.uri().query().unwrap());
        canonical_request.push('\n');
        canonical_request.push_str(
            try_get_canonical_headers(&req, &V4_IGNORED_HEADERS)
                .expect("presigned request should canonicalize headers")
                .as_str(),
        );
        canonical_request.push('\n');
        canonical_request.push_str(&get_signed_headers(&req, &V4_IGNORED_HEADERS));
        canonical_request.push('\n');
        canonical_request.push_str(
            try_get_hashed_payload(&req)
                .expect("presigned request should include payload hash")
                .as_str(),
        );
        //println!("canonical_request: \n{}\n", canonical_request);
        assert_eq!(
            canonical_request,
            concat!(
                "GET\n",
                "/mblock2/test.txt\n",
                "delimiter=%2F&fetch-owner=true&prefix=mypre&encoding-type=url&max-keys=1&list-type=2&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20130524T000000Z&X-Amz-Expires=0000086400&X-Amz-SignedHeaders=host&X-Amz-Credential=rustfsadmin%2F20130524%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=fe7f63f41e4ca18be9e70f560bbe9c079cf06ab97630934e04f7524751ff302d\n",
                "host:192.168.1.11:9020\n",
                "\n",
                "host\n",
                "UNSIGNED-PAYLOAD",
            )
        );
    }

    #[test]
    fn sign_v4_trailer_sends_the_signed_amz_date() {
        let mut req = request::Request::builder()
            .method(http::Method::PUT)
            .uri("http://examplebucket.s3.amazonaws.com/object")
            .body(Body::empty())
            .unwrap();
        let headers = req.headers_mut();
        headers.insert("host", HeaderValue::from_static("examplebucket.s3.amazonaws.com"));
        headers.insert(
            "x-amz-content-sha256",
            HeaderValue::from_static(crate::constants::UNSIGNED_PAYLOAD_TRAILER),
        );
        let mut trailer = HeaderMap::new();
        trailer.insert("x-amz-checksum-crc32", HeaderValue::from_static("AAAAAA=="));

        let signed = try_sign_v4_trailer(req, "rustfsadmin", "rustfsadmin", "", "us-east-1", trailer).unwrap();

        let amz_date = signed.headers().get("X-Amz-Date").unwrap().to_str().unwrap();
        time::PrimitiveDateTime::parse(amz_date, format_description!("[year][month][day]T[hour][minute][second]Z"))
            .expect("X-Amz-Date must use the SigV4 basic format");
        let authorization = signed.headers().get(http::header::AUTHORIZATION).unwrap().to_str().unwrap();
        let scope_date = format!("/{}/us-east-1/s3/aws4_request", &amz_date[..8]);
        assert!(authorization.contains(&scope_date), "{authorization} must be scoped to {amz_date}");
    }

    fn build_request_with_invalid_header_value(uri: &str) -> request::Request<Body> {
        let mut req = request::Request::builder()
            .method(http::Method::GET)
            .uri(uri)
            .body(Body::empty())
            .unwrap();
        let headers = req.headers_mut();
        headers.insert("host", HeaderValue::from_static("examplebucket.s3.amazonaws.com"));
        headers.insert("x-amz-content-sha256", HeaderValue::from_static(UNSIGNED_PAYLOAD));
        headers.insert("x-amz-meta-invalid", HeaderValue::from_bytes(&[0xFF]).unwrap());
        req
    }

    #[test]
    fn try_sign_v4_returns_error_for_non_utf8_header_value() {
        let req = build_request_with_invalid_header_value("http://examplebucket.s3.amazonaws.com/object");
        let err = try_sign_v4(req, 0, "rustfsadmin", "rustfsadmin", "", "us-east-1").unwrap_err();
        assert!(matches!(
            err,
            SignV4Error::InvalidHeaderValue { name } if name == "x-amz-meta-invalid"
        ));
    }

    #[test]
    fn try_sign_v4_accepts_utf8_header_value() {
        let mut req = request::Request::builder()
            .method(http::Method::PUT)
            .uri("http://examplebucket.s3.amazonaws.com/object")
            .body(Body::empty())
            .expect("request should build");
        let headers = req.headers_mut();
        headers.insert("host", HeaderValue::from_static("examplebucket.s3.amazonaws.com"));
        headers.insert("x-amz-content-sha256", HeaderValue::from_static(UNSIGNED_PAYLOAD));
        headers.insert(
            "x-amz-meta-name",
            HeaderValue::from_bytes("20260715/鲁A12345/object".as_bytes()).expect("valid utf8 metadata header"),
        );

        let signed =
            try_sign_v4(req, 0, "rustfsadmin", "rustfsadmin", "", "us-east-1").expect("valid utf8 metadata should be signed");

        assert!(signed.headers().contains_key(http::header::AUTHORIZATION));
    }

    #[test]
    fn try_sign_v4_rejects_non_ascii_whitespace_header_value() {
        let mut req = request::Request::builder()
            .method(http::Method::PUT)
            .uri("http://examplebucket.s3.amazonaws.com/object")
            .body(Body::empty())
            .expect("request should build");
        let headers = req.headers_mut();
        headers.insert("host", HeaderValue::from_static("examplebucket.s3.amazonaws.com"));
        headers.insert("x-amz-content-sha256", HeaderValue::from_static(UNSIGNED_PAYLOAD));
        headers.insert(
            "x-amz-meta-name",
            HeaderValue::from_bytes("tier/a\u{00a0}b/object".as_bytes()).expect("valid utf8 metadata header"),
        );

        let err = try_sign_v4(req, 0, "rustfsadmin", "rustfsadmin", "", "us-east-1")
            .expect_err("non-ascii whitespace must not be normalized differently from the wire value");

        assert!(matches!(
            err,
            SignV4Error::InvalidHeaderValue { name } if name == "x-amz-meta-name"
        ));
    }

    #[test]
    fn try_sign_v4_returns_invalid_uri_error_when_uri_has_no_host() {
        let mut req = request::Request::builder()
            .method(http::Method::GET)
            .uri("/object")
            .body(Body::empty())
            .unwrap();
        let headers = req.headers_mut();
        headers.insert("host", HeaderValue::from_static("examplebucket.s3.amazonaws.com"));
        headers.insert("x-amz-content-sha256", HeaderValue::from_static(UNSIGNED_PAYLOAD));

        let err = try_sign_v4(req, 0, "rustfsadmin", "rustfsadmin", "", "us-east-1").unwrap_err();
        assert!(matches!(
            err,
            SignV4Error::InvalidUri { reason } if reason.contains("no host")
        ));
    }

    #[test]
    fn legacy_sign_apis_do_not_panic_on_non_utf8_header_value() {
        let signed = sign_v4(
            build_request_with_invalid_header_value("http://examplebucket.s3.amazonaws.com/object"),
            0,
            "rustfsadmin",
            "rustfsadmin",
            "",
            "us-east-1",
        );
        assert!(signed.headers().get(http::header::AUTHORIZATION).is_none());

        let presigned = pre_sign_v4(
            build_request_with_invalid_header_value("http://examplebucket.s3.amazonaws.com/object"),
            "rustfsadmin",
            "rustfsadmin",
            "",
            "us-east-1",
            60,
            datetime!(2026-04-27 00:00:00 UTC),
        );
        let query = presigned.uri().query().unwrap_or_default();
        assert!(!query.contains("X-Amz-Signature="));
    }

    #[test]
    fn sign_v4_sts_returns_original_request_on_non_utf8_header_value() {
        let signed = _sign_v4_sts(
            build_request_with_invalid_header_value("http://examplebucket.s3.amazonaws.com/object"),
            "rustfsadmin",
            "rustfsadmin",
            "us-east-1",
        );
        assert!(signed.headers().get(http::header::AUTHORIZATION).is_none());
    }

    #[test]
    fn format_yyyymmdd_is_zero_padded() {
        let t = datetime!(0001-01-02 03:04:05 UTC);
        assert_eq!(format_yyyymmdd(t), "00010102");
    }

    #[derive(Clone, Default)]
    struct CapturedLogs {
        output: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    }

    struct CapturedWriter(CapturedLogs);

    impl std::io::Write for CapturedWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.output.lock().expect("log buffer lock poisoned").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
        type Writer = CapturedWriter;

        fn make_writer(&'a self) -> Self::Writer {
            CapturedWriter(self.clone())
        }
    }

    impl CapturedLogs {
        fn output(&self) -> String {
            String::from_utf8(self.output.lock().expect("log buffer lock poisoned").clone()).expect("logs should be UTF-8")
        }
    }

    #[test]
    fn signing_never_logs_signed_header_material() {
        const MARKER: &str = "CS_TEST_SECRET_DO_NOT_LOG";

        let mut req = request::Request::builder()
            .method(http::Method::GET)
            .uri("http://examplebucket.s3.amazonaws.com/object")
            .body(Body::empty())
            .expect("test request should build");
        let headers = req.headers_mut();
        headers.insert("host", HeaderValue::from_static("examplebucket.s3.amazonaws.com"));
        headers.insert("x-amz-security-token", HeaderValue::from_static(MARKER));
        headers.insert("x-amz-server-side-encryption-customer-key", HeaderValue::from_static(MARKER));

        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(logs.clone())
            .finish();

        let (canonical_headers, signed_headers) = tracing::subscriber::with_default(subscriber, || {
            let canonical_headers = try_get_canonical_headers(&req, &V4_IGNORED_HEADERS).expect("request should canonicalize");
            let signed_headers = get_signed_headers(&req, &V4_IGNORED_HEADERS);
            (canonical_headers, signed_headers)
        });

        assert!(canonical_headers.contains(MARKER), "the header must still take part in signing");
        assert!(signed_headers.contains("x-amz-security-token"));

        let output = logs.output();
        assert!(!output.contains(MARKER), "signed header value leaked into logs: {output}");
        assert!(!output.contains("x-amz-security-token"), "signed header name leaked into logs: {output}");
    }

    fn collect_in_memory_body(body: Body) -> Vec<u8> {
        use http_body::Body as _;
        let mut body = std::pin::pin!(body);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut bytes = Vec::new();
        loop {
            match body.as_mut().poll_frame(&mut cx) {
                std::task::Poll::Ready(None) => return bytes,
                std::task::Poll::Ready(Some(Ok(frame))) => {
                    if let Ok(data) = frame.into_data() {
                        bytes.extend_from_slice(&data);
                    }
                }
                std::task::Poll::Ready(Some(Err(err))) => panic!("an in-memory body cannot fail: {err}"),
                std::task::Poll::Pending => panic!("an in-memory body is always ready"),
            }
        }
    }

    /// The known-answer tests above commit to the empty payload through the
    /// `x-amz-content-sha256` header alone, because signing never reads the
    /// body. This pins the other half of that contract: the signed request still
    /// carries the body it was given, and an empty body hashes to exactly the
    /// digest the signature commits to, so the wire cannot disagree with it.
    #[test]
    fn sign_v4_keeps_an_empty_body_that_matches_the_signed_empty_payload_hash() {
        let req = request::Request::builder()
            .method(http::Method::GET)
            .uri("http://examplebucket.s3.amazonaws.com/test.txt")
            .header("host", "examplebucket.s3.amazonaws.com")
            .header("x-amz-content-sha256", rustfs_utils::hash::EMPTY_STRING_SHA256_HASH)
            .body(Body::empty())
            .expect("request should build");

        let signed = sign_v4(
            req,
            0,
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "",
            "us-east-1",
        );

        let committed = signed.headers()["x-amz-content-sha256"]
            .to_str()
            .expect("the payload hash header is ASCII")
            .to_owned();
        assert_eq!(http_body::Body::size_hint(signed.body()).exact(), Some(0));
        let sent = collect_in_memory_body(signed.into_body());
        assert_eq!(hex_sha256(&sent, str::to_owned), committed);
    }

    #[test]
    fn try_sign_and_presign_v4_handle_corpus_valid_duplicate_and_malformed_inputs() {
        let fixed_time = datetime!(2026-09-01 00:00:00 UTC);
        let access_key = "FUZZTESTACCESSKEY0001";
        let secret_key = "FUZZTESTSECRETKEY_DO_NOT_LEAK_0001";

        // Valid minimal + duplicate/encoding-equivalent query parameters.
        let req = request::Request::builder()
            .method(http::Method::GET)
            .uri("https://bucket.example.com/object?a=1&a=2&space=hello+world&space2=hello%20world")
            .header("host", "bucket.example.com")
            .header("x-amz-content-sha256", UNSIGNED_PAYLOAD)
            .body(())
            .expect("valid request should build");
        let presigned = try_pre_sign_v4(req, access_key, secret_key, "", "us-east-1", 900, fixed_time)
            .expect("valid request with duplicate query keys should presign");
        let query = presigned.uri().query().expect("presigned URI must have query");
        assert!(query.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"));
        assert!(query.contains("X-Amz-Signature="));
        assert!(!query.contains(secret_key), "presigned URI must never leak secret key");

        // Invalid percent-encoding in query must not panic and must not leak secret key.
        let bad_pct = request::Request::builder()
            .method(http::Method::GET)
            .uri("https://bucket.example.com/object?bad=%ZZ&truncated=%2")
            .header("host", "bucket.example.com")
            .body(())
            .expect("bad percent-encoding URI builds in http::Uri");
        let bad_pct_signed = try_pre_sign_v4(bad_pct, access_key, secret_key, "", "us-east-1", 900, fixed_time)
            .expect("presign handles malformed query encoding without panicking");
        assert!(!bad_pct_signed.uri().to_string().contains(secret_key));

        // Oversized header value stays well-behaved without panicking.
        let oversized = request::Request::builder()
            .method(http::Method::GET)
            .uri("https://bucket.example.com/object?k=v")
            .header("host", "bucket.example.com")
            .header("x-amz-meta-large", "a".repeat(4096))
            .body(())
            .expect("oversized header request should build");
        let signed_oversized = try_sign_v4(oversized, 0, access_key, secret_key, "", "us-east-1")
            .expect("oversized ASCII header should sign cleanly");
        let auth = signed_oversized.headers()["authorization"]
            .to_str()
            .expect("authorization header is ASCII");
        assert!(auth.starts_with("AWS4-HMAC-SHA256 "));
        assert!(!auth.contains(secret_key));
    }

    #[test]
    fn try_sign_and_presign_v4_reject_missing_host_and_invalid_header_bytes() {
        let fixed_time = datetime!(2026-09-01 00:00:00 UTC);
        let access_key = "FUZZTESTACCESSKEY0001";
        let secret_key = "FUZZTESTSECRETKEY_DO_NOT_LEAK_0001";

        let missing_host_presign = request::Request::builder()
            .method(http::Method::GET)
            .uri("/relative/no-host?prefix=logs")
            .body(())
            .expect("relative URI request should build");
        assert!(matches!(
            try_pre_sign_v4(missing_host_presign, access_key, secret_key, "", "us-east-1", 900, fixed_time),
            Err(SignV4Error::InvalidUri { .. })
        ));

        let missing_host_sign = request::Request::builder()
            .method(http::Method::GET)
            .uri("/relative/no-host?prefix=logs")
            .body(())
            .expect("relative URI request should build");
        assert!(matches!(
            try_sign_v4(missing_host_sign, 0, access_key, secret_key, "", "us-east-1"),
            Err(SignV4Error::InvalidUri { .. })
        ));

        let mut bad_header_req = request::Request::builder()
            .method(http::Method::GET)
            .uri("https://bucket.example.com/object")
            .header("host", "bucket.example.com")
            .body(())
            .expect("request should build");
        bad_header_req
            .headers_mut()
            .insert("x-amz-meta-bin", HeaderValue::from_bytes(b"val\xff\xfe").expect("opaque bytes"));
        assert!(matches!(
            try_sign_v4(bad_header_req, 0, access_key, secret_key, "", "us-east-1"),
            Err(SignV4Error::InvalidHeaderValue { ref name }) if name == "x-amz-meta-bin"
        ));
    }
}
