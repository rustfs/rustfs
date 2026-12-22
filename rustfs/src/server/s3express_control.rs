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

//! Independent AWS S3 Control HTTP/XML dispatch layer for the 13 Directory Bucket S3 Control operations:
//! Access Points (`Create`, `Get`, `Delete`, `ListAccessPointsForDirectoryBuckets`, Policy, Scope)
//! and Resource Tags (`TagResource`, `UntagResource`, `ListTagsForResource`).
//!
//! Performs full cryptographic AWS SigV4 HMAC-SHA256 verification against live Root and IAM
//! credentials (`s3` or `s3control` service scope) and enforces `s3express:*` IAM policies.

use super::http::{EdgeBody, EdgeError};
use crate::app::express_usecase::{
    ExpressUsecase, configured_account_id, distributed_commit, get_or_init_express_engine, publish_revocation_watermark,
    sync_from_ecstore,
};
use crate::runtime_sources::{
    ServerContextSlot, current_action_credentials, current_iam_handle, current_object_store_handle_for_context, current_region,
};
use crate::shared_types::NativeTlsTransport;
use bytes::Bytes;
use http::{Request, Response, StatusCode, header};
use http_body_util::BodyExt;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use rustfs_gateway::Body;
use rustfs_policy::policy::action::{Action, S3ExpressAction};
use rustfs_policy::policy::{Args, BucketPolicy, Validator};
use rustfs_s3express::ExpressError;
use rustfs_s3express::control::{
    S3ControlRoute, claims_s3_control_request_with_context, parse_access_point_policy_xml, parse_access_point_scope_xml,
    parse_create_access_point_xml, parse_s3_control_route, parse_tag_resource_xml, render_create_access_point_xml,
    render_get_access_point_policy_xml, render_get_access_point_scope_xml, render_get_access_point_xml,
    render_list_directory_access_points_xml, render_list_tags_xml,
};
use rustfs_s3express::naming::{directory_access_point_arn, directory_bucket_arn};
use rustfs_s3express::state::ZonalCommand;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use time::{OffsetDateTime, PrimitiveDateTime, format_description::BorrowedFormatItem, macros::format_description};
use tower::Service;
use uuid::Uuid;

/// Maximum permitted S3 Control XML request body size (2 MiB).
const MAX_CONTROL_BODY_BYTES: usize = 2 * 1024 * 1024;
/// Maximum permitted AWS SigV4 clock skew (15 minutes).
const MAX_SIGV4_CLOCK_SKEW_SECS: i64 = 15 * 60;
const AMZ_DATE_FORMAT: &[BorrowedFormatItem<'static>] = format_description!("[year][month][day]T[hour][minute][second]Z");
/// RFC-3986 unreserved characters (`A-Z a-z 0-9 - _ . ~`) left unencoded in SigV4 canonical query.
const AWS_RFC3986_SET: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');

/// Tower middleware intercepting `/v20180820/{accesspoint,accesspointfordirectory,tags}/...`
/// for S3 Express One Zone Directory Bucket S3 Control APIs.
#[derive(Clone)]
pub(crate) struct ExpressControlDispatch<S> {
    inner: S,
    server_ctx: Arc<ServerContextSlot>,
}

impl<S> ExpressControlDispatch<S> {
    pub(crate) fn new(inner: S, server_ctx: Arc<ServerContextSlot>) -> Self {
        Self { inner, server_ctx }
    }
}

impl<S, B> Service<Request<B>> for ExpressControlDispatch<S>
where
    S: Service<Request<B>, Response = Response<EdgeBody>, Error = EdgeError> + Clone + Send + 'static,
    S::Future: Send + 'static,
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: std::fmt::Display + Send + 'static,
{
    type Response = Response<EdgeBody>;
    type Error = EdgeError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<B>) -> Self::Future {
        let host = req
            .headers()
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .or_else(|| req.uri().authority().map(|a| a.as_str()));
        let auth = req.headers().get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
        if !claims_s3_control_request_with_context(
            req.uri().path(),
            host,
            req.headers().contains_key("x-amz-account-id"),
            auth,
            req.uri().query(),
        ) {
            let fut = self.inner.call(req);
            return Box::pin(fut);
        }
        let server_ctx = Arc::clone(&self.server_ctx);
        Box::pin(async move { Ok(handle_s3_control_request(req, server_ctx).await) })
    }
}

struct VerifiedControlCaller {
    access_key: String,
    is_owner: bool,
    claims: HashMap<String, serde_json::Value>,
    groups: Option<Vec<String>>,
    is_https: bool,
}

fn single_header_str<'a>(headers: &'a http::HeaderMap, name: &str) -> Result<Option<&'a str>, ExpressError> {
    let mut iter = headers.get_all(name).iter();
    let Some(first) = iter.next() else {
        return Ok(None);
    };
    if iter.next().is_some() {
        return Err(ExpressError::InvalidRequest(format!(
            "Duplicate '{name}' header is not permitted on S3 Control requests"
        )));
    }
    first
        .to_str()
        .map(Some)
        .map_err(|_| ExpressError::InvalidRequest(format!("Invalid ASCII value in '{name}' header")))
}

/// Pre-body authentication preflight: validates `Authorization` header syntax, `x-amz-account-id`,
/// `x-amz-date` clock skew (`±15 min`), signed headers (`host` + present `x-amz-*`), and live credentials
/// (including STS `x-amz-security-token`) BEFORE buffering any request body bytes!
async fn preflight_s3_control_auth(
    parts: &http::request::Parts,
    expected_region: &str,
) -> Result<(SigV4Parts, String, VerifiedControlCaller, String), ExpressError> {
    for single in [
        "authorization",
        "x-amz-account-id",
        "x-amz-security-token",
        "x-amz-date",
        "x-amz-content-sha256",
    ] {
        let _ = single_header_str(&parts.headers, single)?;
    }
    let auth_header = single_header_str(&parts.headers, "authorization")?
        .ok_or_else(|| ExpressError::AccessDenied("Missing AWS SigV4 Authorization header".into()))?;
    let sig_params = parse_sigv4_header(auth_header)?;

    if !matches!(sig_params.service.as_str(), "s3" | "s3control" | "s3express") {
        return Err(ExpressError::AccessDenied(format!(
            "Invalid SigV4 signing service '{}' for S3 Control",
            sig_params.service
        )));
    }
    if !expected_region.is_empty() && !sig_params.region.eq_ignore_ascii_case(expected_region) {
        return Err(ExpressError::Custom {
            status: 400,
            code: "AuthorizationHeaderMalformed".into(),
            message: format!(
                "The authorization header is malformed; the region '{}' is wrong; expecting '{expected_region}'",
                sig_params.region
            ),
        });
    }

    // Require valid x-amz-account-id matching this server's configured account ID
    let expected_account = configured_account_id();
    let account_id = parts
        .headers
        .get("x-amz-account-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ExpressError::InvalidRequest("Missing required x-amz-account-id header".into()))?
        .to_owned();
    if account_id != expected_account {
        return Err(ExpressError::AccessDenied(format!(
            "x-amz-account-id '{account_id}' does not match this account"
        )));
    }

    // Enforce x-amz-date format, date_stamp match, and ±15 min replay/clock-skew bound
    verify_amz_date_and_signed_headers(parts, &sig_params)?;

    // Resolve credentials from live root or IAM (enforcing STS x-amz-security-token & root STS parent)
    let (secret_key, caller) = resolve_control_credentials(parts, &sig_params.access_key).await?;
    Ok((sig_params, secret_key, caller, account_id))
}

async fn authorize_s3_control_resource(
    caller: &VerifiedControlCaller,
    action_str: &str,
    resource_arn: &str,
    region: &str,
    account_id: &str,
) -> Result<(), ExpressError> {
    if caller.is_owner {
        return Ok(());
    }
    let action = Action::try_from(action_str).unwrap_or(Action::S3ExpressAction(S3ExpressAction::AllActions));
    let iam = current_iam_handle().ok_or_else(|| ExpressError::AccessDenied("IAM subsystem unavailable".into()))?;
    let mut conditions: HashMap<String, Vec<String>> = HashMap::new();
    conditions.insert("SecureTransport".into(), vec![caller.is_https.to_string()]);
    conditions.insert("RequestedRegion".into(), vec![region.to_owned()]);
    conditions.insert("RequestedAccountId".into(), vec![account_id.to_owned()]);
    let args = Args {
        account: &caller.access_key,
        groups: &caller.groups,
        action,
        bucket: resource_arn,
        conditions: &conditions,
        is_owner: false,
        object: "",
        claims: &caller.claims,
        deny_only: false,
    };
    if !iam.is_allowed(&args).await {
        return Err(ExpressError::AccessDenied(format!(
            "Caller '{}' is not authorized for {action_str} on '{resource_arn}'",
            caller.access_key
        )));
    }
    Ok(())
}

async fn resolve_control_credentials(
    parts: &http::request::Parts,
    access_key: &str,
) -> Result<(String, VerifiedControlCaller), ExpressError> {
    let is_https = parts.uri.scheme_str() == Some("https")
        || crate::server::ssec_transport::is_secure_transport(
            parts.extensions.get::<NativeTlsTransport>().is_some_and(|tls| tls.0),
            parts.extensions.get::<rustfs_trusted_proxies::ClientInfo>(),
        );
    let presented_sts_token = single_header_str(&parts.headers, "x-amz-security-token")?
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let root_cred = current_action_credentials();

    if let Some(ref root) = root_cred
        && constant_time_eq(root.access_key.as_bytes(), access_key.as_bytes())
    {
        if presented_sts_token.is_some() {
            return Err(ExpressError::InvalidToken(
                "Root static credentials cannot be paired with x-amz-security-token".into(),
            ));
        }
        return Ok((
            root.secret_key.clone(),
            VerifiedControlCaller {
                access_key: access_key.to_owned(),
                is_owner: true,
                claims: HashMap::new(),
                groups: None,
                is_https,
            },
        ));
    }

    let iam = current_iam_handle().ok_or_else(|| ExpressError::AccessDenied("IAM service unavailable".into()))?;
    let (user_opt, ok) = iam
        .check_key(access_key)
        .await
        .map_err(|_| ExpressError::AccessDenied("Invalid access key".into()))?;
    if !ok {
        return Err(ExpressError::AccessDenied("Access key is disabled or invalid".into()));
    }
    let user = user_opt.ok_or_else(|| ExpressError::AccessDenied("Access key not found".into()))?;
    if !user.credentials.is_valid() || user.credentials.is_expired() {
        return Err(ExpressError::ExpiredToken("Caller credentials are expired or invalid".into()));
    }

    // Strictly verify STS x-amz-security-token on temporary STS credentials (service accounts carry
    // an internal JWT in `session_token` and therefore have `is_temp() == true`, so exclude them).
    if user.credentials.is_temp() && !user.credentials.is_service_account() {
        let Some(tok) = presented_sts_token else {
            return Err(ExpressError::InvalidToken(
                "Missing required x-amz-security-token for temporary STS credentials".into(),
            ));
        };
        if user.credentials.session_token.is_empty()
            || !constant_time_eq(tok.as_bytes(), user.credentials.session_token.as_bytes())
        {
            return Err(ExpressError::InvalidToken("Invalid STS x-amz-security-token".into()));
        }
    } else if presented_sts_token.is_some() {
        return Err(ExpressError::InvalidToken(
            "Unexpected x-amz-security-token for non-temporary IAM credentials".into(),
        ));
    }

    let claims = user.credentials.claims.clone().unwrap_or_default();
    let is_oidc = rustfs_iam::sys::is_rustfs_oidc_claims(&claims);
    let is_verified_federated_sa = user.credentials.is_service_account()
        && rustfs_iam::sys::is_verified_federated_service_account(&claims, &user.credentials.parent_user);
    let mut groups = user.credentials.groups.clone();
    // Verify active parent_user and adopt live parent groups for non-federated service accounts
    // and non-federated STS sessions. Verified federated/OIDC service accounts carry a virtual
    // parent_user that does not exist in built-in IAM `users`.
    if ((user.credentials.is_service_account() && !is_verified_federated_sa)
        || (user.credentials.is_temp() && !is_oidc && !user.credentials.is_service_account()))
        && !user.credentials.parent_user.is_empty()
    {
        let parent_is_root = root_cred
            .as_ref()
            .is_some_and(|root| constant_time_eq(user.credentials.parent_user.as_bytes(), root.access_key.as_bytes()));
        if !parent_is_root {
            match iam.check_key(&user.credentials.parent_user).await {
                Ok((Some(parent_id), true)) if !parent_id.credentials.is_expired() => {
                    groups = parent_id.credentials.groups;
                }
                Ok(_) => {
                    return Err(ExpressError::AccessDenied(
                        "Parent user for caller credential is inactive or deleted".into(),
                    ));
                }
                Err(_) => {
                    return Err(ExpressError::ServiceUnavailable("IAM service unavailable".into()));
                }
            }
        }
    }
    let has_scoped_policy_or_boundary = claims.contains_key("sessionPolicy")
        || claims.contains_key("sessionPolicy-extracted")
        || claims.contains_key("x-rustfs-internal-federated-policy")
        || claims.contains_key("x-rustfs-internal-federated-boundary");
    let is_owner = root_cred.as_ref().is_some_and(|root| {
        !user.credentials.parent_user.is_empty()
            && constant_time_eq(user.credentials.parent_user.as_bytes(), root.access_key.as_bytes())
            && !is_oidc
            && !has_scoped_policy_or_boundary
    });
    let secret = user.credentials.secret_key.clone();
    Ok((
        secret,
        VerifiedControlCaller {
            access_key: access_key.to_owned(),
            is_owner,
            claims,
            groups,
            is_https,
        },
    ))
}

fn verify_amz_date_and_signed_headers(parts: &http::request::Parts, sig: &SigV4Parts) -> Result<(), ExpressError> {
    let amz_date = parts
        .headers
        .get("x-amz-date")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .ok_or_else(|| ExpressError::AccessDenied("Missing x-amz-date header".into()))?;
    if amz_date.len() != 16 || !amz_date.starts_with(&sig.date_stamp) {
        return Err(ExpressError::Custom {
            status: 403,
            code: "SignatureDoesNotMatch".into(),
            message: "x-amz-date does not match SigV4 Credential date scope".into(),
        });
    }
    let parsed = PrimitiveDateTime::parse(amz_date, AMZ_DATE_FORMAT)
        .map_err(|_| ExpressError::AccessDenied("Malformed x-amz-date header".into()))?
        .assume_utc();
    let skew = (OffsetDateTime::now_utc() - parsed).whole_seconds().abs();
    if skew > MAX_SIGV4_CLOCK_SKEW_SECS {
        return Err(ExpressError::Custom {
            status: 403,
            code: "RequestTimeTooSkewed".into(),
            message: "The difference between the request time and the current time is too large".into(),
        });
    }

    // Require `host`, `x-amz-date`, and every present auth/tenant/payload `x-amz-*` header to be signed!
    for required in ["host", "x-amz-date"] {
        if !sig.signed_headers.iter().any(|h| h == required) {
            return Err(ExpressError::AccessDenied(format!("SigV4 SignedHeaders must include '{required}'")));
        }
    }
    for header_name in parts.headers.keys() {
        let lower = header_name.as_str();
        if lower.starts_with("x-amz-") && !sig.signed_headers.iter().any(|h| h == lower) {
            return Err(ExpressError::AccessDenied(format!(
                "SigV4 SignedHeaders must include present header '{lower}'"
            )));
        }
    }
    Ok(())
}

fn rfc3986_encode(raw: &str) -> String {
    let decoded = percent_decode_str(raw).decode_utf8_lossy();
    utf8_percent_encode(&decoded, AWS_RFC3986_SET).to_string()
}

fn collapse_header_whitespace(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut prev_ws = false;
    for ch in raw.trim().chars() {
        if ch == ' ' || ch == '\t' {
            if !prev_ws {
                out.push(' ');
                prev_ws = true;
            }
        } else {
            out.push(ch);
            prev_ws = false;
        }
    }
    out
}

struct SigV4Parts {
    access_key: String,
    date_stamp: String,
    region: String,
    service: String,
    signed_headers: Vec<String>,
    signature_hex: String,
}

fn parse_sigv4_header(auth: &str) -> Result<SigV4Parts, ExpressError> {
    let rest = auth
        .strip_prefix("AWS4-HMAC-SHA256 ")
        .ok_or_else(|| ExpressError::AccessDenied("Only AWS4-HMAC-SHA256 is supported".into()))?;
    let mut credential = None;
    let mut signed_headers = None;
    let mut signature = None;
    for part in rest.split(',') {
        let p = part.trim();
        if let Some(v) = p.strip_prefix("Credential=") {
            credential = Some(v.trim());
        } else if let Some(v) = p.strip_prefix("SignedHeaders=") {
            signed_headers = Some(v.trim());
        } else if let Some(v) = p.strip_prefix("Signature=") {
            signature = Some(v.trim());
        }
    }
    let cred = credential.ok_or_else(|| ExpressError::AccessDenied("Missing SigV4 Credential".into()))?;
    let sh = signed_headers.ok_or_else(|| ExpressError::AccessDenied("Missing SigV4 SignedHeaders".into()))?;
    let sig = signature.ok_or_else(|| ExpressError::AccessDenied("Missing SigV4 Signature".into()))?;
    let segments: Vec<&str> = cred.split('/').collect();
    if segments.len() != 5
        || segments[0].is_empty()
        || segments[1].len() != 8
        || !segments[1].bytes().all(|b| b.is_ascii_digit())
        || segments[2].is_empty()
        || segments[3].is_empty()
        || segments[4] != "aws4_request"
    {
        return Err(ExpressError::AccessDenied("Malformed SigV4 Credential scope".into()));
    }
    if sig.len() != 64 || !sig.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ExpressError::AccessDenied("Malformed SigV4 Signature".into()));
    }
    let parsed_headers: Vec<String> = sh.split(';').map(|s| s.to_ascii_lowercase()).collect();
    if parsed_headers.is_empty() || parsed_headers.iter().any(String::is_empty) {
        return Err(ExpressError::AccessDenied("Malformed SigV4 SignedHeaders".into()));
    }
    Ok(SigV4Parts {
        access_key: segments[0].to_owned(),
        date_stamp: segments[1].to_owned(),
        region: segments[2].to_owned(),
        service: segments[3].to_owned(),
        signed_headers: parsed_headers,
        signature_hex: sig.to_ascii_lowercase(),
    })
}

fn verify_sigv4_signature(
    parts: &http::request::Parts,
    body_bytes: &[u8],
    sig: &SigV4Parts,
    secret_key: &str,
) -> Result<(), ExpressError> {
    let amz_date = parts
        .headers
        .get("x-amz-date")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| ExpressError::AccessDenied("Missing x-amz-date header".into()))?;

    let body_hash = faster_hex::hex_string(&Sha256::digest(body_bytes));
    let payload_hash = match parts.headers.get("x-amz-content-sha256").and_then(|v| v.to_str().ok()) {
        Some("UNSIGNED-PAYLOAD") => "UNSIGNED-PAYLOAD".to_owned(),
        Some(declared) => {
            if !declared.eq_ignore_ascii_case(&body_hash) {
                return Err(ExpressError::BadDigest("x-amz-content-sha256 did not match request body digest".into()));
            }
            declared.to_ascii_lowercase()
        }
        None => body_hash,
    };

    // Canonical query string (RFC 3986 percent-encoded, sorted by key then value)
    let mut query_pairs: Vec<(String, String)> = parts
        .uri
        .query()
        .unwrap_or("")
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            (rfc3986_encode(k), rfc3986_encode(v))
        })
        .collect();
    query_pairs.sort();
    let canonical_query = query_pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");

    let mut canonical_headers = String::new();
    for hname in &sig.signed_headers {
        let mut vals: Vec<String> = parts
            .headers
            .get_all(hname.as_str())
            .iter()
            .filter_map(|v| v.to_str().ok())
            .map(collapse_header_whitespace)
            .collect();
        if vals.is_empty()
            && hname == "host"
            && let Some(auth) = parts.uri.authority()
        {
            vals.push(auth.as_str().to_owned());
        }
        canonical_headers.push_str(hname);
        canonical_headers.push(':');
        canonical_headers.push_str(&vals.join(","));
        canonical_headers.push('\n');
    }
    let signed_headers_str = sig.signed_headers.join(";");
    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        parts.method.as_str(),
        parts.uri.path(),
        canonical_query,
        canonical_headers,
        signed_headers_str,
        payload_hash
    );
    let canonical_hash = faster_hex::hex_string(&Sha256::digest(canonical_request.as_bytes()));
    let scope = format!("{}/{}/{}/aws4_request", sig.date_stamp, sig.region, sig.service);
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{canonical_hash}");

    let k_date = hmac_sha256(format!("AWS4{secret_key}").as_bytes(), sig.date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, sig.region.as_bytes());
    let k_service = hmac_sha256(&k_region, sig.service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let expected_sig = faster_hex::hex_string(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    if !constant_time_eq(expected_sig.as_bytes(), sig.signature_hex.as_bytes()) {
        return Err(ExpressError::Custom {
            status: 403,
            code: "SignatureDoesNotMatch".into(),
            message: "The request signature we calculated does not match the signature you provided".into(),
        });
    }
    Ok(())
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    rustfs_s3express::hmac_sha256(key, msg)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

async fn handle_s3_control_request<B>(req: Request<B>, server_ctx: Arc<ServerContextSlot>) -> Response<EdgeBody>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: std::fmt::Display + Send + 'static,
{
    let request_id = Uuid::new_v4().to_string();
    let (parts, body) = req.into_parts();

    let route = match parse_s3_control_route(&parts.method, parts.uri.path(), parts.uri.query()) {
        Ok(r) => r,
        Err(err) => return xml_error_response(&err, &request_id),
    };

    // Reject oversized Content-Length BEFORE auth/body read
    if let Some(cl) = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<usize>().ok())
        && cl > MAX_CONTROL_BODY_BYTES
    {
        return xml_error_response(
            &ExpressError::EntityTooLarge("S3 Control request body exceeds 2 MiB limit".into()),
            &request_id,
        );
    }

    let app_ctx = server_ctx.app_context();
    let ctx_ref = app_ctx.as_deref();
    let expected_region = current_region()
        .map(|r| r.as_str().to_owned())
        .unwrap_or_else(|| rustfs_config::RUSTFS_REGION.to_owned());

    // Pre-body & pre-engine auth preflight: unauthenticated requests never trigger engine/ECStore initialization!
    let (sig_params, secret_key, caller, account_id) = match preflight_s3_control_auth(&parts, &expected_region).await {
        Ok(v) => v,
        Err(err) => return xml_error_response(&err, &request_id),
    };

    // Stream-bounded body read (strictly capped at 2 MiB even under chunked transfer encoding!)
    tokio::pin!(body);
    let mut raw_body = Vec::new();
    while let Some(frame_res) = body.frame().await {
        match frame_res {
            Ok(frame) => {
                if let Ok(data) = frame.into_data() {
                    if raw_body.len().saturating_add(data.len()) > MAX_CONTROL_BODY_BYTES {
                        return xml_error_response(
                            &ExpressError::EntityTooLarge("S3 Control request body exceeds 2 MiB limit".into()),
                            &request_id,
                        );
                    }
                    raw_body.extend_from_slice(&data);
                }
            }
            Err(e) => {
                return xml_error_response(
                    &ExpressError::InvalidRequest(format!("Failed reading S3 Control request body: {e}")),
                    &request_id,
                );
            }
        }
    }
    let body_bytes = Bytes::from(raw_body);

    if let Err(err) = verify_sigv4_signature(&parts, &body_bytes, &sig_params, &secret_key) {
        return xml_error_response(&err, &request_id);
    }

    // Only initialize ExpressEngine / sync ECStore AFTER full SigV4 signature verification succeeds.
    let store = match current_object_store_handle_for_context(ctx_ref) {
        Some(s) => s,
        None => {
            return xml_error_response(&ExpressError::ServiceUnavailable("Storage backend unavailable".into()), &request_id);
        }
    };
    let engine = match get_or_init_express_engine(ctx_ref).await {
        Ok(e) => e,
        Err(err) => return xml_error_response(&err, &request_id),
    };

    if let Err(err) = sync_from_ecstore(&store, &engine).await {
        return xml_error_response(&err, &request_id);
    }

    // Resource-scoped `s3express:*` IAM authorization against exact canonical target ARN!
    let target_resource_arn = match &route {
        S3ControlRoute::CreateAccessPoint { name }
        | S3ControlRoute::GetAccessPoint { name }
        | S3ControlRoute::DeleteAccessPoint { name }
        | S3ControlRoute::PutAccessPointPolicy { name }
        | S3ControlRoute::GetAccessPointPolicy { name }
        | S3ControlRoute::DeleteAccessPointPolicy { name }
        | S3ControlRoute::PutAccessPointScope { name }
        | S3ControlRoute::GetAccessPointScope { name }
        | S3ControlRoute::DeleteAccessPointScope { name } => directory_access_point_arn(&engine.region, &account_id, name),
        S3ControlRoute::ListAccessPointsForDirectoryBuckets { directory_bucket, .. } => match directory_bucket {
            Some(b) => directory_bucket_arn(&engine.region, &account_id, b),
            None => "*".to_owned(),
        },
        S3ControlRoute::TagResource { resource_arn }
        | S3ControlRoute::UntagResource { resource_arn, .. }
        | S3ControlRoute::ListTagsForResource { resource_arn } => resource_arn.clone(),
    };
    if let Err(err) =
        authorize_s3_control_resource(&caller, route.iam_action(), &target_resource_arn, &engine.region, &account_id).await
    {
        return xml_error_response(&err, &request_id);
    }

    let result: Result<(StatusCode, Option<String>), ExpressError> = match route {
        S3ControlRoute::CreateAccessPoint { name } => match parse_create_access_point_xml(&body_bytes) {
            Ok(inp) => {
                // Also enforce s3express:CreateAccessPoint on the backing bucket ARN and s3express:TagResource if tags supplied
                let bucket_arn = directory_bucket_arn(&engine.region, &account_id, &inp.bucket);
                if let Err(e) = authorize_s3_control_resource(
                    &caller,
                    "s3express:CreateAccessPoint",
                    &bucket_arn,
                    &engine.region,
                    &account_id,
                )
                .await
                {
                    Err(e)
                } else if !inp.tags.is_empty()
                    && let Err(e) = authorize_s3_control_resource(
                        &caller,
                        "s3express:TagResource",
                        &target_resource_arn,
                        &engine.region,
                        &account_id,
                    )
                    .await
                {
                    Err(e)
                } else {
                    ExpressUsecase::create_access_point(ctx_ref, &account_id, &name, &inp.bucket, inp.scope, inp.tags)
                        .await
                        .map(|(arn, alias)| (StatusCode::OK, Some(render_create_access_point_xml(&arn, &alias))))
                }
            }
            Err(e) => Err(e),
        },
        S3ControlRoute::GetAccessPoint { name } => {
            let sm = engine.state.read();
            match sm.access_points.get(&(account_id.clone(), name.clone())) {
                Some(ap) => Ok((StatusCode::OK, Some(render_get_access_point_xml(ap)))),
                None => Err(ExpressError::NoSuchConfiguration(format!("Access point '{name}' not found"))),
            }
        }
        S3ControlRoute::DeleteAccessPoint { name } => {
            let res = distributed_commit(
                &store,
                &engine,
                ZonalCommand::DeleteAccessPoint {
                    account_id: account_id.clone(),
                    name,
                },
            )
            .await;
            if let Ok(rustfs_s3express::state::CommandResult::AccessPointDeleted {
                alias,
                min_scope_version,
            }) = &res
            {
                engine.sessions.bump_access_point_scope(alias, *min_scope_version);
                if let Err(err) = publish_revocation_watermark(&store, &engine).await {
                    return xml_error_response(&err, &request_id);
                }
            }
            res.map(|_| (StatusCode::OK, None))
        }
        S3ControlRoute::ListAccessPointsForDirectoryBuckets {
            directory_bucket,
            next_token,
            max_results,
        } => {
            let sm = engine.state.read();
            let mut list: Vec<_> = sm
                .access_points
                .values()
                .filter(|ap| ap.account_id == account_id)
                .filter(|ap| directory_bucket.as_deref().is_none_or(|b| ap.bucket_name == b))
                .filter(|ap| next_token.as_deref().is_none_or(|tok| ap.name.as_str() > tok))
                .collect();
            list.sort_by(|a, b| a.name.cmp(&b.name));
            let next = if list.len() > max_results {
                list.truncate(max_results);
                list.last().map(|ap| ap.name.clone())
            } else {
                None
            };
            Ok((StatusCode::OK, Some(render_list_directory_access_points_xml(&list, next.as_deref()))))
        }
        S3ControlRoute::PutAccessPointPolicy { name } => match parse_access_point_policy_xml(&body_bytes) {
            Ok(policy_json) => {
                let parsed: BucketPolicy = match serde_json::from_str(&policy_json) {
                    Ok(p) => p,
                    Err(e) => {
                        return xml_error_response(
                            &ExpressError::Custom {
                                status: 400,
                                code: "MalformedPolicy".into(),
                                message: format!("Invalid access point policy document: {e}"),
                            },
                            &request_id,
                        );
                    }
                };
                if let Err(e) = parsed.is_valid() {
                    return xml_error_response(
                        &ExpressError::Custom {
                            status: 400,
                            code: "MalformedPolicy".into(),
                            message: format!("Invalid access point policy: {e}"),
                        },
                        &request_id,
                    );
                }
                let res = distributed_commit(
                    &store,
                    &engine,
                    ZonalCommand::PutAccessPointPolicy {
                        account_id: account_id.clone(),
                        name: name.clone(),
                        policy_json,
                    },
                )
                .await;
                if res.is_ok() {
                    let bump = engine
                        .state
                        .read()
                        .access_points
                        .get(&(account_id, name))
                        .map(|ap| (ap.alias.clone(), ap.scope_version));
                    if let Some((alias, scope_ver)) = bump {
                        engine.sessions.bump_access_point_scope(&alias, scope_ver);
                        if let Err(err) = publish_revocation_watermark(&store, &engine).await {
                            return xml_error_response(&err, &request_id);
                        }
                    }
                }
                res.map(|_| (StatusCode::OK, None))
            }
            Err(e) => Err(e),
        },
        S3ControlRoute::GetAccessPointPolicy { name } => {
            let sm = engine.state.read();
            match sm.access_points.get(&(account_id, name.clone())) {
                Some(ap) => match &ap.policy_json {
                    Some(p) => Ok((StatusCode::OK, Some(render_get_access_point_policy_xml(p)))),
                    None => Err(ExpressError::NoSuchConfiguration(format!("Access point '{name}' has no policy"))),
                },
                None => Err(ExpressError::NoSuchConfiguration(format!("Access point '{name}' not found"))),
            }
        }
        S3ControlRoute::DeleteAccessPointPolicy { name } => {
            let res = distributed_commit(
                &store,
                &engine,
                ZonalCommand::DeleteAccessPointPolicy {
                    account_id: account_id.clone(),
                    name: name.clone(),
                },
            )
            .await;
            if res.is_ok() {
                let bump = engine
                    .state
                    .read()
                    .access_points
                    .get(&(account_id, name))
                    .map(|ap| (ap.alias.clone(), ap.scope_version));
                if let Some((alias, scope_ver)) = bump {
                    engine.sessions.bump_access_point_scope(&alias, scope_ver);
                    if let Err(err) = publish_revocation_watermark(&store, &engine).await {
                        return xml_error_response(&err, &request_id);
                    }
                }
            }
            res.map(|_| (StatusCode::OK, None))
        }
        S3ControlRoute::PutAccessPointScope { name } => match parse_access_point_scope_xml(&body_bytes) {
            Ok(scope) => {
                let res = distributed_commit(
                    &store,
                    &engine,
                    ZonalCommand::PutAccessPointScope {
                        account_id: account_id.clone(),
                        name: name.clone(),
                        scope,
                    },
                )
                .await;
                if res.is_ok() {
                    let bump = engine
                        .state
                        .read()
                        .access_points
                        .get(&(account_id, name))
                        .map(|ap| (ap.alias.clone(), ap.scope_version));
                    if let Some((alias, scope_ver)) = bump {
                        engine.sessions.bump_access_point_scope(&alias, scope_ver);
                        if let Err(err) = publish_revocation_watermark(&store, &engine).await {
                            return xml_error_response(&err, &request_id);
                        }
                    }
                }
                res.map(|_| (StatusCode::OK, None))
            }
            Err(e) => Err(e),
        },
        S3ControlRoute::GetAccessPointScope { name } => {
            let sm = engine.state.read();
            match sm.access_points.get(&(account_id, name.clone())) {
                Some(ap) => match &ap.scope {
                    Some(s) => Ok((StatusCode::OK, Some(render_get_access_point_scope_xml(s)))),
                    None => Err(ExpressError::NoSuchConfiguration(format!("Access point '{name}' has no scope"))),
                },
                None => Err(ExpressError::NoSuchConfiguration(format!("Access point '{name}' not found"))),
            }
        }
        S3ControlRoute::DeleteAccessPointScope { name } => {
            let res = distributed_commit(
                &store,
                &engine,
                ZonalCommand::DeleteAccessPointScope {
                    account_id: account_id.clone(),
                    name: name.clone(),
                },
            )
            .await;
            if res.is_ok() {
                let bump = engine
                    .state
                    .read()
                    .access_points
                    .get(&(account_id, name))
                    .map(|ap| (ap.alias.clone(), ap.scope_version));
                if let Some((alias, scope_ver)) = bump {
                    engine.sessions.bump_access_point_scope(&alias, scope_ver);
                    if let Err(err) = publish_revocation_watermark(&store, &engine).await {
                        return xml_error_response(&err, &request_id);
                    }
                }
            }
            res.map(|_| (StatusCode::OK, None))
        }
        S3ControlRoute::TagResource { resource_arn } => match parse_tag_resource_xml(&body_bytes) {
            Ok(tags) => distributed_commit(&store, &engine, ZonalCommand::TagResource { resource_arn, tags })
                .await
                .map(|_| (StatusCode::NO_CONTENT, None)),
            Err(e) => Err(e),
        },
        S3ControlRoute::UntagResource { resource_arn, tag_keys } => {
            distributed_commit(&store, &engine, ZonalCommand::UntagResource { resource_arn, tag_keys })
                .await
                .map(|_| (StatusCode::NO_CONTENT, None))
        }
        S3ControlRoute::ListTagsForResource { resource_arn } => {
            let sm = engine.state.read();
            let tags = sm
                .buckets
                .values()
                .find(|b| b.state == rustfs_s3express::state::DirectoryBucketState::Active && b.arn == resource_arn)
                .map(|b| b.tags.clone())
                .or_else(|| {
                    sm.access_points
                        .values()
                        .find(|ap| ap.arn == resource_arn)
                        .map(|ap| ap.tags.clone())
                });
            match tags {
                Some(t) => Ok((StatusCode::OK, Some(render_list_tags_xml(&t)))),
                None => Err(ExpressError::NoSuchBucket(format!("Resource ARN '{resource_arn}' not found"))),
            }
        }
    };

    match result {
        Ok((status, maybe_xml)) => {
            let mut builder = Response::builder().status(status).header("x-amz-request-id", &request_id);
            if let Some(xml) = maybe_xml {
                builder = builder.header(header::CONTENT_TYPE, "application/xml");
                builder
                    .body(EdgeBody::new(Body::from(xml.into_bytes())))
                    .unwrap_or_else(|_| Response::new(EdgeBody::new(Body::empty())))
            } else {
                builder
                    .body(EdgeBody::new(Body::empty()))
                    .unwrap_or_else(|_| Response::new(EdgeBody::new(Body::empty())))
            }
        }
        Err(err) => xml_error_response(&err, &request_id),
    }
}

fn xml_error_response(err: &ExpressError, request_id: &str) -> Response<EdgeBody> {
    let status = StatusCode::from_u16(err.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/xml")
        .header("x-amz-request-id", request_id)
        .body(EdgeBody::new(Body::from(err.to_xml(request_id).into_bytes())))
        .unwrap_or_else(|_| Response::new(EdgeBody::new(Body::empty())))
}

#[cfg(test)]
mod properties;
