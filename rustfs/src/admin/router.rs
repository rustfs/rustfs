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

use super::route_table::{
    RouteTable, canonicalize_admin_path, is_admin_v4_fallback_path, is_admin_v5_path, is_console_api_path, is_management_path,
    route_key, route_key_canonical,
};
use super::storage_api::config::read_admin_config_without_migrate;
use crate::admin::console::is_console_path;
#[cfg(test)]
use crate::admin::console::make_console_server;
use crate::admin::handlers::oidc::{is_oidc_path, is_v5_oidc_request};
use crate::admin::handlers::s3_extension;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation as OwnedOperation};
use crate::admin::runtime_sources::{ServerContextSlot, current_object_store_handle, current_region, current_server_config};
use crate::admin::storage_api::access::ReqInfo;
use crate::admin::utils::{parse_query_pairs, query_value_exact, query_values_exact};
use crate::app::object_usecase::{GetObjectFields, GetObjectOutputFacts};
use crate::app::{Answered, RequestEnvelope};
#[cfg(test)]
use crate::app::{RequestCredentials, RequestHead};
use crate::auth::{check_key_valid, constant_time_eq, get_session_token, reject_unsigned_amz_headers_on_sigv4_request};
use crate::license::license_check;
#[cfg(test)]
use crate::server::is_table_catalog_path;
use crate::server::{ADMIN_PREFIX, HEALTH_PREFIX, HEALTH_READY_PATH, is_control_plane_route, is_sts_query_request};
use futures::future::BoxFuture;
use http::HeaderValue;
use http::header::HeaderName;
use hyper::HeaderMap;
use hyper::Method;
use hyper::StatusCode;
use hyper::Uri;
#[cfg(test)]
use hyper::http::Extensions;
use matchit::Params;
use reqwest::Url;
use rustfs_config::notify::NOTIFY_WEBHOOK_SUB_SYS;
use rustfs_config::server_config::Config;
use rustfs_config::{
    ENABLE_KEY, ENV_OBJECT_LAMBDA_SOURCE_ORIGIN, WEBHOOK_AUTH_TOKEN, WEBHOOK_CLIENT_CA, WEBHOOK_CLIENT_CERT, WEBHOOK_CLIENT_KEY,
    WEBHOOK_ENDPOINT, WEBHOOK_SKIP_TLS_VERIFY,
};
use rustfs_gateway_dialect_rustfs_admin::{RouteRecord, ops};
use rustfs_madmin::utils::parse_duration;
use rustfs_notify::notification_system;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_signer::pre_sign_v4;
use rustfs_utils::egress::{OutboundDnsResolver, OutboundPolicy};
use rustfs_utils::http::headers::{
    AMZ_CHECKSUM_CRC32, AMZ_CHECKSUM_CRC32C, AMZ_CHECKSUM_CRC64NVME, AMZ_CHECKSUM_SHA1, AMZ_CHECKSUM_SHA256, AMZ_CHECKSUM_TYPE,
};
#[cfg(test)]
use s3s::Body;
#[cfg(test)]
use s3s::S3Request;
#[cfg(test)]
use s3s::S3Response;
#[cfg(test)]
use s3s::auth::SigV4PathEncoding;
#[cfg(test)]
use s3s::route::S3Route;
use std::sync::Arc;
use time::OffsetDateTime;
use tokio::time::Duration;
#[cfg(test)]
use tower::Service;
use tracing::{error, warn};
use url::form_urlencoded;
use uuid::Uuid;

pub const ADMIN_OBJECT_ZIP_DOWNLOADS_PATH: &str = "/v3/object-zip-downloads";
pub(crate) const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_OBJECT_LAMBDA: &str = "object_lambda";
pub(crate) const EVENT_ADMIN_ROUTER_STATE: &str = "admin_router_state";

#[derive(Debug, Clone)]
struct ObjectLambdaWebhookConfig {
    endpoint: Url,
    auth_token: String,
    client_cert: String,
    client_key: String,
    client_ca: String,
    skip_tls_verify: bool,
    response_header_timeout: Option<Duration>,
    outbound_resolver: OutboundDnsResolver,
}

const LAMBDA_WEBHOOK_SUB_SYS: &str = "lambda_webhook";
const WEBHOOK_RESPONSE_HEADER_TIMEOUT: &str = "response_header_timeout";
const OBJECT_LAMBDA_PRESIGN_EXPIRES_SECS: i64 = 3600;

fn has_bucket_and_object_path(path: &str) -> bool {
    let Some(path) = path.strip_prefix('/') else {
        return false;
    };
    let Some((bucket, object)) = path.split_once('/') else {
        return false;
    };
    !bucket.is_empty() && !object.is_empty()
}

fn extract_bucket_object_path(path: &str) -> Option<(String, String)> {
    let path = path.strip_prefix('/')?;
    let (bucket, object) = path.split_once('/')?;
    if bucket.is_empty() || object.is_empty() {
        return None;
    }
    Some((bucket.to_string(), object.to_string()))
}

fn has_lambda_arn_query_key(uri: &Uri) -> bool {
    let Some(query) = uri.query() else {
        return false;
    };
    if !query.contains("lambdaArn") && !query.contains('%') {
        return false;
    }
    form_urlencoded::parse(query.as_bytes()).any(|(k, _)| k.as_ref() == "lambdaArn")
}

/// Fast check for `GET /{bucket}/{key}?lambdaArn=…` routing precedence.
///
/// Avoids query parsing and allocation whenever the query string contains neither
/// a literal `"lambdaArn"` substring nor a `'%'` percent-escape.
pub(crate) fn is_object_lambda_request(method: &Method, uri: &Uri) -> bool {
    method == Method::GET
        && has_lambda_arn_query_key(uri)
        && !is_management_path(uri.path())
        && has_bucket_and_object_path(uri.path())
}

/// The bucket and key an object lambda request names: `GET /{bucket}/{key}?lambdaArn=…`.
fn parse_object_lambda_request(method: &Method, uri: &Uri) -> Option<(String, String)> {
    if method != Method::GET || !has_lambda_arn_query_key(uri) || is_management_path(uri.path()) {
        return None;
    }
    extract_bucket_object_path(uri.path())
}

fn validate_object_lambda_query(uri: &Uri) -> S3Result<()> {
    let lambda_arns = query_values_exact(uri, "lambdaArn");
    if lambda_arns.len() != 1 || lambda_arns[0].trim().is_empty() {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            "lambdaArn query parameter must be provided exactly once",
        ));
    }

    let lambda_arn = lambda_arns[0].trim();
    let arn_parts = lambda_arn.split(':').collect::<Vec<_>>();
    let is_valid_arn = arn_parts.len() >= 6 && arn_parts[0] == "arn" && !arn_parts[1].is_empty() && !arn_parts[2].is_empty();
    if !is_valid_arn {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            "lambdaArn query parameter must be a valid ARN string",
        ));
    }
    Ok(())
}

fn query_pairs_without_key(uri: &Uri, excluded_key: &str) -> Vec<(String, String)> {
    parse_query_pairs(uri)
        .into_iter()
        .filter(|(key, _)| key != excluded_key)
        .collect()
}

fn uri_without_query_key(uri: &Uri, excluded_key: &str) -> S3Result<Uri> {
    let filtered = query_pairs_without_key(uri, excluded_key);
    let mut parts = uri.clone().into_parts();
    parts.path_and_query = if filtered.is_empty() {
        Some(
            uri.path()
                .parse()
                .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidRequest, "failed to rebuild request URI"))?,
        )
    } else {
        let query = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(filtered.iter().map(|(key, value)| (key.as_str(), value.as_str())))
            .finish();
        Some(
            format!("{}?{}", uri.path(), query)
                .parse()
                .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidRequest, "failed to rebuild request URI"))?,
        )
    };
    Uri::from_parts(parts).map_err(|_| S3Error::with_message(S3ErrorCode::InvalidRequest, "failed to rebuild request URI"))
}

fn parse_optional_header(headers: &HeaderMap, name: HeaderName) -> S3Result<Option<String>> {
    headers
        .get(name)
        .map(|value| {
            value
                .to_str()
                .map(|parsed| parsed.to_string())
                .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidRequest, "request header contains invalid utf-8"))
        })
        .transpose()
}

fn build_object_lambda_get_request(req: &RequestEnvelope, bucket: &str, object: &str) -> S3Result<(Uri, GetObjectFields)> {
    let filtered_uri = uri_without_query_key(req.uri(), "lambdaArn")?;
    let part_number = query_value_exact(&filtered_uri, "partNumber")
        .filter(|value| !value.is_empty())
        .map(|value| {
            value.parse::<i32>().map_err(|_| {
                S3Error::with_message(S3ErrorCode::InvalidArgument, "partNumber query parameter must be a positive integer")
            })
        })
        .transpose()?;
    let version_id = query_value_exact(&filtered_uri, "versionId").filter(|value| !value.is_empty());
    let range = parse_optional_header(req.headers(), http::header::RANGE)?
        .map(|value| {
            GetObjectFields::parse_range(&value)
                .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidArgument, "Range header is invalid"))
        })
        .transpose()?;

    // The use case evaluates condition and encryption algorithm headers on the envelope.
    let headers = req.headers();
    for name in [http::header::IF_MATCH, http::header::IF_NONE_MATCH] {
        if parse_optional_header(headers, name)?.is_some_and(|v| !GetObjectFields::valid_etag_condition(v.as_bytes())) {
            return Err(s3_error!(InvalidRequest, "request etag condition header is invalid"));
        }
    }
    for name in [http::header::IF_MODIFIED_SINCE, http::header::IF_UNMODIFIED_SINCE] {
        if parse_optional_header(headers, name)?.is_some_and(|v| !GetObjectFields::valid_date_condition(&v)) {
            return Err(s3_error!(InvalidRequest, "request timestamp header is invalid"));
        }
    }
    let _algorithm = parse_optional_header(headers, HeaderName::from_static("x-amz-server-side-encryption-customer-algorithm"))?;
    let input = GetObjectFields {
        bucket: bucket.to_owned(),
        key: object.to_owned(),
        part_number,
        version_id,
        range,
        sse_customer_key: parse_optional_header(headers, HeaderName::from_static("x-amz-server-side-encryption-customer-key"))?,
        sse_customer_key_md5: parse_optional_header(
            headers,
            HeaderName::from_static("x-amz-server-side-encryption-customer-key-md5"),
        )?,
    };
    Ok((filtered_uri, input))
}

fn parse_object_lambda_arn(uri: &Uri) -> S3Result<rustfs_targets::arn::ARN> {
    let lambda_arn = query_value_exact(uri, "lambdaArn")
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            S3Error::with_message(S3ErrorCode::InvalidRequest, "lambdaArn query parameter must be provided exactly once")
        })?;

    lambda_arn.parse::<rustfs_targets::arn::ARN>().map_err(|_| {
        S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            "lambdaArn query parameter must reference a supported target ARN",
        )
    })
}

fn config_enable_is_on(value: &str) -> bool {
    matches!(value.trim().to_ascii_lowercase().as_str(), "on" | "true" | "yes" | "1")
}

fn resolve_object_lambda_webhook_config_from_server_config(
    config: &Config,
    arn: &rustfs_targets::arn::ARN,
) -> S3Result<ObjectLambdaWebhookConfig> {
    let target_name = arn.target_id.name.to_ascii_lowercase();
    if target_name != "webhook" && !target_name.starts_with("webhook-") {
        return Err(S3Error::with_message(
            S3ErrorCode::NotImplemented,
            "object lambda target type is not supported",
        ));
    }

    let subsystem = config
        .0
        .get(LAMBDA_WEBHOOK_SUB_SYS)
        .or_else(|| config.0.get(NOTIFY_WEBHOOK_SUB_SYS))
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidRequest, "object lambda webhook subsystem is not configured"))?;
    let kvs = subsystem
        .get(&arn.target_id.id)
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidRequest, "object lambda target is not configured"))?;

    if !config_enable_is_on(&kvs.get(ENABLE_KEY)) {
        return Err(S3Error::with_message(S3ErrorCode::InvalidRequest, "object lambda target is disabled"));
    }

    let endpoint = kvs.lookup(WEBHOOK_ENDPOINT).unwrap_or_default();
    if endpoint.trim().is_empty() {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            "object lambda target endpoint is empty",
        ));
    }

    let response_header_timeout = match kvs.lookup(WEBHOOK_RESPONSE_HEADER_TIMEOUT) {
        Some(value) if value.trim().is_empty() => None,
        Some(value) => Some(parse_duration(&value).map_err(|_| {
            S3Error::with_message(S3ErrorCode::InvalidRequest, "object lambda target response_header_timeout is invalid")
        })?),
        None => None,
    };

    let parsed_endpoint = Url::parse(&endpoint)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidRequest, "object lambda target endpoint is invalid"))?;
    let outbound_resolver = outbound_policy()?
        .resolver_for(&parsed_endpoint)
        .map_err(|err| s3_error!(InvalidRequest, "object lambda target endpoint is not allowed: {}", err))?;

    Ok(ObjectLambdaWebhookConfig {
        endpoint: parsed_endpoint,
        auth_token: kvs.lookup(WEBHOOK_AUTH_TOKEN).unwrap_or_default(),
        client_cert: kvs.lookup(WEBHOOK_CLIENT_CERT).unwrap_or_default(),
        client_key: kvs.lookup(WEBHOOK_CLIENT_KEY).unwrap_or_default(),
        client_ca: kvs.lookup(WEBHOOK_CLIENT_CA).unwrap_or_default(),
        skip_tls_verify: config_enable_is_on(&kvs.lookup(WEBHOOK_SKIP_TLS_VERIFY).unwrap_or_default()),
        response_header_timeout,
        outbound_resolver,
    })
}

fn load_current_server_config() -> BoxFuture<'static, S3Result<Config>> {
    Box::pin(async move {
        if let Some(system) = notification_system() {
            return Ok(system.config_snapshot().await);
        }

        if let Some(store) = current_object_store_handle() {
            match read_admin_config_without_migrate(store).await {
                Ok(config) => return Ok(config),
                Err(err) => {
                    warn!(
                        event = EVENT_ADMIN_ROUTER_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_OBJECT_LAMBDA,
                        result = "config_reload_failed",
                        error = %err,
                        "admin router state"
                    );
                }
            }
        }

        let config = current_server_config()
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "server config is not initialized"))?;
        Ok(config)
    })
}

fn resolve_object_lambda_webhook_config(uri: &Uri) -> BoxFuture<'_, S3Result<ObjectLambdaWebhookConfig>> {
    Box::pin(async move {
        let config = load_current_server_config().await?;
        let arn = parse_object_lambda_arn(uri)?;
        resolve_object_lambda_webhook_config_from_server_config(&config, &arn)
    })
}

fn build_object_lambda_http_client(config: &ObjectLambdaWebhookConfig) -> S3Result<reqwest::Client> {
    build_object_lambda_http_client_with_resolver(config, config.outbound_resolver.clone())
}

fn build_object_lambda_http_client_with_resolver(
    config: &ObjectLambdaWebhookConfig,
    resolver: impl reqwest::dns::Resolve + 'static,
) -> S3Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .dns_resolver(resolver)
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(rustfs_targets::get_user_agent(rustfs_targets::ServiceType::Basis));

    if let Some(timeout) = config.response_header_timeout {
        builder = builder.timeout(timeout);
    }

    if config.skip_tls_verify {
        warn!(
            event = EVENT_ADMIN_ROUTER_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_OBJECT_LAMBDA,
            result = "tls_verification_disabled",
            endpoint_origin = %config.endpoint.origin().ascii_serialization(),
            "admin router state"
        );
        builder = builder.danger_accept_invalid_certs(true);
    } else if !config.client_ca.is_empty() {
        let ca_pem = std::fs::read(&config.client_ca).map_err(|e| {
            S3Error::with_message(S3ErrorCode::InternalError, format!("failed to read object lambda client_ca: {e}"))
        })?;
        let ca = reqwest::Certificate::from_pem(&ca_pem).map_err(|e| {
            S3Error::with_message(S3ErrorCode::InternalError, format!("failed to parse object lambda client_ca: {e}"))
        })?;
        builder = builder.add_root_certificate(ca);
    }

    if !config.client_cert.is_empty() || !config.client_key.is_empty() {
        if config.client_cert.is_empty() || config.client_key.is_empty() {
            return Err(s3_error!(
                InvalidRequest,
                "object lambda client_cert and client_key must be configured together"
            ));
        }

        let cert = std::fs::read(&config.client_cert).map_err(|e| {
            S3Error::with_message(S3ErrorCode::InternalError, format!("failed to read object lambda client_cert: {e}"))
        })?;
        let key = std::fs::read(&config.client_key).map_err(|e| {
            S3Error::with_message(S3ErrorCode::InternalError, format!("failed to read object lambda client_key: {e}"))
        })?;
        let identity = reqwest::Identity::from_pem(&[cert, key].concat()).map_err(|e| {
            S3Error::with_message(S3ErrorCode::InternalError, format!("failed to build object lambda client identity: {e}"))
        })?;
        builder = builder.identity(identity);
    }

    builder
        .build()
        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("failed to build object lambda http client: {e}")))
}

fn send_object_lambda_request(request: reqwest::RequestBuilder) -> BoxFuture<'static, S3Result<reqwest::Response>> {
    Box::pin(async move {
        request
            .send()
            .await
            .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "object lambda target request failed"))
    })
}

fn outbound_policy() -> S3Result<&'static OutboundPolicy> {
    OutboundPolicy::from_env_cached().map_err(|err| s3_error!(InvalidRequest, "invalid outbound policy: {}", err))
}

fn build_object_lambda_source_url(req: &RequestEnvelope) -> S3Result<String> {
    let credentials = req.credentials().ok_or_else(|| {
        S3Error::with_message(S3ErrorCode::AccessDenied, "object lambda source URL requires authenticated credentials")
    })?;
    let secret_key = credentials.secret_key().ok_or_else(|| {
        S3Error::with_message(S3ErrorCode::AccessDenied, "object lambda source URL requires signing credentials")
    })?;
    // The webhook fetches this signed URL. Only the object path and query come from the request.
    let origin = rustfs_utils::get_env_opt_str(ENV_OBJECT_LAMBDA_SOURCE_ORIGIN)
        .and_then(|raw| Url::parse(&raw).ok())
        .filter(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.has_host()
                && url.username().is_empty()
                && url.password().is_none()
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().is_none()
        })
        .ok_or_else(|| {
            S3Error::with_message(S3ErrorCode::ServiceUnavailable, "object lambda requires a configured S3 source origin")
        })?;
    let filtered_uri = uri_without_query_key(req.uri(), "lambdaArn")?;
    let path_and_query = filtered_uri
        .path_and_query()
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidRequest, "object lambda source URL requires an object path"))?;
    let source_uri = Uri::builder()
        .scheme(origin.scheme())
        .authority(origin.authority())
        .path_and_query(path_and_query.clone())
        .build()
        .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidRequest, "failed to construct object lambda source URL"))?;
    let region = req
        .region()
        .map(str::to_owned)
        .or_else(|| current_region().map(|region| region.as_str().to_owned()))
        .unwrap_or_else(|| "us-east-1".to_string());
    let session_token = get_session_token(req.uri(), req.headers()).unwrap_or_default().to_string();

    let presigned = pre_sign_v4(
        http::Request::builder()
            .method(Method::GET)
            .uri(source_uri)
            .header(http::header::HOST, origin.authority())
            .body(())
            .map_err(|e| {
                S3Error::with_message(S3ErrorCode::InvalidRequest, format!("failed to build object lambda source request: {e}"))
            })?,
        credentials.access_key(),
        secret_key,
        &session_token,
        &region,
        OBJECT_LAMBDA_PRESIGN_EXPIRES_SECS,
        OffsetDateTime::now_utc(),
    );

    Ok(presigned.uri().to_string())
}

fn build_object_lambda_event_payload(
    req: &RequestEnvelope,
    lambda_arn: &str,
    input_s3_url: &str,
    output_route: &str,
    output_token: &str,
) -> S3Result<Vec<u8>> {
    // Route outbound webhook headers through the shared redaction helper used
    // by audit and notification sinks so credential-bearing headers (SSE-C
    // keys, Authorization, session tokens, cookies) are redacted before
    // leaving the process.
    let request_headers = rustfs_targets::extract_params_header(req.headers())
        .into_iter()
        .collect::<std::collections::BTreeMap<_, _>>();

    serde_json::to_vec(&serde_json::json!({
        "getObjectContext": {
            "inputS3Url": input_s3_url,
            "outputRoute": output_route,
            "outputToken": output_token,
        },
        "configuration": {
            "accessPointArn": lambda_arn,
        },
        "userRequest": {
            "url": req.uri().to_string(),
            "headers": request_headers,
        },
        "protocolVersion": "rustfs-object-lambda-1.0",
    }))
    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("failed to serialize object lambda payload: {e}")))
}

fn validate_object_lambda_response_auth_headers(headers: &HeaderMap, output_route: &str, output_token: &str) -> S3Result<()> {
    let route = headers
        .get("x-amz-request-route")
        .and_then(|value| value.to_str().ok())
        .map(str::trim);
    let token = headers
        .get("x-amz-request-token")
        .and_then(|value| value.to_str().ok())
        .map(str::trim);

    if route.is_some_and(|route| constant_time_eq(route, output_route))
        && token.is_some_and(|token| constant_time_eq(token, output_token))
    {
        return Ok(());
    }

    Err(s3_error!(
        InvalidRequest,
        "object lambda target response is missing or contains invalid authorization headers"
    ))
}

fn insert_string_header(headers: &mut HeaderMap, name: HeaderName, value: String) -> S3Result<()> {
    let header_value = HeaderValue::from_str(&value)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "failed to build response header value"))?;
    headers.insert(name, header_value);
    Ok(())
}

fn insert_opaque_header(headers: &mut HeaderMap, name: HeaderName, value: &str) -> S3Result<()> {
    let header_value = HeaderValue::from_bytes(value.as_bytes())
        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "failed to build response header value"))?;
    headers.insert(name, header_value);
    Ok(())
}

fn build_get_object_response_headers(facts: &GetObjectOutputFacts, mut headers: HeaderMap) -> S3Result<HeaderMap> {
    let output = &facts.dto;

    if let Some(accept_ranges) = &output.accept_ranges {
        insert_string_header(&mut headers, http::header::ACCEPT_RANGES, accept_ranges.clone())?;
    }
    if let Some(cache_control) = &output.cache_control {
        insert_opaque_header(&mut headers, http::header::CACHE_CONTROL, cache_control)?;
    }
    if let Some(content_disposition) = &output.content_disposition {
        insert_opaque_header(&mut headers, http::header::CONTENT_DISPOSITION, content_disposition)?;
    }
    if let Some(content_encoding) = &output.content_encoding {
        insert_opaque_header(&mut headers, http::header::CONTENT_ENCODING, content_encoding)?;
    }
    if let Some(content_language) = &output.content_language {
        insert_opaque_header(&mut headers, http::header::CONTENT_LANGUAGE, content_language)?;
    }
    if let Some(content_length) = output.content_length {
        insert_string_header(&mut headers, http::header::CONTENT_LENGTH, content_length.to_string())?;
    }
    if let Some(content_range) = &output.content_range {
        insert_string_header(&mut headers, http::header::CONTENT_RANGE, content_range.clone())?;
    }
    if let Some(content_type) = &output.content_type {
        insert_opaque_header(&mut headers, http::header::CONTENT_TYPE, content_type)?;
    }
    if let Some(etag) = &facts.etag {
        headers.insert(
            http::header::ETAG,
            etag.to_http_header()
                .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "invalid etag"))?,
        );
    }
    if let Some(last_modified) = &output.last_modified {
        insert_string_header(
            &mut headers,
            http::header::LAST_MODIFIED,
            last_modified
                .render(rustfs_gateway_types::TimestampFormat::HttpDate)
                .map_err(|_| s3_error!(InternalError, "failed to format timestamp header"))?,
        )?;
    }
    if let Some(expires) = &output.expires {
        insert_opaque_header(&mut headers, http::header::EXPIRES, expires.as_str())?;
    }
    if let Some(version_id) = &output.version_id {
        insert_string_header(&mut headers, HeaderName::from_static("x-amz-version-id"), version_id.clone())?;
    }
    if let Some(server_side_encryption) = &output.server_side_encryption {
        insert_string_header(
            &mut headers,
            HeaderName::from_static("x-amz-server-side-encryption"),
            server_side_encryption.as_str().to_string(),
        )?;
    }
    if let Some(sse_customer_algorithm) = &output.sse_customer_algorithm {
        insert_string_header(
            &mut headers,
            HeaderName::from_static("x-amz-server-side-encryption-customer-algorithm"),
            sse_customer_algorithm.clone(),
        )?;
    }
    if let Some(sse_customer_key_md5) = &output.sse_customer_key_md5 {
        insert_string_header(
            &mut headers,
            HeaderName::from_static("x-amz-server-side-encryption-customer-key-md5"),
            sse_customer_key_md5.clone(),
        )?;
    }
    if let Some(sse_kms_key_id) = &output.ssekms_key_id {
        insert_string_header(
            &mut headers,
            HeaderName::from_static("x-amz-server-side-encryption-aws-kms-key-id"),
            sse_kms_key_id.clone(),
        )?;
    }
    if let Some(checksum_crc32) = &output.checksum_crc32 {
        insert_string_header(&mut headers, HeaderName::from_static(AMZ_CHECKSUM_CRC32), checksum_crc32.clone())?;
    }
    if let Some(checksum_crc32c) = &output.checksum_crc32c {
        insert_string_header(&mut headers, HeaderName::from_static(AMZ_CHECKSUM_CRC32C), checksum_crc32c.clone())?;
    }
    if let Some(checksum_crc64nvme) = &output.checksum_crc64nvme {
        insert_string_header(&mut headers, HeaderName::from_static(AMZ_CHECKSUM_CRC64NVME), checksum_crc64nvme.clone())?;
    }
    if let Some(checksum_sha1) = &output.checksum_sha1 {
        insert_string_header(&mut headers, HeaderName::from_static(AMZ_CHECKSUM_SHA1), checksum_sha1.clone())?;
    }
    if let Some(checksum_sha256) = &output.checksum_sha256 {
        insert_string_header(&mut headers, HeaderName::from_static(AMZ_CHECKSUM_SHA256), checksum_sha256.clone())?;
    }
    if let Some(checksum_type) = &output.checksum_type {
        insert_string_header(
            &mut headers,
            HeaderName::from_static(AMZ_CHECKSUM_TYPE),
            checksum_type.as_str().to_string(),
        )?;
    }
    if let Some(storage_class) = &output.storage_class {
        insert_string_header(
            &mut headers,
            HeaderName::from_static("x-amz-storage-class"),
            storage_class.as_str().to_string(),
        )?;
    }
    if let Some(tag_count) = output.tag_count {
        insert_string_header(&mut headers, HeaderName::from_static("x-amz-tagging-count"), tag_count.to_string())?;
    }
    if let Some(expiration) = &output.expiration {
        insert_opaque_header(&mut headers, HeaderName::from_static("x-amz-expiration"), expiration.as_str())?;
    }
    if let Some(restore) = &output.restore {
        insert_string_header(&mut headers, HeaderName::from_static("x-amz-restore"), restore.clone())?;
    }

    for (key, value) in &output.metadata {
        let header_name = format!("x-amz-meta-{key}");
        if let Ok(parsed_name) = HeaderName::from_bytes(header_name.as_bytes()) {
            let encoded = rustfs_gateway_http::encode_metadata_value(value)
                .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "failed to build metadata response header"))?;
            let parsed_value = HeaderValue::from_str(encoded.as_ref())
                .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "failed to build metadata response header"))?;
            headers.insert(parsed_name, parsed_value);
        }
    }

    Ok(headers)
}

fn clear_object_lambda_variant_headers(headers: &mut HeaderMap) {
    for name in [
        http::header::ACCEPT_RANGES,
        http::header::CACHE_CONTROL,
        http::header::CONTENT_DISPOSITION,
        http::header::CONTENT_ENCODING,
        http::header::CONTENT_LANGUAGE,
        http::header::CONTENT_LENGTH,
        http::header::CONTENT_RANGE,
        http::header::CONTENT_TYPE,
        http::header::ETAG,
        http::header::LAST_MODIFIED,
        http::header::EXPIRES,
        HeaderName::from_static(AMZ_CHECKSUM_CRC32),
        HeaderName::from_static(AMZ_CHECKSUM_CRC32C),
        HeaderName::from_static(AMZ_CHECKSUM_CRC64NVME),
        HeaderName::from_static(AMZ_CHECKSUM_SHA1),
        HeaderName::from_static(AMZ_CHECKSUM_SHA256),
        HeaderName::from_static(AMZ_CHECKSUM_TYPE),
        HeaderName::from_static("x-amz-tagging-count"),
        HeaderName::from_static("x-amz-request-route"),
        HeaderName::from_static("x-amz-request-token"),
    ] {
        headers.remove(name);
    }

    let metadata_headers = headers
        .keys()
        .filter(|name| name.as_str().starts_with("x-amz-meta-"))
        .cloned()
        .collect::<Vec<_>>();
    for name in metadata_headers {
        headers.remove(name);
    }
}

fn is_disallowed_object_lambda_response_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn build_object_lambda_passthrough_response(
    mut response_headers: HeaderMap,
    lambda_headers: &HeaderMap,
    status: StatusCode,
    body: rustfs_s3_types::Body,
) -> AdminResponse {
    clear_object_lambda_variant_headers(&mut response_headers);
    for (name, value) in lambda_headers {
        if !is_disallowed_object_lambda_response_header(name) && name != "x-amz-request-route" && name != "x-amz-request-token" {
            response_headers.insert(name.clone(), value.clone());
        }
    }

    AdminResponse::with_headers(status, body, response_headers)
}

fn invoke_object_lambda_target<'a>(
    req: &'a RequestEnvelope,
    bucket: &'a str,
    object: &'a str,
    get_resp: Answered<GetObjectOutputFacts>,
) -> BoxFuture<'a, S3Result<AdminResponse>> {
    Box::pin(async move {
        let lambda_config = resolve_object_lambda_webhook_config(req.uri()).await?;
        let client = build_object_lambda_http_client(&lambda_config)?;
        let lambda_arn = query_value_exact(req.uri(), "lambdaArn")
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                S3Error::with_message(S3ErrorCode::InvalidRequest, "lambdaArn query parameter must be provided exactly once")
            })?;
        let input_s3_url = build_object_lambda_source_url(req)?;
        let output_route = Uuid::new_v4().to_string();
        let output_token = Uuid::new_v4().to_string();
        let event_payload = build_object_lambda_event_payload(req, &lambda_arn, &input_s3_url, &output_route, &output_token)?;

        let Answered { output, headers, .. } = get_resp;
        let response_headers = build_get_object_response_headers(&output, headers)?;

        let mut request_builder = client
            .post(lambda_config.endpoint)
            .header("x-rustfs-object-lambda-bucket", bucket)
            .header("x-rustfs-object-lambda-key", object)
            .header("x-rustfs-object-lambda-request-uri", req.uri().to_string())
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(event_payload);

        if !lambda_config.auth_token.is_empty() {
            let tokens = lambda_config.auth_token.split_whitespace().collect::<Vec<_>>();
            request_builder = match tokens.as_slice() {
                [scheme, token] if !scheme.is_empty() && !token.is_empty() => {
                    request_builder.header(reqwest::header::AUTHORIZATION, lambda_config.auth_token)
                }
                [token] if !token.is_empty() => request_builder.header(reqwest::header::AUTHORIZATION, format!("Bearer {token}")),
                _ => request_builder,
            };
        }

        if let Some(version_id) = output.dto.version_id.as_deref() {
            request_builder = request_builder.header("x-rustfs-object-lambda-version-id", version_id);
        }

        let lambda_response = send_object_lambda_request(request_builder).await?;

        let status = lambda_response.status();
        let lambda_headers = lambda_response.headers().clone();
        if status.is_success() {
            validate_object_lambda_response_auth_headers(&lambda_headers, &output_route, &output_token)?;
        }
        let body = rustfs_s3_types::Body::from_stream(lambda_response.bytes_stream());
        Ok(build_object_lambda_passthrough_response(response_headers, &lambda_headers, status, body))
    })
}

fn authorize_object_lambda_request<'a>(
    req: &'a mut RequestEnvelope,
    bucket: &'a str,
    object: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let Some(input_cred) = req.credentials() else {
            return Err(S3Error::with_message(S3ErrorCode::AccessDenied, "Signature is required"));
        };

        let (cred, is_owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), input_cred.access_key()).await?;

        req.install_req_info(ReqInfo {
            cred: Some(cred),
            is_owner,
            bucket: Some(bucket.to_owned()),
            object: Some(object.to_owned()),
            version_id: None,
            region: current_region(),
            ..Default::default()
        });

        license_check().map_err(|er| match er.kind() {
            std::io::ErrorKind::PermissionDenied => S3Error::with_message(S3ErrorCode::AccessDenied, format!("{er}")),
            _ => {
                error!(
                    event = EVENT_ADMIN_ROUTER_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_OBJECT_LAMBDA,
                    result = "license_check_failed",
                    error = %er,
                    "admin router state"
                );
                S3Error::with_message(S3ErrorCode::InternalError, "License validation failed")
            }
        })?;

        // GetObject authorizes the requested version and evaluates the read conditions.
        Ok(())
    })
}

fn authorized_object_lambda_get_request<'a>(
    req: &'a RequestEnvelope,
    bucket: &'a str,
    object: &'a str,
) -> BoxFuture<'a, S3Result<(RequestEnvelope, GetObjectFields)>> {
    Box::pin(async move {
        let (uri, input) = build_object_lambda_get_request(req, bucket, object)?;
        let slot = req.server_context().ok_or_else(server_context_not_ready_error)?;
        let mut envelope = req.fork_for_authorization();
        *envelope.uri_mut() = uri;
        crate::admin::storage_api::access::authorize_get_object(slot, &mut envelope, bucket, object, input.version_id.as_deref())
            .await?;
        Ok((envelope, input))
    })
}

fn is_not_modified(error: &S3Error) -> bool {
    error.code() == &S3ErrorCode::NotModified && error.status_code() == Some(StatusCode::NOT_MODIFIED)
}

fn object_lambda_not_modified_response(error: S3Error) -> AdminResponse {
    let mut headers = error.into_parts().headers.unwrap_or_default();
    headers.remove(http::header::CONTENT_LENGTH);
    headers.remove(http::header::CONTENT_TYPE);
    headers.remove(http::header::TRANSFER_ENCODING);
    AdminResponse::with_headers(StatusCode::NOT_MODIFIED, rustfs_s3_types::Body::empty(), headers)
}

fn handle_object_lambda_request<'a>(
    req: RequestEnvelope,
    bucket: &'a str,
    object: &'a str,
) -> BoxFuture<'a, S3Result<AdminResponse>> {
    Box::pin(async move {
        let mut req = req;
        authorize_object_lambda_request(&mut req, bucket, object).await?;
        validate_object_lambda_query(req.uri())?;
        let (envelope, get_input) = authorized_object_lambda_get_request(&req, bucket, object).await?;
        let slot = req.server_context().ok_or_else(server_context_not_ready_error)?;
        let usecase = crate::app::object_usecase::DefaultObjectUsecase::with_context(slot.app_context());
        rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::GetObject);
        let get_resp = match usecase.execute_get_object(envelope, get_input).await {
            Ok(get_resp) => get_resp,
            Err(error) if is_not_modified(&error) => return Ok(object_lambda_not_modified_response(error)),
            Err(error) => return Err(error),
        };
        invoke_object_lambda_target(&req, bucket, object, get_resp).await
    })
}

/// The bucket and key of an Object Lambda request, which takes precedence over every other route
/// this router claims; `None` for any other request.
pub(crate) fn object_lambda_target(method: &Method, uri: &Uri) -> Option<(String, String)> {
    parse_object_lambda_request(method, uri)
}

/// Serves an admitted Object Lambda request using the identity established at the edge.
pub(crate) fn serve_object_lambda<'a>(
    envelope: crate::app::RequestEnvelope,
    bucket: &'a str,
    object: &'a str,
) -> BoxFuture<'a, rustfs_s3_types::S3Result<AdminResponse>> {
    handle_object_lambda_request(envelope, bucket, object)
}

pub struct S3Router<T> {
    table: RouteTable<T>,
    pub(super) object_routes: Option<super::handlers::object_api::Routes>,
    disabled_v5_methods: Option<Arc<[String]>>,
    console_enabled: bool,
    management_listener: bool,
    #[cfg(test)]
    console_router: Option<axum::routing::RouterIntoService<Body>>,
    /// This server's request-path context slot (backlog#1052 S2). Injected
    /// into every request's extensions at dispatch so the static admin
    /// operations can resolve their server's store.
    server_ctx: Option<Arc<ServerContextSlot>>,
}

/// Whether this router answers the request itself rather than an S3 operation: the RustFS extension
/// routes and every control-plane route.
pub(crate) fn claims_route(method: &Method, uri: &Uri, headers: &HeaderMap) -> bool {
    s3_extension::route_key(method, uri).is_some()
        || parse_object_lambda_request(method, uri).is_some()
        || is_control_plane_route(method, uri, headers)
}

/// The reads whose handlers are wired to the native admin service. The edge selector and the
/// operation gate use these same dialect records.
pub(crate) const NATIVE_ADMIN_READS: &[RouteRecord] = &[
    ops::get_iceberg_config::RECORD,
    ops::get_v3_info::RECORD,
    ops::get_v3_datausageinfo::RECORD,
    ops::get_v4_plugins_catalog::RECORD,
    ops::get_v4_cluster_snapshot::RECORD,
    ops::get_v4_extensions_catalog::RECORD,
    ops::get_v3_module_switches::RECORD,
    ops::get_v3_storageinfo::RECORD,
    ops::get_v4_runtime_capabilities::RECORD,
    ops::get_v3_object_data_cache_stats::RECORD,
];

/// Console paths whose requests do not belong to an earlier extension route.
pub(crate) fn claims_native_console_route(method: &Method, uri: &Uri) -> bool {
    is_console_path(uri.path()) && !is_object_lambda_request(method, uri) && s3_extension::route_key(method, uri).is_none()
}

fn is_public_health_path(path: &str) -> bool {
    path == HEALTH_PREFIX || path == HEALTH_READY_PATH
}

fn reject_unbound_custom_route_auth(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    signed: bool,
) -> rustfs_s3_types::S3Result<()> {
    // V2 does not bind custom route query arguments or payloads to the signer.
    let signed_v2 = headers
        .get_all(http::header::AUTHORIZATION)
        .iter()
        .any(|value| value.to_str().is_ok_and(|value| value.starts_with("AWS ")));
    let presigned_v2 = uri
        .query()
        .is_some_and(|query| url::form_urlencoded::parse(query.as_bytes()).any(|(key, _)| key == "Signature"));
    let post_policy = method == Method::POST
        && signed
        && headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(';')
                    .next()
                    .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("multipart/form-data"))
            });
    if signed_v2 || presigned_v2 || post_policy {
        return Err(access_denied("Header or query Signature Version 4 is required for this operation"));
    }
    Ok(())
}

fn access_denied(message: &'static str) -> rustfs_s3_types::S3Error {
    rustfs_s3_types::S3Error::with_message(rustfs_s3_types::S3ErrorCode::AccessDenied, message)
}

fn server_context_not_ready_error() -> rustfs_s3_types::S3Error {
    rustfs_s3_types::S3Error::with_message(rustfs_s3_types::S3ErrorCode::ServiceUnavailable, "server context is not ready")
}

fn is_object_zip_download_token_path(method: &Method, uri: &Uri) -> bool {
    if method != Method::GET {
        return false;
    }

    if let Some(id) = uri
        .path()
        .strip_prefix("/rustfs/admin/media/v5/objectZipDownloads/")
        .and_then(|s| s.strip_suffix(".zip"))
    {
        return uuid::Uuid::parse_str(id).is_ok_and(|value| value.to_string() == id)
            && uri
                .query()
                .and_then(|query| query.strip_prefix("token="))
                .is_some_and(|token| !token.is_empty() && !token.contains('&'));
    }
    let path = canonicalize_admin_path(uri.path());
    path.starts_with(&format!("{ADMIN_PREFIX}{ADMIN_OBJECT_ZIP_DOWNLOADS_PATH}/"))
        && path.ends_with(".zip")
        && query_value_exact(uri, "token").is_some_and(|token| !token.is_empty())
}

const ADMIN_V5_METHODS: [(&str, Method); 5] = [
    ("get", Method::GET),
    ("patch", Method::PATCH),
    ("post", Method::POST),
    ("delete", Method::DELETE),
    ("put", Method::PUT),
];

pub(crate) fn v5_operation_base(operation: &serde_json::Value) -> std::io::Result<&'static str> {
    let Some(servers) = operation.get("servers") else {
        return Ok("/rustfs/admin/v5");
    };
    match servers.as_array().map(Vec::as_slice) {
        Some([server]) if server["url"] == "/rustfs/admin/media/v5" => Ok("/rustfs/admin/media/v5"),
        Some([server]) if server["url"] == "/rustfs/admin/media/v5/artifacts" => Ok("/rustfs/admin/media/v5/artifacts"),
        _ => Err(std::io::Error::other("invalid Admin v5 operation base")),
    }
}

impl<T> S3Router<T> {
    pub(crate) fn console_enabled(&self) -> bool {
        self.console_enabled
    }

    pub(crate) fn set_management_listener(&mut self, management_listener: bool) {
        self.management_listener = management_listener;
    }

    pub(crate) fn admin_v5_disabled_methods(&self) -> &[String] {
        self.disabled_v5_methods.as_deref().unwrap_or_default()
    }

    /// Disable both negotiation and direct dispatch, including a client that
    /// cached an older capability response. Only called during stack assembly.
    pub(crate) fn disable_v5_methods(&mut self, methods: &[String]) -> std::io::Result<()> {
        let mut disabled = methods.to_vec();
        if methods.iter().any(|method| method == "ListAuditTargets") {
            disabled.push("UpdateAuditTarget".into());
            disabled.push("DeleteAuditTarget".into());
        }
        if methods.iter().any(|method| method == "ListNotificationTargets") {
            disabled.push("UpdateNotificationTarget".into());
            disabled.push("DeleteNotificationTarget".into());
        }
        if methods.iter().any(|method| method == "GetPluginInstance") {
            disabled.push("UpdatePluginInstance".into());
            disabled.push("DeletePluginInstance".into());
        }
        if methods.iter().any(|method| method == "GetOperation") {
            disabled.push("SaveBucketReplicationRule".into());
            disabled.push("ResumeBucketProvisioning".into());
            disabled.push("CreateIamExport".into());
            disabled.push("BatchModifyGroupMembers".into());
            disabled.push("CreateObjectTransfer".into());
            disabled.push("StartBucketBackfill".into());
        }
        if methods
            .iter()
            .any(|method| matches!(method.as_str(), "GetOperation" | "CancelOperation" | "ListOperationResults"))
        {
            disabled.push("CreateObjectDeletion".into());
        }
        for method in super::handlers::config_admin::writes_v5::configuration::WRITES {
            if super::handlers::config_admin::writes_v5::configuration::dependency_disabled(method, methods) {
                disabled.push(method.into());
            }
        }
        if super::handlers::inspect_archive::v5::dependency_disabled(methods) {
            disabled.push("CreateInspectionArchive".into());
        }
        if super::handlers::tls_certificate::publish_v5::dependency_disabled(methods) {
            disabled.push("PublishTlsCertificate".into());
        }
        for method in super::handlers::kms_backup::v5::METHODS {
            if super::handlers::kms_backup::v5::dependency_disabled(method, methods) {
                disabled.push(method.into());
            }
        }
        // These conditional writes require their corresponding revision read.
        // Match discovery even for a caller holding a previously read etag.
        for (read, update) in [
            ("GetKmsKey", "UpdateKmsKey"),
            ("GetKmsKey", "AddKmsKeyTags"),
            ("GetKmsKey", "RemoveKmsKeyTags"),
            ("GetKmsKey", "EnableKmsKey"),
            ("GetKmsKey", "DisableKmsKey"),
            ("GetKmsKey", "ScheduleKmsKeyDeletion"),
            ("GetKmsKey", "CancelKmsKeyDeletion"),
            ("GetKmsKey", "RotateKmsKey"),
            ("GetKmsKey", "DestroyKmsKey"),
            ("GetOperation", "RotateKmsKey"),
            ("GetConfigurationDirectives", "UpdateConfigurationDirectives"),
            ("GetIntegrityJob", "CreateIntegrityJobFromManifest"),
            ("GetSiteAdminEndpoint", "RegisterSiteAdminEndpoint"),
            ("GetKmsConfig", "ConfigureKms"),
            ("GetKmsConfig", "ReconfigureKms"),
            ("GetKms", "StopKms"),
            ("GetKms", "ReloadKms"),
            ("GetOperation", "ReloadKms"),
            ("GetOperation", "RekeyKms"),
            ("CancelOperation", "RekeyKms"),
            ("GetKmsRekeyStatus", "RekeyKms"),
            ("GetConfigSection", "UpdateConfigSection"),
            ("GetConfigSection", "ResetConfigSection"),
            ("GetConfigSchema", "UpdateConfigSection"),
            ("GetConfigSchema", "ResetConfigSection"),
            ("GetStorageUnits", "UpdateStorageUnits"),
            ("GetModuleSwitches", "UpdateModuleSwitches"),
        ] {
            if methods.iter().any(|method| method == read) {
                disabled.push(update.into());
            }
        }
        if disabled.iter().any(|method| method == "ResumeBucketProvisioning") {
            disabled.push("ProvisionBucket".into());
        }
        if !cfg!(feature = "bucket-engines") {
            disabled.push("GetKvOverview".into());
            disabled.push("VerifyKvEntryRead".into());
        }
        if !crate::app::vector_usecase::s3vectors_enabled_from_env() {
            disabled.push("CheckVectorKeys".into());
            disabled.push("QueryVectorsByKey".into());
        }
        if disabled.is_empty() {
            return Ok(());
        }
        disabled.sort_unstable();
        disabled.dedup();
        let spec: serde_json::Value = serde_json::from_str(include_str!("openapi.v5.json"))?;
        let paths = spec["paths"]
            .as_object()
            .ok_or_else(|| std::io::Error::other("invalid Admin v5 contract"))?;
        for method in &disabled {
            // Discovery is the path back to the old protocol for a disabled method.
            if method == "GetApiCapabilities" {
                return Err(std::io::Error::other("Admin v5 discovery must remain available"));
            }
            if self.object_routes.is_some() && super::handlers::object_api::Routes::can_disable_new_work(method) {
                continue;
            }
            let (path, verb, operation) = paths
                .iter()
                .find_map(|(path, item)| {
                    ADMIN_V5_METHODS
                        .into_iter()
                        .find(|(key, _)| item[*key]["operationId"] == method.as_str())
                        .map(|(key, verb)| (path, verb, &item[key]))
                })
                .ok_or_else(|| std::io::Error::other(format!("unknown Admin v5 method {method}")))?;
            // Matchit requires the registered parameter names when removing a route.
            let path = path
                .replace("{vectorBucket}", "{vector_bucket}")
                .replace("{serviceAccount}", "{service_account}")
                .replace("{temporaryAccount}", "{temporary_account}");
            let base = v5_operation_base(operation)?;
            if !self.table.remove(&verb, &format!("{base}{path}")) {
                return Err(std::io::Error::other(format!("unregistered Admin v5 method {method}")));
            }
        }
        self.disabled_v5_methods = Some(disabled.into());
        Ok(())
    }

    pub fn new(console_enabled: bool) -> Self {
        #[cfg(test)]
        let console_router = if console_enabled {
            Some(make_console_server().into_service::<Body>())
        } else {
            None
        };

        Self {
            table: RouteTable::new(),
            object_routes: None,
            disabled_v5_methods: None,
            console_enabled,
            management_listener: console_enabled,
            #[cfg(test)]
            console_router,
            server_ctx: None,
        }
    }

    /// Bind this router to its server's context slot (backlog#1052 S2); the
    /// slot is handed to every dispatched request via its extensions.
    pub fn set_server_ctx(&mut self, server_ctx: Arc<ServerContextSlot>) {
        self.server_ctx = Some(server_ctx);
    }

    pub fn insert(&mut self, method: Method, path: &str, operation: T) -> std::io::Result<()> {
        self.table.insert(method, path, operation)
    }
}

#[cfg(test)]
impl<T> S3Router<T> {
    pub(crate) fn contains_route(&self, method: Method, path: &str) -> bool {
        self.table.contains_route(method, path)
    }

    pub(crate) fn contains_compatible_route(&self, method: Method, path: &str) -> bool {
        self.table.contains_compatible_route(method, path)
    }

    pub(crate) fn registered_routes(&self) -> &[String] {
        self.table.registered_routes()
    }
}

/// Dispatches one legacy admin request. Callers keep their assertions and do not name s3s.
/// Free function (not an inherent impl) so the `OwnedOperation` bound stays `pub(crate)`.
#[cfg(test)]
pub(crate) async fn call_legacy<T: OwnedOperation>(
    router: &S3Router<T>,
    method: Method,
    uri: &str,
    extensions: http::Extensions,
) -> s3s::S3Result<S3Response<Body>> {
    S3Route::call(
        router,
        S3Request {
            input: Body::empty(),
            method,
            uri: uri.parse().expect("test URI"),
            headers: HeaderMap::new(),
            extensions,
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        },
    )
    .await
}

impl<T> Default for S3Router<T> {
    fn default() -> Self {
        Self::new(false)
    }
}

#[cfg(test)]
#[async_trait::async_trait]
impl<T> S3Route for S3Router<T>
where
    T: OwnedOperation,
{
    fn is_match(&self, method: &Method, uri: &Uri, headers: &HeaderMap, extensions: &mut Extensions) -> bool {
        if s3_extension::route_key(method, uri).is_some() || parse_object_lambda_request(method, uri).is_some() {
            return true;
        }

        let path = uri.path();
        if is_table_catalog_path(path) {
            extensions.insert(SigV4PathEncoding::DoubleEncoded);
            return true;
        }

        is_control_plane_route(method, uri, headers)
    }

    async fn check_access(&self, req: &mut S3Request<Body>) -> s3s::S3Result<()> {
        if let Some(server_ctx) = &self.server_ctx {
            req.extensions.insert(server_ctx.clone());
        }
        self.admit(&req.method, &req.uri, &req.headers, req.credentials.is_some())
            .map_err(crate::error::legacy_error_for_test)
    }

    async fn call(&self, mut req: S3Request<Body>) -> s3s::S3Result<S3Response<Body>> {
        if let Some(server_ctx) = &self.server_ctx {
            req.extensions.insert(server_ctx.clone());
            if !is_public_health_path(req.uri.path()) && server_ctx.installed_app_context().is_none() {
                return Err(crate::error::legacy_error_for_test(server_context_not_ready_error()));
            }
        }
        if let Some((bucket, object)) = parse_object_lambda_request(&req.method, &req.uri) {
            let response = Box::pin(handle_object_lambda_request(envelope_from_s3s(&req), &bucket, &object))
                .await
                .map_err(crate::error::legacy_error_for_test)?;
            return Ok(legacy_admin_response(response));
        }
        // Extension routes are claimed ahead of the console.
        // Console requests should be handled by console router first (including OPTIONS)
        // Console has its own CORS layer configured
        if s3_extension::route_key(&req.method, &req.uri).is_none() && self.console_enabled && is_console_path(req.uri.path()) {
            if let Some(console_router) = &self.console_router {
                let mut console_router = console_router.clone();
                let req = convert_request(req);
                let result = console_router.call(req).await;
                return match result {
                    Ok(resp) => Ok(convert_response(resp)),
                    Err(e) => Err(s3s::s3_error!(InternalError, "{}", e)),
                };
            }
            return Err(s3s::s3_error!(InternalError, "console is not enabled"));
        }

        let envelope = envelope_from_s3s(&req);
        dispatch(self, envelope, rustfs_s3_types::Body::from_http_body(req.input))
            .await
            .map(legacy_admin_response)
            .map_err(crate::error::legacy_error_for_test)
    }
}

impl<T> S3Router<T> {
    /// Validates notification target path parameters before the native route asks IAM.
    pub(crate) fn validate_notification_target_params(&self, method: &Method, uri: &Uri) -> S3Result<()> {
        let key = route_key_canonical(method, uri.path());
        let matched = self.table.at(&key).map_err(|_| S3Error::new(S3ErrorCode::NotImplemented))?;
        super::handlers::event::extract_target_params(&matched.params)?;
        Ok(())
    }

    /// The access rule of every route this router claims, whichever edge verified the request:
    /// `signed` is whether a signature was verified for it. The legacy `check_access` and the
    /// gateway stack's control-plane host both decide by this one function.
    pub(crate) fn admit(&self, method: &Method, uri: &Uri, headers: &HeaderMap, signed: bool) -> rustfs_s3_types::S3Result<()> {
        // GHSA-g8w9-qw9q-fghr: custom routes bypass `S3Access::check`, so the
        // SigV4 signed-header rule is enforced here as well.
        reject_unsigned_amz_headers_on_sigv4_request(headers, uri.query())?;

        let path = uri.path();
        if let Some(server_ctx) = &self.server_ctx
            && !is_public_health_path(path)
            && server_ctx.installed_app_context().is_none()
        {
            return Err(server_context_not_ready_error());
        }
        let signature_required = || {
            if signed {
                Ok(())
            } else {
                Err(access_denied("Signature is required"))
            }
        };
        if is_management_path(path) {
            if is_console_api_path(path) && (!self.management_listener || !path.starts_with("/rustfs/admin/")) {
                return Err(access_denied("Management listener required"));
            }
            if is_v5_oidc_request(method, path) || is_object_zip_download_token_path(method, uri) {
                return Ok(());
            }
            if crate::auth::get_request_auth_type_with_query(headers, uri.query()) != crate::auth::AuthType::Signed {
                return Err(access_denied("A SigV4 header signature is required"));
            }
            return signature_required();
        }
        if s3_extension::route_key(method, uri).is_some() || parse_object_lambda_request(method, uri).is_some() {
            reject_unbound_custom_route_auth(method, uri, headers, signed)?;
            return signature_required();
        }

        // Health check
        if (method == Method::HEAD || method == Method::GET) && is_public_health_path(path) {
            return Ok(());
        }

        // Allow unauthenticated access to console static files if console is enabled
        if self.console_enabled && is_console_path(path) {
            return Ok(());
        }

        // Allow unauthenticated access to OIDC endpoints (user not yet authenticated)
        if is_oidc_path(method, path) {
            return Ok(());
        }

        // Object ZIP downloads are browser-navigated with a short-lived token;
        // the handler validates the token before returning any bytes.
        if is_object_zip_download_token_path(method, uri) {
            return Ok(());
        }

        // Allow unauthenticated STS requests to POST / (AssumeRoleWithWebIdentity
        // doesn't use SigV4 — the JWT token in the request body is the authentication).
        // The handler dispatches on the Action parameter: AssumeRole will reject if
        // credentials are missing, AssumeRoleWithWebIdentity will validate the JWT.
        // Require application/x-www-form-urlencoded Content-Type to narrow the bypass.
        if !signed && is_sts_query_request(method, uri, headers) {
            return Ok(());
        }

        // For non-RPC admin requests, check credentials
        reject_unbound_custom_route_auth(method, uri, headers, signed)?;
        signature_required()
    }
}

/// Access rule for reserved console paths arriving on a listener where the native console is
/// disabled (for example, the S3 port when a dedicated console port is enabled).
pub(crate) fn admit_reserved_console(
    server_ctx: Option<&crate::admin::runtime_sources::ServerContextSlot>,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    signed: bool,
) -> rustfs_s3_types::S3Result<()> {
    reject_unsigned_amz_headers_on_sigv4_request(headers, uri.query())?;
    if let Some(server_ctx) = server_ctx
        && server_ctx.installed_app_context().is_none()
    {
        return Err(server_context_not_ready_error());
    }
    reject_unbound_custom_route_auth(method, uri, headers, signed)?;
    if signed {
        Ok(())
    } else {
        Err(access_denied("Signature is required"))
    }
}

/// Answers a request `router` admitted from its route table: an extension route by its key,
/// every other route by its canonical path, an unknown v4 admin path `426`, and anything else
/// `NotImplemented`. Object Lambda and the console are each edge's own.
pub(crate) fn dispatch<T: OwnedOperation>(
    router: &S3Router<T>,
    envelope: crate::app::RequestEnvelope,
    body: rustfs_s3_types::Body,
) -> BoxFuture<'_, rustfs_s3_types::S3Result<AdminResponse>> {
    dispatch_with_v5_errors(router, envelope, body, false)
}

/// A streaming v5 handler must return a typed refusal to the gateway when it can
/// reject the caller before consuming the request body.
pub(crate) fn dispatch_streamed_v5<T: OwnedOperation>(
    router: &S3Router<T>,
    envelope: crate::app::RequestEnvelope,
    body: rustfs_s3_types::Body,
) -> BoxFuture<'_, rustfs_s3_types::S3Result<AdminResponse>> {
    dispatch_with_v5_errors(router, envelope, body, true)
}

fn dispatch_with_v5_errors<T: OwnedOperation>(
    router: &S3Router<T>,
    envelope: crate::app::RequestEnvelope,
    body: rustfs_s3_types::Body,
    preserve_v5_refusal: bool,
) -> BoxFuture<'_, rustfs_s3_types::S3Result<AdminResponse>> {
    Box::pin(async move {
        if is_console_api_path(envelope.uri().path()) {
            let mut request = AdminRequest::new(envelope, body).with_management_listener(router.management_listener);
            request.disabled_v5_methods.clone_from(&router.disabled_v5_methods);
            let result = match &router.object_routes {
                Some(routes) => routes.call(request).await,
                None => Err(s3_error!(NoSuchKey)),
            };
            if preserve_v5_refusal {
                return result.map(|response| super::handlers::admin_v5::response(Ok(response)));
            }
            return Ok(super::handlers::admin_v5::response(
                result.or_else(super::handlers::admin_v5::handler_error),
            ));
        }
        if is_admin_v5_path(envelope.uri().path()) {
            let path = envelope.uri().path();
            let key = route_key(envelope.method(), path);
            let result = if let Ok(mat) = router.table.at(&key) {
                let mut request = AdminRequest::new(envelope, body).with_management_listener(router.management_listener);
                request.disabled_v5_methods.clone_from(&router.disabled_v5_methods);
                // Keep the state cookie on its dedicated response channel and
                // preserve redirects instead of applying JSON response framing.
                if is_v5_oidc_request(request.method(), request.uri().path()) {
                    return mat.value.call(request, mat.params).await;
                }
                let result = mat.value.call(request, mat.params).await;
                if preserve_v5_refusal {
                    return result.map(|response| super::handlers::admin_v5::response(Ok(response)));
                }
                result.or_else(super::handlers::admin_v5::handler_error)
            } else {
                let allowed: Vec<_> = ADMIN_V5_METHODS
                    .iter()
                    .filter_map(|(_, method)| router.table.at(&route_key(method, path)).is_ok().then_some(method.as_str()))
                    .collect();
                if allowed.is_empty() {
                    if preserve_v5_refusal {
                        return Err(s3_error!(NoSuchKey));
                    }
                    Err(StatusCode::NOT_FOUND)
                } else {
                    super::handlers::admin_v5::method_not_allowed(&allowed.join(", "))
                }
            };
            return Ok(super::handlers::admin_v5::response(result));
        }
        let key = s3_extension::route_key(envelope.method(), envelope.uri())
            .unwrap_or_else(|| route_key_canonical(envelope.method(), envelope.uri().path()));
        if let Ok(mat) = router.table.at(&key) {
            let request = AdminRequest::new(envelope, body).with_management_listener(router.management_listener);
            return mat.value.call(request, mat.params).await;
        }
        if is_admin_v4_fallback_path(envelope.uri().path()) {
            return Ok(AdminResponse::new(StatusCode::UPGRADE_REQUIRED, rustfs_s3_types::Body::empty()));
        }
        Err(rustfs_s3_types::S3Error::new(rustfs_s3_types::S3ErrorCode::NotImplemented))
    })
}

/// Registers one owned admin operation with the legacy router. The router
/// converts the request and response at its edge, so the operation never sees
/// an s3s type.
pub struct AdminOperation(pub(crate) &'static dyn OwnedOperation);

#[async_trait::async_trait]
impl OwnedOperation for AdminOperation {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> rustfs_s3_types::S3Result<AdminResponse> {
        self.0.call(req, params).await
    }
}

#[cfg(test)]
mod admission_tests;

#[cfg(test)]
mod s3_extension_tests;

#[cfg(test)]
mod tests {
    #[test]
    fn object_lambda_bridge_enforces_version_read_permissions() {
        crate::app::gating_test_env::run_large_stack_test("lambda-version-permissions", || async {
            use crate::admin::runtime_sources::AppContext;
            use crate::admin::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
            let slot = ServerContextSlot::new();
            assert!(slot.install(Arc::new(AppContext::new(store.clone(), ambient.iam(), ambient.kms()))));
            let bucket = format!("lambda-version-{}", uuid::Uuid::new_v4());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            for (grant_current, grant_versions, deny_versions) in [
                (true, false, false),
                (true, true, true),
                (true, true, false),
                (false, true, false),
            ] {
                let mut statements = Vec::new();
                if grant_current {
                    statements.push(serde_json::json!({"Effect":"Allow","Principal":{"AWS":"*"},"Action":"s3:GetObject","Resource":format!("arn:aws:s3:::{bucket}/*")}));
                }
                for (enabled, effect) in [(grant_versions, "Allow"), (deny_versions, "Deny")] {
                    if enabled {
                        statements.push(serde_json::json!({"Effect":effect,"Principal":{"AWS":"*"},"Action":"s3:GetObjectVersion","Resource":format!("arn:aws:s3:::{bucket}/*")}));
                    }
                }
                store
                    .update_bucket_metadata_config(
                        &bucket,
                        crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG,
                        serde_json::to_vec(&serde_json::json!({"Version":"2012-10-17","Statement":statements})).unwrap(),
                    )
                    .await
                    .expect("publish policy");
                for version in [None, Some("null"), Some("12345678-1234-1234-1234-123456789abc")] {
                    let mut req = router_request(Method::GET, "/");
                    req.uri = format!(
                        "/{bucket}/object?lambdaArn=arn:aws:s3-object-lambda:us-east-1:123456789012:accesspoint/test{}",
                        version.map(|v| format!("&versionId={v}")).unwrap_or_default()
                    )
                    .parse()
                    .unwrap();
                    req.extensions.insert(slot.clone());
                    req.extensions.insert(ReqInfo::default());
                    req.headers.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("*"));
                    let result =
                        authorized_object_lambda_get_request(&object_lambda_test_envelope(&req), &bucket, "object").await;
                    // GHSA-cfg2: version grants and denies apply only to explicit
                    // version reads; current reads are decided by s3:GetObject.
                    let allowed = if version.is_some() {
                        grant_versions && !deny_versions
                    } else {
                        grant_current
                    };
                    if !allowed {
                        let Err(err) = result else {
                            panic!("read must be denied before usecase or webhook");
                        };
                        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
                    } else {
                        let Ok((envelope, input)) = result else {
                            panic!("authorized read remains available");
                        };
                        assert_eq!(input.version_id.as_deref(), version);
                        assert_eq!(envelope.req_info().unwrap().version_id.as_deref(), version);
                    }
                }
            }
        });
    }

    use super::*;
    use crate::admin::operation::{AdminRequest, AdminResponse, Operation as OwnedOperation};
    use crate::auth::constant_time_eq;
    use crate::server::{PROFILE_CPU_PATH, is_admin_path};
    use bytes::Bytes;
    use http::HeaderMap;
    use http::Method;
    use http::Uri;
    use rustfs_s3_types::{Body as OwnedBody, S3Error as OwnedS3Error, S3ErrorCode as OwnedS3ErrorCode};
    use s3s::S3Request;
    use std::io;
    use std::net::{IpAddr, SocketAddr};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Method, URI, headers, and extensions. These fixtures leave credentials, region, and service absent.
    fn object_lambda_test_envelope(req: &S3Request<Body>) -> RequestEnvelope {
        RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: req.method.clone(),
                uri: req.uri.clone(),
                headers: req.headers.clone(),
                credentials: None,
                region: None,
                service: None,
            },
            req.extensions.clone(),
        )
    }

    #[derive(Clone)]
    struct StaticResolver(IpAddr);

    impl reqwest::dns::Resolve for StaticResolver {
        fn resolve(&self, _name: reqwest::dns::Name) -> reqwest::dns::Resolving {
            let address = SocketAddr::new(self.0, 0);
            Box::pin(async move { Ok(Box::new(std::iter::once(address)) as reqwest::dns::Addrs) })
        }
    }

    fn object_lambda_test_config(endpoint: Url) -> ObjectLambdaWebhookConfig {
        object_lambda_test_config_with_policy(endpoint, &OutboundPolicy::default())
    }

    fn object_lambda_test_config_with_policy(endpoint: Url, policy: &OutboundPolicy) -> ObjectLambdaWebhookConfig {
        let outbound_resolver = policy
            .resolver_for(&endpoint)
            .expect("test endpoint should satisfy its outbound policy");
        ObjectLambdaWebhookConfig {
            endpoint,
            auth_token: String::new(),
            client_cert: String::new(),
            client_key: String::new(),
            client_ca: String::new(),
            skip_tls_verify: false,
            response_header_timeout: Some(Duration::from_secs(2)),
            outbound_resolver,
        }
    }

    #[derive(Clone, Default)]
    struct CapturedLog(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    struct CapturedLogWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLogWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("captured log lock").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'writer> tracing_subscriber::fmt::MakeWriter<'writer> for CapturedLog {
        type Writer = CapturedLogWriter;

        fn make_writer(&'writer self) -> Self::Writer {
            CapturedLogWriter(self.0.clone())
        }
    }

    impl CapturedLog {
        fn contents(&self) -> String {
            String::from_utf8(self.0.lock().expect("captured log lock").clone()).expect("captured logs must be UTF-8")
        }
    }

    struct StatusOperation(StatusCode);

    #[async_trait::async_trait]
    impl OwnedOperation for StatusOperation {
        async fn call(&self, _req: AdminRequest, _params: Params<'_, '_>) -> rustfs_s3_types::S3Result<AdminResponse> {
            Ok(AdminResponse::new(self.0, OwnedBody::empty()))
        }
    }

    struct IdentityOperation;

    #[async_trait::async_trait]
    impl OwnedOperation for IdentityOperation {
        async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> rustfs_s3_types::S3Result<AdminResponse> {
            let credentials = req
                .credentials()
                .ok_or_else(|| OwnedS3Error::with_message(OwnedS3ErrorCode::AccessDenied, "owned admin identity is required"))?;
            let identity_matches = credentials.access_key() == "AKIAOWNED"
                && credentials.secret_key_matches("owned-secret")
                && credentials
                    .session_token()
                    .is_some_and(|token| constant_time_eq(token, "owned-session"));
            if !identity_matches {
                return Err(OwnedS3Error::with_message(
                    OwnedS3ErrorCode::AccessDenied,
                    "owned admin identity is invalid",
                ));
            }
            if req.method() != Method::GET
                || req.uri().path() != "/__owned_admin/identity"
                || req.headers().get("x-owned-probe").and_then(|value| value.to_str().ok()) != Some("present")
                || req.region() != Some("us-east-2")
                || req.service() != Some("s3")
                || params.get("kind") != Some("identity")
            {
                return Err(OwnedS3Error::with_message(
                    OwnedS3ErrorCode::InvalidRequest,
                    "owned admin request facts changed at the router edge",
                ));
            }
            Ok(AdminResponse::new(StatusCode::NO_CONTENT, OwnedBody::empty()))
        }
    }

    struct EchoOperation;

    #[async_trait::async_trait]
    impl OwnedOperation for EchoOperation {
        async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> rustfs_s3_types::S3Result<AdminResponse> {
            let mut headers = HeaderMap::new();
            headers.append("x-owned-repeat", HeaderValue::from_static("first"));
            headers.append("x-owned-repeat", HeaderValue::from_static("second"));
            Ok(AdminResponse::with_headers(StatusCode::IM_A_TEAPOT, req.into_body(), headers))
        }
    }

    struct ConsoleFlagOperation;

    #[async_trait::async_trait]
    impl OwnedOperation for ConsoleFlagOperation {
        async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> rustfs_s3_types::S3Result<AdminResponse> {
            let body = if req.management_listener() { "management" } else { "s3" };
            Ok(AdminResponse::new(StatusCode::OK, OwnedBody::from(body.to_owned())))
        }
    }

    static IDENTITY_OPERATION: IdentityOperation = IdentityOperation;
    static ECHO_OPERATION: EchoOperation = EchoOperation;
    static CONSOLE_FLAG_OPERATION: ConsoleFlagOperation = ConsoleFlagOperation;

    fn owned_router(path: &str, operation: &'static dyn OwnedOperation) -> S3Router<AdminOperation> {
        let mut router = S3Router::new(false);
        router
            .insert(Method::GET, path, AdminOperation(operation))
            .expect("owned test route should register");
        router
    }

    fn router_request(method: Method, uri: &'static str) -> S3Request<Body> {
        S3Request {
            input: Body::empty(),
            method,
            uri: uri.parse().expect("uri should parse"),
            headers: HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    #[tokio::test]
    async fn legacy_admin_adapter_rejects_missing_identity_and_preserves_supplied_identity() {
        let router = owned_router("/__owned_admin/{kind}", &IDENTITY_OPERATION);

        let error = router
            .call(router_request(Method::GET, "/__owned_admin/identity"))
            .await
            .expect_err("missing credentials must stay denied");
        assert_eq!(error.code(), &s3s::S3ErrorCode::AccessDenied);

        let mut request = router_request(Method::GET, "/__owned_admin/identity");
        request.headers.insert("x-owned-probe", HeaderValue::from_static("present"));
        request
            .headers
            .insert("x-amz-security-token", HeaderValue::from_static("owned-session"));
        request.credentials = Some(s3s::auth::Credentials {
            access_key: "AKIAOWNED".to_owned(),
            secret_key: "owned-secret".into(),
        });
        request.region = Some("us-east-2".parse().expect("valid region"));
        request.service = Some("s3".to_owned());

        let response = router
            .call(request)
            .await
            .expect("supplied identity must reach the owned operation");
        assert_eq!(response.status, Some(StatusCode::NO_CONTENT));
    }

    #[tokio::test]
    async fn legacy_admin_adapter_preserves_status_repeated_headers_raw_body_and_size_hint() {
        let router = owned_router("/__owned_admin/echo", &ECHO_OPERATION);
        let raw = Bytes::from_static(&[0x00, 0x7f, 0x80, 0xff]);
        let mut request = router_request(Method::GET, "/__owned_admin/echo");
        request.input = Body::from(raw.clone());

        let response = router
            .call(request)
            .await
            .expect("owned response should cross the router edge");

        assert_eq!(response.status, Some(StatusCode::IM_A_TEAPOT));
        assert_eq!(http_body::Body::size_hint(&response.output).exact(), Some(raw.len() as u64));
        let repeated = response
            .headers
            .get_all("x-owned-repeat")
            .iter()
            .map(|value| value.to_str().expect("static header"))
            .collect::<Vec<_>>();
        assert_eq!(repeated, ["first", "second"]);
        assert_eq!(
            http_body_util::BodyExt::collect(response.output)
                .await
                .expect("raw body should read")
                .to_bytes(),
            raw
        );
    }

    #[tokio::test]
    async fn dispatch_preserves_management_prefix_selection_with_static_assets_disabled() {
        for (console_enabled, management, expected) in
            [(false, false, "s3"), (true, true, "management"), (false, true, "management")]
        {
            let mut router: S3Router<AdminOperation> = S3Router::new(console_enabled);
            router.set_management_listener(management);
            router
                .insert(Method::GET, "/__owned_admin/console-flag", AdminOperation(&CONSOLE_FLAG_OPERATION))
                .expect("console flag test route should register");

            let response = router
                .call(router_request(Method::GET, "/__owned_admin/console-flag"))
                .await
                .expect("console flag operation should dispatch");
            let body = http_body_util::BodyExt::collect(response.output)
                .await
                .expect("console flag body should read")
                .to_bytes();
            assert_eq!(body.as_ref(), expected.as_bytes(), "console_enabled={console_enabled}");
        }
    }

    #[tokio::test]
    async fn legacy_admin_adapter_preserves_body_errors() {
        let router = owned_router("/__owned_admin/echo", &ECHO_OPERATION);
        let stream = futures::stream::iter(vec![
            Ok::<Bytes, io::Error>(Bytes::from_static(b"before-error")),
            Err(io::Error::other("owned body sentinel")),
        ]);
        let mut request = router_request(Method::GET, "/__owned_admin/echo");
        request.input = Body::http_body(OwnedBody::from_stream(stream));

        let response = router
            .call(request)
            .await
            .expect("owned response should cross the router edge");
        let error = http_body_util::BodyExt::collect(response.output)
            .await
            .expect_err("the body error must remain observable");

        assert!(error.to_string().contains("owned body sentinel"), "{error}");
    }

    #[test]
    fn canonicalize_admin_path_maps_compat_prefix_to_rustfs_prefix() {
        assert_eq!(canonicalize_admin_path("/minio/admin/v3/info").as_ref(), "/rustfs/admin/v3/info");
        assert_eq!(canonicalize_admin_path("/minio/admin").as_ref(), "/rustfs/admin");
        assert_eq!(canonicalize_admin_path("/rustfs/admin/v3/info").as_ref(), "/rustfs/admin/v3/info");
        assert_eq!(
            canonicalize_admin_path("/minio/administrator/object").as_ref(),
            "/minio/administrator/object"
        );
        assert_eq!(canonicalize_admin_path("/minio/adminx/object").as_ref(), "/minio/adminx/object");
    }

    #[test]
    fn admin_v4_fallback_path_matches_only_admin_v4_prefixes() {
        assert!(is_admin_v4_fallback_path("/rustfs/admin/v4/info-canned-policy"));
        assert!(is_admin_v4_fallback_path("/minio/admin/v4/add-canned-policy"));
        assert!(is_admin_v4_fallback_path("/rustfs/admin/v4"));
        assert!(!is_admin_v4_fallback_path("/rustfs/admin/v3/info-canned-policy"));
        assert!(!is_admin_v4_fallback_path("/minio/admin/v3/info-canned-policy"));
        assert!(!is_admin_v4_fallback_path("/rustfs/admin/v40/info-canned-policy"));
        assert!(!is_admin_v4_fallback_path("/minio/adminx/v4/info-canned-policy"));
    }

    #[tokio::test]
    async fn unmatched_admin_v4_request_returns_upgrade_required_for_sdk_downgrade() {
        let router: S3Router<StatusOperation> = S3Router::new(false);

        for (method, uri) in [
            (Method::GET, "/minio/admin/v4/info-canned-policy?name=readwrite"),
            (Method::PUT, "/rustfs/admin/v4/add-canned-policy?name=repro"),
        ] {
            let resp = router
                .call(router_request(method, uri))
                .await
                .expect("unmatched v4 admin request should return downgrade signal");

            assert_eq!(resp.status, Some(StatusCode::UPGRADE_REQUIRED), "{uri}");
        }
    }

    #[tokio::test]
    async fn unmatched_non_v4_admin_request_keeps_not_implemented_error() {
        let router: S3Router<StatusOperation> = S3Router::new(false);

        let err = router
            .call(router_request(Method::GET, "/rustfs/admin/v3/missing-route"))
            .await
            .expect_err("unknown v3 admin route must keep the existing error");

        assert_eq!(err.code(), &s3s::S3ErrorCode::NotImplemented);
    }

    #[tokio::test]
    async fn registered_admin_v4_route_is_not_shadowed_by_fallback() {
        let mut router: S3Router<StatusOperation> = S3Router::new(false);
        router
            .insert(
                Method::GET,
                "/rustfs/admin/v4/runtime/capabilities",
                StatusOperation(StatusCode::IM_A_TEAPOT),
            )
            .expect("route should insert");

        let resp = router
            .call(router_request(Method::GET, "/rustfs/admin/v4/runtime/capabilities"))
            .await
            .expect("registered v4 route must dispatch normally");

        assert_eq!(resp.status, Some(StatusCode::IM_A_TEAPOT));
    }

    #[test]
    fn is_admin_path_accepts_rustfs_and_compat_prefixes() {
        assert!(is_admin_path("/rustfs/admin/v3/info"));
        assert!(is_admin_path("/minio/admin/v3/info"));
        assert!(is_admin_path(&format!("{}/config", crate::server::TABLE_CATALOG_PREFIX)));
        assert!(is_admin_path("/_iceberg/v1/config"));
        assert!(!is_admin_path("/bucket/object"));
        assert!(!is_admin_path("/rustfs/administrator/object"));
        assert!(!is_admin_path("/minio/administrator/object"));
        assert!(!is_admin_path("/rustfs/adminx/object"));
        assert!(!is_admin_path("/minio/adminx/object"));
    }

    #[test]
    fn iceberg_routes_select_double_encoded_sigv4() {
        let router: S3Router<StatusOperation> = S3Router::new(false);
        for path in [
            "/iceberg/v1",
            "/iceberg/v1/warehouse/namespaces/ods%1Forders/tables/files",
            "/_iceberg/v1",
            "/_iceberg/v1/warehouse/namespaces/ods%1Forders/tables/files",
        ] {
            let mut extensions = Extensions::new();
            assert!(router.is_match(&Method::GET, &path.parse().unwrap(), &HeaderMap::new(), &mut extensions));
            assert_eq!(
                extensions.get::<s3s::auth::SigV4PathEncoding>(),
                Some(&s3s::auth::SigV4PathEncoding::DoubleEncoded),
                "{path}"
            );
        }
        for path in [
            "/bucket/name%20space",
            "/rustfs/admin/v3/info",
            "/minio/admin/v3/info",
            "/health",
            "/iceberg/v10/config",
            "/_iceberg/v10/config",
            "/iceberg/v1suffix/config",
        ] {
            let mut extensions = Extensions::new();
            router.is_match(&Method::GET, &path.parse().unwrap(), &HeaderMap::new(), &mut extensions);
            assert!(extensions.get::<s3s::auth::SigV4PathEncoding>().is_none(), "{path}");
        }
    }

    #[tokio::test]
    async fn iceberg_metadata_probe_passes_sigv4_verification() {
        use s3s::auth::SimpleAuth;
        use s3s::config::{S3Config, StaticConfigProvider};
        use s3s::service::S3ServiceBuilder;

        struct TestS3;
        #[async_trait::async_trait]
        impl s3s::S3 for TestS3 {}

        let mut router = S3Router::new(false);
        router
            .insert(
                Method::GET,
                "/iceberg/v1/warehouse/namespaces/{namespace}/tables/{table}",
                StatusOperation(StatusCode::NOT_FOUND),
            )
            .unwrap();
        let mut builder = S3ServiceBuilder::new(TestS3);
        builder.set_route(router);
        builder.set_auth(SimpleAuth::from_single("catalog-test-access", "catalog-test-secret"));
        let mut config = S3Config::default();
        config.presigned_url_max_skew_time_secs = u32::MAX;
        builder.set_config(Arc::new(StaticConfigProvider::new(Arc::new(config))));
        let service = builder.build();

        // Captured from botocore SigV4Auth, independently of the server signer.
        let request = http::Request::builder()
            .method(Method::GET)
            .uri("/iceberg/v1/warehouse/namespaces/ods%1Fkfk_log_order/tables/files")
            .header("host", "catalog.example:9000")
            .header("content-type", "application/json")
            .header("x-amz-date", "20200101T000000Z")
            .header("x-amz-content-sha256", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
            .header(
                "authorization",
                concat!(
                    "AWS4-HMAC-SHA256 Credential=catalog-test-access/20200101/us-east-1/s3/aws4_request, ",
                    "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date, ",
                    "Signature=38357111b8355d0efdc6746cc5e94930c455d2f6741ea38c65e6556fe45d882d"
                ),
            )
            .body(Body::empty())
            .unwrap();
        let response = service.call(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn parse_object_lambda_request_names_bucket_and_key() {
        let object_lambda: Uri = "/demo-bucket/path/to/object.txt?lambdaArn=arn%3Atarget"
            .parse()
            .expect("uri should parse");

        assert_eq!(
            parse_object_lambda_request(&Method::GET, &object_lambda),
            Some(("demo-bucket".to_string(), "path/to/object.txt".to_string()))
        );
    }

    #[test]
    fn s3_route_claims_listen_notification_before_generated_s3_routes() {
        let router: S3Router<StatusOperation> = S3Router::new(false);
        let headers = HeaderMap::new();

        for uri in [
            "/?events=s3:ObjectRemoved:*&x-id=ListenNotification",
            "/demo-bucket?events=s3:ObjectCreated:*&x-id=ListenBucketNotification",
            "/demo-bucket/?events=s3:ObjectCreated:*&events=s3:ObjectRemoved:Delete",
        ] {
            let uri: Uri = uri.parse().expect("uri should parse");
            let mut extensions = http::Extensions::new();
            assert!(
                router.is_match(&Method::GET, &uri, &headers, &mut extensions),
                "listen notification custom route must claim {uri}"
            );
        }
    }

    #[test]
    fn parse_object_lambda_request_rejects_invalid_paths_or_methods() {
        let bucket_without_object: Uri = "/demo-bucket?lambdaArn=arn%3Atarget".parse().expect("uri should parse");
        let wrong_method_lambda: Uri = "/demo-bucket/object?lambdaArn=arn%3Atarget"
            .parse()
            .expect("uri should parse");
        let listen: Uri = "/demo-bucket/object?events=s3:ObjectCreated:*"
            .parse()
            .expect("uri should parse");

        assert!(parse_object_lambda_request(&Method::GET, &bucket_without_object).is_none());
        assert!(parse_object_lambda_request(&Method::PUT, &wrong_method_lambda).is_none());
        assert!(parse_object_lambda_request(&Method::GET, &listen).is_none());
    }

    #[test]
    fn is_object_lambda_request_matches_exact_query_oracle_across_encodings() {
        let cases = [
            (Method::GET, "/b/k"),
            (Method::GET, "/b/k?prefix=a%2Fb&list-type=2"),
            (Method::GET, "/b/k?lambdaArn=arn:aws:s3:us-east-1:123:target"),
            (Method::GET, "/b/k?lambdaArn"),
            (Method::GET, "/b/k?lambdaArn="),
            (Method::GET, "/b/k?foo=1&lambdaArn=a&lambdaArn=b"),
            (Method::GET, "/b/k?%6cambdaArn=arn"),
            (Method::GET, "/b/k?lambda%41rn=arn"),
            (Method::GET, "/b/k?lambdaArn=%ZZ"),
            (Method::GET, "/b/k?%ZZ=1&lambdaArn=arn"),
            (Method::GET, "/b/k?lambda+Arn=arn"),
            (Method::GET, "/b/k?LAMBDAARN=arn"),
            (Method::GET, "/b/k/?lambdaArn=arn"),
            (Method::GET, "/b/?lambdaArn=arn"),
            (Method::GET, "//k?lambdaArn=arn"),
            (Method::GET, "/b?lambdaArn=arn"),
            (Method::HEAD, "/b/k?lambdaArn=arn"),
            (Method::POST, "/b/k?lambdaArn=arn"),
        ];
        for (method, raw_uri) in cases {
            let uri: Uri = raw_uri.parse().expect("uri should parse");
            let oracle = method == Method::GET
                && query_value_exact(&uri, "lambdaArn").is_some()
                && extract_bucket_object_path(uri.path()).is_some();
            assert_eq!(is_object_lambda_request(&method, &uri), oracle, "{method} {raw_uri}");
            assert_eq!(parse_object_lambda_request(&method, &uri).is_some(), oracle, "{method} {raw_uri}");
        }
    }

    #[test]
    fn validate_object_lambda_query_rejects_missing_empty_or_invalid_arn() {
        let missing: Uri = "/demo-bucket/object.txt".parse().expect("uri should parse");
        let empty: Uri = "/demo-bucket/object.txt?lambdaArn=".parse().expect("uri should parse");
        let duplicated: Uri = "/demo-bucket/object.txt?lambdaArn=a&lambdaArn=b"
            .parse()
            .expect("uri should parse");
        let invalid_format: Uri = "/demo-bucket/object.txt?lambdaArn=not-an-arn"
            .parse()
            .expect("uri should parse");

        assert_eq!(
            validate_object_lambda_query(&missing)
                .expect_err("missing lambdaArn should fail")
                .code(),
            &S3ErrorCode::InvalidRequest
        );
        assert_eq!(
            validate_object_lambda_query(&empty)
                .expect_err("empty lambdaArn should fail")
                .code(),
            &S3ErrorCode::InvalidRequest
        );
        assert_eq!(
            validate_object_lambda_query(&duplicated)
                .expect_err("duplicated lambdaArn should fail")
                .code(),
            &S3ErrorCode::InvalidRequest
        );
        assert_eq!(
            validate_object_lambda_query(&invalid_format)
                .expect_err("invalid lambdaArn should fail")
                .code(),
            &S3ErrorCode::InvalidRequest
        );
    }

    #[test]
    fn validate_object_lambda_query_accepts_arn() {
        let valid: Uri = "/demo-bucket/object.txt?lambdaArn=arn%3Aacme%3As3-object-lambda%3A%3Atransformer%3Awebhook"
            .parse()
            .expect("uri should parse");

        assert!(validate_object_lambda_query(&valid).is_ok());
    }

    #[test]
    fn resolve_object_lambda_webhook_config_from_server_config_accepts_enabled_webhook_target() {
        let arn = "arn:acme:s3-object-lambda::transformer:webhook"
            .parse::<rustfs_targets::arn::ARN>()
            .expect("arn should parse");
        let config = rustfs_config::server_config::Config(std::collections::HashMap::from([(
            LAMBDA_WEBHOOK_SUB_SYS.to_string(),
            std::collections::HashMap::from([(
                "transformer".to_string(),
                rustfs_config::server_config::KVS(vec![
                    rustfs_config::server_config::KV {
                        key: ENABLE_KEY.to_string(),
                        value: "on".to_string(),
                        hidden_if_empty: false,
                    },
                    rustfs_config::server_config::KV {
                        key: WEBHOOK_ENDPOINT.to_string(),
                        value: "https://example.com/transform".to_string(),
                        hidden_if_empty: false,
                    },
                    rustfs_config::server_config::KV {
                        key: WEBHOOK_AUTH_TOKEN.to_string(),
                        value: "secret-token".to_string(),
                        hidden_if_empty: true,
                    },
                ]),
            )]),
        )]));

        let resolved = resolve_object_lambda_webhook_config_from_server_config(&config, &arn).expect("config should resolve");

        assert_eq!(resolved.endpoint.as_str(), "https://example.com/transform");
        assert_eq!(resolved.auth_token, "secret-token");
        assert!(!resolved.skip_tls_verify);
        assert!(resolved.response_header_timeout.is_none());
    }

    #[test]
    fn resolve_object_lambda_webhook_config_from_server_config_accepts_named_webhook_target() {
        let arn = "arn:acme:s3-object-lambda::transformer:webhook-csv"
            .parse::<rustfs_targets::arn::ARN>()
            .expect("arn should parse");
        let config = rustfs_config::server_config::Config(std::collections::HashMap::from([(
            LAMBDA_WEBHOOK_SUB_SYS.to_string(),
            std::collections::HashMap::from([(
                "transformer".to_string(),
                rustfs_config::server_config::KVS(vec![
                    rustfs_config::server_config::KV {
                        key: ENABLE_KEY.to_string(),
                        value: "on".to_string(),
                        hidden_if_empty: false,
                    },
                    rustfs_config::server_config::KV {
                        key: WEBHOOK_ENDPOINT.to_string(),
                        value: "https://example.com/transform-csv".to_string(),
                        hidden_if_empty: false,
                    },
                ]),
            )]),
        )]));

        let resolved = resolve_object_lambda_webhook_config_from_server_config(&config, &arn).expect("config should resolve");
        assert_eq!(resolved.endpoint.as_str(), "https://example.com/transform-csv");
    }

    #[test]
    fn resolve_object_lambda_webhook_config_from_server_config_parses_response_header_timeout() {
        let arn = "arn:acme:s3-object-lambda::transformer:webhook"
            .parse::<rustfs_targets::arn::ARN>()
            .expect("arn should parse");
        let config = rustfs_config::server_config::Config(std::collections::HashMap::from([(
            LAMBDA_WEBHOOK_SUB_SYS.to_string(),
            std::collections::HashMap::from([(
                "transformer".to_string(),
                rustfs_config::server_config::KVS(vec![
                    rustfs_config::server_config::KV {
                        key: ENABLE_KEY.to_string(),
                        value: "on".to_string(),
                        hidden_if_empty: false,
                    },
                    rustfs_config::server_config::KV {
                        key: WEBHOOK_ENDPOINT.to_string(),
                        value: "https://example.com/transform".to_string(),
                        hidden_if_empty: false,
                    },
                    rustfs_config::server_config::KV {
                        key: WEBHOOK_RESPONSE_HEADER_TIMEOUT.to_string(),
                        value: "2s".to_string(),
                        hidden_if_empty: false,
                    },
                ]),
            )]),
        )]));

        let resolved = resolve_object_lambda_webhook_config_from_server_config(&config, &arn).expect("config should resolve");
        assert_eq!(resolved.response_header_timeout, Some(Duration::from_secs(2)));
    }

    #[test]
    fn resolve_object_lambda_webhook_config_from_server_config_accepts_notify_webhook_fallback() {
        let arn = "arn:acme:s3-object-lambda::transformer:webhook"
            .parse::<rustfs_targets::arn::ARN>()
            .expect("arn should parse");
        let config = rustfs_config::server_config::Config(std::collections::HashMap::from([(
            NOTIFY_WEBHOOK_SUB_SYS.to_string(),
            std::collections::HashMap::from([(
                "transformer".to_string(),
                rustfs_config::server_config::KVS(vec![
                    rustfs_config::server_config::KV {
                        key: ENABLE_KEY.to_string(),
                        value: "on".to_string(),
                        hidden_if_empty: false,
                    },
                    rustfs_config::server_config::KV {
                        key: WEBHOOK_ENDPOINT.to_string(),
                        value: "https://example.com/notify-transform".to_string(),
                        hidden_if_empty: false,
                    },
                ]),
            )]),
        )]));

        let resolved = resolve_object_lambda_webhook_config_from_server_config(&config, &arn).expect("config should resolve");
        assert_eq!(resolved.endpoint.as_str(), "https://example.com/notify-transform");
    }

    #[test]
    fn resolve_object_lambda_webhook_config_from_server_config_rejects_invalid_response_header_timeout() {
        let arn = "arn:acme:s3-object-lambda::transformer:webhook"
            .parse::<rustfs_targets::arn::ARN>()
            .expect("arn should parse");
        let config = rustfs_config::server_config::Config(std::collections::HashMap::from([(
            LAMBDA_WEBHOOK_SUB_SYS.to_string(),
            std::collections::HashMap::from([(
                "transformer".to_string(),
                rustfs_config::server_config::KVS(vec![
                    rustfs_config::server_config::KV {
                        key: ENABLE_KEY.to_string(),
                        value: "on".to_string(),
                        hidden_if_empty: false,
                    },
                    rustfs_config::server_config::KV {
                        key: WEBHOOK_ENDPOINT.to_string(),
                        value: "https://example.com/transform".to_string(),
                        hidden_if_empty: false,
                    },
                    rustfs_config::server_config::KV {
                        key: WEBHOOK_RESPONSE_HEADER_TIMEOUT.to_string(),
                        value: "definitely-not-a-duration".to_string(),
                        hidden_if_empty: false,
                    },
                ]),
            )]),
        )]));

        let err =
            resolve_object_lambda_webhook_config_from_server_config(&config, &arn).expect_err("invalid timeout should fail");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    }

    #[test]
    fn resolve_object_lambda_webhook_config_from_server_config_rejects_unsupported_or_disabled_targets() {
        let unsupported = "arn:acme:s3-object-lambda::transformer:mqtt"
            .parse::<rustfs_targets::arn::ARN>()
            .expect("arn should parse");
        let empty_config = rustfs_config::server_config::Config(std::collections::HashMap::new());
        let unsupported_err = resolve_object_lambda_webhook_config_from_server_config(&empty_config, &unsupported)
            .expect_err("unsupported target type should fail");
        assert_eq!(unsupported_err.code(), &S3ErrorCode::NotImplemented);

        let webhook = "arn:acme:s3-object-lambda::transformer:webhook"
            .parse::<rustfs_targets::arn::ARN>()
            .expect("arn should parse");
        let disabled_config = rustfs_config::server_config::Config(std::collections::HashMap::from([(
            LAMBDA_WEBHOOK_SUB_SYS.to_string(),
            std::collections::HashMap::from([(
                "transformer".to_string(),
                rustfs_config::server_config::KVS(vec![
                    rustfs_config::server_config::KV {
                        key: ENABLE_KEY.to_string(),
                        value: "off".to_string(),
                        hidden_if_empty: false,
                    },
                    rustfs_config::server_config::KV {
                        key: WEBHOOK_ENDPOINT.to_string(),
                        value: "https://example.com/transform".to_string(),
                        hidden_if_empty: false,
                    },
                ]),
            )]),
        )]));

        let disabled_err = resolve_object_lambda_webhook_config_from_server_config(&disabled_config, &webhook)
            .expect_err("disabled target should fail");
        assert_eq!(disabled_err.code(), &S3ErrorCode::InvalidRequest);
    }

    #[test]
    fn resolve_object_lambda_webhook_config_from_server_config_rejects_loopback_endpoint() {
        let arn = "arn:acme:s3-object-lambda::transformer:webhook"
            .parse::<rustfs_targets::arn::ARN>()
            .expect("arn should parse");
        let config = rustfs_config::server_config::Config(std::collections::HashMap::from([(
            LAMBDA_WEBHOOK_SUB_SYS.to_string(),
            std::collections::HashMap::from([(
                "transformer".to_string(),
                rustfs_config::server_config::KVS(vec![
                    rustfs_config::server_config::KV {
                        key: ENABLE_KEY.to_string(),
                        value: "on".to_string(),
                        hidden_if_empty: false,
                    },
                    rustfs_config::server_config::KV {
                        key: WEBHOOK_ENDPOINT.to_string(),
                        value: "https://127.0.0.1/transform".to_string(),
                        hidden_if_empty: false,
                    },
                ]),
            )]),
        )]));

        let err = resolve_object_lambda_webhook_config_from_server_config(&config, &arn)
            .expect_err("loopback endpoint should be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert!(err.message().unwrap_or_default().contains("not allowed"));
    }

    #[test]
    fn clear_object_lambda_variant_headers_removes_original_object_payload_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::CONTENT_LENGTH, HeaderValue::from_static("7"));
        headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        headers.insert("x-amz-meta-demo", HeaderValue::from_static("value"));
        headers.insert("x-amz-version-id", HeaderValue::from_static("v1"));

        clear_object_lambda_variant_headers(&mut headers);

        assert!(headers.get(http::header::CONTENT_LENGTH).is_none());
        assert!(headers.get(http::header::CONTENT_TYPE).is_none());
        assert!(headers.get("x-amz-meta-demo").is_none());
        assert_eq!(headers.get("x-amz-version-id").and_then(|value| value.to_str().ok()), Some("v1"));
    }

    #[test]
    fn build_object_lambda_passthrough_response_preserves_target_status_and_filters_headers() {
        let mut upstream_headers = HeaderMap::new();
        upstream_headers.insert(http::header::CONTENT_LENGTH, HeaderValue::from_static("7"));
        upstream_headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        upstream_headers.insert("x-amz-meta-demo", HeaderValue::from_static("value"));
        upstream_headers.insert("x-amz-version-id", HeaderValue::from_static("v1"));

        let mut lambda_headers = HeaderMap::new();
        lambda_headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        lambda_headers.insert("x-rustfs-lambda-error", HeaderValue::from_static("upstream"));
        lambda_headers.insert(http::header::CONNECTION, HeaderValue::from_static("keep-alive"));
        lambda_headers.insert("x-amz-request-route", HeaderValue::from_static("route-token"));
        lambda_headers.insert("x-amz-request-token", HeaderValue::from_static("request-token"));

        let (status, headers, _) = build_object_lambda_passthrough_response(
            upstream_headers,
            &lambda_headers,
            StatusCode::BAD_GATEWAY,
            OwnedBody::from("lambda failed"),
        )
        .into_parts();

        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(
            headers.get(http::header::CONTENT_TYPE).and_then(|value| value.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(
            headers.get("x-rustfs-lambda-error").and_then(|value| value.to_str().ok()),
            Some("upstream")
        );
        assert!(headers.get(http::header::CONTENT_LENGTH).is_none());
        assert!(headers.get("x-amz-meta-demo").is_none());
        assert!(headers.get(http::header::CONNECTION).is_none());
        assert!(headers.get("x-amz-request-route").is_none());
        assert!(headers.get("x-amz-request-token").is_none());
        assert_eq!(headers.get("x-amz-version-id").and_then(|value| value.to_str().ok()), Some("v1"));
    }

    #[test]
    fn ghsa_whc2_object_lambda_signs_only_the_configured_s3_origin() {
        let request = crate::admin::operation::test_support::TestRequest::new(
            Method::GET,
            "http://console.example.test/demo-bucket/a%20b/file.txt?lambdaArn=arn%3Aacme%3As3-object-lambda%3A%3Atransformer%3Awebhook&versionId=v1",
        )
        .header("host", "console.example.test")
        .header("x-forwarded-proto", "http")
        .credentials("rustfsadmin", "rustfssecret", None)
        .build();
        let source_url = temp_env::with_var(ENV_OBJECT_LAMBDA_SOURCE_ORIGIN, Some("https://s3.example.test:9443/"), || {
            build_object_lambda_source_url(request.envelope()).expect("source url should build")
        });
        let source_url = Url::parse(&source_url).expect("source url should parse");
        let query_pairs = source_url.query_pairs().collect::<std::collections::BTreeMap<_, _>>();

        assert_eq!(source_url.origin().ascii_serialization(), "https://s3.example.test:9443");
        assert_eq!(source_url.path(), "/demo-bucket/a%20b/file.txt");
        assert_eq!(query_pairs.get("versionId").map(|value| value.as_ref()), Some("v1"));
        assert!(!query_pairs.contains_key("lambdaArn"));
        let expires = query_pairs.get("X-Amz-Expires").and_then(|value| value.parse::<u64>().ok());
        assert_eq!(expires, Some(3600));
        assert_eq!(query_pairs.get("X-Amz-Algorithm").map(|value| value.as_ref()), Some("AWS4-HMAC-SHA256"));
        assert!(query_pairs.contains_key("X-Amz-Signature"));
    }

    #[test]
    fn ghsa_whc2_object_lambda_requires_a_valid_s3_origin() {
        let request = crate::admin::operation::test_support::TestRequest::new(Method::GET, "/demo-bucket/object?lambdaArn=test")
            .header("host", "console.example.test")
            .credentials("rustfsadmin", "rustfssecret", None)
            .build();
        for origin in [
            None,
            Some(""),
            Some("s3.example.test"),
            Some("ftp://s3.example.test"),
            Some("https://user@s3.example.test"),
            Some("https://s3.example.test/prefix"),
            Some("https://s3.example.test/?query"),
            Some("https://s3.example.test/#fragment"),
        ] {
            let result = temp_env::with_var(ENV_OBJECT_LAMBDA_SOURCE_ORIGIN, origin, || {
                build_object_lambda_source_url(request.envelope())
            });
            assert!(matches!(result, Err(error) if error.code() == &S3ErrorCode::ServiceUnavailable));
        }
    }

    #[test]
    fn object_lambda_requires_a_signing_secret_for_its_source_url() {
        let request = crate::admin::operation::test_support::TestRequest::new(Method::GET, "/bucket/object?lambdaArn=test")
            .header("host", "localhost:9000")
            .credentials_without_secret("verified-user", None)
            .build();
        let error = build_object_lambda_source_url(request.envelope()).expect_err("identity alone cannot sign a GET");
        assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn build_object_lambda_event_payload_contains_required_context() {
        let req = S3Request {
            input: Body::from(String::new()),
            method: Method::GET,
            uri: "/demo-bucket/object.txt?lambdaArn=arn%3Aacme%3As3-object-lambda%3A%3Atransformer%3Awebhook"
                .parse()
                .expect("uri should parse"),
            headers: HeaderMap::from_iter([(http::header::HOST, HeaderValue::from_static("localhost:9000"))]),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };

        let payload = build_object_lambda_event_payload(
            &object_lambda_test_envelope(&req),
            "arn:acme:s3-object-lambda::transformer:webhook",
            "https://example.com/source",
            "route-123",
            "token-456",
        )
        .expect("payload should serialize");
        let payload: serde_json::Value = serde_json::from_slice(&payload).expect("payload should be json");

        assert_eq!(payload["getObjectContext"]["inputS3Url"], "https://example.com/source");
        assert_eq!(payload["getObjectContext"]["outputRoute"], "route-123");
        assert_eq!(payload["getObjectContext"]["outputToken"], "token-456");
        assert_eq!(
            payload["configuration"]["accessPointArn"],
            "arn:acme:s3-object-lambda::transformer:webhook"
        );
        assert_eq!(
            payload["userRequest"]["url"],
            "/demo-bucket/object.txt?lambdaArn=arn%3Aacme%3As3-object-lambda%3A%3Atransformer%3Awebhook"
        );
    }

    #[test]
    fn build_object_lambda_event_payload_redacts_sensitive_headers() {
        let req = RequestEnvelope::from_parts(
            RequestHead {
                method: Method::GET,
                uri: "/demo-bucket/object.txt?lambdaArn=arn%3Aacme%3As3-object-lambda%3A%3Atransformer%3Awebhook"
                    .parse()
                    .expect("uri should parse"),
                headers: HeaderMap::from_iter([
                    (http::header::HOST, HeaderValue::from_static("localhost:9000")),
                    (http::header::RANGE, HeaderValue::from_static("bytes=0-9")),
                    (http::header::IF_MATCH, HeaderValue::from_static("\"etag-1\"")),
                    (
                        http::header::AUTHORIZATION,
                        HeaderValue::from_static("AWS4-HMAC-SHA256 Credential=rustfsadmin/20260101/us-east-1/s3/aws4_request"),
                    ),
                    (
                        HeaderName::from_static("x-amz-security-token"),
                        HeaderValue::from_static("session-secret-token"),
                    ),
                    (
                        HeaderName::from_static("x-amz-server-side-encryption-customer-key"),
                        HeaderValue::from_static("MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="),
                    ),
                    (
                        HeaderName::from_static("x-amz-server-side-encryption-customer-key-md5"),
                        HeaderValue::from_static("hRasmdxgYDKV3nvbahU1MA=="),
                    ),
                    (http::header::COOKIE, HeaderValue::from_static("sid=super-secret")),
                ]),
                credentials: None,
                region: None,
                service: None,
            },
            http::Extensions::new(),
        );

        let payload_bytes = build_object_lambda_event_payload(
            &req,
            "arn:acme:s3-object-lambda::transformer:webhook",
            "https://example.com/source",
            "route-123",
            "token-456",
        )
        .expect("payload should serialize");
        let payload: serde_json::Value = serde_json::from_slice(&payload_bytes).expect("payload should be json");
        let headers = &payload["userRequest"]["headers"];

        assert_eq!(headers["host"], "localhost:9000");
        assert_eq!(headers["range"], "bytes=0-9");
        assert_eq!(headers["if-match"], "\"etag-1\"");
        for name in [
            "authorization",
            "x-amz-security-token",
            "x-amz-server-side-encryption-customer-key",
            "x-amz-server-side-encryption-customer-key-md5",
            "cookie",
        ] {
            assert_eq!(headers[name], "***redacted***", "{name} should be redacted");
        }

        let rendered = String::from_utf8(payload_bytes).expect("payload must be valid utf-8");
        assert!(!rendered.contains("MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="));
        assert!(!rendered.contains("hRasmdxgYDKV3nvbahU1MA=="));
        assert!(!rendered.contains("session-secret-token"));
        assert!(!rendered.contains("Credential=rustfsadmin"));
        assert!(!rendered.contains("sid=super-secret"));
    }

    #[test]
    fn validate_object_lambda_response_auth_headers_rejects_missing_or_mismatched_values() {
        let mut matching = HeaderMap::new();
        matching.insert("x-amz-request-route", HeaderValue::from_static("route-123"));
        matching.insert("x-amz-request-token", HeaderValue::from_static("token-456"));
        assert!(validate_object_lambda_response_auth_headers(&matching, "route-123", "token-456").is_ok());

        let missing = HeaderMap::new();
        let err = validate_object_lambda_response_auth_headers(&missing, "route-123", "token-456")
            .expect_err("missing auth headers should fail");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

        let mut mismatched = HeaderMap::new();
        mismatched.insert("x-amz-request-route", HeaderValue::from_static("route-123"));
        mismatched.insert("x-amz-request-token", HeaderValue::from_static("wrong-token"));
        let err = validate_object_lambda_response_auth_headers(&mismatched, "route-123", "token-456")
            .expect_err("mismatched auth headers should fail");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

        for (route, token) in [
            ("Route-123", "token-456"),
            ("route-124", "token-456"),
            ("route-1234", "token-456"),
            ("route-123", "Token-456"),
            ("route-123", "token-457"),
            ("route-123", "token-4567"),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(
                "x-amz-request-route",
                HeaderValue::try_from(route).expect("test route must be a valid header"),
            );
            headers.insert(
                "x-amz-request-token",
                HeaderValue::try_from(token).expect("test token must be a valid header"),
            );
            assert!(
                validate_object_lambda_response_auth_headers(&headers, "route-123", "token-456").is_err(),
                "first-byte, last-byte, and length mismatches must fail: {route}/{token}"
            );
        }
    }

    #[test]
    fn object_lambda_auth_headers_use_constant_time_helper() {
        let source = include_str!("router.rs");
        let (_, validation) = source
            .split_once("fn validate_object_lambda_response_auth_headers(")
            .expect("Object Lambda response validation function");
        let (production, _) = validation.split_once("\n}").expect("end of validation function");
        assert!(!production.contains("route == Some(output_route)"));
        assert!(!production.contains("token == Some(output_token)"));
        assert!(production.contains("constant_time_eq(route, output_route)"));
        assert!(production.contains("constant_time_eq(token, output_token)"));
    }

    #[test]
    fn object_lambda_client_ignores_proxies_and_does_not_follow_redirects() {
        const CHILD_ENV: &str = "RUSTFS_TEST_OBJECT_LAMBDA_PROXY_CHILD";
        const TARGET_URL_ENV: &str = "RUSTFS_TEST_OBJECT_LAMBDA_TARGET_URL";
        const TARGET_ADDR_ENV: &str = "RUSTFS_TEST_OBJECT_LAMBDA_TARGET_ADDR";

        if std::env::var_os(CHILD_ENV).is_some() {
            let endpoint = Url::parse(&std::env::var(TARGET_URL_ENV).expect("child target URL")).expect("target URL");
            let address = std::env::var(TARGET_ADDR_ENV)
                .expect("child target address")
                .parse::<SocketAddr>()
                .expect("target address");
            let config = object_lambda_test_config(endpoint);
            let client = build_object_lambda_http_client_with_resolver(&config, StaticResolver(address.ip()))
                .expect("object lambda client should build");
            tokio::runtime::Runtime::new().expect("child runtime").block_on(async {
                let response = client
                    .get(config.endpoint)
                    .send()
                    .await
                    .expect("object lambda request should bypass environment proxy");
                assert_eq!(response.status(), reqwest::StatusCode::FOUND);
            });
            return;
        }

        use std::io::{Read, Write};
        use std::net::TcpListener as StdTcpListener;

        let target_listener = StdTcpListener::bind("127.0.0.1:0").expect("bind object lambda target");
        let target_address = target_listener.local_addr().expect("object lambda target address");
        let redirect_listener = StdTcpListener::bind("127.0.0.1:0").expect("bind redirect destination");
        let redirect_address = redirect_listener.local_addr().expect("redirect destination address");
        drop(redirect_listener);
        let target = std::thread::spawn(move || {
            let (mut stream, _) = target_listener.accept().expect("accept object lambda request");
            let mut request = [0_u8; 1024];
            let read = stream.read(&mut request).expect("read object lambda request");
            assert!(String::from_utf8_lossy(&request[..read]).starts_with("GET /transform HTTP/1.1"));
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{}/metadata\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        redirect_address.port()
                    )
                    .as_bytes(),
                )
                .expect("write object lambda redirect");
        });
        let proxy_listener = StdTcpListener::bind("127.0.0.1:0").expect("reserve refused proxy address");
        let proxy_address = proxy_listener.local_addr().expect("proxy address");
        drop(proxy_listener);
        let target_url = format!("http://object-lambda.test:{}/transform", target_address.port());
        let proxy_url = format!("http://{proxy_address}");
        let output = std::process::Command::new(std::env::current_exe().expect("resolve current test executable"))
            .arg("object_lambda_client_ignores_proxies_and_does_not_follow_redirects")
            .arg("--nocapture")
            .env(CHILD_ENV, "1")
            .env(TARGET_URL_ENV, target_url)
            .env(TARGET_ADDR_ENV, target_address.to_string())
            .env("HTTP_PROXY", &proxy_url)
            .env("HTTPS_PROXY", &proxy_url)
            .env("ALL_PROXY", &proxy_url)
            .env("NO_PROXY", "")
            .output()
            .expect("run isolated object lambda proxy test child");

        assert!(
            output.status.success(),
            "proxy test child failed: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        target.join().expect("object lambda target should finish");
    }

    #[tokio::test]
    async fn object_lambda_client_uses_configured_outbound_policy_resolver() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind object lambda policy target");
        let address = listener.local_addr().expect("object lambda policy target address");
        let endpoint = Url::parse(&format!("http://{address}/transform")).expect("object lambda endpoint");
        let policy = OutboundPolicy::from_allowed_origins(&endpoint.origin().ascii_serialization())
            .expect("loopback test origin should be explicitly allowed");
        let config = object_lambda_test_config_with_policy(endpoint.clone(), &policy);
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept object lambda policy request");
            let mut request = [0_u8; 1024];
            let read = stream.read(&mut request).await.expect("read object lambda policy request");
            assert!(String::from_utf8_lossy(&request[..read]).starts_with("GET /transform HTTP/1.1"));
            stream
                .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .expect("write object lambda policy response");
        });

        let response = build_object_lambda_http_client(&config)
            .expect("object lambda policy client should build")
            .get(endpoint)
            .send()
            .await
            .expect("configured policy resolver should reach the allowed origin");
        assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);
        server.await.expect("object lambda policy target should finish");
    }

    #[tokio::test]
    async fn object_lambda_client_preserves_hostname_for_tls_sni() {
        use rustls::{
            ServerConnection, StreamOwned,
            pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer},
        };
        use std::io::{Read, Write};
        use std::sync::{Arc, Once};

        static INSTALL_CRYPTO_PROVIDER: Once = Once::new();
        INSTALL_CRYPTO_PROVIDER.call_once(|| {
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        });
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["object-lambda.test".to_string()]).expect("cert should generate");
        let temp_dir = tempfile::tempdir().expect("create temp directory");
        let ca_path = temp_dir.path().join("object-lambda-ca.pem");
        std::fs::write(&ca_path, cert.pem()).expect("write object lambda CA");
        let server_config = Arc::new(
            rustfs_tls_runtime::server_config_builder()
                .expect("test TLS server provider")
                .with_no_client_auth()
                .with_single_cert(
                    vec![cert.der().clone()],
                    PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(signing_key.serialize_der())),
                )
                .expect("server certificate should be valid"),
        );
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind object lambda TLS server");
        let address = listener.local_addr().expect("object lambda TLS address");
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept object lambda TLS request");
            let connection = ServerConnection::new(server_config).expect("server TLS connection");
            let mut stream = StreamOwned::new(connection, stream);
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request).expect("read object lambda TLS request");
            assert_eq!(stream.conn.server_name(), Some("object-lambda.test"));
            stream
                .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .expect("write object lambda TLS response");
        });
        let endpoint =
            Url::parse(&format!("https://object-lambda.test:{}/transform", address.port())).expect("object lambda TLS endpoint");
        let mut config = object_lambda_test_config(endpoint.clone());
        config.client_ca = ca_path.to_string_lossy().into_owned();
        // This is the only object-lambda test that performs a real TLS
        // handshake; under a full-suite nextest run the CPU contention from
        // neighboring tests pushes it past the helper's tight 2s request
        // deadline. SNI preservation, not latency, is under test here.
        config.response_header_timeout = Some(Duration::from_secs(30));

        let response = build_object_lambda_http_client_with_resolver(&config, StaticResolver(address.ip()))
            .expect("object lambda TLS client should build")
            .get(endpoint)
            .send()
            .await
            .expect("TLS request should keep the configured hostname for SNI");
        assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);
        server.join().expect("object lambda TLS server should finish");
    }

    #[test]
    fn object_lambda_tls_warning_redacts_endpoint_details() {
        let captured = CapturedLog::default();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_max_level(tracing::Level::WARN)
            .with_writer(captured.clone())
            .finish();
        let mut config = object_lambda_test_config(
            Url::parse("https://object-lambda.test/private?token=secret").expect("object lambda endpoint"),
        );
        config.skip_tls_verify = true;

        tracing::subscriber::with_default(subscriber, || {
            build_object_lambda_http_client_with_resolver(&config, StaticResolver(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)))
                .expect("object lambda client should build");
        });

        let logs = captured.contents();
        assert!(logs.contains("https://object-lambda.test"));
        for secret in ["/private", "token=secret"] {
            assert!(!logs.contains(secret), "TLS warning leaked {secret}: {logs}");
        }
    }

    #[tokio::test]
    async fn object_lambda_request_error_does_not_expose_endpoint_details() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("reserve refused endpoint");
        let address = listener.local_addr().expect("refused endpoint address");
        drop(listener);
        let request = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("test client should build")
            .get(format!("http://{address}/private?token=secret"));

        let error = send_object_lambda_request(request)
            .await
            .expect_err("refused object lambda request should fail");
        let rendered = error.to_string();
        assert!(rendered.contains("object lambda target request failed"));
        assert!(!rendered.contains("/private"));
        assert!(!rendered.contains("token=secret"));
    }

    #[test]
    fn build_object_lambda_get_request_removes_lambda_arn_and_preserves_request_inputs() {
        let mut req = S3Request {
            input: Body::from(String::new()),
            method: Method::GET,
            uri: "/demo-bucket/object.txt?lambdaArn=arn%3Aacme%3As3-object-lambda%3A%3Atransformer%3Awebhook&versionId=v1&partNumber=7"
                .parse()
                .expect("uri should parse"),
            headers: HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };
        req.headers
            .insert(http::header::RANGE, HeaderValue::from_static("bytes=5-10"));
        req.headers
            .insert(http::header::IF_MATCH, HeaderValue::from_static("\"abc\""));

        let (uri, input) = build_object_lambda_get_request(&object_lambda_test_envelope(&req), "demo-bucket", "object.txt")
            .expect("bridge request should build");

        assert_eq!(uri.path(), "/demo-bucket/object.txt");
        assert_eq!(uri.query(), Some("versionId=v1&partNumber=7"));
        assert_eq!(input.bucket, "demo-bucket");
        assert_eq!(input.key, "object.txt");
        assert_eq!(input.version_id.as_deref(), Some("v1"));
        assert_eq!(input.part_number, Some(7));
        assert_eq!(input.range, Some(rustfs_gateway_types::ByteRange::FromTo { first: 5, last: 10 }));
        req.headers
            .insert(http::header::IF_MATCH, HeaderValue::from_static("invalid etag"));
        assert!(build_object_lambda_get_request(&object_lambda_test_envelope(&req), "demo-bucket", "object.txt").is_err());
    }

    #[test]
    fn build_object_lambda_get_request_rejects_invalid_range_header() {
        let mut req = S3Request {
            input: Body::from(String::new()),
            method: Method::GET,
            uri: "/demo-bucket/object.txt?lambdaArn=arn%3Aacme%3As3-object-lambda%3A%3Atransformer%3Awebhook"
                .parse()
                .expect("uri should parse"),
            headers: HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };
        req.headers
            .insert(http::header::RANGE, HeaderValue::from_static("bytes=10-5"));

        let err = build_object_lambda_get_request(&object_lambda_test_envelope(&req), "demo-bucket", "object.txt")
            .err()
            .expect("invalid range must fail");
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
    }

    #[test]
    fn object_lambda_maps_native_get_object_headers() {
        let output = GetObjectOutputFacts {
            dto: rustfs_gateway_types::dto::GetObjectOutput {
                content_length: Some(7),
                content_type: Some("text/plain".to_owned()),
                accept_ranges: Some("bytes".to_owned()),
                version_id: Some("v1".to_owned()),
                metadata: [("custom-key".to_owned(), "custom-value".to_owned())].into_iter().collect(),
                ..Default::default()
            },
            ..Default::default()
        };
        let headers = build_get_object_response_headers(&output, HeaderMap::new()).expect("valid object headers");
        assert_eq!(
            headers
                .get(http::header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok()),
            Some("7")
        );
        assert_eq!(
            headers.get(http::header::CONTENT_TYPE).and_then(|value| value.to_str().ok()),
            Some("text/plain")
        );
        assert_eq!(
            headers.get(http::header::ACCEPT_RANGES).and_then(|value| value.to_str().ok()),
            Some("bytes")
        );
        assert_eq!(headers.get("x-amz-version-id").and_then(|value| value.to_str().ok()), Some("v1"));
        assert_eq!(
            headers.get("x-amz-meta-custom-key").and_then(|value| value.to_str().ok()),
            Some("custom-value")
        );
    }

    #[test]
    fn object_lambda_maps_utf8_headers_and_encodes_user_metadata() {
        let cache_control = r#"max-age=60, ext="café""#;
        let content_disposition = r#"attachment; filename="café.txt""#;
        let content_encoding = "br, café";
        let content_language = "fr-FR, été";
        let content_type = "text/plain; title=café";
        let expires = "été-2030";
        let expiration = r#"expiry-date="Fri, 21 Dec 2029 00:00:00 GMT", rule-id="保留策略""#;
        let literal_encoded_word = "=?UTF-8?Q?literal?=";
        let output = GetObjectOutputFacts {
            dto: rustfs_gateway_types::dto::GetObjectOutput {
                cache_control: Some(cache_control.to_owned()),
                content_disposition: Some(content_disposition.to_owned()),
                content_encoding: Some(content_encoding.to_owned()),
                content_language: Some(content_language.to_owned()),
                content_type: Some(content_type.to_owned()),
                expires: Some(expires.to_owned().into()),
                expiration: Some(expiration.to_owned().into()),
                metadata: [
                    ("ascii".to_owned(), "plain-value".to_owned()),
                    ("caption".to_owned(), "中文".to_owned()),
                    ("literal".to_owned(), literal_encoded_word.to_owned()),
                ]
                .into_iter()
                .collect(),
                ..Default::default()
            },
            ..Default::default()
        };

        let headers = build_get_object_response_headers(&output, HeaderMap::new()).expect("UTF-8 object headers");
        assert_eq!(headers[http::header::CACHE_CONTROL].as_bytes(), cache_control.as_bytes());
        assert_eq!(headers[http::header::CONTENT_DISPOSITION].as_bytes(), content_disposition.as_bytes());
        assert_eq!(headers[http::header::CONTENT_ENCODING].as_bytes(), content_encoding.as_bytes());
        assert_eq!(headers[http::header::CONTENT_LANGUAGE].as_bytes(), content_language.as_bytes());
        assert_eq!(headers[http::header::CONTENT_TYPE].as_bytes(), content_type.as_bytes());
        assert_eq!(headers[http::header::EXPIRES].as_bytes(), expires.as_bytes());
        assert_eq!(headers["x-amz-expiration"].as_bytes(), expiration.as_bytes());
        assert_eq!(headers["x-amz-meta-ascii"], "plain-value");
        assert_eq!(headers["x-amz-meta-caption"], "=?UTF-8?B?5Lit5paH?=");
        let encoded_literal = headers["x-amz-meta-literal"].to_str().expect("ASCII RFC 2047 metadata");
        assert_ne!(encoded_literal, literal_encoded_word);
        assert_eq!(
            rustfs_gateway_http::decode_metadata_value(encoded_literal)
                .expect("round-trip literal metadata")
                .as_ref(),
            literal_encoded_word
        );

        for invalid in ["café\rtest", "café\ntest", "café\0test"] {
            for facts in [
                GetObjectOutputFacts {
                    dto: rustfs_gateway_types::dto::GetObjectOutput {
                        cache_control: Some(invalid.to_owned()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                GetObjectOutputFacts {
                    dto: rustfs_gateway_types::dto::GetObjectOutput {
                        content_disposition: Some(invalid.to_owned()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                GetObjectOutputFacts {
                    dto: rustfs_gateway_types::dto::GetObjectOutput {
                        content_encoding: Some(invalid.to_owned()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                GetObjectOutputFacts {
                    dto: rustfs_gateway_types::dto::GetObjectOutput {
                        content_language: Some(invalid.to_owned()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                GetObjectOutputFacts {
                    dto: rustfs_gateway_types::dto::GetObjectOutput {
                        content_type: Some(invalid.to_owned()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                GetObjectOutputFacts {
                    dto: rustfs_gateway_types::dto::GetObjectOutput {
                        expires: Some(invalid.to_owned().into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                GetObjectOutputFacts {
                    dto: rustfs_gateway_types::dto::GetObjectOutput {
                        expiration: Some(invalid.to_owned().into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            ] {
                let err = build_get_object_response_headers(&facts, HeaderMap::new())
                    .expect_err("control characters in stored headers must be rejected");
                assert_eq!(err.code(), &S3ErrorCode::InternalError);
            }
        }
    }

    #[test]
    fn object_lambda_not_modified_response_preserves_utf8_headers() {
        let mut stored = HeaderMap::new();
        let cache_control = r#"max-age=60, ext="café""#;
        let expires = "été-2030";
        stored.insert(http::header::ETAG, HeaderValue::from_bytes(b"\"\xc3\xa9\"").unwrap());
        stored.insert(http::header::CACHE_CONTROL, HeaderValue::from_bytes(cache_control.as_bytes()).unwrap());
        stored.insert(http::header::EXPIRES, HeaderValue::from_bytes(expires.as_bytes()).unwrap());
        stored.insert(http::header::CONTENT_LENGTH, HeaderValue::from_static("7"));
        stored.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        stored.insert(http::header::TRANSFER_ENCODING, HeaderValue::from_static("chunked"));

        let mut error = S3Error::new(S3ErrorCode::NotModified);
        error.set_status_code(StatusCode::NOT_MODIFIED);
        error.set_headers(stored);
        assert!(is_not_modified(&error));

        let (status, headers, _) = object_lambda_not_modified_response(error).into_parts();
        assert_eq!(status, StatusCode::NOT_MODIFIED);
        assert_eq!(headers[http::header::ETAG].as_bytes(), b"\"\xc3\xa9\"");
        assert_eq!(headers[http::header::CACHE_CONTROL].as_bytes(), cache_control.as_bytes());
        assert_eq!(headers[http::header::EXPIRES].as_bytes(), expires.as_bytes());
        assert!(!headers.contains_key(http::header::CONTENT_LENGTH));
        assert!(!headers.contains_key(http::header::CONTENT_TYPE));
        assert!(!headers.contains_key(http::header::TRANSFER_ENCODING));

        for (code, status) in [
            (S3ErrorCode::NotModified, StatusCode::BAD_REQUEST),
            (S3ErrorCode::AccessDenied, StatusCode::NOT_MODIFIED),
        ] {
            let mut other = S3Error::new(code);
            other.set_status_code(status);
            assert!(!is_not_modified(&other));
        }
    }

    #[tokio::test]
    async fn mrf_cluster_routes_require_signature_and_handler_authentication() {
        let mut router = S3Router::new(false);
        crate::admin::handlers::heal::register_heal_route(&mut router).expect("production heal routes register");

        for prefix in ["/rustfs/admin", "/minio/admin"] {
            for (method, suffix) in [
                (Method::GET, ""),
                (Method::GET, "/responsibilities"),
                (Method::GET, "/responsibilities/node/00000000-0000-4000-8000-000000000001"),
                (Method::POST, "/responsibilities/actions"),
            ] {
                let path = format!("{prefix}/v4/heal/mrf/cluster{suffix}");
                assert!(router.contains_compatible_route(method.clone(), &path));
                let mut req = router_request(method, "/");
                req.uri = path.parse().expect("MRF cluster route parses");
                let error = router
                    .check_access(&mut req)
                    .await
                    .expect_err("MRF cluster route must require a signature");
                assert_eq!(error.code(), &s3s::S3ErrorCode::AccessDenied);

                let error = router
                    .call(req)
                    .await
                    .expect_err("MRF cluster route must dispatch to an authenticated handler");
                assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidRequest);
                assert!(error.to_string().contains("authentication required"));
            }
        }
    }

    #[tokio::test]
    async fn check_access_rejects_anonymous_replication_extension_request() {
        let router: S3Router<AdminOperation> = S3Router::new(false);
        let mut req = S3Request {
            input: Body::from(String::new()),
            method: Method::GET,
            uri: "/demo-bucket?replication-metrics".parse().expect("uri should parse"),
            headers: HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };

        let err = router
            .check_access(&mut req)
            .await
            .expect_err("anonymous extension request must be denied");
        assert_eq!(err.code(), &s3s::S3ErrorCode::AccessDenied);
    }

    #[tokio::test]
    async fn custom_routes_reject_signature_v2_arguments() {
        let router: S3Router<AdminOperation> = S3Router::new(false);
        for uri in [
            "/rustfs/admin/v3/add-user?accessKey=target",
            "/minio/admin/v3/set-user-or-group-policy?userOrGroup=target",
            "/?Action=AssumeRole",
            "/bucket?replication-metrics",
            "/iceberg/v1/config",
        ] {
            for presigned in [false, true] {
                let method = if uri.contains("replication-metrics") {
                    Method::GET
                } else {
                    Method::POST
                };
                let mut req = router_request(method, uri);
                req.credentials = Some(s3s::auth::Credentials {
                    access_key: "test".into(),
                    secret_key: "secret".into(),
                });
                req.headers
                    .insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/x-www-form-urlencoded"));
                if presigned {
                    let separator = if uri.contains('?') { '&' } else { '?' };
                    req.uri = format!("{uri}{separator}%53ignature=captured&AWSAccessKeyId=test&Expires=1790000000")
                        .parse()
                        .unwrap();
                } else {
                    req.headers
                        .insert(http::header::AUTHORIZATION, HeaderValue::from_static("AWS test:captured"));
                }
                let error = router
                    .check_access(&mut req)
                    .await
                    .expect_err("V2 custom arguments are not signed");
                assert_eq!(error.code(), &s3s::S3ErrorCode::AccessDenied, "{uri}");
                assert_eq!(
                    error.message(),
                    Some("Header or query Signature Version 4 is required for this operation")
                );
            }
        }
    }

    #[tokio::test]
    async fn custom_routes_preserve_verified_sigv4_access() {
        let router: S3Router<AdminOperation> = S3Router::new(false);
        for uri in ["/rustfs/admin/v3/info", "/bucket?replication-metrics", "/?Action=AssumeRole"] {
            let mut req = router_request(Method::GET, uri);
            req.credentials = Some(s3s::auth::Credentials {
                access_key: "test".into(),
                secret_key: "secret".into(),
            });
            req.headers.insert(http::header::AUTHORIZATION, HeaderValue::from_static(
                "AWS4-HMAC-SHA256 Credential=test/20260827/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=0000000000000000000000000000000000000000000000000000000000000000"
            ));
            router
                .check_access(&mut req)
                .await
                .expect("verified V4 requests remain accepted");
        }
    }

    #[tokio::test]
    async fn custom_routes_reject_post_policy_authentication() {
        let router: S3Router<AdminOperation> = S3Router::new(false);
        for content_type in ["multipart/form-data; boundary=upload", "Multipart/Form-Data; boundary=upload"] {
            let mut req = router_request(Method::POST, "/rustfs/admin/v3/service?action=stop");
            req.credentials = Some(s3s::auth::Credentials {
                access_key: "test".into(),
                secret_key: "secret".into(),
            });
            req.headers
                .insert(http::header::CONTENT_TYPE, HeaderValue::from_static(content_type));
            let error = router
                .check_access(&mut req)
                .await
                .expect_err("upload form signatures do not authorize admin routes");
            assert_eq!(error.code(), &s3s::S3ErrorCode::AccessDenied);
        }
    }

    /// GHSA-g8w9-qw9q-fghr: custom routes must apply the presigned
    /// signed-header rule too, since they never reach `S3Access::check`.
    #[tokio::test]
    async fn ghsa_g8w9_check_access_rejects_unsigned_amz_header_on_presigned_custom_route() {
        let router: S3Router<AdminOperation> = S3Router::new(false);
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-tagging", HeaderValue::from_static("owner=attacker"));
        let mut req = S3Request {
            input: Body::from(String::new()),
            method: Method::GET,
            uri: "/demo-bucket?replication-metrics&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20260827T000000Z&X-Amz-Expires=900&X-Amz-SignedHeaders=host&X-Amz-Credential=test%2F20260827%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=signature"
                .parse()
                .expect("uri should parse"),
            headers,
            extensions: http::Extensions::new(),
            credentials: Some(s3s::auth::Credentials {
                access_key: "test".into(),
                secret_key: s3s::auth::SecretKey::from("secret".to_string()),
            }),
            region: None,
            service: None,
            trailing_headers: None,
        };

        let err = router
            .check_access(&mut req)
            .await
            .expect_err("presigned custom-route request with an unsigned x-amz header must be denied");
        assert_eq!(err.code(), &s3s::S3ErrorCode::AccessDenied);
        assert_eq!(err.message(), Some(crate::auth::UNSIGNED_HEADERS_MESSAGE));
    }

    /// GHSA-xm99-m3gq-83g8: custom routes must apply the header-signed SigV4
    /// signed-header rule too, since they never reach `S3Access::check`.
    #[tokio::test]
    async fn ghsa_xm99_check_access_rejects_unsigned_amz_header_on_header_signed_custom_route() {
        let router: S3Router<AdminOperation> = S3Router::new(false);
        let mut headers = HeaderMap::new();
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential=test/20260827/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={}",
            "0".repeat(64)
        );
        headers.insert("authorization", authorization.parse().expect("authorization"));
        headers.insert("x-amz-date", HeaderValue::from_static("20260827T000000Z"));
        headers.insert("x-amz-content-sha256", HeaderValue::from_static("UNSIGNED-PAYLOAD"));
        headers.insert("x-amz-tagging", HeaderValue::from_static("owner=attacker"));
        let mut req = S3Request {
            input: Body::from(String::new()),
            method: Method::GET,
            uri: "/demo-bucket?replication-metrics".parse().expect("uri should parse"),
            headers,
            extensions: http::Extensions::new(),
            credentials: Some(s3s::auth::Credentials {
                access_key: "test".into(),
                secret_key: s3s::auth::SecretKey::from("secret".to_string()),
            }),
            region: None,
            service: None,
            trailing_headers: None,
        };

        let err = router
            .check_access(&mut req)
            .await
            .expect_err("header-signed custom-route request with an unsigned x-amz header must be denied");
        assert_eq!(err.code(), &s3s::S3ErrorCode::AccessDenied);
        assert_eq!(err.message(), Some(crate::auth::UNSIGNED_HEADERS_MESSAGE));
    }

    // backlog#1052 S2: the router hands its server's context slot to every
    // dispatched request via extensions, so the static admin operations can
    // resolve their server's store instead of the process default.
    #[tokio::test]
    async fn check_access_injects_server_context_slot_into_request_extensions() {
        let mut router: S3Router<AdminOperation> = S3Router::new(false);
        let server_ctx = ServerContextSlot::new();
        router.set_server_ctx(server_ctx.clone());

        let mut req = S3Request {
            input: Body::from(String::new()),
            method: Method::GET,
            uri: "/demo-bucket?replication-metrics".parse().expect("uri should parse"),
            headers: HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };

        let _ = router.check_access(&mut req).await;

        let injected = req
            .extensions
            .get::<Arc<ServerContextSlot>>()
            .expect("dispatch must inject the server context slot");
        assert!(Arc::ptr_eq(injected, &server_ctx), "the injected slot must be this router's slot");
    }

    #[tokio::test]
    async fn check_access_rejects_anonymous_misc_extension_request() {
        let router: S3Router<AdminOperation> = S3Router::new(false);
        let mut req = S3Request {
            input: Body::from(String::new()),
            method: Method::GET,
            uri: "/demo-bucket/path/object.txt?lambdaArn=arn%3Atarget"
                .parse()
                .expect("uri should parse"),
            headers: HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };

        let err = router
            .check_access(&mut req)
            .await
            .expect_err("anonymous extension request must be denied");
        assert_eq!(err.code(), &s3s::S3ErrorCode::AccessDenied);
    }

    #[tokio::test]
    async fn check_access_rejects_anonymous_profile_request() {
        let router: S3Router<AdminOperation> = S3Router::new(false);
        let mut req = S3Request {
            input: Body::from(String::new()),
            method: Method::GET,
            uri: PROFILE_CPU_PATH.parse().expect("uri should parse"),
            headers: HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };

        let err = router
            .check_access(&mut req)
            .await
            .expect_err("anonymous profile request must be denied");
        assert_eq!(err.code(), &s3s::S3ErrorCode::AccessDenied);
    }

    #[tokio::test]
    async fn check_access_limits_anonymous_sts_exemption_to_form_content_type() {
        let router: S3Router<AdminOperation> = S3Router::new(false);
        let request = |content_type: Option<&'static str>| {
            let mut headers = HeaderMap::new();
            if let Some(content_type) = content_type {
                headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static(content_type));
            }
            S3Request {
                input: Body::from(String::from("Action=AssumeRoleWithWebIdentity")),
                method: Method::POST,
                uri: Uri::from_static("/"),
                headers,
                extensions: http::Extensions::new(),
                credentials: None,
                region: None,
                service: None,
                trailing_headers: None,
            }
        };

        for content_type in [None, Some("application/json")] {
            let mut req = request(content_type);
            let err = router
                .check_access(&mut req)
                .await
                .expect_err("anonymous STS request without form content type must be denied");
            assert_eq!(err.code(), &s3s::S3ErrorCode::AccessDenied);
        }

        let mut req = request(Some("application/x-www-form-urlencoded"));
        router
            .check_access(&mut req)
            .await
            .expect("anonymous form-encoded STS request should reach identity validation");
    }

    #[tokio::test]
    async fn check_access_allows_object_zip_download_token_navigation() {
        let router: S3Router<AdminOperation> = S3Router::new(false);
        let mut req = S3Request {
            input: Body::from(String::new()),
            method: Method::GET,
            uri: "/rustfs/admin/v3/object-zip-downloads/example.zip?token=abc"
                .parse()
                .expect("uri should parse"),
            headers: HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };

        router
            .check_access(&mut req)
            .await
            .expect("token download navigation should reach the handler");
        let id = uuid::Uuid::new_v4();
        let base = format!("/rustfs/admin/media/v5/objectZipDownloads/{id}.zip");
        req.uri = format!("{base}?token=abc").parse().unwrap();
        router.check_access(&mut req).await.unwrap();
        for path in [
            base.clone(),
            format!("{base}?token="),
            format!("{base}?token=abc&token=other"),
            format!("{base}?other=x&token=abc"),
            format!("{base}/other?token=abc"),
            "/rustfs/admin/media/v5/objectZipDownloads/invalid.zip?token=abc".to_owned(),
        ] {
            req.uri = path.parse().unwrap();
            assert!(router.check_access(&mut req).await.is_err(), "{path}");
        }
        req.uri = format!("{base}?token=abc").parse().unwrap();
        req.method = Method::POST;
        assert!(router.check_access(&mut req).await.is_err());
    }

    #[tokio::test]
    async fn check_access_rejects_object_zip_download_without_token() {
        let router: S3Router<AdminOperation> = S3Router::new(false);
        let mut req = S3Request {
            input: Body::from(String::new()),
            method: Method::GET,
            uri: "/rustfs/admin/v3/object-zip-downloads/example.zip"
                .parse()
                .expect("uri should parse"),
            headers: HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };

        let err = router
            .check_access(&mut req)
            .await
            .expect_err("token download without token must be denied before handler");
        assert_eq!(err.code(), &s3s::S3ErrorCode::AccessDenied);
    }

    #[tokio::test]
    async fn check_access_rejects_anonymous_object_zip_download_post() {
        let router: S3Router<AdminOperation> = S3Router::new(false);
        let mut req = S3Request {
            input: Body::from(String::new()),
            method: Method::POST,
            uri: "/rustfs/admin/v3/object-zip-downloads?token=abc"
                .parse()
                .expect("uri should parse"),
            headers: HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };

        let err = router
            .check_access(&mut req)
            .await
            .expect_err("token exception must not apply to POST");
        assert_eq!(err.code(), &s3s::S3ErrorCode::AccessDenied);
    }
}

#[cfg(test)]
#[derive(Debug, Clone)]
pub struct Extra {
    pub credentials: Option<s3s::auth::Credentials>,
    pub region: Option<s3s::region::Region>,
    pub service: Option<String>,
}

#[cfg(test)]
fn legacy_admin_response(response: AdminResponse) -> S3Response<Body> {
    let (status, headers, body) = response.into_parts();
    let mut answer = S3Response::with_headers(Body::http_body(body), headers);
    answer.status = Some(status);
    answer
}

#[cfg(test)]
fn convert_request(req: S3Request<Body>) -> http::Request<Body> {
    let (mut parts, _) = http::Request::new(Body::empty()).into_parts();
    parts.method = req.method;
    parts.uri = req.uri;
    parts.headers = req.headers;
    parts.extensions = req.extensions;
    parts.extensions.insert(Extra {
        credentials: req.credentials,
        region: req.region,
        service: req.service,
    });
    http::Request::from_parts(parts, req.input)
}

#[cfg(test)]
fn convert_response(resp: http::Response<axum::body::Body>) -> S3Response<Body> {
    let (parts, body) = resp.into_parts();
    let mut s3_resp = S3Response::new(Body::http_body_unsync(body));
    s3_resp.status = Some(parts.status);
    s3_resp.headers = parts.headers;
    s3_resp.extensions = parts.extensions;
    s3_resp
}

#[cfg(test)]
fn envelope_from_s3s<T>(req: &S3Request<T>) -> RequestEnvelope {
    let credentials = req.credentials.as_ref().map(|credentials| {
        let session_token = get_session_token(&req.uri, &req.headers).map(str::to_owned);
        // An empty secret is not a key: carry it as absent so every reader fails closed.
        RequestCredentials::new(
            credentials.access_key.clone(),
            credentials.secret_key.expose().to_owned(),
            session_token.clone(),
        )
        .unwrap_or_else(|_| RequestCredentials::without_secret_key(credentials.access_key.clone(), session_token))
    });
    let head = RequestHead {
        method: req.method.clone(),
        uri: req.uri.clone(),
        headers: req.headers.clone(),
        credentials,
        region: req.region.as_ref().map(|region| region.as_str().to_owned()),
        service: req.service.clone(),
    };
    RequestEnvelope::from_parts(head, req.extensions.clone())
}

#[cfg(test)]
mod legacy_envelope_tests {
    use super::{RequestCredentials, S3Request, ServerContextSlot, envelope_from_s3s};
    use crate::shared_types::{NativeTlsTransport, RemoteAddr};
    use http::{Extensions, HeaderMap, HeaderValue, Method};
    use s3s::auth::Credentials as S3sCredentials;
    use std::net::SocketAddr;
    use std::sync::Arc;

    const PEER: ([u8; 4], u16) = ([10, 0, 0, 7], 41000);

    fn request(extensions: Extensions) -> S3Request<()> {
        S3Request {
            input: (),
            method: Method::PUT,
            uri: "/bucket/key".parse().expect("static uri"),
            headers: HeaderMap::new(),
            extensions,
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn credentials() -> Option<S3sCredentials> {
        Some(S3sCredentials {
            access_key: "AKIAENVELOPE".to_owned(),
            secret_key: "envelope-secret".into(),
        })
    }

    #[test]
    fn from_s3s_copies_request_head_credentials_and_extensions() {
        let server_context = ServerContextSlot::new();
        let mut extensions = Extensions::new();
        extensions.insert(Some(RemoteAddr(SocketAddr::from(PEER))));
        extensions.insert(NativeTlsTransport(true));
        extensions.insert(Arc::clone(&server_context));
        let mut req = request(extensions);
        req.method = Method::POST;
        req.uri = "/bucket/key?uploads".parse().expect("static uri");
        req.headers.insert("x-envelope-probe", HeaderValue::from_static("probe"));
        req.headers
            .insert("x-amz-security-token", HeaderValue::from_static("header-token"));
        req.credentials = credentials();
        req.region = Some("eu-west-3".parse().expect("valid region"));
        req.service = Some("s3".to_owned());

        let envelope = envelope_from_s3s(&req);

        assert_eq!(envelope.method(), Method::POST);
        assert_eq!(envelope.uri(), &req.uri);
        assert_eq!(envelope.headers(), &req.headers);
        let credentials = envelope.credentials().expect("credentials");
        assert_eq!(credentials.access_key(), "AKIAENVELOPE");
        assert_eq!(credentials.secret_key(), Some("envelope-secret"));
        assert_eq!(credentials.session_token(), Some("header-token"));
        assert_eq!(envelope.region(), Some("eu-west-3"));
        assert_eq!(envelope.service(), Some("s3"));
        assert_eq!(envelope.remote_addr(), Some(SocketAddr::from(PEER)));
        assert_eq!(envelope.native_tls_transport(), Some(true));
        assert!(
            envelope
                .server_context()
                .is_some_and(|slot| Arc::ptr_eq(slot, &server_context))
        );
        assert!(envelope.residual_extensions().is_empty(), "residual bag");
    }

    #[test]
    fn from_s3s_leaves_absent_payloads_none() {
        let mut req = request(Extensions::new());
        // A token on an anonymous request must not conjure credentials.
        req.headers
            .insert("x-amz-security-token", HeaderValue::from_static("anonymous-token"));

        let envelope = envelope_from_s3s(&req);

        assert!(envelope.credentials().is_none(), "credentials");
        assert_eq!(envelope.region(), None, "region");
        assert_eq!(envelope.service(), None, "service");
        assert_eq!(envelope.remote_addr(), None, "remote_addr");
        assert_eq!(envelope.native_tls_transport(), None, "native_tls_transport");
        assert!(envelope.server_context().is_none(), "server_context");
        assert!(envelope.residual_extensions().is_empty(), "residual bag");
    }

    #[test]
    fn from_s3s_takes_the_session_token_from_the_query_without_a_header() {
        let mut req = request(Extensions::new());
        req.uri = "/bucket/key?X-Amz-Security-Token=query-token".parse().expect("static uri");
        req.credentials = credentials();

        let envelope = envelope_from_s3s(&req);

        assert_eq!(envelope.credentials().and_then(RequestCredentials::session_token), Some("query-token"));
    }

    #[test]
    fn from_s3s_leaves_the_session_token_none_when_the_request_carries_none() {
        let mut req = request(Extensions::new());
        req.credentials = credentials();

        let envelope = envelope_from_s3s(&req);

        let credentials = envelope.credentials().expect("credentials");
        assert_eq!(credentials.access_key(), "AKIAENVELOPE");
        assert_eq!(credentials.session_token(), None);
    }

    #[test]
    fn from_s3s_keeps_empty_secret_key_absent() {
        let mut req = request(Extensions::new());
        req.credentials = Some(S3sCredentials {
            access_key: "AKIAENVELOPE".to_owned(),
            secret_key: "".into(),
        });

        let envelope = envelope_from_s3s(&req);

        let credentials = envelope.credentials().expect("credentials");
        assert_eq!(credentials.access_key(), "AKIAENVELOPE");
        assert_eq!(credentials.secret_key(), None);
        assert!(credentials.require_secret_key().is_err());
    }
}
