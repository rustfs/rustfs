// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Swift HTTP handler
//!
//! This module provides the HTTP request handler that routes Swift API
//! requests and delegates to appropriate Swift handlers or falls through
//! to S3 service for non-Swift requests.

use super::container;
use super::dlo;
use super::metadata_update::MetadataUpdate;
use super::object;
use super::slo;
use super::tempurl;
use super::{SwiftError, SwiftRoute, SwiftRouter};
use axum::http::{Method, Request, Response, StatusCode};
use futures::Future;
use http_body_util::combinators::UnsyncBoxBody;
use rustfs_credentials::Credentials;
use rustfs_keystone::KEYSTONE_CREDENTIALS;
use rustfs_s3_types::{Body, StdError};
use rustfs_trusted_proxies::ClientInfo;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio_util::io::StreamReader;
use tower::Service;
use tracing::{debug, instrument};

const LOG_COMPONENT_PROTOCOLS: &str = "protocols";
const LOG_SUBSYSTEM_SWIFT_HANDLER: &str = "swift_handler";
const EVENT_SWIFT_ROUTE_STATE: &str = "swift_route_state";
const EVENT_SWIFT_TEMPURL_STATE: &str = "swift_tempurl_state";

fn trusted_client_ip<B>(req: &Request<B>) -> Option<IpAddr> {
    req.extensions()
        .get::<ClientInfo>()
        .map(|info| info.real_ip)
        .or_else(|| req.extensions().get::<SocketAddr>().map(SocketAddr::ip))
        .filter(|ip| !ip.is_unspecified())
}

fn has_query_param(query: Option<&str>, name: &str) -> bool {
    let Some(query) = query else {
        return false;
    };
    query.split('&').any(|segment| {
        let key = segment.split_once('=').map_or(segment, |(k, _)| k);
        key == name
    })
}

fn query_param_value<'a>(query: Option<&'a str>, name: &str) -> Option<&'a str> {
    query?.split('&').find_map(|segment| {
        let (key, value) = segment.split_once('=')?;
        (key == name).then_some(value)
    })
}

/// Parsed query parameters for a Swift container object listing.
#[derive(Debug, Default, PartialEq, Eq)]
struct ContainerListParams {
    limit: Option<i32>,
    marker: Option<String>,
    end_marker: Option<String>,
    prefix: Option<String>,
    delimiter: Option<String>,
}

fn decode_query_value(value: &str) -> String {
    urlencoding::decode(value)
        .map(|decoded| decoded.into_owned())
        .unwrap_or_else(|_| value.to_string())
}

fn parse_container_list_params(query: Option<&str>) -> ContainerListParams {
    let mut params = ContainerListParams::default();
    let Some(query) = query else {
        return params;
    };

    for param in query.split('&') {
        let Some((name, value)) = param.split_once('=') else {
            continue;
        };
        match name {
            "limit" => params.limit = decode_query_value(value).parse().ok(),
            "marker" => params.marker = Some(decode_query_value(value)),
            "end_marker" => params.end_marker = Some(decode_query_value(value)),
            "prefix" => params.prefix = Some(decode_query_value(value)),
            "delimiter" => params.delimiter = Some(decode_query_value(value)),
            _ => {}
        }
    }

    params
}

/// The request body as the Swift handlers read it: the body the server hands
/// over, boxed without a `Sync` bound because the handlers only consume it and
/// never pass it on.
pub type SwiftRequestBody = UnsyncBoxBody<bytes::Bytes, StdError>;

/// Fast-fail when a declared `Content-Length` header already exceeds `max_bytes`.
///
/// This is an optimization only; [`collect_limited_body`] enforces the actual
/// byte ceiling frame-by-frame so chunked or absent-length requests cannot bypass it.
pub(super) fn check_declared_body_limit(headers: &http::HeaderMap, max_bytes: usize, label: &str) -> Result<(), SwiftError> {
    if let Some(len) = object::parse_content_length(headers)?
        && len > max_bytes as u64
    {
        return Err(SwiftError::RequestEntityTooLarge(format!(
            "{label} exceeds maximum size of {max_bytes} bytes"
        )));
    }
    Ok(())
}

/// Collect an HTTP request body while enforcing a hard streaming byte cap.
///
/// Fails closed with `413 Payload Too Large` as soon as incoming frames exceed
/// `max_bytes`, covering chunked and unknown-length transfer encodings.
pub(super) async fn collect_limited_body(
    mut body: SwiftRequestBody,
    max_bytes: usize,
    label: &str,
) -> Result<bytes::Bytes, SwiftError> {
    use http_body_util::BodyExt;

    let mut out = bytes::BytesMut::new();
    while let Some(frame_result) = body.frame().await {
        let frame = frame_result.map_err(|err| SwiftError::BadRequest(format!("Failed to read {label}: {err}")))?;
        if let Ok(data) = frame.into_data() {
            let new_len = out.len().saturating_add(data.len());
            if new_len > max_bytes {
                return Err(SwiftError::RequestEntityTooLarge(format!(
                    "{label} exceeds maximum size of {max_bytes} bytes"
                )));
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(out.freeze())
}

/// Swift-aware service that routes to Swift handlers or S3 service.
///
/// Swift responses are built as [`Body`] and converted into the wrapped S3
/// service's response body type, so the two kinds of response leave this
/// service as one type.
#[derive(Clone)]
pub struct SwiftService<S> {
    /// Swift router for URL parsing
    router: SwiftRouter,
    /// Underlying S3 service for fallback
    s3_service: S,
}

impl<S> SwiftService<S> {
    /// Create a new Swift service wrapping an S3 service
    pub fn new(enabled: bool, url_prefix: Option<String>, s3_service: S) -> Self {
        let router = SwiftRouter::new(enabled, url_prefix);
        Self { router, s3_service }
    }
}

impl<S, B, ResBody> Service<Request<B>> for SwiftService<S>
where
    S: Service<Request<B>, Response = Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    B: axum::body::HttpBody<Data = bytes::Bytes> + Send + 'static,
    B::Error: std::error::Error + Send + Sync + 'static,
    ResBody: From<Body> + Send + 'static,
{
    type Response = Response<ResBody>;
    type Error = Box<dyn std::error::Error + Send + Sync>;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.s3_service.poll_ready(cx).map_err(Into::into)
    }

    #[instrument(level = "trace", skip(self, req), fields(method = %req.method(), uri = %req.uri()))]
    fn call(&mut self, req: Request<B>) -> Self::Future {
        // Try to parse as Swift request - only clone method if needed
        let method = req.method();
        let uri = req.uri();

        if let Some(route) = self.router.route(uri, method.clone()) {
            debug!(
                event = EVENT_SWIFT_ROUTE_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_HANDLER,
                state = "matched",
                route = ?route,
                "swift route state changed"
            );

            // Extract credentials from Keystone task-local storage (if available)
            // This is consistent with how S3 auth handler retrieves Keystone credentials
            let credentials = KEYSTONE_CREDENTIALS.try_with(|creds| creds.clone()).ok().flatten();

            // Convert Request<B> to Request<SwiftRequestBody> for Swift handler
            let req_body = req.map(|b| UnsyncBoxBody::new(http_body_util::BodyExt::map_err(b, StdError::from)));

            // Handle Swift operations with full request
            let response_future = handle_swift_request(req_body, route, credentials);
            return Box::pin(async move {
                let response = match response_future.await {
                    Ok(response) => response,
                    // Convert SwiftError to Response
                    Err(swift_error) => swift_error_to_response(swift_error),
                };
                Ok(response.map(ResBody::from))
            });
        }

        // Not a Swift request, delegate to S3 service
        debug!(
            event = EVENT_SWIFT_ROUTE_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_HANDLER,
            state = "delegated_to_s3",
            "swift route state changed"
        );
        let mut s3_service = self.s3_service.clone();
        Box::pin(async move { s3_service.call(req).await.map_err(Into::into) })
    }
}

/// Handle Swift API requests with full access to request data
async fn handle_swift_request(
    req: Request<SwiftRequestBody>,
    route: SwiftRoute,
    credentials: Option<Credentials>,
) -> Result<Response<Body>, SwiftError> {
    let client_ip = trusted_client_ip(&req);
    // Extract parts
    let (parts, body) = req.into_parts();
    let method = parts.method.clone();
    let uri = parts.uri.clone();

    // Check for TempURL before requiring authentication
    // TempURL only applies to Object operations (GET, HEAD, PUT)
    if let SwiftRoute::Object {
        ref account,
        ref container,
        ref object,
        ..
    } = route
        && let Some(query) = uri.query()
        && let Some(tempurl_params) = tempurl::TempURLParams::from_query(query)
    {
        // TempURL detected - validate it
        debug!(
            event = EVENT_SWIFT_TEMPURL_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_HANDLER,
            state = "detected",
            account = %account,
            container = %container,
            object = %object,
            "swift tempurl state changed"
        );

        // Get account TempURL key
        let tempurl_key = super::account::get_tempurl_key(account, &credentials).await?;

        return if let Some(key) = tempurl_key {
            // Validate TempURL signature
            let tempurl = tempurl::TempURL::new(key);
            let path = uri.path();

            tempurl.validate_request(method.as_str(), path, &tempurl_params, client_ip)?;

            // TempURL is valid - proceed with request (no credentials needed)
            debug!(
                event = EVENT_SWIFT_TEMPURL_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_HANDLER,
                result = "validated",
                account = %account,
                container = %container,
                object = %object,
                "swift tempurl state changed"
            );

            // Reconstruct request for object operation
            let req = Request::from_parts(parts, body);
            handle_tempurl_object_request(req, route).await
        } else {
            // No TempURL key configured for this account
            Err(SwiftError::Unauthorized("TempURL key not configured for this account".to_string()))
        };
    }

    // No TempURL or TempURL validation failed - require normal authentication
    let credentials = credentials.ok_or_else(|| SwiftError::Unauthorized("Authentication required".to_string()))?;

    // Extract container and account names for CORS handling (before moving route)
    let container_for_cors = match &route {
        SwiftRoute::Container { container, .. } => Some(container.clone()),
        SwiftRoute::Object { container, .. } => Some(container.clone()),
        _ => None,
    };

    let account_for_cors = match &route {
        SwiftRoute::Account { account, .. } => account.clone(),
        SwiftRoute::Container { account, .. } => account.clone(),
        SwiftRoute::Object { account, .. } => account.clone(),
    };

    // Store headers for CORS processing
    let request_headers = parts.headers.clone();

    // Reconstruct request
    let req = Request::from_parts(parts, body);
    let result = handle_authenticated_request(req, route, credentials.clone()).await;

    // Inject CORS headers into successful responses
    match result {
        Ok(response) => {
            if let Some(container) = container_for_cors {
                Ok(inject_cors_headers(response, Some(&container), &account_for_cors, &credentials, &request_headers).await)
            } else {
                Ok(response)
            }
        }
        Err(e) => Err(e),
    }
}

/// Handle TempURL-authenticated object requests
async fn handle_tempurl_object_request(req: Request<SwiftRequestBody>, route: SwiftRoute) -> Result<Response<Body>, SwiftError> {
    let SwiftRoute::Object {
        account,
        container,
        object,
        method,
    } = route
    else {
        return Err(SwiftError::InternalServerError("Invalid route for TempURL".to_string()));
    };

    let (parts, body) = req.into_parts();
    let headers = parts.headers;

    match method {
        Method::GET => {
            // TempURL GET request
            handle_object_get(&account, &container, &object, &headers, &None).await
        }
        Method::HEAD => {
            // TempURL HEAD request
            handle_object_head(&account, &container, &object, &None).await
        }
        Method::PUT => {
            // TempURL PUT request (upload via TempURL)
            handle_object_put(&account, &container, &object, body, &headers, &None).await
        }
        _ => Err(SwiftError::BadRequest(format!("Method {} not allowed via TempURL", method))),
    }
}

/// Handle authenticated Swift API requests
async fn handle_authenticated_request(
    req: Request<SwiftRequestBody>,
    route: SwiftRoute,
    credentials: Credentials,
) -> Result<Response<Body>, SwiftError> {
    let (parts, body) = req.into_parts();
    let headers = parts.headers;
    let credentials_opt = Some(credentials.clone());
    let uri_query = parts.uri.query();

    match route {
        SwiftRoute::Account { account, method } => {
            // Check for bulk-delete query parameter (Swift accepts both DELETE and POST)
            if (method == Method::DELETE || method == Method::POST) && has_query_param(uri_query, "bulk-delete") {
                // Bulk delete operation — bound request body at the streaming boundary
                check_declared_body_limit(&headers, super::bulk::MAX_BULK_DELETE_BODY_SIZE, "Bulk delete request body")?;
                let body_bytes =
                    collect_limited_body(body, super::bulk::MAX_BULK_DELETE_BODY_SIZE, "Bulk delete request body").await?;

                let body_str = String::from_utf8(Vec::from(body_bytes))
                    .map_err(|e| SwiftError::BadRequest(format!("Invalid UTF-8 in body: {}", e)))?;

                return super::bulk::handle_bulk_delete_with_headers(&account, body_str, &credentials, &headers).await;
            }

            match method {
                Method::GET => {
                    // List containers
                    let containers = container::list_containers(&account, &credentials).await?;

                    // Generate JSON response
                    let json = serde_json::to_string(&containers)
                        .map_err(|e| SwiftError::InternalServerError(format!("JSON serialization failed: {}", e)))?;

                    let trans_id = generate_trans_id();
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json; charset=utf-8")
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id)
                        .body(Body::from(json))
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
                }
                Method::HEAD => {
                    // Account metadata operations not yet implemented
                    Err(SwiftError::NotImplemented("Swift Account HEAD operation not yet implemented".to_string()))
                }
                Method::POST => {
                    // Account metadata update. Additive, per Swift: the request
                    // names the items to set (X-Account-Meta-*) and the items to
                    // drop (X-Remove-Account-Meta-*, or an empty value), and
                    // everything it does not name keeps its stored value. The
                    // TempURL signing key lives here, so a replacing POST would
                    // invalidate every outstanding signature for the account.
                    let update = MetadataUpdate::from_account_headers(&headers);

                    super::account::update_account_metadata(&account, &update, &credentials_opt).await?;

                    let trans_id = generate_trans_id();
                    Response::builder()
                        .status(StatusCode::NO_CONTENT) // 204 - Success
                        .header("content-type", "text/html; charset=utf-8")
                        .header("content-length", "0")
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id)
                        .body(Body::empty())
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
                }
                _ => Err(SwiftError::BadRequest(format!("Unsupported method for account: {}", method))),
            }
        }
        SwiftRoute::Container {
            account,
            container,
            method,
        } => {
            match method {
                Method::PUT => {
                    // Check for bulk extract query parameter
                    if let Some(format_str) = query_param_value(uri_query, "extract-archive") {
                        // Bulk extract operation — validate format, declared body bound, and
                        // container write ACL before buffering the compressed archive body.
                        let format = super::bulk::ArchiveFormat::from_query(format_str)?;
                        check_declared_body_limit(&headers, super::bulk::MAX_BULK_EXTRACT_ARCHIVE_BYTES, "Bulk extract archive")?;
                        check_container_acl(&account, &container, &credentials, true, &headers).await?;
                        let body_bytes =
                            collect_limited_body(body, super::bulk::MAX_BULK_EXTRACT_ARCHIVE_BYTES, "Bulk extract archive")
                                .await?;

                        return super::bulk::handle_bulk_extract_with_headers(
                            &account,
                            &container,
                            format,
                            Vec::from(body_bytes),
                            &credentials,
                            &headers,
                        )
                        .await;
                    }

                    // Check for versioning header
                    if let Some(versions_location) = headers.get("x-versions-location")
                        && let Ok(archive_container) = versions_location.to_str()
                    {
                        // Enable versioning on this container
                        container::enable_versioning(&account, &container, archive_container, &credentials).await?;
                    }

                    // Create container
                    let is_new = container::create_container(&account, &container, &credentials).await?;

                    let trans_id = generate_trans_id();
                    let status = if is_new {
                        StatusCode::CREATED // 201 - Container created
                    } else {
                        StatusCode::ACCEPTED // 202 - Container already exists
                    };

                    Response::builder()
                        .status(status)
                        .header("content-type", "text/html; charset=utf-8")
                        .header("content-length", "0")
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id)
                        .body(Body::empty())
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
                }
                Method::GET => {
                    // Check read ACL
                    check_container_acl(&account, &container, &credentials, false, &headers).await?;

                    // Parse query parameters for listing. Use split_once so
                    // values may contain '=' (e.g. prefix=a=b or delimiter==).
                    let params = parse_container_list_params(uri_query);

                    // List objects in container
                    let mut objects = container::list_objects(
                        &account,
                        &container,
                        &credentials,
                        params.limit,
                        params.marker,
                        params.prefix,
                        params.delimiter,
                    )
                    .await?;

                    // Apply end_marker filtering if provided
                    if let Some(end) = params.end_marker {
                        objects.retain(|obj| obj.name < end);
                    }

                    // Generate JSON response
                    let json = serde_json::to_string(&objects)
                        .map_err(|e| SwiftError::InternalServerError(format!("JSON serialization failed: {}", e)))?;

                    let trans_id = generate_trans_id();
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json; charset=utf-8")
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id)
                        .body(Body::from(json))
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
                }
                Method::HEAD => {
                    // Container metadata
                    let metadata = container::get_container_metadata(&account, &container, &credentials).await?;

                    let trans_id = generate_trans_id();
                    let mut response = Response::builder()
                        .status(StatusCode::NO_CONTENT)
                        .header("content-type", "text/html; charset=utf-8")
                        .header("content-length", "0")
                        .header("x-container-object-count", metadata.object_count.to_string())
                        .header("x-container-bytes-used", metadata.bytes_used.to_string())
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id.clone());

                    // Add creation timestamp if available
                    if let Some(created) = metadata.created
                        && let Ok(timestamp_str) = created.format(&time::format_description::well_known::Rfc3339)
                    {
                        response = response.header("x-timestamp", timestamp_str);
                    }

                    // Add versioning location header if versioning is enabled
                    if let Ok(Some(archive_container)) =
                        container::get_versions_location(&account, &container, &credentials).await
                    {
                        response = response.header("x-versions-location", archive_container);
                    }

                    // Add ACL headers if ACLs are set
                    if let Ok(acl) = container::get_container_acl(&account, &container, &credentials).await {
                        if let Some(read_header) = acl.read_to_header() {
                            response = response.header("x-container-read", read_header);
                        }
                        if let Some(write_header) = acl.write_to_header() {
                            response = response.header("x-container-write", write_header);
                        }
                    }

                    // Add custom metadata headers (X-Container-Meta-*)
                    for (key, value) in metadata.custom_metadata {
                        let header_name = format!("x-container-meta-{}", key.to_lowercase());
                        response = response.header(header_name, value);
                    }

                    Ok(response
                        .body(Body::empty())
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))?)
                }
                Method::POST => {
                    // Check for FormPost (multipart/form-data upload)
                    if let Some(content_type) = headers.get("content-type")
                        && let Ok(ct_str) = content_type.to_str()
                        && ct_str.starts_with("multipart/form-data")
                    {
                        // FormPost upload - get TempURL key for signature validation
                        let tempurl_key = super::account::get_tempurl_key(&account, &Some(credentials.clone())).await?;

                        return if let Some(key) = tempurl_key {
                            // Collect body for multipart parsing under a hard streaming cap
                            check_declared_body_limit(
                                &headers,
                                super::formpost::MAX_FORMPOST_BODY_SIZE,
                                "FormPost request body",
                            )?;
                            let body_bytes =
                                collect_limited_body(body, super::formpost::MAX_FORMPOST_BODY_SIZE, "FormPost request body")
                                    .await?;

                            // Build path for signature validation
                            let path = format!("/v1/{}/{}", account, container);

                            super::formpost::handle_formpost(
                                &account,
                                &container,
                                &path,
                                ct_str,
                                Vec::from(body_bytes),
                                &key,
                                &credentials,
                            )
                            .await
                        } else {
                            Err(SwiftError::Unauthorized("TempURL key not configured for FormPost".to_string()))
                        };
                    }

                    // Check for versioning headers first
                    if let Some(versions_location) = headers.get("x-versions-location") {
                        if let Ok(archive_container) = versions_location.to_str() {
                            // Enable versioning
                            container::enable_versioning(&account, &container, archive_container, &credentials).await?;
                        }
                    } else if headers.contains_key("x-remove-versions-location") {
                        // Disable versioning
                        container::disable_versioning(&account, &container, &credentials).await?;
                    }

                    // Check for ACL headers
                    let read_acl = headers.get("x-container-read").and_then(|h| h.to_str().ok());
                    let write_acl = headers.get("x-container-write").and_then(|h| h.to_str().ok());

                    if read_acl.is_some() || write_acl.is_some() {
                        // Set or update ACLs
                        container::set_container_acl(&account, &container, read_acl, write_acl, &credentials).await?;
                    } else if headers.contains_key("x-remove-container-read") || headers.contains_key("x-remove-container-write")
                    {
                        // Remove ACLs
                        let remove_read = headers.contains_key("x-remove-container-read");
                        let remove_write = headers.contains_key("x-remove-container-write");

                        // Get current ACLs
                        let current_acl = container::get_container_acl(&account, &container, &credentials).await.ok();

                        // Extract header values with proper lifetimes
                        let read_header_value = current_acl.as_ref().and_then(|acl| acl.read_to_header());
                        let write_header_value = current_acl.as_ref().and_then(|acl| acl.write_to_header());

                        let new_read = if remove_read { None } else { read_header_value.as_deref() };

                        let new_write = if remove_write { None } else { write_header_value.as_deref() };

                        container::set_container_acl(&account, &container, new_read, new_write, &credentials).await?;
                    }

                    // Update container metadata. Additive, per Swift: items the
                    // request does not name keep their stored value, and removal
                    // is explicit (X-Remove-Container-Meta-*, or an empty value).
                    // Still called when the request named no item — an ACL-only
                    // or versioning-only POST — because this is what reports 404
                    // for a container that does not exist.
                    let update = MetadataUpdate::from_container_headers(&headers);

                    container::update_container_metadata(&account, &container, &credentials, update).await?;

                    let trans_id = generate_trans_id();
                    Response::builder()
                        .status(StatusCode::NO_CONTENT)
                        .header("content-type", "text/html; charset=utf-8")
                        .header("content-length", "0")
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id)
                        .body(Body::empty())
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
                }
                Method::DELETE => {
                    // Delete container
                    container::delete_container(&account, &container, &credentials).await?;

                    let trans_id = generate_trans_id();
                    Response::builder()
                        .status(StatusCode::NO_CONTENT)
                        .header("content-type", "text/html; charset=utf-8")
                        .header("content-length", "0")
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id)
                        .body(Body::empty())
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
                }
                Method::OPTIONS => {
                    // CORS preflight request
                    super::cors::handle_preflight(&account, &container, &credentials, &headers).await
                }
                _ => Err(SwiftError::BadRequest(format!("Unsupported method for container: {}", method))),
            }
        }
        SwiftRoute::Object {
            account,
            container,
            object,
            method,
        } => {
            match method {
                Method::PUT => {
                    // Check write ACL
                    check_container_acl(&account, &container, &credentials, true, &headers).await?;

                    // Check for SLO manifest creation
                    if let Some(query) = parts.uri.query()
                        && query.contains("multipart-manifest=put")
                    {
                        // SLO manifest creation
                        return slo::handle_slo_put(&account, &container, &object, body, &headers, &Some(credentials.clone()))
                            .await;
                    }

                    // Check for DLO registration via X-Object-Manifest header
                    if let Some(manifest_value) = headers.get("x-object-manifest")
                        && let Ok(manifest_str) = manifest_value.to_str()
                    {
                        return dlo::handle_dlo_register(&account, &container, &object, manifest_str, &Some(credentials.clone()))
                            .await;
                    }

                    let object_size = object::parse_content_length(&headers)?;
                    let quota_guard =
                        super::quota::reserve_upload_quota(&account, &container, object_size, 1, &credentials).await?;

                    // Check if versioning is enabled for this container
                    if let Some(archive_container) = container::get_versions_location(&account, &container, &credentials).await? {
                        // Check if object already exists (need to archive it)
                        if object::head_object(&account, &container, &object, &credentials).await.is_ok() {
                            // Archive current version before overwriting
                            super::versioning::archive_current_version(
                                &account,
                                &container,
                                &object,
                                &archive_container,
                                &credentials,
                            )
                            .await?;
                        }
                    }

                    // Regular object upload - stream directly without buffering entire body in memory
                    // Convert HTTP body to AsyncRead stream using StreamReader
                    use futures::StreamExt;
                    use http_body_util::BodyExt;

                    // Convert body into data stream with proper error mapping
                    let stream = body
                        .into_data_stream()
                        .map(|result| result.map_err(|e| std::io::Error::other(e.to_string())));

                    // Create streaming reader from the body stream; the storage
                    // writer needs a Sync reader and the request body is only Send
                    let reader = StreamReader::new(sync_wrapper::SyncStream::new(stream));

                    // Add buffering for optimal streaming performance (64KB buffer)
                    // This provides backpressure handling and reduces syscall overhead
                    let buffered_reader = tokio::io::BufReader::with_capacity(65536, reader);

                    let etag = object::put_object_with_reservation(
                        &account,
                        &container,
                        &object,
                        &credentials,
                        buffered_reader,
                        &headers,
                        quota_guard,
                    )
                    .await?;

                    let trans_id = generate_trans_id();
                    Response::builder()
                        .status(StatusCode::CREATED)
                        .header("content-type", "text/html; charset=utf-8")
                        .header("content-length", "0")
                        .header("etag", etag)
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id)
                        .body(Body::empty())
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
                }
                Method::GET => {
                    // Check read ACL
                    check_container_acl(&account, &container, &credentials, false, &headers).await?;

                    let creds_opt = Some(credentials.clone());

                    // Check for static website hosting
                    if super::staticweb::is_enabled(&account, &container, &credentials).await? {
                        return super::staticweb::handle_static_web_get(&account, &container, &object, &credentials).await;
                    }

                    // Check for SLO manifest retrieval
                    if let Some(query) = parts.uri.query()
                        && query.contains("multipart-manifest=get")
                    {
                        return slo::handle_slo_get_manifest(&account, &container, &object, &creds_opt).await;
                    }

                    // Check if object is SLO (via metadata)
                    if slo::is_slo_object(&account, &container, &object, &creds_opt).await? {
                        return slo::handle_slo_get(&account, &container, &object, &headers, &creds_opt).await;
                    }

                    // Check if object is DLO (via x-object-manifest metadata)
                    if let Some(manifest_value) = dlo::is_dlo_object(&account, &container, &object, &creds_opt).await? {
                        return dlo::handle_dlo_get(&account, &container, &object, &headers, &creds_opt, manifest_value).await;
                    }

                    // Regular object download - parse Range header if present
                    let range_header = headers.get("range").and_then(|v| v.to_str().ok());

                    // Get object metadata first (needed for Range validation)
                    // TODO(optimization): GetObjectReader contains object_info, but we need
                    // metadata BEFORE calling get_object to validate Range headers and return
                    // 416 errors without opening the object stream. Options:
                    // 1. Modify get_object API to return (GetObjectReader, ObjectInfo)
                    // 2. Add a .metadata() method to GetObjectReader
                    // 3. Accept this extra HEAD call as the cost of proper Range validation
                    // Currently using option 3 for correctness over performance.
                    let info = object::head_object(&account, &container, &object, &credentials).await?;
                    let object_size = info.get_actual_size().unwrap_or(info.size);

                    // Parse and validate Range header, returning 416 for invalid ranges
                    let parsed_range = if let Some(rh) = range_header {
                        match object::parse_range_header(rh) {
                            Ok(r) => Some(r),
                            Err(_) => {
                                // Invalid range - return 416 Range Not Satisfiable
                                let trans_id = generate_trans_id();
                                let mut response = Response::builder()
                                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                                    .header("content-type", info.content_type.as_deref().unwrap_or("application/octet-stream"))
                                    .header("content-length", "0")
                                    .header("x-trans-id", trans_id.clone())
                                    .header("x-openstack-request-id", trans_id)
                                    .header("accept-ranges", "bytes")
                                    .header("content-range", format!("bytes */{}", object_size));

                                if let Some(etag) = info.etag {
                                    response = response.header("etag", etag);
                                }

                                for (key, value) in info.user_defined.iter() {
                                    if key != "content-type"
                                        && let Some(key) = object::swift_response_user_metadata_key(key)
                                    {
                                        response = response.header(format!("x-object-meta-{key}"), value.as_str());
                                    }
                                }

                                return response
                                    .body(Body::empty())
                                    .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)));
                            }
                        }
                    } else {
                        None
                    };

                    // Determine status code based on range presence
                    let status = if parsed_range.is_some() {
                        StatusCode::PARTIAL_CONTENT
                    } else {
                        StatusCode::OK
                    };

                    let reader = object::get_object(&account, &container, &object, &credentials, parsed_range).await?;

                    let trans_id = generate_trans_id();

                    let mut response = Response::builder()
                        .status(status)
                        .header("content-type", info.content_type.as_deref().unwrap_or("application/octet-stream"))
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id);

                    // Set Content-Length and range-specific headers
                    if status == StatusCode::PARTIAL_CONTENT {
                        // For partial content, we need to calculate the actual byte range
                        // and set proper Content-Range and Content-Length headers
                        response = response.header("accept-ranges", "bytes");
                        if let Some(rh) = range_header {
                            // Parse Range header and calculate actual byte range
                            if let Some((start, end)) = parse_range_header(rh, u64::try_from(object_size).unwrap_or(0)) {
                                let length = end - start + 1;
                                response = response
                                    .header("content-range", format!("bytes {}-{}/{}", start, end, object_size))
                                    .header("content-length", length.to_string());
                            } else {
                                // Invalid range - return full object with 200 OK
                                response = response
                                    .status(StatusCode::OK)
                                    .header("content-length", object_size.to_string());
                            }
                        } else {
                            // No valid range - should not happen since we set is_range_request
                            // But be defensive
                            response = response.header("content-length", object_size.to_string());
                        }
                    } else {
                        // For full responses, set full length and advertise range support
                        response = response
                            .header("accept-ranges", "bytes")
                            .header("content-length", object_size.to_string());
                    }

                    // Add ETag if available
                    if let Some(etag) = info.etag {
                        response = response.header("etag", etag);
                    }

                    // Add custom metadata headers (X-Object-Meta-*)
                    for (key, value) in info.user_defined.iter() {
                        if key != "content-type"
                            && let Some(key) = object::swift_response_user_metadata_key(key)
                        {
                            response = response.header(format!("x-object-meta-{key}"), value.as_str());
                        }
                    }

                    // Stream the GetObjectReader through a ReaderStream
                    let body = Body::from_stream(tokio_util::io::ReaderStream::new(reader.stream));

                    response
                        .body(body)
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
                }
                Method::HEAD => {
                    // Check read ACL
                    check_container_acl(&account, &container, &credentials, false, &headers).await?;

                    // Get object metadata
                    let info = object::head_object(&account, &container, &object, &credentials).await?;
                    let object_size = info.get_actual_size().unwrap_or(info.size);

                    let trans_id = generate_trans_id();
                    let mut response = Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", info.content_type.as_deref().unwrap_or("application/octet-stream"))
                        .header("content-length", object_size.to_string())
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id);

                    // Add ETag if available
                    if let Some(etag) = info.etag {
                        response = response.header("etag", etag);
                    }

                    // Add custom metadata headers (X-Object-Meta-*)
                    for (key, value) in info.user_defined.iter() {
                        if key != "content-type"
                            && let Some(key) = object::swift_response_user_metadata_key(key)
                        {
                            response = response.header(format!("x-object-meta-{key}"), value.as_str());
                        }
                    }

                    response
                        .body(Body::empty())
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
                }
                Method::POST => {
                    // Check write ACL
                    check_container_acl(&account, &container, &credentials, true, &headers).await?;

                    // Update object metadata - pass headers directly since the function expects HeaderMap
                    object::update_object_metadata(&account, &container, &object, &credentials, &headers).await?;

                    let trans_id = generate_trans_id();
                    Response::builder()
                        .status(StatusCode::NO_CONTENT)
                        .header("content-type", "text/html; charset=utf-8")
                        .header("content-length", "0")
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id)
                        .body(Body::empty())
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
                }
                Method::DELETE => {
                    // Check write ACL
                    check_container_acl(&account, &container, &credentials, true, &headers).await?;

                    let creds_opt = Some(credentials.clone());

                    // Check for SLO delete with segments
                    if let Some(query) = parts.uri.query()
                        && query.contains("multipart-manifest=delete")
                    {
                        return slo::handle_slo_delete(&account, &container, &object, &creds_opt).await;
                    }

                    // Check if versioning is enabled
                    if let Some(archive_container) = container::get_versions_location(&account, &container, &credentials).await? {
                        // Versioning enabled - follow Swift versioning DELETE flow:
                        // 1. Archive current version (if it exists)
                        // 2. Restore previous version from archive
                        // 3. If no previous version exists, delete the object

                        // Step 1: Archive current version before doing anything else
                        // This preserves the current object in version history
                        let object_exists = object::head_object(&account, &container, &object, &credentials).await.is_ok();

                        if object_exists {
                            // Archive current version to preserve it
                            super::versioning::archive_current_version(
                                &account,
                                &container,
                                &object,
                                &archive_container,
                                &credentials,
                            )
                            .await?;
                        }

                        // Step 2: Try to restore previous version from archive
                        let restored = super::versioning::restore_previous_version(
                            &account,
                            &container,
                            &object,
                            &archive_container,
                            &credentials,
                        )
                        .await
                        .unwrap_or_else(|e| {
                            // Log restore error but don't fail the DELETE
                            tracing::warn!(
                                event = EVENT_SWIFT_TEMPURL_STATE,
                                component = LOG_COMPONENT_PROTOCOLS,
                                subsystem = LOG_SUBSYSTEM_SWIFT_HANDLER,
                                result = "restore_after_delete_failed",
                                error = %e,
                                "swift tempurl state changed"
                            );
                            false
                        });

                        // Step 3: If no version was restored, delete the object
                        // (This handles the case where object exists but has no archived versions)
                        if !restored && object_exists {
                            object::delete_object(&account, &container, &object, &credentials).await?;
                        }
                    } else {
                        // No versioning - regular delete
                        object::delete_object(&account, &container, &object, &credentials).await?;
                    }

                    let trans_id = generate_trans_id();
                    Response::builder()
                        .status(StatusCode::NO_CONTENT)
                        .header("content-type", "text/html; charset=utf-8")
                        .header("content-length", "0")
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id)
                        .body(Body::empty())
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
                }
                // COPY method for server-side copy
                m if m.as_str() == "COPY" => {
                    // Check read ACL on source container
                    check_container_acl(&account, &container, &credentials, false, &headers).await?;

                    // Server-side object copy - now we have access to request headers
                    let destination = headers
                        .get("destination")
                        .and_then(|v| v.to_str().ok())
                        .ok_or_else(|| SwiftError::BadRequest("Destination header required for COPY".to_string()))?;

                    // Parse destination: /{container}/{object}
                    // Object can have multiple path segments (e.g., /container/path/to/file.txt)
                    let destination_parts: Vec<&str> = destination.trim_start_matches('/').splitn(2, '/').collect();
                    if destination_parts.len() != 2 {
                        return Err(SwiftError::BadRequest("Destination must be /{container}/{object}".to_string()));
                    }

                    // Percent-decode and validate destination components
                    use percent_encoding::percent_decode_str;
                    let dest_container = percent_decode_str(destination_parts[0])
                        .decode_utf8()
                        .map_err(|_| SwiftError::BadRequest("Invalid UTF-8 in destination container".to_string()))?;
                    let dest_object_raw = percent_decode_str(destination_parts[1])
                        .decode_utf8()
                        .map_err(|_| SwiftError::BadRequest("Invalid UTF-8 in destination object".to_string()))?;

                    // Validate path segments to prevent path traversal
                    // Check each segment (split by '/') - none should be ".."
                    for segment in dest_object_raw.split('/') {
                        if segment == ".." {
                            return Err(SwiftError::BadRequest("Path traversal not allowed in destination".to_string()));
                        }
                    }

                    let dest_container = dest_container.as_ref();
                    let dest_object = dest_object_raw.as_ref();

                    // Validate container and object names
                    if dest_container.is_empty() || dest_container.len() > 256 {
                        return Err(SwiftError::BadRequest("Invalid destination container name".to_string()));
                    }
                    if dest_object.is_empty() || dest_object.len() > 1024 {
                        return Err(SwiftError::BadRequest("Invalid destination object name".to_string()));
                    }

                    // Check write ACL on destination container
                    check_container_acl(&account, dest_container, &credentials, true, &headers).await?;

                    object::copy_object(
                        &account,
                        &container,
                        &object,
                        &account,
                        dest_container,
                        dest_object,
                        &credentials,
                        &headers,
                    )
                    .await?;

                    let trans_id = generate_trans_id();
                    Response::builder()
                        .status(StatusCode::CREATED)
                        .header("content-type", "text/html; charset=utf-8")
                        .header("content-length", "0")
                        .header("x-trans-id", trans_id.clone())
                        .header("x-openstack-request-id", trans_id)
                        .body(Body::empty())
                        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
                }
                Method::OPTIONS => {
                    // CORS preflight request
                    super::cors::handle_preflight(&account, &container, &credentials, &headers).await
                }
                _ => Err(SwiftError::BadRequest(format!("Unsupported method for object: {}", method))),
            }
        }
    }
}

// Type alias for complex symlink resolution future
type SymlinkResolutionFuture<'a> =
    Pin<Box<dyn std::future::Future<Output = Result<(String, String, String, Option<String>), SwiftError>> + Send + 'a>>;

/// Resolve symlink chain recursively with circular reference detection
///
/// Returns (final_account, final_container, final_object, symlink_target_header)
/// where symlink_target_header is Some(target) if the original object was a symlink
fn resolve_symlink_chain<'a>(
    account: &'a str,
    container: &'a str,
    object: &'a str,
    credentials: &'a Option<Credentials>,
    depth: u8,
    visited: std::collections::HashSet<crate::swift::symlink::SymlinkPath>,
) -> SymlinkResolutionFuture<'a> {
    Box::pin(async move {
        use super::symlink;

        // Validate both depth and circular references
        symlink::validate_symlink_access(&visited, depth, account, container, object)?;

        // Add current path to visited set
        let mut new_visited = visited;
        new_visited.insert(symlink::SymlinkPath::new(account, container, object));

        // Get object metadata
        let info = if let Some(creds) = credentials {
            object::head_object(account, container, object, creds).await?
        } else {
            // TempURL without credentials - return as-is
            return Ok((account.to_string(), container.to_string(), object.to_string(), None));
        };

        // Check if this object is a symlink
        if let Some(target) = symlink::get_symlink_target(&info.user_defined)? {
            let target_container = target.resolve_container(container);
            let target_object = target.object.clone();

            // Store the original target for the response header
            let target_header = target.to_header_value(container);

            // Recursively resolve the target (it might also be a symlink)
            let (final_account, final_container, final_object, _) =
                resolve_symlink_chain(account, target_container, &target_object, credentials, depth + 1, new_visited).await?;

            // Return the final target, but keep the first-level symlink target for the header
            Ok((final_account, final_container, final_object, Some(target_header)))
        } else {
            // Not a symlink, return as-is
            Ok((account.to_string(), container.to_string(), object.to_string(), None))
        }
    })
}

/// Helper function to start symlink resolution with an empty visited set
fn resolve_symlink_chain_wrapper<'a>(
    account: &'a str,
    container: &'a str,
    object: &'a str,
    credentials: &'a Option<Credentials>,
) -> SymlinkResolutionFuture<'a> {
    Box::pin(
        async move { resolve_symlink_chain(account, container, object, credentials, 0, std::collections::HashSet::new()).await },
    )
}

/// Helper function for object GET operations (used by both authenticated and TempURL requests)
async fn handle_object_get(
    account: &str,
    container: &str,
    object: &str,
    headers: &http::HeaderMap,
    credentials: &Option<Credentials>,
) -> Result<Response<Body>, SwiftError> {
    // For TempURL requests, credentials will be None
    // Operations that require credentials will fail appropriately

    // Resolve symlinks first (with loop detection)
    let (final_account, final_container, final_object, symlink_target) =
        resolve_symlink_chain_wrapper(account, container, object, credentials).await?;

    // Check if object is SLO (via metadata)
    if slo::is_slo_object(&final_account, &final_container, &final_object, credentials).await? {
        return slo::handle_slo_get(&final_account, &final_container, &final_object, headers, credentials).await;
    }

    // Check if object is DLO (via x-object-manifest metadata)
    if let Some(manifest_value) = dlo::is_dlo_object(&final_account, &final_container, &final_object, credentials).await? {
        return dlo::handle_dlo_get(&final_account, &final_container, &final_object, headers, credentials, manifest_value).await;
    }

    // Regular object download - parse Range header if present
    let range_header = headers.get("range").and_then(|v| v.to_str().ok());

    // Get object metadata first (needed for Range validation)
    let info = if let Some(creds) = credentials {
        object::head_object(&final_account, &final_container, &final_object, creds).await?
    } else {
        // TempURL access - try without credentials
        // Note: This will fail if the object requires authentication
        // In production, we'd need a special path for TempURL access
        return Err(SwiftError::InternalServerError("TempURL object access not fully implemented".to_string()));
    };
    let object_size = info.get_actual_size().unwrap_or(info.size);

    // Parse and validate Range header, returning 416 for invalid ranges
    let parsed_range = if let Some(rh) = range_header {
        match object::parse_range_header(rh) {
            Ok(r) => Some(r),
            Err(_) => {
                // Invalid range - return 416 Range Not Satisfiable
                let trans_id = generate_trans_id();
                let mut response = Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header("content-type", info.content_type.as_deref().unwrap_or("application/octet-stream"))
                    .header("content-length", "0")
                    .header("x-trans-id", trans_id.clone())
                    .header("x-openstack-request-id", trans_id)
                    .header("accept-ranges", "bytes")
                    .header("content-range", format!("bytes */{}", object_size));

                if let Some(etag) = info.etag {
                    response = response.header("etag", etag);
                }

                for (key, value) in info.user_defined.iter() {
                    if key != "content-type"
                        && let Some(key) = object::swift_response_user_metadata_key(key)
                    {
                        response = response.header(format!("x-object-meta-{key}"), value.as_str());
                    }
                }

                return response
                    .body(Body::empty())
                    .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)));
            }
        }
    } else {
        None
    };

    // Determine status code based on range presence
    let status = if parsed_range.is_some() {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };

    let reader = if let Some(creds) = credentials {
        object::get_object(&final_account, &final_container, &final_object, creds, parsed_range).await?
    } else {
        return Err(SwiftError::InternalServerError("TempURL object access not fully implemented".to_string()));
    };

    let trans_id = generate_trans_id();

    let mut response = Response::builder()
        .status(status)
        .header("content-type", info.content_type.as_deref().unwrap_or("application/octet-stream"))
        .header("x-trans-id", trans_id.clone())
        .header("x-openstack-request-id", trans_id);

    // Add X-Symlink-Target header if this was a symlink
    if let Some(target) = symlink_target {
        response = response.header("x-symlink-target", target);
    }

    // Set Content-Length and range-specific headers
    if status == StatusCode::PARTIAL_CONTENT {
        response = response.header("accept-ranges", "bytes");
        if let Some(rh) = range_header
            && let Ok(range_spec) = object::parse_range_header(rh)
        {
            // range_spec is HTTPRangeSpec struct with start and end as i64
            let start = range_spec.start;
            let end = range_spec.end;
            let length = end - start + 1;
            response = response
                .header("content-range", format!("bytes {}-{}/{}", start, end, object_size))
                .header("content-length", length.to_string());
        }
    } else {
        response = response
            .header("content-length", object_size.to_string())
            .header("accept-ranges", "bytes");
    }

    if let Some(etag) = info.etag {
        response = response.header("etag", etag);
    }

    for (key, value) in info.user_defined.iter() {
        if key == "x-delete-at" {
            // Add X-Delete-At header directly (not as X-Object-Meta-*)
            response = response.header("x-delete-at", value.as_str());
        } else if key != "content-type"
            && let Some(key) = object::swift_response_user_metadata_key(key)
        {
            response = response.header(format!("x-object-meta-{key}"), value.as_str());
        }
    }

    // Stream the GetObjectReader through a ReaderStream
    let body = Body::from_stream(tokio_util::io::ReaderStream::new(reader.stream));

    response
        .body(body)
        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
}

/// Helper function for object HEAD operations
async fn handle_object_head(
    account: &str,
    container: &str,
    object: &str,
    credentials: &Option<Credentials>,
) -> Result<Response<Body>, SwiftError> {
    // Resolve symlinks first (with loop detection)
    let (final_account, final_container, final_object, symlink_target) =
        resolve_symlink_chain_wrapper(account, container, object, credentials).await?;

    let info = if let Some(creds) = credentials {
        object::head_object(&final_account, &final_container, &final_object, creds).await?
    } else {
        return Err(SwiftError::InternalServerError("TempURL object access not fully implemented".to_string()));
    };
    let object_size = info.get_actual_size().unwrap_or(info.size);

    let trans_id = generate_trans_id();
    let mut response = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", info.content_type.as_deref().unwrap_or("application/octet-stream"))
        .header("content-length", object_size.to_string())
        .header("x-trans-id", trans_id.clone())
        .header("x-openstack-request-id", trans_id)
        .header("accept-ranges", "bytes");

    // Add X-Symlink-Target header if this was a symlink
    if let Some(target) = symlink_target {
        response = response.header("x-symlink-target", target);
    }

    if let Some(etag) = info.etag {
        response = response.header("etag", etag);
    }

    for (key, value) in info.user_defined.iter() {
        if key == "x-delete-at" {
            // Add X-Delete-At header directly (not as X-Object-Meta-*)
            response = response.header("x-delete-at", value.as_str());
        } else if key != "content-type"
            && let Some(key) = object::swift_response_user_metadata_key(key)
        {
            response = response.header(format!("x-object-meta-{key}"), value.as_str());
        }
    }

    response
        .body(Body::empty())
        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
}

/// Helper function for object PUT operations
async fn handle_object_put(
    account: &str,
    container: &str,
    object: &str,
    body: SwiftRequestBody,
    headers: &http::HeaderMap,
    credentials: &Option<Credentials>,
) -> Result<Response<Body>, SwiftError> {
    let creds = credentials
        .as_ref()
        .ok_or_else(|| SwiftError::InternalServerError("TempURL object upload not fully implemented".to_string()))?;

    // Convert HTTP body to AsyncRead stream using StreamReader
    use futures::StreamExt;
    use http_body_util::BodyExt;

    // Convert body into data stream with proper error mapping
    let stream = body
        .into_data_stream()
        .map(|result| result.map_err(|e| std::io::Error::other(e.to_string())));

    // Create streaming reader from the body stream; the storage writer needs a
    // Sync reader and the request body is only Send
    let reader = StreamReader::new(sync_wrapper::SyncStream::new(stream));

    // Add buffering for optimal streaming performance (64KB buffer)
    let buffered_reader = tokio::io::BufReader::with_capacity(65536, reader);

    let etag = object::put_object(account, container, object, creds, buffered_reader, headers).await?;

    let trans_id = generate_trans_id();
    Response::builder()
        .status(StatusCode::CREATED)
        .header("content-type", "text/html; charset=utf-8")
        .header("content-length", "0")
        .header("etag", etag)
        .header("x-trans-id", trans_id.clone())
        .header("x-openstack-request-id", trans_id)
        .body(Body::empty())
        .map_err(|e| SwiftError::InternalServerError(format!("Failed to build response: {}", e)))
}

/// Generate a transaction ID for Swift responses
pub(super) fn generate_trans_id() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| std::time::Duration::from_secs(0))
        .as_micros();
    format!("tx{:x}", timestamp)
}

/// Check container ACL for read or write access
///
/// Returns Ok(()) if access is allowed, Err(SwiftError::Forbidden) if denied
pub(super) async fn check_container_acl(
    account: &str,
    container: &str,
    credentials: &Credentials,
    is_write: bool,
    headers: &http::HeaderMap,
) -> Result<(), SwiftError> {
    let caller_project_id = super::account::validate_account_access(account, credentials)?;
    let caller_account = format!("AUTH_{caller_project_id}");
    let request_user = credentials
        .claims
        .as_ref()
        .and_then(|claims| claims.get("keystone_user_id"))
        .and_then(|v| v.as_str());

    // Get container ACLs
    let acl = container::get_container_acl(account, container, credentials).await?;

    if is_write {
        if !acl.check_write_access(&caller_account, request_user) {
            return Err(SwiftError::Forbidden("Write access denied by container ACL".to_string()));
        }
    } else {
        // Check read access
        let referrer = headers.get("referer").and_then(|h| h.to_str().ok());

        if !acl.check_read_access(Some(&caller_account), request_user, referrer) {
            return Err(SwiftError::Forbidden("Read access denied by container ACL".to_string()));
        }
    }

    Ok(())
}

/// Parse Range header and calculate actual byte range
///
/// Supports formats:
/// - "bytes=100-199" (range from 100 to 199 inclusive)
/// - "bytes=100-" (from 100 to end)
/// - "bytes=-500" (last 500 bytes)
///
/// Returns Some((start, end)) for valid range, None for invalid
fn parse_range_header(range_header: &str, total_size: u64) -> Option<(u64, u64)> {
    if total_size == 0 {
        return None;
    }

    // Expected format: "bytes=START-END" or "bytes=START-" or "bytes=-SUFFIX"
    let range_spec = range_header.strip_prefix("bytes=")?;

    // Only consider first range if multiple specified (some clients send multiple ranges)
    let first_range = range_spec.split(',').next()?.trim();

    // Split on hyphen
    let mut parts = first_range.splitn(2, '-');
    let start_str = parts.next()?.trim();
    let end_str = parts.next()?.trim();

    match (start_str.parse::<u64>().ok(), end_str.parse::<u64>().ok()) {
        // bytes=START-END
        (Some(start), Some(end)) if start < total_size && start <= end => {
            let end = end.min(total_size - 1);
            Some((start, end))
        }
        // bytes=START- (from start to end of file)
        (Some(start), None) if start < total_size => Some((start, total_size - 1)),
        // bytes=-SUFFIX (last N bytes)
        (None, Some(suffix_len)) if suffix_len > 0 => {
            let len = suffix_len.min(total_size);
            let start = total_size - len;
            let end = total_size - 1;
            Some((start, end))
        }
        // Invalid or unsatisfiable range
        _ => None,
    }
}

/// Inject CORS headers into response if CORS is configured
async fn inject_cors_headers(
    mut response: Response<Body>,
    container: Option<&str>,
    account: &str,
    credentials: &Credentials,
    request_headers: &http::HeaderMap,
) -> Response<Body> {
    // Only inject CORS for container/object routes
    if let Some(container_name) = container {
        // Load CORS config (ignore errors - just don't add headers if config missing)
        if let Ok(config) = super::cors::CorsConfig::load(account, container_name, credentials).await
            && config.is_enabled()
        {
            // Get request origin
            let request_origin = request_headers.get("origin").and_then(|v| v.to_str().ok());

            // Inject CORS headers
            config.inject_headers(&mut response, request_origin);
        }
    }

    response
}

/// Convert SwiftError to HTTP Response
fn swift_error_to_response(error: SwiftError) -> Response<Body> {
    let trans_id = generate_trans_id();
    let (status, message) = match &error {
        SwiftError::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg.as_str()),
        SwiftError::Unauthorized(msg) => (StatusCode::UNAUTHORIZED, msg.as_str()),
        SwiftError::Forbidden(msg) => (StatusCode::FORBIDDEN, msg.as_str()),
        SwiftError::NotFound(msg) => (StatusCode::NOT_FOUND, msg.as_str()),
        SwiftError::Conflict(msg) => (StatusCode::CONFLICT, msg.as_str()),
        SwiftError::LengthRequired(msg) => (StatusCode::LENGTH_REQUIRED, msg.as_str()),
        SwiftError::RequestEntityTooLarge(msg) => (StatusCode::PAYLOAD_TOO_LARGE, msg.as_str()),
        SwiftError::UnprocessableEntity(msg) => (StatusCode::UNPROCESSABLE_ENTITY, msg.as_str()),
        SwiftError::TooManyRequests { .. } => (StatusCode::TOO_MANY_REQUESTS, "Rate limit exceeded"),
        SwiftError::InternalServerError(msg) => (StatusCode::INTERNAL_SERVER_ERROR, msg.as_str()),
        SwiftError::NotImplemented(msg) => (StatusCode::NOT_IMPLEMENTED, msg.as_str()),
        SwiftError::ServiceUnavailable(msg) => (StatusCode::SERVICE_UNAVAILABLE, msg.as_str()),
    };

    Response::builder()
        .status(status)
        .header("content-type", "text/plain; charset=utf-8")
        .header("x-trans-id", trans_id.clone())
        .header("x-openstack-request-id", trans_id)
        .body(Body::from(message.to_string()))
        .unwrap_or_else(|_| {
            // Fallback response if builder fails
            Response::new(Body::from("Internal Server Error".to_string()))
        })
}

#[cfg(test)]
mod tests {
    use super::{parse_range_header, trusted_client_ip};
    use axum::http::Request;
    use rustfs_trusted_proxies::ClientInfo;
    use std::net::SocketAddr;
    #[test]
    fn test_parse_range_header_start_end() {
        // bytes=100-199
        let result = parse_range_header("bytes=100-199", 1000);
        assert_eq!(result, Some((100, 199)));
    }

    #[test]
    fn test_parse_range_header_start_to_eof() {
        // bytes=100- (from 100 to end)
        let result = parse_range_header("bytes=100-", 1000);
        assert_eq!(result, Some((100, 999)));
    }

    #[test]
    fn test_parse_range_header_suffix() {
        // bytes=-500 (last 500 bytes)
        let result = parse_range_header("bytes=-500", 1000);
        assert_eq!(result, Some((500, 999)));
    }

    #[test]
    fn test_parse_range_header_suffix_larger_than_file() {
        // bytes=-2000 when file is only 1000 bytes
        let result = parse_range_header("bytes=-2000", 1000);
        assert_eq!(result, Some((0, 999)));
    }

    #[test]
    fn test_parse_range_header_end_beyond_eof() {
        // bytes=100-2000 when file is only 1000 bytes
        let result = parse_range_header("bytes=100-2000", 1000);
        assert_eq!(result, Some((100, 999))); // Clamp to EOF
    }

    #[test]
    fn test_parse_range_header_start_beyond_eof() {
        // bytes=1500- when file is only 1000 bytes
        let result = parse_range_header("bytes=1500-", 1000);
        assert_eq!(result, None); // Invalid
    }

    #[test]
    fn test_parse_range_header_invalid_start_greater_than_end() {
        // bytes=500-100 (start > end)
        let result = parse_range_header("bytes=500-100", 1000);
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_range_header_zero_size_file() {
        // Any range on 0-byte file is invalid
        let result = parse_range_header("bytes=0-100", 0);
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_range_header_multiple_ranges_first_only() {
        // bytes=0-100,200-300 (only parse first range)
        let result = parse_range_header("bytes=0-100,200-300", 1000);
        assert_eq!(result, Some((0, 100)));
    }

    #[test]
    fn test_parse_range_header_no_bytes_prefix() {
        // Missing "bytes=" prefix
        let result = parse_range_header("0-100", 1000);
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_range_header_invalid_format() {
        // Invalid format
        let result = parse_range_header("bytes=abc-def", 1000);
        assert_eq!(result, None);
    }

    #[test]
    fn test_parse_range_header_single_byte() {
        // bytes=100-100 (single byte)
        let result = parse_range_header("bytes=100-100", 1000);
        assert_eq!(result, Some((100, 100)));
    }

    #[test]
    fn test_parse_range_header_full_file() {
        // bytes=0-999 (entire 1000-byte file)
        let result = parse_range_header("bytes=0-999", 1000);
        assert_eq!(result, Some((0, 999)));
    }

    #[test]
    fn trusted_client_ip_ignores_untrusted_forwarded_headers() {
        let mut request = Request::builder()
            .header("x-forwarded-for", "198.51.100.9")
            .header("x-real-ip", "198.51.100.10")
            .body(())
            .expect("request");
        request
            .extensions_mut()
            .insert("192.0.2.7:9000".parse::<SocketAddr>().expect("socket address"));

        assert_eq!(trusted_client_ip(&request), Some("192.0.2.7".parse().expect("peer IP address")));
    }

    #[test]
    fn trusted_client_ip_prefers_validated_proxy_identity() {
        let mut request = Request::new(());
        request
            .extensions_mut()
            .insert("192.0.2.7:9000".parse::<SocketAddr>().expect("socket address"));
        request.extensions_mut().insert(ClientInfo::direct(
            "203.0.113.8:443".parse::<SocketAddr>().expect("validated client address"),
        ));

        assert_eq!(trusted_client_ip(&request), Some("203.0.113.8".parse().expect("validated client IP")));
    }

    #[test]
    fn trusted_client_ip_rejects_unspecified_fallback() {
        let mut request = Request::new(());
        request
            .extensions_mut()
            .insert(ClientInfo::direct("0.0.0.0:0".parse::<SocketAddr>().expect("unspecified fallback")));

        assert_eq!(trusted_client_ip(&request), None);
    }

    // ---- the service edge: request and response body types ----

    use super::{Body, SwiftService};
    use axum::http::{Response, StatusCode};
    use bytes::Bytes;
    use http_body_util::combinators::UnsyncBoxBody;
    use http_body_util::{BodyExt, Full};
    use std::convert::Infallible;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tower::ServiceExt as _;

    /// Stands in for the S3 service's response body type, which a Swift
    /// response can only reach through `From<Body>`.
    struct S3Body(Body);

    impl From<Body> for S3Body {
        fn from(body: Body) -> Self {
            Self(body)
        }
    }

    /// A Send-only request body, the kind the server may hand over.
    type SendOnlyBody = UnsyncBoxBody<Bytes, std::io::Error>;

    fn request(path: &str) -> Request<SendOnlyBody> {
        let body = Full::new(Bytes::from_static(b"payload"))
            .map_err(|never: Infallible| match never {})
            .boxed_unsync();
        Request::get(path).body(body).expect("a valid test request")
    }

    /// The S3 service behind the Swift one, counting the requests it gets.
    fn s3_service(
        calls: Arc<AtomicUsize>,
    ) -> impl tower::Service<Request<SendOnlyBody>, Response = Response<S3Body>, Error = Infallible, Future: Send> + Clone + Send
    {
        tower::service_fn(move |request: Request<SendOnlyBody>| {
            let calls = Arc::clone(&calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                let payload = request.into_body().collect().await.map(|b| b.to_bytes()).unwrap_or_default();
                Ok(Response::new(S3Body(Body::from(payload))))
            }
        })
    }

    async fn text(response: Response<S3Body>) -> String {
        let bytes = response.into_body().0.collect().await.expect("an in-memory body").to_bytes();
        String::from_utf8(bytes.to_vec()).expect("a text body")
    }

    #[tokio::test]
    async fn a_swift_error_leaves_as_the_s3_body_type_with_its_status_and_text() {
        let calls = Arc::new(AtomicUsize::new(0));
        let service = SwiftService::new(true, None, s3_service(Arc::clone(&calls)));
        let response = service
            .oneshot(request("/v1/AUTH_test/photos"))
            .await
            .expect("a Swift error is a response, not a service error");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(response.headers()["content-type"], "text/plain; charset=utf-8");
        assert!(response.headers().contains_key("x-trans-id"));
        assert_eq!(text(response).await, "Authentication required");
        assert_eq!(calls.load(Ordering::SeqCst), 0, "a Swift route never reaches the S3 service");
    }

    #[tokio::test]
    async fn a_non_swift_request_reaches_the_s3_service_with_its_body_untouched() {
        let calls = Arc::new(AtomicUsize::new(0));
        let service = SwiftService::new(true, None, s3_service(Arc::clone(&calls)));
        let response = service.oneshot(request("/bucket/key")).await.expect("the S3 service answers");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(text(response).await, "payload", "the S3 service read the original request body");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_disabled_swift_router_hands_swift_paths_to_the_s3_service() {
        let calls = Arc::new(AtomicUsize::new(0));
        let service = SwiftService::new(false, None, s3_service(Arc::clone(&calls)));
        let response = service
            .oneshot(request("/v1/AUTH_test/photos"))
            .await
            .expect("the S3 service answers");
        assert_eq!(text(response).await, "payload");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn check_declared_body_limit_enforces_bounds_and_rejects_malformed() {
        use super::SwiftError;
        use super::check_declared_body_limit;

        let empty = http::HeaderMap::new();
        assert!(check_declared_body_limit(&empty, 1024, "Test body").is_ok());

        let mut at_limit = http::HeaderMap::new();
        at_limit.insert("content-length", "1024".parse().expect("valid header"));
        assert!(check_declared_body_limit(&at_limit, 1024, "Test body").is_ok());

        let mut over_limit = http::HeaderMap::new();
        over_limit.insert("content-length", "1025".parse().expect("valid header"));
        assert!(matches!(
            check_declared_body_limit(&over_limit, 1024, "Test body"),
            Err(SwiftError::RequestEntityTooLarge(_))
        ));

        let mut negative = http::HeaderMap::new();
        negative.insert("content-length", "-1".parse().expect("valid header"));
        assert!(matches!(
            check_declared_body_limit(&negative, 1024, "Test body"),
            Err(SwiftError::BadRequest(_))
        ));

        let mut invalid = http::HeaderMap::new();
        invalid.insert("content-length", "not-a-number".parse().expect("valid header"));
        assert!(matches!(
            check_declared_body_limit(&invalid, 1024, "Test body"),
            Err(SwiftError::BadRequest(_))
        ));
    }

    #[tokio::test]
    async fn collect_limited_body_accepts_payload_at_exact_limit() {
        use super::{SwiftRequestBody, collect_limited_body};
        use futures::stream;

        let chunks: Vec<Result<Bytes, std::io::Error>> = vec![Ok(Bytes::from(vec![b'a'; 512])), Ok(Bytes::from(vec![b'b'; 512]))];
        let body: SwiftRequestBody = UnsyncBoxBody::new(Body::from_stream(stream::iter(chunks)).map_err(super::StdError::from));
        let collected = collect_limited_body(body, 1024, "Test body")
            .await
            .expect("body at exact limit must succeed");
        assert_eq!(collected.len(), 1024);
    }

    #[tokio::test]
    async fn collect_limited_body_aborts_oversized_chunked_stream_without_draining() {
        use super::{SwiftError, SwiftRequestBody, collect_limited_body};
        use futures::{StreamExt, stream};

        let yielded = Arc::new(AtomicUsize::new(0));
        let yielded_clone = Arc::clone(&yielded);
        let chunk_stream = stream::iter(0..20usize).map(move |_| {
            yielded_clone.fetch_add(1, Ordering::SeqCst);
            Ok::<_, std::io::Error>(Bytes::from(vec![b'x'; 1024]))
        });
        let body: SwiftRequestBody = UnsyncBoxBody::new(Body::from_stream(chunk_stream).map_err(super::StdError::from));

        let err = collect_limited_body(body, 2048, "Test body")
            .await
            .expect_err("oversized stream must fail closed");
        assert!(
            matches!(err, SwiftError::RequestEntityTooLarge(_)),
            "expected RequestEntityTooLarge, got {err:?}"
        );
        assert!(
            yielded.load(Ordering::SeqCst) <= 4,
            "stream must stop promptly at the limit, yielded {} chunks",
            yielded.load(Ordering::SeqCst)
        );
    }

    #[test]
    fn container_list_query_parses_values_containing_equals_and_percent_encoding() {
        use super::{ContainerListParams, parse_container_list_params};

        let params = parse_container_list_params(Some("limit=10&marker=foo=bar&end_marker=z=9&prefix=a=b&delimiter==&unknown=x"));
        assert_eq!(
            params,
            ContainerListParams {
                limit: Some(10),
                marker: Some("foo=bar".to_string()),
                end_marker: Some("z=9".to_string()),
                prefix: Some("a=b".to_string()),
                delimiter: Some("=".to_string()),
            }
        );

        let encoded = parse_container_list_params(Some("prefix=a%3Db%20c&marker=foo%3Dbar&end_marker="));
        assert_eq!(encoded.prefix.as_deref(), Some("a=b c"));
        assert_eq!(encoded.marker.as_deref(), Some("foo=bar"));
        assert_eq!(encoded.end_marker.as_deref(), Some(""));
        assert_eq!(encoded.delimiter, None);
        assert_eq!(parse_container_list_params(None), ContainerListParams::default());
    }

    #[test]
    fn query_helpers_match_exact_parameter_names() {
        use super::{has_query_param, query_param_value};

        assert!(has_query_param(Some("bulk-delete"), "bulk-delete"));
        assert!(has_query_param(Some("bulk-delete=1"), "bulk-delete"));
        assert!(has_query_param(Some("foo=bar&bulk-delete"), "bulk-delete"));
        assert!(!has_query_param(Some("not-bulk-delete=1"), "bulk-delete"));
        assert!(!has_query_param(None, "bulk-delete"));

        assert_eq!(query_param_value(Some("extract-archive=tar"), "extract-archive"), Some("tar"));
        assert_eq!(
            query_param_value(Some("foo=1&extract-archive=tar.gz&bar=2"), "extract-archive"),
            Some("tar.gz")
        );
        assert_eq!(query_param_value(Some("extract-archive-extra=tar"), "extract-archive"), None);
        assert_eq!(query_param_value(None, "extract-archive"), None);
    }
}
