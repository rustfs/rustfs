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

//! The request facts the app layer reads, owned by RustFS rather than by the
//! HTTP framework that decoded the request (rustfs/backlog#2734 task T1.7).
//!
//! Every extension payload that app, storage and admin code reads from a
//! request is a named field of [`RequestEnvelope`]. An edge decodes the facts
//! it owns into a [`RequestHead`] and hands over the request's extensions;
//! [`RequestEnvelope::from_parts`] moves each named payload into its field and
//! keeps whatever is left in a residual bag. The bag exists only while call
//! sites migrate and must be empty once they have.
//!
//! This module names no HTTP-framework type. The legacy test-only s3s
//! conversion lives alongside the legacy `S3Route` harness in `admin/router.rs`.

use super::ServerContextSlot;
use crate::app::object::request_body::BodyReadControl;
use crate::app::storage_api::context::OperationHelper;
use crate::app::storage_api::context::{
    AuditRequestView, AuthorizationRequest, DenialAuditor, DenialScope, authorize_request_core,
};
use crate::app::storage_api::context::{
    BucketConfigMutationSnapshot, BucketGenerationGuard, CopySourceBucketGenerationGuard, MultipartSseConditions,
    MultipartSseOperation, MultipartStagingOperation, ObjectTagConditions, OdmReadGenerationGuard,
    PendingDeleteBucketGenerationGuard, PostObjectPolicyHeaders, PostObjectRequestMarker, ReqInfo, RequestContext,
    RequestedCopySource, RequestedObjectLegalHold, RequestedObjectLockRetainUntil, RequestedObjectLockRetention,
    RequestedObjectTags, StagedMultipartPartAuthorization, TableDataPlaneListAccess, TableDataPlanePublicationGuards,
};
use crate::auth::{VerifiedPresignedRequest, VerifiedSigV4Request};
use crate::shared_types::{NativeTlsTransport, RemoteAddr};
use http::{Extensions, HeaderMap, Method, StatusCode, Uri};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_ops::S3Operation;
use rustfs_trusted_proxies::ClientInfo;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use zeroize::Zeroizing;

/// The identity a request was authenticated with.
///
/// The secret key and the session token are bearer material: the type has no
/// `PartialEq`, and its `Debug` output redacts both. An edge that keeps the
/// caller's secret (it verified the signature itself) builds the value with
/// [`Self::without_secret_key`]; the absence is then `None`, never a
/// substitute string a reader could compare, seal or derive with.
#[derive(Clone)]
pub struct RequestCredentials {
    access_key: String,
    secret_key: Option<Zeroizing<String>>,
    session_token: Option<Zeroizing<String>>,
}

/// An edge handed over an empty secret key. Absence is expressed with
/// [`RequestCredentials::without_secret_key`], so an empty secret is refused
/// rather than read as "absent" or used as a key.
#[derive(Debug)]
pub(crate) struct EmptySecretKey;

impl fmt::Display for EmptySecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("handed-over secret key is empty")
    }
}

impl std::error::Error for EmptySecretKey {}

impl RequestCredentials {
    /// Credentials whose secret the edge handed over.
    ///
    /// # Errors
    ///
    /// [`EmptySecretKey`] when `secret_key` is empty.
    pub(crate) fn new(access_key: String, secret_key: String, session_token: Option<String>) -> Result<Self, EmptySecretKey> {
        if secret_key.is_empty() {
            return Err(EmptySecretKey);
        }
        Ok(Self {
            access_key,
            secret_key: Some(Zeroizing::new(secret_key)),
            session_token: session_token.map(Zeroizing::new),
        })
    }

    /// Credentials whose secret the edge kept.
    pub(crate) fn without_secret_key(access_key: String, session_token: Option<String>) -> Self {
        Self {
            access_key,
            secret_key: None,
            session_token: session_token.map(Zeroizing::new),
        }
    }

    /// The same identity with `session_token` as its token.
    #[cfg(test)]
    pub(crate) fn with_session_token(mut self, session_token: Option<String>) -> Self {
        self.session_token = session_token.map(Zeroizing::new);
        self
    }

    pub fn access_key(&self) -> &str {
        &self.access_key
    }

    /// The caller's secret, or `None` when the edge did not hand it over.
    /// A reader must fail closed on `None`. Never log this value or compare it
    /// with `==`.
    pub fn secret_key(&self) -> Option<&str> {
        self.secret_key.as_deref().map(String::as_str)
    }

    pub fn session_token(&self) -> Option<&str> {
        self.session_token.as_deref().map(String::as_str)
    }

    /// The handed-over secret, or [`MissingSecretKey`] when the edge kept it.
    pub(crate) fn require_secret_key(&self) -> Result<&str, MissingSecretKey> {
        self.secret_key().ok_or(MissingSecretKey)
    }

    /// Whether the handed-over secret equals `stored`, compared in constant
    /// time. An absent secret matches nothing, not even an empty `stored`.
    pub(crate) fn secret_key_matches(&self, stored: &str) -> bool {
        self.secret_key()
            .is_some_and(|secret| crate::auth::constant_time_eq(secret, stored))
    }
}

/// A reader needed the caller's secret, but the edge did not hand it over.
#[derive(Debug)]
pub(crate) struct MissingSecretKey;

impl fmt::Display for MissingSecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the caller's secret key was not handed over for this request")
    }
}

impl std::error::Error for MissingSecretKey {}

impl fmt::Debug for RequestCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestCredentials")
            .field("access_key", &self.access_key)
            .field("secret_key", &self.secret_key.as_ref().map(|_| "<redacted>"))
            .field("session_token", &self.session_token.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

/// The facts an edge decodes from the request itself, as opposed to the
/// payloads that middleware attached to it.
pub(crate) struct RequestHead {
    pub(crate) method: Method,
    pub(crate) uri: Uri,
    pub(crate) headers: HeaderMap,
    pub(crate) credentials: Option<RequestCredentials>,
    pub(crate) region: Option<String>,
    pub(crate) service: Option<String>,
}

pub(crate) type AdminUploadCommit = Arc<dyn Fn() -> futures::future::BoxFuture<'static, bool> + Send + Sync>;

/// Every request fact the app layer reads.
///
/// There is deliberately no generic extension lookup: a payload the app layer
/// needs gets a named field here, so an edge that builds an envelope can see
/// everything it has to supply.
pub struct RequestEnvelope {
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    credentials: Option<RequestCredentials>,
    region: Option<String>,
    service: Option<String>,
    // Attached by the connection and request layers in `server/`.
    remote_addr: Option<SocketAddr>,
    client_info: Option<ClientInfo>,
    native_tls_transport: Option<bool>,
    request_context: Option<RequestContext>,
    server_context: Option<Arc<ServerContextSlot>>,
    body_read_control: Option<BodyReadControl>,
    // Attached by routing and signature verification.
    pub(crate) virtual_hosted_location: bool,
    verified_sigv4: Option<VerifiedSigV4Request>,
    verified_presigned: Option<VerifiedPresignedRequest>,
    /// S3 REST reads of the current object condition missing-key responses on ListBucket.
    pub(in crate::app) check_list_bucket_on_missing_key: bool,
    post_object: Option<PostObjectRequestMarker>,
    gateway_post: bool,
    gateway_post_archive_identity: Option<Arc<()>>,
    post_object_policy_headers: Option<PostObjectPolicyHeaders>,
    // Attached by the authorization phase (`storage/access.rs`) for the use case.
    req_info: Option<ReqInfo>,
    bucket_generation: Option<BucketGenerationGuard>,
    pending_delete_bucket_generation: Option<PendingDeleteBucketGenerationGuard>,
    copy_source_bucket_generation: Option<CopySourceBucketGenerationGuard>,
    /// A server-selected source generation for an internal copy. Never populated from the wire.
    pub(crate) transfer_source_revision: Option<[u8; 32]>,
    /// Exact current head, including a delete marker, for a historical self-copy.
    pub(crate) transfer_destination_revision: Option<[u8; 32]>,
    /// Server-owned precondition for an Admin Object Lock mutation.
    pub(crate) admin_protection_revision: Option<[u8; 32]>,
    /// Opaque write attempt, assigned only after authorization. Never inherited by forks.
    pub(crate) admin_publication_id: Option<uuid::Uuid>,
    /// The authenticated upload session owns the creation event, including
    /// recovery after a different node has confirmed the original write.
    pub(crate) admin_upload_settlement: bool,
    pub(crate) admin_upload_commit: Option<AdminUploadCommit>,
    odm_read_generation: Option<OdmReadGenerationGuard>,
    bucket_config_mutation: Option<BucketConfigMutationSnapshot>,
    table_publication_guards: Option<TableDataPlanePublicationGuards>,
    table_list_access: Option<TableDataPlaneListAccess>,
    object_tag_conditions: Option<ObjectTagConditions>,
    multipart_sse_conditions: Option<MultipartSseConditions>,
    multipart_sse_operation: Option<MultipartSseOperation>,
    multipart_staging_operation: Option<MultipartStagingOperation>,
    staged_multipart_part_authorization: Option<StagedMultipartPartAuthorization>,
    requested_object_lock_retention: Option<RequestedObjectLockRetention>,
    requested_object_lock_retain_until: Option<RequestedObjectLockRetainUntil>,
    requested_object_legal_hold: Option<RequestedObjectLegalHold>,
    requested_object_tags: Option<RequestedObjectTags>,
    requested_copy_source: Option<RequestedCopySource>,
    permission_probe: bool,
    permission_probe_caller_authentication: Option<crate::auth::facts::CallerAuthentication>,
    permission_probe_auth_type: Option<crate::auth::facts::AuthTypeCondition>,
    permission_probe_known_request_facts: u8,
    residual_extensions: Extensions,
}

/// Pre-extracted transport and signature payloads for [`RequestEnvelope::from_direct_parts`],
/// avoiding intermediate `http::Extensions` boxing and hash-map allocation on the gateway path.
pub(crate) struct DirectEnvelopeParts {
    pub(crate) remote_addr: Option<SocketAddr>,
    pub(crate) client_info: Option<ClientInfo>,
    pub(crate) native_tls_transport: Option<bool>,
    pub(crate) request_context: Option<RequestContext>,
    pub(crate) server_context: Option<Arc<ServerContextSlot>>,
    pub(crate) body_read_control: Option<BodyReadControl>,
    pub(crate) markers: crate::storage_api::server::http::access::AccessMarkers,
}

/// Reusable owned fields moved out of an early-authorized [`RequestEnvelope`]
/// for [`crate::server::gateway_stack::EarlyAuthHandoff`].
pub(crate) struct EarlyHandoffEnvelopeParts {
    pub(crate) req_info: Option<ReqInfo>,
    pub(crate) multipart_sse_conditions: Option<MultipartSseConditions>,
    pub(crate) headers: HeaderMap,
    pub(crate) request_context: Option<RequestContext>,
    pub(crate) region: Option<String>,
    pub(crate) service: Option<String>,
}

impl RequestEnvelope {
    /// Publication evidence belongs only to the write that created the object.
    /// In particular, COPY must never inherit evidence from its source.
    pub(crate) fn apply_admin_publication(&self, metadata: &mut std::collections::HashMap<String, String>) {
        const SUFFIX: &str = "admin-publication-id";
        rustfs_utils::http::remove_str(metadata, SUFFIX);
        rustfs_utils::http::remove_str(metadata, "admin-protection-id");
        if let Some(id) = self.admin_publication_id.filter(|id| !id.is_nil()) {
            rustfs_utils::http::insert_str(metadata, SUFFIX, id.to_string());
        }
    }

    /// Consumes this envelope to hand off its already-built reusable fields
    /// into [`crate::server::gateway_stack::EarlyAuthHandoff`] without cloning.
    pub(crate) fn into_early_handoff_parts(self) -> EarlyHandoffEnvelopeParts {
        EarlyHandoffEnvelopeParts {
            req_info: self.req_info,
            multipart_sse_conditions: self.multipart_sse_conditions,
            headers: self.headers,
            request_context: self.request_context,
            region: self.region,
            service: self.service,
        }
    }

    /// Builds an envelope directly from pre-extracted typed payloads without
    /// allocating or unboxing an `http::Extensions` map.
    pub(crate) fn from_direct_parts(head: RequestHead, parts: DirectEnvelopeParts) -> Self {
        let signature = parts.markers.signature();
        Self {
            method: head.method,
            uri: head.uri,
            headers: head.headers,
            credentials: head.credentials,
            region: head.region,
            service: head.service,
            remote_addr: parts.remote_addr,
            client_info: parts.client_info,
            native_tls_transport: parts.native_tls_transport,
            request_context: parts.request_context,
            server_context: parts.server_context,
            body_read_control: parts.body_read_control,
            verified_sigv4: signature.sigv4.then_some(VerifiedSigV4Request),
            verified_presigned: signature.presigned.then_some(VerifiedPresignedRequest),
            virtual_hosted_location: false,
            check_list_bucket_on_missing_key: false,
            post_object: None,
            gateway_post: false,
            gateway_post_archive_identity: None,
            post_object_policy_headers: None,
            req_info: None,
            bucket_generation: None,
            pending_delete_bucket_generation: None,
            copy_source_bucket_generation: None,
            transfer_source_revision: None,
            transfer_destination_revision: None,
            admin_protection_revision: None,
            admin_publication_id: None,
            admin_upload_settlement: false,
            admin_upload_commit: None,
            odm_read_generation: None,
            bucket_config_mutation: None,
            table_publication_guards: None,
            table_list_access: None,
            object_tag_conditions: None,
            multipart_sse_conditions: None,
            multipart_sse_operation: parts.markers.multipart_sse_operation(),
            multipart_staging_operation: parts.markers.staging(),
            staged_multipart_part_authorization: None,
            requested_object_lock_retention: None,
            requested_object_lock_retain_until: None,
            requested_object_legal_hold: None,
            requested_object_tags: None,
            requested_copy_source: None,
            permission_probe: false,
            permission_probe_caller_authentication: None,
            permission_probe_auth_type: None,
            permission_probe_known_request_facts: 0,
            residual_extensions: Extensions::new(),
        }
    }

    /// Builds an envelope from what an edge decoded and the request's
    /// extensions. A payload the request does not carry leaves its field
    /// `None`; it is never replaced by a default.
    pub(crate) fn from_parts(head: RequestHead, mut extensions: Extensions) -> Self {
        // Each payload is removed under exactly the type its readers fetch, so
        // a named type never lingers in the residual bag. The connection layer
        // stores the peer as `Option<RemoteAddr>`; `None` there means the same
        // as no peer at all.
        Self {
            method: head.method,
            uri: head.uri,
            headers: head.headers,
            credentials: head.credentials,
            region: head.region,
            service: head.service,
            remote_addr: extensions.remove::<Option<RemoteAddr>>().flatten().map(|addr| addr.0),
            client_info: extensions.remove(),
            native_tls_transport: extensions.remove::<NativeTlsTransport>().map(|transport| transport.0),
            request_context: extensions.remove(),
            server_context: extensions.remove(),
            body_read_control: extensions.remove(),
            verified_sigv4: extensions.remove(),
            verified_presigned: extensions.remove(),
            virtual_hosted_location: false,
            check_list_bucket_on_missing_key: false,
            post_object: extensions.remove(),
            gateway_post: false,
            gateway_post_archive_identity: None,
            post_object_policy_headers: extensions.remove(),
            req_info: extensions.remove(),
            bucket_generation: extensions.remove(),
            pending_delete_bucket_generation: extensions.remove(),
            copy_source_bucket_generation: extensions.remove(),
            transfer_source_revision: None,
            transfer_destination_revision: None,
            admin_protection_revision: None,
            admin_publication_id: None,
            admin_upload_settlement: false,
            admin_upload_commit: None,
            odm_read_generation: extensions.remove(),
            bucket_config_mutation: extensions.remove(),
            table_publication_guards: extensions.remove(),
            table_list_access: extensions.remove(),
            object_tag_conditions: extensions.remove(),
            multipart_sse_conditions: extensions.remove(),
            multipart_sse_operation: extensions.remove(),
            multipart_staging_operation: extensions.remove(),
            staged_multipart_part_authorization: extensions.remove(),
            requested_object_lock_retention: extensions.remove(),
            requested_object_lock_retain_until: extensions.remove(),
            requested_object_legal_hold: extensions.remove(),
            requested_object_tags: extensions.remove(),
            requested_copy_source: extensions.remove(),
            permission_probe: false,
            permission_probe_caller_authentication: None,
            permission_probe_auth_type: None,
            permission_probe_known_request_facts: 0,
            residual_extensions: extensions,
        }
    }

    /// A copy for one more authorization of the same request, such as one member of an archive
    /// upload, which is authorized as its own object. It carries every fact the original carries,
    /// the access phase's output included: the same captured generations and the same body-read
    /// budget. The table publication guards are one shared set, so a lock the copy's
    /// authorization retains stays held for the original's write too. Anything else installed on
    /// the copy does not show on the original.
    pub(crate) fn fork_for_authorization(&self) -> Self {
        Self {
            method: self.method.clone(),
            uri: self.uri.clone(),
            headers: self.headers.clone(),
            credentials: self.credentials.clone(),
            region: self.region.clone(),
            service: self.service.clone(),
            remote_addr: self.remote_addr,
            client_info: self.client_info.clone(),
            native_tls_transport: self.native_tls_transport,
            request_context: self.request_context.clone(),
            server_context: self.server_context.clone(),
            body_read_control: self.body_read_control.clone(),
            verified_sigv4: self.verified_sigv4,
            verified_presigned: self.verified_presigned,
            virtual_hosted_location: self.virtual_hosted_location,
            check_list_bucket_on_missing_key: self.check_list_bucket_on_missing_key,
            post_object: self.post_object.clone(),
            gateway_post: self.gateway_post,
            gateway_post_archive_identity: self.gateway_post_archive_identity.clone(),
            post_object_policy_headers: self.post_object_policy_headers.clone(),
            req_info: self.req_info.clone(),
            bucket_generation: self.bucket_generation.clone(),
            pending_delete_bucket_generation: self.pending_delete_bucket_generation.clone(),
            copy_source_bucket_generation: self.copy_source_bucket_generation.clone(),
            transfer_source_revision: None,
            transfer_destination_revision: None,
            admin_protection_revision: None,
            admin_publication_id: None,
            admin_upload_settlement: false,
            admin_upload_commit: None,
            odm_read_generation: self.odm_read_generation.clone(),
            bucket_config_mutation: self.bucket_config_mutation.clone(),
            table_publication_guards: self.table_publication_guards.clone(),
            table_list_access: self.table_list_access.clone(),
            object_tag_conditions: self.object_tag_conditions.clone(),
            multipart_sse_conditions: self.multipart_sse_conditions.clone(),
            multipart_sse_operation: self.multipart_sse_operation,
            multipart_staging_operation: self.multipart_staging_operation,
            staged_multipart_part_authorization: self.staged_multipart_part_authorization.clone(),
            requested_object_lock_retention: self.requested_object_lock_retention.clone(),
            requested_object_lock_retain_until: self.requested_object_lock_retain_until.clone(),
            requested_object_legal_hold: self.requested_object_legal_hold.clone(),
            requested_object_tags: self.requested_object_tags.clone(),
            requested_copy_source: self.requested_copy_source.clone(),
            permission_probe: self.permission_probe,
            permission_probe_caller_authentication: self.permission_probe_caller_authentication,
            permission_probe_auth_type: self.permission_probe_auth_type,
            permission_probe_known_request_facts: self.permission_probe_known_request_facts,
            residual_extensions: self.residual_extensions.clone(),
        }
    }

    /// Start an object action from an authenticated administrative request. Each item
    /// must obtain its own policy decision, generation guards and operation inputs.
    pub(crate) fn fork_for_object_operation(&self, method: Method, uri: Uri, mut headers: HeaderMap) -> Self {
        for name in ["authorization", "x-amz-date", "x-amz-security-token"] {
            headers.remove(name);
            if let Some(value) = self.headers.get(name) {
                headers.insert(http::header::HeaderName::from_static(name), value.clone());
            }
        }
        let mut item = Self::from_parts(
            RequestHead {
                method,
                uri,
                headers,
                credentials: self.credentials.clone(),
                region: self.region.clone(),
                service: self.service.clone(),
            },
            Extensions::new(),
        );
        item.remote_addr = self.remote_addr;
        item.client_info = self.client_info.clone();
        item.native_tls_transport = self.native_tls_transport;
        item.request_context = self.request_context.clone();
        item.server_context = self.server_context.clone();
        item.verified_sigv4 = self.verified_sigv4;
        item.req_info = self.req_info.as_ref().map(|info| ReqInfo {
            cred: info.cred.clone(),
            is_owner: info.is_owner,
            region: info.region.clone(),
            ..Default::default()
        });
        #[cfg(test)]
        if let Some(hooks) = self
            .residual_extensions
            .get::<crate::storage::sse::TestAuthorizationHooks>()
            .cloned()
        {
            item.residual_extensions.insert(hooks);
        }
        item
    }

    /// A read-only policy query preserves verified connection and identity facts, without
    /// operation guards, body metadata or internal authorization shortcuts. The caller
    /// must already be authenticated by the accepting edge; its signing facts are captured
    /// before the operation URI is replaced, independently of any planned placement.
    pub(crate) fn fork_for_permission_probe(&self, method: Method, uri: Uri, req_info: ReqInfo) -> Self {
        let caller_authentication = self.credentials.as_ref().filter(|_| req_info.cred.is_some()).map(|_| {
            self.permission_probe_caller_authentication.unwrap_or_else(|| {
                crate::auth::facts::CallerAuthentication::from_authenticated_request_parts(&self.headers, self.uri.query())
            })
        });
        let mut extensions = Extensions::new();
        if let Some(addr) = self.remote_addr {
            extensions.insert(Some(RemoteAddr(addr)));
        }
        if let Some(client_info) = &self.client_info {
            extensions.insert(client_info.clone());
        }
        if let Some(transport) = self.native_tls_transport {
            extensions.insert(NativeTlsTransport(transport));
        }
        if let Some(context) = &self.server_context {
            extensions.insert(context.clone());
        }
        extensions.insert(req_info);
        let mut headers = HeaderMap::new();
        for name in ["authorization", "x-amz-date", "x-amz-security-token"] {
            if let Some(value) = self.headers.get(name) {
                headers.insert(http::header::HeaderName::from_static(name), value.clone());
            }
        }
        let mut probe = Self::from_parts(
            RequestHead {
                method,
                uri,
                headers,
                credentials: self.credentials.clone(),
                region: self.region.clone(),
                service: self.service.clone(),
            },
            extensions,
        );
        probe.permission_probe = true;
        probe.permission_probe_caller_authentication = caller_authentication;
        probe
    }

    pub(crate) fn set_permission_probe_auth_type(&mut self, auth_type: crate::auth::facts::AuthTypeCondition) {
        if self.permission_probe {
            self.permission_probe_auth_type = Some(auth_type);
        }
    }

    pub(crate) fn mark_permission_probe_request_fact_known(
        &mut self,
        fact: crate::storage::request_markers::PermissionProbeRequestFact,
    ) {
        if self.permission_probe {
            self.permission_probe_known_request_facts |= fact as u8;
        }
    }

    pub(crate) fn set_permission_probe_operation(&mut self, operation: &str) {
        if self.permission_probe {
            self.multipart_sse_operation = MultipartSseOperation::for_operation(operation);
            self.multipart_staging_operation = MultipartStagingOperation::for_operation(operation);
        }
    }

    pub fn method(&self) -> &Method {
        &self.method
    }

    pub fn uri(&self) -> &Uri {
        &self.uri
    }

    pub(crate) fn uri_mut(&mut self) -> &mut Uri {
        &mut self.uri
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub(crate) fn mutate_headers<T>(&mut self, f: impl FnOnce(&mut HeaderMap) -> T) -> T {
        f(&mut self.headers)
    }

    /// `None` means the request is anonymous.
    pub fn credentials(&self) -> Option<&RequestCredentials> {
        self.credentials.as_ref()
    }

    pub fn region(&self) -> Option<&str> {
        self.region.as_deref()
    }

    pub fn service(&self) -> Option<&str> {
        self.service.as_deref()
    }

    /// The TCP peer of the connection, which is a proxy when one is in front;
    /// [`Self::client_info`] carries the client address a trusted proxy reported.
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.remote_addr
    }

    pub fn client_info(&self) -> Option<&ClientInfo> {
        self.client_info.as_ref()
    }

    /// The client address for policy evaluation: the verified proxy client
    /// when one is recorded, otherwise the connection peer (keeping its port).
    pub fn policy_source_addr(&self) -> Option<SocketAddr> {
        Self::policy_source_addr_from(self.remote_addr, self.client_info.as_ref())
    }

    pub(crate) fn policy_source_addr_from(peer: Option<SocketAddr>, client_info: Option<&ClientInfo>) -> Option<SocketAddr> {
        client_info
            .map(|client| SocketAddr::new(client.real_ip, peer.map_or(0, |addr| addr.port())))
            .or(peer)
    }

    pub(crate) fn native_tls_transport(&self) -> Option<bool> {
        self.native_tls_transport
    }

    pub fn request_context(&self) -> Option<&RequestContext> {
        self.request_context.as_ref()
    }

    pub fn server_context(&self) -> Option<&Arc<ServerContextSlot>> {
        self.server_context.as_ref()
    }

    /// Extension types no field names yet. Must be empty once call sites have
    /// migrated; nothing should read it in the meantime.
    pub fn residual_extensions(&self) -> &Extensions {
        &self.residual_extensions
    }

    #[cfg(test)]
    pub(crate) fn install_test_authorization_hooks(&mut self, hooks: crate::storage::sse::TestAuthorizationHooks) {
        self.residual_extensions.insert(hooks);
    }
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "call sites move to the envelope in T1.8 (rustfs/backlog#2749); remove once every accessor has a caller"
    )
)]
impl RequestEnvelope {
    pub(crate) fn body_read_control(&self) -> Option<&BodyReadControl> {
        self.body_read_control.as_ref()
    }

    pub(crate) fn verified_sigv4(&self) -> Option<&VerifiedSigV4Request> {
        self.verified_sigv4.as_ref()
    }

    pub(crate) fn verified_presigned(&self) -> Option<&VerifiedPresignedRequest> {
        self.verified_presigned.as_ref()
    }

    pub(crate) fn post_object(&self) -> Option<&PostObjectRequestMarker> {
        self.post_object.as_ref()
    }

    pub(crate) fn is_gateway_post(&self) -> bool {
        self.gateway_post
    }

    pub(crate) fn is_post_object(&self) -> bool {
        self.post_object.is_some() || self.post_object_policy_headers.is_some() || self.gateway_post
    }

    pub(crate) fn mark_gateway_post(&mut self) {
        self.gateway_post = true;
        self.gateway_post_archive_identity = None;
    }

    pub(crate) fn bind_gateway_post_archive_identity(&mut self) -> Option<&Arc<()>> {
        if !self.gateway_post {
            return None;
        }
        Some(self.gateway_post_archive_identity.get_or_insert_with(|| Arc::new(())))
    }

    pub(crate) fn gateway_post_identity(&self) -> Option<&Arc<()>> {
        self.gateway_post_archive_identity.as_ref()
    }

    pub(crate) fn req_info(&self) -> Option<&ReqInfo> {
        self.req_info.as_ref()
    }

    pub(crate) fn req_info_mut(&mut self) -> Option<&mut ReqInfo> {
        self.req_info.as_mut()
    }

    pub(crate) fn install_req_info(&mut self, req_info: ReqInfo) -> Option<ReqInfo> {
        self.req_info.replace(req_info)
    }

    pub(crate) fn bucket_generation(&self) -> Option<&BucketGenerationGuard> {
        self.bucket_generation.as_ref()
    }

    pub(crate) fn take_bucket_generation(&mut self) -> Option<BucketGenerationGuard> {
        self.bucket_generation.take()
    }

    pub(crate) fn pending_delete_bucket_generation(&self) -> Option<&PendingDeleteBucketGenerationGuard> {
        self.pending_delete_bucket_generation.as_ref()
    }

    pub(crate) fn copy_source_bucket_generation(&self) -> Option<&CopySourceBucketGenerationGuard> {
        self.copy_source_bucket_generation.as_ref()
    }

    pub(crate) fn odm_read_generation(&self) -> Option<&OdmReadGenerationGuard> {
        self.odm_read_generation.as_ref()
    }

    pub(crate) fn bucket_config_mutation(&self) -> Option<&BucketConfigMutationSnapshot> {
        self.bucket_config_mutation.as_ref()
    }

    pub(crate) fn table_publication_guards(&self) -> Option<&TableDataPlanePublicationGuards> {
        self.table_publication_guards.as_ref()
    }

    pub(crate) fn install_table_publication_guards(&mut self, guards: TableDataPlanePublicationGuards) {
        self.table_publication_guards = Some(guards);
    }

    /// Releases preflight guards before uncommitted POST staging; publication must reauthorize.
    pub(crate) fn release_table_publication_guards(&mut self) {
        self.table_publication_guards = None;
    }

    pub(crate) fn table_list_access(&self) -> Option<&TableDataPlaneListAccess> {
        self.table_list_access.as_ref()
    }

    pub(crate) fn object_tag_conditions(&self) -> Option<&ObjectTagConditions> {
        self.object_tag_conditions.as_ref()
    }

    pub(crate) fn install_object_tag_conditions(&mut self, conditions: ObjectTagConditions) {
        self.object_tag_conditions = Some(conditions);
    }

    pub(crate) fn multipart_sse_conditions(&self) -> Option<&MultipartSseConditions> {
        self.multipart_sse_conditions.as_ref()
    }

    pub(crate) fn install_multipart_sse_conditions(&mut self, conditions: MultipartSseConditions) {
        self.multipart_sse_conditions = Some(conditions);
    }

    pub(crate) fn multipart_sse_operation(&self) -> Option<MultipartSseOperation> {
        self.multipart_sse_operation
    }

    pub(crate) fn multipart_staging_operation(&self) -> Option<&MultipartStagingOperation> {
        self.multipart_staging_operation.as_ref()
    }

    pub(crate) fn staged_multipart_part_authorization(&self) -> Option<&StagedMultipartPartAuthorization> {
        self.staged_multipart_part_authorization.as_ref()
    }

    pub(crate) fn requested_object_lock_retention(&self) -> Option<&RequestedObjectLockRetention> {
        self.requested_object_lock_retention.as_ref()
    }

    pub(crate) fn requested_object_lock_retain_until(&self) -> Option<&RequestedObjectLockRetainUntil> {
        self.requested_object_lock_retain_until.as_ref()
    }

    pub(crate) fn post_object_policy_headers(&self) -> Option<&PostObjectPolicyHeaders> {
        self.post_object_policy_headers.as_ref()
    }

    pub(crate) fn post_object_policy_headers_mut(&mut self) -> Option<&mut HeaderMap> {
        self.post_object_policy_headers.as_mut().map(|headers| &mut headers.0)
    }

    pub(crate) fn requested_object_legal_hold(&self) -> Option<&RequestedObjectLegalHold> {
        self.requested_object_legal_hold.as_ref()
    }

    pub(crate) fn requested_object_tags(&self) -> Option<&RequestedObjectTags> {
        self.requested_object_tags.as_ref()
    }

    pub(crate) fn requested_copy_source(&self) -> Option<&RequestedCopySource> {
        self.requested_copy_source.as_ref()
    }
}

/// The authorization core in `storage` reads requests only through
/// [`AuthorizationRequest`]; this impl hands it the envelope's named fields.
impl AuthorizationRequest for RequestEnvelope {
    fn permission_probe_caller_authentication(&self) -> Option<crate::auth::facts::CallerAuthentication> {
        self.permission_probe_caller_authentication
    }
    fn permission_probe_request_fact_known(&self, fact: crate::storage::request_markers::PermissionProbeRequestFact) -> bool {
        self.permission_probe_known_request_facts & (fact as u8) != 0
    }
    fn permission_probe(&self) -> bool {
        self.permission_probe
    }
    fn permission_probe_auth_type(&self) -> Option<crate::auth::facts::AuthTypeCondition> {
        self.permission_probe_auth_type
    }
    fn headers(&self) -> &HeaderMap {
        self.headers()
    }
    fn headers_mut(&mut self) -> &mut HeaderMap {
        &mut self.headers
    }
    fn uri(&self) -> &http::Uri {
        self.uri()
    }
    fn remote_addr(&self) -> Option<std::net::SocketAddr> {
        self.remote_addr()
    }
    fn client_info(&self) -> Option<&ClientInfo> {
        self.client_info()
    }
    fn server_context(&self) -> Option<&Arc<ServerContextSlot>> {
        self.server_context()
    }
    fn req_info(&self) -> Option<&ReqInfo> {
        self.req_info()
    }
    fn req_info_mut(&mut self) -> Option<&mut ReqInfo> {
        self.req_info_mut()
    }
    fn request_context(&self) -> Option<&RequestContext> {
        self.request_context.as_ref()
    }
    fn bucket_generation(&self) -> Option<&BucketGenerationGuard> {
        self.bucket_generation.as_ref()
    }
    fn install_bucket_generation(&mut self, guard: BucketGenerationGuard) {
        self.bucket_generation = Some(guard);
    }
    fn pending_delete_bucket_generation(&self) -> Option<&PendingDeleteBucketGenerationGuard> {
        self.pending_delete_bucket_generation.as_ref()
    }
    fn install_pending_delete_bucket_generation(&mut self, guard: PendingDeleteBucketGenerationGuard) {
        self.pending_delete_bucket_generation = Some(guard);
    }
    fn copy_source_bucket_generation(&self) -> Option<&CopySourceBucketGenerationGuard> {
        self.copy_source_bucket_generation.as_ref()
    }
    fn odm_read_generation(&self) -> Option<&OdmReadGenerationGuard> {
        self.odm_read_generation.as_ref()
    }
    fn install_odm_read_generation(&mut self, guard: OdmReadGenerationGuard) {
        self.odm_read_generation = Some(guard);
    }
    fn bucket_config_mutation(&self) -> Option<&BucketConfigMutationSnapshot> {
        self.bucket_config_mutation.as_ref()
    }
    fn install_bucket_config_mutation(&mut self, snapshot: BucketConfigMutationSnapshot) {
        self.bucket_config_mutation = Some(snapshot);
    }
    #[cfg(test)]
    fn test_extensions(&self) -> &Extensions {
        &self.residual_extensions
    }
    fn internal_object_authorization(&self) -> bool {
        false
    }
    fn multipart_staging(&self) -> bool {
        self.multipart_staging_operation().is_some()
    }
    fn staged_multipart_part(&self) -> bool {
        self.staged_multipart_part_authorization().is_some()
    }
    fn set_staged_multipart_part(&mut self, staged: bool) {
        self.staged_multipart_part_authorization = staged.then_some(StagedMultipartPartAuthorization);
    }
    fn requested_retention(&self) -> Option<&RequestedObjectLockRetention> {
        self.requested_object_lock_retention()
    }
    fn requested_retain_until(&self) -> Option<&RequestedObjectLockRetainUntil> {
        self.requested_object_lock_retain_until()
    }
    fn requested_legal_hold(&self) -> Option<&RequestedObjectLegalHold> {
        self.requested_object_legal_hold()
    }
    fn requested_object_tags(&self) -> Option<&RequestedObjectTags> {
        self.requested_object_tags()
    }
    fn take_requested_object_tags(&mut self) -> Option<RequestedObjectTags> {
        self.requested_object_tags.take()
    }
    fn install_requested_retention(&mut self, retention: RequestedObjectLockRetention) {
        self.requested_object_lock_retention = Some(retention);
    }
    fn install_requested_retain_until(&mut self, retain_until: Option<RequestedObjectLockRetainUntil>) {
        self.requested_object_lock_retain_until = retain_until;
    }
    fn install_requested_legal_hold(&mut self, legal_hold: RequestedObjectLegalHold) {
        self.requested_object_legal_hold = Some(legal_hold);
    }
    fn install_requested_object_tags(&mut self, tags: RequestedObjectTags) {
        self.requested_object_tags = Some(tags);
    }
    fn requested_copy_source(&self) -> Option<&RequestedCopySource> {
        self.requested_copy_source()
    }
    fn install_requested_copy_source(&mut self, source: RequestedCopySource) {
        self.requested_copy_source = Some(source);
    }
    fn install_copy_source_bucket_generation(&mut self, guard: CopySourceBucketGenerationGuard) {
        self.copy_source_bucket_generation = Some(guard);
    }
    fn policy_headers(&self) -> &HeaderMap {
        self.post_object_policy_headers().map_or(self.headers(), |headers| &headers.0)
    }
    fn is_post_object(&self) -> bool {
        self.is_post_object()
    }
    fn install_post_object_policy_headers(&mut self, headers: PostObjectPolicyHeaders) {
        self.post_object_policy_headers = Some(headers);
    }
    fn install_post_object_marker(&mut self) {
        self.post_object = Some(PostObjectRequestMarker);
    }
    fn object_tag_conditions(&self) -> Option<&ObjectTagConditions> {
        self.object_tag_conditions()
    }
    fn take_object_tag_conditions(&mut self) -> Option<ObjectTagConditions> {
        self.object_tag_conditions.take()
    }
    fn install_object_tag_conditions(&mut self, conditions: ObjectTagConditions) {
        self.install_object_tag_conditions(conditions);
    }
    fn multipart_sse_conditions(&self) -> Option<&MultipartSseConditions> {
        self.multipart_sse_conditions()
    }
    fn install_multipart_sse_conditions(&mut self, conditions: MultipartSseConditions) {
        self.multipart_sse_conditions = Some(conditions);
    }
    fn multipart_sse_operation(&self) -> Option<MultipartSseOperation> {
        self.multipart_sse_operation()
    }
    fn publication_guards(&self) -> Option<&TableDataPlanePublicationGuards> {
        self.table_publication_guards()
    }
    fn install_publication_guards(&mut self, guards: TableDataPlanePublicationGuards) {
        self.install_table_publication_guards(guards);
    }
    fn install_table_list_access(&mut self, access: TableDataPlaneListAccess) {
        self.table_list_access = Some(access);
    }
    fn audit_denial(&self, auditor: &DenialAuditor, action: &Action, reason: &'static str) {
        auditor.audit_owned(&self.audit_view(), action, reason, DenialScope::Request);
    }
    fn as_dyn_mut(&mut self) -> &mut dyn AuthorizationRequest {
        self
    }
}

/// Authorizes an owned request through the same IAM, bucket and table policies as the legacy edge.
///
/// Like the legacy `authorize_request`, it first restores the signed `x-amz-meta-*`
/// query parameters into headers, so policy conditions and duplicate rejection see
/// the same request shape on both edges.
///
/// This is only the policy decision. It does **not** perform the composite checks
/// the legacy `S3Access` hooks run around their decision, such as the
/// `s3:BypassGovernanceRetention` authorization for a governance-bypass header or
/// the copy-source read authorization; a caller that needs them runs them itself.
///
/// # Errors
///
/// `InvalidArgument` when the signed query repeats a user metadata key;
/// `AccessDenied` when the decision for `action` depends on a request-body input
/// the envelope does not carry (see [`require_body_policy_inputs`]) or when the
/// policies deny the request.
pub(crate) async fn authorize_owned_request(
    req: &mut RequestEnvelope,
    action: Action,
    location_constraint: Option<String>,
) -> rustfs_s3_types::S3Result<()> {
    prepare_owned_authorization(req, action)?;
    authorize_request_core(req, action, location_constraint, false).await
}

/// Authorizes one exact object key after its enclosing table-catalog operation has been authorized.
///
/// It applies the same preparation and has the same limits as [`authorize_owned_request`].
pub(crate) async fn authorize_owned_internal_object_request(
    req: &mut RequestEnvelope,
    action: Action,
) -> rustfs_s3_types::S3Result<()> {
    prepare_owned_authorization(req, action)?;
    authorize_request_core(req, action, None, true).await
}

fn prepare_owned_authorization(req: &mut RequestEnvelope, action: Action) -> rustfs_s3_types::S3Result<()> {
    // POST uploads authenticate multipart form fields only, never query
    // parameters, so presign query markers must not hoist unsigned headers.
    if !req.is_post_object() {
        crate::auth::hoist_signed_query_params(&mut req.headers, req.uri.query())?;
    }
    require_body_policy_inputs(req, action)
}

/// Fails closed when the decision for `action` depends on a value the request
/// body supplies but the envelope does not carry it. Policy conditions would
/// otherwise fall back to client headers, which the stored value need not match
/// (header `OFF` with body `ON` would pass a legal-hold Deny).
fn require_body_policy_inputs(req: &RequestEnvelope, action: Action) -> rustfs_s3_types::S3Result<()> {
    let missing = match action {
        Action::S3Action(S3Action::PutObjectLegalHoldAction) => req.requested_object_legal_hold.is_none(),
        Action::S3Action(S3Action::PutObjectTaggingAction | S3Action::PutObjectVersionTaggingAction) => {
            req.requested_object_tags.is_none()
        }
        Action::S3Action(S3Action::PutObjectRetentionAction) => req.requested_object_lock_retention.is_none(),
        _ => false,
    } || (req.is_post_object() && req.post_object_policy_headers.is_none())
        || (req.headers.contains_key(COPY_SOURCE_HEADER) && req.requested_copy_source.is_none());
    if missing {
        return Err(rustfs_s3_types::s3_error!(
            AccessDenied,
            "request body policy input is missing for this action"
        ));
    }
    Ok(())
}

const COPY_SOURCE_HEADER: &str = "x-amz-copy-source";

impl RequestEnvelope {
    /// The request fields an audit entry for this request is built from.
    pub(crate) fn audit_view(&self) -> AuditRequestView<'_> {
        AuditRequestView::from_facts(
            self.headers(),
            self.uri(),
            self.req_info(),
            self.client_info(),
            self.remote_addr(),
            self.request_context(),
            PendingDeleteBucketGenerationGuard::resolve_generation(
                self.bucket_generation(),
                self.pending_delete_bucket_generation(),
            )
            .ok()
            .flatten(),
        )
    }
}

impl RequestEnvelope {
    /// Runs `handler` on this request and records its outcome as an audit-only
    /// entry for `op`, the owned form of the legacy edge's `audit_only_operation`.
    ///
    /// The entry is started before the request is handed over; a success is
    /// recorded with `success_status` and no added response headers. An operation
    /// that adds response headers builds its helper with
    /// [`OperationHelper::audit_only_from_view`] and calls
    /// [`OperationHelper::complete_owned`] itself.
    pub(crate) async fn audit_only_operation<O, F, Fut>(
        req: Self,
        op: S3Operation,
        success_status: StatusCode,
        handler: F,
    ) -> rustfs_s3_types::S3Result<O>
    where
        F: FnOnce(Self) -> Fut,
        Fut: Future<Output = rustfs_s3_types::S3Result<O>>,
    {
        let helper = OperationHelper::audit_only_from_view(&req.audit_view(), op);
        let result = handler(req).await;
        let _helper = helper.complete_owned(&result, success_status, &HeaderMap::new());
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authorization_payloads_move_from_extensions_into_named_fields() {
        let mut extensions = Extensions::new();
        extensions.insert(MultipartStagingOperation);
        extensions.insert(StagedMultipartPartAuthorization);
        extensions.insert(RequestedObjectLockRetention {
            mode: Some("COMPLIANCE".to_owned()),
            retain_until: None,
        });
        let retain_until = time::OffsetDateTime::from_unix_timestamp(2_000_000_000).expect("valid timestamp");
        extensions.insert(RequestedObjectLockRetainUntil(retain_until));
        let head = || RequestHead {
            method: Method::PUT,
            uri: "/bucket/key".parse().expect("valid URI"),
            headers: HeaderMap::new(),
            credentials: None,
            region: None,
            service: None,
        };

        let envelope = RequestEnvelope::from_parts(head(), extensions);
        let empty = RequestEnvelope::from_parts(head(), Extensions::new());

        assert_eq!(
            (
                envelope.multipart_staging_operation().is_some(),
                envelope.staged_multipart_part_authorization().is_some(),
                envelope
                    .requested_object_lock_retention()
                    .and_then(|value| value.mode.as_deref()),
                envelope.requested_object_lock_retain_until().map(|value| value.0),
                envelope.residual_extensions().is_empty(),
                empty.multipart_staging_operation().is_none(),
                empty.staged_multipart_part_authorization().is_none(),
                empty.requested_object_lock_retention().is_none(),
                empty.requested_object_lock_retain_until().is_none(),
            ),
            (true, true, Some("COMPLIANCE"), Some(retain_until), true, true, true, true, true),
        );
    }

    #[test]
    fn request_body_policy_payloads_move_from_extensions_into_named_fields() {
        let mut form_headers = HeaderMap::new();
        form_headers.insert("x-amz-tagging", http::HeaderValue::from_static("from=form"));
        let legal_hold = RequestedObjectLegalHold(Some("ON".to_owned()));
        let tags = RequestedObjectTags(vec![("body".to_owned(), "xml".to_owned())]);
        let mut extensions = Extensions::new();
        extensions.insert(PostObjectPolicyHeaders(form_headers));
        extensions.insert(legal_hold);
        extensions.insert(tags);
        extensions.insert(RequestedCopySource("source-bucket/source-key".to_owned()));
        let head = || RequestHead {
            method: Method::PUT,
            uri: "/bucket/key".parse().expect("valid URI"),
            headers: HeaderMap::new(),
            credentials: None,
            region: None,
            service: None,
        };

        let envelope = RequestEnvelope::from_parts(head(), extensions);
        let empty = RequestEnvelope::from_parts(head(), Extensions::new());

        assert_eq!(
            (
                envelope
                    .post_object_policy_headers()
                    .and_then(|headers| headers.0.get("x-amz-tagging"))
                    .and_then(|value| value.to_str().ok()),
                envelope.requested_object_legal_hold().and_then(|hold| hold.0.as_deref()),
                envelope
                    .requested_object_tags()
                    .and_then(|tags| tags.0.first())
                    .map(|(key, _)| key.as_str()),
                envelope.requested_copy_source().map(|source| source.0.as_str()),
                envelope.residual_extensions().is_empty(),
                empty.post_object_policy_headers().is_none(),
                empty.requested_object_legal_hold().is_none(),
                empty.requested_object_tags().is_none(),
                empty.requested_copy_source().is_none(),
            ),
            (
                Some("from=form"),
                Some("ON"),
                Some("body"),
                Some("source-bucket/source-key"),
                true,
                true,
                true,
                true,
                true
            ),
        );
    }

    #[test]
    fn extensions_bag_is_empty_after_migration() {
        use crate::storage::authorization::envelope_payloads as payloads;

        let peer: std::net::SocketAddr = "127.0.0.1:9".parse().expect("peer address");
        let mut form_headers = HeaderMap::new();
        form_headers.insert("x-amz-tagging", http::HeaderValue::from_static("bag=form"));
        let retain_until = time::OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
        let mut extensions = Extensions::new();
        extensions.insert(Some(RemoteAddr(peer)));
        extensions.insert(ClientInfo::direct(peer));
        extensions.insert(NativeTlsTransport(true));
        extensions.insert(RequestContext::from_external_headers(&HeaderMap::new()));
        extensions.insert(ServerContextSlot::new());
        extensions.insert(BodyReadControl::default());
        extensions.insert(VerifiedSigV4Request);
        extensions.insert(VerifiedPresignedRequest);
        extensions.insert(PostObjectRequestMarker);
        extensions.insert(PostObjectPolicyHeaders(form_headers));
        extensions.insert(ReqInfo {
            bucket: Some("bag-bucket".to_owned()),
            ..ReqInfo::default()
        });
        extensions.insert(payloads::bucket_generation("bag-bucket"));
        extensions.insert(payloads::pending_delete_bucket_generation("bag-bucket"));
        extensions.insert(payloads::copy_source_bucket_generation("source-bucket"));
        extensions.insert(payloads::odm_read_generation("bag-bucket"));
        extensions.insert(payloads::bucket_config_mutation("bag-bucket"));
        extensions.insert(TableDataPlanePublicationGuards::default());
        extensions.insert(payloads::table_list_access("bag-bucket"));
        extensions.insert(payloads::object_tag_conditions("bag-bucket"));
        extensions.insert(MultipartStagingOperation);
        extensions.insert(StagedMultipartPartAuthorization);
        extensions.insert(RequestedObjectLockRetention {
            mode: Some("GOVERNANCE".to_owned()),
            retain_until: None,
        });
        extensions.insert(RequestedObjectLockRetainUntil(retain_until));
        extensions.insert(RequestedObjectLegalHold(Some("ON".to_owned())));
        extensions.insert(RequestedObjectTags(vec![("bag".to_owned(), "tag".to_owned())]));
        extensions.insert(RequestedCopySource("source-bucket/source-key".to_owned()));

        let envelope = RequestEnvelope::from_parts(
            RequestHead {
                method: Method::PUT,
                uri: "/bucket/key".parse().expect("valid URI"),
                headers: HeaderMap::new(),
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        );

        assert!(envelope.residual_extensions().is_empty(), "named extension left in the residual bag");
        assert_eq!(envelope.remote_addr(), Some(peer));
        assert_eq!(envelope.client_info().map(|info| info.real_ip), Some(peer.ip()));
        assert_eq!(envelope.native_tls_transport(), Some(true));
        assert!(envelope.request_context().is_some());
        assert!(envelope.server_context().is_some());
        assert!(envelope.body_read_control().is_some());
        assert!(envelope.verified_sigv4().is_some());
        assert!(envelope.verified_presigned().is_some());
        assert!(envelope.post_object().is_some());
        assert_eq!(
            envelope
                .post_object_policy_headers()
                .and_then(|headers| headers.0.get("x-amz-tagging"))
                .and_then(|value| value.to_str().ok()),
            Some("bag=form")
        );
        assert_eq!(envelope.req_info().and_then(|info| info.bucket.as_deref()), Some("bag-bucket"));
        assert_eq!(envelope.bucket_generation().map(|guard| guard.bucket.as_str()), Some("bag-bucket"));
        assert!(envelope.pending_delete_bucket_generation().is_some());
        assert_eq!(
            envelope.copy_source_bucket_generation().map(|guard| guard.bucket.as_str()),
            Some("source-bucket")
        );
        assert!(envelope.odm_read_generation().is_some());
        assert_eq!(
            envelope.bucket_config_mutation().map(|snapshot| snapshot.bucket.as_str()),
            Some("bag-bucket")
        );
        assert!(envelope.table_publication_guards().is_some());
        assert_eq!(envelope.table_list_access().map(|access| access.bucket.as_str()), Some("bag-bucket"));
        assert_eq!(
            envelope.object_tag_conditions().map(|conditions| conditions.bucket.as_str()),
            Some("bag-bucket")
        );
        assert!(envelope.multipart_staging_operation().is_some());
        assert!(envelope.staged_multipart_part_authorization().is_some());
        assert_eq!(
            envelope
                .requested_object_lock_retention()
                .and_then(|value| value.mode.as_deref()),
            Some("GOVERNANCE")
        );
        assert_eq!(envelope.requested_object_lock_retain_until().map(|value| value.0), Some(retain_until));
        assert_eq!(envelope.requested_object_legal_hold().and_then(|hold| hold.0.as_deref()), Some("ON"));
        assert_eq!(
            envelope
                .requested_object_tags()
                .and_then(|tags| tags.0.first())
                .map(|(key, _)| key.as_str()),
            Some("bag")
        );
        assert_eq!(
            envelope.requested_copy_source().map(|source| source.0.as_str()),
            Some("source-bucket/source-key")
        );
    }

    #[test]
    fn an_empty_handed_over_secret_is_refused() {
        assert!(RequestCredentials::new("AKIAENVELOPE".to_owned(), String::new(), None).is_err());
    }

    #[test]
    fn an_absent_secret_matches_no_stored_secret() {
        let kept = RequestCredentials::without_secret_key("AKIAENVELOPE".to_owned(), None);
        assert_eq!(kept.secret_key(), None);
        assert!(!kept.secret_key_matches(""), "absent must not equal an empty stored secret");
        assert!(!kept.secret_key_matches("stored-secret"));
        let handed = RequestCredentials::new("AKIAENVELOPE".to_owned(), "stored-secret".to_owned(), None).expect("secret");
        assert!(!handed.secret_key_matches(""));
        assert!(!handed.secret_key_matches("other-secret"));
        assert!(handed.secret_key_matches("stored-secret"));
    }

    #[test]
    fn a_reader_of_an_absent_secret_fails_closed() {
        let kept = RequestCredentials::without_secret_key("AKIAENVELOPE".to_owned(), Some("token".to_owned()));
        assert!(kept.require_secret_key().is_err());
        let handed = RequestCredentials::new("AKIAENVELOPE".to_owned(), "s".to_owned(), None).expect("secret");
        assert_eq!(handed.require_secret_key().ok(), Some("s"));
    }

    #[test]
    fn kept_secret_debug_prints_neither_secret_nor_token() {
        let kept = RequestCredentials::without_secret_key("AKIAENVELOPE".to_owned(), Some("envelope-session-token".to_owned()));
        let debug = format!("{kept:?}");
        assert!(debug.contains("AKIAENVELOPE"), "{debug}");
        assert!(!debug.contains("envelope-session-token"), "{debug}");
    }

    #[test]
    fn request_credentials_debug_redacts_secret_and_session_token() {
        let credentials = RequestCredentials::new(
            "AKIAENVELOPE".to_owned(),
            "envelope-secret-value".to_owned(),
            Some("envelope-session-token".to_owned()),
        )
        .expect("non-empty secret");

        let debug = format!("{credentials:?}");

        assert!(debug.contains("AKIAENVELOPE"), "{debug}");
        assert!(!debug.contains("envelope-secret-value"), "{debug}");
        assert!(!debug.contains("envelope-session-token"), "{debug}");
    }

    const PEER: ([u8; 4], u16) = ([10, 0, 0, 7], 41000);
    const CLIENT: [u8; 4] = [203, 0, 113, 9];
    const REQUEST_ID: &str = "envelope-request-id";

    /// A type no envelope field names.
    #[derive(Clone, Debug, PartialEq)]
    struct UnrelatedPayload(u8);

    fn default_head() -> RequestHead {
        RequestHead {
            method: Method::PUT,
            uri: "/bucket/key".parse().expect("static uri"),
            headers: HeaderMap::new(),
            credentials: None,
            region: None,
            service: None,
        }
    }

    fn request_context() -> RequestContext {
        RequestContext {
            request_id: REQUEST_ID.to_owned(),
            x_amz_request_id: REQUEST_ID.to_owned(),
            trace_id: None,
            span_id: None,
            start_time: std::time::Instant::now(),
        }
    }

    /// One value of every payload type the envelope names, each with a value
    /// that identifies it.
    fn every_named_payload(server_context: &Arc<ServerContextSlot>) -> Extensions {
        use crate::storage::authorization::envelope_payloads;

        let mut extensions = Extensions::new();
        extensions.insert(Some(RemoteAddr(SocketAddr::from(PEER))));
        extensions.insert(ClientInfo::direct(SocketAddr::new(std::net::IpAddr::from(CLIENT), 443)));
        extensions.insert(NativeTlsTransport(true));
        extensions.insert(request_context());
        extensions.insert(Arc::clone(server_context));
        extensions.insert(BodyReadControl::default());
        extensions.insert(VerifiedSigV4Request);
        extensions.insert(VerifiedPresignedRequest);
        extensions.insert(PostObjectRequestMarker);
        extensions.insert(ReqInfo {
            bucket: Some("req-info-bucket".to_owned()),
            ..ReqInfo::default()
        });
        extensions.insert(envelope_payloads::bucket_generation("generation-bucket"));
        extensions.insert(envelope_payloads::pending_delete_bucket_generation("pending-delete-bucket"));
        extensions.insert(envelope_payloads::copy_source_bucket_generation("copy-source-bucket"));
        extensions.insert(envelope_payloads::odm_read_generation("odm-read-bucket"));
        extensions.insert(envelope_payloads::bucket_config_mutation("config-mutation-bucket"));
        extensions.insert(TableDataPlanePublicationGuards::default());
        extensions.insert(envelope_payloads::table_list_access("table-list-bucket"));
        extensions.insert(envelope_payloads::object_tag_conditions("object-tag-bucket"));
        extensions
    }

    /// The payload is present and is the instance built for `bucket`.
    fn assert_payload_for<T: fmt::Debug>(name: &str, payload: Option<&T>, bucket: &str) {
        let debug = format!("{payload:?}");
        assert!(payload.is_some() && debug.contains(&format!("\"{bucket}\"")), "{name}: {debug}");
    }

    fn assert_every_named_payload_absent(envelope: &RequestEnvelope) {
        assert_eq!(envelope.remote_addr(), None, "remote_addr");
        assert!(envelope.client_info().is_none(), "client_info");
        assert_eq!(envelope.native_tls_transport(), None, "native_tls_transport");
        assert!(envelope.request_context().is_none(), "request_context");
        assert!(envelope.server_context().is_none(), "server_context");
        assert!(envelope.body_read_control().is_none(), "body_read_control");
        assert!(envelope.verified_sigv4().is_none(), "verified_sigv4");
        assert!(envelope.verified_presigned().is_none(), "verified_presigned");
        assert!(envelope.post_object().is_none(), "post_object");
        assert!(envelope.req_info().is_none(), "req_info");
        assert!(envelope.bucket_generation().is_none(), "bucket_generation");
        assert!(envelope.pending_delete_bucket_generation().is_none(), "pending_delete_bucket_generation");
        assert!(envelope.copy_source_bucket_generation().is_none(), "copy_source_bucket_generation");
        assert!(envelope.odm_read_generation().is_none(), "odm_read_generation");
        assert!(envelope.bucket_config_mutation().is_none(), "bucket_config_mutation");
        assert!(envelope.table_publication_guards().is_none(), "table_publication_guards");
        assert!(envelope.table_list_access().is_none(), "table_list_access");
        assert!(envelope.object_tag_conditions().is_none(), "object_tag_conditions");
    }

    #[test]
    fn from_parts_copies_every_named_extension() {
        let server_context = ServerContextSlot::new();
        let mut head = default_head();
        head.method = Method::POST;
        head.uri = "/bucket/key?uploads".parse().expect("static uri");
        head.headers
            .insert("x-envelope-probe", http::HeaderValue::from_static("probe"));
        head.headers
            .insert("x-amz-security-token", http::HeaderValue::from_static("header-token"));
        head.credentials = Some(
            RequestCredentials::new("AKIAENVELOPE".to_owned(), "envelope-secret".to_owned(), Some("header-token".to_owned()))
                .expect("non-empty secret"),
        );
        head.region = Some("eu-west-3".to_owned());
        head.service = Some("s3".to_owned());
        let expected_uri = head.uri.clone();
        let expected_headers = head.headers.clone();

        let envelope = RequestEnvelope::from_parts(head, every_named_payload(&server_context));

        assert_eq!(envelope.method(), Method::POST);
        assert_eq!(envelope.uri(), &expected_uri);
        assert_eq!(envelope.headers(), &expected_headers);
        let credentials = envelope.credentials().expect("credentials");
        assert_eq!(credentials.access_key(), "AKIAENVELOPE");
        assert_eq!(credentials.secret_key(), Some("envelope-secret"));
        assert_eq!(credentials.session_token(), Some("header-token"));
        assert_eq!(envelope.region(), Some("eu-west-3"));
        assert_eq!(envelope.service(), Some("s3"));

        assert_eq!(envelope.remote_addr(), Some(SocketAddr::from(PEER)));
        assert_eq!(envelope.client_info().map(|info| info.real_ip), Some(std::net::IpAddr::from(CLIENT)));
        assert_eq!(envelope.native_tls_transport(), Some(true));
        assert_eq!(envelope.request_context().map(|context| context.request_id.as_str()), Some(REQUEST_ID));
        assert!(
            envelope
                .server_context()
                .is_some_and(|slot| Arc::ptr_eq(slot, &server_context))
        );
        assert!(envelope.body_read_control().is_some(), "body_read_control");
        assert!(envelope.verified_sigv4().is_some(), "verified_sigv4");
        assert!(envelope.verified_presigned().is_some(), "verified_presigned");
        assert!(envelope.post_object().is_some(), "post_object");
        assert_eq!(envelope.req_info().and_then(|info| info.bucket.as_deref()), Some("req-info-bucket"));
        assert_payload_for("bucket_generation", envelope.bucket_generation(), "generation-bucket");
        assert_payload_for(
            "pending_delete_bucket_generation",
            envelope.pending_delete_bucket_generation(),
            "pending-delete-bucket",
        );
        assert_payload_for(
            "copy_source_bucket_generation",
            envelope.copy_source_bucket_generation(),
            "copy-source-bucket",
        );
        assert_payload_for("odm_read_generation", envelope.odm_read_generation(), "odm-read-bucket");
        assert_payload_for("bucket_config_mutation", envelope.bucket_config_mutation(), "config-mutation-bucket");
        assert!(envelope.table_publication_guards().is_some(), "table_publication_guards");
        assert!(envelope.table_list_access().is_some(), "table_list_access");
        assert_payload_for("object_tag_conditions", envelope.object_tag_conditions(), "object-tag-bucket");
    }

    #[test]
    fn from_parts_leaves_absent_payloads_none() {
        let mut head = default_head();
        head.headers
            .insert("x-amz-security-token", http::HeaderValue::from_static("anonymous-token"));

        let envelope = RequestEnvelope::from_parts(head, Extensions::new());

        assert!(envelope.credentials().is_none(), "credentials");
        assert_eq!(envelope.region(), None, "region");
        assert_eq!(envelope.service(), None, "service");
        assert_every_named_payload_absent(&envelope);
        assert!(envelope.residual_extensions().is_empty(), "residual bag");
    }

    #[test]
    fn from_parts_treats_a_peerless_remote_addr_as_absent() {
        let mut extensions = Extensions::new();
        extensions.insert(None::<RemoteAddr>);

        let envelope = RequestEnvelope::from_parts(default_head(), extensions);

        assert_eq!(envelope.remote_addr(), None);
        assert!(envelope.residual_extensions().is_empty(), "the peerless marker is consumed, not kept");
    }

    #[test]
    fn from_parts_keeps_unrelated_types_out_of_named_fields() {
        // Types adjacent to named payloads: the bare and raw peer addresses the
        // connection layer also inserts, wrapped variants of named types, and an
        // unrelated type. Today's readers never see any of them.
        let peer = SocketAddr::from(PEER);
        let mut extensions = Extensions::new();
        extensions.insert(RemoteAddr(peer));
        extensions.insert(peer);
        extensions.insert(Arc::new(request_context()));
        extensions.insert(Some(ClientInfo::direct(peer)));
        extensions.insert(UnrelatedPayload(7));

        let envelope = RequestEnvelope::from_parts(default_head(), extensions);

        assert_every_named_payload_absent(&envelope);
        let residual = envelope.residual_extensions();
        assert_eq!(residual.len(), 5, "every unrelated type stays in the residual bag");
        assert_eq!(residual.get::<RemoteAddr>().map(|addr| addr.0), Some(peer));
        assert_eq!(residual.get::<SocketAddr>(), Some(&peer));
        assert!(residual.get::<Arc<RequestContext>>().is_some());
        assert!(residual.get::<Option<ClientInfo>>().is_some());
        assert_eq!(residual.get::<UnrelatedPayload>(), Some(&UnrelatedPayload(7)));
    }

    #[test]
    fn from_parts_moves_named_payloads_out_of_the_residual_bag() {
        let server_context = ServerContextSlot::new();
        let mut extensions = every_named_payload(&server_context);
        extensions.insert(UnrelatedPayload(9));

        let envelope = RequestEnvelope::from_parts(default_head(), extensions);

        let residual = envelope.residual_extensions();
        assert_eq!(residual.len(), 1, "only the unrelated type may remain");
        assert_eq!(residual.get::<UnrelatedPayload>(), Some(&UnrelatedPayload(9)));
    }

    #[test]
    fn object_actions_keep_the_authenticated_transport_but_not_sibling_state() {
        let mut head = default_head();
        head.headers
            .insert("x-amz-bypass-governance-retention", "true".parse().unwrap());
        head.headers.insert("x-amz-date", "20260101T000000Z".parse().unwrap());
        let mut request = RequestEnvelope::from_parts(head, Extensions::new());
        request.native_tls_transport = Some(true);
        request.remote_addr = Some("127.0.0.1:1234".parse().unwrap());
        request.transfer_source_revision = Some([1; 32]);
        request.transfer_destination_revision = Some([2; 32]);
        request.admin_protection_revision = Some([3; 32]);
        let publication = uuid::Uuid::new_v4();
        request.admin_publication_id = Some(publication);
        request.admin_upload_settlement = true;
        request.admin_upload_commit = Some(Arc::new(|| Box::pin(async { true })));
        request.install_req_info(ReqInfo {
            bucket: Some("original".to_owned()),
            object: Some("previous".to_owned()),
            version_id: Some("old".to_owned()),
            ..Default::default()
        });
        let uri: Uri = "/photos/one".parse().unwrap();
        let item = request.fork_for_object_operation(Method::DELETE, uri.clone(), HeaderMap::new());
        assert_eq!(item.method(), &Method::DELETE);
        assert_eq!(item.uri(), &uri);
        assert_eq!(item.native_tls_transport, Some(true));
        assert_eq!(item.remote_addr, request.remote_addr);
        assert_eq!(item.headers()["x-amz-date"], "20260101T000000Z");
        assert!(!item.headers().contains_key("x-amz-bypass-governance-retention"));
        assert!(item.transfer_source_revision.is_none());
        let auth = request.fork_for_authorization();
        for fork in [&auth, &item] {
            assert!(fork.transfer_source_revision.is_none());
            assert!(fork.transfer_destination_revision.is_none());
            assert!(fork.admin_protection_revision.is_none());
            assert!(fork.admin_publication_id.is_none());
            assert!(!fork.admin_upload_settlement);
            assert!(fork.admin_upload_commit.is_none());
        }
        let mut metadata = std::collections::HashMap::new();
        request.apply_admin_publication(&mut metadata);
        for prefix in ["x-rustfs-internal-", "x-minio-internal-"] {
            assert_eq!(metadata[&format!("{prefix}admin-publication-id")], publication.to_string());
        }
        item.apply_admin_publication(&mut metadata);
        assert!(metadata.is_empty());
        let info = item.req_info().unwrap();
        assert!(info.bucket.is_none() && info.object.is_none() && info.version_id.is_none());
        assert_eq!(request.req_info().unwrap().object.as_deref(), Some("previous"));
    }

    #[test]
    fn envelope_uri_can_be_replaced_and_restored_without_changing_other_request_facts() {
        let mut head = default_head();
        head.uri = "/bucket/original?versionId=v1".parse().expect("static URI");
        head.headers
            .insert("x-envelope-probe", http::HeaderValue::from_static("present"));
        let mut envelope = RequestEnvelope::from_parts(head, Extensions::new());
        let original = envelope.uri().clone();

        *envelope.uri_mut() = "/bucket/prefix-target?versionId=v2".parse().expect("static URI");
        assert_eq!(envelope.uri().path(), "/bucket/prefix-target");
        assert_eq!(envelope.uri().query(), Some("versionId=v2"));
        assert_eq!(
            envelope
                .headers()
                .get("x-envelope-probe")
                .and_then(|value| value.to_str().ok()),
            Some("present")
        );

        *envelope.uri_mut() = original.clone();
        assert_eq!(envelope.uri(), &original);
    }

    #[test]
    fn envelope_req_info_install_mutate_replace_and_restore_preserves_scope_boundaries() {
        let mut envelope = RequestEnvelope::from_parts(default_head(), Extensions::new());
        assert!(envelope.req_info_mut().is_none(), "missing ReqInfo must not be created implicitly");

        let previous = envelope.install_req_info(ReqInfo {
            is_owner: true,
            bucket: Some("first-bucket".to_owned()),
            object: Some("first-object".to_owned()),
            version_id: Some("first-version".to_owned()),
            ..ReqInfo::default()
        });
        assert!(previous.is_none());
        let installed = envelope.req_info_mut().expect("installed ReqInfo");
        installed.object = Some("mutated-object".to_owned());
        assert_eq!(envelope.req_info().and_then(|info| info.object.as_deref()), Some("mutated-object"));

        let first = envelope
            .install_req_info(ReqInfo {
                bucket: Some("second-bucket".to_owned()),
                ..ReqInfo::default()
            })
            .expect("replacement returns the previous authorization scope");
        assert!(first.is_owner);
        assert_eq!(first.bucket.as_deref(), Some("first-bucket"));
        assert_eq!(first.object.as_deref(), Some("mutated-object"));
        assert_eq!(first.version_id.as_deref(), Some("first-version"));
        let second = envelope.req_info().expect("replacement ReqInfo");
        assert!(!second.is_owner, "owner state must not leak across replacement");
        assert_eq!(second.bucket.as_deref(), Some("second-bucket"));
        assert_eq!(second.object, None, "object scope must not leak across replacement");
        assert_eq!(second.version_id, None, "version scope must not leak across replacement");

        let replaced = envelope.install_req_info(first).expect("second scope should be returned");
        assert_eq!(replaced.bucket.as_deref(), Some("second-bucket"));
        assert_eq!(envelope.req_info().and_then(|info| info.object.as_deref()), Some("mutated-object"));
    }

    fn envelope_with_transport_claim(native_tls: Option<bool>, forwarded_proto: &str) -> RequestEnvelope {
        let peer = SocketAddr::from(PEER);
        let mut extensions = Extensions::new();
        extensions.insert(ClientInfo::from_trusted_proxy(
            std::net::IpAddr::from(CLIENT),
            Some("example.test".to_owned()),
            Some(forwarded_proto.to_owned()),
            peer.ip(),
            1,
            rustfs_trusted_proxies::ValidationMode::Lenient,
            Vec::new(),
        ));
        if let Some(native_tls) = native_tls {
            extensions.insert(NativeTlsTransport(native_tls));
        }
        let mut head = default_head();
        head.uri = "https://example.test/bucket/key".parse().expect("static URI");
        head.headers.insert(
            "x-forwarded-proto",
            http::HeaderValue::from_str(forwarded_proto).expect("static protocol"),
        );
        RequestEnvelope::from_parts(head, extensions)
    }

    #[test]
    fn envelope_native_tls_proof_comes_only_from_the_listener_marker() {
        let absent = envelope_with_transport_claim(None, "https");
        assert_eq!(absent.native_tls_transport(), None);

        let plaintext = envelope_with_transport_claim(Some(false), "https");
        assert_eq!(plaintext.native_tls_transport(), Some(false));
        assert!(plaintext.residual_extensions().get::<NativeTlsTransport>().is_none());

        let native_tls = envelope_with_transport_claim(Some(true), "http");
        assert_eq!(native_tls.native_tls_transport(), Some(true));
        assert!(native_tls.residual_extensions().get::<NativeTlsTransport>().is_none());
    }

    #[test]
    fn prepare_owned_authorization_skips_query_hoist_for_post_uploads() {
        let query_uri: Uri = "/bucket?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKID&X-Amz-Signature=deadbeef&x-amz-meta-snowball-auto-extract=true&x-amz-meta-owner=mallory"
            .parse()
            .expect("valid presign-marker URI");
        let action = Action::S3Action(S3Action::PutObjectAction);

        for (label, post_marker, gateway_post, policy_headers) in [
            ("post-marker-and-policy", true, false, true),
            ("gateway-post-and-policy", false, true, true),
            ("policy-headers-only", false, false, true),
        ] {
            let mut extensions = Extensions::new();
            if post_marker {
                extensions.insert(PostObjectRequestMarker);
            }
            if policy_headers {
                extensions.insert(PostObjectPolicyHeaders(HeaderMap::new()));
            }
            let mut envelope = RequestEnvelope::from_parts(
                RequestHead {
                    method: Method::POST,
                    uri: query_uri.clone(),
                    headers: HeaderMap::new(),
                    credentials: None,
                    region: None,
                    service: None,
                },
                extensions,
            );
            if gateway_post {
                envelope.mark_gateway_post();
            }
            prepare_owned_authorization(&mut envelope, action).expect("POST preparation should succeed");
            assert!(
                !envelope.headers().contains_key("x-amz-meta-snowball-auto-extract"),
                "{label}: POST must not hoist archive switch from query"
            );
            assert!(
                !envelope.headers().contains_key("x-amz-meta-owner"),
                "{label}: POST must not hoist metadata from query"
            );
        }

        // Fail-closed control: both legacy post_object marker and gateway_post refuse authorization
        // when PostObjectPolicyHeaders has not been installed yet.
        for (label, gateway_post) in [("post-marker-without-policy", false), ("gateway-post-without-policy", true)] {
            let mut extensions = Extensions::new();
            if !gateway_post {
                extensions.insert(PostObjectRequestMarker);
            }
            let mut missing_policy = RequestEnvelope::from_parts(
                RequestHead {
                    method: Method::POST,
                    uri: query_uri.clone(),
                    headers: HeaderMap::new(),
                    credentials: None,
                    region: None,
                    service: None,
                },
                extensions,
            );
            if gateway_post {
                missing_policy.mark_gateway_post();
            }
            let err = prepare_owned_authorization(&mut missing_policy, action)
                .expect_err("POST without policy headers must fail closed");
            assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied, "{label}");
        }

        // Positive control: a non-POST presigned PUT still hoists signed query metadata.
        let mut put_envelope = RequestEnvelope::from_parts(
            RequestHead {
                method: Method::PUT,
                uri: query_uri,
                headers: HeaderMap::new(),
                credentials: None,
                region: None,
                service: None,
            },
            Extensions::new(),
        );
        prepare_owned_authorization(&mut put_envelope, action).expect("PUT preparation should succeed");
        assert_eq!(
            put_envelope.headers().get("x-amz-meta-snowball-auto-extract"),
            Some(&http::HeaderValue::from_static("true"))
        );
        assert_eq!(
            put_envelope.headers().get("x-amz-meta-owner"),
            Some(&http::HeaderValue::from_static("mallory"))
        );
    }
}
